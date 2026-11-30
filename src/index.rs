//! The in-memory index (DESIGN.md, Index): where each live key's latest
//! Set record sits in the log, in key order.
//!
//! A persistent B+tree. Nodes are shared between versions through `Arc`s,
//! and a change copies only the nodes on the path to what it changes that
//! another version still holds, so a version is an `Arc` of its root and
//! a snapshot costs O(1).
//!
//! Each node packs its keys into one buffer, with where each ends and its
//! first 8 bytes as a big-endian `u64`, its head: a search compares heads
//! and reads a key's bytes only when two heads tie.

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;
use std::{mem, thread};

use crate::record::{self, Fields};

mod cache;
mod free;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod meta;
mod page;

/// Decodes `bytes`, padded with zeros to `page_size`, as each kind of
/// page of `tally.index`, and as they are as a state, and checks that what
/// decodes encodes back to them, for the `page` fuzz target.
#[cfg(fuzzing)]
pub(crate) fn round_trip(page: u32, page_size: usize, bytes: &[u8], fix: bool) {
    let mut padded = bytes.to_vec();
    padded.resize(page_size, 0);
    meta::round_trip(&padded, bytes, fix);
    page::round_trip(page, padded, fix);
}

/// Where a live key's latest Set record sits in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    pub offset: u64,
    pub value_len: u32,
    pub key_len: u16,
}

impl Entry {
    /// An entry for the record at `offset` with these fields.
    pub fn new(offset: u64, fields: Fields) -> Entry {
        Entry {
            offset,
            value_len: fields.value_len,
            key_len: fields.key_len,
        }
    }

    /// Length on disk of the record the entry points at.
    pub fn record_len(&self) -> u64 {
        record::record_len(self.key_len, self.value_len)
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static DESCENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The most entries in a leaf, or children in a branch. Small under test,
/// so tests of a few hundred keys reach the depths and full branches
/// that at 64 take millions.
#[cfg(not(test))]
pub(crate) const MAX: usize = 64;
#[cfg(test)]
pub(crate) const MAX: usize = 8;
/// A node with fewer after a removal is merged with a neighbour or takes
/// some of its entries.
const MIN: usize = MAX / 4;
// A node of one child has no neighbour to its left in `rebalance`.
const _: () = assert!(MIN >= 2);

/// The keys of one node, in order.
#[derive(Debug, Clone, Default)]
struct Keys {
    heads: Vec<u64>,
    bytes: Vec<u8>,
    ends: Vec<u32>,
}

fn head(key: &[u8]) -> u64 {
    let mut bytes = [0u8; 8];
    let n = key.len().min(8);
    bytes[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(bytes)
}

impl Keys {
    fn len(&self) -> usize {
        self.ends.len()
    }

    fn start(&self, i: usize) -> usize {
        match i {
            0 => 0,
            _ => self.ends[i - 1] as usize,
        }
    }

    fn get(&self, i: usize) -> &[u8] {
        &self.bytes[self.start(i)..self.ends[i] as usize]
    }

    fn last(&self) -> &[u8] {
        self.get(self.len() - 1)
    }

    fn search(&self, key: &[u8]) -> Result<usize, usize> {
        let head = head(key);
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.heads[mid]
                .cmp(&head)
                .then_with(|| self.get(mid).cmp(key))
            {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    /// How many keys are at most `key`.
    fn rank(&self, key: &[u8]) -> usize {
        self.search(key).map_or_else(|i| i, |i| i + 1)
    }

    /// How many keys are below `key`.
    fn below(&self, key: &[u8]) -> usize {
        self.search(key).unwrap_or_else(|i| i)
    }

    /// How many keys are below `bound` as a lower bound: where the first
    /// key within it is.
    fn first_within(&self, bound: Bound<&[u8]>) -> usize {
        match bound {
            Bound::Unbounded => 0,
            Bound::Included(key) => self.below(key),
            Bound::Excluded(key) => self.rank(key),
        }
    }

    /// How many keys are within `bound` as an upper bound.
    fn within(&self, bound: Bound<&[u8]>) -> usize {
        match bound {
            Bound::Unbounded => self.len(),
            Bound::Included(key) => self.rank(key),
            Bound::Excluded(key) => self.below(key),
        }
    }

    fn insert(&mut self, i: usize, key: &[u8]) {
        let at = self.start(i);
        let n = key.len();
        let old = self.bytes.len();
        self.bytes.resize(old + n, 0);
        self.bytes.copy_within(at..old, at + n);
        self.bytes[at..at + n].copy_from_slice(key);
        self.ends.insert(i, (at + n) as u32);
        for end in &mut self.ends[i + 1..] {
            *end += n as u32;
        }
        self.heads.insert(i, head(key));
    }

    fn remove(&mut self, i: usize) {
        let (start, end) = (self.start(i), self.ends[i] as usize);
        self.bytes.drain(start..end);
        self.ends.remove(i);
        for e in &mut self.ends[i..] {
            *e -= (end - start) as u32;
        }
        self.heads.remove(i);
    }

    fn replace(&mut self, i: usize, key: &[u8]) {
        self.remove(i);
        self.insert(i, key);
    }

    fn push(&mut self, key: &[u8]) {
        self.bytes.extend_from_slice(key);
        self.ends.push(self.bytes.len() as u32);
        self.heads.push(head(key));
    }

    /// Takes the keys from `i` on.
    fn split_off(&mut self, i: usize) -> Keys {
        let at = self.start(i);
        Keys {
            heads: self.heads.split_off(i),
            bytes: self.bytes.split_off(at),
            ends: self
                .ends
                .split_off(i)
                .into_iter()
                .map(|e| e - at as u32)
                .collect(),
        }
    }

    /// Lets go of the room past what the keys take.
    fn shrink(&mut self) {
        self.heads.shrink_to_fit();
        self.bytes.shrink_to_fit();
        self.ends.shrink_to_fit();
    }

    fn append(&mut self, other: &Keys) {
        let base = self.bytes.len() as u32;
        self.bytes.extend_from_slice(&other.bytes);
        self.ends.extend(other.ends.iter().map(|e| e + base));
        self.heads.extend_from_slice(&other.heads);
    }
}

/// A branch has one key fewer than children: key `i` is at most every key
/// in child `i + 1`'s subtree, and above every key in child `i`'s. Every
/// leaf is at the same depth, and only the root may be empty.
#[derive(Clone)]
enum Node {
    Leaf {
        keys: Keys,
        entries: Vec<Entry>,
    },
    Branch {
        keys: Keys,
        children: Vec<Arc<Node>>,
    },
}

impl Node {
    fn len(&self) -> usize {
        match self {
            Node::Leaf { entries, .. } => entries.len(),
            Node::Branch { children, .. } => children.len(),
        }
    }

    fn empty() -> Node {
        Node::Leaf {
            keys: Keys::default(),
            entries: Vec::new(),
        }
    }

    fn first_key(&self) -> &[u8] {
        let mut node = self;
        loop {
            match node {
                Node::Leaf { keys, .. } => return keys.get(0),
                Node::Branch { children, .. } => node = &children[0],
            }
        }
    }
}

/// A node split off to the right, and the least key in it.
type Split = Option<(Vec<u8>, Arc<Node>)>;

/// Where to split a node of `MAX + 1` that took an entry or child at `i`:
/// in half, unless it went at the end, so a load in key order leaves full
/// nodes behind it.
fn split_at(i: usize) -> usize {
    if i == MAX { MAX } else { MAX.div_ceil(2) }
}

fn insert(node: &mut Arc<Node>, key: &[u8], entry: Entry) -> (Option<Entry>, Split) {
    match Arc::make_mut(node) {
        Node::Leaf { keys, entries } => match keys.search(key) {
            Ok(i) => (Some(mem::replace(&mut entries[i], entry)), None),
            Err(i) => {
                keys.insert(i, key);
                entries.insert(i, entry);
                if entries.len() <= MAX {
                    return (None, None);
                }
                let at = split_at(i);
                let right = Node::Leaf {
                    keys: keys.split_off(at),
                    entries: entries.split_off(at),
                };
                keys.shrink();
                entries.shrink_to_fit();
                (None, Some((right.first_key().to_vec(), Arc::new(right))))
            }
        },
        Node::Branch { keys, children } => {
            let i = keys.rank(key);
            let (old, split) = insert(&mut children[i], key, entry);
            let Some((least, right)) = split else {
                return (old, None);
            };
            keys.insert(i, &least);
            children.insert(i + 1, right);
            if children.len() <= MAX {
                return (old, None);
            }
            // Never a branch of one child.
            let at = split_at(i + 1).min(MAX - 1);
            let right_children = children.split_off(at);
            let mut right_keys = keys.split_off(at - 1);
            let up = right_keys.get(0).to_vec();
            right_keys.remove(0);
            let right = Node::Branch {
                keys: right_keys,
                children: right_children,
            };
            keys.shrink();
            children.shrink_to_fit();
            (old, Some((up, Arc::new(right))))
        }
    }
}

fn remove(node: &mut Arc<Node>, key: &[u8]) -> Option<Entry> {
    match Arc::make_mut(node) {
        Node::Leaf { keys, entries } => {
            let i = keys.search(key).ok()?;
            keys.remove(i);
            Some(entries.remove(i))
        }
        Node::Branch { keys, children } => {
            let i = keys.rank(key);
            let old = remove(&mut children[i], key)?;
            if children[i].len() < MIN {
                rebalance(keys, children, i);
            }
            Some(old)
        }
    }
}

/// Merges child `i` of a branch with a neighbour, or shares their entries
/// out evenly if they would not fit in one node.
fn rebalance(keys: &mut Keys, children: &mut Vec<Arc<Node>>, i: usize) {
    let l = if i + 1 < children.len() { i } else { i - 1 };
    let (lefts, rights) = children.split_at_mut(l + 1);
    let left = Arc::make_mut(&mut lefts[l]);
    let right = Arc::make_mut(&mut rights[0]);
    let total = left.len() + right.len();
    let even = total / 2;
    match (left, right) {
        (
            Node::Leaf {
                keys: lk,
                entries: le,
            },
            Node::Leaf {
                keys: rk,
                entries: re,
            },
        ) => {
            if total <= MAX {
                lk.append(rk);
                le.append(re);
            } else {
                if le.len() < even {
                    let n = even - le.len();
                    let rest = rk.split_off(n);
                    lk.append(rk);
                    *rk = rest;
                    le.extend(re.drain(..n));
                } else {
                    let mut moved = lk.split_off(even);
                    moved.append(rk);
                    *rk = moved;
                    re.splice(0..0, le.split_off(even));
                }
                keys.replace(l, rk.get(0));
                return;
            }
        }
        (
            Node::Branch {
                keys: lk,
                children: lc,
            },
            Node::Branch {
                keys: rk,
                children: rc,
            },
        ) => {
            let mut between = keys.get(l).to_vec();
            if total <= MAX {
                lk.push(&between);
                lk.append(rk);
                lc.append(rc);
            } else {
                while lc.len() < even {
                    lk.push(&between);
                    between = rk.get(0).to_vec();
                    rk.remove(0);
                    lc.push(rc.remove(0));
                }
                while lc.len() > even {
                    rk.insert(0, &between);
                    between = lk.last().to_vec();
                    lk.remove(lk.len() - 1);
                    rc.insert(0, lc.pop().expect("more than even"));
                }
                keys.replace(l, &between);
                return;
            }
        }
        _ => unreachable!("every leaf is at the same depth"),
    }
    keys.remove(l);
    children.remove(l + 1);
}

/// One version of the index. Cloning it is O(1), and neither copy sees
/// what the other changes afterwards.
#[derive(Clone)]
pub(crate) struct Tree {
    root: Arc<Node>,
    len: u64,
}

impl std::fmt::Debug for Tree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tree").field("len", &self.len).finish()
    }
}

impl Default for Tree {
    fn default() -> Self {
        Tree {
            root: Arc::new(Node::empty()),
            len: 0,
        }
    }
}

/// A leaf's keys and entries, and a position in them.
type At<'t> = (&'t Keys, &'t [Entry], usize);

impl Tree {
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<Entry> {
        let mut node = &*self.root;
        loop {
            match node {
                Node::Leaf { keys, entries } => return keys.search(key).ok().map(|i| entries[i]),
                Node::Branch { keys, children } => node = &children[keys.rank(key)],
            }
        }
    }

    /// Whether `other` is this version, unchanged.
    pub(crate) fn same(&self, other: &Tree) -> bool {
        Arc::ptr_eq(&self.root, &other.root)
    }

    /// Points `key` at `entry`, returning the entry it replaced.
    pub(crate) fn insert(&mut self, key: &[u8], entry: Entry) -> Option<Entry> {
        let (old, split) = insert(&mut self.root, key, entry);
        if let Some((least, right)) = split {
            let mut keys = Keys::default();
            keys.push(&least);
            let left = mem::replace(&mut self.root, Arc::new(Node::empty()));
            self.root = Arc::new(Node::Branch {
                keys,
                children: vec![left, right],
            });
        }
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        // No copy of the path to a key that isn't there.
        self.get(key)?;
        let old = remove(&mut self.root, key);
        if let Node::Branch { children, .. } = &*self.root
            && children.len() == 1
        {
            self.root = Arc::clone(&children[0]);
        }
        self.len -= 1;
        old
    }

    /// Calls `f` with every key and its entry, in key order.
    pub(crate) fn for_each(&self, mut f: impl FnMut(&[u8], &Entry)) {
        fn walk(node: &Node, f: &mut impl FnMut(&[u8], &Entry)) {
            match node {
                Node::Leaf { keys, entries } => {
                    for (i, entry) in entries.iter().enumerate() {
                        f(keys.get(i), entry);
                    }
                }
                Node::Branch { children, .. } => children.iter().for_each(|c| walk(c, f)),
            }
        }
        walk(&self.root, &mut f);
    }

    /// The leaf holding the least key within `lower`, and where that key
    /// is in it.
    fn first_from(&self, lower: Bound<&[u8]>) -> Option<At<'_>> {
        let mut path: Vec<(&[Arc<Node>], usize)> = Vec::new();
        let mut node = &*self.root;
        loop {
            match node {
                Node::Branch { keys, children } => {
                    let i = match lower {
                        Bound::Unbounded => 0,
                        Bound::Included(key) | Bound::Excluded(key) => keys.rank(key),
                    };
                    path.push((children, i));
                    node = &children[i];
                }
                Node::Leaf { keys, entries } => {
                    let at = keys.first_within(lower);
                    if at < entries.len() {
                        return Some((keys, entries, at));
                    }
                    // Every key here is below it: the next leaf's first.
                    let (children, i) = loop {
                        let (children, i) = path.pop()?;
                        if i + 1 < children.len() {
                            break (children, i + 1);
                        }
                    };
                    node = &children[i];
                    while let Node::Branch { children, .. } = node {
                        node = &children[0];
                    }
                    let Node::Leaf { keys, entries } = node else {
                        unreachable!("the descent ends at a leaf");
                    };
                    return Some((keys, entries, 0));
                }
            }
        }
    }

    /// The leaf holding the greatest key within `upper`, and how many of
    /// its keys are within it.
    fn last_from(&self, upper: Bound<&[u8]>) -> Option<At<'_>> {
        let mut path: Vec<(&[Arc<Node>], usize)> = Vec::new();
        let mut node = &*self.root;
        loop {
            match node {
                Node::Branch { keys, children } => {
                    let i = match upper {
                        Bound::Unbounded => children.len() - 1,
                        Bound::Included(key) | Bound::Excluded(key) => keys.rank(key),
                    };
                    path.push((children, i));
                    node = &children[i];
                }
                Node::Leaf { keys, entries } => {
                    let within = keys.within(upper);
                    if within > 0 {
                        return Some((keys, entries, within));
                    }
                    let (children, i) = loop {
                        let (children, i) = path.pop()?;
                        if i > 0 {
                            break (children, i - 1);
                        }
                    };
                    node = &children[i];
                    while let Node::Branch { children, .. } = node {
                        node = &children[children.len() - 1];
                    }
                    let Node::Leaf { keys, entries } = node else {
                        unreachable!("the descent ends at a leaf");
                    };
                    return Some((keys, entries, entries.len()));
                }
            }
        }
    }

    /// The least key within both bounds, and its entry.
    pub(crate) fn first_in(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Option<(Box<[u8]>, Entry)> {
        #[cfg(test)]
        DESCENTS.with(|d| d.set(d.get() + 1));
        let (keys, entries, at) = self.first_from(lower)?;
        (at < keys.within(upper)).then(|| (Box::from(keys.get(at)), entries[at]))
    }

    /// The greatest key within both bounds, and its entry.
    pub(crate) fn last_in(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Option<(Box<[u8]>, Entry)> {
        #[cfg(test)]
        DESCENTS.with(|d| d.set(d.get() + 1));
        let (keys, entries, to) = self.last_from(upper)?;
        let at = to - 1;
        (at >= keys.first_within(lower)).then(|| (Box::from(keys.get(at)), entries[at]))
    }

    /// Adds to `out`, least first, the keys and entries within both
    /// bounds of the leaf holding the least key within `lower`.
    pub(crate) fn fill_front(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        out: &mut Vec<(Box<[u8]>, Entry)>,
    ) {
        let Some((keys, entries, from)) = self.first_from(lower) else {
            return;
        };
        let to = keys.within(upper).max(from);
        out.extend((from..to).map(|i| (Box::from(keys.get(i)), entries[i])));
    }

    /// Adds to `out`, greatest first, the keys and entries within both
    /// bounds of the leaf holding the greatest key within `upper`.
    pub(crate) fn fill_back(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        out: &mut Vec<(Box<[u8]>, Entry)>,
    ) {
        let Some((keys, entries, to)) = self.last_from(upper) else {
            return;
        };
        let from = keys.first_within(lower).min(to);
        out.extend(
            (from..to)
                .rev()
                .map(|i| (Box::from(keys.get(i)), entries[i])),
        );
    }

    /// Points each entry at an old offset in `moved` at the new one beside
    /// it, in up to `leaves` leaves from the one holding the least key
    /// within `lower`. `moved` is in order of old offset. Copies only the
    /// leaves it changes and the paths to them. Returns the greatest key
    /// it looked at, unless it reached the last leaf, and the bytes of the
    /// records whose entries it moved.
    pub(crate) fn repoint(
        &mut self,
        lower: Bound<&[u8]>,
        leaves: usize,
        moved: &[(u64, u64)],
    ) -> (Option<Box<[u8]>>, u64) {
        let new_offset = |offset: u64| {
            moved
                .binary_search_by_key(&offset, |&(old, _)| old)
                .ok()
                .map(|i| moved[i].1)
        };
        let mut changed = Vec::new();
        let mut looked: Option<Box<[u8]>> = None;
        for _ in 0..leaves {
            let at = match &looked {
                None => self.first_from(lower),
                Some(key) => self.first_from(Bound::Excluded(key)),
            };
            let Some((keys, entries, _)) = at else {
                looked = None;
                break;
            };
            if entries.iter().any(|e| new_offset(e.offset).is_some()) {
                changed.push(Box::<[u8]>::from(keys.get(0)));
            }
            looked = Some(Box::from(keys.last()));
        }
        let mut bytes = 0;
        for key in changed {
            let mut node = &mut self.root;
            loop {
                match Arc::make_mut(node) {
                    Node::Branch { keys, children } => node = &mut children[keys.rank(&key)],
                    Node::Leaf { entries, .. } => {
                        for entry in entries {
                            if let Some(offset) = new_offset(entry.offset) {
                                entry.offset = offset;
                                bytes += entry.record_len();
                            }
                        }
                        break;
                    }
                }
            }
        }
        (looked, bytes)
    }

    /// One tree of `trees`, which hold keys in ranges that don't overlap,
    /// in key order: their leaves, under new branches.
    fn concat(trees: Vec<Tree>) -> Tree {
        fn leaves(node: &Arc<Node>, out: &mut Vec<Arc<Node>>) {
            match &**node {
                Node::Leaf { entries, .. } if entries.is_empty() => {}
                Node::Leaf { .. } => out.push(Arc::clone(node)),
                Node::Branch { children, .. } => children.iter().for_each(|c| leaves(c, out)),
            }
        }
        let len = trees.iter().map(|t| t.len).sum();
        let mut level = Vec::new();
        for tree in &trees {
            leaves(&tree.root, &mut level);
        }
        drop(trees);
        while level.len() > 1 {
            let groups = level.len().div_ceil(MAX);
            let (each, more) = (level.len() / groups, level.len() % groups);
            let mut nodes = level.into_iter();
            level = (0..groups)
                .map(|g| {
                    let children: Vec<Arc<Node>> =
                        nodes.by_ref().take(each + usize::from(g < more)).collect();
                    let mut keys = Keys::default();
                    for child in &children[1..] {
                        keys.push(child.first_key());
                    }
                    Arc::new(Node::Branch { keys, children })
                })
                .collect();
        }
        Tree {
            root: level.pop().unwrap_or_else(|| Arc::new(Node::empty())),
            len,
        }
    }
}

/// The index `open`, `verify` and `repair` build from the log: trees over
/// ranges of keys, so threads can apply changes to them at once, joined
/// into one by `finish`.
pub(crate) struct Index {
    parts: Vec<Tree>,
    /// The least key of each part after the first.
    splitters: Vec<Box<[u8]>>,
}

/// Parts per thread, so a range that takes more changes than the rest
/// holds up one thread for less of the window.
const PARTS_PER_THREAD: usize = 4;

impl Index {
    pub(crate) fn new() -> Index {
        Index {
            parts: vec![Tree::default()],
            splitters: Vec::new(),
        }
    }

    fn part(&self, key: &[u8]) -> usize {
        self.splitters.partition_point(|s| **s <= *key)
    }

    #[cfg(test)]
    pub(crate) fn get(&self, key: &[u8]) -> Option<Entry> {
        self.parts[self.part(key)].get(key)
    }

    pub(crate) fn insert(&mut self, key: &[u8], entry: Entry) -> Option<Entry> {
        let part = self.part(key);
        self.parts[part].insert(key, entry)
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let part = self.part(key);
        self.parts[part].remove(key)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> u64 {
        self.parts.iter().map(Tree::len).sum()
    }

    #[cfg(test)]
    pub(crate) fn for_each(&self, mut f: impl FnMut(&[u8], &Entry)) {
        for part in &self.parts {
            part.for_each(&mut f);
        }
    }

    pub(crate) fn finish(self) -> Tree {
        Tree::concat(self.parts)
    }

    /// Splits the keys into ranges at keys sampled from `changes`, so each
    /// takes about as many of them, the first time changes are applied on
    /// more than one thread. Later keys that fall elsewhere than these did
    /// cost only threads.
    fn split(&mut self, threads: usize, changes: &[(&[u8], Option<Entry>)]) {
        let parts = threads * PARTS_PER_THREAD;
        let step = (changes.len() / (parts * 16)).max(1);
        let mut sample: Vec<&[u8]> = changes.iter().step_by(step).map(|&(k, _)| k).collect();
        sample.sort_unstable();
        sample.dedup();
        if sample.len() < parts {
            return;
        }
        self.splitters = (1..parts)
            .map(|p| Box::from(sample[p * sample.len() / parts]))
            .collect();
        let whole = mem::take(&mut self.parts).pop().expect("one part");
        self.parts = vec![Tree::default(); parts];
        whole.for_each(|key, entry| {
            self.insert(key, *entry);
        });
    }

    /// Applies `changes` in order, an insert for `Some` and a remove for
    /// `None`, with the result of applying them one after another. On up to
    /// `threads` threads, each applying the changes that fall in its own
    /// ranges of keys. Every change to a key falls in the same range, so
    /// each key's changes still apply in order.
    pub(crate) fn apply_in_order(&mut self, threads: usize, changes: &[(&[u8], Option<Entry>)]) {
        if threads > 1 && self.splitters.is_empty() {
            self.split(threads, changes);
        }
        let apply = |tree: &mut Tree, key: &[u8], change: &Option<Entry>| match change {
            Some(entry) => {
                tree.insert(key, *entry);
            }
            None => {
                tree.remove(key);
            }
        };
        if threads <= 1 || self.splitters.is_empty() {
            for (key, change) in changes {
                let part = self.part(key);
                apply(&mut self.parts[part], key, change);
            }
            return;
        }
        let routes: Vec<usize> = changes.iter().map(|(key, _)| self.part(key)).collect();
        let mut owned: Vec<Vec<&mut Tree>> = (0..threads).map(|_| Vec::new()).collect();
        for (part, tree) in self.parts.iter_mut().enumerate() {
            owned[part % threads].push(tree);
        }
        let routes = &routes;
        thread::scope(|scope| {
            for (thread, mut trees) in owned.into_iter().enumerate() {
                scope.spawn(move || {
                    let mut mine: Vec<usize> = (0..changes.len())
                        .filter(|&i| routes[i] % threads == thread)
                        .collect();
                    // In key order, which keeps each key's changes in
                    // theirs, so the next change is near the last.
                    mine.sort_by_key(|&i| changes[i].0);
                    for i in mine {
                        let (key, change) = &changes[i];
                        apply(trees[routes[i] / threads], key, change);
                    }
                });
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::RangeBounds;

    use proptest::prelude::*;

    use super::*;

    fn entry(offset: u64) -> Entry {
        Entry {
            offset,
            value_len: 1,
            key_len: 1,
        }
    }

    /// Checks the shape every change must keep, and returns the depth.
    fn check_node(node: &Node, root: bool, lower: Option<&[u8]>, upper: Option<&[u8]>) -> usize {
        let keys = match node {
            Node::Leaf { keys, entries } => {
                assert_eq!(keys.len(), entries.len());
                keys
            }
            Node::Branch { keys, children } => {
                assert_eq!(keys.len() + 1, children.len());
                assert!(children.len() >= 2, "a branch of one child");
                keys
            }
        };
        assert!(node.len() <= MAX, "{} in a node", node.len());
        assert!(root || node.len() >= 1, "an empty node below the root");
        for i in 0..keys.len() {
            assert_eq!(keys.heads[i], head(keys.get(i)));
            if i > 0 {
                assert!(keys.get(i - 1) < keys.get(i), "keys out of order");
            }
            assert!(lower.is_none_or(|lower| keys.get(i) >= lower));
            assert!(upper.is_none_or(|upper| keys.get(i) < upper));
        }
        let Node::Branch { keys, children } = node else {
            return 1;
        };
        let depths: Vec<usize> = children
            .iter()
            .enumerate()
            .map(|(i, child)| {
                let lower = if i == 0 { lower } else { Some(keys.get(i - 1)) };
                let upper = if i == keys.len() {
                    upper
                } else {
                    Some(keys.get(i))
                };
                check_node(child, false, lower, upper)
            })
            .collect();
        assert!(
            depths.iter().all(|&d| d == depths[0]),
            "leaves at depths {depths:?}"
        );
        depths[0] + 1
    }

    fn check(tree: &Tree, model: &BTreeMap<Vec<u8>, Entry>) {
        check_node(&tree.root, true, None, None);
        assert_eq!(tree.len(), model.len() as u64);
        let mut all = Vec::new();
        tree.for_each(|k, e| all.push((k.to_vec(), *e)));
        let expected: Vec<(Vec<u8>, Entry)> = model.iter().map(|(k, e)| (k.clone(), *e)).collect();
        assert_eq!(all, expected);
    }

    /// Keys from a small alphabet and of a few lengths, so they share
    /// heads and prefixes, and keys whose heads tie: one is the other's
    /// first 8 bytes, or they differ only past them.
    fn key() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            4 => prop::collection::vec(0..4u8, 1..12),
            4 => (0..3000u32).prop_map(|i| format!("{i:05}").into_bytes()),
            2 => (0..300u16).prop_map(|i| [&b"abcdefgh"[..], &i.to_be_bytes()].concat()),
            1 => prop::sample::select(vec![
                b"abcdefg".to_vec(),
                b"abcdefgh".to_vec(),
                b"abcdefgh\0".to_vec(),
                vec![0],
                vec![0, 0],
                vec![0; 8],
                vec![0; 9],
                vec![255; 9],
            ]),
        ]
    }

    #[derive(Debug, Clone)]
    enum Change {
        Insert(Vec<u8>, u64),
        Remove(Vec<u8>),
        /// Keys `from` to `from + n` as 2 big-endian bytes, going up or
        /// down, all set or all removed.
        Run {
            from: u16,
            n: u16,
            up: bool,
            remove: bool,
        },
        Snapshot,
        /// A walk of the keys within two bounds, from the front or back as
        /// each `bool` says, then from the front.
        Range(Option<(Vec<u8>, bool)>, Option<(Vec<u8>, bool)>, Vec<bool>),
    }

    fn change() -> impl Strategy<Value = Change> {
        let bound = || prop::option::of((key(), any::<bool>()));
        prop_oneof![
            8 => (key(), any::<u64>()).prop_map(|(k, o)| Change::Insert(k, o)),
            6 => key().prop_map(Change::Remove),
            2 => (0..600u16, 1..400u16, any::<bool>(), any::<bool>())
                .prop_map(|(from, n, up, remove)| Change::Run { from, n, up, remove }),
            1 => Just(Change::Snapshot),
            2 => (bound(), bound(), prop::collection::vec(any::<bool>(), 0..60))
                .prop_map(|(lower, upper, sides)| Change::Range(lower, upper, sides)),
        ]
    }

    fn bound(b: &Option<(Vec<u8>, bool)>) -> Bound<Vec<u8>> {
        match b {
            None => Bound::Unbounded,
            Some((k, true)) => Bound::Included(k.clone()),
            Some((k, false)) => Bound::Excluded(k.clone()),
        }
    }

    fn as_ref(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
        bound.as_ref().map(Vec::as_slice)
    }

    /// The keys within the bounds, a leaf at a time from whichever end
    /// each of `sides` says, then from the front.
    fn walk(
        tree: &Tree,
        mut lower: Bound<Vec<u8>>,
        mut upper: Bound<Vec<u8>>,
        sides: &[bool],
    ) -> Vec<Vec<u8>> {
        let (mut front, mut back) = (Vec::new(), Vec::new());
        let mut buffer = Vec::new();
        for from_front in sides.iter().copied().chain(std::iter::repeat(true)) {
            buffer.clear();
            if from_front {
                tree.fill_front(as_ref(&lower), as_ref(&upper), &mut buffer);
            } else {
                tree.fill_back(as_ref(&lower), as_ref(&upper), &mut buffer);
            }
            let Some((last, _)) = buffer.last() else {
                break;
            };
            let last = Bound::Excluded(last.to_vec());
            let keys = buffer.iter().map(|(k, _)| k.to_vec());
            if from_front {
                front.extend(keys);
                lower = last;
            } else {
                back.extend(keys);
                upper = last;
            }
        }
        back.reverse();
        front.extend(back);
        front
    }

    proptest! {
        #[test]
        fn a_tree_matches_a_map_after_every_change_and_its_old_versions_never_change(
            changes in prop::collection::vec(change(), 1..600),
        ) {
            let mut tree = Tree::default();
            let mut model = BTreeMap::new();
            let mut versions: Vec<(Tree, BTreeMap<Vec<u8>, Entry>)> = Vec::new();
            for change in &changes {
                match change {
                    Change::Insert(k, o) => {
                        prop_assert_eq!(tree.insert(k, entry(*o)), model.insert(k.clone(), entry(*o)));
                    }
                    Change::Remove(k) => prop_assert_eq!(tree.remove(k), model.remove(k)),
                    Change::Run { from, n, up, remove } => {
                        for j in 0..*n {
                            let i = if *up { from.wrapping_add(j) } else { from.wrapping_sub(j) };
                            let k = i.to_be_bytes().to_vec();
                            if *remove {
                                prop_assert_eq!(tree.remove(&k), model.remove(&k));
                            } else {
                                let e = entry(i.into());
                                prop_assert_eq!(tree.insert(&k, e), model.insert(k, e));
                            }
                        }
                    }
                    Change::Snapshot => versions.push((tree.clone(), model.clone())),
                    Change::Range(lower, upper, sides) => {
                        let (lower, upper) = (bound(lower), bound(upper));
                        let expected: Vec<Vec<u8>> = model
                            .keys()
                            .filter(|k| (as_ref(&lower), as_ref(&upper)).contains(k.as_slice()))
                            .cloned()
                            .collect();
                        let first = tree.first_in(as_ref(&lower), as_ref(&upper));
                        let last = tree.last_in(as_ref(&lower), as_ref(&upper));
                        prop_assert_eq!(first.map(|(k, e)| (k.to_vec(), e)), expected.first().map(|k| (k.clone(), model[k])));
                        prop_assert_eq!(last.map(|(k, e)| (k.to_vec(), e)), expected.last().map(|k| (k.clone(), model[k])));
                        prop_assert_eq!(walk(&tree, lower, upper, sides), expected);
                    }
                }
                check(&tree, &model);
            }
            for (tree, model) in &versions {
                check(tree, model);
            }
        }

        #[test]
        fn an_index_matches_a_map_after_every_window_on_any_threads(
            base in prop::collection::vec((key(), any::<u64>()), 0..300),
            changes in prop::collection::vec((key(), prop::option::of(any::<u64>())), 0..3000),
            window in 1..1500usize,
            threads in 1..6usize,
            vary in any::<bool>(),
        ) {
            let mut model = BTreeMap::new();
            let mut index = Index::new();
            for (k, o) in &base {
                prop_assert_eq!(index.insert(k, entry(*o)), model.insert(k.clone(), entry(*o)));
            }
            let changes: Vec<(&[u8], Option<Entry>)> =
                changes.iter().map(|(k, o)| (k.as_slice(), o.map(entry))).collect();
            for (n, window) in changes.chunks(window).enumerate() {
                index.apply_in_order(if vary { 1 + n % threads } else { threads }, window);
                for (k, change) in window {
                    match change {
                        Some(e) => model.insert(k.to_vec(), *e),
                        None => model.remove(*k),
                    };
                }
                let mut all = Vec::new();
                index.for_each(|k, e| all.push((k.to_vec(), *e)));
                let expected: Vec<(Vec<u8>, Entry)> =
                    model.iter().map(|(k, e)| (k.clone(), *e)).collect();
                prop_assert_eq!(all, expected);
                prop_assert_eq!(index.len(), model.len() as u64);
            }
            check(&index.finish(), &model);
        }

        #[test]
        fn fills_from_either_end_give_every_key_in_a_range_once(
            keys in prop::collection::btree_set(key(), 0..800),
            lower in prop::option::of((key(), any::<bool>())),
            upper in prop::option::of((key(), any::<bool>())),
            sides in prop::collection::vec(any::<bool>(), 0..900),
        ) {
            let mut tree = Tree::default();
            for (i, k) in keys.iter().enumerate() {
                tree.insert(k, entry(i as u64));
            }
            let (mut lower, mut upper) = (bound(&lower), bound(&upper));
            let expected: Vec<Vec<u8>> = keys
                .iter()
                .filter(|k| (as_ref(&lower), as_ref(&upper)).contains(k.as_slice()))
                .cloned()
                .collect();
            let (mut front, mut back) = (Vec::new(), Vec::new());
            let mut buffer = Vec::new();
            for &from_front in sides.iter().chain(std::iter::repeat_n(&true, 900)) {
                buffer.clear();
                if from_front {
                    tree.fill_front(as_ref(&lower), as_ref(&upper), &mut buffer);
                } else {
                    tree.fill_back(as_ref(&lower), as_ref(&upper), &mut buffer);
                }
                let Some((k, _)) = buffer.first() else { break };
                let k = k.to_vec();
                if from_front {
                    lower = Bound::Excluded(k.clone());
                    front.push(k);
                } else {
                    upper = Bound::Excluded(k.clone());
                    back.push(k);
                }
            }
            back.reverse();
            front.extend(back);
            prop_assert_eq!(front, expected);
        }
    }

    fn leaves(node: &Node) -> usize {
        match node {
            Node::Leaf { .. } => 1,
            Node::Branch { children, .. } => children.iter().map(|c| leaves(c)).sum(),
        }
    }

    /// A full branch that takes a child at its end, as every load in key
    /// order past `MAX` to a power does.
    fn loaded(n: usize) -> (Tree, BTreeMap<Vec<u8>, Entry>) {
        let mut tree = Tree::default();
        let mut model = BTreeMap::new();
        for i in 0..n as u32 {
            tree.insert(&i.to_be_bytes(), entry(i.into()));
            model.insert(i.to_be_bytes().to_vec(), entry(i.into()));
        }
        (tree, model)
    }

    /// Pops every key from one end, as `pop_first` and `pop_last` do,
    /// checking the shape after each.
    fn pop_all(mut tree: Tree, mut model: BTreeMap<Vec<u8>, Entry>, front: bool) {
        loop {
            let found = if front {
                tree.first_in(Bound::Unbounded, Bound::Unbounded)
            } else {
                tree.last_in(Bound::Unbounded, Bound::Unbounded)
            };
            let expected = if front {
                model.pop_first()
            } else {
                model.pop_last()
            };
            assert_eq!(found.as_ref().map(|(k, e)| (k.to_vec(), *e)), expected);
            let Some((key, entry)) = found else {
                break;
            };
            assert_eq!(tree.remove(&key), Some(entry));
            check(&tree, &model);
        }
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn popping_every_key_from_either_end_keeps_the_shape() {
        let sizes = [
            0,
            1,
            2,
            MIN - 1,
            MIN,
            MAX,
            MAX + 1,
            MAX * MAX,
            MAX * MAX + 1,
        ];
        for n in sizes.into_iter().chain([MAX * MAX * MAX + 1]) {
            for front in [true, false] {
                let (tree, model) = loaded(n);
                pop_all(tree, model, front);
                let mut tree = Tree::default();
                let mut model = BTreeMap::new();
                let mut i: u32 = 1;
                for _ in 0..n {
                    i = i.wrapping_mul(2_654_435_761).wrapping_add(1);
                    tree.insert(&i.to_be_bytes(), entry(i.into()));
                    model.insert(i.to_be_bytes().to_vec(), entry(i.into()));
                }
                check(&tree, &model);
                pop_all(tree, model, front);
            }
        }
    }

    #[test]
    fn a_load_in_key_order_past_a_full_branch_leaves_no_branch_of_one_child() {
        for n in [MAX * MAX + 1, MAX * MAX * MAX + 1] {
            let (tree, model) = loaded(n);
            check(&tree, &model);
        }
    }

    #[test]
    fn the_last_key_of_a_load_in_key_order_past_a_full_branch_can_be_removed() {
        for n in [MAX * MAX + 1, MAX * MAX * MAX + 1] {
            let (mut tree, mut model) = loaded(n);
            let last = (n as u32 - 1).to_be_bytes();
            assert_eq!(tree.remove(&last), model.remove(last.as_slice()));
            check(&tree, &model);
        }
    }

    #[test]
    fn a_load_in_key_order_leaves_full_leaves() {
        let mut tree = Tree::default();
        for i in 0..10_000u32 {
            tree.insert(&i.to_be_bytes(), entry(i.into()));
        }
        assert_eq!(leaves(&tree.root), 10_000usize.div_ceil(MAX));
    }

    #[test]
    fn a_change_copies_only_the_path_to_it() {
        let mut tree = Tree::default();
        for i in 0..10_000u32 {
            tree.insert(&i.to_be_bytes(), entry(i.into()));
        }
        let old = tree.clone();
        tree.insert(&5u32.to_be_bytes(), entry(1));
        let (Node::Branch { children: a, .. }, Node::Branch { children: b, .. }) =
            (&*old.root, &*tree.root)
        else {
            panic!("10,000 keys take more than a leaf");
        };
        let shared = a.iter().zip(b).filter(|(a, b)| Arc::ptr_eq(a, b)).count();
        assert_eq!(shared, a.len() - 1);
        assert_eq!(old.get(&5u32.to_be_bytes()), Some(entry(5)));
        assert_eq!(tree.get(&5u32.to_be_bytes()), Some(entry(1)));
    }

    #[test]
    fn repoint_moves_entries_still_at_old_offsets_a_run_of_leaves_at_a_time() {
        let mut tree = Tree::default();
        for i in 0..1_000u64 {
            tree.insert(&i.to_be_bytes(), entry(i * 10));
        }
        // A write moved key 4 before the repoint.
        tree.insert(&4u64.to_be_bytes(), entry(77_777));
        let moved: Vec<(u64, u64)> = (0..1_000u64)
            .step_by(2)
            .map(|i| (i * 10, 100_000 + i * 10))
            .collect();
        let before = tree.clone();
        let mut resume: Option<Box<[u8]>> = None;
        let mut bytes = 0;
        let mut runs = 0;
        loop {
            let lower = match &resume {
                None => Bound::Unbounded,
                Some(key) => Bound::Excluded(&**key),
            };
            let (next, moved_bytes) = tree.repoint(lower, 3, &moved);
            bytes += moved_bytes;
            runs += 1;
            resume = next;
            if resume.is_none() {
                break;
            }
        }
        let leaves = leaves(&tree.root);
        assert_eq!(runs, leaves / 3 + 1);
        assert_eq!(bytes, 499 * entry(0).record_len());
        for i in 0..1_000u64 {
            let was = if i == 4 { 77_777 } else { i * 10 };
            let now = if i % 2 == 0 && i != 4 {
                100_000 + i * 10
            } else {
                was
            };
            assert_eq!(tree.get(&i.to_be_bytes()).unwrap().offset, now, "key {i}");
            assert_eq!(before.get(&i.to_be_bytes()).unwrap().offset, was, "key {i}");
        }
    }

    #[test]
    fn apply_in_order_on_many_threads_ends_as_one_change_after_another_would() {
        let keys: Vec<[u8; 4]> = (0..5_000u32)
            .map(|i| i.wrapping_mul(2_654_435_761).to_be_bytes())
            .collect();
        let mut changes: Vec<(&[u8], Option<Entry>)> = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            changes.push((key, Some(entry(i as u64))));
        }
        for (i, key) in keys.iter().enumerate().step_by(2) {
            changes.push((key, None));
            if i % 4 == 0 {
                changes.push((key, Some(entry(10_000 + i as u64))));
            }
        }
        changes.push((b"older", None));
        let mut expected = BTreeMap::new();
        expected.insert(b"older".to_vec(), entry(3));
        expected.insert(b"kept".to_vec(), entry(4));
        for (key, change) in &changes {
            match change {
                Some(e) => expected.insert(key.to_vec(), *e),
                None => expected.remove(*key),
            };
        }
        for threads in [1, 3, 8] {
            let mut index = Index::new();
            index.insert(b"older", entry(3));
            index.insert(b"kept", entry(4));
            for window in changes.chunks(4_000) {
                index.apply_in_order(threads, window);
            }
            let parts = if threads == 1 {
                1
            } else {
                threads * PARTS_PER_THREAD
            };
            assert_eq!(index.parts.len(), parts, "{threads} threads");
            assert_eq!(index.len(), 3_751, "{threads} threads");
            assert_eq!(index.get(b"kept"), Some(entry(4)));
            check(&index.finish(), &expected);
        }
    }

    #[test]
    fn concat_of_nothing_is_an_empty_tree() {
        let tree = Tree::concat(vec![Tree::default(), Tree::default()]);
        assert_eq!(tree.get(b"a"), None);
        check(&tree, &BTreeMap::new());
    }

    #[test]
    fn an_entry_is_16_bytes() {
        assert_eq!(size_of::<Entry>(), 16);
    }
}
