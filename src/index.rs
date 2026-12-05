//! The in-memory index (DESIGN.md, Index): where each live key's latest
//! Set record sits in the log, in key order.
//!
//! A persistent B+tree. Nodes are shared between versions through `Arc`s,
//! and a change copies only the nodes on the path to what it changes that
//! another version still holds, so a version is an `Arc` of its root and
//! a snapshot costs O(1).
//!
//! Each node packs its keys into one buffer, with where each ends and, as
//! a big-endian `u64`, its head: its first 8 bytes past the prefix every
//! key of the node shares. A search compares the prefix once, then heads,
//! and reads a key's bytes only when two heads tie.

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::atomic::{self, AtomicU64};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::{mem, thread};

use crate::Error;
use crate::record::{self, Fields};

mod cache;
mod checkpoint;
mod free;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod meta;
mod page;
mod pager;
#[cfg(test)]
mod reference;

pub(crate) use checkpoint::{Checkpoints, Clean, Frozen, OnDisk};
use page::PageRef;
pub(crate) use pager::Holding;
#[cfg(test)]
pub(crate) use pager::Pager;
#[cfg(test)]
pub(crate) use pager::write_out;

/// The first page of `tally.index` a node can take.
#[cfg(test)]
pub(crate) const FIRST_PAGE: u32 = page::FIRST_DATA;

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
    /// Compares in a search whose heads tied, so the keys' bytes were read.
    static TIES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Leaves a walk, a lookup by key or a repoint reached.
    pub(crate) static LEAVES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reached_leaf() {
    LEAVES.with(|l| l.set(l.get() + 1));
}

/// The bytes of a page of `tally.index`, which bound each node. Small
/// under test and fuzzing, so a few hundred keys reach the depths and
/// full branches that at 4 KiB take millions.
#[cfg(not(any(test, fuzzing)))]
const PAGE_SIZE: usize = 4096;
#[cfg(any(test, fuzzing))]
const PAGE_SIZE: usize = page::MIN_PAGE;

/// How many keys of `key_len` bytes a full leaf holds.
#[cfg(test)]
pub(crate) fn leaf_holds(key_len: usize) -> usize {
    (1..)
        .take_while(|&n| page::leaf_size(n, n * key_len) <= PAGE_SIZE)
        .last()
        .expect("a page holds a key")
}

/// The keys of one node, in order.
#[derive(Debug, Clone, Default)]
struct Keys {
    heads: Vec<u64>,
    bytes: Vec<u8>,
    ends: Vec<u32>,
    /// How many leading bytes of the first key every key shares. A split
    /// or a merge makes it all they share. An insert only shortens it and a
    /// removal keeps it, so once a removal has left the keys sharing more,
    /// it can stay below all they share until the next split or merge.
    prefix: usize,
}

/// A node's vectors grow by doubling up to `SMALL` bytes and by `STEP`
/// bytes past it. A node is about a page, so doubling to fit one more
/// entry would leave up to half of a vector unused until the node splits.
const SMALL: usize = 1024;
const STEP: usize = 512;

/// Makes room in `v` for `more`.
fn grow<T>(v: &mut Vec<T>, more: usize) {
    let needed = v.len() + more;
    if needed <= v.capacity() {
        return;
    }
    let size = size_of::<T>().max(1);
    let doubled = (v.capacity() * 2).max(needed).max(4);
    let target = if doubled * size <= SMALL {
        doubled
    } else {
        (needed * size).next_multiple_of(STEP) / size
    };
    v.reserve_exact(target - v.len());
}

/// How many leading bytes `a` and `b` share.
fn shared(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(a, b)| a == b).count()
}

fn head(key: &[u8]) -> u64 {
    if let Some(first) = key.first_chunk::<8>() {
        return u64::from_be_bytes(*first);
    }
    let mut bytes = [0u8; 8];
    bytes[..key.len()].copy_from_slice(key);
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

    /// The bytes every key starts with.
    fn common(&self) -> &[u8] {
        &self.bytes[..self.prefix]
    }

    fn search(&self, key: &[u8]) -> Result<usize, usize> {
        let p = self.prefix;
        for (i, &c) in self.common().iter().enumerate() {
            match key.get(i) {
                Some(&k) if k == c => {}
                Some(&k) if k > c => return Err(self.len()),
                _ => return Err(0),
            }
        }
        let rest = &key[p..];
        let head = head(rest);
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            #[cfg(test)]
            if self.heads[mid] == head {
                TIES.with(|ties| ties.set(ties.get() + 1));
            }
            match self.heads[mid]
                .cmp(&head)
                .then_with(|| self.get(mid)[p..].cmp(rest))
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
        let sharing = match self.len() {
            0 => key.len(),
            _ => shared(key, self.common()),
        };
        let at = self.start(i);
        let n = key.len();
        let old = self.bytes.len();
        grow(&mut self.bytes, n);
        grow(&mut self.ends, 1);
        grow(&mut self.heads, 1);
        self.bytes.resize(old + n, 0);
        self.bytes.copy_within(at..old, at + n);
        self.bytes[at..at + n].copy_from_slice(key);
        self.ends.insert(i, (at + n) as u32);
        for end in &mut self.ends[i + 1..] {
            *end += n as u32;
        }
        if self.len() == 1 {
            self.prefix = sharing;
            self.heads.insert(i, 0);
        } else if sharing < self.prefix {
            self.heads.insert(i, 0);
            self.set_prefix(sharing);
        } else {
            self.heads.insert(i, head(&key[self.prefix..]));
        }
    }

    /// Takes `prefix` bytes as the prefix, and the heads past it.
    fn set_prefix(&mut self, prefix: usize) {
        self.prefix = prefix;
        for i in 0..self.len() {
            self.heads[i] = head(&self.get(i)[prefix..]);
        }
    }

    /// How many leading bytes all the keys share.
    fn all_share(&self) -> usize {
        match self.len() {
            0 => 0,
            n => shared(self.get(0), self.get(n - 1)),
        }
    }

    /// Takes all the keys share as the prefix.
    fn refresh(&mut self) {
        let prefix = self.all_share();
        if prefix != self.prefix {
            self.set_prefix(prefix);
        }
    }

    fn remove(&mut self, i: usize) {
        let (start, end) = (self.start(i), self.ends[i] as usize);
        self.bytes.drain(start..end);
        self.ends.remove(i);
        for e in &mut self.ends[i..] {
            *e -= (end - start) as u32;
        }
        self.heads.remove(i);
        if self.len() == 0 {
            self.prefix = 0;
        }
    }

    fn replace(&mut self, i: usize, key: &[u8]) {
        self.remove(i);
        self.insert(i, key);
    }

    fn push(&mut self, key: &[u8]) {
        self.insert(self.len(), key);
    }

    /// Takes the keys from `i` on.
    fn split_off(&mut self, i: usize) -> Keys {
        let at = self.start(i);
        let mut right = Keys {
            heads: self.heads.split_off(i),
            bytes: self.bytes.split_off(at),
            ends: self
                .ends
                .split_off(i)
                .into_iter()
                .map(|e| e - at as u32)
                .collect(),
            prefix: self.prefix,
        };
        if right.len() == 0 {
            right.prefix = 0;
        }
        self.refresh();
        right.refresh();
        right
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
        self.set_prefix(self.all_share());
    }
}

/// A node of a tree, and which page it is or replaces.
struct Node {
    body: Body,
    id: Arc<NodeId>,
}

/// A branch has one key fewer than children: key `i` is at most every key
/// in child `i + 1`'s subtree, and above every key in child `i`'s. Every
/// leaf is at the same depth, and only the root may be empty.
#[derive(Clone)]
enum Body {
    Leaf { keys: Keys, entries: Vec<Entry> },
    Branch { keys: Keys, children: Vec<Child> },
}

/// What a checkpoint needs to know of a node in memory: the page a
/// checkpoint wrote it to, if one has, and else the page it replaces,
/// which the checkpoint that writes it frees (DESIGN 6.3).
struct NodeId {
    /// The page and generation a checkpoint wrote it to, packed, or 0.
    written: AtomicU64,
    /// Cut once the checkpoint that wrote it is durable: a node that
    /// replaces it then frees its page, never what it replaced.
    origin: Mutex<Origin>,
    /// The freezes its tree had been through when it was made. A node made
    /// before the last freeze may be in the frozen tree, and be written by
    /// the checkpoint running.
    born: u64,
}

/// The page a node in memory replaces.
#[derive(Clone)]
enum Origin {
    None,
    Page(PageRef),
    /// The page of a node made before the last freeze, which the
    /// checkpoint running may write: that page once it has, else that
    /// node's origin.
    Of(Arc<NodeId>),
}

/// A branch's child: in memory, or a page of `tally.index`, with the
/// branch it holds once read, kept for as long as the node holding it.
/// A leaf's is never filled: leaves go through the pager's cache.
#[derive(Clone)]
enum Child {
    Node(Arc<Node>),
    #[cfg_attr(not(test), allow(dead_code))]
    Page(PageRef, OnceLock<Arc<Node>>),
}

impl Child {
    fn page(at: PageRef, held: Option<Arc<Node>>) -> Child {
        let slot = OnceLock::new();
        if let Some(held) = held {
            let _ = slot.set(held);
        }
        Child::Page(at, slot)
    }
}

/// `NodeId::written` of an empty root a checkpoint took: it has no page,
/// and the page it replaced is freed.
const EMPTY: u64 = u64::MAX;

fn pack(at: PageRef) -> u64 {
    u64::from(at.page) << 32 | u64::from(at.generation)
}

impl NodeId {
    fn new(origin: Origin, born: u64) -> Arc<NodeId> {
        Arc::new(NodeId {
            written: AtomicU64::new(0),
            origin: Mutex::new(origin),
            born,
        })
    }

    /// The id of a node read from page `at`, or kept as it once a
    /// checkpoint wrote it.
    fn clean(at: PageRef) -> Arc<NodeId> {
        Arc::new(NodeId {
            written: AtomicU64::new(pack(at)),
            origin: Mutex::new(Origin::None),
            born: 0,
        })
    }

    fn written(&self) -> Option<PageRef> {
        match self.written.load(atomic::Ordering::Acquire) {
            0 | EMPTY => None,
            packed => Some(PageRef {
                page: (packed >> 32) as u32,
                generation: packed as u32,
            }),
        }
    }

    fn set_written(&self, at: Option<PageRef>) {
        self.written
            .store(at.map_or(0, pack), atomic::Ordering::Release);
    }

    /// Whether a checkpoint wrote it or took it as an empty root.
    fn taken(&self) -> bool {
        self.written.load(atomic::Ordering::Acquire) != 0
    }

    fn set_empty(&self) {
        self.written.store(EMPTY, atomic::Ordering::Release);
    }

    fn origin(&self) -> Origin {
        self.origin
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The checkpoint that took it is durable: what it replaced is freed.
    fn settle(&self) {
        *self.origin.lock().unwrap_or_else(PoisonError::into_inner) = Origin::None;
    }

    /// The origin of a node that replaces this one in a tree that has
    /// been through `epoch` freezes.
    fn replaced(self: &Arc<Self>, epoch: u64) -> Origin {
        if self.born < epoch || self.taken() {
            Origin::Of(Arc::clone(self))
        } else {
            self.origin()
        }
    }
}

impl Origin {
    /// The page it names now.
    fn page(&self) -> Option<PageRef> {
        let mut origin = self.clone();
        loop {
            match origin {
                Origin::None => return None,
                Origin::Page(at) => return Some(at),
                Origin::Of(id) => match id.written.load(atomic::Ordering::Acquire) {
                    0 => origin = id.origin(),
                    EMPTY => return None,
                    _ => return id.written(),
                },
            }
        }
    }
}

/// The node `node` holds, to change: in place if no other version holds
/// it, else a copy put in its place that replaces it. A node a checkpoint
/// wrote is changed only as a node that replaces its page.
fn touch(node: &mut Arc<Node>, epoch: u64) -> &mut Node {
    if Arc::get_mut(node).is_none() {
        let copy = Node {
            body: node.body.clone(),
            id: NodeId::new(node.id.replaced(epoch), epoch),
        };
        *node = Arc::new(copy);
    }
    let node = Arc::get_mut(node).expect("no other version holds it");
    if node.id.taken() {
        node.id = NodeId::new(node.id.replaced(epoch), epoch);
    }
    node
}

/// What a tree's changes unlinked from it since the last freeze, for the
/// next checkpoint to free: a list each version shares the start of, so
/// cloning it is O(1).
#[derive(Clone, Default)]
pub(crate) struct Unlinked(Option<Arc<Link>>);

struct Link {
    gone: Gone,
    next: Option<Arc<Link>>,
}

/// Something unlinked: a node, as the page it is or replaces, or a whole
/// tree, dropped.
#[derive(Clone)]
enum Gone {
    Node(Origin),
    Tree(Tree),
}

impl Drop for Link {
    fn drop(&mut self) {
        let mut next = self.next.take();
        while let Some(link) = next {
            match Arc::try_unwrap(link) {
                Ok(mut link) => next = link.next.take(),
                Err(_) => break,
            }
        }
    }
}

impl Unlinked {
    fn push(&mut self, gone: Gone) {
        if let Gone::Node(Origin::None) = gone {
            return;
        }
        let next = self.0.take();
        self.0 = Some(Arc::new(Link { gone, next }));
    }

    /// Adds `tree`, dropped, so all its pages are freed.
    pub(crate) fn push_tree(&mut self, tree: Tree) {
        self.push(Gone::Tree(tree));
    }

    /// Adds every item of `other`.
    pub(crate) fn append(&mut self, other: Unlinked) {
        for gone in other.items() {
            self.push(gone);
        }
    }

    fn items(&self) -> Vec<Gone> {
        let mut items = Vec::new();
        let mut link = self.0.as_deref();
        while let Some(at) = link {
            items.push(at.gone.clone());
            link = at.next.as_deref();
        }
        items.reverse();
        items
    }
}

/// How many freezes a version of the index came after. The checkpoints
/// keep each one's `Arc`, so they can tell when no version from before a
/// freeze is left (DESIGN 5.2).
#[derive(Debug)]
pub(crate) struct Epoch(pub(crate) u64);

/// Reads the nodes of a tree's pages.
trait Load: Send + Sync {
    /// The node page `at` holds, `height` above the leaves, whose keys
    /// its parent says are at least `lower` and below `upper`.
    fn load(
        &self,
        at: PageRef,
        height: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Arc<Node>, Error>;
}

/// What a read or change needs of its tree besides the nodes.
#[derive(Clone, Copy)]
struct Cx<'t> {
    page_size: usize,
    pages: Option<&'t dyn Load>,
    /// The freezes the tree has been through, which a node it makes is
    /// born at.
    epoch: u64,
}

impl Cx<'_> {
    fn load(
        &self,
        at: PageRef,
        height: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Arc<Node>, Error> {
        self.pages
            .expect("a tree with pages has a pager")
            .load(at, height, lower, upper)
    }
}

impl Child {
    /// The child, read from its page if it is one. A branch read is kept.
    fn node(
        &self,
        cx: Cx<'_>,
        height: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Arc<Node>, Error> {
        match self {
            Child::Node(node) => Ok(Arc::clone(node)),
            Child::Page(at, held) => {
                if let Some(node) = held.get() {
                    return Ok(Arc::clone(node));
                }
                let node = cx.load(*at, height, lower, upper)?;
                if height > 0 {
                    let _ = held.set(Arc::clone(&node));
                }
                Ok(node)
            }
        }
    }

    /// The child, read from its page first if it is one, kept in memory so
    /// it can change: a page becomes a node that replaces it.
    fn node_mut(
        &mut self,
        cx: Cx<'_>,
        height: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<&mut Arc<Node>, Error> {
        if let Child::Page(at, _) = self {
            let at = *at;
            let read = self.node(cx, height, lower, upper)?;
            *self = Child::Node(Arc::new(Node {
                body: read.body.clone(),
                id: NodeId::new(Origin::Page(at), cx.epoch),
            }));
        }
        match self {
            Child::Node(node) => Ok(node),
            Child::Page(..) => unreachable!("read above"),
        }
    }

    /// What a checkpoint frees once this is no longer in its tree.
    fn gone(&self, epoch: u64) -> Gone {
        match self {
            Child::Node(node) => Gone::Node(node.id.replaced(epoch)),
            Child::Page(at, _) => Gone::Node(Origin::Page(*at)),
        }
    }
}

/// The bounds on the keys of child `i` of a branch of `keys` whose own
/// keys are at least `lower` and below `upper`.
fn bounds<'k>(
    keys: &'k Keys,
    i: usize,
    lower: Option<&'k [u8]>,
    upper: Option<&'k [u8]>,
) -> (Option<&'k [u8]>, Option<&'k [u8]>) {
    let lower = if i == 0 { lower } else { Some(keys.get(i - 1)) };
    let upper = if i == keys.len() {
        upper
    } else {
        Some(keys.get(i))
    };
    (lower, upper)
}

impl Node {
    fn new(body: Body, born: u64) -> Node {
        Node {
            body,
            id: NodeId::new(Origin::None, born),
        }
    }

    fn len(&self) -> usize {
        match &self.body {
            Body::Leaf { entries, .. } => entries.len(),
            Body::Branch { children, .. } => children.len(),
        }
    }

    fn empty() -> Node {
        Node::new(
            Body::Leaf {
                keys: Keys::default(),
                entries: Vec::new(),
            },
            0,
        )
    }

    /// The bytes it takes as a page.
    fn size(&self) -> usize {
        match &self.body {
            Body::Leaf { keys, entries } => page::leaf_size(entries.len(), keys.bytes.len()),
            Body::Branch { keys, children } => page::branch_size(children.len(), keys.bytes.len()),
        }
    }

    /// Whether it takes less than a quarter of a page's room, so that it
    /// merges with a neighbour or takes some of its entries.
    fn underfull(&self, page_size: usize) -> bool {
        self.size() - page::HEADER < (page_size - page::HEADER) / 4
    }

    /// Whether it no longer fits a page and can split: into leaves of a key
    /// or more, or branches of 2 children or more.
    fn overfull(&self, page_size: usize) -> bool {
        let least = match &self.body {
            Body::Leaf { .. } => 2,
            Body::Branch { .. } => 4,
        };
        self.size() > page_size && self.len() >= least
    }
}

/// A node split off to the right, and the least key in it.
type Split = Option<(Vec<u8>, Arc<Node>)>;

/// Where to split a leaf of `keys`, 2 or more: past the key at `appended`
/// if it is the last, so a load in key order leaves full leaves behind
/// it, and otherwise where the larger half is least.
fn split_leaf(keys: &Keys, appended: Option<usize>) -> usize {
    let n = keys.len();
    if appended == Some(n - 1) {
        return n - 1;
    }
    let all = keys.bytes.len();
    (1..n)
        .min_by_key(|&at| {
            let left = keys.start(at);
            page::leaf_size(at, left).max(page::leaf_size(n - at, all - left))
        })
        .expect("2 keys or more")
}

/// Where to split a branch of `keys` and `children` children, 4 or more:
/// the child that starts the right half, whose key goes up. Each half
/// keeps 2 children or more: the last 2 if `appended`, as for a leaf, and
/// otherwise where the larger half is least.
fn split_branch(keys: &Keys, children: usize, appended: bool) -> usize {
    let n = children;
    if appended {
        return n - 2;
    }
    let all = keys.bytes.len();
    (2..=n - 2)
        .min_by_key(|&at| {
            let left = keys.start(at - 1);
            let right = all - keys.ends[at - 1] as usize;
            page::branch_size(at, left).max(page::branch_size(n - at, right))
        })
        .expect("4 children or more")
}

fn insert(
    node: &mut Arc<Node>,
    key: &[u8],
    entry: Entry,
    cx: Cx<'_>,
    height: u8,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(Option<Entry>, Split), Error> {
    let node = touch(node, cx.epoch);
    match &mut node.body {
        Body::Leaf { keys, entries } => match keys.search(key) {
            Ok(i) => return Ok((Some(mem::replace(&mut entries[i], entry)), None)),
            Err(i) => {
                keys.insert(i, key);
                grow(entries, 1);
                entries.insert(i, entry);
            }
        },
        Body::Branch { keys, children } => {
            let i = keys.rank(key);
            let (lo, hi) = bounds(keys, i, lower, upper);
            let child = children[i].node_mut(cx, height - 1, lo, hi)?;
            let (old, split) = insert(child, key, entry, cx, height - 1, lo, hi)?;
            let Some((least, right)) = split else {
                return Ok((old, None));
            };
            keys.insert(i, &least);
            grow(children, 1);
            children.insert(i + 1, Child::Node(right));
            if !node.overfull(cx.page_size) {
                return Ok((old, None));
            }
            let Body::Branch { keys, children } = &mut node.body else {
                unreachable!("matched above");
            };
            let appended = i + 2 == children.len();
            return Ok((
                old,
                Some(split_full_branch(keys, children, appended, cx.epoch)),
            ));
        }
    }
    if !node.overfull(cx.page_size) {
        return Ok((None, None));
    }
    let Body::Leaf { keys, entries } = &mut node.body else {
        unreachable!("matched above");
    };
    let appended = keys.search(key).ok();
    let at = split_leaf(keys, appended);
    let right_keys = keys.split_off(at);
    let least = right_keys.get(0).to_vec();
    let right = Body::Leaf {
        keys: right_keys,
        entries: entries.split_off(at),
    };
    keys.shrink();
    entries.shrink_to_fit();
    Ok((None, Some((least, Arc::new(Node::new(right, cx.epoch))))))
}

/// Splits an overfull branch, keeping the left part, and returns the key
/// that goes up and the right part.
fn split_full_branch(
    keys: &mut Keys,
    children: &mut Vec<Child>,
    appended: bool,
    epoch: u64,
) -> (Vec<u8>, Arc<Node>) {
    let at = split_branch(keys, children.len(), appended);
    let right_children = children.split_off(at);
    let mut right_keys = keys.split_off(at - 1);
    let up = right_keys.get(0).to_vec();
    right_keys.remove(0);
    right_keys.refresh();
    keys.shrink();
    children.shrink_to_fit();
    let right = Body::Branch {
        keys: right_keys,
        children: right_children,
    };
    (up, Arc::new(Node::new(right, epoch)))
}

/// Removes `key` below `node`. Every node it could change is read on the
/// way down, the neighbour a child would merge with too, so an error
/// leaves the tree as it was, but the neighbour stays a page unless it
/// merges or shares. A child that shares its entries with a
/// neighbour changes the key between them, which can be longer, so a
/// branch can outgrow its page and split, as an insert splits it. A child
/// merged away goes on `unlinked`.
#[allow(clippy::too_many_arguments)]
fn remove(
    node: &mut Arc<Node>,
    key: &[u8],
    cx: Cx<'_>,
    height: u8,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    unlinked: &mut Unlinked,
) -> Result<(Option<Entry>, Split), Error> {
    let node = touch(node, cx.epoch);
    let Body::Branch { keys, children } = &mut node.body else {
        let Body::Leaf { keys, entries } = &mut node.body else {
            unreachable!("a node is a leaf or a branch");
        };
        let Ok(i) = keys.search(key) else {
            return Ok((None, None));
        };
        keys.remove(i);
        return Ok((Some(entries.remove(i)), None));
    };
    let i = keys.rank(key);
    let l = if i + 1 < children.len() { i } else { i - 1 };
    let other = if i == l { l + 1 } else { l };
    let (lo, hi) = bounds(keys, other, lower, upper);
    let neighbour = children[other].node(cx, height - 1, lo, hi)?;
    let (lo, hi) = bounds(keys, i, lower, upper);
    let child = children[i].node_mut(cx, height - 1, lo, hi)?;
    let (old, split) = remove(child, key, cx, height - 1, lo, hi, unlinked)?;
    let Some(old) = old else {
        return Ok((None, None));
    };
    let underfull = child.underfull(cx.page_size);
    match split {
        Some((least, right)) => {
            keys.insert(i, &least);
            children.insert(i + 1, Child::Node(right));
        }
        None if underfull => {
            // Kept as a page until it changes, so an unchanged neighbour
            // is not written again.
            if let Child::Page(at, _) = &children[other] {
                children[other] = Child::Node(Arc::new(Node {
                    body: neighbour.body.clone(),
                    id: NodeId::new(Origin::Page(*at), cx.epoch),
                }));
            } else {
                drop(neighbour);
            }
            if let Some(merged) = rebalance(keys, children, l, cx) {
                unlinked.push(merged.gone(cx.epoch));
            }
        }
        None => {}
    }
    if !node.overfull(cx.page_size) {
        return Ok((Some(old), None));
    }
    let Body::Branch { keys, children } = &mut node.body else {
        unreachable!("matched above");
    };
    Ok((
        Some(old),
        Some(split_full_branch(keys, children, false, cx.epoch)),
    ))
}

/// The node `child` holds, which a removal read into memory, to change.
fn held(child: &mut Child, epoch: u64) -> &mut Node {
    match child {
        Child::Node(node) => touch(node, epoch),
        Child::Page(..) => unreachable!("a removal reads both neighbours first"),
    }
}

/// Merges children `l` and `l + 1` of a branch, or shares their entries
/// out evenly by bytes if they would not fit in one page. Returns the
/// child merged away, if they merged.
fn rebalance(keys: &mut Keys, children: &mut Vec<Child>, l: usize, cx: Cx<'_>) -> Option<Child> {
    let page_size = cx.page_size;
    let (lefts, rights) = children.split_at_mut(l + 1);
    match (
        &mut held(&mut lefts[l], cx.epoch).body,
        &mut held(&mut rights[0], cx.epoch).body,
    ) {
        (
            Body::Leaf {
                keys: lk,
                entries: le,
            },
            Body::Leaf {
                keys: rk,
                entries: re,
            },
        ) => {
            lk.append(rk);
            le.append(re);
            if page::leaf_size(le.len(), lk.bytes.len()) > page_size && le.len() >= 2 {
                let at = split_leaf(lk, None);
                *rk = lk.split_off(at);
                *re = le.split_off(at);
                keys.replace(l, rk.get(0));
                return None;
            }
        }
        (
            Body::Branch {
                keys: lk,
                children: lc,
            },
            Body::Branch {
                keys: rk,
                children: rc,
            },
        ) => {
            lk.push(keys.get(l));
            lk.append(rk);
            lc.append(rc);
            if page::branch_size(lc.len(), lk.bytes.len()) > page_size && lc.len() >= 4 {
                let at = split_branch(lk, lc.len(), false);
                *rc = lc.split_off(at);
                let mut right_keys = lk.split_off(at - 1);
                keys.replace(l, right_keys.get(0));
                right_keys.remove(0);
                right_keys.refresh();
                *rk = right_keys;
                return None;
            }
        }
        _ => unreachable!("every leaf is at the same depth"),
    }
    keys.remove(l);
    Some(children.remove(l + 1))
}

/// Calls `f` with the keys and entries of the leaf where `key` belongs,
/// and the bound every key in it is below, copying the path to it that
/// another version holds.
fn leaf_mut(
    node: &mut Arc<Node>,
    key: &[u8],
    cx: Cx<'_>,
    height: u8,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    f: &mut impl FnMut(&Keys, &mut [Entry], Option<&[u8]>),
) -> Result<(), Error> {
    match &mut touch(node, cx.epoch).body {
        Body::Branch { keys, children } => {
            let i = keys.rank(key);
            let (lo, hi) = bounds(keys, i, lower, upper);
            let child = children[i].node_mut(cx, height - 1, lo, hi)?;
            leaf_mut(child, key, cx, height - 1, lo, hi, f)
        }
        Body::Leaf { keys, entries } => {
            #[cfg(test)]
            reached_leaf();
            f(keys, entries, upper);
            Ok(())
        }
    }
}

/// The keys and entries of a leaf.
fn leaf(node: &Node) -> (&Keys, &[Entry]) {
    match &node.body {
        Body::Leaf { keys, entries } => (keys, entries),
        Body::Branch { .. } => unreachable!("a descent ends at a leaf"),
    }
}

/// A key and its entry, if one is within the bounds asked for.
pub(crate) type Found = Option<(Box<[u8]>, Entry)>;

/// The greatest key a repoint looked at, unless it reached the last leaf,
/// and the bytes of the records whose entries it moved.
pub(crate) type Repointed = (Option<Box<[u8]>>, u64);

/// A key a compaction copied, the offset of the record copied and the
/// offset of its copy.
pub(crate) type Move = (Box<[u8]>, u64, u64);

/// The branches from a root down, each with the child taken.
type Steps = Vec<(Arc<Node>, usize)>;

/// The bounds on the keys of the child the last of `steps` takes.
fn path_bounds(steps: &Steps) -> (Option<&[u8]>, Option<&[u8]>) {
    let (mut lower, mut upper) = (None, None);
    for (node, i) in steps.iter().rev() {
        let Body::Branch { keys, .. } = &node.body else {
            unreachable!("steps are through branches");
        };
        if lower.is_none() && *i > 0 {
            lower = Some(keys.get(i - 1));
        }
        if upper.is_none() && *i < keys.len() {
            upper = Some(keys.get(*i));
        }
    }
    (lower, upper)
}

/// One version of the index. Cloning it is O(1), and neither copy sees
/// what the other changes afterwards.
#[derive(Clone)]
pub(crate) struct Tree {
    root: Arc<Node>,
    len: u64,
    /// The root's height above the leaves.
    height: u8,
    page_size: usize,
    pages: Option<Arc<dyn Load>>,
    epoch: Arc<Epoch>,
    /// What its changes unlinked since the last freeze.
    unlinked: Unlinked,
}

impl std::fmt::Debug for Tree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tree").field("len", &self.len).finish()
    }
}

impl Default for Tree {
    fn default() -> Self {
        Tree::with_page_size(PAGE_SIZE)
    }
}

impl Tree {
    /// How many ids the root's origin chain holds.
    #[cfg(test)]
    pub(crate) fn origin_depth(&self) -> usize {
        let mut depth = 0;
        let mut origin = self.root.id.origin();
        while let Origin::Of(id) = origin {
            depth += 1;
            origin = id.origin();
        }
        depth
    }

    fn with_page_size(page_size: usize) -> Tree {
        Tree {
            root: Arc::new(Node::empty()),
            len: 0,
            height: 0,
            page_size,
            pages: None,
            epoch: Arc::new(Epoch(0)),
            unlinked: Unlinked::default(),
        }
    }

    /// Table's tree as a checkpoint left it: rooted at page `root` of
    /// height `height`, holding `len` keys, reading pages through `pages`.
    /// Reads the root page.
    fn loaded(
        root: Option<PageRef>,
        height: u8,
        len: u64,
        page_size: usize,
        pages: Arc<dyn Load>,
    ) -> Result<Tree, Error> {
        let mut tree = Tree::with_page_size(page_size);
        if let Some(at) = root {
            tree.root = pages.load(at, height, None, None)?;
            tree.height = height;
            tree.len = len;
        }
        tree.pages = Some(pages);
        Ok(tree)
    }

    fn cx(&self) -> Cx<'_> {
        Cx {
            page_size: self.page_size,
            pages: self.pages.as_deref(),
            epoch: self.epoch.0,
        }
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Whether any of its nodes is on a page.
    pub(crate) fn paged(&self) -> bool {
        self.pages.is_some()
    }

    #[cfg(test)]
    pub(crate) fn height(&self) -> u8 {
        self.height
    }

    pub(crate) fn page_size(&self) -> usize {
        self.page_size
    }

    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Entry>, Error> {
        let mut node = &*self.root;
        loop {
            match &node.body {
                Body::Leaf { keys, entries } => {
                    return Ok(keys.search(key).ok().map(|i| entries[i]));
                }
                Body::Branch { keys, children } => match &children[keys.rank(key)] {
                    Child::Node(child) => node = child,
                    Child::Page(..) => return self.get_paged(key),
                },
            }
        }
    }

    /// `get`, through pages.
    fn get_paged(&self, key: &[u8]) -> Result<Option<Entry>, Error> {
        let mut steps: Steps = Vec::new();
        let mut node = Arc::clone(&self.root);
        while let Body::Branch { keys, .. } = &node.body {
            let i = keys.rank(key);
            steps.push((node, i));
            node = self.step(&steps)?;
        }
        let (keys, entries) = leaf(&node);
        Ok(keys.search(key).ok().map(|i| entries[i]))
    }

    /// The child the last of `steps` takes.
    fn step(&self, steps: &Steps) -> Result<Arc<Node>, Error> {
        let (node, i) = steps.last().expect("a step");
        let Body::Branch { children, .. } = &node.body else {
            unreachable!("steps are through branches");
        };
        let (lower, upper) = path_bounds(steps);
        let height = self.height - steps.len() as u8;
        children[*i].node(self.cx(), height, lower, upper)
    }

    /// Points `key` at `entry`, returning the entry it replaced.
    pub(crate) fn insert(&mut self, key: &[u8], entry: Entry) -> Result<Option<Entry>, Error> {
        let cx = Cx {
            page_size: self.page_size,
            pages: self.pages.as_deref(),
            epoch: self.epoch.0,
        };
        let (old, split) = insert(&mut self.root, key, entry, cx, self.height, None, None)?;
        self.grow(split);
        if old.is_none() {
            self.len += 1;
        }
        Ok(old)
    }

    /// Puts a root above the old one and what split off it, if it split.
    fn grow(&mut self, split: Split) {
        let Some((least, right)) = split else {
            return;
        };
        let mut keys = Keys::default();
        keys.push(&least);
        let left = mem::replace(&mut self.root, Arc::new(Node::empty()));
        let root = Body::Branch {
            keys,
            children: vec![Child::Node(left), Child::Node(right)],
        };
        self.root = Arc::new(Node::new(root, self.epoch.0));
        self.height += 1;
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Result<Option<Entry>, Error> {
        // No copy of the path to a key that isn't there.
        if self.get(key)?.is_none() {
            return Ok(None);
        }
        let cx = Cx {
            page_size: self.page_size,
            pages: self.pages.as_deref(),
            epoch: self.epoch.0,
        };
        let (old, split) = remove(
            &mut self.root,
            key,
            cx,
            self.height,
            None,
            None,
            &mut self.unlinked,
        )?;
        let only = match &self.root.body {
            Body::Branch { children, .. } if children.len() == 1 => {
                Some(children[0].node(cx, self.height - 1, None, None)?)
            }
            _ => None,
        };
        if let Some(only) = only {
            let gone = mem::replace(&mut self.root, only);
            self.unlinked.push(Gone::Node(gone.id.replaced(cx.epoch)));
            self.height -= 1;
        }
        self.grow(split);
        if old.is_some() {
            self.len -= 1;
        }
        Ok(old)
    }

    /// Calls `f` with every key and its entry, in key order, until it
    /// fails.
    pub(crate) fn for_each(
        &self,
        mut f: impl FnMut(&[u8], &Entry) -> Result<(), Error>,
    ) -> Result<(), Error> {
        fn walk(
            node: &Node,
            cx: Cx<'_>,
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
            f: &mut impl FnMut(&[u8], &Entry) -> Result<(), Error>,
        ) -> Result<(), Error> {
            match &node.body {
                Body::Leaf { keys, entries } => {
                    #[cfg(test)]
                    reached_leaf();
                    for (i, entry) in entries.iter().enumerate() {
                        f(keys.get(i), entry)?;
                    }
                }
                Body::Branch { keys, children } => {
                    for (i, child) in children.iter().enumerate() {
                        let (lo, hi) = bounds(keys, i, lower, upper);
                        match child {
                            Child::Node(child) => walk(child, cx, height - 1, lo, hi, f)?,
                            Child::Page(..) => {
                                let child = child.node(cx, height - 1, lo, hi)?;
                                walk(&child, cx, height - 1, lo, hi, f)?;
                            }
                        }
                    }
                }
            }
            Ok(())
        }
        walk(&self.root, self.cx(), self.height, None, None, &mut f)
    }

    /// The leaf holding the least key within `lower`, and where that key
    /// is in it.
    fn first_from(&self, lower: Bound<&[u8]>) -> Result<Option<(Arc<Node>, usize)>, Error> {
        let mut steps: Steps = Vec::new();
        let mut node = Arc::clone(&self.root);
        loop {
            let i = match &node.body {
                Body::Branch { keys, .. } => match lower {
                    Bound::Unbounded => 0,
                    Bound::Included(key) | Bound::Excluded(key) => keys.rank(key),
                },
                Body::Leaf { keys, entries } => {
                    let at = keys.first_within(lower);
                    if at < entries.len() {
                        return Ok(Some((node, at)));
                    }
                    break;
                }
            };
            steps.push((node, i));
            node = self.step(&steps)?;
        }
        // Every key here is below it: the next leaf's first.
        loop {
            let Some((parent, i)) = steps.pop() else {
                return Ok(None);
            };
            if i + 1 < parent.len() {
                steps.push((parent, i + 1));
                break;
            }
        }
        let mut node = self.step(&steps)?;
        while matches!(&node.body, Body::Branch { .. }) {
            steps.push((node, 0));
            node = self.step(&steps)?;
        }
        Ok(Some((node, 0)))
    }

    /// The leaf holding the greatest key within `upper`, and how many of
    /// its keys are within it.
    fn last_from(&self, upper: Bound<&[u8]>) -> Result<Option<(Arc<Node>, usize)>, Error> {
        let mut steps: Steps = Vec::new();
        let mut node = Arc::clone(&self.root);
        loop {
            let i = match &node.body {
                Body::Branch { keys, children } => match upper {
                    Bound::Unbounded => children.len() - 1,
                    Bound::Included(key) | Bound::Excluded(key) => keys.rank(key),
                },
                Body::Leaf { keys, .. } => {
                    let within = keys.within(upper);
                    if within > 0 {
                        return Ok(Some((node, within)));
                    }
                    break;
                }
            };
            steps.push((node, i));
            node = self.step(&steps)?;
        }
        loop {
            let Some((parent, i)) = steps.pop() else {
                return Ok(None);
            };
            if i > 0 {
                steps.push((parent, i - 1));
                break;
            }
        }
        let mut node = self.step(&steps)?;
        while let Body::Branch { children, .. } = &node.body {
            let last = children.len() - 1;
            steps.push((node, last));
            node = self.step(&steps)?;
        }
        let len = node.len();
        Ok(Some((node, len)))
    }

    /// The least key within both bounds, and its entry.
    pub(crate) fn first_in(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Result<Found, Error> {
        #[cfg(test)]
        DESCENTS.with(|d| d.set(d.get() + 1));
        let Some((node, at)) = self.first_from(lower)? else {
            return Ok(None);
        };
        let (keys, entries) = leaf(&node);
        Ok((at < keys.within(upper)).then(|| (Box::from(keys.get(at)), entries[at])))
    }

    /// The greatest key within both bounds, and its entry.
    pub(crate) fn last_in(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<Found, Error> {
        #[cfg(test)]
        DESCENTS.with(|d| d.set(d.get() + 1));
        let Some((node, to)) = self.last_from(upper)? else {
            return Ok(None);
        };
        let (keys, entries) = leaf(&node);
        let at = to - 1;
        Ok((at >= keys.first_within(lower)).then(|| (Box::from(keys.get(at)), entries[at])))
    }

    /// Adds to `out`, least first, the keys and entries within both
    /// bounds of the leaf holding the least key within `lower`.
    pub(crate) fn fill_front(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        out: &mut Vec<(Box<[u8]>, Entry)>,
    ) -> Result<(), Error> {
        let Some((node, from)) = self.first_from(lower)? else {
            return Ok(());
        };
        let (keys, entries) = leaf(&node);
        let to = keys.within(upper).max(from);
        out.extend((from..to).map(|i| (Box::from(keys.get(i)), entries[i])));
        Ok(())
    }

    /// Adds to `out`, greatest first, the keys and entries within both
    /// bounds of the leaf holding the greatest key within `upper`.
    pub(crate) fn fill_back(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        out: &mut Vec<(Box<[u8]>, Entry)>,
    ) -> Result<(), Error> {
        let Some((node, to)) = self.last_from(upper)? else {
            return Ok(());
        };
        let (keys, entries) = leaf(&node);
        let from = keys.first_within(lower).min(to);
        out.extend(
            (from..to)
                .rev()
                .map(|i| (Box::from(keys.get(i)), entries[i])),
        );
        Ok(())
    }

    /// Points each entry at an old offset in `moved` at the new one beside
    /// it, in up to `leaves` leaves from the one holding the least key
    /// within `lower`, and calls `on_move` with the old offset and record
    /// length of each. `moved` is in order of old offset. Copies only the
    /// leaves it changes and the paths to them. Returns the greatest key
    /// it looked at, unless it reached the last leaf, and the bytes of the
    /// records whose entries it moved. A compaction whose hint failed
    /// does this, without the keys to repoint by.
    pub(crate) fn repoint(
        &mut self,
        lower: Bound<&[u8]>,
        leaves: usize,
        moved: &[(u64, u64)],
        on_move: &mut impl FnMut(u64, u64),
    ) -> Result<Repointed, Error> {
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
                None => self.first_from(lower)?,
                Some(key) => self.first_from(Bound::Excluded(key))?,
            };
            let Some((node, _)) = at else {
                looked = None;
                break;
            };
            #[cfg(test)]
            reached_leaf();
            let (keys, entries) = leaf(&node);
            if entries.iter().any(|e| new_offset(e.offset).is_some()) {
                changed.push(Box::<[u8]>::from(keys.get(0)));
            }
            looked = Some(Box::from(keys.last()));
        }
        let cx = Cx {
            page_size: self.page_size,
            pages: self.pages.as_deref(),
            epoch: self.epoch.0,
        };
        let mut bytes = 0;
        for key in changed {
            leaf_mut(
                &mut self.root,
                &key,
                cx,
                self.height,
                None,
                None,
                &mut |_, entries, _| {
                    for entry in entries {
                        if let Some(offset) = new_offset(entry.offset) {
                            on_move(entry.offset, entry.record_len());
                            entry.offset = offset;
                            bytes += entry.record_len();
                        }
                    }
                },
            )?;
        }
        Ok((looked, bytes))
    }

    /// Calls `found` with the place in `keys` and the entry of each key,
    /// descending once for each leaf they are in. `keys` are in order.
    pub(crate) fn get_sorted<K: AsRef<[u8]>>(
        &self,
        keys: &[K],
        mut found: impl FnMut(usize, Option<Entry>),
    ) -> Result<(), Error> {
        let mut i = 0;
        while i < keys.len() {
            let mut steps: Steps = Vec::new();
            let mut node = Arc::clone(&self.root);
            while let Body::Branch { keys: below, .. } = &node.body {
                let at = below.rank(keys[i].as_ref());
                steps.push((node, at));
                node = self.step(&steps)?;
            }
            #[cfg(test)]
            reached_leaf();
            let upper = path_bounds(&steps).1;
            let (held, entries) = leaf(&node);
            loop {
                found(i, held.search(keys[i].as_ref()).ok().map(|j| entries[j]));
                i += 1;
                if i == keys.len() || upper.is_some_and(|upper| keys[i].as_ref() >= upper) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Points the entry of each key in `moves`, which are in key order, at
    /// its new offset if it still points at its old one: offsets are never
    /// reused, so then no write has changed it since. Goes through the
    /// keys of up to `leaves` leaves, descending once for each, and calls
    /// `on_move` with the old offset and record length of each entry it
    /// moved. Returns how many of `moves` it went through.
    pub(crate) fn repoint_sorted(
        &mut self,
        moves: &[Move],
        leaves: usize,
        on_move: &mut impl FnMut(u64, u64),
    ) -> Result<usize, Error> {
        let cx = Cx {
            page_size: self.page_size,
            pages: self.pages.as_deref(),
            epoch: self.epoch.0,
        };
        let mut i = 0;
        for _ in 0..leaves {
            if i == moves.len() {
                break;
            }
            leaf_mut(
                &mut self.root,
                &moves[i].0,
                cx,
                self.height,
                None,
                None,
                &mut |keys, entries, upper| loop {
                    let (key, old, new) = &moves[i];
                    if let Ok(j) = keys.search(key)
                        && entries[j].offset == *old
                    {
                        on_move(*old, entries[j].record_len());
                        entries[j].offset = *new;
                    }
                    i += 1;
                    if i == moves.len() || upper.is_some_and(|upper| &*moves[i].0 >= upper) {
                        break;
                    }
                },
            )?;
        }
        Ok(i)
    }

    /// One tree of `trees`, built in memory, which hold keys in ranges
    /// that don't overlap, in key order: their leaves, under new branches
    /// as full as a page holds.
    fn concat(trees: Vec<Tree>) -> Tree {
        /// Each leaf below `node`, twice: as the node, and as its subtree's
        /// first leaf.
        fn leaves(node: &Arc<Node>, out: &mut Vec<(Arc<Node>, Arc<Node>)>) {
            match &node.body {
                Body::Leaf { entries, .. } if entries.is_empty() => {}
                Body::Leaf { .. } => out.push((Arc::clone(node), Arc::clone(node))),
                Body::Branch { children, .. } => {
                    for child in children {
                        let Child::Node(child) = child else {
                            unreachable!("a tree built in memory has no pages");
                        };
                        leaves(child, out);
                    }
                }
            }
        }
        let page_size = trees.first().map_or(PAGE_SIZE, |t| t.page_size);
        let len = trees.iter().map(|t| t.len).sum();
        let mut level = Vec::new();
        for tree in &trees {
            leaves(&tree.root, &mut level);
        }
        drop(trees);
        let mut height = 0;
        while level.len() > 1 {
            let mut groups: Vec<Vec<(Arc<Node>, Arc<Node>)>> = Vec::new();
            let mut group: Vec<(Arc<Node>, Arc<Node>)> = Vec::new();
            let mut key_bytes = 0;
            for (node, first) in level {
                let key = leaf(&first).0.get(0).len();
                if group.len() >= 2
                    && page::branch_size(group.len() + 1, key_bytes + key) > page_size
                {
                    groups.push(mem::take(&mut group));
                    key_bytes = 0;
                }
                if !group.is_empty() {
                    key_bytes += key;
                }
                group.push((node, first));
            }
            match groups.last_mut() {
                Some(before) if group.len() < 2 && before.len() > 2 => {
                    group.insert(0, before.pop().expect("more than 2"));
                    groups.push(group);
                }
                Some(before) if group.len() < 2 => before.append(&mut group),
                _ => groups.push(group),
            }
            level = groups
                .into_iter()
                .map(|group| {
                    let first = Arc::clone(&group[0].1);
                    let mut keys = Keys::default();
                    for (_, first) in &group[1..] {
                        keys.push(leaf(first).0.get(0));
                    }
                    let children = group
                        .into_iter()
                        .map(|(node, _)| Child::Node(node))
                        .collect();
                    let branch = Body::Branch { keys, children };
                    (Arc::new(Node::new(branch, 0)), first)
                })
                .collect();
            height += 1;
        }
        Tree {
            root: level
                .pop()
                .map_or_else(|| Arc::new(Node::empty()), |(root, _)| root),
            len,
            height,
            page_size,
            pages: None,
            epoch: Arc::new(Epoch(0)),
            unlinked: Unlinked::default(),
        }
    }
}

/// A result of a tree built in memory, which never reads a page.
fn in_memory<T>(result: Result<T, Error>) -> T {
    result.expect("a tree built in memory reads no pages")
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
        in_memory(self.parts[self.part(key)].get(key))
    }

    pub(crate) fn insert(&mut self, key: &[u8], entry: Entry) -> Option<Entry> {
        let part = self.part(key);
        in_memory(self.parts[part].insert(key, entry))
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let part = self.part(key);
        in_memory(self.parts[part].remove(key))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> u64 {
        self.parts.iter().map(Tree::len).sum()
    }

    #[cfg(test)]
    pub(crate) fn for_each(&self, mut f: impl FnMut(&[u8], &Entry)) {
        for part in &self.parts {
            in_memory(part.for_each(|key, entry| {
                f(key, entry);
                Ok(())
            }));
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
        self.parts = vec![Tree::with_page_size(whole.page_size); parts];
        in_memory(whole.for_each(|key, entry| {
            self.insert(key, *entry);
            Ok(())
        }));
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
                in_memory(tree.insert(key, *entry));
            }
            None => {
                in_memory(tree.remove(key));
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
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::RangeBounds;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use proptest::prelude::*;

    use super::cache::Cache;
    use super::*;
    use crate::CorruptionReason;

    /// An entry for `key` in a tree whose table id takes `id_len` bytes.
    fn entry_in(key: &[u8], id_len: u16, offset: u64) -> Entry {
        Entry {
            offset,
            value_len: 1,
            key_len: key.len() as u16 + id_len,
        }
    }

    fn entry(key: &[u8], offset: u64) -> Entry {
        entry_in(key, 0, offset)
    }

    /// The pages of `tally.index` as one buffer, read through a cache of
    /// a few pages, so a tree's pages are read again and again.
    struct Pages {
        bytes: Mutex<Vec<u8>>,
        page_size: usize,
        id_len: u16,
        cache: Cache<Node>,
        reads: AtomicU64,
    }

    impl Pages {
        fn new(bytes: Vec<u8>, page_size: usize, id_len: u16) -> Arc<Pages> {
            Arc::new(Pages {
                bytes: Mutex::new(bytes),
                page_size,
                id_len,
                cache: Cache::new(4 * page_size),
                reads: AtomicU64::new(0),
            })
        }

        /// The same pages, read afresh.
        fn reload(&self) -> Arc<Pages> {
            let bytes = self.bytes.lock().unwrap().clone();
            Pages::new(bytes, self.page_size, self.id_len)
        }

        fn reads(&self) -> u64 {
            self.reads.load(Ordering::Relaxed)
        }

        /// Flips a byte of page `page`.
        fn damage(&self, page: u32) {
            self.bytes.lock().unwrap()[page as usize * self.page_size + 20] ^= 1;
        }
    }

    impl Load for Pages {
        fn load(
            &self,
            at: PageRef,
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
        ) -> Result<Arc<Node>, Error> {
            if let Some(node) = self.cache.get(at) {
                return Ok(node);
            }
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = at.page as usize * self.page_size;
            let bytes = self.bytes.lock().unwrap();
            let page = bytes
                .get(start..start + self.page_size)
                .ok_or_else(|| page::damaged(at.page, self.page_size))?;
            let body = match page::decode(page, at, height, self.id_len, lower, upper)? {
                page::Node::Leaf { keys, entries } => Body::Leaf { keys, entries },
                page::Node::Branch { keys, children } => Body::Branch {
                    keys,
                    children: children.into_iter().map(|c| Child::page(c, None)).collect(),
                },
            };
            let node = Arc::new(Node {
                body,
                id: NodeId::clean(at),
            });
            self.cache.insert(at, Arc::clone(&node), self.page_size);
            Ok(node)
        }
    }

    /// `tree` with every node below its root written to new pages and let
    /// go of, as a checkpoint will leave it, and those pages.
    fn evict(tree: &Tree, id_len: u16) -> (Tree, Arc<Pages>) {
        fn write(
            tree: &Tree,
            node: &Node,
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
            id_len: u16,
            out: &mut Vec<u8>,
        ) -> PageRef {
            let on_page = match &node.body {
                Body::Leaf { keys, entries } => page::Node::Leaf {
                    keys: keys.clone(),
                    entries: entries.clone(),
                },
                Body::Branch { keys, children } => page::Node::Branch {
                    keys: keys.clone(),
                    children: children_of(tree, keys, children, height, lower, upper, id_len, out),
                },
            };
            let at = PageRef {
                page: (out.len() / tree.page_size) as u32,
                generation: 1,
            };
            out.extend(page::encode(&on_page, at, height, id_len, tree.page_size));
            at
        }
        #[allow(clippy::too_many_arguments)]
        fn children_of(
            tree: &Tree,
            keys: &Keys,
            children: &[Child],
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
            id_len: u16,
            out: &mut Vec<u8>,
        ) -> Vec<PageRef> {
            children
                .iter()
                .enumerate()
                .map(|(i, child)| {
                    let (lo, hi) = bounds(keys, i, lower, upper);
                    let child = child.node(tree.cx(), height - 1, lo, hi).unwrap();
                    write(tree, &child, height - 1, lo, hi, id_len, out)
                })
                .collect()
        }
        let mut out = vec![0; page::FIRST_DATA as usize * tree.page_size];
        let root = match &tree.root.body {
            Body::Leaf { .. } => Arc::clone(&tree.root),
            Body::Branch { keys, children } => {
                let refs = children_of(
                    tree,
                    keys,
                    children,
                    tree.height,
                    None,
                    None,
                    id_len,
                    &mut out,
                );
                let root = Body::Branch {
                    keys: keys.clone(),
                    children: refs.into_iter().map(|c| Child::page(c, None)).collect(),
                };
                Arc::new(Node::new(root, 0))
            }
        };
        let pages = Pages::new(out, tree.page_size, id_len);
        let tree = Tree {
            root,
            pages: Some(Arc::clone(&pages) as Arc<dyn Load>),
            ..tree.clone()
        };
        (tree, pages)
    }

    /// `tree`, reading its pages through `pages` from now on.
    fn through(tree: &Tree, pages: &Arc<Pages>) -> Tree {
        Tree {
            pages: Some(Arc::clone(pages) as Arc<dyn Load>),
            ..tree.clone()
        }
    }

    /// Checks the shape every change must keep below `node`, which is
    /// `height` above the leaves.
    fn check_node(
        tree: &Tree,
        node: &Node,
        height: u8,
        root: bool,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) {
        let keys = match &node.body {
            Body::Leaf { keys, entries } => {
                assert_eq!(height, 0, "a leaf above the leaves");
                assert_eq!(keys.len(), entries.len());
                keys
            }
            Body::Branch { keys, children } => {
                assert!(height > 0, "a branch at the leaves");
                assert_eq!(keys.len() + 1, children.len());
                assert!(children.len() >= 2, "a branch of one child");
                keys
            }
        };
        assert!(
            node.size() <= tree.page_size,
            "a node of {} bytes",
            node.size()
        );
        assert!(root || node.len() >= 1, "an empty node below the root");
        for i in 0..keys.len() {
            assert!(
                keys.get(i).starts_with(keys.common()),
                "a key outside the prefix"
            );
            assert_eq!(keys.heads[i], head(&keys.get(i)[keys.prefix..]));
            if i > 0 {
                assert!(keys.get(i - 1) < keys.get(i), "keys out of order");
            }
            assert!(lower.is_none_or(|lower| keys.get(i) >= lower));
            assert!(upper.is_none_or(|upper| keys.get(i) < upper));
        }
        let Body::Branch { keys, children } = &node.body else {
            return;
        };
        for (i, child) in children.iter().enumerate() {
            let (lo, hi) = bounds(keys, i, lower, upper);
            let child = child.node(tree.cx(), height - 1, lo, hi).unwrap();
            check_node(tree, &child, height - 1, false, lo, hi);
        }
    }

    fn all(tree: &Tree) -> Vec<(Vec<u8>, Entry)> {
        let mut all = Vec::new();
        tree.for_each(|k, e| {
            all.push((k.to_vec(), *e));
            Ok(())
        })
        .unwrap();
        all
    }

    fn check(tree: &Tree, model: &BTreeMap<Vec<u8>, Entry>) {
        check_node(tree, &tree.root, tree.height, true, None, None);
        assert_eq!(tree.len(), model.len() as u64);
        let expected: Vec<(Vec<u8>, Entry)> = model.iter().map(|(k, e)| (k.clone(), *e)).collect();
        assert_eq!(all(tree), expected);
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
        /// Every node below the root written to pages and let go of.
        Evict,
        /// The pages read afresh.
        Reload,
    }

    fn change() -> impl Strategy<Value = Change> {
        let bound = || prop::option::of((key(), any::<bool>()));
        prop_oneof![
            8 => (key(), any::<u64>()).prop_map(|(k, o)| Change::Insert(k, o)),
            6 => key().prop_map(Change::Remove),
            2 => (0..2000u16, 1..1000u16, any::<bool>(), any::<bool>())
                .prop_map(|(from, n, up, remove)| Change::Run { from, n, up, remove }),
            1 => Just(Change::Snapshot),
            2 => (bound(), bound(), prop::collection::vec(any::<bool>(), 0..60))
                .prop_map(|(lower, upper, sides)| Change::Range(lower, upper, sides)),
            1 => Just(Change::Evict),
            1 => Just(Change::Reload),
        ]
    }

    /// `change`, with more removals, and more runs of them.
    fn removing_change() -> impl Strategy<Value = Change> {
        prop_oneof![
            6 => (key(), any::<u64>()).prop_map(|(k, o)| Change::Insert(k, o)),
            6 => key().prop_map(Change::Remove),
            2 => (0..2000u16, 1..400u16, any::<bool>())
                .prop_map(|(from, n, up)| Change::Run { from, n, up, remove: false }),
            4 => (0..2000u16, 1..400u16, any::<bool>())
                .prop_map(|(from, n, up)| Change::Run { from, n, up, remove: true }),
            1 => Just(Change::Snapshot),
            1 => Just(Change::Evict),
            1 => Just(Change::Reload),
        ]
    }

    /// `k`, prefixed by its length and padded to a length from 1 byte past
    /// it up to `longest`, which `k` decides: short, any, or the longest.
    fn mixed(k: &[u8], longest: usize) -> Vec<u8> {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for &b in k {
            hash = (hash ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
        }
        let room = longest - (k.len() + 1);
        let spread = (hash >> 2) as usize;
        let pad = match hash % 4 {
            0 => 0,
            1 => spread % 8,
            2 => spread % (room + 1),
            _ => room,
        };
        let mut wide = vec![k.len() as u8];
        wide.extend_from_slice(k);
        wide.resize(k.len() + 1 + pad, 0xab);
        wide
    }

    /// `k`, after its length, behind one of three prefixes that `k`
    /// decides: `long` bytes of `p`, half of them and then `q`, or none.
    /// So keys of one prefix fill whole nodes, a node can hold keys of
    /// two, whose prefix ends partway, and a split or merge can change
    /// what a node's keys share.
    fn prefixed(k: &[u8], long: usize) -> Vec<u8> {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for &b in k {
            hash = (hash ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
        }
        let mut wide = match hash % 3 {
            0 => vec![b'p'; long],
            1 => [vec![b'p'; long / 2], vec![b'q'; long - long / 2]].concat(),
            _ => Vec::new(),
        };
        wide.push(k.len() as u8);
        wide.extend_from_slice(k);
        wide
    }

    fn bound(b: &Option<(Vec<u8>, bool)>, widen: &impl Fn(&[u8]) -> Vec<u8>) -> Bound<Vec<u8>> {
        match b {
            None => Bound::Unbounded,
            Some((k, true)) => Bound::Included(widen(k)),
            Some((k, false)) => Bound::Excluded(widen(k)),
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
                tree.fill_front(as_ref(&lower), as_ref(&upper), &mut buffer)
                    .unwrap();
            } else {
                tree.fill_back(as_ref(&lower), as_ref(&upper), &mut buffer)
                    .unwrap();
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

    /// Applies `changes` to a tree of `page_size`-byte pages, each key
    /// through `widen`, and after each checks it against a map and the
    /// tree before pages, `reference`, and its shape; then checks every
    /// older version still reads as it did.
    fn differential(
        changes: &[Change],
        page_size: usize,
        id_len: u16,
        widen: impl Fn(&[u8]) -> Vec<u8>,
    ) {
        let mut tree = Tree::with_page_size(page_size);
        let mut pages: Option<Arc<Pages>> = None;
        let mut reference = reference::Tree::default();
        let mut model = BTreeMap::new();
        let mut versions: Vec<(Tree, BTreeMap<Vec<u8>, Entry>)> = Vec::new();
        let set = |tree: &mut Tree,
                   reference: &mut reference::Tree,
                   model: &mut BTreeMap<Vec<u8>, Entry>,
                   k: Vec<u8>,
                   o: Option<u64>| {
            match o {
                Some(o) => {
                    let e = entry_in(&k, id_len, o);
                    let expected = model.insert(k.clone(), e);
                    assert_eq!(reference.insert(&k, e), expected);
                    assert_eq!(tree.insert(&k, e).unwrap(), expected);
                }
                None => {
                    let expected = model.remove(&k);
                    assert_eq!(reference.remove(&k), expected);
                    assert_eq!(tree.remove(&k).unwrap(), expected);
                }
            }
            assert_eq!(tree.get(&k).unwrap(), model.get(&k).copied());
        };
        for change in changes {
            match change {
                Change::Insert(k, o) => {
                    set(&mut tree, &mut reference, &mut model, widen(k), Some(*o))
                }
                Change::Remove(k) => set(&mut tree, &mut reference, &mut model, widen(k), None),
                Change::Run {
                    from,
                    n,
                    up,
                    remove,
                } => {
                    for j in 0..*n {
                        let i = if *up {
                            from.wrapping_add(j)
                        } else {
                            from.wrapping_sub(j)
                        };
                        let k = widen(&i.to_be_bytes());
                        let o = (!*remove).then_some(u64::from(i));
                        set(&mut tree, &mut reference, &mut model, k, o);
                    }
                }
                Change::Snapshot => versions.push((tree.clone(), model.clone())),
                Change::Range(lower, upper, sides) => {
                    let (lower, upper) = (bound(lower, &widen), bound(upper, &widen));
                    let (l, u) = (as_ref(&lower), as_ref(&upper));
                    let expected: Vec<Vec<u8>> = model
                        .keys()
                        .filter(|k| (l, u).contains(k.as_slice()))
                        .cloned()
                        .collect();
                    let first = tree.first_in(l, u).unwrap();
                    let last = tree.last_in(l, u).unwrap();
                    assert_eq!(first, reference.first_in(l, u));
                    assert_eq!(last, reference.last_in(l, u));
                    assert_eq!(
                        first.map(|(k, e)| (k.to_vec(), e)),
                        expected.first().map(|k| (k.clone(), model[k]))
                    );
                    assert_eq!(
                        last.map(|(k, e)| (k.to_vec(), e)),
                        expected.last().map(|k| (k.clone(), model[k]))
                    );
                    assert_eq!(walk(&tree, lower, upper, sides), expected);
                }
                Change::Evict => {
                    let (evicted, on) = evict(&tree, id_len);
                    tree = evicted;
                    pages = Some(on);
                }
                Change::Reload => {
                    if let Some(on) = &pages {
                        let again = on.reload();
                        tree = through(&tree, &again);
                        pages = Some(again);
                    }
                }
            }
            check(&tree, &model);
        }
        let mut theirs = Vec::new();
        reference.for_each(|k, e| theirs.push((k.to_vec(), *e)));
        assert_eq!(all(&tree), theirs);
        for (tree, model) in &versions {
            check(tree, model);
        }
    }

    proptest! {
        #[test]
        fn a_tree_on_pages_matches_a_map_and_the_tree_before_pages(
            changes in prop::collection::vec(change(), 1..400),
            large in any::<bool>(),
        ) {
            let page_size = if large { 256 } else { 128 };
            differential(&changes, page_size, 0, <[u8]>::to_vec);
        }

        /// Keys from 1 byte to the longest of which a page holds a branch
        /// of 3 children, the most that does not split, or 1,024 bytes at
        /// 4 KiB, mixed in one case.
        #[test]
        fn a_tree_of_keys_of_mixed_lengths_matches_a_map(
            changes in prop::collection::vec(removing_change(), 1..200),
            page_size in prop::sample::select(vec![128usize, 256, 4096]),
        ) {
            let longest = ((page_size - 44) / 2).min(1024);
            differential(&changes, page_size, 0, |k| mixed(k, longest));
        }

        /// Keys behind long shared prefixes, as long as a page holds a
        /// branch of 3 children of them, 1,024 bytes at most.
        #[test]
        fn a_tree_of_keys_sharing_long_prefixes_matches_a_map(
            changes in prop::collection::vec(prop_oneof![change(), removing_change()], 1..300),
            page_size in prop::sample::select(vec![128usize, 256, 4096]),
        ) {
            let long = ((page_size - 44) / 2).min(1024) - 13;
            differential(&changes, page_size, 0, |k| prefixed(k, long));
        }

        #[test]
        fn a_tree_of_4_kib_pages_holds_keys_of_1006_and_1029_bytes(
            changes in prop::collection::vec(change(), 1..60),
            longest in any::<bool>(),
        ) {
            // The longest key a named table stores, 1,024 bytes and a
            // 5-byte table id, and the longest of which a leaf holds 4.
            let (len, id_len) = if longest { (1024, 5) } else { (1006, 0) };
            let widen = |k: &[u8]| {
                let mut wide = vec![k.len() as u8];
                wide.extend_from_slice(k);
                wide.resize(len, 0xab);
                wide
            };
            differential(&changes, 4096, id_len, widen);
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
                prop_assert_eq!(index.insert(k, entry(k, *o)), model.insert(k.clone(), entry(k, *o)));
            }
            let changes: Vec<(&[u8], Option<Entry>)> =
                changes.iter().map(|(k, o)| (k.as_slice(), o.map(|o| entry(k, o)))).collect();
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
            paged in any::<bool>(),
        ) {
            let mut tree = Tree::default();
            for (i, k) in keys.iter().enumerate() {
                tree.insert(k, entry(k, i as u64)).unwrap();
            }
            if paged {
                tree = evict(&tree, 0).0;
            }
            let (mut lower, mut upper) = (bound(&lower, &<[u8]>::to_vec), bound(&upper, &<[u8]>::to_vec));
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
                    tree.fill_front(as_ref(&lower), as_ref(&upper), &mut buffer).unwrap();
                } else {
                    tree.fill_back(as_ref(&lower), as_ref(&upper), &mut buffer).unwrap();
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

    fn leaves(tree: &Tree) -> usize {
        fn count(node: &Node) -> usize {
            match &node.body {
                Body::Leaf { .. } => 1,
                Body::Branch { children, .. } => children
                    .iter()
                    .map(|c| match c {
                        Child::Node(c) => count(c),
                        Child::Page(..) => panic!("a tree in memory"),
                    })
                    .sum(),
            }
        }
        count(&tree.root)
    }

    fn key4(i: u32) -> [u8; 4] {
        i.to_be_bytes()
    }

    /// `n` keys of 4 bytes, set in key order.
    fn loaded(n: usize) -> (Tree, BTreeMap<Vec<u8>, Entry>) {
        let mut tree = Tree::default();
        let mut model = BTreeMap::new();
        for i in 0..n as u32 {
            let k = key4(i);
            tree.insert(&k, entry(&k, i.into())).unwrap();
            model.insert(k.to_vec(), entry(&k, i.into()));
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
            }
            .unwrap();
            let expected = if front {
                model.pop_first()
            } else {
                model.pop_last()
            };
            assert_eq!(found.as_ref().map(|(k, e)| (k.to_vec(), *e)), expected);
            let Some((key, entry)) = found else {
                break;
            };
            assert_eq!(tree.remove(&key).unwrap(), Some(entry));
            check(&tree, &model);
        }
        assert_eq!(tree.len(), 0);
    }

    /// Branches of 4-byte keys at the test page size hold this many.
    fn fanout() -> usize {
        (2..)
            .take_while(|&n| page::branch_size(n, (n - 1) * 4) <= PAGE_SIZE)
            .last()
            .unwrap()
    }

    #[test]
    fn popping_every_key_from_either_end_keeps_the_shape() {
        let (leaf, branch) = (leaf_holds(4), fanout());
        assert_eq!((leaf, branch), (6, 8));
        let sizes = [
            0,
            1,
            2,
            leaf,
            leaf + 1,
            leaf * branch,
            leaf * branch + 1,
            leaf * branch * branch + 1,
        ];
        for n in sizes {
            for front in [true, false] {
                for paged in [false, true] {
                    let (tree, model) = loaded(n);
                    let tree = if paged { evict(&tree, 0).0 } else { tree };
                    pop_all(tree, model, front);
                }
                let mut tree = Tree::default();
                let mut model = BTreeMap::new();
                let mut i: u32 = 1;
                for _ in 0..n {
                    i = i.wrapping_mul(2_654_435_761).wrapping_add(1);
                    let k = key4(i);
                    tree.insert(&k, entry(&k, i.into())).unwrap();
                    model.insert(k.to_vec(), entry(&k, i.into()));
                }
                check(&tree, &model);
                pop_all(tree, model, front);
            }
        }
    }

    #[test]
    fn a_load_in_key_order_past_a_full_branch_keeps_the_shape_and_its_last_key_can_go() {
        let (leaf, branch) = (leaf_holds(4), fanout());
        for n in [leaf * branch + 1, leaf * branch * branch + 1] {
            let (mut tree, mut model) = loaded(n);
            check(&tree, &model);
            let last = key4(n as u32 - 1);
            assert_eq!(tree.remove(&last).unwrap(), model.remove(last.as_slice()));
            check(&tree, &model);
        }
    }

    #[test]
    fn a_load_in_key_order_leaves_full_leaves() {
        let (tree, _) = loaded(10_000);
        assert_eq!(leaves(&tree), 10_000usize.div_ceil(6));
    }

    #[test]
    fn a_change_copies_only_the_path_to_it() {
        let (mut tree, _) = loaded(10_000);
        let old = tree.clone();
        tree.insert(&key4(5), entry(&key4(5), 1)).unwrap();
        let (Body::Branch { children: a, .. }, Body::Branch { children: b, .. }) =
            (&old.root.body, &tree.root.body)
        else {
            panic!("10,000 keys take more than a leaf");
        };
        let shared = a
            .iter()
            .zip(b)
            .filter(|(a, b)| match (a, b) {
                (Child::Node(a), Child::Node(b)) => Arc::ptr_eq(a, b),
                _ => false,
            })
            .count();
        assert_eq!(shared, a.len() - 1);
        assert_eq!(old.get(&key4(5)).unwrap(), Some(entry(&key4(5), 5)));
        assert_eq!(tree.get(&key4(5)).unwrap(), Some(entry(&key4(5), 1)));
    }

    #[test]
    fn a_get_on_pages_reads_one_page_a_level_and_a_change_reads_no_more() {
        let (tree, _) = loaded(10_000);
        let (mut tree, pages) = evict(&tree, 0);
        assert_eq!(tree.height, 4);
        let k = key4(5_000);
        assert_eq!(tree.get(&k).unwrap(), Some(entry(&k, 5_000)));
        assert_eq!(pages.reads(), 4);
        tree.insert(&k, entry(&k, 1)).unwrap();
        assert_eq!(pages.reads(), 4);
        assert_eq!(tree.get(&k).unwrap(), Some(entry(&k, 1)));
        assert_eq!(pages.reads(), 4);
    }

    #[test]
    fn a_damaged_page_is_an_error_and_a_removal_that_meets_one_changes_nothing() {
        let (tree, model) = loaded(100);
        let (tree, pages) = evict(&tree, 0);
        // Pages are written children first: the first two are the
        // tree's first two leaves, of keys 0 to 5 and 6 to 11.
        pages.damage(page::FIRST_DATA + 1);
        let damaged = Err(Error::Corruption {
            offset: 3 * 128,
            reason: CorruptionReason::IndexPage,
        });
        let wrong = |result: Result<Option<Entry>, Error>| format!("{result:?}");
        assert_eq!(wrong(tree.get(&key4(6))), format!("{damaged:?}"));
        assert_eq!(tree.get(&key4(0)).unwrap(), Some(entry(&key4(0), 0)));
        let mut changed = tree.clone();
        assert_eq!(wrong(changed.remove(&key4(0))), format!("{damaged:?}"));
        assert_eq!(changed.get(&key4(0)).unwrap(), Some(entry(&key4(0), 0)));
        assert_eq!(changed.len(), 100);
        let mut all = Vec::new();
        let walked = changed.for_each(|k, _| {
            all.push(k.to_vec());
            Ok(())
        });
        assert_eq!(
            format!("{walked:?}"),
            format!("{:?}", damaged.map(|_: Option<Entry>| ()))
        );
        assert_eq!(all.len(), 6);
        assert_eq!(model.len(), 100);
    }

    #[test]
    fn repoint_moves_entries_still_at_old_offsets_a_run_of_leaves_at_a_time() {
        let mut tree = Tree::default();
        for i in 0..1_000u64 {
            tree.insert(&i.to_be_bytes(), entry(&i.to_be_bytes(), i * 10))
                .unwrap();
        }
        // A write moved key 4 before the repoint.
        tree.insert(&4u64.to_be_bytes(), entry(&[0; 8], 77_777))
            .unwrap();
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
            let (next, moved_bytes) = tree.repoint(lower, 3, &moved, &mut |_, _| {}).unwrap();
            bytes += moved_bytes;
            runs += 1;
            resume = next;
            if resume.is_none() {
                break;
            }
        }
        let leaves = leaves(&tree);
        assert_eq!(runs, leaves / 3 + 1);
        assert_eq!(bytes, 499 * entry(&[0; 8], 0).record_len());
        for i in 0..1_000u64 {
            let was = if i == 4 { 77_777 } else { i * 10 };
            let now = if i % 2 == 0 && i != 4 {
                100_000 + i * 10
            } else {
                was
            };
            let k = i.to_be_bytes();
            assert_eq!(tree.get(&k).unwrap().unwrap().offset, now, "key {i}");
            assert_eq!(before.get(&k).unwrap().unwrap().offset, was, "key {i}");
        }
    }

    /// How many leaves `f` reached.
    fn reaching(f: impl FnOnce()) -> u64 {
        let before = LEAVES.with(std::cell::Cell::get);
        f();
        LEAVES.with(std::cell::Cell::get) - before
    }

    /// Keys 0 to 999 as 8 bytes, each at 10 times itself, but key 4, which
    /// a write moved to 77,777.
    fn thousand() -> Tree {
        let mut tree = Tree::default();
        for i in 0..1_000u64 {
            let offset = if i == 4 { 77_777 } else { i * 10 };
            tree.insert(&i.to_be_bytes(), entry(&i.to_be_bytes(), offset))
                .unwrap();
        }
        tree
    }

    #[test]
    fn get_sorted_reaches_each_leaf_once_and_finds_what_get_does() {
        let tree = thousand();
        assert_eq!(leaves(&tree), 200);
        // Every third key from 0 to 1,998: the last half are in no leaf.
        let keys: Vec<[u8; 8]> = (0..2_000u64).step_by(3).map(u64::to_be_bytes).collect();
        let mut found = Vec::new();
        let reached = reaching(|| {
            tree.get_sorted(&keys, |i, entry| found.push((i, entry.map(|e| e.offset))))
                .unwrap();
        });
        assert_eq!(reached, 200);
        let want: Vec<(usize, Option<u64>)> = (0..2_000u64)
            .step_by(3)
            .enumerate()
            .map(|(i, k)| match k {
                k if k >= 1_000 => (i, None),
                _ => (i, Some(k * 10)),
            })
            .collect();
        assert_eq!(found, want);
    }

    #[test]
    fn repoint_sorted_moves_entries_still_at_old_offsets_a_run_of_leaves_at_a_time() {
        let mut tree = thousand();
        let before = tree.clone();
        let moves: Vec<Move> = (0..1_000u64)
            .step_by(2)
            .map(|i| (Box::from(&i.to_be_bytes()[..]), i * 10, 100_000 + i * 10))
            .collect();
        let mut moved = Vec::new();
        let mut runs = 0;
        let reached = reaching(|| {
            let mut rest = &moves[..];
            while !rest.is_empty() {
                let went = tree
                    .repoint_sorted(rest, 3, &mut |old, len| moved.push((old, len)))
                    .unwrap();
                rest = &rest[went..];
                runs += 1;
            }
        });
        assert_eq!((runs, reached), (67, 200));
        let len = entry(&[0; 8], 0).record_len();
        assert_eq!(moved.len(), 499);
        assert!(moved.iter().all(|&(_, moved)| moved == len));
        for i in 0..1_000u64 {
            let was = if i == 4 { 77_777 } else { i * 10 };
            let now = if i % 2 == 0 && i != 4 {
                100_000 + i * 10
            } else {
                was
            };
            let k = i.to_be_bytes();
            assert_eq!(tree.get(&k).unwrap().unwrap().offset, now, "key {i}");
            assert_eq!(before.get(&k).unwrap().unwrap().offset, was, "key {i}");
        }
    }

    proptest! {
        /// Repointing by key leaves the tree, and moves the records, that
        /// repointing by a walk of the tree does, for keys that are there
        /// or not, at the offset moved from or not.
        #[test]
        fn repoint_sorted_matches_repoint(
            keys in prop::collection::btree_set(any::<u16>(), 0..600),
            moves in prop::collection::btree_map(any::<u16>(), any::<bool>(), 0..600),
            leaves in 1..5usize,
        ) {
            let mut tree = Tree::with_page_size(128);
            for &k in &keys {
                tree.insert(&k.to_be_bytes(), entry(&k.to_be_bytes(), u64::from(k) * 10))
                    .unwrap();
            }
            let at = |k: u16, still: bool| u64::from(k) * 10 + u64::from(!still);
            let by_key: Vec<Move> = moves
                .iter()
                .map(|(&k, &still)| (Box::from(&k.to_be_bytes()[..]), at(k, still), 1_000_000 + u64::from(k)))
                .collect();
            let mut by_offset: Vec<(u64, u64)> =
                by_key.iter().map(|(_, old, new)| (*old, *new)).collect();
            by_offset.sort_unstable();

            let mut sorted = tree.clone();
            let mut moved_sorted = Vec::new();
            let mut rest = &by_key[..];
            while !rest.is_empty() {
                let went = sorted
                    .repoint_sorted(rest, leaves, &mut |old, len| moved_sorted.push((old, len)))
                    .unwrap();
                prop_assert!(went > 0);
                rest = &rest[went..];
            }

            let mut walked = tree.clone();
            let mut moved_walked = Vec::new();
            let mut bytes = 0;
            let mut after: Option<Box<[u8]>> = None;
            loop {
                let lower = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                let (next, moved) = walked
                    .repoint(lower, leaves, &by_offset, &mut |old, len| moved_walked.push((old, len)))
                    .unwrap();
                bytes += moved;
                match next {
                    Some(key) => after = Some(key),
                    None => break,
                }
            }

            moved_sorted.sort_unstable();
            moved_walked.sort_unstable();
            prop_assert_eq!(&moved_sorted, &moved_walked);
            prop_assert_eq!(moved_sorted.iter().map(|(_, len)| len).sum::<u64>(), bytes);
            let all = |tree: &Tree| -> Vec<(Box<[u8]>, Entry)> {
                let mut all = Vec::new();
                tree.for_each(|key, entry| {
                    all.push((Box::from(key), *entry));
                    Ok(())
                })
                .unwrap();
                all
            };
            prop_assert_eq!(all(&sorted), all(&walked));
        }

        /// Finding sorted keys finds what `get` does, keys there or not,
        /// some more than once, as a compaction finds two records of one
        /// key.
        #[test]
        fn get_sorted_matches_get(
            keys in prop::collection::btree_set(any::<u16>(), 0..600),
            mut wanted in prop::collection::vec(any::<u16>(), 0..600),
        ) {
            let mut tree = Tree::with_page_size(128);
            for &k in &keys {
                tree.insert(&k.to_be_bytes(), entry(&k.to_be_bytes(), u64::from(k)))
                    .unwrap();
            }
            wanted.sort_unstable();
            let wanted: Vec<[u8; 2]> = wanted.into_iter().map(u16::to_be_bytes).collect();
            let mut found = Vec::new();
            tree.get_sorted(&wanted, |i, entry| found.push((i, entry))).unwrap();
            let want: Vec<(usize, Option<Entry>)> = wanted
                .iter()
                .enumerate()
                .map(|(i, k)| (i, tree.get(k).unwrap()))
                .collect();
            prop_assert_eq!(found, want);
        }
    }

    #[test]
    fn apply_in_order_on_many_threads_ends_as_one_change_after_another_would() {
        let keys: Vec<[u8; 4]> = (0..5_000u32)
            .map(|i| i.wrapping_mul(2_654_435_761).to_be_bytes())
            .collect();
        let mut changes: Vec<(&[u8], Option<Entry>)> = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            changes.push((key, Some(entry(key, i as u64))));
        }
        for (i, key) in keys.iter().enumerate().step_by(2) {
            changes.push((key, None));
            if i % 4 == 0 {
                changes.push((key, Some(entry(key, 10_000 + i as u64))));
            }
        }
        changes.push((b"older", None));
        let mut expected = BTreeMap::new();
        expected.insert(b"older".to_vec(), entry(b"older", 3));
        expected.insert(b"kept".to_vec(), entry(b"kept", 4));
        for (key, change) in &changes {
            match change {
                Some(e) => expected.insert(key.to_vec(), *e),
                None => expected.remove(*key),
            };
        }
        for threads in [1, 3, 8] {
            let mut index = Index::new();
            index.insert(b"older", entry(b"older", 3));
            index.insert(b"kept", entry(b"kept", 4));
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
            assert_eq!(index.get(b"kept"), Some(entry(b"kept", 4)));
            check(&index.finish(), &expected);
        }
    }

    #[test]
    fn a_vector_past_1_kib_grows_by_512_bytes() {
        let mut v: Vec<u64> = Vec::new();
        let mut capacities = Vec::new();
        for i in 0..300 {
            grow(&mut v, 1);
            v.push(i);
            if capacities.last() != Some(&v.capacity()) {
                capacities.push(v.capacity());
            }
        }
        assert_eq!(capacities, [4, 8, 16, 32, 64, 128, 192, 256, 320]);
    }

    /// The second removal makes a leaf share its entries with its
    /// neighbour, and the key between them, now longer, overfills their
    /// parent, which splits.
    /// A removal shares out two leaves, and the key between them goes
    /// from 300 bytes to 1,024 in a root that was full.
    #[test]
    fn a_removal_that_lengthens_a_key_in_a_full_root_adds_a_level() {
        let ops: [(u8, usize, bool); 22] = [
            (13, 300, true),
            (8, 300, true),
            (3, 1024, true),
            (19, 700, true),
            (8, 700, true),
            (16, 1024, true),
            (16, 1024, false),
            (26, 1024, true),
            (8, 2, true),
            (21, 1024, true),
            (32, 1024, true),
            (24, 1024, true),
            (23, 700, true),
            (18, 300, true),
            (8, 2, false),
            (2, 300, true),
            (9, 1024, true),
            (5, 700, true),
            (17, 1024, true),
            (14, 1024, true),
            (9, 1024, false),
            (8, 300, false),
        ];
        let mut tree = Tree::with_page_size(4096);
        for (first, len, insert) in ops {
            let key = vec![first; len];
            if insert {
                tree.insert(&key, entry(&key, 1)).unwrap();
            } else {
                tree.remove(&key).unwrap();
            }
            check_node(&tree, &tree.root, tree.height, true, None, None);
        }
        assert_eq!((tree.len(), tree.height), (14, 2));
    }

    #[test]
    fn a_removal_that_lengthens_a_key_in_a_full_branch_splits_it() {
        let ops: [(&[u8], bool); 27] = [
            (&[0, 0, 3], true),
            (&[3, 0, 0], true),
            (&[1, 0, 0], true),
            (&[3, 1, 0, 0, 3, 0], true),
            (&[1, 1, 0, 0, 0, 0, 0, 0], true),
            (&[0, 1, 1, 0, 0, 0], true),
            (&[3, 2], true),
            (&[3, 1, 1], true),
            (&[3, 0, 0, 0, 0, 0, 0], true),
            (&[0, 0, 0, 0, 0, 0], true),
            (&[3, 0], true),
            (&[1, 1, 0, 0, 0, 0, 1], true),
            (&[3, 0, 0, 0, 0, 0, 1], true),
            (&[1, 2], true),
            (&[2], true),
            (&[1, 3], true),
            (&[2, 0], true),
            (&[2], true),
            (&[0], true),
            (&[0, 2, 1, 1, 3, 0, 0, 0, 0, 0], true),
            (&[2], true),
            (&[0, 0, 3], false),
            (&[3], true),
            (&[0, 1, 2], true),
            (&[0, 3], true),
            (&[1, 1, 1], true),
            (&[0], false),
        ];
        let mut tree = Tree::with_page_size(128);
        for (key, insert) in ops {
            if insert {
                tree.insert(key, entry_in(key, 0, 1)).unwrap();
            } else {
                tree.remove(key).unwrap();
            }
            check_node(&tree, &tree.root, tree.height, true, None, None);
        }
        assert_eq!((tree.len(), tree.height), (21, 2));
    }

    /// The bytes all of `keys` share, and their heads past them.
    fn prefix_and_heads(keys: &Keys) -> (&[u8], Vec<u64>) {
        let heads = (0..keys.len()).map(|i| keys.heads[i]).collect();
        (keys.common(), heads)
    }

    fn heads(rests: &[&[u8]]) -> Vec<u64> {
        rests.iter().map(|rest| head(rest)).collect()
    }

    #[test]
    fn a_nodes_prefix_follows_its_keys_through_inserts_splits_and_merges() {
        let mut keys = Keys::default();
        for key in [&b"key-0003"[..], b"key-0001", b"key-0002"] {
            keys.insert(keys.below(key), key);
        }
        assert_eq!(
            prefix_and_heads(&keys),
            (&b"key-000"[..], heads(&[b"1", b"2", b"3"]))
        );
        keys.insert(keys.below(b"key-0010"), b"key-0010");
        keys.insert(keys.below(b"lock"), b"lock");
        assert_eq!(
            prefix_and_heads(&keys),
            (
                &b""[..],
                heads(&[b"key-0001", b"key-0002", b"key-0003", b"key-0010", b"lock"])
            )
        );
        let right = keys.split_off(4);
        assert_eq!(
            prefix_and_heads(&keys),
            (&b"key-00"[..], heads(&[b"01", b"02", b"03", b"10"]))
        );
        assert_eq!(prefix_and_heads(&right), (&b"lock"[..], heads(&[b""])));
        keys.remove(0);
        assert_eq!(
            prefix_and_heads(&keys),
            (&b"key-00"[..], heads(&[b"02", b"03", b"10"]))
        );
        keys.append(&right);
        assert_eq!(
            prefix_and_heads(&keys),
            (
                &b""[..],
                heads(&[b"key-0002", b"key-0003", b"key-0010", b"lock"])
            )
        );
        keys.remove(3);
        assert_eq!(prefix_and_heads(&keys).0, b"");
        keys.refresh();
        assert_eq!(
            prefix_and_heads(&keys),
            (&b"key-00"[..], heads(&[b"02", b"03", b"10"]))
        );
        for (key, found) in [
            (&b"key-0003"[..], Ok(1)),
            (b"key-00", Err(0)),
            (b"key-0", Err(0)),
            (b"jey-0005", Err(0)),
            (b"key-0005", Err(2)),
            (b"key-01", Err(3)),
            (b"z", Err(3)),
        ] {
            assert_eq!(keys.search(key), found, "{key:?}");
        }
    }

    /// The bench's 10,000 keys, which share 8 bytes or more in every leaf,
    /// at 4 KiB pages: a miss ties on no head, and a hit on its own.
    #[test]
    fn keys_that_share_a_prefix_tie_only_on_the_key_found() {
        let mut tree = Tree::with_page_size(4096);
        for i in 0..10_000u64 {
            let key = format!("key-{i:010}");
            tree.insert(key.as_bytes(), entry(key.as_bytes(), i))
                .unwrap();
        }
        let ties = |key: &[u8]| {
            let before = TIES.with(std::cell::Cell::get);
            tree.get(key).unwrap();
            TIES.with(std::cell::Cell::get) - before
        };
        assert_eq!((ties(b"key-0000absent"), ties(b"key-0000004321")), (0, 1));
    }

    /// Store tests run on 128-byte pages with keys of up to 1 KiB: nodes
    /// too big for a page are kept whole, and every change still works.
    #[test]
    fn keys_too_long_for_a_page_still_go_in_and_out() {
        let mut tree = Tree::default();
        let mut model = BTreeMap::new();
        let key = |i: u32| {
            let mut k = i.wrapping_mul(2_654_435_761).to_be_bytes().to_vec();
            k.resize(
                if i.is_multiple_of(3) {
                    300
                } else {
                    1 + i as usize % 7
                },
                b'k',
            );
            k
        };
        for i in 0..200 {
            let k = key(i);
            assert_eq!(
                tree.insert(&k, entry(&k, i.into())).unwrap(),
                model.insert(k.clone(), entry(&k, i.into()))
            );
        }
        for i in (0..200).step_by(7).chain(0..200) {
            let k = key(i);
            assert_eq!(tree.remove(&k).unwrap(), model.remove(&k));
            assert_eq!(tree.len(), model.len() as u64);
            let expected: Vec<(Vec<u8>, Entry)> =
                model.iter().map(|(k, e)| (k.clone(), *e)).collect();
            assert_eq!(all(&tree), expected);
        }
        assert_eq!(tree.height, 0);
    }

    /// The nodes in memory at or below `node`, reading no page.
    fn in_memory(node: &Node) -> usize {
        match &node.body {
            Body::Leaf { .. } => 1,
            Body::Branch { children, .. } => {
                1 + children
                    .iter()
                    .map(|child| match child {
                        Child::Node(node) => in_memory(node),
                        Child::Page(..) => 0,
                    })
                    .sum::<usize>()
            }
        }
    }

    #[test]
    fn a_removal_that_does_not_rebalance_keeps_its_neighbours_as_pages() {
        let mut tree = Tree::default();
        for i in 0..200u64 {
            let key = format!("{i:04}");
            tree.insert(key.as_bytes(), entry(key.as_bytes(), i))
                .unwrap();
        }
        let (mut tree, _pages) = evict(&tree, 0);
        assert_eq!(in_memory(&tree.root), 1);
        assert_eq!(tree.remove(b"0100").unwrap().unwrap().offset, 100);
        // The root and the path down to the key's leaf, nothing beside it.
        assert_eq!((tree.height, in_memory(&tree.root)), (2, 3));
        assert_eq!(tree.get(b"0101").unwrap().unwrap().offset, 101);
    }

    #[test]
    fn concat_of_nothing_is_an_empty_tree() {
        let tree = Tree::concat(vec![Tree::default(), Tree::default()]);
        assert_eq!(tree.get(b"a").unwrap(), None);
        check(&tree, &BTreeMap::new());
    }

    #[test]
    fn an_entry_is_16_bytes() {
        assert_eq!(size_of::<Entry>(), 16);
    }

    /// Each key and its head, checked against the prefix the keys keep.
    fn heads_match(keys: &Keys) -> Result<(), TestCaseError> {
        for j in 0..keys.len() {
            prop_assert!(keys.get(j).starts_with(keys.common()));
            prop_assert_eq!(keys.heads[j], head(&keys.get(j)[keys.prefix..]));
        }
        Ok(())
    }

    proptest! {
        /// Inserts, removals, replacements, splits and merges of keys that
        /// share long runs of one byte, against a set: every key and head
        /// matches, and a search for any key, prefix of a key, or key one
        /// byte off finds what the set's does.
        #[test]
        fn keys_search_as_a_sorted_set_does(
            ops in prop::collection::vec(
                (0u8..6, 0usize..64, 0usize..24, prop::collection::vec(0..2u8, 0..10)),
                1..200,
            ),
        ) {
            let mut keys = Keys::default();
            let mut set: BTreeSet<Vec<u8>> = BTreeSet::new();
            for (op, idx, stem, suffix) in ops {
                let k: Vec<u8> = [vec![1u8; stem], suffix].concat();
                match op {
                    0 | 1 => {
                        if !set.contains(&k) {
                            keys.insert(keys.below(&k), &k);
                            set.insert(k);
                        }
                    }
                    2 if !set.is_empty() => {
                        let i = idx % set.len();
                        let gone = set.iter().nth(i).unwrap().clone();
                        set.remove(&gone);
                        keys.remove(i);
                    }
                    3 if !set.is_empty() => {
                        let v: Vec<_> = set.iter().cloned().collect();
                        let i = idx % v.len();
                        let sorts_at_i =
                            (i == 0 || v[i - 1] < k) && (i + 1 == v.len() || k < v[i + 1]);
                        if sorts_at_i {
                            set.remove(&v[i]);
                            set.insert(k.clone());
                            keys.replace(i, &k);
                        }
                    }
                    4 if set.len() >= 2 => {
                        let right = keys.split_off(idx % (set.len() + 1));
                        heads_match(&keys)?;
                        heads_match(&right)?;
                        keys.append(&right);
                    }
                    _ => keys.refresh(),
                }
                let v: Vec<_> = set.iter().cloned().collect();
                prop_assert_eq!(keys.len(), v.len());
                for (j, key) in v.iter().enumerate() {
                    prop_assert_eq!(keys.get(j), &key[..]);
                }
                heads_match(&keys)?;
                let mut probes: Vec<Vec<u8>> = vec![vec![], vec![0], vec![1], vec![2], vec![255]];
                for key in &v {
                    for l in 0..=key.len() {
                        let mut p = key[..l].to_vec();
                        probes.push(p.clone());
                        for b in [0u8, 1, 2, 255] {
                            p.push(b);
                            probes.push(p.clone());
                            p.pop();
                        }
                        if l < key.len() {
                            let mut q = key[..=l].to_vec();
                            if q[l] > 0 {
                                q[l] -= 1;
                                probes.push(q.clone());
                                q[l] += 1;
                            }
                            q[l] = q[l].wrapping_add(1);
                            probes.push(q);
                        }
                    }
                }
                for p in probes {
                    prop_assert_eq!(
                        keys.search(&p),
                        v.binary_search(&p),
                        "probe {:?} keys {:?} prefix {}",
                        p,
                        v,
                        keys.prefix
                    );
                }
            }
        }
    }
}
