//! The in-memory tree before it could live on pages, kept to check the
//! tree on pages against: every change and read on both must agree.

use std::mem;
use std::ops::Bound;
use std::sync::Arc;

use super::{Entry, Keys};

const MAX: usize = 8;
const MIN: usize = MAX / 4;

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
pub(super) struct Tree {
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
    pub(super) fn get(&self, key: &[u8]) -> Option<Entry> {
        let mut node = &*self.root;
        loop {
            match node {
                Node::Leaf { keys, entries } => return keys.search(key).ok().map(|i| entries[i]),
                Node::Branch { keys, children } => node = &children[keys.rank(key)],
            }
        }
    }

    /// Points `key` at `entry`, returning the entry it replaced.
    pub(super) fn insert(&mut self, key: &[u8], entry: Entry) -> Option<Entry> {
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

    pub(super) fn remove(&mut self, key: &[u8]) -> Option<Entry> {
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
    pub(super) fn for_each(&self, mut f: impl FnMut(&[u8], &Entry)) {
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
    pub(super) fn first_in(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Option<(Box<[u8]>, Entry)> {
        let (keys, entries, at) = self.first_from(lower)?;
        (at < keys.within(upper)).then(|| (Box::from(keys.get(at)), entries[at]))
    }

    /// The greatest key within both bounds, and its entry.
    pub(super) fn last_in(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Option<(Box<[u8]>, Entry)> {
        let (keys, entries, to) = self.last_from(upper)?;
        let at = to - 1;
        (at >= keys.first_within(lower)).then(|| (Box::from(keys.get(at)), entries[at]))
    }
}
