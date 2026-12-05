//! Checkpoints (DESIGN 4.2): the dirty nodes of the trees a freeze took,
//! written to free pages of `tally.index`, then the meta page that names
//! them and the state blob.

#![cfg_attr(not(test), allow(dead_code))]

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::ops::Range;
use std::sync::Arc;

use super::free::Free;
use super::meta::{self, Live, Meta, Root, State, Unrepointed};
use super::page::{self, PageRef};
use super::pager::{Pager, id_len};
use super::{Body, Child, Epoch, Gone, Node, NodeId, Origin, Tree, Unlinked};
use crate::Error;
use crate::fs::PageFile;

/// What a freeze took for a checkpoint to write.
pub(crate) struct Frozen {
    /// Every table's tree, by id in order.
    pub(crate) trees: Vec<(u32, Tree)>,
    /// What the trees unlinked since the last freeze, and the tables
    /// dropped.
    pub(crate) unlinked: Unlinked,
    /// The end of the log the trees reflect.
    pub(crate) end: u64,
    /// A compaction's copies the trees don't point at yet: their base,
    /// where they end, and the segments it cleans.
    pub(crate) unrepointed: Option<(u64, u64, Vec<u64>)>,
    /// Each segment's base, length and live bytes.
    pub(crate) segments: Vec<(u64, u64, u64)>,
}

impl Frozen {
    /// Where replay of the log starts for this checkpoint: its end, or the
    /// unrepointed copies' base if lower.
    pub(crate) fn x(&self) -> u64 {
        self.unrepointed
            .as_ref()
            .map_or(self.end, |&(base, _, _)| base.min(self.end))
    }
}

/// Each node a checkpoint wrote, a branch as it is once written: its
/// children as pages. By the address of its id.
#[derive(Default)]
pub(crate) struct Clean(HashMap<usize, Arc<Node>>);

fn key(id: &Arc<NodeId>) -> usize {
    Arc::as_ptr(id) as usize
}

/// One checkpoint's pages, assigned and not yet durable.
pub(crate) struct Written {
    generation: u64,
    /// The epoch its freeze started.
    epoch: u64,
    runs: Vec<Range<u32>>,
    ids: Vec<Arc<NodeId>>,
    pages: Vec<(u32, Vec<u8>)>,
    freed: Vec<u32>,
    clean: Clean,
    leaves: Vec<(PageRef, Arc<Node>)>,
    blob: Vec<u32>,
    meta: Meta,
}

impl Written {
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }
}

/// How writing a checkpoint failed.
pub(crate) struct Failed {
    pub(crate) err: io::Error,
    /// Whether a later checkpoint may run: the disk was full, and nothing
    /// was fsynced.
    pub(crate) retry: bool,
}

/// The checkpoints of one open store: `tally.index`, its free pages, and
/// what the last durable checkpoint left.
pub(crate) struct Checkpoints<P> {
    pager: Arc<Pager<P>>,
    page_size: usize,
    free: Free,
    /// The generation of the last checkpoint whose meta is durable, 0 for
    /// none.
    generation: u64,
    /// Its blob's pages, which the next checkpoint frees.
    blob: Vec<u32>,
    /// The epochs of versions from before a freeze, while any is live.
    pins: Vec<Arc<Epoch>>,
    /// The epoch each durable checkpoint's freeze started, while it has
    /// pages retired.
    froze: BTreeMap<u64, u64>,
    /// The last epoch a freeze started.
    epoch: u64,
    /// Set by a failure after which no checkpoint runs until the store is
    /// reopened (DESIGN 9.2).
    stopped: bool,
    /// The checkpoint `open` loaded, until the first checkpoint after it
    /// walks it for the pages it reaches (DESIGN 5.4).
    walk: Option<Walk>,
}

/// The pages of a loaded checkpoint to walk: each table's root and height,
/// and its blob's pages.
struct Walk {
    roots: Vec<(u32, PageRef, u8)>,
    blob: Vec<u32>,
}

/// The newest checkpoint `open` found in `tally.index`: every table's
/// tree, reading its pages from the file, and what the checkpoint
/// recorded of the log.
pub(crate) struct OnDisk {
    pub(crate) trees: Vec<(u32, Tree)>,
    /// The end of the log the trees reflect.
    pub(crate) end: u64,
    /// Where replay starts: `end`, or the base of `unrepointed` if lower.
    pub(crate) x: u64,
    /// A compaction's copies the trees don't point at yet: their base,
    /// where they end, and the segments it cleans.
    pub(crate) unrepointed: Option<(u64, u64, Vec<u64>)>,
    /// Each segment's base, length and live bytes as of the trees.
    pub(crate) segments: Vec<(u64, u64, u64)>,
}

impl<P: PageFile + Send + Sync + 'static> Checkpoints<P> {
    /// Checkpoints into `file`, which holds nothing yet.
    pub(crate) fn new(file: P, page_size: usize, cache_bytes: usize) -> Checkpoints<P> {
        Checkpoints {
            pager: Pager::new(file, page_size, cache_bytes),
            page_size,
            free: Free::new(page::FIRST_DATA),
            generation: 0,
            blob: Vec::new(),
            pins: Vec::new(),
            froze: BTreeMap::new(),
            epoch: 0,
            stopped: false,
            walk: None,
        }
    }

    /// Checkpoints into `file`, from the newest checkpoint it holds, which
    /// `open` goes on from. Reads its meta pages, its blob and each
    /// table's root page. Fails if no meta is valid, or the blob or a root
    /// is damaged.
    pub(crate) fn load(file: P, cache_bytes: usize) -> Result<(Checkpoints<P>, OnDisk), Error> {
        let meta = meta::newest(&file)?;
        let page_size = meta.page_size as usize;
        let pager = Pager::new(file, page_size, cache_bytes);
        let mut blob = Vec::new();
        let bytes =
            page::decode_blob(meta.state, meta.state_len as usize, page_size, |at, buf| {
                blob.push(at);
                page::read(pager.file(), at, buf)
            })?;
        let state = State::decode(&bytes, u64::from(meta.state.page) * page_size as u64)?;
        let mut trees = Vec::with_capacity(state.tables.len());
        let mut roots = Vec::new();
        for table in &state.tables {
            let pages = pager.table(table.id);
            trees.push((
                table.id,
                Tree::loaded(table.root, table.height, table.len, page_size, pages)?,
            ));
            if let Some(at) = table.root {
                roots.push((table.id, at, table.height));
            }
        }
        let found = OnDisk {
            trees,
            end: meta.end,
            x: meta.replay(),
            unrepointed: meta
                .unrepointed
                .map(|u| (u.base, u.copies_end, state.chosen.clone())),
            segments: state
                .segments
                .iter()
                .map(|s| (s.base, s.len, s.live))
                .collect(),
        };
        let checkpoints = Checkpoints {
            pager,
            page_size,
            free: Free::new(meta.pages),
            generation: meta.generation,
            blob: blob.clone(),
            pins: Vec::new(),
            froze: BTreeMap::new(),
            epoch: 0,
            stopped: false,
            walk: Some(Walk { roots, blob }),
        };
        Ok((checkpoints, found))
    }

    /// Finds the pages free below the loaded checkpoint's `pages`: those
    /// none of its branches or its blob names, reusable at once. Reads its
    /// branch pages, not its leaves.
    fn walk(&mut self) -> Result<(), Error> {
        let Some(walk) = &self.walk else {
            return Ok(());
        };
        let mut reachable = walk.blob.clone();
        for &(table, at, height) in &walk.roots {
            let pages = self.pager.table(table);
            let mut stack = vec![(at, height)];
            while let Some((at, height)) = stack.pop() {
                reachable.push(at.page);
                if height == 0 {
                    continue;
                }
                let node = pages.load(at, height, None, None)?;
                let Body::Branch { children, .. } = &node.body else {
                    unreachable!("a page of height {height} is a branch");
                };
                for child in children {
                    let Child::Page(at, _) = child else {
                        unreachable!("a node read from a page has its children on pages");
                    };
                    stack.push((*at, height - 1));
                }
            }
        }
        let free = Free::found(self.free.end(), reachable, self.generation)
            .map_err(|page| page::damaged(page, self.page_size))?;
        self.free = free;
        self.froze.insert(self.generation, 0);
        self.walk = None;
        Ok(())
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stopped
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// The pages free below the file's end, and those retired and not yet
    /// reusable.
    pub(crate) fn counts(&self) -> (u64, u64) {
        self.free.counts()
    }

    /// The pages the file has room for: every page at or past it is free.
    pub(crate) fn end(&self) -> u32 {
        self.free.end()
    }

    /// The epoch a freeze starts, keeping `old`, the epochs of the master
    /// before it, until no version holds them.
    pub(crate) fn next_epoch(&mut self, old: impl IntoIterator<Item = Arc<Epoch>>) -> Arc<Epoch> {
        for epoch in old {
            if !self.pins.iter().any(|pin| Arc::ptr_eq(pin, &epoch)) {
                self.pins.push(epoch);
            }
        }
        self.epoch += 1;
        Arc::new(Epoch(self.epoch))
    }

    /// Whether the pages checkpoint `k` freed can be written again: its
    /// meta is durable, and no version from before its freeze is live
    /// (DESIGN 5.2).
    fn reusable(&self, k: u64) -> bool {
        k <= self.generation
            && self.froze.get(&k).is_some_and(|&froze| {
                self.pins
                    .iter()
                    .all(|pin| Arc::strong_count(pin) == 1 || pin.0 >= froze)
            })
    }

    /// Frees the pages of every checkpoint that `reusable` says can be.
    fn release(&mut self) {
        self.pins.retain(|pin| Arc::strong_count(pin) > 1);
        let Some(last) = self.froze.keys().take_while(|&&k| self.reusable(k)).last() else {
            return;
        };
        let last = *last;
        self.free.release(last);
        self.froze = self.froze.split_off(&(last + 1));
    }

    /// Gives every dirty node of `frozen`'s trees a page, children first,
    /// from the lowest free pages, then the blob's pages after them, and
    /// encodes them. Finds every page the checkpoint frees (DESIGN 5.1)
    /// before it sets any node's page. Fails, changing nothing but what is
    /// free, if a dropped table's branch can't be read.
    pub(crate) fn assign(&mut self, frozen: &Frozen, epoch: u64) -> Result<Written, Error> {
        self.walk()?;
        self.release();
        let k = meta::after(self.generation);
        let generation = k as u32;
        let mut freed = self.blob.clone();
        for gone in frozen.unlinked.items() {
            gone_pages(&gone, &mut freed)?;
        }
        let mut dirty: Vec<(Arc<Node>, u8, u16)> = Vec::new();
        let mut empty = Vec::new();
        for (id, tree) in &frozen.trees {
            if tree.len() == 0 {
                if !tree.root.id.taken() {
                    freed.extend(tree.root.id.origin().page().map(|at| at.page));
                    empty.push(Arc::clone(&tree.root.id));
                }
            } else {
                collect(&tree.root, tree.height, id_len(*id), &mut dirty, &mut freed);
            }
        }
        let state_len = state(frozen, Vec::new()).encode().len();
        let blob_pages = page::blob_pages(state_len, self.page_size);
        let runs = self
            .free
            .take((dirty.len() + blob_pages) as u64)
            .ok_or_else(|| io::Error::other("tally.index has no page ids left"))?;
        let mut ids = runs.iter().flat_map(|run| run.clone());
        let mut written = Written {
            generation: k,
            epoch,
            runs: runs.clone(),
            ids: Vec::with_capacity(dirty.len() + empty.len()),
            pages: Vec::with_capacity(dirty.len() + blob_pages),
            freed,
            clean: Clean::default(),
            leaves: Vec::new(),
            blob: Vec::new(),
            meta: Meta {
                page_size: self.page_size as u32,
                generation: k,
                end: frozen.end,
                unrepointed: frozen
                    .unrepointed
                    .as_ref()
                    .map(|&(base, copies_end, _)| Unrepointed { base, copies_end }),
                pages: 0,
                state: PageRef {
                    page: 0,
                    generation,
                },
                state_len: state_len as u32,
            },
        };
        for id in empty {
            id.set_empty();
            written.ids.push(id);
        }
        for (node, height, id_len) in dirty {
            let at = PageRef {
                page: ids.next().expect("taken for each"),
                generation,
            };
            node.id.set_written(Some(at));
            written.ids.push(Arc::clone(&node.id));
            let on_page = match &node.body {
                Body::Leaf { keys, entries } => page::Node::Leaf {
                    keys: keys.clone(),
                    entries: entries.clone(),
                },
                Body::Branch { keys, children } => page::Node::Branch {
                    keys: keys.clone(),
                    children: children.iter().map(page_of).collect(),
                },
            };
            let bytes = page::encode(&on_page, at, height, id_len, self.page_size);
            written.pages.push((at.page, bytes));
            match &node.body {
                Body::Leaf { .. } => {
                    written.leaves.push((at, Arc::clone(&node)));
                    written.clean.0.insert(key(&node.id), node);
                }
                Body::Branch { keys, children } => {
                    let children = children
                        .iter()
                        .map(|child| as_page(child, &written.clean))
                        .collect();
                    let clean = Node {
                        body: Body::Branch {
                            keys: keys.clone(),
                            children,
                        },
                        id: Arc::clone(&node.id),
                    };
                    written.clean.0.insert(key(&node.id), Arc::new(clean));
                }
            }
        }
        let roots = frozen
            .trees
            .iter()
            .map(|(id, tree)| Root {
                id: *id,
                root: (tree.len() > 0).then(|| tree.root.id.written().expect("written above")),
                height: tree.height,
                len: tree.len(),
            })
            .collect();
        let blob = state(frozen, roots).encode();
        written.blob = ids.collect();
        written.meta.state.page = written.blob[0];
        written.meta.pages = self.free.end();
        let encoded = page::encode_blob(&blob, &written.blob, generation, self.page_size);
        written
            .pages
            .extend(written.blob.iter().copied().zip(encoded));
        Ok(written)
    }

    /// Writes `written`'s pages, fsyncs them, then writes its meta page and
    /// fsyncs that (DESIGN 4.2, steps 3 to 5).
    pub(crate) fn write(&self, written: &mut Written) -> Result<(), Failed> {
        let file = self.pager.file();
        let failed = |err: io::Error, write: bool| Failed {
            retry: write && err.kind() == io::ErrorKind::StorageFull,
            err,
        };
        page::write(file, &mut written.pages).map_err(|err| failed(err, true))?;
        file.sync().map_err(|err| failed(err, false))?;
        let slot = written.generation & 1;
        file.write_all_at(&written.meta.encode(), slot * self.page_size as u64)
            .map_err(|err| failed(err, true))?;
        file.sync().map_err(|err| failed(err, false))
    }

    /// Undoes `written` after it failed: its nodes have no page again, and
    /// the pages it took are free. Stops checkpoints unless `retry`.
    pub(crate) fn fail(&mut self, written: Written, retry: bool) {
        for id in &written.ids {
            id.set_written(None);
        }
        self.free.put_back(&written.runs);
        self.stopped |= !retry;
    }

    /// Takes `written`, whose meta is durable, as the last checkpoint: the
    /// pages it freed are retired under its generation, and the leaves it
    /// wrote go in the cache. Returns its nodes as pages, for the master's
    /// trees to swap in.
    pub(crate) fn commit(&mut self, written: Written) -> Clean {
        let k = written.generation;
        self.free.retire(k, written.freed);
        self.froze.insert(k, written.epoch);
        self.generation = k;
        self.blob = written.blob;
        for id in &written.ids {
            id.settle();
        }
        for (at, leaf) in written.leaves {
            let bytes = leaf.size();
            self.pager.cache(at, leaf, bytes);
        }
        written.clean
    }

    /// Takes the nodes a checkpoint wrote, `clean`, into table `table`'s
    /// tree as the pages it wrote them to, read through the pager from now
    /// on. Copies only the nodes changed since its freeze on the paths to
    /// them.
    pub(crate) fn swap(&self, table: u32, tree: &mut Tree, clean: &Clean) {
        tree.pages = Some(self.pager.table(table));
        if tree.root.id.written().is_some() {
            if let Some(root) = clean.0.get(&key(&tree.root.id)) {
                tree.root = Arc::clone(root);
            }
            return;
        }
        if let Some(root) = swapped(&tree.root, clean) {
            tree.root = root;
        }
    }
}

/// The state blob of `frozen` with `roots`.
fn state(frozen: &Frozen, roots: Vec<Root>) -> State {
    let tables = if roots.is_empty() {
        frozen
            .trees
            .iter()
            .map(|(id, _)| Root {
                id: *id,
                root: None,
                height: 0,
                len: 0,
            })
            .collect()
    } else {
        roots
    };
    State {
        tables,
        segments: frozen
            .segments
            .iter()
            .map(|&(base, len, live)| Live { base, len, live })
            .collect(),
        chosen: frozen
            .unrepointed
            .as_ref()
            .map_or_else(Vec::new, |(_, _, chosen)| chosen.clone()),
    }
}

/// Adds each dirty node below and at `node`, children first, with its
/// height and its table's id length, to `dirty`, and the page each
/// replaces to `freed`.
fn collect(
    node: &Arc<Node>,
    height: u8,
    id_len: u16,
    dirty: &mut Vec<(Arc<Node>, u8, u16)>,
    freed: &mut Vec<u32>,
) {
    if node.id.written().is_some() {
        return;
    }
    if let Body::Branch { children, .. } = &node.body {
        for child in children {
            if let Child::Node(child) = child {
                collect(child, height - 1, id_len, dirty, freed);
            }
        }
    }
    freed.extend(node.id.origin().page().map(|at| at.page));
    dirty.push((Arc::clone(node), height, id_len));
}

/// The page of a child whose node is written.
fn page_of(child: &Child) -> PageRef {
    match child {
        Child::Page(at, _) => *at,
        Child::Node(node) => node.id.written().expect("children first"),
    }
}

/// `child` as a page, holding its branch.
fn as_page(child: &Child, clean: &Clean) -> Child {
    match child {
        Child::Page(..) => child.clone(),
        Child::Node(node) => {
            let held = match &node.body {
                Body::Leaf { .. } => None,
                Body::Branch { .. } => Some(
                    clean
                        .0
                        .get(&key(&node.id))
                        .map_or_else(|| Arc::clone(node), Arc::clone),
                ),
            };
            Child::page(node.id.written().expect("children first"), held)
        }
    }
}

/// Adds the pages `gone` took to `freed`: a node's, or every page of a
/// dropped tree, reading its branches.
fn gone_pages(gone: &Gone, freed: &mut Vec<u32>) -> Result<(), Error> {
    match gone {
        Gone::Node(origin) => freed.extend(origin.page().map(|at| at.page)),
        Gone::Tree(tree) => {
            tree_pages(tree, &tree.root, tree.height, freed)?;
            for gone in tree.unlinked.items() {
                gone_pages(&gone, freed)?;
            }
        }
    }
    Ok(())
}

fn tree_pages(
    tree: &Tree,
    node: &Arc<Node>,
    height: u8,
    freed: &mut Vec<u32>,
) -> Result<(), Error> {
    freed.extend(Origin::Of(Arc::clone(&node.id)).page().map(|at| at.page));
    let Body::Branch { children, .. } = &node.body else {
        return Ok(());
    };
    for child in children {
        match child {
            Child::Node(child) => tree_pages(tree, child, height - 1, freed)?,
            Child::Page(at, _) if height == 1 => freed.push(at.page),
            Child::Page(..) => {
                let child = child.node(tree.cx(), height - 1, None, None)?;
                tree_pages(tree, &child, height - 1, freed)?;
            }
        }
    }
    Ok(())
}

impl Tree {
    /// Starts epoch `epoch` for the nodes it makes from now on, and takes
    /// what it unlinked before.
    pub(crate) fn freeze(&mut self, epoch: &Arc<Epoch>) -> Unlinked {
        self.epoch = Arc::clone(epoch);
        std::mem::take(&mut self.unlinked)
    }

    pub(crate) fn epoch(&self) -> &Arc<Epoch> {
        &self.epoch
    }

    /// An empty tree of the same page size and epoch.
    pub(crate) fn fresh(&self) -> Tree {
        Tree {
            epoch: Arc::clone(&self.epoch),
            ..Tree::with_page_size(self.page_size)
        }
    }
}

/// `node` with each child a checkpoint wrote as its page, if any is.
fn swapped(node: &Arc<Node>, clean: &Clean) -> Option<Arc<Node>> {
    let Body::Branch { keys, children } = &node.body else {
        return None;
    };
    let mut changed = false;
    let children = children
        .iter()
        .map(|child| match child {
            Child::Node(c) if c.id.written().is_some() => {
                changed = true;
                as_page(child, clean)
            }
            Child::Node(c) => match swapped(c, clean) {
                Some(c) => {
                    changed = true;
                    Child::Node(c)
                }
                None => child.clone(),
            },
            Child::Page(..) => child.clone(),
        })
        .collect();
    changed.then(|| {
        Arc::new(Node {
            body: Body::Branch {
                keys: keys.clone(),
                children,
            },
            id: Arc::clone(&node.id),
        })
    })
}
