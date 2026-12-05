//! Reads the nodes of `tally.index` through a cache of decoded nodes.
//!
//! The writer reads every node its group's changes will reach before it
//! appends the group, and holds them on its own thread until the group is
//! indexed (`Holding`), so indexing reads no page once the group is
//! durable: a read that fails fails the group while nothing is written.

#![cfg_attr(not(test), allow(dead_code))]

use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use super::cache::Cache;
use super::page::{self, PageRef};
use super::{Body, Child, Load, Node, NodeId};
use crate::Error;
use crate::fs::PageFile;

/// A file of pages and the nodes decoded from it.
pub(crate) struct Pager<P> {
    file: P,
    page_size: usize,
    cache: Cache<Node>,
}

/// The pages of one table's tree, whose stored keys are `id_len` bytes
/// longer than its keys.
struct Table<P> {
    pager: Arc<Pager<P>>,
    id_len: u16,
}

thread_local! {
    /// The nodes this thread has read since it started holding them.
    static HELD: RefCell<Option<HashMap<PageRef, Arc<Node>>>> = const { RefCell::new(None) };
}

/// Holds every node this thread reads, and reads them from here, until
/// dropped.
pub(crate) struct Holding(PhantomData<*const ()>);

impl Holding {
    pub(crate) fn start() -> Holding {
        HELD.with(|held| *held.borrow_mut() = Some(HashMap::new()));
        Holding(PhantomData)
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        HELD.with(|held| *held.borrow_mut() = None);
    }
}

/// How many bytes table `table`'s id adds to a key stored in the log.
pub(super) fn id_len(table: u32) -> u16 {
    match table {
        0 => 0,
        table => crate::record::id_bytes(table).1 as u16,
    }
}

impl<P: PageFile + Send + Sync + 'static> Pager<P> {
    pub(crate) fn new(file: P, page_size: usize, cache_bytes: usize) -> Arc<Pager<P>> {
        Arc::new(Pager {
            file,
            page_size,
            cache: Cache::new(cache_bytes),
        })
    }

    /// What a tree of table `table` reads its pages through.
    pub(super) fn table(self: &Arc<Self>, table: u32) -> Arc<dyn Load> {
        Arc::new(Table {
            pager: Arc::clone(self),
            id_len: id_len(table),
        })
    }

    pub(crate) fn file(&self) -> &P {
        &self.file
    }

    /// Puts `node`, read or written at `at`, in the cache.
    pub(super) fn cache(&self, at: PageRef, node: Arc<Node>, bytes: usize) {
        self.cache.insert(at, node, bytes);
    }
}

impl<P: PageFile + Send + Sync> Load for Table<P> {
    fn load(
        &self,
        at: PageRef,
        height: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Arc<Node>, Error> {
        if let Some(node) = HELD.with(|held| held.borrow().as_ref()?.get(&at).cloned()) {
            return Ok(node);
        }
        let pager = &self.pager;
        let node = match pager.cache.get(at) {
            Some(node) => node,
            None => {
                let mut bytes = vec![0; pager.page_size];
                page::read(&pager.file, at.page, &mut bytes)?;
                let body = match page::decode(&bytes, at, height, self.id_len, lower, upper)? {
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
                pager.cache.insert(at, Arc::clone(&node), node.size());
                node
            }
        };
        HELD.with(|held| {
            if let Some(held) = held.borrow_mut().as_mut() {
                held.insert(at, Arc::clone(&node));
            }
        });
        Ok(node)
    }
}

/// Writes every node of `tree` below its root to pages from `*next` on,
/// of generation 1, and returns it reading them through `pager`, as a
/// checkpoint will leave it.
#[cfg(test)]
pub(crate) fn write_out<P: PageFile + Send + Sync + 'static>(
    tree: &super::Tree,
    pager: &Arc<Pager<P>>,
    table: u32,
    next: &mut u32,
) -> Result<super::Tree, Error> {
    use super::{Keys, bounds};

    struct Out<'a, P> {
        tree: &'a super::Tree,
        pager: &'a Pager<P>,
        id_len: u16,
        next: &'a mut u32,
        pages: Vec<(u32, Vec<u8>)>,
    }

    impl<P: PageFile> Out<'_, P> {
        fn node(
            &mut self,
            node: &Node,
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
        ) -> Result<PageRef, Error> {
            let on_page = match &node.body {
                Body::Leaf { keys, entries } => page::Node::Leaf {
                    keys: keys.clone(),
                    entries: entries.clone(),
                },
                Body::Branch { keys, children } => page::Node::Branch {
                    keys: keys.clone(),
                    children: self.children(keys, children, height, lower, upper)?,
                },
            };
            let at = PageRef {
                page: *self.next,
                generation: 1,
            };
            *self.next += 1;
            let bytes = page::encode(&on_page, at, height, self.id_len, self.pager.page_size);
            self.pages.push((at.page, bytes));
            Ok(at)
        }

        fn children(
            &mut self,
            keys: &Keys,
            children: &[Child],
            height: u8,
            lower: Option<&[u8]>,
            upper: Option<&[u8]>,
        ) -> Result<Vec<PageRef>, Error> {
            let mut refs = Vec::with_capacity(children.len());
            for (i, child) in children.iter().enumerate() {
                let (lo, hi) = bounds(keys, i, lower, upper);
                let child = child.node(self.tree.cx(), height - 1, lo, hi)?;
                refs.push(self.node(&child, height - 1, lo, hi)?);
            }
            Ok(refs)
        }
    }

    assert_eq!(tree.page_size, pager.page_size, "a tree fits its pages");
    let mut out = Out {
        tree,
        pager,
        id_len: id_len(table),
        next,
        pages: Vec::new(),
    };
    let root = match &tree.root.body {
        Body::Leaf { .. } => Arc::clone(&tree.root),
        Body::Branch { keys, children } => {
            let root = Body::Branch {
                keys: keys.clone(),
                children: out
                    .children(keys, children, tree.height, None, None)?
                    .into_iter()
                    .map(|c| Child::page(c, None))
                    .collect(),
            };
            Arc::new(Node::new(root, 0))
        }
    };
    page::write(&pager.file, &mut out.pages)?;
    Ok(super::Tree {
        root,
        pages: Some(pager.table(table)),
        ..tree.clone()
    })
}
