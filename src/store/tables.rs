//! Named tables (DESIGN.md, Tables): a tree per table, and the catalog of
//! their names.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use crate::index::{Checkpoints, Clean, Entry, Epoch, Index, Tree, Unlinked};
use crate::{CorruptionReason, Error, Value};

/// The bounds of a range of tagged keys.
pub(crate) type Bounds = (Bound<Box<[u8]>>, Bound<Box<[u8]>>);

/// Changes to one table's index, in order.
type Changes<'k> = Vec<(&'k [u8], Option<Entry>)>;

/// The table of names, each mapped to its table's id.
pub(crate) const CATALOG: u32 = 1;
/// The table that holds the next id to hand out, under `NEXT_ID`.
pub(crate) const COUNTER: u32 = 2;
pub(crate) const NEXT_ID: &[u8] = b"next_id";
/// The first id a named table gets.
pub(crate) const FIRST_ID: u32 = 3;

/// The names of the tables and the next id to hand out, as the catalog's
/// records say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Catalog {
    names: BTreeMap<Box<[u8]>, u32>,
    next: u32,
}

impl Default for Catalog {
    fn default() -> Self {
        Catalog {
            names: BTreeMap::new(),
            next: FIRST_ID,
        }
    }
}

impl Catalog {
    pub(crate) fn id(&self, name: &[u8]) -> Option<u32> {
        self.names.get(name).copied()
    }

    pub(crate) fn next(&self) -> u32 {
        self.next
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &[u8]> {
        self.names.keys().map(|name| &**name)
    }

    /// What a write of `value` to `key` in table `table`, the catalog or
    /// the counter, does to it. The value is one a leader wrote.
    pub(crate) fn apply(&mut self, table: u32, key: &[u8], value: Option<&[u8]>) {
        let id = |value: &[u8]| u32::from_le_bytes(value.try_into().expect("an id is 4 bytes"));
        match (table, value) {
            (CATALOG, Some(value)) => {
                self.names.insert(Box::from(key), id(value));
            }
            (CATALOG, None) => {
                self.names.remove(key);
            }
            (COUNTER, Some(value)) => self.next = id(value),
            _ => {}
        }
    }
}

/// The index of every table: table 0's tree, every other's by id, the
/// catalog's and the counter's among them, and the catalog they describe.
/// Cloning it is O(1).
#[derive(Clone)]
pub(crate) struct Tables {
    default: Tree,
    named: Arc<BTreeMap<u32, Tree>>,
    catalog: Arc<Catalog>,
    /// The tables dropped since the last freeze, and what a failed
    /// checkpoint handed back, for the next checkpoint to free.
    unlinked: Unlinked,
}

impl Default for Tables {
    fn default() -> Self {
        Tables::new(Tree::default(), BTreeMap::new(), Catalog::default())
    }
}

impl Tables {
    fn new(default: Tree, mut named: BTreeMap<u32, Tree>, catalog: Catalog) -> Tables {
        named.entry(CATALOG).or_default();
        named.entry(COUNTER).or_default();
        Tables {
            default,
            named: Arc::new(named),
            catalog: Arc::new(catalog),
            unlinked: Unlinked::default(),
        }
    }

    pub(crate) fn tree(&self, table: u32) -> Option<&Tree> {
        match table {
            0 => Some(&self.default),
            _ => self.named.get(&table),
        }
    }

    pub(crate) fn tree_mut(&mut self, table: u32) -> Option<&mut Tree> {
        match table {
            0 => Some(&mut self.default),
            _ => Arc::make_mut(&mut self.named).get_mut(&table),
        }
    }

    pub(crate) fn has(&self, table: u32) -> bool {
        table == 0 || self.named.contains_key(&table)
    }

    pub(crate) fn entry(&self, table: u32, key: &[u8]) -> Result<Option<Entry>, Error> {
        match self.tree(table) {
            Some(tree) => tree.get(key),
            None => Ok(None),
        }
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(crate) fn catalog_mut(&mut self) -> &mut Catalog {
        Arc::make_mut(&mut self.catalog)
    }

    /// Gives a new table its empty tree.
    pub(crate) fn add(&mut self, table: u32) {
        let fresh = self.default.fresh();
        Arc::make_mut(&mut self.named).entry(table).or_insert(fresh);
    }

    /// Takes a dropped table's tree out. Once a checkpoint has frozen the
    /// index, the next frees its pages.
    pub(crate) fn remove(&mut self, table: u32) -> Option<Tree> {
        let tree = Arc::make_mut(&mut self.named).remove(&table)?;
        if tree.epoch().0 > 0 {
            self.unlinked.push_tree(tree.clone());
        }
        Some(tree)
    }

    /// Starts `epoch` in every tree, and takes what they unlinked and
    /// the tables dropped since the last freeze.
    pub(crate) fn freeze(&mut self, epoch: &Arc<Epoch>) -> Unlinked {
        let mut unlinked = std::mem::take(&mut self.unlinked);
        unlinked.append(self.default.freeze(epoch));
        for tree in Arc::make_mut(&mut self.named).values_mut() {
            unlinked.append(tree.freeze(epoch));
        }
        unlinked
    }

    /// The epoch of every tree.
    pub(crate) fn epochs(&self) -> Vec<Arc<Epoch>> {
        self.trees()
            .map(|(_, tree)| Arc::clone(tree.epoch()))
            .collect()
    }

    /// Takes back what a failed checkpoint was to free.
    pub(crate) fn hand_back(&mut self, unlinked: Unlinked) {
        self.unlinked.append(unlinked);
    }

    /// Takes the nodes a checkpoint wrote as its pages, in every tree.
    pub(crate) fn swap<P>(&mut self, checkpoints: &Checkpoints<P>, clean: &Clean)
    where
        P: crate::fs::PageFile + Send + Sync + 'static,
    {
        checkpoints.swap(0, &mut self.default, clean);
        for (id, tree) in Arc::make_mut(&mut self.named).iter_mut() {
            checkpoints.swap(*id, tree, clean);
        }
    }

    /// Every table's id and tree, table 0's first.
    pub(crate) fn trees(&self) -> impl Iterator<Item = (u32, &Tree)> {
        std::iter::once((0, &self.default)).chain(self.named.iter().map(|(&id, tree)| (id, tree)))
    }

    /// Every tree written out to pages of `pager` below its root, read
    /// through it from now on, as a checkpoint will leave them.
    #[cfg(test)]
    pub(crate) fn write_out<P>(&self, pager: &Arc<crate::index::Pager<P>>) -> Result<Tables, Error>
    where
        P: crate::fs::PageFile + Send + Sync + 'static,
    {
        let mut next = crate::index::FIRST_PAGE;
        let mut out = self.clone();
        for (table, tree) in self.trees() {
            let paged = crate::index::write_out(tree, pager, table, &mut next)?;
            *out.tree_mut(table).expect("a table it has") = paged;
        }
        Ok(out)
    }

    /// Calls `f` with every entry of every table, until it fails.
    pub(crate) fn for_each(
        &self,
        mut f: impl FnMut(u32, &[u8], &Entry) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for (table, tree) in self.trees() {
            tree.for_each(|key, entry| f(table, key, entry))?;
        }
        Ok(())
    }
}

/// The trees `open`, `verify` and `repair` build from the log, one per
/// table id the log holds a record of.
#[derive(Default)]
pub(crate) struct Indexes {
    default: Option<Index>,
    named: BTreeMap<u32, Index>,
}

impl Indexes {
    pub(crate) fn new() -> Indexes {
        Indexes {
            default: Some(Index::new()),
            named: BTreeMap::new(),
        }
    }

    fn index(&mut self, table: u32) -> &mut Index {
        match table {
            0 => self.default.as_mut().expect("table 0 has an index"),
            _ => self.named.entry(table).or_insert_with(Index::new),
        }
    }

    pub(crate) fn apply(&mut self, table: u32, key: &[u8], entry: Option<Entry>) {
        let index = self.index(table);
        match entry {
            Some(entry) => {
                index.insert(key, entry);
            }
            None => {
                index.remove(key);
            }
        }
    }

    /// Applies `changes` to table 0's index, on up to `threads` threads.
    pub(crate) fn apply_default(&mut self, threads: usize, changes: &[(&[u8], Option<Entry>)]) {
        self.index(0).apply_in_order(threads, changes);
    }

    /// Applies each table's `changes` to its index, in order.
    pub(crate) fn apply_tables(&mut self, threads: usize, changes: &[(u32, &[u8], Option<Entry>)]) {
        let mut by_table: BTreeMap<u32, Changes> = BTreeMap::new();
        for &(table, key, entry) in changes {
            by_table.entry(table).or_default().push((key, entry));
        }
        let most = changes.len();
        for (table, changes) in by_table {
            let threads = if changes.len() * 2 >= most {
                threads
            } else {
                1
            };
            self.index(table).apply_in_order(threads, &changes);
        }
    }

    #[cfg(test)]
    pub(crate) fn table0(&self) -> &Index {
        self.default.as_ref().expect("table 0 has an index")
    }

    /// The index of every table the catalog names, and the catalog, which
    /// `value` reads the value of an entry of: the catalog's records can
    /// come after a table's in the log, once a compaction copies them, so
    /// it is read only once all of the log is applied. Trees of ids the
    /// catalog does not name are dropped, with their records dead. The
    /// catalog's records must be ones a tally wrote, else `Catalog`
    /// corruption at the first bad one.
    pub(crate) fn finish(
        self,
        value: impl FnMut(u32, &[u8], &Entry) -> Result<Value, Error>,
    ) -> Result<Tables, Error> {
        let default = self.default.map(Index::finish).unwrap_or_default();
        let named: BTreeMap<u32, Tree> = self
            .named
            .into_iter()
            .map(|(id, index)| (id, index.finish()))
            .collect();
        Tables::from_trees(default, named, value)
    }
}

impl Tables {
    /// The tables of `default` and `named`, with the catalog read from
    /// tables 1 and 2, reading each value with `value`. Drops the trees of
    /// tables the catalog doesn't name; a paged one's pages are freed at
    /// the next checkpoint.
    pub(crate) fn from_trees(
        default: Tree,
        mut named: BTreeMap<u32, Tree>,
        mut value: impl FnMut(u32, &[u8], &Entry) -> Result<Value, Error>,
    ) -> Result<Tables, Error> {
        let bad = |entry: &Entry| Error::Corruption {
            offset: entry.offset,
            reason: CorruptionReason::Catalog,
        };
        let id_in = |value: &Value| <[u8; 4]>::try_from(value.as_bytes()).map(u32::from_le_bytes);
        let mut catalog = Catalog::default();
        let mut entries = Vec::new();
        if let Some(counter) = named.get(&COUNTER) {
            counter.for_each(|key, entry| {
                entries.push((COUNTER, Box::from(key), *entry));
                Ok(())
            })?;
        }
        if let Some(names) = named.get(&CATALOG) {
            names.for_each(|key, entry| {
                entries.push((CATALOG, Box::from(key), *entry));
                Ok(())
            })?;
        }
        let mut ids = BTreeSet::new();
        for (table, key, entry) in entries {
            let read = value(table, &key, &entry)?;
            let id = id_in(&read).map_err(|_| bad(&entry))?;
            if table == COUNTER {
                if &*key != NEXT_ID || id < FIRST_ID {
                    return Err(bad(&entry));
                }
                catalog.next = id;
                continue;
            }
            if id < FIRST_ID || id >= catalog.next || !ids.insert(id) {
                return Err(bad(&entry));
            }
            catalog.names.insert(key, id);
        }
        let mut unlinked = Unlinked::default();
        named.retain(|id, tree| {
            let kept = *id == CATALOG || *id == COUNTER || ids.contains(id);
            if !kept && tree.paged() {
                unlinked.push_tree(tree.clone());
            }
            kept
        });
        for id in ids {
            named.entry(id).or_insert_with(|| default.fresh());
        }
        let mut tables = Tables::new(default, named, catalog);
        tables.unlinked = unlinked;
        Ok(tables)
    }
}

/// A key of table `table` as the history, a group and a transaction keep
/// it: the table's id big-endian, then the key, so keys sort by table and
/// then by key, and no two tables' keys meet.
pub(crate) fn tagged(table: u32, key: &[u8]) -> Box<[u8]> {
    [&table.to_be_bytes()[..], key].concat().into_boxed_slice()
}

/// The table and key of a tagged key.
pub(crate) fn untag(tagged: &[u8]) -> (u32, &[u8]) {
    let (id, key) = tagged.split_first_chunk::<4>().expect("a tagged key");
    (u32::from_be_bytes(*id), key)
}

/// The bounds of a range of table `table`, tagged: an unbounded end is
/// that table's end.
pub(crate) fn tagged_range(table: u32, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Bounds {
    let lower = match lower {
        Bound::Unbounded => Bound::Included(tagged(table, &[])),
        bound => bound.map(|key| tagged(table, key)),
    };
    let upper = match upper {
        Bound::Unbounded => match table.checked_add(1) {
            Some(next) => Bound::Excluded(tagged(next, &[])),
            None => Bound::Unbounded,
        },
        bound => bound.map(|key| tagged(table, key)),
    };
    (lower, upper)
}
