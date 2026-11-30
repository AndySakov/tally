//! Snapshots and ranges (DESIGN.md, Snapshots).

use std::iter::FusedIterator;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::tables::Tables;
use super::{Inner, Segment, Segments, Table, holding, read_set};
use crate::fs::{Fs, OsFs};
use crate::index::{Entry, Tree};
use crate::{CorruptionReason, Error, Key, Value};

/// The store as it was at one moment: every write that returned before
/// [`Store::snapshot`](crate::Store::snapshot) was called, and none that
/// starts after it. The writes of a group, a batch's among them, are in
/// it all or not at all.
///
/// Taking one is O(1). It holds the index as it was and the segment files
/// that index points into, open, so it reads the same values after a
/// compaction has removed them, and after the store is dropped. A file
/// removed while a snapshot holds it keeps its disk space until the
/// snapshot, and every clone of it, is dropped. It holds no lock: writes,
/// compaction and other snapshots go on.
///
/// It holds every table as it was, and reads one: table 0, from
/// [`Store::snapshot`](crate::Store::snapshot), or the one
/// [`table`](Self::table) views.
///
/// On the real file system it is `Send` and `Sync`, and cloning it is
/// O(1).
pub struct Snapshot<F: Fs = OsFs> {
    tables: Tables,
    /// The table it reads, and its tree: empty if it had none.
    table: u32,
    pub(super) tree: Tree,
    segments: Segments<F::File>,
    poisoned: Arc<AtomicBool>,
    store: u64,
}

impl<F: Fs> Clone for Snapshot<F> {
    fn clone(&self) -> Self {
        Snapshot {
            tables: self.tables.clone(),
            table: self.table,
            tree: self.tree.clone(),
            segments: Arc::clone(&self.segments),
            poisoned: Arc::clone(&self.poisoned),
            store: self.store,
        }
    }
}

/// `Poisoned` in place of `err`, from a read of `entry` in `segment`, if a
/// failed sync has since cut the segment back to before it.
pub(super) fn cut<L>(
    segment: &Segment<L>,
    entry: &Entry,
    poisoned: &AtomicBool,
    err: Error,
) -> Error {
    if poisoned.load(Ordering::Acquire) && !segment.holds(entry.offset) {
        return Error::Poisoned;
    }
    err
}

/// `bound` with its key copied.
pub(super) fn owned<K: AsRef<[u8]>>(bound: Bound<&K>) -> Bound<Box<[u8]>> {
    bound.map(|key| Box::from(key.as_ref()))
}

pub(super) fn as_ref(bound: &Bound<Box<[u8]>>) -> Bound<&[u8]> {
    bound.as_ref().map(|key| &**key)
}

impl<F: Fs> Snapshot<F> {
    /// The value `key` had, or `None` if it wasn't live. Read and checked
    /// as [`Store::get`](crate::Store::get) reads one. `Poisoned` for a
    /// write a failed sync has since cut from the log.
    pub fn get(&self, key: &Key) -> Result<Option<Value>, Error> {
        self.get_in(self.table, key)
    }

    /// The same moment, read in `table`: empty if it had not been created
    /// then, or had been dropped. O(1). Panics if `table` is another
    /// store's.
    pub fn table(&self, table: &Table<'_, F>) -> Snapshot<F> {
        assert_eq!(table.store.id, self.store, "a table of another store");
        Snapshot {
            table: table.id,
            tree: self.tree_of(table.id).cloned().unwrap_or_default(),
            ..self.clone()
        }
    }

    /// The live keys within `range` and their values, in byte order of
    /// the keys, from either end. A bound need not be a valid key. A
    /// range whose start is past its end holds nothing.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Iter<F> {
        self.iter_from(owned(range.start_bound()), owned(range.end_bound()))
    }

    /// Every live key and its value, in byte order of the keys.
    pub fn iter(&self) -> Iter<F> {
        self.iter_from(Bound::Unbounded, Bound::Unbounded)
    }

    /// The least live key and its value, or `None` if none was live.
    pub fn first(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next().transpose()
    }

    /// The greatest live key and its value, or `None` if none was live.
    pub fn last(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next_back().transpose()
    }

    /// How many keys were live.
    pub fn len(&self) -> u64 {
        self.tree.len()
    }

    /// Whether no key was live.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The tree of `table`, if it had one.
    pub(super) fn tree_of(&self, table: u32) -> Option<&Tree> {
        self.tables.tree(table)
    }

    pub(super) fn get_in(&self, table: u32, key: &Key) -> Result<Option<Value>, Error> {
        let Some(entry) = self.tables.entry(table, key.as_bytes())? else {
            return Ok(None);
        };
        self.read_in(table, &entry, key.as_bytes())
            .map(|(_, value)| Some(value))
    }

    fn iter_from(&self, lower: Bound<Box<[u8]>>, upper: Bound<Box<[u8]>>) -> Iter<F> {
        Iter {
            snapshot: self.clone(),
            lower,
            upper,
            front: Vec::new(),
            back: Vec::new(),
            failed: false,
        }
    }

    /// The Set record of `key` that `entry` points at. The snapshot holds
    /// every segment its index points into, so an entry no segment holds
    /// lies past where a failed sync cut its segment back, as does one
    /// whose read fails because the cut landed while it read.
    pub(super) fn read(&self, entry: &Entry, key: &[u8]) -> Result<(Key, Value), Error> {
        self.read_in(self.table, entry, key)
    }

    /// `read`, for a key of `table`.
    pub(super) fn read_in(
        &self,
        table: u32,
        entry: &Entry,
        key: &[u8],
    ) -> Result<(Key, Value), Error> {
        let Some(segment) = holding(&self.segments, entry.offset) else {
            if self.poisoned.load(Ordering::Acquire) {
                return Err(Error::Poisoned);
            }
            return Err(Error::Corruption {
                offset: entry.offset,
                reason: CorruptionReason::IndexMismatch,
            });
        };
        read_set(&**segment, entry, table, key)
            .map_err(|err| cut(segment, entry, &self.poisoned, err))
    }
}

/// The keys and values of a range of a [`Snapshot`], in byte order of the
/// keys, from either end. Each value is read from the log and checked as
/// it is yielded, as [`Store::get`](crate::Store::get) reads one. An error
/// is about that key alone: iteration goes on with the next.
pub struct Iter<F: Fs = OsFs> {
    snapshot: Snapshot<F>,
    /// Keys left from the front are past this, and from the back below
    /// `upper`: each moves past every key yielded from its end.
    lower: Bound<Box<[u8]>>,
    upper: Bound<Box<[u8]>>,
    /// The rest of a leaf read from the front, least last, and from the
    /// back, greatest last. Either may hold keys the other end has since
    /// yielded, which the bound it moved stops.
    front: Vec<(Box<[u8]>, Entry)>,
    back: Vec<(Box<[u8]>, Entry)>,
    /// Whether a read of the index failed, which ends the iteration.
    failed: bool,
}

fn below(key: &[u8], upper: &Bound<Box<[u8]>>) -> bool {
    match upper {
        Bound::Unbounded => true,
        Bound::Included(upper) => key <= upper,
        Bound::Excluded(upper) => key < upper,
    }
}

fn above(key: &[u8], lower: &Bound<Box<[u8]>>) -> bool {
    match lower {
        Bound::Unbounded => true,
        Bound::Included(lower) => key >= lower,
        Bound::Excluded(lower) => key > lower,
    }
}

impl<F: Fs> Iterator for Iter<F> {
    type Item = Result<(Key, Value), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.front.is_empty() {
            let tree = &self.snapshot.tree;
            if let Err(err) =
                tree.fill_front(as_ref(&self.lower), as_ref(&self.upper), &mut self.front)
            {
                self.failed = true;
                return Some(Err(err));
            }
            self.front.reverse();
        }
        let (key, entry) = self.front.pop()?;
        if !below(&key, &self.upper) {
            self.front.clear();
            return None;
        }
        let read = self.snapshot.read(&entry, &key);
        self.lower = Bound::Excluded(key);
        Some(read)
    }
}

impl<F: Fs> DoubleEndedIterator for Iter<F> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.back.is_empty() {
            let tree = &self.snapshot.tree;
            if let Err(err) =
                tree.fill_back(as_ref(&self.lower), as_ref(&self.upper), &mut self.back)
            {
                self.failed = true;
                return Some(Err(err));
            }
            self.back.reverse();
        }
        let (key, entry) = self.back.pop()?;
        if !above(&key, &self.lower) {
            self.back.clear();
            return None;
        }
        let read = self.snapshot.read(&entry, &key);
        self.upper = Bound::Excluded(key);
        Some(read)
    }
}

impl<F: Fs> FusedIterator for Iter<F> {}

impl<F: Fs> Inner<F> {
    /// The index as last published and the segments it points into, taken
    /// under the index's read lock. Segments leave the list only once a
    /// published index no longer points into them, and no index can be
    /// published while the lock is held, so the list holds every one this
    /// index points into.
    pub(crate) fn snapshot(&self) -> Snapshot<F> {
        self.snapshot_at().0
    }

    /// `snapshot`, and the end of the last group of writes it holds.
    pub(crate) fn snapshot_at(&self) -> (Snapshot<F>, u64) {
        let tables = self.tables();
        let snapshot = Snapshot {
            tree: tables.tree(0).expect("table 0").clone(),
            tables: tables.clone(),
            table: 0,
            segments: self.segments(),
            poisoned: Arc::clone(&self.poisoned),
            store: self.id,
        };
        (snapshot, self.published_end.load(Ordering::Relaxed))
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Iter<F> {
        self.snapshot().range(range)
    }
}
