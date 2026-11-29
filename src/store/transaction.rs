//! Transactions, and what the leader checks them against (DESIGN.md,
//! Transactions).

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::iter::FusedIterator;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;

use super::commit::{Did, Done, Write};
use super::snapshot::{as_ref, owned};
use super::{Inner, Snapshot, hold};
use crate::fs::{Fs, OsFs};
use crate::index::Entry;
use crate::record::Op;
use crate::{Error, Key, Value};

/// How many bytes of history the leader keeps for live transactions
/// before the oldest of them expire.
pub(crate) const HISTORY_CAP: usize = 16 << 20;

/// What one key written costs the history, on top of its bytes: about
/// what a map entry, a queue entry and a shared allocation take.
pub(crate) const ENTRY_BYTES: usize = 96;

/// The keys of the writes committed while a transaction is live, so the
/// leader can tell whether any touched what one read.
pub(crate) struct History {
    /// How many live transactions began at each start.
    live: BTreeMap<u64, usize>,
    /// A transaction that began below this has expired.
    expired_below: u64,
    /// The offset of each key's last commit.
    by_key: BTreeMap<Arc<[u8]>, u64>,
    /// Each key recorded, at the offset it was recorded at, oldest first.
    by_commit: VecDeque<(u64, Arc<[u8]>)>,
    bytes: usize,
    cap: usize,
}

impl History {
    pub(crate) fn new() -> History {
        History {
            live: BTreeMap::new(),
            expired_below: 0,
            by_key: BTreeMap::new(),
            by_commit: VecDeque::new(),
            bytes: 0,
            cap: HISTORY_CAP,
        }
    }

    #[cfg(any(test, fuzzing))]
    pub(crate) fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// How many transactions are live, expired ones not counted.
    #[cfg(test)]
    pub(crate) fn live(&self) -> usize {
        self.live.values().sum()
    }

    fn register(&mut self, start: u64) {
        *self.live.entry(start).or_default() += 1;
    }

    fn unregister(&mut self, start: u64) {
        if start < self.expired_below {
            return;
        }
        let count = self.live.get_mut(&start).expect("a live transaction");
        *count -= 1;
        if *count == 0 {
            self.live.remove(&start);
        }
        self.prune();
    }

    /// Drops what no live transaction can conflict with: a write at `at`
    /// conflicts only with one that began at or below it.
    fn prune(&mut self) {
        let Some(&oldest) = self.live.keys().next() else {
            self.by_key.clear();
            self.by_commit.clear();
            self.bytes = 0;
            return;
        };
        while let Some((at, _)) = self.by_commit.front() {
            if *at >= oldest {
                break;
            }
            let (at, key) = self.by_commit.pop_front().expect("one is there");
            self.bytes -= key.len() + ENTRY_BYTES;
            if self.by_key.get(&key) == Some(&at) {
                self.by_key.remove(&key);
            }
        }
    }

    /// Records a group's keys at `at`, if a transaction is live to need
    /// them, then expires the oldest transactions while it holds more
    /// than its cap.
    pub(crate) fn record<'k>(&mut self, at: u64, keys: impl Iterator<Item = &'k [u8]>) {
        if self.live.is_empty() {
            return;
        }
        for key in keys {
            let key: Arc<[u8]> = Arc::from(key);
            self.bytes += key.len() + ENTRY_BYTES;
            self.by_key.insert(Arc::clone(&key), at);
            self.by_commit.push_back((at, key));
        }
        while self.bytes > self.cap {
            let Some((&oldest, _)) = self.live.first_key_value() else {
                break;
            };
            self.live.remove(&oldest);
            self.expired_below = oldest + 1;
            self.prune();
        }
    }

    pub(crate) fn expired(&self, start: u64) -> bool {
        start < self.expired_below
    }

    fn changed(&self, key: &[u8], start: u64) -> bool {
        self.by_key.get(key).is_some_and(|&at| at >= start)
    }

    fn changed_in(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>, start: u64) -> bool {
        nonempty(lower, upper)
            && self
                .by_key
                .range::<[u8], _>((lower, upper))
                .any(|(_, &at)| at >= start)
    }

    /// Whether `key` was written since `start`, by a commit or earlier in
    /// the group, whose keys are in `group`.
    pub(crate) fn touched(
        &self,
        group: &BTreeMap<Cow<[u8]>, bool>,
        key: &[u8],
        start: u64,
    ) -> bool {
        group.contains_key(key) || self.changed(key, start)
    }
}

/// Whether a range from `lower` to `upper` can hold a key.
pub(crate) fn nonempty(lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
    match (lower, upper) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        (Bound::Included(lo), Bound::Included(hi)) => lo <= hi,
        (Bound::Included(lo) | Bound::Excluded(lo), Bound::Excluded(hi))
        | (Bound::Excluded(lo), Bound::Included(hi)) => lo < hi,
    }
}

type Range = (Bound<Box<[u8]>>, Bound<Box<[u8]>>);

/// What a transaction read: keys, and ranges of keys.
#[derive(Debug, Default)]
pub(crate) struct Reads {
    points: Vec<Box<[u8]>>,
    ranges: Vec<Range>,
    /// Pops from the front read from the store's start to this.
    prefix: Option<Bound<Box<[u8]>>>,
    /// Pops from the back read from this to the store's end.
    suffix: Option<Bound<Box<[u8]>>>,
}

impl Reads {
    /// Whether a write since `start`, or one earlier in the group, whose
    /// keys are in `group`, set or deleted anything this read.
    pub(crate) fn changed(
        &self,
        history: &History,
        group: &BTreeMap<Cow<[u8]>, bool>,
        start: u64,
    ) -> bool {
        self.points
            .iter()
            .any(|key| history.touched(group, key, start))
            || self.all_ranges().any(|(lower, upper)| {
                history.changed_in(lower, upper, start)
                    || (nonempty(lower, upper)
                        && group.range::<[u8], _>((lower, upper)).next().is_some())
            })
    }
}

impl Reads {
    fn all_ranges(&self) -> impl Iterator<Item = (Bound<&[u8]>, Bound<&[u8]>)> {
        let prefix = self.prefix.iter().map(|to| (Bound::Unbounded, as_ref(to)));
        let suffix = self
            .suffix
            .iter()
            .map(|from| (as_ref(from), Bound::Unbounded));
        self.ranges
            .iter()
            .map(|(lower, upper)| (as_ref(lower), as_ref(upper)))
            .chain(prefix)
            .chain(suffix)
    }
}

/// A live transaction's place in the history: unregistered when dropped.
pub(crate) struct Registered<'s, F: Fs> {
    store: &'s Inner<F>,
    pub(crate) start: u64,
    /// The order of the last write published when it began, for tests
    /// that replay what committed in order.
    #[cfg(test)]
    seen: u64,
}

impl<F: Fs> Drop for Registered<'_, F> {
    fn drop(&mut self) {
        hold(&self.store.history).unregister(self.start);
    }
}

impl<F: Fs> Inner<F> {
    /// A snapshot and the offset it was taken at, registered in the
    /// history under its lock, so a group the snapshot misses is
    /// recorded: its leader checks for a live transaction under the same
    /// lock, which it holds until the group is published.
    pub(crate) fn begin(&self) -> (Snapshot<F>, Registered<'_, F>) {
        let mut history = hold(&self.history);
        let (snapshot, start) = self.snapshot_at();
        history.register(start);
        let registered = Registered {
            store: self,
            start,
            #[cfg(test)]
            seen: self.published_order.load(Ordering::Relaxed),
        };
        (snapshot, registered)
    }

    pub(crate) fn transaction(&self) -> Transaction<'_, F> {
        let (snapshot, registered) = self.begin();
        Transaction {
            registered,
            snapshot,
            writes: BTreeMap::new(),
            reads: Reads::default(),
            front: None,
            back: None,
        }
    }
}

/// A read-modify-write over the store, all or nothing: see
/// [`Store::transaction`](crate::Store::transaction).
///
/// It reads from a snapshot taken when it began, with its own writes
/// applied over it, and buffers its writes until [`commit`](Self::commit).
/// Dropping it without committing writes nothing. It borrows the store, so
/// the store stays open while it is live.
pub struct Transaction<'s, F: Fs = OsFs> {
    registered: Registered<'s, F>,
    snapshot: Snapshot<F>,
    writes: BTreeMap<Box<[u8]>, Option<Value>>,
    reads: Reads,
    /// No key at or below this is live as this transaction sees it, so
    /// the next `pop_first` looks above it.
    front: Option<Box<[u8]>>,
    /// No key at or above this is live, for `pop_last`.
    back: Option<Box<[u8]>>,
}

/// Where the key a transaction sees comes from.
enum Source {
    Own(Option<Value>),
    Log(Entry),
}

fn copy(value: &Value) -> Value {
    Value::try_from(value.as_bytes()).expect("a value is a value")
}

fn key_of(bytes: &[u8]) -> Key {
    Key::try_from(bytes).expect("a key is a key")
}

/// `bound` as an upper bound, if it is above `other`.
fn higher(bound: Bound<Box<[u8]>>, other: Option<Bound<Box<[u8]>>>) -> Bound<Box<[u8]>> {
    match (bound, other) {
        (_, Some(Bound::Unbounded)) | (Bound::Unbounded, _) => Bound::Unbounded,
        (Bound::Included(a), Some(Bound::Included(b))) => Bound::Included(a.max(b)),
        (bound, _) => bound,
    }
}

/// `bound` as a lower bound, if it is below `other`.
fn lower(bound: Bound<Box<[u8]>>, other: Option<Bound<Box<[u8]>>>) -> Bound<Box<[u8]>> {
    match (bound, other) {
        (_, Some(Bound::Unbounded)) | (Bound::Unbounded, _) => Bound::Unbounded,
        (Bound::Included(a), Some(Bound::Included(b))) => Bound::Included(a.min(b)),
        (bound, _) => bound,
    }
}

impl<'s, F: Fs> Transaction<'s, F> {
    /// The value of `key` as this transaction sees it: its own write, or
    /// the snapshot's, which it then counts as read.
    pub fn get(&mut self, key: &Key) -> Result<Option<Value>, Error> {
        if let Some(own) = self.writes.get(key.as_bytes()) {
            return Ok(own.as_ref().map(copy));
        }
        self.reads.points.push(Box::from(key.as_bytes()));
        self.snapshot.get(key)
    }

    /// The live keys within `range` and their values, as this transaction
    /// sees them, in byte order from either end. What it yields counts as
    /// read as it goes: from the range's start to the last key yielded
    /// from the front, from the last key yielded from the back to its
    /// end, and all of it once an end returns `None`.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&mut self, range: R) -> TxIter<'_, 's, F> {
        let from = owned(range.start_bound());
        let to = owned(range.end_bound());
        TxIter {
            lower: from.clone(),
            upper: to.clone(),
            from,
            to,
            front: None,
            back: None,
            tx: self,
        }
    }

    /// Every live key and its value, as this transaction sees them.
    pub fn iter(&mut self) -> TxIter<'_, 's, F> {
        self.range::<&[u8], _>(..)
    }

    /// The least live key and its value, read as `range(..).next()` reads.
    pub fn first(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next().transpose()
    }

    /// The greatest live key and its value, read as `range(..).next_back()`
    /// reads.
    pub fn last(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next_back().transpose()
    }

    /// Sets `key` to `value` once this commits.
    pub fn set(&mut self, key: Key, value: Value) {
        let key = key.as_bytes();
        if self.front.as_deref().is_some_and(|front| key <= front) {
            self.front = None;
        }
        if self.back.as_deref().is_some_and(|back| key >= back) {
            self.back = None;
        }
        self.writes.insert(Box::from(key), Some(value));
    }

    /// Deletes `key` once this commits. A key that isn't live then is
    /// left as it is, and writes nothing.
    pub fn delete(&mut self, key: Key) {
        self.writes.insert(Box::from(key.as_bytes()), None);
    }

    /// Removes the least live key, `k`, and returns it with its value, or
    /// `None` if no key is live. It records `[lower, k]` as read, where
    /// `lower` is the start of the store, or all of it when no key is
    /// live, so the commit conflicts with any write in that range since
    /// this began. A run of pops from one end records one range, and each
    /// pop starts its search past the last one.
    pub fn pop_first(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.pop(true)
    }

    /// Removes the greatest live key, `k`, and returns it with its value,
    /// or `None` if no key is live. It records `[k, upper]` as read, where
    /// `upper` is the end of the store, or all of it when no key is live.
    pub fn pop_last(&mut self) -> Result<Option<(Key, Value)>, Error> {
        self.pop(false)
    }

    fn pop(&mut self, first: bool) -> Result<Option<(Key, Value)>, Error> {
        let hint = if first { &self.front } else { &self.back };
        let mut bound = hint.clone().map_or(Bound::Unbounded, Bound::Excluded);
        loop {
            let found = if first {
                self.find_first(as_ref(&bound), Bound::Unbounded)
            } else {
                self.find_last(Bound::Unbounded, as_ref(&bound))
            };
            let Some((key, source)) = found else {
                self.read_end(first, Bound::Unbounded);
                return Ok(None);
            };
            self.read_end(first, Bound::Included(key.clone()));
            let value = match source {
                Source::Own(None) => {
                    if first {
                        self.front = Some(key.clone());
                    } else {
                        self.back = Some(key.clone());
                    }
                    bound = Bound::Excluded(key);
                    continue;
                }
                Source::Own(Some(value)) => value,
                Source::Log(entry) => self.snapshot.read(&entry, &key)?.1,
            };
            self.writes.insert(key.clone(), None);
            if first {
                self.front = Some(key.clone());
            } else {
                self.back = Some(key.clone());
            }
            return Ok(Some((key_of(&key), value)));
        }
    }

    /// Records the run of pops from one end as read up to `to`.
    fn read_end(&mut self, first: bool, to: Bound<Box<[u8]>>) {
        if first {
            self.reads.prefix = Some(higher(to, self.reads.prefix.take()));
        } else {
            self.reads.suffix = Some(lower(to, self.reads.suffix.take()));
        }
    }

    /// Keeps the live keys for which `keep` is true, as `retain_in` does
    /// over every key.
    pub fn retain(&mut self, keep: impl FnMut(&Key, &Value) -> bool) -> Result<(), Error> {
        self.retain_in::<&[u8], _>(.., keep)
    }

    /// Deletes, once this commits, each live key within `range` for which
    /// `keep` is false. It reads the whole range. A key that fails to read
    /// stops it with that error, and then it deletes nothing.
    pub fn retain_in<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &mut self,
        range: R,
        mut keep: impl FnMut(&Key, &Value) -> bool,
    ) -> Result<(), Error> {
        let mut remove = Vec::new();
        for item in self.range(range) {
            let (key, value) = item?;
            if !keep(&key, &value) {
                remove.push(key);
            }
        }
        for key in remove {
            self.delete(key);
        }
        Ok(())
    }

    /// The live keys for which `remove` is true, with their values, each
    /// deleted once this commits: see [`extract_from_if`](Self::extract_from_if).
    pub fn extract_if<P: FnMut(&Key, &Value) -> bool>(
        &mut self,
        remove: P,
    ) -> ExtractIf<'_, 's, F, P> {
        self.extract_from_if::<&[u8], _, P>(.., remove)
    }

    /// The live keys within `range` for which `remove` is true, in byte
    /// order, with their values. Each one yielded is deleted once this
    /// commits, and only those: dropping the iterator before the end keeps
    /// the rest. It reads what it passes as [`range`](Self::range) does. A
    /// key that fails to read is yielded as the error and kept.
    pub fn extract_from_if<K: AsRef<[u8]>, R: RangeBounds<K>, P: FnMut(&Key, &Value) -> bool>(
        &mut self,
        range: R,
        remove: P,
    ) -> ExtractIf<'_, 's, F, P> {
        ExtractIf {
            iter: self.range(range),
            remove,
        }
    }

    /// Commits its writes as one group, all or nothing, if nothing it read
    /// was written since it began: it then behaves as if it ran alone at
    /// that point of the log. With no writes it returns `Ok` at once, even
    /// on a poisoned store: what it read is one snapshot. `Conflict` if a write committed after it
    /// began, before it in the queue, set or deleted a key it read or one
    /// within a range it read, or if it began so long ago that the record
    /// of what was written since was dropped; nothing is written then.
    /// Durable as any write is, in the store's sync mode; a failed write
    /// fails as [`Store::write`](crate::Store::write) does.
    pub fn commit(self) -> Result<(), Error> {
        self.submit().map(|_| ())
    }

    /// `commit`, returning where the leader put it among every write, or
    /// for one with no writes, where it began: the order tests replay in.
    #[cfg(test)]
    pub(crate) fn commit_ordered(self) -> Result<u64, Error> {
        let seen = self.registered.seen;
        Ok(self.submit()?.map_or(seen, |done| done.order()))
    }

    fn submit(self) -> Result<Option<Done>, Error> {
        let store = self.registered.store;
        let (write, _registered) = self.into_write();
        match write {
            None => Ok(None),
            Some(write) => store.submit(write.compress(store.compression)).map(Some),
        }
    }

    /// The write the leader validates, or `None` if it writes nothing,
    /// and its place in the history, which must stay until the write is
    /// done.
    pub(crate) fn into_write(self) -> (Option<Write>, Registered<'s, F>) {
        let Transaction {
            registered,
            writes,
            mut reads,
            ..
        } = self;
        if writes.is_empty() {
            return (None, registered);
        }
        reads.points.sort_unstable();
        reads.points.dedup();
        let ops = writes
            .into_iter()
            .map(|(key, value)| {
                let key = key_of(&key);
                match value {
                    Some(value) => Op::Set {
                        key,
                        value,
                        compressed: false,
                    },
                    None => Op::Delete { key },
                }
            })
            .collect();
        let write = Write::Commit {
            start: registered.start,
            reads,
            ops,
        };
        (Some(write), registered)
    }

    /// The least key within both bounds as this transaction sees it,
    /// deleted or not, and where it comes from.
    fn find_first(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Option<(Box<[u8]>, Source)> {
        if !nonempty(lower, upper) {
            return None;
        }
        let log = self.snapshot.tree.first_in(lower, upper);
        let own = self.writes.range::<[u8], _>((lower, upper)).next();
        match (log, own) {
            (None, None) => None,
            (Some((key, entry)), None) => Some((key, Source::Log(entry))),
            (Some((key, entry)), Some((own, _))) if *key < **own => Some((key, Source::Log(entry))),
            (_, Some((own, value))) => Some((own.clone(), Source::Own(value.as_ref().map(copy)))),
        }
    }

    /// The greatest key within both bounds as this transaction sees it.
    fn find_last(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Option<(Box<[u8]>, Source)> {
        if !nonempty(lower, upper) {
            return None;
        }
        let log = self.snapshot.tree.last_in(lower, upper);
        let own = self.writes.range::<[u8], _>((lower, upper)).next_back();
        match (log, own) {
            (None, None) => None,
            (Some((key, entry)), None) => Some((key, Source::Log(entry))),
            (Some((key, entry)), Some((own, _))) if *key > **own => Some((key, Source::Log(entry))),
            (_, Some((own, value))) => Some((own.clone(), Source::Own(value.as_ref().map(copy)))),
        }
    }
}

/// The keys and values of a range as a [`Transaction`] sees them, in byte
/// order from either end. It records what it reads as it goes, so a read
/// is never lost however it is dropped.
pub struct TxIter<'t, 's, F: Fs = OsFs> {
    tx: &'t mut Transaction<'s, F>,
    /// The range as asked for.
    from: Bound<Box<[u8]>>,
    to: Bound<Box<[u8]>>,
    /// What is left of it.
    lower: Bound<Box<[u8]>>,
    upper: Bound<Box<[u8]>>,
    /// Where in the reads each end records what it has read.
    front: Option<usize>,
    back: Option<usize>,
}

impl<F: Fs> TxIter<'_, '_, F> {
    fn read(&mut self, front: bool, range: Range) {
        let at = if front {
            &mut self.front
        } else {
            &mut self.back
        };
        match *at {
            Some(i) => self.tx.reads.ranges[i] = range,
            None => {
                *at = Some(self.tx.reads.ranges.len());
                self.tx.reads.ranges.push(range);
            }
        }
    }

    fn whole(&self) -> Range {
        (self.from.clone(), self.to.clone())
    }
}

impl<F: Fs> Iterator for TxIter<'_, '_, F> {
    type Item = Result<(Key, Value), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some((key, source)) = self.tx.find_first(as_ref(&self.lower), as_ref(&self.upper))
            else {
                let whole = self.whole();
                self.read(true, whole);
                return None;
            };
            let item = match source {
                Source::Own(None) => None,
                Source::Own(Some(value)) => Some(Ok((key_of(&key), value))),
                Source::Log(entry) => Some(self.tx.snapshot.read(&entry, &key)),
            };
            self.read(true, (self.from.clone(), Bound::Included(key.clone())));
            self.lower = Bound::Excluded(key);
            if item.is_some() {
                return item;
            }
        }
    }
}

impl<F: Fs> DoubleEndedIterator for TxIter<'_, '_, F> {
    fn next_back(&mut self) -> Option<Self::Item> {
        loop {
            let Some((key, source)) = self.tx.find_last(as_ref(&self.lower), as_ref(&self.upper))
            else {
                let whole = self.whole();
                self.read(false, whole);
                return None;
            };
            let item = match source {
                Source::Own(None) => None,
                Source::Own(Some(value)) => Some(Ok((key_of(&key), value))),
                Source::Log(entry) => Some(self.tx.snapshot.read(&entry, &key)),
            };
            self.read(false, (Bound::Included(key.clone()), self.to.clone()));
            self.upper = Bound::Excluded(key);
            if item.is_some() {
                return item;
            }
        }
    }
}

impl<F: Fs> FusedIterator for TxIter<'_, '_, F> {}

/// The keys a [`Transaction::extract_from_if`] removes, with their values.
/// Each one is deleted from the transaction as it is yielded, and no other.
pub struct ExtractIf<'t, 's, F: Fs, P> {
    iter: TxIter<'t, 's, F>,
    remove: P,
}

impl<F: Fs, P: FnMut(&Key, &Value) -> bool> Iterator for ExtractIf<'_, '_, F, P> {
    type Item = Result<(Key, Value), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.iter.next()? {
                Err(err) => return Some(Err(err)),
                Ok((key, value)) => {
                    if (self.remove)(&key, &value) {
                        self.iter.tx.writes.insert(Box::from(key.as_bytes()), None);
                        return Some(Ok((key, value)));
                    }
                }
            }
        }
    }
}

impl<F: Fs, P: FnMut(&Key, &Value) -> bool> FusedIterator for ExtractIf<'_, '_, F, P> {}

/// How many keys a batch of `Store::retain_in` judges before it commits.
#[cfg(not(any(test, fuzzing)))]
pub(crate) const RETAIN_BATCH: usize = 1024;
#[cfg(any(test, fuzzing))]
pub(crate) const RETAIN_BATCH: usize = 2;

impl<F: Fs> Inner<F> {
    pub(crate) fn pop(&self, first: bool) -> Result<Option<(Key, Value)>, Error> {
        match self.submit(Write::Pop { first })?.did {
            Did::Popped(popped) => Ok(popped),
            _ => unreachable!("a pop pops"),
        }
    }

    /// Deletes each live key within `range` for which `keep` is false, a
    /// batch of `RETAIN_BATCH` keys at a time, each from a snapshot of its
    /// own and committed on its own. A key written after its batch's
    /// snapshot is left as that write left it.
    pub(crate) fn retain_in<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        mut keep: impl FnMut(&Key, &Value) -> bool,
    ) -> Result<(), Error> {
        let mut lower = owned(range.start_bound());
        let upper = owned(range.end_bound());
        loop {
            let (snapshot, registered) = self.begin();
            let mut judged = 0;
            let mut last: Option<Box<[u8]>> = None;
            let mut remove = Vec::new();
            while judged < RETAIN_BATCH {
                let from = last
                    .as_deref()
                    .map_or_else(|| as_ref(&lower), Bound::Excluded);
                let Some((key, entry)) = snapshot.tree.first_in(from, as_ref(&upper)) else {
                    break;
                };
                let (k, v) = snapshot.read(&entry, &key)?;
                if !keep(&k, &v) {
                    remove.push(Op::Delete { key: k });
                }
                judged += 1;
                last = Some(key);
            }
            #[cfg(test)]
            self.between(super::Phase::Judged);
            if !remove.is_empty() {
                let write = Write::Remove {
                    start: registered.start,
                    ops: remove,
                };
                match self.submit(write) {
                    Ok(_) => {}
                    Err(Error::Conflict) => continue,
                    Err(err) => return Err(err),
                }
            }
            drop(registered);
            match last {
                Some(key) if judged == RETAIN_BATCH => lower = Bound::Excluded(key),
                _ => return Ok(()),
            }
        }
    }
}
