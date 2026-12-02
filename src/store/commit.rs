//! Writes: group commit and appends (DESIGN.md, Group commit).

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::ops::Bound;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

#[cfg(test)]
use super::Phase;
use super::tables::{CATALOG, COUNTER, Catalog, NEXT_ID, Tables, tagged, tagged_range, untag};
use super::transaction::Reads;
use super::{
    Inner, Writing, active_hint_file, hint_not_written, hold, holding, push_entry, read_set,
    remove_if_present, snapshot,
};
use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::index::{Entry, Holding, Tree};
use crate::kv::MAX_KEY_LEN;
use crate::manifest;
use crate::options::SyncMode;
use crate::record::{
    BATCH_PAYLOAD_LEN, Fields, Op, Place, decompress, encode_batch, encode_op, mark_synced,
    record_len,
};
use crate::segment::{Segment, active_hint_name, create, hint_name, log_name};
use crate::{Batch, Compression, Error, Key, Value};

/// A write a caller asked for: one operation, or a batch.
pub(crate) enum Write {
    One(Op),
    Batch(Vec<Op>),
    /// A transaction's writes, kept only if nothing it read was written
    /// since `start`.
    Commit {
        start: u64,
        reads: Reads,
        ops: Vec<Op>,
    },
    /// Deletes, each kept only if its key was not written since `start`.
    Remove {
        start: u64,
        ops: Vec<Op>,
    },
    /// A delete of the least live key of `table`, or the greatest, chosen
    /// by the leader.
    Pop {
        table: u32,
        first: bool,
    },
    /// The table named `name`, made if there is none.
    Create {
        name: Key,
    },
    /// A drop of the table named `name`, if there is one.
    Drop {
        name: Key,
    },
    Rename {
        from: Key,
        to: Key,
    },
}

/// What a write did.
#[derive(Debug)]
pub(crate) enum Did {
    Wrote,
    Popped(Option<(Key, Value)>),
    /// The id of the table named.
    Created(u32),
    /// How many keys the table dropped held, if there was one, which only
    /// tests read.
    Dropped(#[cfg_attr(not(test), allow(dead_code))] Option<u64>),
}

/// A table a group dropped, whose dead bytes are not added yet.
#[derive(Debug)]
struct Dropped {
    tree: Tree,
    /// The recounts of dead bytes before the group published the drop.
    /// A segment recounted since counts the tree's records already.
    published: u64,
    _counting: Counting,
}

/// How many dropped tables' dead bytes their callers have yet to add.
#[derive(Debug, Default)]
pub(crate) struct Dropping {
    count: Mutex<usize>,
    counted: Condvar,
}

impl Dropping {
    /// Waits until no dropped table's dead bytes are left to add.
    pub(super) fn wait(&self) {
        let mut count = hold(&self.count);
        while *count > 0 {
            count = self
                .counted
                .wait(count)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Whether every dropped table's dead bytes are added. Asked under the
    /// writer lock, under which a drop is published, it stays so.
    pub(super) fn none(&self) -> bool {
        *hold(&self.count) == 0
    }
}

/// A dropped table whose dead bytes its caller has yet to add: from the
/// group that publishes the drop until its `Dropped` goes, after the
/// caller adds them or fails to.
#[derive(Debug)]
struct Counting(Arc<Dropping>);

impl Counting {
    fn new(dropping: &Arc<Dropping>) -> Counting {
        *hold(&dropping.count) += 1;
        Counting(Arc::clone(dropping))
    }
}

impl Drop for Counting {
    fn drop(&mut self) {
        *hold(&self.0.count) -= 1;
        self.0.counted.notify_all();
    }
}

/// What a write did, and where the leader put it among every write.
#[derive(Debug)]
pub(crate) struct Done {
    pub(crate) did: Did,
    /// The table it dropped, until the write's caller adds its dead bytes
    /// in `count_drops`, before `submit` or `commit` returns.
    dropped: Option<Dropped>,
    #[cfg(test)]
    order: u64,
}

#[cfg(test)]
impl Done {
    /// Where the leader put it, in the order it took writes, which tests
    /// replay in.
    pub(crate) fn order(&self) -> u64 {
        self.order
    }
}

/// An op a group writes: a caller's, or one the leader made for a pop.
enum Kept<'w> {
    Borrowed(&'w Op),
    Owned(Op),
}

impl Kept<'_> {
    fn op(&self) -> &Op {
        match self {
            Kept::Borrowed(op) => op,
            Kept::Owned(op) => op,
        }
    }
}

impl Write {
    fn ops(&self) -> &[Op] {
        match self {
            Write::One(op) => std::slice::from_ref(op),
            Write::Batch(ops) | Write::Commit { ops, .. } | Write::Remove { ops, .. } => ops,
            Write::Pop { .. }
            | Write::Create { .. }
            | Write::Drop { .. }
            | Write::Rename { .. } => &[],
        }
    }

    /// Each Set's value compressed with `compression`, where that stores
    /// it in fewer bytes. Done on the writer's thread before it queues, so
    /// a leader never compresses another thread's values.
    pub(crate) fn compress(self, compression: Compression) -> Write {
        match self {
            Write::One(op) => Write::One(op.compress(compression)),
            Write::Batch(ops) => {
                Write::Batch(ops.into_iter().map(|op| op.compress(compression)).collect())
            }
            Write::Commit { start, reads, ops } => Write::Commit {
                start,
                reads,
                ops: ops.into_iter().map(|op| op.compress(compression)).collect(),
            },
            write => write,
        }
    }

    /// About how many bytes it writes, to cap a group.
    fn size(&self) -> usize {
        self.ops().iter().map(|op| op.fields().payload_len()).sum()
    }
}

#[derive(Default)]
pub(super) struct Queue {
    pub(super) waiting: VecDeque<(u64, Write)>,
    next: u64,
    done: HashMap<u64, Result<Done, Error>>,
    /// Whether a leader is writing a group now.
    leading: bool,
    /// How many writes the last group took.
    pub(super) last_group: usize,
}

/// The share of the last fsync's time, in percent, a leader waits for its
/// group to fill (DESIGN.md, Group commit).
const GROUP_WAIT_PERCENT: u64 = 10;

/// A group takes waiting writes until it has this many, or this many bytes.
const GROUP_MOST_WRITES: usize = 1024;

const GROUP_MOST_BYTES: usize = 4 << 20;

/// The leader of a group of writes. Hands each write its result when
/// dropped, and the next waiting thread the lead. If the leader panicked
/// before it had the results, the store is poisoned and every write in the
/// group fails with `Poisoned`.
struct Leader<'a, F: Fs> {
    store: &'a Inner<F>,
    tickets: Vec<u64>,
    results: Option<Vec<Result<Done, Error>>>,
}

impl<F: Fs> Leader<'_, F> {
    fn finish(mut self, results: Vec<Result<Done, Error>>) {
        self.results = Some(results);
    }
}

impl<F: Fs> Drop for Leader<'_, F> {
    fn drop(&mut self) {
        let results = self.results.take().unwrap_or_else(|| {
            self.store.poisoned.store(true, Ordering::Release);
            each(Error::Poisoned, self.tickets.len())
        });
        let mut queue = hold(&self.store.queue);
        queue.leading = false;
        queue.done.extend(self.tickets.drain(..).zip(results));
        drop(queue);
        self.store.committed.notify_all();
    }
}

impl Queue {
    /// The oldest waiting writes, up to a group's limits, and at least one.
    fn take_group(&mut self) -> Vec<(u64, Write)> {
        let mut group = Vec::new();
        let mut bytes = 0;
        while let Some((_, write)) = self.waiting.front() {
            let size = write.size();
            if !group.is_empty()
                && (group.len() == GROUP_MOST_WRITES || bytes + size > GROUP_MOST_BYTES)
            {
                break;
            }
            bytes += size;
            group.push(self.waiting.pop_front().expect("one is waiting"));
        }
        self.last_group = group.len();
        group
    }
}

/// `results`, each failed with `err` unless it failed already.
fn failed(results: Vec<Result<Done, Error>>, err: Error) -> Vec<Result<Done, Error>> {
    let errors = each::<()>(err, results.len());
    results
        .into_iter()
        .zip(errors)
        .map(|(result, error)| result.and_then(|done| error.map(|()| done)))
        .collect()
}

/// Applies `op`, whose record `entry` is, to `tables`: to its table's
/// tree, and to the catalog for a catalog write. Returns the entry it
/// replaced or removed. A Delete's key must be live.
fn index_op(tables: &mut Tables, op: &Op, entry: Entry) -> Result<Option<Entry>, Error> {
    let table = op.table();
    let key = op.key().as_bytes();
    if table == CATALOG || table == COUNTER {
        let value = match op {
            Op::Set { value, .. } => Some(value.as_bytes()),
            Op::Delete { .. } => None,
        };
        tables.catalog_mut().apply(table, key, value);
        if let (CATALOG, Some(value)) = (table, value) {
            tables.add(u32::from_le_bytes(value.try_into().expect("4 bytes")));
        }
    }
    let tree = tables
        .tree_mut(table)
        .expect("the leader checked the table");
    match op {
        Op::Set { .. } => tree.insert(key, entry),
        Op::Delete { .. } => tree.remove(key),
    }
}

/// `err` for each of `n` writes. `Error` isn't `Clone`: the first write
/// gets `err` itself, and the rest an `Io` error with its kind and message.
pub(super) fn each<T>(err: Error, n: usize) -> Vec<Result<T, Error>> {
    let mut results: Vec<Result<T, Error>> = (1..n).map(|_| Err(copy(&err))).collect();
    results.insert(0, Err(err));
    results
}

fn copy(err: &Error) -> Error {
    match err {
        Error::Poisoned => Error::Poisoned,
        Error::Conflict => Error::Conflict,
        Error::NoSuchTable => Error::NoSuchTable,
        Error::TableExists => Error::TableExists,
        Error::TablesExhausted => Error::TablesExhausted,
        Error::Io(io) => Error::Io(io::Error::new(io.kind(), io.to_string())),
        other => Error::Io(io::Error::other(other.to_string())),
    }
}

/// What a group writes, as the leader decides it write by write. Keys are
/// tagged with their table.
pub(super) struct Group<'w> {
    /// The keys set (`true`) or deleted (`false`) so far.
    pub(super) live: BTreeMap<Box<[u8]>, bool>,
    /// The keys set and not deleted since, each with where its Set is in
    /// `kept`, so a pop finds the least or greatest at once.
    sets: BTreeMap<Box<[u8]>, usize>,
    /// The ops that write anything, in order.
    kept: Vec<Kept<'w>>,
    /// For each table, every key of the index before this, from the front,
    /// the group has deleted or set again: where the next `pop_first` of
    /// it looks.
    front: BTreeMap<u32, Bound<Box<[u8]>>>,
    /// The same from the back, for `pop_last`.
    back: BTreeMap<u32, Bound<Box<[u8]>>>,
    /// The catalog as the group's creates, drops and renames so far leave
    /// it, once one has.
    catalog: Option<Catalog>,
    /// The tables the group created.
    created: BTreeSet<u32>,
    /// The tables the group dropped, and the result of each drop.
    pub(super) dropped: Vec<(u32, usize)>,
    /// The first read of the index that failed, which fails the group.
    failed: Option<Error>,
}

impl<'w> Group<'w> {
    fn new() -> Self {
        Group {
            live: BTreeMap::new(),
            sets: BTreeMap::new(),
            kept: Vec::new(),
            front: BTreeMap::new(),
            back: BTreeMap::new(),
            catalog: None,
            created: BTreeSet::new(),
            dropped: Vec::new(),
            failed: None,
        }
    }

    /// Whether `table` exists, given what the group has created and
    /// dropped so far.
    fn has(&self, index: &Tables, table: u32) -> bool {
        if self.dropped.iter().any(|&(id, _)| id == table) {
            return false;
        }
        self.created.contains(&table) || index.has(table)
    }

    /// Whether the group dropped `table`.
    pub(super) fn drops(&self, table: u32) -> bool {
        self.dropped.iter().any(|&(id, _)| id == table)
    }

    /// `NoSuchTable` if one of `ops` is of a table that is gone.
    fn check(&self, index: &Tables, ops: &[Op]) -> Result<(), Error> {
        match ops.iter().all(|op| self.has(index, op.table())) {
            true => Ok(()),
            false => Err(Error::NoSuchTable),
        }
    }

    /// Keeps `op` if it writes anything, given what the group has set and
    /// deleted so far: a delete of a key that isn't live writes nothing.
    fn take(&mut self, index: &Tables, kept: Kept<'w>) {
        let op = kept.op();
        let key = op.key().as_bytes();
        let tagged = tagged(op.table(), key);
        let is_set = matches!(op, Op::Set { .. });
        let was_live = match self.live.get(&tagged) {
            Some(&live) => live,
            None => match index.entry(op.table(), key) {
                Ok(found) => found.is_some(),
                Err(err) => {
                    self.failed.get_or_insert(err);
                    return;
                }
            },
        };
        if !is_set && !was_live {
            return;
        }
        if is_set {
            self.sets.insert(tagged.clone(), self.kept.len());
        } else {
            self.sets.remove(&tagged);
        }
        self.live.insert(tagged, is_set);
        self.kept.push(kept);
    }

    fn take_all(&mut self, index: &Tables, ops: &'w [Op]) {
        for op in ops {
            self.take(index, Kept::Borrowed(op));
        }
    }

    fn catalog(&mut self, index: &Tables) -> &mut Catalog {
        self.catalog.get_or_insert_with(|| index.catalog().clone())
    }

    /// A catalog write, kept, and applied to the group's catalog.
    fn write_catalog(&mut self, index: &Tables, table: u32, key: &[u8], value: Option<u32>) {
        let bytes = value.map(u32::to_le_bytes);
        self.catalog(index)
            .apply(table, key, bytes.as_ref().map(|b| &b[..]));
        let key = Key::try_from(key).expect("a name is a key");
        let op = match bytes {
            Some(bytes) => Op::Set {
                table,
                key,
                value: Value::try_from(&bytes[..]).expect("4 bytes"),
                compressed: false,
            },
            None => Op::Delete { table, key },
        };
        self.take(index, Kept::Owned(op));
    }

    /// The id of the table named `name`, made, with its catalog Set and
    /// the next id, if none is.
    fn create(&mut self, index: &Tables, name: &Key) -> Result<u32, Error> {
        let catalog = self.catalog(index);
        if let Some(id) = catalog.id(name.as_bytes()) {
            return Ok(id);
        }
        let id = catalog.next();
        let Some(next) = id.checked_add(1) else {
            return Err(Error::TablesExhausted);
        };
        self.write_catalog(index, CATALOG, name.as_bytes(), Some(id));
        self.write_catalog(index, COUNTER, NEXT_ID, Some(next));
        self.created.insert(id);
        Ok(id)
    }

    /// Drops the table named `name`, if there is one, as the result at
    /// `at` in the group.
    fn drop_table(&mut self, index: &Tables, name: &Key, at: usize) {
        let Some(id) = self.catalog(index).id(name.as_bytes()) else {
            return;
        };
        self.write_catalog(index, CATALOG, name.as_bytes(), None);
        self.dropped.push((id, at));
    }

    fn rename(&mut self, index: &Tables, from: &Key, to: &Key) -> Result<(), Error> {
        let catalog = self.catalog(index);
        let Some(id) = catalog.id(from.as_bytes()) else {
            return Err(Error::NoSuchTable);
        };
        if from == to {
            return Ok(());
        }
        if catalog.id(to.as_bytes()).is_some() {
            return Err(Error::TableExists);
        }
        self.write_catalog(index, CATALOG, from.as_bytes(), None);
        self.write_catalog(index, CATALOG, to.as_bytes(), Some(id));
        Ok(())
    }
}

const _: () = assert!(NEXT_ID.len() <= MAX_KEY_LEN);

impl<F: Fs> Inner<F> {
    /// Starts a new, empty segment at `base`, at or past the end of the
    /// log, and makes its name durable, then the manifest listing it,
    /// before anything is written to it. Not once the store is poisoned:
    /// what poisoned it may have left a segment's file past `base`.
    pub(super) fn roll(&self, writing: &Writing, base: u64) -> Result<(), Error> {
        self.writable()?;
        let segments = self.segments();
        let sealed = Arc::clone(segments.last().expect("there is always a segment"));
        // Nothing orders writes to two files: the next segment's records
        // must not land while this one's tail does not.
        self.sync_segment(writing, &sealed)?;
        let path = self.dir.join(log_name(base));
        let segment = match create(&self.fs, &path, base) {
            Ok(segment) => segment,
            Err(err) => {
                // Left with a torn header, the file would read as a segment
                // cut short once a later one is listed.
                if let Err(left) =
                    remove_if_present(&self.fs, &path).and_then(|_| self.fs.sync_dir(&self.dir))
                {
                    self.poison(left);
                }
                return Err(err.into());
            }
        };
        let mut next = segments.to_vec();
        next.push(Arc::new(segment));
        let bases: Vec<u64> = next.iter().map(|s| s.base).collect();
        // A retry would fsync a new descriptor, which Linux need not tell
        // about a failure, and the manifest must not list the segment
        // before its name is durable.
        if let Err(err) = self
            .fs
            .sync_dir(&self.dir)
            .and_then(|()| manifest::write(&self.fs, &self.dir, &bases))
        {
            return Err(self.poison(err));
        }
        // Last: a hint is best effort, and must not take the space the
        // manifest needs.
        self.seal(writing, &sealed);
        self.replace_segments(writing, next);
        *hold(&self.active_hint) = Some(hint::Writer::unfiled(self.spill_at));
        Ok(())
    }

    /// What happens to `sealed`, the active segment until now, when it takes
    /// no more writes, because a write starts the next segment or a
    /// compaction's copy goes after it: its hint gets its trailer and its
    /// own name, and it is queued for its parity, which the store's thread
    /// writes. Every record the hint lists was fsynced
    /// before its entry was added. Not fsynced: a hint that doesn't land
    /// whole fails its checks, and `open` reads the segment instead. A
    /// failure is logged and leaves no hint.
    pub(super) fn seal(&self, writing: &Writing, sealed: &Arc<Segment<F::File>>) {
        self.queue_parity(writing, sealed);
        let Some(mut writer) = hold(&self.active_hint).take() else {
            return;
        };
        let active = self.dir.join(active_hint_name(sealed.base));
        let finish = || {
            if !writer.has_file() {
                writer.give_file(active_hint_file(&self.fs, &self.dir, sealed.base)?);
            }
            writer.finish(sealed.len())?;
            self.fs
                .rename(&active, &self.dir.join(hint_name(sealed.base)))
        };
        if let Err(err) = finish() {
            hint_not_written(sealed.base, &err);
            let _ = remove_if_present(&self.fs, &active);
        }
    }

    /// Throws away the active segment's hint, for a compaction that removes
    /// the segment.
    pub(super) fn drop_active_hint(&self, _: &Writing, base: u64) {
        if let Some(writer) = hold(&self.active_hint).take()
            && writer.has_file()
        {
            let _ = remove_if_present(&self.fs, &self.dir.join(active_hint_name(base)));
        }
    }

    /// Makes every write acknowledged so far durable (DESIGN.md, `Store::sync`).
    pub(crate) fn sync(&self) -> Result<(), Error> {
        if self.sync == SyncMode::Always {
            return Ok(());
        }
        let writing = self.writer();
        self.writable()?;
        self.sync_active(&writing)
    }

    /// Fsyncs the active segment if it holds bytes that are not durable.
    pub(super) fn sync_active(&self, writing: &Writing) -> Result<(), Error> {
        self.sync_segment(writing, &self.active())
    }

    /// Fsyncs `segment` if it holds bytes that are not durable, and raises
    /// its synced length to its length. A failure poisons the store.
    pub(super) fn sync_segment(
        &self,
        writing: &Writing,
        segment: &Arc<Segment<F::File>>,
    ) -> Result<(), Error> {
        let len = segment.len();
        if segment.synced() >= len {
            return Ok(());
        }
        if let Err(err) = segment.file.sync() {
            return Err(self.failed_sync(segment, err));
        }
        #[cfg(test)]
        self.log_syncs.fetch_add(1, Ordering::Relaxed);
        segment.set_synced(len);
        if let Some(timer) = &self.timer
            && Arc::ptr_eq(segment, &self.active())
        {
            timer.synced(writing);
        }
        Ok(())
    }

    /// After a failed fsync of `segment`: poisons the store, then cuts it
    /// back to what was synced, in memory and then on disk, and fsyncs
    /// that, so pages Linux marked clean can't read back after a reopen.
    /// Index entries past the cut then read as `Poisoned`: a read that
    /// finds the segment's new end sees the store poisoned, a snapshot's
    /// among them, and so does one that fails as the file is cut.
    fn failed_sync(&self, segment: &Segment<F::File>, err: io::Error) -> Error {
        let err = self.poison(err);
        let synced = segment.synced();
        segment.set_len_written(synced);
        let _ = segment
            .set_len(segment.base + synced)
            .and_then(|()| segment.sync());
        err
    }

    /// Adds an entry to the active segment's hint for each record of a
    /// group now durable in `active`: a Batch record first if `framed`,
    /// and then the records of `ops`, inside it if so.
    fn hint_group(&self, _: &Writing, active: &Segment<F::File>, ops: &[&Op], framed: bool) {
        let mut hint = hold(&self.active_hint);
        let Some(writer) = hint.as_mut() else {
            return;
        };
        let mut push =
            |fields, key: &[u8]| push_entry(&self.fs, &self.dir, active.base, writer, fields, key);
        let (place, mut pushed) = if framed {
            (Place::Inner, push(Fields::batch(Place::Top), &[]))
        } else {
            (Place::Top, Ok(()))
        };
        for op in ops {
            pushed = pushed.and_then(|()| {
                let fields = Fields {
                    place,
                    ..op.fields()
                };
                push(fields, &op.stored_key())
            });
        }
        if let Err(err) = pushed {
            hint_not_written(active.base, &err);
            *hint = None;
            let _ = remove_if_present(&self.fs, &self.dir.join(active_hint_name(active.base)));
        }
    }

    /// Appends the records of `ops` in one write and, with `SyncMode::Always`,
    /// fsyncs it, and returns where each landed. One record is written on
    /// its own, and more inside a Batch record, so a crash keeps all of
    /// them or none; the Batch header counts as dead. That record carries
    /// `SYNCED` if the segment is durable up to where it starts. Starts a
    /// new segment first if the active one is full, so an append never
    /// spans two, or past the offsets a running compaction reserved if the
    /// active one ends where they start. A failed write is truncated away
    /// and the truncation fsynced. A failed fsync cuts the segment back to
    /// what was synced and poisons the store, and so does a failed
    /// truncation.
    pub(super) fn append(&self, writing: &Writing, ops: &[&Op]) -> Result<Vec<u64>, Error> {
        let active = self.active();
        match *writing.reserved {
            Some(reserved) if active.end() == reserved.base => self.roll(writing, reserved.end)?,
            _ if active.len() > 0 && active.len() >= self.segment_bytes => {
                self.roll(writing, active.end())?
            }
            _ => {}
        }
        let active = self.active();
        let start = active.end();
        let framed = ops.len() > 1;
        let frame_len = if framed {
            record_len(0, BATCH_PAYLOAD_LEN)
        } else {
            0
        };
        let place = if framed { Place::Inner } else { Place::Top };
        let mut buffer = vec![0u8; frame_len as usize];
        let mut offsets = Vec::with_capacity(ops.len());
        for op in ops {
            let offset = start + buffer.len() as u64;
            offsets.push(offset);
            encode_op(op, place, offset, &mut buffer);
        }
        if framed {
            let mut frame = Vec::with_capacity(frame_len as usize);
            encode_batch(buffer.len() as u64 - frame_len, start, &mut frame);
            buffer[..frame.len()].copy_from_slice(&frame);
        }
        if start == active.synced_end() {
            mark_synced(&mut buffer, start);
        }
        if let Err(err) = active.write_all_at(&buffer, start) {
            match active.set_len(start).and_then(|()| active.sync()) {
                Ok(()) => active.set_synced(active.len()),
                Err(truncate) => {
                    self.poison(truncate);
                }
            }
            return Err(err.into());
        }
        let len = active.len() + buffer.len() as u64;
        if self.sync == SyncMode::Always {
            let started = Instant::now();
            if let Err(err) = active.file.sync() {
                // Linux can mark the pages clean while reads still see
                // them, so a reopen would take the group as written and a
                // later fsync would not write it, leaving a hole before
                // later writes.
                return Err(self.failed_sync(&active, err));
            }
            let took = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.last_sync_nanos.store(took, Ordering::Relaxed);
            #[cfg(test)]
            {
                self.commits.fetch_add(1, Ordering::Relaxed);
                self.log_syncs.fetch_add(1, Ordering::Relaxed);
            }
            active.set_len_synced(len);
        } else {
            active.set_len_written(len);
            if let Some(timer) = &self.timer {
                timer.unsynced(writing);
            }
        }
        active.add_dead(frame_len);
        self.hint_group(writing, &active, ops, framed);
        Ok(offsets)
    }

    pub(crate) fn set(&self, key: Key, value: Value) -> Result<(), Error> {
        self.set_in(0, key, value)
    }

    pub(crate) fn set_in(&self, table: u32, key: Key, value: Value) -> Result<(), Error> {
        let op = Op::Set {
            table,
            key,
            value,
            compressed: false,
        };
        self.submit(Write::One(op).compress(self.compression))
            .map(|_| ())
    }

    /// Panics if `batch` has an op of another store's table.
    pub(crate) fn write(&self, batch: Batch) -> Result<(), Error> {
        assert!(
            batch.store.is_none_or(|store| store == self.id),
            "a batch holds another store's table"
        );
        if batch.is_empty() {
            return Ok(());
        }
        self.submit(Write::Batch(batch.ops).compress(self.compression))
            .map(|_| ())
    }

    pub(crate) fn delete(&self, key: Key) -> Result<(), Error> {
        self.delete_in(0, key)
    }

    pub(crate) fn delete_in(&self, table: u32, key: Key) -> Result<(), Error> {
        {
            let tables = self.tables();
            if !tables.has(table) {
                return Err(Error::NoSuchTable);
            }
            if tables.entry(table, key.as_bytes())?.is_none() {
                return Ok(());
            }
        }
        self.submit(Write::One(Op::Delete { table, key }))
            .map(|_| ())
    }

    /// Queues `write` and waits until it is done. If no group is being
    /// written, this thread leads: it takes the oldest writes waiting,
    /// writes them with one append and one fsync, and wakes their threads,
    /// then leads again if its own write was not among them.
    pub(super) fn submit(&self, write: Write) -> Result<Done, Error> {
        self.writable()?;
        let mut queue = hold(&self.queue);
        let ticket = queue.next;
        queue.next += 1;
        queue.waiting.push_back((ticket, write));
        self.arrived.notify_one();
        loop {
            if let Some(result) = queue.done.remove(&ticket) {
                drop(queue);
                let mut results = [result];
                self.count_drops(&mut results);
                let [result] = results;
                return result;
            }
            if queue.leading {
                queue = self
                    .committed
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            queue.leading = true;
            queue = self.fill(queue);
            let group = queue.take_group();
            drop(queue);
            let leader = Leader {
                store: self,
                tickets: group.iter().map(|&(ticket, _)| ticket).collect(),
                results: None,
            };
            let writes: Vec<Write> = group.into_iter().map(|(_, write)| write).collect();
            self.commit_then(&writes, move |results| leader.finish(results));
            queue = hold(&self.queue);
        }
    }

    /// Waits, as the leader, for the queue to hold as many writes as the
    /// last group took, or for a share of the last fsync's time, whichever
    /// comes first. Waits not at all if the last group was one write: a
    /// writer alone is written at once. Nor without `SyncMode::Always`: there
    /// is no fsync to share.
    fn fill<'q>(&self, mut queue: MutexGuard<'q, Queue>) -> MutexGuard<'q, Queue> {
        let want = queue.last_group;
        if self.sync != SyncMode::Always || want <= 1 || queue.waiting.len() >= want {
            return queue;
        }
        let wait = self.last_sync_nanos.load(Ordering::Relaxed) / 100 * GROUP_WAIT_PERCENT;
        let deadline = Instant::now() + Duration::from_nanos(wait);
        while queue.waiting.len() < want {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            queue = self
                .arrived
                .wait_timeout(queue, deadline - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        queue
    }

    /// How `set` and `write` compress values, for tests that commit groups
    /// themselves.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn compression(&self) -> Compression {
        self.compression
    }

    /// Writes `writes` as one group and returns each one's result, in order,
    /// then compacts if that is due.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn commit(&self, writes: &[Write]) -> Vec<Result<Done, Error>> {
        let mut out = None;
        self.commit_then(writes, |results| out = Some(results));
        let mut results = out.expect("commit_then hands the results over");
        self.count_drops(&mut results);
        results
    }

    /// Adds the dead bytes of every table `results` dropped, in each
    /// segment no recount has counted them in since, then wakes compaction
    /// if that makes it due. A drop whose tree can't be walked is durable
    /// all the same, so its write stays Ok, and owes a recount of every
    /// segment's dead bytes, which runs before compaction is woken unless
    /// `compacting` is held. Every drop
    /// is released first, so no thread waits for compaction holding a drop
    /// that compaction waits for. The walks take no lock.
    fn count_drops(&self, results: &mut [Result<Done, Error>]) {
        let mut drops = Vec::new();
        for result in results.iter_mut() {
            if let Some(dropped) = result.as_mut().ok().and_then(|done| done.dropped.take()) {
                drops.push(dropped);
            }
        }
        if drops.is_empty() {
            return;
        }
        #[cfg(test)]
        self.between(Phase::Dropped);
        let segments = self.segments();
        let mut counted = Vec::with_capacity(drops.len());
        for dropped in drops {
            let mut dead = vec![0u64; segments.len()];
            let walked = dropped.tree.for_each(|_, entry| {
                let after = segments.partition_point(|s| s.base <= entry.offset);
                if after > 0 && segments[after - 1].holds(entry.offset) {
                    dead[after - 1] += entry.record_len();
                }
                Ok(())
            });
            match walked {
                Ok(()) => counted.push((dropped, dead)),
                Err(err) => {
                    // Owed before the drop stops counting as pending, so
                    // whoever waits for no pending drop finds it owed.
                    self.owe_recount();
                    log::warn!("a dropped table's dead bytes not added, recount owed: {err}");
                }
            }
        }
        {
            let _writing = self.writer();
            for (dropped, dead) in &counted {
                for (segment, &dead) in segments.iter().zip(dead) {
                    if segment.recounted() <= dropped.published {
                        segment.add_dead(dead);
                    }
                }
            }
        }
        drop(counted);
        // Recounted before compaction judges what is due, unless a
        // compaction or a parity write holds `compacting`: a recount
        // between a repoint's runs would count its copies not yet pointed
        // at as dead. Then it stays owed to the next `writer_counted`, a
        // running compaction's once its repoint is done. The index no
        // longer holds the dropped trees, so it needs none of their pages.
        if self.recount_owed.load(Ordering::Acquire)
            && let Some(compacting) = self.try_compacting()
        {
            drop(self.writer_counted(&compacting));
        }
        self.after_group();
    }

    /// Writes `writes` as one group, after waiting for compaction if it has
    /// fallen behind, and hands `done` each one's result in order. Then, if
    /// the group wrote something, wakes the compaction thread if that is
    /// due, or without one compacts here. The results go out first: the
    /// writes are durable, and neither a slow nor a failed compaction
    /// changes that.
    fn commit_then(&self, writes: &[Write], done: impl FnOnce(Vec<Result<Done, Error>>)) {
        self.throttle();
        let writing = self.writer();
        let (results, wrote) = self.write_group(&writing, writes);
        drop(writing);
        // A drop's caller wakes compaction once it has added the dropped
        // table's dead bytes, which a compaction must not run without.
        let dropped = results.iter().any(|result| {
            matches!(
                result,
                Ok(Done {
                    dropped: Some(_),
                    ..
                })
            )
        });
        done(results);
        if wrote && !dropped {
            self.after_group();
        }
    }

    /// Writes a group with one append and one fsync, then updates the index.
    /// Returns each write's result in order, and whether it wrote anything.
    /// Decides what each write does in queue order, with the group's
    /// earlier writes in view: a transaction any of them, or a commit since
    /// it began, wrote what it read conflicts and writes nothing.
    fn write_group(&self, writing: &Writing, writes: &[Write]) -> (Vec<Result<Done, Error>>, bool) {
        if let Err(err) = self.writable() {
            return (each(err, writes.len()), false);
        }
        let tables = self.tables().clone();
        // Every node the group's reads and changes of the index reach is
        // read before anything is appended, and held until it is indexed,
        // so a read that fails fails the group while nothing is written.
        // The keys its writes name are read before the history is held.
        // Pops (`pop_in_group`) and `Group::take`'s catalog reads for
        // Create, Drop and Rename still read pages while it is held, so a
        // transaction's begin can wait on them; a read that fails there
        // fails the group before the append all the same.
        let _held = Holding::start();
        let paged = |tables: &Tables, op: &Op| tables.tree(op.table()).is_some_and(Tree::paged);
        for op in writes.iter().flat_map(Write::ops) {
            if paged(&tables, op)
                && let Err(err) = tables.entry(op.table(), op.key().as_bytes())
            {
                return (each(err, writes.len()), false);
            }
        }
        let mut group = Group::new();
        let mut results = Vec::with_capacity(writes.len());
        let history = hold(&self.history);
        for (at, write) in writes.iter().enumerate() {
            let did = match write {
                Write::One(_) | Write::Batch(_) => group
                    .check(&tables, write.ops())
                    .map(|()| group.take_all(&tables, write.ops()))
                    .map(|()| Did::Wrote),
                Write::Commit { start, reads, ops } => group.check(&tables, ops).and_then(|()| {
                    if history.expired(*start) || reads.changed(&history, &group, *start) {
                        Err(Error::Conflict)
                    } else {
                        group.take_all(&tables, ops);
                        Ok(Did::Wrote)
                    }
                }),
                Write::Remove { start, ops } => group.check(&tables, ops).and_then(|()| {
                    if history.expired(*start) {
                        Err(Error::Conflict)
                    } else {
                        for op in ops {
                            let key = tagged(op.table(), op.key().as_bytes());
                            if !history.touched(&group.live, &key, *start) {
                                group.take(&tables, Kept::Borrowed(op));
                            }
                        }
                        Ok(Did::Wrote)
                    }
                }),
                Write::Pop { table, first } => match group.has(&tables, *table) {
                    true => self
                        .pop_in_group(&tables, *table, *first, &mut group)
                        .map(Did::Popped),
                    false => Err(Error::NoSuchTable),
                },
                Write::Create { name } => group.create(&tables, name).map(Did::Created),
                Write::Drop { name } => {
                    group.drop_table(&tables, name, at);
                    Ok(Did::Dropped(None))
                }
                Write::Rename { from, to } => group.rename(&tables, from, to).map(|()| Did::Wrote),
            };
            results.push(did.map(|did| Done {
                did,
                dropped: None,
                #[cfg(test)]
                order: self.order.fetch_add(1, Ordering::Relaxed),
            }));
        }
        drop(history);
        if let Some(err) = group.failed.take() {
            return (each(err, writes.len()), false);
        }
        let ops: Vec<&Op> = group.kept.iter().map(Kept::op).collect();
        // Indexed once on a copy, so whatever indexing reads is held. A
        // tree with no page reads nothing.
        let mut trial = hold(&self.indexing).clone();
        for op in &ops {
            if paged(&trial, op)
                && let Err(err) = index_op(&mut trial, op, Entry::new(0, op.fields()))
            {
                return (failed(results, err), false);
            }
        }
        drop(trial);
        #[cfg(test)]
        if let Some(validated) = self.validated.get() {
            validated();
        }
        if ops.is_empty() {
            return (results, false);
        }
        let offsets = match self.append(writing, &ops) {
            Ok(offsets) => offsets,
            Err(err) => return (failed(results, err), false),
        };
        let at = offsets[0];
        let end = self.active().end();
        let segments = self.segments();
        let mut count = self.live.load(Ordering::Relaxed);
        let mut tables = hold(&self.indexing);
        let mut died = Vec::new();
        for (op, offset) in ops.into_iter().zip(offsets) {
            if let Err(err) = self.indexed(&mut tables, op, offset, &mut count, &mut died) {
                // The group is durable and the index can't show it: a
                // reopen reads it from the log. Until then the index stays
                // as published, so no part of the group is seen, nor any
                // of the dead bytes it would add.
                *tables = self.tables().clone();
                let err = self.poison(err);
                return (failed(results, err), false);
            }
        }
        for (at, len) in died {
            self.died(&segments, at, len);
        }
        for &(id, result) in &group.dropped {
            let published = self.recounts.load(Ordering::Relaxed);
            let dropped = tables.remove(id).map(|tree| Dropped {
                tree,
                published,
                _counting: Counting::new(&self.dropping),
            });
            if let Ok(done) = &mut results[result] {
                done.did = Did::Dropped(dropped.as_ref().map(|d| d.tree.len()));
                done.dropped = dropped;
            }
        }
        let mut history = hold(&self.history);
        let dropped = group.dropped.iter().map(|&(id, _)| id);
        history.record(at, group.live.keys().map(|key| &**key), dropped);
        // All at once, so a snapshot holds all of a group or none of it,
        // and with the history held, so a transaction that begins now
        // either is recorded or sees the group.
        self.publish_group(&tables, end);
        #[cfg(test)]
        self.published_order
            .store(self.order.load(Ordering::Relaxed), Ordering::Relaxed);
        drop(history);
        drop(tables);
        self.live.store(count, Ordering::Relaxed);
        (results, true)
    }

    /// The least live key of `table`, or the greatest, given what the
    /// group has set and deleted so far, and its value; a delete of it
    /// joins the group. It looks in the index from where the group's last
    /// pop from that end of the table stopped, so a group passes each key
    /// it deleted once, however many pops follow.
    fn pop_in_group(
        &self,
        tables: &Tables,
        table: u32,
        first: bool,
        group: &mut Group<'_>,
    ) -> Result<Option<(Key, Value)>, Error> {
        let empty = Tree::default();
        let tree = tables.tree(table).unwrap_or(&empty);
        let cursors = if first {
            &mut group.front
        } else {
            &mut group.back
        };
        let cursor = cursors.entry(table).or_insert(Bound::Unbounded);
        let in_tree = loop {
            let found = if first {
                tree.first_in(snapshot::as_ref(cursor), Bound::Unbounded)?
            } else {
                tree.last_in(Bound::Unbounded, snapshot::as_ref(cursor))?
            };
            match found {
                Some((key, _)) if group.live.get(&tagged(table, &key)) == Some(&false) => {
                    *cursor = Bound::Excluded(key);
                }
                found => break found,
            }
        };
        let (lower, upper) = tagged_range(table, Bound::Unbounded, Bound::Unbounded);
        let mut in_table = group
            .sets
            .range::<[u8], _>((snapshot::as_ref(&lower), snapshot::as_ref(&upper)));
        let in_group = if first {
            in_table.next()
        } else {
            in_table.next_back()
        };
        let from_group = match (&in_tree, in_group) {
            (_, None) => None,
            (None, Some(set)) => Some(set),
            (Some((key, _)), Some(set)) => {
                let set_key = untag(set.0).1;
                let before = if first {
                    set_key <= &**key
                } else {
                    set_key >= &**key
                };
                before.then_some(set)
            }
        };
        let (key, value) = match from_group {
            Some((tagged_key, &at)) => {
                let Op::Set {
                    value, compressed, ..
                } = group.kept[at].op()
                else {
                    unreachable!("a key the group set has its Set");
                };
                let value = if *compressed {
                    decompress(value.as_bytes()).expect("the group compressed it")
                } else {
                    Value::try_from(value.as_bytes()).expect("a value is a value")
                };
                (Box::from(untag(tagged_key).1), value)
            }
            None => {
                let Some((key, entry)) = in_tree else {
                    return Ok(None);
                };
                let Some((entry, segment)) = self.locate(table, &key, entry)? else {
                    unreachable!("only the writer deletes, and this is it");
                };
                let (_, value) = read_set(&*segment, &entry, table, &key)
                    .map_err(|err| snapshot::cut(&segment, &entry, &self.poisoned, err))?;
                let cursor = if first {
                    group.front.get_mut(&table)
                } else {
                    group.back.get_mut(&table)
                };
                *cursor.expect("set above") = Bound::Excluded(key.clone());
                (key, value)
            }
        };
        let popped = Key::try_from(&*key).expect("a key is a key");
        let delete = Op::Delete {
            table,
            key: Key::try_from(popped.as_bytes()).expect("a key is a key"),
        };
        group.take(tables, Kept::Owned(delete));
        Ok(Some((popped, value)))
    }

    /// Updates `tree` and `live`, the count of live keys, for the record
    /// of `op`, now durable at `offset`, and adds the offset and length of
    /// each record that died to `died`. A Delete's key must be live. Only
    /// the writer calls it.
    fn indexed(
        &self,
        tables: &mut Tables,
        op: &Op,
        offset: u64,
        live: &mut u64,
        died: &mut Vec<(u64, u64)>,
    ) -> Result<(), Error> {
        #[cfg(test)]
        if self.fail_indexing.load(Ordering::Relaxed) > 0
            && self.fail_indexing.fetch_sub(1, Ordering::Relaxed) == 1
        {
            return Err(Error::Io(io::Error::other("injected indexing failure")));
        }
        let counted = u64::from(op.table() == 0);
        match (op, index_op(tables, op, Entry::new(offset, op.fields()))?) {
            (Op::Set { .. }, Some(old)) => died.push((old.offset, old.record_len())),
            (Op::Set { .. }, None) => *live += counted,
            (Op::Delete { .. }, old) => {
                let old = old.expect("deleted keys are live");
                died.push((old.offset, old.record_len()));
                died.push((offset, op.fields().record_len()));
                *live -= counted;
            }
        }
        Ok(())
    }

    /// Adds `len` dead bytes to the segment holding `at`. A compaction
    /// running alongside may have pointed the record's key at a copy in a
    /// segment newer than `segments`; and if no list holds it, a compaction
    /// has removed its segment since, and its dead bytes no longer count.
    pub(super) fn died(&self, segments: &[Arc<Segment<F::File>>], at: u64, len: u64) {
        match holding(segments, at) {
            Some(segment) => segment.add_dead(len),
            None => {
                if let Some(segment) = holding(&self.segments(), at) {
                    segment.add_dead(len);
                }
            }
        }
    }
}
