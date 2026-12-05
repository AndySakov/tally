use std::collections::BTreeMap;
use std::fs::TryLockError;
use std::io::{self, ErrorKind};
#[cfg(any(test, fuzzing))]
use std::ops::Deref;
use std::ops::Range;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, TryLockError as TryLock,
};
use std::thread;
use std::time::Duration;

use crate::fs::{Fs, LogFile, OsFs};
use crate::hint;
use crate::index::{Checkpoints, Entry};
use crate::manifest;
use crate::options::{AutoCompact, Compression, Options, SyncMode};
use crate::record::{Fields, HEADER_LEN, Record, decode_header, decode_payload, decompress};
use crate::segment::{Segment, active_hint_name, create, log_name, parity_name};
use crate::{Batch, CorruptionReason, Error, Key, Value};

mod background;
mod checkpoint;
mod commit;
mod compact;
mod open;
mod protect;
mod repair;
mod scan;
mod snapshot;
mod table;
mod tables;
mod timer;
mod transaction;

use background::Background;
#[cfg(test)]
pub(crate) use background::Phase;
#[cfg(any(test, fuzzing))]
pub(crate) use checkpoint::Checkpointed;
#[cfg(fuzzing)]
pub(crate) use checkpoint::fuzz_index;
#[cfg(any(test, fuzzing))]
pub(crate) use commit::{Did, Write};
use commit::{Dropping, Queue};
#[cfg(test)]
pub(crate) use compact::walking;
use open::{Opened, Unfit, load, open_segments, replay};
use scan::scan;
pub use snapshot::{Iter, Snapshot};
pub use table::{Table, TxTable};
use tables::{Indexes, Tables};
use timer::Timer;
use transaction::History;
pub use transaction::{ExtractIf, Transaction, TxIter};

/// The one-file log of tally before segments, which this version refuses.
pub(crate) const LOG_FILE_NAME: &str = "tally.log";
pub(crate) const LOCK_FILE_NAME: &str = "tally.lock";

/// What `Store::repair` did: the damage it restored from parity, and the
/// damage it took out of the log. At least one of the two.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Repaired {
    /// The log offsets rewritten from parity, in the 4 KiB blocks of their
    /// segments' files, each checked; empty if none. A block that held its
    /// segment's file header starts at the segment's base, so a range is
    /// empty only for a block that held nothing but the file header.
    pub restored: Vec<Range<u64>>,
    /// What was moved aside or was already gone, `None` when parity
    /// restored everything.
    pub cut: Option<Cut>,
}

impl Repaired {
    fn new(restored: Vec<Range<u64>>, cut: Option<Cut>) -> Repaired {
        debug_assert!(!restored.is_empty() || cut.is_some(), "repaired nothing");
        Repaired { restored, cut }
    }
}

/// The damage `Store::repair` took out of the log, which parity could not
/// restore.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Cut {
    /// Offset of the first bad record, where its segment now ends, or the
    /// base of a segment whose file header was bad, which is now empty, or
    /// the end of a segment cut short of what its hint or parity lists.
    pub offset: u64,
    /// Bytes taken out of the log: everything from `offset` to the end of
    /// its segment, or the whole file of a segment whose header was bad,
    /// plus what the hint or parity lists past where a segment cut short
    /// now ends.
    pub dropped: u64,
    /// Where those bytes were saved, or `None` when they were all already
    /// gone: a segment cut short of its hint or parity on a record
    /// boundary.
    pub side_file: Option<SideFile>,
}

/// The file `Store::repair` saved the bytes it moved to.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SideFile {
    /// `tally.log.corrupt-<offset>` in the store directory.
    pub path: PathBuf,
    /// Where in the file the bytes that failed to read are, in the 4 KiB
    /// blocks of the segment's file. The file holds zeros there.
    pub unreadable: Vec<Range<u64>>,
}

/// How often writes have stalled for automatic compaction since the store
/// was opened (DESIGN.md, When it runs). All zero for a store with
/// automatic compaction off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stalls {
    /// Groups of writes slowed down: the log was past
    /// [`AutoCompact::slow_percent`], so their leader slept 1 ms.
    pub slowed: u64,
    /// Groups of writes that waited for compaction because the log was
    /// past [`AutoCompact::stop_percent`], counted as they start waiting.
    pub stopped: u64,
    /// How long those groups waited, counted as each wait ends.
    pub stopped_for: Duration,
}

/// An open store: the log's segments plus an in-memory index of every live
/// key.
///
/// Every method takes `&self`, and a `Store` on the real file system is
/// `Send` and `Sync`: share one between threads with an `Arc`. Reads run in
/// parallel with each other and with writes. Writes from several threads
/// share fsyncs (DESIGN.md, Group commit). With automatic compaction or
/// parity on, a thread of the store's own compacts and writes the parity of
/// sealed segments while writes go on; dropping the store waits for a
/// compaction it is running to finish, and stops a parity it is writing.
///
/// `F` is the file system. It is always [`OsFs`] outside tally's own tests,
/// which swap in an in-memory disk to simulate power cuts.
pub struct Store<F: Fs = OsFs> {
    inner: Arc<Inner<F>>,
}

/// What a `Store` and its thread share.
pub struct Inner<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// Holds the exclusive lock for as long as the store is open.
    _lock: F::File,
    /// In log order, none overlapping. Writes go to the last, which is
    /// never empty of a file: there is always one to write to. Readers take
    /// the list as it is; it is only replaced, by whoever holds `writing`.
    segments: RwLock<Segments<F::File>>,
    segment_bytes: u64,
    auto_compact: Option<AutoCompact>,
    /// Set once an automatic compaction has failed, until the next open.
    auto_failed: AtomicBool,
    /// Tells this store from every other in the process, for a batch.
    id: u64,
    /// The index as of the last group of writes or run of a compaction's
    /// repoint, which reads and snapshots take: a tree per table, and the
    /// catalog. Its write lock is held only to replace it.
    index: RwLock<Tables>,
    /// The end of the last group of writes published to `index`, set
    /// under its write lock: where a snapshot of it stands in the log.
    published_end: AtomicU64,
    /// What groups wrote while a transaction is live, for the leader to
    /// check transactions against (DESIGN.md, Transactions). A leader
    /// holds it while it publishes a group, and a transaction begins
    /// under it.
    history: Mutex<History>,
    /// The index those change, which they publish to `index` once they
    /// have: a group of writes all at once, and a repoint a run of leaves
    /// at a time.
    indexing: Mutex<Tables>,
    /// How many keys table 0 holds, set by the holder of `writing` once a
    /// group's changes are all in it.
    live: AtomicU64,
    /// How many times the holder of `writing` has set segments' dead bytes
    /// outright rather than added to them.
    recounts: AtomicU64,
    /// Dropped tables whose dead bytes their callers have yet to add.
    dropping: Arc<Dropping>,
    /// A dropped table's dead bytes could not be added, so the next holder
    /// of `writer_counted`, who holds `compacting`, recounts every segment's.
    recount_owed: AtomicBool,
    /// Held by whoever appends to the log or changes its segments: the
    /// leader of a group of writes, a compaction for each change it makes
    /// to the list, or `verify`. Holds the offsets a running compaction has
    /// reserved for its copies.
    writing: Mutex<Option<Reserved>>,
    /// The hint of the last segment, while it takes writes, if it has one
    /// (DESIGN.md, Hints written by writes). Only the holder of `writing`
    /// touches it.
    active_hint: Mutex<Option<hint::Writer<F::File>>>,
    /// The `hint::spill_at` of the thread that opened the store.
    spill_at: usize,
    /// Held by a compaction from start to end, by `verify`, and while a
    /// segment's parity is written.
    compacting: Mutex<()>,
    /// The store's thread and its signals, if automatic compaction or
    /// parity runs on one. Without it, the leader whose group made
    /// compaction due runs it, and then writes any parity waiting.
    background: Option<Background>,
    /// Whether sealed segments get parity (`Options::parity`).
    parity: bool,
    /// How writes compress values (`Options::compression`).
    compression: Compression,
    /// When writes are fsynced (`Options::sync`).
    sync: SyncMode,
    /// `SyncMode::Every`'s thread, on a store with threads.
    timer: Option<Timer>,
    /// Sealed segments waiting for their parity, by base: the oldest is
    /// written first.
    unprotected: Mutex<BTreeMap<u64, Arc<Segment<F::File>>>>,
    /// Writes waiting for a leader, and the results of those done.
    queue: Mutex<Queue>,
    /// Signalled when a group of writes is done.
    committed: Condvar,
    /// Signalled when a write joins the queue, for a leader waiting to
    /// fill its group.
    arrived: Condvar,
    /// How long the last fsync of the log took, in nanoseconds.
    last_sync_nanos: AtomicU64,
    /// Set by a failed fsync, or a failed truncate after a failed write:
    /// from then on writes fail with `Poisoned` (DESIGN.md, Failed fsync).
    /// Shared with snapshots, whose entries past a cut read as `Poisoned`.
    poisoned: Arc<AtomicBool>,
    /// `tally.index` and what its checkpoints keep, once one has run.
    checkpoints: Mutex<Option<crate::index::Checkpoints<F::Pages>>>,
    /// The X of the newest durable checkpoint (DESIGN 4.6), or
    /// `NO_CHECKPOINT`.
    durable_x: AtomicU64,
    /// A running compaction's copies the index does not point at yet,
    /// changed only under `indexing` (DESIGN 4.3).
    unrepointed: Mutex<Option<checkpoint::Unrepointed>>,
    /// The bytes of leaves a checkpointed index caches.
    #[cfg(test)]
    checkpoint_cache: std::sync::atomic::AtomicUsize,
    /// Appends fsynced, for tests of group commit.
    #[cfg(test)]
    commits: AtomicU64,
    /// Fsyncs of the log's segments that returned, for tests of the sync
    /// modes.
    #[cfg(test)]
    log_syncs: AtomicU64,
    /// Called at each phase of a compaction, for tests that write or wait
    /// in the middle of one.
    #[cfg(test)]
    between: std::sync::OnceLock<Between<F>>,
    /// Writes the leader has taken, in order, and as of the last group
    /// published, for tests that replay what committed in order.
    #[cfg(test)]
    order: AtomicU64,
    #[cfg(test)]
    published_order: AtomicU64,
    /// Called by a leader once it has decided what its group writes,
    /// before it appends.
    #[cfg(test)]
    validated: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// Indexing the op this many from now fails, once its group is
    /// durable; 0 for none.
    #[cfg(test)]
    pub(crate) fail_indexing: AtomicU64,
}

/// Log offsets from `base` to `end` that a compaction's copies may take.
/// The first write after them starts a segment at `end`, so every write
/// that lands during the compaction is newer than every copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reserved {
    base: u64,
    end: u64,
}

type Segments<L> = Arc<Vec<Arc<Segment<L>>>>;

#[cfg(test)]
type Between<F> = Box<dyn Fn(&Inner<F>, Phase) + Send + Sync>;

/// Holds `Store::writing`, and is the evidence that the caller does. A
/// thread that panics holding it may have left the log half changed, so
/// the store is poisoned.
struct Writing<'a> {
    reserved: MutexGuard<'a, Option<Reserved>>,
    poisoned: &'a AtomicBool,
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

/// Holds `Store::compacting`, and poisons the store if its thread panics,
/// as `Writing` does.
struct Compacting<'a> {
    _guard: MutexGuard<'a, ()>,
    poisoned: &'a AtomicBool,
}

impl Drop for Compacting<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

/// Locks `mutex` even if a thread panicked holding it. Every lock here
/// guards state a panic can't leave half changed, or the poisoned flag
/// covers it.
fn hold<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `hold`, unless another thread holds `mutex`.
fn try_hold<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(TryLock::Poisoned(poisoned)) => Some(poisoned.into_inner()),
        Err(TryLock::WouldBlock) => None,
    }
}

impl Store {
    /// Opens the store in `dir`, creating the directory and its first
    /// segment if they don't exist, and rebuilds the index: for each
    /// segment, from its hint and the records written after it if a
    /// compaction left a usable one, otherwise by reading every record. A
    /// hint that can't be used is logged as a warning and removed
    /// (DESIGN.md, Hint file). A directory written by another version of
    /// tally fails with `Unsupported`. Takes an exclusive lock on
    /// `tally.lock`: a second `open` of the same directory fails with
    /// `Locked` until this `Store` is dropped.
    ///
    /// A segment `tally.manifest` lists that is not in `dir` fails `open`
    /// with `SegmentMissing` corruption at its base, changing nothing
    /// (DESIGN.md, Manifest).
    ///
    /// A torn tail of the newest segment is saved to a side file unless it
    /// is all zeros, then truncated, fsynced and logged as a warning before
    /// `open` returns. Any other bad record `open` reads fails it with its
    /// offset; `repair` handles those (DESIGN.md, Recovery). Records a hint
    /// covers aren't read, so damage to them shows up in `get` instead.
    pub fn open(dir: impl AsRef<Path>) -> Result<Store, Error> {
        Self::open_with(dir, Options::default())
    }

    /// `open`, with `options` in place of the defaults.
    ///
    /// With `auto_compact` set, compacts before returning if the log is due
    /// (see [`AutoCompact`]), then starts a thread that compacts whenever
    /// writes make it due again. A failed automatic compaction logs a
    /// warning and turns automatic compaction off until the next open, and
    /// `open` and every write still succeed, unless the failure poisoned the
    /// store (a failed directory fsync): then `open` returns it, and later
    /// writes fail with `Poisoned`. So does a panic on that thread.
    pub fn open_with(dir: impl AsRef<Path>, options: Options) -> Result<Store, Error> {
        Self::open_in_background(OsFs, dir.as_ref(), options)
    }

    /// Makes a log that `open` refuses openable again, without opening it.
    ///
    /// First restores, from its parity, every damaged sealed segment it can
    /// (REDUNDANCY.md, `repair`): the blocks that fail to read or their
    /// checksums are decoded, written with the rest to a new file, checked,
    /// and renamed over the segment. Then moves aside the first damage left,
    /// if any, as below. Parity whose blocks are damaged while its segment
    /// is intact is removed, for the next `open` to write again.
    ///
    /// Returns `None` if `open` would succeed (a torn tail of the newest
    /// segment is left for `open` to truncate). On a corrupt record, saves
    /// every byte from it to the end of its segment in a side file, fsyncs
    /// the side file and the directory, then truncates the segment at the
    /// record and fsyncs it. A segment whose file header is damaged, or cut
    /// short in a sealed segment, goes to the side file whole and is
    /// replaced by an empty one. A segment shorter than its hint says has
    /// lost records no side file can save: the hint is removed, and a
    /// record the cut tore is repaired as a corrupt one. Unsupported records are an
    /// error, not something to repair: a newer tally can read them. So are
    /// a missing segment and a damaged manifest: put the file back, or
    /// remove `tally.manifest` to open without it. Fails with `Locked`
    /// while a `Store` is open.
    ///
    /// If the side file already exists and is the start of what would be
    /// moved, a crashed earlier run left it, and it is rewritten. Otherwise
    /// it holds bytes from an earlier repair that the log no longer has, and
    /// `repair` fails with `SideFileExists` without changing anything.
    pub fn repair(dir: impl AsRef<Path>) -> Result<Option<Repaired>, Error> {
        Self::repair_in(&OsFs, dir.as_ref())
    }
}

/// The source of every store's `id`.
static STORES: AtomicU64 = AtomicU64::new(0);

/// The index in `segments` of the segment holding the record an index
/// entry points at, or `IndexMismatch` corruption at it if none does.
/// `segments` must be no older than the index.
fn segment_of<L>(segments: &[Arc<Segment<L>>], entry: &Entry) -> Result<usize, Error> {
    let after = segments.partition_point(|s| s.base <= entry.offset);
    match after.checked_sub(1) {
        Some(i) if segments[i].holds(entry.offset) => Ok(i),
        _ => Err(Error::Corruption {
            offset: entry.offset,
            reason: CorruptionReason::IndexMismatch,
        }),
    }
}

/// Each segment's bytes no entry of `tables` covers, or `IndexMismatch`
/// at a segment its entries cover more of than it holds.
fn dead_bytes<L>(segments: &[Arc<Segment<L>>], tables: &Tables) -> Result<Vec<u64>, Error> {
    let mut live = vec![0u64; segments.len()];
    tables.for_each(|_, _, entry| {
        live[segment_of(segments, entry)?] += entry.record_len();
        Ok(())
    })?;
    segments
        .iter()
        .zip(live)
        .map(|(segment, live)| {
            segment.len().checked_sub(live).ok_or(Error::Corruption {
                offset: segment.base,
                reason: CorruptionReason::IndexMismatch,
            })
        })
        .collect()
}

/// The offset of an entry of `tables` that no segment of `segments` holds,
/// if there is one: a checkpoint's entry into a segment that is gone, which
/// replay should have moved or removed.
fn outside_the_log<L>(segments: &[Segment<L>], tables: &Tables) -> Result<Option<u64>, Error> {
    let mut outside = None;
    tables.for_each(|_, _, entry| {
        let after = segments.partition_point(|s| s.base <= entry.offset);
        let held = after > 0 && entry.offset + entry.record_len() <= segments[after - 1].end();
        if !held && outside.is_none() {
            outside = Some(entry.offset);
        }
        Ok(())
    })?;
    Ok(outside)
}

/// The segment in `segments` holding the byte at `offset`, if one does.
fn holding<L>(segments: &[Arc<Segment<L>>], offset: u64) -> Option<&Arc<Segment<L>>> {
    let after = segments.partition_point(|s| s.base <= offset);
    segments[..after].last().filter(|s| s.holds(offset))
}

fn lock(file: &impl LogFile) -> Result<(), Error> {
    match file.try_lock() {
        Ok(()) => Ok(()),
        Err(TryLockError::WouldBlock) => Err(Error::Locked),
        Err(TryLockError::Error(err)) => Err(Error::Io(err)),
    }
}

/// The record `entry` points at, in one read of the length the entry
/// gives. If the header there disagrees with the entry, or the read runs
/// past the end, falls back to `load_record`, which reads the length the
/// header gives and reports what is actually there.
fn load_indexed(file: &impl LogFile, entry: &Entry) -> Result<Record, Error> {
    let len = entry.record_len();
    let mut buf = vec![0u8; usize::try_from(len).expect("a record fits in memory")];
    let reread = || load_record(file, entry.offset);
    match file.read_exact_at(&mut buf, entry.offset) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => return reread(),
        Err(err) => return Err(err.into()),
    }
    let header_bytes = buf[..HEADER_LEN].try_into().unwrap();
    let header = decode_header(header_bytes, entry.offset).map_err(|err| err.at(entry.offset))?;
    if header.record_len() != len {
        return reread();
    }
    decode_payload(header, &buf[HEADER_LEN..]).map_err(|err| err.at(entry.offset))
}

/// The key and value of the Set record `entry` points at, which must be
/// one of `key` in `table`, decompressed if it was stored compressed.
fn read_set(
    file: &impl LogFile,
    entry: &Entry,
    table: u32,
    key: &[u8],
) -> Result<(Key, Value), Error> {
    match load_indexed(file, entry)? {
        Record::Set {
            table: stored_table,
            key: stored_key,
            value,
            compressed,
        } if stored_table == table && stored_key.as_bytes() == key => {
            if !compressed {
                return Ok((stored_key, value));
            }
            let value = decompress(value.as_bytes()).map_err(|err| err.at(entry.offset))?;
            Ok((stored_key, value))
        }
        Record::Set { .. } => Err(Error::Corruption {
            offset: entry.offset,
            reason: CorruptionReason::KeyMismatch,
        }),
        _ => Err(Error::Corruption {
            offset: entry.offset,
            reason: CorruptionReason::NotASet,
        }),
    }
}

fn load_record(file: &impl LogFile, offset: u64) -> Result<Record, Error> {
    let mut header_bytes = [0u8; HEADER_LEN];
    file.read_exact_at(&mut header_bytes, offset)?;
    let header = decode_header(&header_bytes, offset).map_err(|err| err.at(offset))?;
    let mut payload = vec![0u8; header.payload_len()];
    file.read_exact_at(&mut payload, offset + HEADER_LEN as u64)?;
    decode_payload(header, &payload).map_err(|err| err.at(offset))
}

/// Adds the entry for a record to `writer`, the hint of the segment at
/// `base`, and gives it a file under the active hint's name once it holds
/// enough to write.
fn push_entry<F: Fs>(
    fs: &F,
    dir: &Path,
    base: u64,
    writer: &mut hint::Writer<F::File>,
    fields: Fields,
    key: &[u8],
) -> io::Result<()> {
    writer.push(fields, key)?;
    if writer.wants_file() {
        writer.give_file(active_hint_file(fs, dir, base)?);
    }
    Ok(())
}

/// An index entry and the segment holding the record it points at.
type Located<L> = (Entry, Arc<Segment<L>>);

fn active_hint_file<F: Fs>(fs: &F, dir: &Path, base: u64) -> io::Result<F::File> {
    let file = fs.open_or_create(&dir.join(active_hint_name(base)))?;
    file.set_len(0)?;
    Ok(file)
}

fn hint_not_written(base: u64, err: &io::Error) {
    log::warn!(
        "could not write the hint for the segment at {base} ({err}); the next open reads it"
    );
}

/// Removes `path`. Returns whether it was there.
fn remove_if_present(fs: &impl Fs, path: &Path) -> io::Result<bool> {
    match fs.remove(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Removes the parity of the segment at `base` if it has any. Looks
/// first, so a store that never had parity removes nothing.
fn remove_parity(fs: &impl Fs, dir: &Path, base: u64) -> io::Result<()> {
    let path = dir.join(parity_name(base));
    match fs.open_existing(&path) {
        Ok(_) => fs.remove(&path),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

impl<F: Fs> Store<F> {
    /// Opens the store with automatic compaction run by the leader whose
    /// group of writes made it due, after that group's results go out, as
    /// the in-memory disk needs: it can't be shared with a thread, and the
    /// power-cut tests need every step in the same order on every run.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn open_in(fs: F, dir: &Path, options: Options) -> Result<Self, Error> {
        Ok(Store {
            inner: Arc::new(Inner::open(fs, dir, options, false)?),
        })
    }

    /// Opens the store with automatic compaction, if on, run by a thread of
    /// its own.
    pub(crate) fn open_in_background(fs: F, dir: &Path, options: Options) -> Result<Self, Error>
    where
        F: Send + Sync + 'static,
        F::File: Send + Sync,
    {
        let inner = Arc::new(Inner::open(fs, dir, options, true)?);
        if let Some(background) = &inner.background {
            let store = Arc::clone(&inner);
            let thread = thread::Builder::new()
                .name("tally-background".into())
                .spawn(move || store.run_in_background())?;
            background.started(thread);
            inner.wake_protector();
        }
        if let Some(timer) = &inner.timer {
            let store = Arc::clone(&inner);
            let thread = thread::Builder::new()
                .name("tally-sync".into())
                .spawn(move || store.run_timer())?;
            timer.started(thread);
        }
        Ok(Store { inner })
    }

    /// Returns the value for `key`, or `None` if it isn't live.
    ///
    /// Reads the record in one positioned read and verifies both checksums
    /// and that the stored key equals `key`. Any failure is a corruption
    /// error at the record's offset, never `None`. Takes no lock while it
    /// reads, so it runs alongside writes and compaction.
    pub fn get(&self, key: &Key) -> Result<Option<Value>, Error> {
        self.inner.get(key)
    }

    /// The store as it is now, to read from later: see [`Snapshot`]. O(1),
    /// and takes no lock a write or compaction waits on for longer than it
    /// takes to clone two `Arc`s.
    pub fn snapshot(&self) -> Snapshot<F> {
        self.inner.snapshot()
    }

    /// The live keys within `range` and their values, in byte order of the
    /// keys, from either end, as of now: a [`Snapshot`]'s
    /// [`range`](Snapshot::range). A bound need not be a valid key.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Iter<F> {
        self.inner.range(range)
    }

    /// Every live key and its value, in byte order of the keys, as of now.
    pub fn iter(&self) -> Iter<F> {
        self.inner.snapshot().iter()
    }

    /// The least live key and its value, as of now, or `None` if none is.
    pub fn first(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next().transpose()
    }

    /// The greatest live key and its value, as of now, or `None` if none is.
    pub fn last(&self) -> Result<Option<(Key, Value)>, Error> {
        self.iter().next_back().transpose()
    }

    /// Begins a transaction: see [`Transaction`]. It reads from a snapshot
    /// taken now, with its own writes over it, and commits them as one
    /// group if nothing it read was written since (DESIGN.md,
    /// Transactions). Transactions are serializable: each one that commits
    /// behaves as if it ran alone at its place in the log, and that order
    /// respects real time.
    pub fn transaction(&self) -> Transaction<'_, F> {
        self.inner.transaction()
    }

    /// Removes the least live key and returns it with its value, or `None`
    /// if no key is live, writing nothing. The leader of the group it joins
    /// chooses the key, with the group's earlier writes in view, so it
    /// never conflicts: two pops never take the same key, and it is
    /// linearizable at its group. Durable, and failing, as `delete` is.
    pub fn pop_first(&self) -> Result<Option<(Key, Value)>, Error> {
        self.inner.pop(0, true)
    }

    /// Removes the greatest live key and returns it with its value, as
    /// [`pop_first`](Self::pop_first) does the least. It never conflicts,
    /// and is linearizable at its group.
    pub fn pop_last(&self) -> Result<Option<(Key, Value)>, Error> {
        self.inner.pop(0, false)
    }

    /// Deletes every live key for which `keep` is false, as
    /// [`retain_in`](Self::retain_in) does over the whole store.
    pub fn retain(&self, keep: impl FnMut(&Key, &Value) -> bool) -> Result<(), Error> {
        self.inner.retain_in::<&[u8], _>(0, .., keep)
    }

    /// Deletes each live key within `range` for which `keep` is false.
    ///
    /// Not atomic: it judges and deletes the keys in batches of 1,024, in
    /// key order, each batch read from a snapshot of its own and committed
    /// as one write, so a reader sees a batch's deletes all or none. A key
    /// written after its batch's snapshot is left as that write left it,
    /// not deleted, so every key it deletes held the value `keep` judged.
    /// Keys added behind it are not judged. It never returns `Conflict`:
    /// a batch that began so long ago that the record of what was written
    /// since was dropped is judged again from a new snapshot, so `keep` can
    /// be called more than once for a key, and must tolerate that if it
    /// has side effects. Under writes that keep the record full, that retry
    /// has no bound. A key that fails to read stops it with that
    /// error, as does a failed write; the batches before it stay deleted.
    /// For all or nothing, use [`Transaction::retain_in`].
    pub fn retain_in<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        keep: impl FnMut(&Key, &Value) -> bool,
    ) -> Result<(), Error> {
        self.inner.retain_in(0, range, keep)
    }

    /// Appends a Set record, fsyncs, then points the index at it.
    ///
    /// Writes from several threads share an fsync (DESIGN.md, Group
    /// commit): a write waits for the group it lands in, and a failure
    /// fails every write in that group with the same error. A write that
    /// fails partway is truncated away. A failed fsync, or a failed truncate
    /// of a failed write, poisons the store: every later write fails with
    /// `Poisoned` until it is reopened, and reads still work.
    ///
    /// A write never waits for an automatic compaction, unless compaction
    /// has fallen behind: a write slows down once the log's dead bytes
    /// reach [`AutoCompact::slow_percent`], and waits for compaction from
    /// [`AutoCompact::stop_percent`].
    pub fn set(&self, key: Key, value: Value) -> Result<(), Error> {
        self.inner.set(key, value)
    }

    /// Applies every operation in `batch` with one append and one fsync,
    /// all or nothing: after a crash, `open` finds the whole batch or none
    /// of it (DESIGN.md, Batches). Operations apply in order, so a delete
    /// sees the batch's own earlier sets. A delete of a key that isn't live
    /// at that point writes nothing, as `delete` does, and a batch that
    /// writes nothing is a no-op. Failed writes, and compaction, are as in
    /// `set`.
    pub fn write(&self, batch: Batch) -> Result<(), Error> {
        self.inner.write(batch)
    }

    /// Appends a Delete record, fsyncs, then removes the key from the index.
    ///
    /// Deleting a key that isn't live is a no-op: nothing is written and it
    /// returns `Ok`. Failed writes, and compaction, are as in `set`.
    pub fn delete(&self, key: Key) -> Result<(), Error> {
        self.inner.delete(key)
    }

    /// Rewrites the log with only the latest record of each live key, so
    /// overwritten values and Delete records stop taking space.
    ///
    /// Cleans every segment (DESIGN.md, Compaction): copies the live records
    /// into a new segment with a hint, lists it in the manifest in place of
    /// the old segments, points the index at the copies, then
    /// removes the old segments oldest first, fsyncing the directory after
    /// each if it dropped a Delete record, else once after the last. Until
    /// then the old segments are untouched, so any failure while copying
    /// returns the error and leaves the store as it was. Checks every record
    /// it reads, so a corrupt record stops compaction with its offset rather
    /// than being copied. Reads and writes go on while it runs; it waits
    /// for an automatic compaction running on the store's thread. A failed
    /// directory fsync or manifest write poisons the store.
    pub fn compact(&self) -> Result<(), Error> {
        self.inner.compact()
    }

    /// Reads every record in the log, checking both checksums of each and
    /// that each compressed value decompresses, and checks that they
    /// describe exactly the index in memory. `open` skips
    /// the checksums of records a hint covers (DESIGN.md, Hint file); this
    /// is the full check, on demand. Reads the whole log and holds two
    /// sorted lists of 16 bytes per live key while it compares them. Then
    /// checks every sealed segment's parity, if it has any yet, block by
    /// block against the segment and its own checksums. Writes and
    /// compaction wait for it.
    ///
    /// Fails with the first bad record's error, or `IndexMismatch` at the
    /// first offset where the log and the index disagree, or `Parity` at
    /// the base of the first sealed segment whose parity is damaged.
    pub fn verify(&self) -> Result<(), Error> {
        self.inner.verify()
    }

    /// How many keys of table 0 are live: no named table's count. Takes
    /// no lock, and counts a group of writes once all of it is in the
    /// index.
    pub fn len(&self) -> u64 {
        self.inner.live.load(Ordering::Relaxed)
    }

    /// Whether no key of table 0 is live, as `len` counts.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The table named `name`, created empty if there is none: see
    /// [`Table`]. Any 1 to `MAX_KEY_LEN` bytes name a table, else
    /// `EmptyKey` or `TooLarge`. Opening a table that exists reads only
    /// memory. Creating one is a write, durable as any is in the store's
    /// sync mode, and fails as [`set`](Self::set) does; the leader of the
    /// group it joins makes it, so threads that create one name at once
    /// get one table. Ids are never reused: `TablesExhausted` once
    /// 4,294,967,292 tables have been created.
    pub fn table(&self, name: impl AsRef<[u8]>) -> Result<Table<'_, F>, Error> {
        self.inner.table(name.as_ref())
    }

    /// Drops the table named `name`: every key of it, at once, in one
    /// record. Reads through a [`Table`] of it then see it empty, and
    /// writes through one fail with `NoSuchTable`; a table later created
    /// with the name is a new, empty one. A name with no table writes
    /// nothing and returns `Ok`. Durable, and failing, as
    /// [`delete`](Self::delete) is. The records of its keys count as dead
    /// for compaction once it returns.
    pub fn drop_table(&self, name: impl AsRef<[u8]>) -> Result<(), Error> {
        self.inner.drop_table(name.as_ref())
    }

    /// Renames the table named `from` to `to`, in one record: its keys and
    /// every [`Table`] of it stay as they are. `NoSuchTable` if no table is
    /// named `from`, `TableExists` if one is named `to`, and then nothing
    /// is written; renaming a table to its own name writes nothing.
    pub fn rename_table(&self, from: impl AsRef<[u8]>, to: impl AsRef<[u8]>) -> Result<(), Error> {
        self.inner.rename_table(from.as_ref(), to.as_ref())
    }

    /// The names of the tables, in byte order.
    pub fn table_names(&self) -> Vec<Key> {
        self.inner.table_names()
    }

    /// How often writes have slowed down or waited for automatic compaction
    /// to catch up since the store was opened. A wait that is still going
    /// on is in `stopped` but not yet in `stopped_for`.
    pub fn stalls(&self) -> Stalls {
        self.inner.stalls()
    }

    /// Makes every write acknowledged before the call durable: fsyncs the
    /// active segment if it holds writes that are not, under the writer
    /// lock, so writes that arrive meanwhile wait behind it. Returns at once
    /// with `SyncMode::Always`, where every write already is. A failed fsync
    /// poisons the store and returns the error; the writes since the last
    /// sync that returned are gone, and a `get` of one returns `Poisoned`.
    pub fn sync(&self) -> Result<(), Error> {
        self.inner.sync()
    }

    /// Syncs, as `sync` does, then stops the store's threads and releases
    /// its lock, and returns the sync's error.
    pub fn close(self) -> Result<(), Error> {
        let synced = self.inner.sync();
        self.inner.stop_threads();
        synced
    }
}

/// Syncs as `sync` does, logging a failure, then stops the store's threads
/// and waits for them, after the compaction it is running stops or, once
/// its copy has a segment's name, finishes, and partway through the parity
/// it is writing, which the next `open` removes and writes again (DESIGN.md,
/// When it runs). The lock is free once the store is.
impl<F: Fs> Drop for Store<F> {
    fn drop(&mut self) {
        if self.inner.writable().is_ok()
            && let Err(err) = self.inner.sync()
        {
            log::error!("could not sync the store as it closed: {err}");
        }
        self.inner.stop_threads();
    }
}

/// Tests and the model reach the store's insides.
#[cfg(any(test, fuzzing))]
impl<F: Fs> Deref for Store<F> {
    type Target = Inner<F>;

    fn deref(&self) -> &Inner<F> {
        &self.inner
    }
}

impl<F: Fs> Inner<F> {
    fn open(fs: F, dir: &Path, options: Options, background: bool) -> Result<Self, Error> {
        match fs.create_dir(dir) {
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        };
        let parent = match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let lock_file = fs.open_or_create(&dir.join(LOCK_FILE_NAME))?;
        lock(&lock_file)?;
        let Opened {
            mut segments,
            listed,
        } = open_segments(&fs, dir)?;
        if segments.is_empty() {
            segments.push(create(&fs, &dir.join(log_name(0)), 0)?);
        }
        // An index `open` can't use is removed: a first checkpoint into it
        // would leave the other meta slot holding a stale meta (DESIGN 4.4).
        let index_path = dir.join(checkpoint::INDEX_FILE_NAME);
        let mut checkpoint = match fs.open_existing_pages(&index_path) {
            Ok(file) => match Checkpoints::load(file, checkpoint::CACHE_BYTES) {
                Ok(loaded) => Some(loaded),
                Err(err) => {
                    log::warn!(
                        "removed tally.index, which holds no checkpoint to open from: {err}"
                    );
                    fs.remove(&index_path)?;
                    None
                }
            },
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        segments.last().expect("one was just made").file.sync()?;
        fs.sync_dir(dir)?;
        fs.sync_dir(parent)?;
        let unprotected = protect::check_parities(&fs, dir, &segments)?;
        let spill_at = hint::spill_at();
        let mut durable_x = checkpoint::NO_CHECKPOINT;
        let mut opened = None;
        if let Some((checkpoints, found)) = checkpoint.take() {
            let x = found.x;
            match replay(&fs, dir, &mut segments, spill_at, found)? {
                Ok((mut trees, active_hint)) => {
                    let default = trees.remove(&0).expect("a checkpoint holds table 0");
                    let index = Tables::from_trees(default, trees, |table, key, entry| {
                        let at = segments.partition_point(|s| s.base <= entry.offset) - 1;
                        read_set(&segments[at], entry, table, key).map(|(_, value)| value)
                    })?;
                    match outside_the_log(&segments, &index)? {
                        None => {
                            durable_x = x;
                            opened = Some((index, active_hint, Some(checkpoints)));
                        }
                        Some(offset) => {
                            log::warn!(
                                "removed tally.index, which points at {offset}, outside the log"
                            );
                            drop(checkpoints);
                            fs.remove(&index_path)?;
                            fs.sync_dir(dir)?;
                        }
                    }
                }
                Err(Unfit(why)) => {
                    log::warn!("removed tally.index, which doesn't fit the log: {why}");
                    drop(checkpoints);
                    fs.remove(&index_path)?;
                    fs.sync_dir(dir)?;
                }
            }
        }
        let (index, active_hint, checkpoints) = match opened {
            Some(opened) => opened,
            None => {
                let (index, active_hint) = load(&fs, dir, &mut segments, spill_at)?;
                let index = index.finish(|table, key, entry| {
                    let at = segments.partition_point(|s| s.base <= entry.offset) - 1;
                    read_set(&segments[at], entry, table, key).map(|(_, value)| value)
                })?;
                (index, active_hint, None)
            }
        };
        let live = AtomicU64::new(index.tree(0).expect("table 0").len());
        let end = segments.last().expect("there is always a segment").end();
        if !listed {
            let bases: Vec<u64> = segments.iter().map(|s| s.base).collect();
            manifest::write(&fs, dir, &bases)?;
        }
        let store = Inner {
            fs,
            dir: dir.to_path_buf(),
            _lock: lock_file,
            segments: RwLock::new(Arc::new(segments.into_iter().map(Arc::new).collect())),
            segment_bytes: options.segment_bytes,
            auto_compact: options.auto_compact,
            auto_failed: AtomicBool::new(false),
            id: STORES.fetch_add(1, Ordering::Relaxed),
            index: RwLock::new(index.clone()),
            published_end: AtomicU64::new(end),
            history: Mutex::new(History::new()),
            indexing: Mutex::new(index),
            live,
            writing: Mutex::new(None),
            active_hint: Mutex::new(active_hint),
            spill_at,
            compacting: Mutex::new(()),
            background: (background && (options.auto_compact.is_some() || options.parity))
                .then(Background::default),
            parity: options.parity,
            compression: options.compression,
            sync: options.sync,
            timer: match options.sync {
                SyncMode::Every(interval) if background => Some(Timer::new(interval)),
                _ => None,
            },
            unprotected: Mutex::default(),
            queue: Mutex::default(),
            committed: Condvar::new(),
            arrived: Condvar::new(),
            last_sync_nanos: AtomicU64::new(0),
            recounts: AtomicU64::new(0),
            dropping: Arc::default(),
            recount_owed: AtomicBool::new(false),
            poisoned: Arc::new(AtomicBool::new(false)),
            checkpoints: Mutex::new(checkpoints),
            durable_x: AtomicU64::new(durable_x),
            unrepointed: Mutex::new(None),
            #[cfg(test)]
            checkpoint_cache: std::sync::atomic::AtomicUsize::new(checkpoint::CACHE_BYTES),
            #[cfg(test)]
            commits: AtomicU64::new(0),
            #[cfg(test)]
            log_syncs: AtomicU64::new(0),
            #[cfg(test)]
            between: std::sync::OnceLock::new(),
            #[cfg(test)]
            order: AtomicU64::new(0),
            #[cfg(test)]
            published_order: AtomicU64::new(0),
            #[cfg(test)]
            validated: std::sync::OnceLock::new(),
            #[cfg(test)]
            fail_indexing: AtomicU64::new(0),
        };
        if options.parity {
            let mut queue = hold(&store.unprotected);
            for segment in store.segments().iter() {
                if unprotected.contains(&segment.base) {
                    queue.insert(segment.base, Arc::clone(segment));
                }
            }
        }
        let compacting = store.compacting();
        store.count_dead(&compacting, &store.writer())?;
        if let Err(err) = store.compact_if_due(&compacting)
            && store.writable().is_err()
        {
            return Err(err);
        }
        drop(compacting);
        if store.background.is_none() {
            store.protect_pending();
        }
        Ok(store)
    }

    fn segments(&self) -> Segments<F::File> {
        Arc::clone(&self.segments.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn replace_segments(&self, _: &Writing, segments: Vec<Arc<Segment<F::File>>>) {
        *self
            .segments
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(segments);
    }

    fn active(&self) -> Arc<Segment<F::File>> {
        Arc::clone(self.segments().last().expect("there is always a segment"))
    }

    /// Bytes no live key points at: overwritten values, deleted values,
    /// Delete records and Batch records.
    #[cfg(test)]
    pub(crate) fn dead(&self) -> u64 {
        self.segments().iter().map(|s| s.dead()).sum()
    }

    /// Sets each segment's dead bytes from the index: what no entry covers.
    /// Sets none if the index points at more than a segment holds. Under
    /// `compacting`, so never between the runs of a repoint, whose copies
    /// not yet pointed at it would count as dead.
    fn count_dead(&self, _: &Compacting, writing: &Writing) -> Result<(), Error> {
        let segments = self.segments();
        let tables = self.tables().clone();
        let dead = dead_bytes(&segments, &tables)?;
        let recount = self.recount(writing);
        for (segment, dead) in segments.iter().zip(dead) {
            segment.set_dead(dead, recount);
        }
        Ok(())
    }

    /// The number of a new recount of dead bytes.
    fn recount(&self, _: &Writing) -> u64 {
        self.recounts.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn writer(&self) -> Writing<'_> {
        Writing {
            reserved: hold(&self.writing),
            poisoned: &self.poisoned,
        }
    }

    fn compacting(&self) -> Compacting<'_> {
        Compacting {
            _guard: hold(&self.compacting),
            poisoned: &self.poisoned,
        }
    }

    /// `compacting`, unless a compaction is running.
    fn try_compacting(&self) -> Option<Compacting<'_>> {
        Some(Compacting {
            _guard: try_hold(&self.compacting)?,
            poisoned: &self.poisoned,
        })
    }

    /// The dead bytes compaction could give back, and the log's length.
    fn dead_and_len(&self) -> (u64, u64) {
        self.segments().iter().fold((0, 0), |(dead, len), s| {
            (dead + s.reclaimable(), len + s.len())
        })
    }

    fn writable(&self) -> Result<(), Error> {
        if self.poisoned.load(Ordering::Acquire) {
            return Err(Error::Poisoned);
        }
        Ok(())
    }

    /// Turns writes off until the store is reopened, and returns `err`.
    fn poison(&self, err: impl Into<Error>) -> Error {
        let err = err.into();
        if !self.poisoned.swap(true, Ordering::AcqRel) {
            log::error!("writes are off until the store is reopened: {err}");
        }
        err
    }

    /// The index as last published.
    fn tables(&self) -> RwLockReadGuard<'_, Tables> {
        self.index.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where `key`'s latest Set record in `table` is, if it is live.
    pub(crate) fn entry(&self, table: u32, key: &[u8]) -> Result<Option<Entry>, Error> {
        self.tables().entry(table, key)
    }

    /// Writes every tree out to `tally.index` below its root and reads
    /// them from there from now on, through a cache of `cache_bytes`, as a
    /// checkpoint will leave them.
    #[cfg(test)]
    pub(crate) fn page_out(&self, cache_bytes: usize) -> Result<(), Error> {
        let compacting = self.compacting();
        let _writing = self.writer_counted(&compacting);
        let mut tables = hold(&self.indexing);
        let file = self
            .fs
            .open_or_create_pages(&self.dir.join("tally.index"))?;
        let page_size = tables.tree(0).expect("table 0").page_size();
        let pager = crate::index::Pager::new(file, page_size, cache_bytes);
        let paged = tables.write_out(&pager)?;
        crate::fs::PageFile::sync(pager.file())?;
        *tables = paged;
        self.publish(&tables);
        Ok(())
    }

    /// Makes `tables` the index reads and snapshots take.
    fn publish(&self, tables: &Tables) {
        *self.index.write().unwrap_or_else(PoisonError::into_inner) = tables.clone();
    }

    /// `publish`, for a group of writes that ends at `end`.
    fn publish_group(&self, tables: &Tables, end: u64) {
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        *index = tables.clone();
        self.published_end.store(end, Ordering::Relaxed);
    }

    /// Sets how many bytes of history transactions keep before the oldest
    /// expire, for tests that reach the cap.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn set_history_cap(&self, cap: usize) {
        hold(&self.history).set_cap(cap);
    }

    /// Calls `hook` in every leader once it has decided what its group
    /// writes, before it appends.
    #[cfg(test)]
    pub(crate) fn on_validated(&self, hook: impl Fn() + Send + Sync + 'static) {
        assert!(
            self.validated.set(Box::new(hook)).is_ok(),
            "one hook per store"
        );
    }

    pub(crate) fn get(&self, key: &Key) -> Result<Option<Value>, Error> {
        self.get_in(0, key)
    }

    pub(crate) fn get_in(&self, table: u32, key: &Key) -> Result<Option<Value>, Error> {
        let Some(entry) = self.entry(table, key.as_bytes())? else {
            return Ok(None);
        };
        let Some((entry, segment)) = self.locate(table, key.as_bytes(), entry)? else {
            return Ok(None);
        };
        read_set(&*segment, &entry, table, key.as_bytes())
            .map(|(_, value)| Some(value))
            .map_err(|err| snapshot::cut(&segment, &entry, &self.poisoned, err))
    }

    /// The segment holding the byte at `offset`, if one does. Clones only
    /// that segment's `Arc`, not the list's.
    fn holder(&self, offset: u64) -> Option<Arc<Segment<F::File>>> {
        let segments = self.segments.read().unwrap_or_else(PoisonError::into_inner);
        holding(&segments, offset).cloned()
    }

    /// The segment holding the record `entry`, read from the index for
    /// `key`, points at. If a compaction moved the key and removed that
    /// segment since, the entry the index has now and its segment, or
    /// `None` if the key is no longer live. `Poisoned` for an entry past
    /// the end of the log, which a failed fsync cut back to what was
    /// synced.
    fn locate(
        &self,
        table: u32,
        key: &[u8],
        mut entry: Entry,
    ) -> Result<Option<Located<F::File>>, Error> {
        loop {
            if let Some(segment) = self.holder(entry.offset) {
                return Ok(Some((entry, segment)));
            }
            let Some(moved) = self.entry(table, key)? else {
                return Ok(None);
            };
            if moved == entry {
                self.writable()?;
                return Err(Error::Corruption {
                    offset: entry.offset,
                    reason: CorruptionReason::IndexMismatch,
                });
            }
            entry = moved;
        }
    }

    /// The writer lock, once every dropped table's dead bytes are added:
    /// its caller adds them after the drop is published, without a lock,
    /// and a drop is published under it, so they stay added while it is
    /// held. If a caller could not add them, every segment's are recounted
    /// first.
    fn writer_counted(&self, compacting: &Compacting) -> Writing<'_> {
        loop {
            self.dropping.wait();
            let writing = self.writer();
            if !self.dropping.none() {
                continue;
            }
            if self.recount_owed.swap(false, Ordering::AcqRel)
                && let Err(err) = self.count_dead(compacting, &writing)
            {
                self.recount_owed.store(true, Ordering::Release);
                log::warn!("dead bytes not recounted after a dropped table's count failed: {err}");
            }
            return writing;
        }
    }

    /// Marks the dead bytes of a dropped table as not added: the next
    /// holder of `writer_counted` recounts them all.
    fn owe_recount(&self) {
        self.recount_owed.store(true, Ordering::Release);
    }

    pub(crate) fn verify(&self) -> Result<(), Error> {
        let compacting = self.compacting();
        let _writing = self.writer_counted(&compacting);
        let mismatch = |offset| Error::Corruption {
            offset,
            reason: CorruptionReason::IndexMismatch,
        };
        let mut scanned = Indexes::new();
        for segment in self.segments().iter() {
            let file_end = segment.size()?;
            if file_end != segment.end() {
                return Err(mismatch(file_end.min(segment.end())));
            }
            let end = scan(
                &**segment,
                &mut scanned,
                segment.base,
                segment.end(),
                false,
                &mut |read| {
                    let fields = read.header.fields();
                    if fields.compressed {
                        let value = &read.payload[usize::from(fields.key_len)..];
                        decompress(value).map_err(|err| err.at(read.offset))?;
                    }
                    Ok(())
                },
            )?
            .end;
            if end != segment.end() {
                return Err(mismatch(end));
            }
        }
        let segments = self.segments();
        let scanned = scanned.finish(|table, key, entry| {
            let segment = &segments[segment_of(&segments, entry)?];
            read_set(&**segment, entry, table, key).map(|(_, value)| value)
        })?;
        let tables = self.tables().clone();
        if scanned.catalog() != tables.catalog() {
            return Err(mismatch(segments.last().expect("a segment").end()));
        }
        let mut ours = Vec::new();
        tables.for_each(|_, _, entry| {
            ours.push(*entry);
            Ok(())
        })?;
        let mut theirs = Vec::new();
        scanned.for_each(|_, _, entry| {
            theirs.push(*entry);
            Ok(())
        })?;
        drop(scanned);
        ours.sort_unstable_by_key(|e| e.offset);
        theirs.sort_unstable_by_key(|e| e.offset);
        let first_difference = (0..ours.len().max(theirs.len()))
            .find(|&i| ours.get(i) != theirs.get(i))
            .map(|i| {
                let offsets = [ours.get(i), theirs.get(i)].into_iter().flatten();
                offsets
                    .map(|e| e.offset)
                    .min()
                    .expect("one side has an entry")
            });
        if let Some(offset) = first_difference {
            return Err(mismatch(offset));
        }
        let dead = dead_bytes(&segments, &tables)?;
        if let Some((segment, _)) = segments
            .iter()
            .zip(dead)
            .find(|(segment, dead)| segment.dead() != *dead)
        {
            return Err(mismatch(segment.base));
        }
        self.verify_parity()
    }
}

#[cfg(test)]
mod by_key_tests;
#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod compression_tests;
#[cfg(test)]
mod paged_tests;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod sync_tests;
#[cfg(test)]
mod table_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod transaction_tests;
