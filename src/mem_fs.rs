//! An in-memory [`Fs`] for the power-cut tests.
//!
//! Each file keeps what reads see now apart from what was synced, plus the
//! changes made since the last sync. Directory entries likewise exist now,
//! and are durable once their directory is synced. A power cut keeps, for
//! each file, its synced contents plus a prefix of the pending changes, the
//! last one possibly torn: cut short, or left as zeros because the file's
//! new size reached the disk before its data did. It keeps the durable
//! entries plus any of the changes to entries made since (a create, remove
//! or rename, each landing whole), in any combination that keeps the
//! changes to each name in order. Directories themselves are created
//! durable only by a sync of their parent.
//!
//! `with_blocks(b)` also cuts each file's writes since its last sync, up to
//! a pending truncate, into the blocks of `b` bytes, aligned to the file,
//! that they touch, and a cut can land any set of them, each whole with its newest bytes or not at
//! all. A block that does not land keeps the synced bytes, or zeros past the
//! synced length. With at most 10 blocks every set is tried; with more,
//! every prefix, every prefix plus one later block, and every set missing
//! one block. Files land the same set in lockstep, by its place in that
//! order, or all of their writes if they have fewer sets.
//!
//! `limit_free_space` makes the disk fill up: a write that doesn't fit
//! lands what does and fails with `StorageFull`, as a full disk does, and
//! truncating a file frees what it cut. `fail_truncates` makes every
//! truncate fail, changing nothing, and `fail_dir_syncs_after(n)` every
//! directory sync after the next `n`. `skip_dir_syncs` makes every
//! directory sync return `Ok` and make nothing durable, as Linux may on a
//! new descriptor after an earlier sync of the directory failed, and
//! `fail_one_dir_sync_after(n)` fails the one after the next `n` and skips
//! every one after it.
//! `fail_syncs` makes every file sync fail the way Linux does: the pending
//! changes never reach the disk, even after a later sync, while reads
//! still see them; `fail_syncs_after(n)` does so after the next `n`, and
//! `fail_one_sync_after(n)` fails only
//! the one after the next `n`. `fail_removes_after(n)` makes every remove
//! after the next `n` fail, changing nothing. `tamper` changes what a
//! write to one path lands, as a bad disk would. `dir_syncs` counts the
//! directory syncs that succeeded, `bytes_read` the bytes read from a file,
//! `calls` the syncs, directory syncs, removes and bytes written asked for,
//! and `failures` the failures injected.
//!
//! Page files (`open_or_create_pages`) take writes anywhere; other files
//! only at their end.
//!
//! Every mutation and sync counts as a step. `cut_before(n)` snapshots the
//! disk just before step `n` runs, as if power failed there, and the run
//! carries on unaffected, so one run yields a snapshot at any point.

#![cfg_attr(not(test), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::TryLockError;
use std::io::{self, ErrorKind, Read};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::fs::sealed::Sealed;
use crate::fs::{Fs, LogFile, PageFile};

#[derive(Debug, Clone)]
enum Change {
    Write { offset: u64, bytes: Vec<u8> },
    SetLen(u64),
}

#[derive(Debug, Clone, Default)]
struct Inode {
    data: Vec<u8>,
    synced: Vec<u8>,
    pending: Vec<Change>,
}

/// Names a create, remove or rename sets, to a file or to nothing. They land
/// together or not at all.
#[derive(Debug, Clone)]
struct EntryChange(Vec<(PathBuf, Option<usize>)>);

/// Above this many unsynced entry changes, `cuts` would try too many
/// combinations to be worth running. A compaction that removes six segments
/// and their hints just after a seal makes 13.
const MOST_ENTRY_CHANGES: usize = 13;

/// The whole disk at one moment.
#[derive(Debug, Clone)]
pub(crate) struct Disk {
    dirs: BTreeSet<PathBuf>,
    files: BTreeMap<PathBuf, usize>,
    durable_dirs: BTreeSet<PathBuf>,
    durable_files: BTreeMap<PathBuf, usize>,
    /// Changes to `files` since `durable_files`, oldest first.
    entry_changes: Vec<EntryChange>,
    inodes: Vec<Inode>,
    /// The block size of `MemFs::with_blocks`, if the disk has one.
    blocks: Option<usize>,
}

/// What a power cut keeps of each file's pending changes, and of the
/// directories'.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cut {
    /// How many pending changes land whole.
    pub keep: usize,
    /// What lands of the next one, if it is a write.
    pub torn: Torn,
    /// Bit `i` set: the `i`th unsynced entry change lands.
    pub entries: u16,
    /// The file at this index in the disk's inodes lands all its pending
    /// changes, whatever `keep` says: nothing orders writes across files.
    pub whole: Option<usize>,
    /// On a disk with blocks: this set of each file's unsynced blocks
    /// lands, in place of `keep`, `torn` and `whole`.
    pub blocks: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Torn {
    Nothing,
    Bytes(usize),
    Zeros(usize),
    /// The write's bytes from this many on, with zeros before them: a later
    /// block of it landed and an earlier one didn't.
    Holes(usize),
}

impl Disk {
    fn new() -> Disk {
        let root = BTreeSet::from([PathBuf::from("/")]);
        Disk {
            dirs: root.clone(),
            files: BTreeMap::new(),
            durable_dirs: root,
            durable_files: BTreeMap::new(),
            entry_changes: Vec::new(),
            inodes: Vec::new(),
            blocks: None,
        }
    }

    /// Each set of unsynced entry changes that can land: any, as long as no
    /// change lands after one to the same name that didn't.
    fn entry_landings(&self) -> Vec<u16> {
        let changes = &self.entry_changes;
        assert!(
            changes.len() <= MOST_ENTRY_CHANGES,
            "{} unsynced entry changes: {changes:?}",
            changes.len()
        );
        let shares_a_name = |a: &EntryChange, b: &EntryChange| {
            a.0.iter().any(|(p, _)| b.0.iter().any(|(q, _)| p == q))
        };
        (0..1u16 << changes.len())
            .filter(|mask| {
                (0..changes.len()).all(|i| {
                    mask & (1 << i) != 0
                        || (i + 1..changes.len()).all(|j| {
                            mask & (1 << j) == 0 || !shares_a_name(&changes[i], &changes[j])
                        })
                })
            })
            .collect()
    }

    /// Every cut worth trying on this disk: each number of whole changes,
    /// and for a following write, landing short, half, almost whole, or as
    /// zeros; each with every set of entry changes that can land.
    pub(crate) fn cuts(&self) -> Vec<Cut> {
        let landings = self.entry_landings();
        let sets = self.blocks.map_or(0, |b| {
            self.inodes
                .iter()
                .map(|inode| block_sets(inode.blocks(b).0.len()))
                .max()
                .unwrap_or(0)
        });
        let in_blocks = (0..sets).map(|set| Cut {
            keep: 0,
            torn: Torn::Nothing,
            entries: 0,
            whole: None,
            blocks: Some(set),
        });
        self.file_cuts()
            .into_iter()
            .chain(in_blocks)
            .flat_map(|cut| landings.iter().map(move |&entries| Cut { entries, ..cut }))
            .collect()
    }

    fn file_cuts(&self) -> Vec<Cut> {
        let most = self
            .inodes
            .iter()
            .map(|i| i.pending.len())
            .max()
            .unwrap_or(0);
        let mut cuts = Vec::new();
        for keep in 0..=most {
            cuts.push(Cut {
                keep,
                torn: Torn::Nothing,
                entries: 0,
                whole: None,
                blocks: None,
            });
            let next_write = self
                .inodes
                .iter()
                .find_map(|inode| match inode.pending.get(keep) {
                    Some(Change::Write { bytes, .. }) => Some(bytes.len()),
                    _ => None,
                });
            if let Some(len) = next_write {
                let half = len / 2;
                let tears = [1, half, len.saturating_sub(1)]
                    .into_iter()
                    .filter(|&n| n > 0 && n < len)
                    .map(Torn::Bytes)
                    .chain((half > 0).then_some(Torn::Holes(half)));
                for torn in tears {
                    cuts.push(Cut {
                        keep,
                        torn,
                        entries: 0,
                        whole: None,
                        blocks: None,
                    });
                }
                cuts.push(Cut {
                    keep,
                    torn: Torn::Zeros(len),
                    entries: 0,
                    whole: None,
                    blocks: None,
                });
            }
        }
        let pending: Vec<usize> = (0..self.inodes.len())
            .filter(|&i| !self.inodes[i].pending.is_empty())
            .collect();
        if pending.len() > 1 {
            for &i in &pending {
                for torn in [Torn::Nothing, Torn::Zeros(usize::MAX)] {
                    cuts.push(Cut {
                        keep: 0,
                        torn,
                        entries: 0,
                        whole: Some(i),
                        blocks: None,
                    });
                }
            }
        }
        cuts
    }

    /// The disk after power fails and comes back.
    fn after(&self, cut: Cut) -> Disk {
        let inodes = self
            .inodes
            .iter()
            .enumerate()
            .map(|(i, inode)| {
                if let (Some(set), Some(b)) = (cut.blocks, self.blocks) {
                    return inode.landing(b, set);
                }
                let keep = if cut.whole == Some(i) {
                    inode.pending.len()
                } else {
                    cut.keep
                };
                let mut data = inode.synced.clone();
                for change in inode.pending.iter().take(keep) {
                    apply(&mut data, change);
                }
                if let Some(Change::Write { offset, bytes }) = inode.pending.get(keep) {
                    let landed = match cut.torn {
                        Torn::Nothing => None,
                        Torn::Bytes(n) => Some(bytes[..n.min(bytes.len())].to_vec()),
                        Torn::Zeros(n) => Some(vec![0; n.min(bytes.len())]),
                        Torn::Holes(n) => {
                            let n = n.min(bytes.len());
                            Some([&vec![0; n][..], &bytes[n..]].concat())
                        }
                    };
                    if let Some(bytes) = landed {
                        apply(
                            &mut data,
                            &Change::Write {
                                offset: *offset,
                                bytes,
                            },
                        );
                    }
                }
                Inode {
                    synced: data.clone(),
                    data,
                    pending: Vec::new(),
                }
            })
            .collect();
        // A durable name under a directory whose own name was lost is lost
        // with it.
        let reachable = |path: &Path| {
            path.ancestors()
                .skip(1)
                .all(|dir| self.durable_dirs.contains(dir))
        };
        let dirs: BTreeSet<PathBuf> = self
            .durable_dirs
            .iter()
            .filter(|d| reachable(d))
            .cloned()
            .collect();
        let mut landed = self.durable_files.clone();
        for (i, change) in self.entry_changes.iter().enumerate() {
            if cut.entries & (1 << i) != 0 {
                for (path, entry) in &change.0 {
                    match entry {
                        Some(ino) => landed.insert(path.clone(), *ino),
                        None => landed.remove(path),
                    };
                }
            }
        }
        let files: BTreeMap<PathBuf, usize> =
            landed.into_iter().filter(|(p, _)| reachable(p)).collect();
        Disk {
            durable_dirs: dirs.clone(),
            durable_files: files.clone(),
            dirs,
            files,
            entry_changes: Vec::new(),
            inodes,
            blocks: self.blocks,
        }
    }

    fn has_dir(&self, path: &Path) -> io::Result<()> {
        if self.dirs.contains(path) {
            Ok(())
        } else {
            Err(ErrorKind::NotFound.into())
        }
    }
}

impl Inode {
    /// The `b`-byte blocks, aligned to the file, that its writes up to the
    /// first pending truncate touch, in order, and its contents once those
    /// writes land.
    fn blocks(&self, b: usize) -> (Vec<usize>, Vec<u8>) {
        let mut data = self.synced.clone();
        let mut touched = BTreeSet::new();
        for change in &self.pending {
            let Change::Write { offset, bytes } = change else {
                break;
            };
            if !bytes.is_empty() {
                let start = *offset as usize;
                touched.extend(start / b..(start + bytes.len()).div_ceil(b));
            }
            apply(&mut data, change);
        }
        (touched.into_iter().collect(), data)
    }

    /// The inode after a cut lands set `set` of its blocks of `b` bytes, in
    /// the order `block_sets` counts them, or all of them past the last.
    fn landing(&self, b: usize, set: usize) -> Inode {
        let (touched, run) = self.blocks(b);
        let landed = block_set(touched.len(), set).unwrap_or_else(|| vec![true; touched.len()]);
        let mut data = self.synced.clone();
        for (&block, _) in touched.iter().zip(&landed).filter(|(_, landed)| **landed) {
            let start = block * b;
            let end = ((block + 1) * b).min(run.len());
            if data.len() < end {
                data.resize(end, 0);
            }
            data[start..end].copy_from_slice(&run[start..end]);
        }
        Inode {
            synced: data.clone(),
            data,
            pending: Vec::new(),
        }
    }
}

/// How many sets of `n` blocks a cut tries, besides none and all.
fn block_sets(n: usize) -> usize {
    if n <= 10 {
        (1usize << n).saturating_sub(2)
    } else {
        big_block_sets(n).len()
    }
}

/// Set `i` of `n` blocks, if `i < block_sets(n)`: whether each lands.
fn block_set(n: usize, i: usize) -> Option<Vec<bool>> {
    if n <= 10 {
        let mask = i + 1;
        return (mask + 1 < 1 << n).then(|| (0..n).map(|k| mask & (1 << k) != 0).collect());
    }
    big_block_sets(n).into_iter().nth(i)
}

/// For more than 10 blocks: every prefix, every prefix plus one later
/// block, and every set missing one block, besides none and all.
fn big_block_sets(n: usize) -> Vec<Vec<bool>> {
    let mut sets = BTreeSet::new();
    for k in 0..n {
        let prefix: Vec<bool> = (0..n).map(|i| i < k).collect();
        for j in k..n {
            let mut set = prefix.clone();
            set[j] = true;
            sets.insert(set);
        }
        sets.insert(prefix);
        sets.insert((0..n).map(|i| i != k).collect());
    }
    sets.remove(&vec![false; n]);
    sets.remove(&vec![true; n]);
    sets.into_iter().collect()
}

fn apply(data: &mut Vec<u8>, change: &Change) {
    match change {
        Change::Write { bytes, .. } if bytes.is_empty() => {}
        Change::Write { offset, bytes } => {
            let start = *offset as usize;
            if data.len() < start + bytes.len() {
                data.resize(start + bytes.len(), 0);
            }
            data[start..start + bytes.len()].copy_from_slice(bytes);
        }
        Change::SetLen(len) => data.resize(*len as usize, 0),
    }
}

struct State {
    disk: Disk,
    steps: u64,
    cut_before: Option<u64>,
    snapshot: Option<Disk>,
    /// Bytes writes can still add, or `None` for no limit.
    free: Option<u64>,
    /// File syncs that succeed before every later one fails.
    syncs_left: Option<usize>,
    /// Only the first sync `syncs_left` fails does.
    fail_one_sync: bool,
    /// Directory syncs that succeed before every later one fails.
    dir_syncs_left: Option<usize>,
    skip_dir_syncs: bool,
    /// Skip every directory sync once one `dir_syncs_left` fails.
    skip_after_dir_sync_failure: bool,
    dir_syncs: u64,
    calls: Calls,
    failures: u64,
    fail_truncates: bool,
    /// Removes that go ahead before every later one fails.
    removes_left: Option<usize>,
    tamper: Option<(PathBuf, Tamper)>,
    /// Reads of these bytes of this inode fail, and whether a read that
    /// also covers other bytes fails whole.
    unreadable: Option<(usize, std::ops::Range<u64>, bool)>,
    /// Bytes read from each inode.
    read: BTreeMap<usize, u64>,
}

/// The file syncs, directory syncs and removes asked for, and the bytes
/// writes were given, failed or not.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Calls {
    pub(crate) syncs: u64,
    pub(crate) dir_syncs: u64,
    pub(crate) removes: u64,
    pub(crate) written: u64,
}

/// Changes the bytes a write at an offset lands.
type Tamper = fn(u64, &mut [u8]);

#[derive(Clone)]
pub struct MemFs(Arc<Shared>);

struct Shared {
    state: Mutex<State>,
    /// The thread holding `state`, or 0.
    owner: AtomicU64,
    /// Threads in `lock` past the re-entry check and not yet holding
    /// `state`.
    #[cfg(test)]
    waiting: AtomicU64,
}

const _: () = {
    const fn shared<T: Send + Sync>() {}
    shared::<MemFs>();
    shared::<MemFile>();
    shared::<MemPages>();
};

static THREADS: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// This thread's number, never 0.
    static THREAD: u64 = THREADS.fetch_add(1, Ordering::Relaxed);
}

/// `State`, held by this thread until dropped.
struct Held<'a> {
    state: MutexGuard<'a, State>,
    owner: &'a AtomicU64,
}

impl Deref for Held<'_> {
    type Target = State;

    fn deref(&self) -> &State {
        &self.state
    }
}

impl DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.state
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.owner.store(0, Ordering::Release);
    }
}

impl Default for MemFs {
    fn default() -> Self {
        MemFs::new()
    }
}

impl MemFs {
    /// An empty disk holding only the root directory `/`.
    pub fn new() -> MemFs {
        MemFs::on(Disk::new())
    }

    /// `new`, with a file's unsynced writes landing as any set of blocks
    /// of `b` bytes.
    pub(crate) fn with_blocks(b: usize) -> MemFs {
        MemFs::on(Disk {
            blocks: Some(b),
            ..Disk::new()
        })
    }

    /// The disk `snapshot` leaves after power fails at it and comes back.
    pub(crate) fn after(snapshot: &Disk, cut: Cut) -> MemFs {
        MemFs::on(snapshot.after(cut))
    }

    /// The state, once no other thread holds it. A call into the file
    /// system from within one of its own calls on this thread panics.
    fn lock(&self) -> Held<'_> {
        let me = THREAD.with(|me| *me);
        if self.0.owner.load(Ordering::Acquire) == me {
            panic!("MemFs re-entered");
        }
        #[cfg(test)]
        self.0.waiting.fetch_add(1, Ordering::AcqRel);
        let state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        #[cfg(test)]
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
        self.0.owner.store(me, Ordering::Release);
        Held {
            state,
            owner: &self.0.owner,
        }
    }

    fn on(disk: Disk) -> MemFs {
        MemFs(Arc::new(Shared {
            owner: AtomicU64::new(0),
            #[cfg(test)]
            waiting: AtomicU64::new(0),
            state: Mutex::new(State {
                disk,
                steps: 0,
                cut_before: None,
                snapshot: None,
                free: None,
                syncs_left: None,
                fail_one_sync: false,
                dir_syncs_left: None,
                skip_dir_syncs: false,
                skip_after_dir_sync_failure: false,
                calls: Calls::default(),
                failures: 0,
                dir_syncs: 0,
                fail_truncates: false,
                removes_left: None,
                tamper: None,
                unreadable: None,
                read: BTreeMap::new(),
            }),
        }))
    }

    /// Writes `bytes` to `path` and makes it durable, directories included.
    pub(crate) fn put(&self, path: &Path, bytes: &[u8]) {
        let mut state = self.lock();
        let disk = &mut state.disk;
        for dir in path.ancestors().skip(1) {
            disk.dirs.insert(dir.to_path_buf());
            disk.durable_dirs.insert(dir.to_path_buf());
        }
        disk.inodes.push(Inode {
            data: bytes.to_vec(),
            synced: bytes.to_vec(),
            pending: Vec::new(),
        });
        let ino = disk.inodes.len() - 1;
        disk.files.insert(path.to_path_buf(), ino);
        disk.durable_files.insert(path.to_path_buf(), ino);
    }

    /// The current contents of `path`, if it exists.
    pub fn read(&self, path: &Path) -> Option<Vec<u8>> {
        let state = self.lock();
        let ino = *state.disk.files.get(path)?;
        Some(state.disk.inodes[ino].data.clone())
    }

    /// From now on, writes can add only `bytes` more, or any amount for
    /// `None`.
    pub(crate) fn limit_free_space(&self, bytes: Option<u64>) {
        self.lock().free = bytes;
    }

    pub(crate) fn fail_syncs(&self, fail: bool) {
        let mut state = self.lock();
        state.syncs_left = fail.then_some(0);
        state.fail_one_sync = false;
    }

    pub(crate) fn fail_syncs_after(&self, n: usize) {
        let mut state = self.lock();
        state.syncs_left = Some(n);
        state.fail_one_sync = false;
    }

    pub(crate) fn fail_one_sync_after(&self, n: usize) {
        let mut state = self.lock();
        state.syncs_left = Some(n);
        state.fail_one_sync = true;
    }

    pub(crate) fn fail_removes_after(&self, n: usize) {
        self.lock().removes_left = Some(n);
    }

    /// From now on, `tamper` changes the bytes of each write to the file
    /// at `path`, given the write's offset.
    pub(crate) fn tamper(&self, path: &Path, tamper: Tamper) {
        self.lock().tamper = Some((path.to_path_buf(), tamper));
    }

    /// From now on, reads of `range` of the file at `path` fail, as a bad
    /// sector does; a read that starts before it returns the bytes up to it.
    /// A file later renamed over `path` reads.
    pub(crate) fn fail_reads(&self, path: &Path, range: std::ops::Range<u64>) {
        self.fail_reads_of(path, range, false);
    }

    /// As `fail_reads`, but any read that touches `range` fails whole, as
    /// on a disk that fails a request for one bad sector in it.
    pub(crate) fn fail_whole_reads(&self, path: &Path, range: std::ops::Range<u64>) {
        self.fail_reads_of(path, range, true);
    }

    fn fail_reads_of(&self, path: &Path, range: std::ops::Range<u64>, whole: bool) {
        let mut state = self.lock();
        let ino = state.disk.files[path];
        state.unreadable = Some((ino, range, whole));
    }

    /// The bad range of inode `ino`, if it has one, and whether reads that
    /// touch it fail whole.
    fn unreadable(&self, ino: usize) -> Option<(std::ops::Range<u64>, bool)> {
        let state = self.lock();
        let (bad, range, whole) = state.unreadable.as_ref()?;
        (*bad == ino).then(|| (range.clone(), *whole))
    }

    pub(crate) fn fail_dir_syncs(&self, fail: bool) {
        self.lock().dir_syncs_left = fail.then_some(0);
    }

    pub(crate) fn fail_dir_syncs_after(&self, n: usize) {
        let mut state = self.lock();
        state.dir_syncs_left = Some(n);
        state.skip_after_dir_sync_failure = false;
    }

    pub(crate) fn fail_one_dir_sync_after(&self, n: usize) {
        let mut state = self.lock();
        state.dir_syncs_left = Some(n);
        state.skip_after_dir_sync_failure = true;
    }

    pub(crate) fn calls(&self) -> Calls {
        self.lock().calls
    }

    pub(crate) fn failures(&self) -> u64 {
        self.lock().failures
    }

    pub(crate) fn skip_dir_syncs(&self, skip: bool) {
        self.lock().skip_dir_syncs = skip;
    }

    pub(crate) fn fail_truncates(&self, fail: bool) {
        self.lock().fail_truncates = fail;
    }

    /// How much of a `len`-byte write at `offset` into a file of `size`
    /// bytes fits, taking the space it adds to the file.
    fn take_space(&self, offset: u64, len: usize, size: u64) -> usize {
        let mut state = self.lock();
        state.calls.written += len as u64;
        let Some(free) = &mut state.free else {
            return len;
        };
        let room = size.saturating_add(*free).saturating_sub(offset);
        let fits = len.min(usize::try_from(room).unwrap_or(usize::MAX));
        if fits > 0 {
            *free -= (offset + fits as u64).saturating_sub(size);
        }
        if fits < len {
            state.failures += 1;
        }
        fits
    }

    fn free_space(&self, bytes: u64) {
        if let Some(free) = &mut self.lock().free {
            *free += bytes;
        }
    }

    pub(crate) fn cut_before(&self, step: u64) {
        self.lock().cut_before = Some(step);
    }

    /// The directory syncs that have succeeded.
    pub(crate) fn dir_syncs(&self) -> u64 {
        self.lock().dir_syncs
    }

    /// The bytes read so far from the file at `path`.
    pub(crate) fn bytes_read(&self, path: &Path) -> u64 {
        let state = self.lock();
        let ino = state.disk.files[path];
        state.read.get(&ino).copied().unwrap_or(0)
    }

    fn count_read(&self, ino: usize, bytes: usize) {
        *self.lock().read.entry(ino).or_default() += bytes as u64;
    }

    pub(crate) fn steps(&self) -> u64 {
        self.lock().steps
    }

    pub(crate) fn snapshot(&self) -> Option<Disk> {
        self.lock().snapshot.clone()
    }

    /// The disk as it is now, to cut the power at this moment.
    pub(crate) fn disk(&self) -> Disk {
        self.lock().disk.clone()
    }

    /// Counts one step, snapshotting first if the cut is due.
    fn step(&self) {
        let mut state = self.lock();
        state.steps += 1;
        if state.cut_before == Some(state.steps) {
            state.snapshot = Some(state.disk.clone());
        }
    }

    fn file(&self, ino: usize) -> MemFile {
        MemFile {
            fs: self.clone(),
            ino,
        }
    }

    fn with_inode<T>(&self, ino: usize, f: impl FnOnce(&mut Inode) -> T) -> T {
        f(&mut self.lock().disk.inodes[ino])
    }
}

impl Sealed for MemFs {}

impl Fs for MemFs {
    type File = MemFile;
    type Pages = MemPages;

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.step();
        let mut state = self.lock();
        let disk = &mut state.disk;
        disk.has_dir(path.parent().ok_or(ErrorKind::AlreadyExists)?)?;
        if disk.dirs.contains(path) || disk.files.contains_key(path) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        disk.dirs.insert(path.to_path_buf());
        Ok(())
    }

    fn open_or_create(&self, path: &Path) -> io::Result<MemFile> {
        if let Some(&ino) = self.lock().disk.files.get(path) {
            return Ok(self.file(ino));
        }
        self.step();
        let mut state = self.lock();
        let disk = &mut state.disk;
        disk.has_dir(path.parent().ok_or(ErrorKind::InvalidInput)?)?;
        disk.inodes.push(Inode::default());
        let ino = disk.inodes.len() - 1;
        disk.files.insert(path.to_path_buf(), ino);
        disk.entry_changes
            .push(EntryChange(vec![(path.to_path_buf(), Some(ino))]));
        drop(state);
        Ok(self.file(ino))
    }

    fn open_existing(&self, path: &Path) -> io::Result<MemFile> {
        let ino = *self
            .lock()
            .disk
            .files
            .get(path)
            .ok_or(ErrorKind::NotFound)?;
        Ok(self.file(ino))
    }

    fn open_or_create_pages(&self, path: &Path) -> io::Result<MemPages> {
        self.open_or_create(path).map(MemPages)
    }

    fn open_existing_pages(&self, path: &Path) -> io::Result<MemPages> {
        self.open_existing(path).map(MemPages)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.step();
        let mut state = self.lock();
        let disk = &mut state.disk;
        assert_eq!(from.parent(), to.parent(), "renames stay in one directory");
        let ino = disk.files.remove(from).ok_or(ErrorKind::NotFound)?;
        disk.files.insert(to.to_path_buf(), ino);
        disk.entry_changes.push(EntryChange(vec![
            (from.to_path_buf(), None),
            (to.to_path_buf(), Some(ino)),
        ]));
        Ok(())
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.step();
        let mut state = self.lock();
        state.calls.removes += 1;
        match &mut state.removes_left {
            Some(0) => {
                state.failures += 1;
                return Err(io::Error::other("injected remove failure"));
            }
            Some(left) => *left -= 1,
            None => {}
        }
        let disk = &mut state.disk;
        disk.files.remove(path).ok_or(ErrorKind::NotFound)?;
        disk.entry_changes
            .push(EntryChange(vec![(path.to_path_buf(), None)]));
        Ok(())
    }

    fn list(&self, path: &Path) -> io::Result<Vec<String>> {
        let state = self.lock();
        state.disk.has_dir(path)?;
        Ok(state
            .disk
            .files
            .keys()
            .filter(|file| file.parent() == Some(path))
            .filter_map(|file| Some(file.file_name()?.to_str()?.to_owned()))
            .collect())
    }

    /// The directory's durable entries become exactly its current ones, so
    /// creations, replacements, renames away and removals all land together.
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.step();
        let mut state = self.lock();
        state.calls.dir_syncs += 1;
        match &mut state.dir_syncs_left {
            Some(0) => {
                state.failures += 1;
                if state.skip_after_dir_sync_failure {
                    state.dir_syncs_left = None;
                    state.skip_dir_syncs = true;
                }
                return Err(io::Error::other("injected directory fsync failure"));
            }
            Some(left) => *left -= 1,
            None => {}
        }
        state.disk.has_dir(path)?;
        if state.skip_dir_syncs {
            return Ok(());
        }
        state.dir_syncs += 1;
        let disk = &mut state.disk;
        let in_dir = |p: &Path| p.parent() == Some(path);
        disk.durable_dirs.retain(|d| !in_dir(d));
        disk.durable_dirs
            .extend(disk.dirs.iter().filter(|d| in_dir(d)).cloned());
        disk.durable_files.retain(|p, _| !in_dir(p));
        disk.durable_files.extend(
            disk.files
                .iter()
                .filter(|(p, _)| in_dir(p))
                .map(|(p, &ino)| (p.clone(), ino)),
        );
        disk.entry_changes
            .retain(|change| !change.0.iter().all(|(p, _)| in_dir(p)));
        Ok(())
    }
}

pub struct MemFile {
    fs: MemFs,
    ino: usize,
}

impl Sealed for MemFile {}

impl MemFile {
    /// Writes `buf` at `offset`, which must be the file's end unless
    /// `anywhere`.
    fn write_at(&self, buf: &[u8], offset: u64, anywhere: bool) -> io::Result<()> {
        self.fs.step();
        let size = self
            .fs
            .with_inode(self.ino, |inode| inode.data.len() as u64);
        assert!(
            anywhere || offset == size,
            "LogFile writes go only at the end: {offset} into {size} bytes"
        );
        let fits = self.fs.take_space(offset, buf.len(), size);
        let mut bytes = buf[..fits].to_vec();
        {
            let state = self.fs.lock();
            if let Some((path, tamper)) = &state.tamper
                && state.disk.files.get(path) == Some(&self.ino)
            {
                tamper(offset, &mut bytes);
            }
        }
        self.fs.with_inode(self.ino, |inode| {
            let change = Change::Write { offset, bytes };
            apply(&mut inode.data, &change);
            inode.pending.push(change);
        });
        if fits < buf.len() {
            return Err(ErrorKind::StorageFull.into());
        }
        Ok(())
    }
}

impl LogFile for MemFile {
    fn size(&self) -> io::Result<u64> {
        Ok(self
            .fs
            .with_inode(self.ino, |inode| inode.data.len() as u64))
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if let Some((bad, _)) = self.fs.unreadable(self.ino)
            && offset < bad.end
            && bad.start < offset + buf.len() as u64
        {
            return Err(io::Error::other("injected read failure"));
        }
        self.fs.with_inode(self.ino, |inode| {
            let start = offset as usize;
            let src = inode
                .data
                .get(start..start + buf.len())
                .ok_or(ErrorKind::UnexpectedEof)?;
            buf.copy_from_slice(src);
            Ok::<_, io::Error>(())
        })?;
        self.fs.count_read(self.ino, buf.len());
        Ok(())
    }

    fn reader_at(&self, offset: u64) -> impl Read + '_ {
        MemReader { file: self, offset }
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.write_at(buf, offset, false)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.fs.step();
        if self.fs.lock().fail_truncates {
            return Err(io::Error::other("injected truncate failure"));
        }
        let cut = self.fs.with_inode(self.ino, |inode| {
            (inode.data.len() as u64).saturating_sub(len)
        });
        self.fs.free_space(cut);
        self.fs.with_inode(self.ino, |inode| {
            let change = Change::SetLen(len);
            apply(&mut inode.data, &change);
            inode.pending.push(change);
        });
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.fs.step();
        let failed = {
            let mut state = self.fs.lock();
            state.calls.syncs += 1;
            match &mut state.syncs_left {
                Some(0) => {
                    if state.fail_one_sync {
                        state.syncs_left = None;
                    }
                    state.failures += 1;
                    true
                }
                Some(left) => {
                    *left -= 1;
                    false
                }
                None => false,
            }
        };
        self.fs.with_inode(self.ino, |inode| {
            for change in inode.pending.drain(..) {
                if !failed {
                    apply(&mut inode.synced, &change);
                }
            }
        });
        if failed {
            return Err(io::Error::other("injected fsync failure"));
        }
        Ok(())
    }

    /// One process, so there is no one to lock out.
    fn try_lock(&self) -> Result<(), TryLockError> {
        Ok(())
    }
}

/// A page file on a [`MemFs`]: writes go anywhere.
pub struct MemPages(MemFile);

impl Sealed for MemPages {}

impl PageFile for MemPages {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.0.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.0.write_at(buf, offset, true)
    }

    fn sync(&self) -> io::Result<()> {
        LogFile::sync(&self.0)
    }
}

struct MemReader<'a> {
    file: &'a MemFile,
    offset: u64,
}

impl Read for MemReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut most = buf.len();
        if let Some((bad, whole)) = self.file.fs.unreadable(self.file.ino) {
            let size = self
                .file
                .fs
                .with_inode(self.file.ino, |inode| inode.data.len() as u64);
            let end = (self.offset + most as u64).min(size);
            if bad.contains(&self.offset) || whole && self.offset < bad.end && bad.start < end {
                return Err(io::Error::other("injected read failure"));
            }
            if self.offset < bad.start {
                most = most.min((bad.start - self.offset) as usize);
            }
        }
        let n = self.file.fs.with_inode(self.file.ino, |inode| {
            let start = (self.offset as usize).min(inode.data.len());
            let src = &inode.data[start..];
            let n = src.len().min(most);
            buf[..n].copy_from_slice(&src[..n]);
            n
        });
        self.file.fs.count_read(self.file.ino, n);
        self.offset += n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static REENTERED: std::cell::RefCell<Option<MemFs>> = const { std::cell::RefCell::new(None) };
    }

    #[test]
    #[should_panic(expected = "MemFs re-entered")]
    fn a_call_from_within_a_call_on_the_same_thread_panics() {
        fn read_back(_: u64, _: &mut [u8]) {
            REENTERED.with(|fs| fs.borrow().as_ref().unwrap().read(Path::new("/f")));
        }
        let fs = MemFs::new();
        REENTERED.with(|reentered| *reentered.borrow_mut() = Some(fs.clone()));
        let file = fs.open_or_create(Path::new("/f")).unwrap();
        fs.tamper(Path::new("/f"), read_back);
        let _ = file.write_all_at(b"abc", 0);
    }

    static HOLDING: std::sync::Barrier = std::sync::Barrier::new(2);

    /// Holds the disk, inside a write, from one meeting with the test's
    /// thread to the next.
    fn hold_the_disk(_: u64, _: &mut [u8]) {
        HOLDING.wait();
        HOLDING.wait();
    }

    #[test]
    fn a_call_from_another_thread_waits_for_the_thread_holding_the_disk() {
        let fs = MemFs::new();
        let file = fs.open_or_create(Path::new("/f")).unwrap();
        fs.tamper(Path::new("/f"), hold_the_disk);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| file.write_all_at(b"abc", 0));
            HOLDING.wait();
            let reader = scope.spawn(|| fs.read(Path::new("/f")));
            while fs.0.waiting.load(Ordering::Acquire) == 0 && !reader.is_finished() {
                std::thread::yield_now();
            }
            let waited = !reader.is_finished();
            HOLDING.wait();
            writer.join().unwrap().unwrap();
            let read = reader.join();
            assert!(waited, "the second thread did not wait: {read:?}");
            assert!(read.unwrap().is_some());
        });
        assert_eq!(fs.read(Path::new("/f")).unwrap(), b"abc");
    }

    #[test]
    fn a_write_that_does_not_fit_lands_what_does() {
        let fs = MemFs::new();
        let path = Path::new("/f");
        let file = fs.open_or_create(path).unwrap();
        fs.limit_free_space(Some(5));
        file.write_all_at(b"abc", 0).unwrap();
        let err = file.write_all_at(b"defg", 3).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::StorageFull);
        assert_eq!(fs.read(path).unwrap(), b"abcde");

        file.set_len(2).unwrap();
        file.write_all_at(b"xyz", 2).unwrap();
        assert_eq!(fs.read(path).unwrap(), b"abxyz");
        let err = file.write_all_at(b"!", 5).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::StorageFull);
        assert_eq!(fs.read(path).unwrap(), b"abxyz");

        fs.limit_free_space(None);
        file.write_all_at(b"!", 5).unwrap();
        assert_eq!(fs.read(path).unwrap(), b"abxyz!");
    }

    #[test]
    fn a_failed_truncate_changes_nothing() {
        let fs = MemFs::new();
        let path = Path::new("/f");
        let file = fs.open_or_create(path).unwrap();
        file.write_all_at(b"abc", 0).unwrap();
        file.sync().unwrap();
        fs.fail_truncates(true);
        assert_eq!(
            file.set_len(1).unwrap_err().to_string(),
            "injected truncate failure"
        );
        assert_eq!(fs.read(path).unwrap(), b"abc");
        assert_eq!(fs.disk().inodes[0].synced, b"abc");
    }

    #[test]
    fn a_failed_sync_loses_its_writes_from_the_disk_but_not_from_reads() {
        let fs = MemFs::new();
        let path = Path::new("/f");
        let file = fs.open_or_create(path).unwrap();
        file.write_all_at(b"abc", 0).unwrap();
        fs.fail_syncs(true);
        assert_eq!(
            file.sync().unwrap_err().to_string(),
            "injected fsync failure"
        );
        fs.fail_syncs(false);
        file.write_all_at(b"d", 3).unwrap();
        file.sync().unwrap();
        assert_eq!(fs.read(path).unwrap(), b"abcd");
        assert_eq!(fs.disk().inodes[0].synced, b"\0\0\0d");
    }

    #[test]
    fn a_failed_directory_sync_leaves_the_entry_unsynced() {
        let fs = MemFs::new();
        fs.open_or_create(Path::new("/f")).unwrap();
        fs.fail_dir_syncs(true);
        assert_eq!(
            fs.sync_dir(Path::new("/")).unwrap_err().to_string(),
            "injected directory fsync failure"
        );
        assert!(fs.disk().durable_files.is_empty());
    }

    #[test]
    fn reads_are_counted_per_file() {
        let fs = MemFs::new();
        fs.put(Path::new("/a"), b"hello");
        fs.put(Path::new("/b"), b"x");
        let a = fs.open_existing(Path::new("/a")).unwrap();
        a.read_exact_at(&mut [0; 2], 1).unwrap();
        a.reader_at(3).read_to_end(&mut Vec::new()).unwrap();
        assert_eq!(fs.bytes_read(Path::new("/a")), 4);
        assert_eq!(fs.bytes_read(Path::new("/b")), 0);
    }

    #[test]
    fn a_cut_can_land_one_file_whole_and_nothing_of_another() {
        let fs = MemFs::new();
        let a = fs.open_or_create(Path::new("/a")).unwrap();
        let b = fs.open_or_create(Path::new("/b")).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        a.write_all_at(b"1", 0).unwrap();
        a.write_all_at(b"2", 1).unwrap();
        b.write_all_at(b"3", 0).unwrap();
        let disk = fs.disk();
        let landed: Vec<(Vec<u8>, Vec<u8>)> = disk
            .cuts()
            .into_iter()
            .filter(|cut| cut.whole.is_some())
            .map(|cut| {
                let after = MemFs::after(&disk, cut);
                (
                    after.read(Path::new("/a")).unwrap(),
                    after.read(Path::new("/b")).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            landed,
            [
                (b"12".to_vec(), b"".to_vec()),
                (b"12".to_vec(), b"\0".to_vec()),
                (b"".to_vec(), b"3".to_vec()),
                (b"\0".to_vec(), b"3".to_vec()),
            ]
        );
    }

    /// What the block cuts of `fs`'s disk leave in `/a`, each once.
    fn block_landings(fs: &MemFs) -> Vec<Vec<u8>> {
        let disk = fs.disk();
        let mut landed: Vec<Vec<u8>> = disk
            .cuts()
            .into_iter()
            .filter(|cut| cut.blocks.is_some())
            .map(|cut| MemFs::after(&disk, cut).read(Path::new("/a")).unwrap())
            .collect();
        landed.sort();
        landed.dedup();
        landed
    }

    #[test]
    fn unsynced_blocks_land_as_any_set() {
        let fs = MemFs::with_blocks(2);
        let a = fs.open_or_create(Path::new("/a")).unwrap();
        a.write_all_at(b"abc", 0).unwrap();
        a.sync().unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        a.write_all_at(b"de", 3).unwrap();
        a.write_all_at(b"fgh", 5).unwrap();
        assert_eq!(
            block_landings(&fs),
            [
                b"abc   gh".to_vec(),
                b"abc ef".to_vec(),
                b"abc efgh".to_vec(),
                b"abcd".to_vec(),
                b"abcd  gh".to_vec(),
                b"abcdef".to_vec(),
            ]
        );
    }

    #[test]
    fn more_than_ten_blocks_land_as_prefixes_with_one_more_or_all_but_one() {
        assert_eq!(block_sets(10), 1022);
        let n = 12;
        let sets: Vec<Vec<bool>> = (0..block_sets(n))
            .map(|i| block_set(n, i).unwrap())
            .collect();
        assert_eq!(block_set(n, sets.len()), None);
        let prefix = |k: usize| (0..n).map(|i| i < k).collect::<Vec<_>>();
        let mut expected = BTreeSet::new();
        for k in 1..n {
            expected.insert(prefix(k));
        }
        for k in 0..n {
            for j in k + 1..n {
                let mut set = prefix(k);
                set[j] = true;
                expected.insert(set);
            }
            expected.insert((0..n).map(|i| i != k).collect());
        }
        expected.remove(&vec![true; n]);
        assert_eq!(sets.len(), expected.len());
        assert_eq!(sets.into_iter().collect::<BTreeSet<_>>(), expected);
    }

    #[test]
    fn a_disk_with_blocks_keeps_them_after_a_cut() {
        let fs = MemFs::with_blocks(2);
        let a = fs.open_or_create(Path::new("/a")).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        a.write_all_at(b"ab", 0).unwrap();
        let disk = fs.disk();
        let cut = disk.cuts()[0];
        let after = MemFs::after(&disk, cut);
        after
            .open_or_create(Path::new("/a"))
            .unwrap()
            .write_all_at(b"abcd", 0)
            .unwrap();
        assert!(after.disk().cuts().iter().any(|cut| cut.blocks.is_some()));
    }

    #[test]
    fn a_cut_lands_any_set_of_the_blocks_page_writes_touch() {
        let fs = MemFs::with_blocks(4);
        let a = fs.open_or_create_pages(Path::new("/a")).unwrap();
        PageFile::write_all_at(&a, b"aaaabbbbccccdddd", 0).unwrap();
        PageFile::sync(&a).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        PageFile::write_all_at(&a, b"XX", 1).unwrap();
        PageFile::write_all_at(&a, b"YYYYZ", 12).unwrap();
        assert_eq!(fs.read(Path::new("/a")).unwrap(), b"aXXabbbbccccYYYYZ");
        assert_eq!(
            block_landings(&fs),
            [
                b"aXXabbbbccccYYYY".to_vec(),
                b"aXXabbbbccccdddd".to_vec(),
                b"aXXabbbbccccddddZ".to_vec(),
                b"aaaabbbbccccYYYY".to_vec(),
                b"aaaabbbbccccYYYYZ".to_vec(),
                b"aaaabbbbccccddddZ".to_vec(),
            ]
        );
    }

    #[test]
    fn a_page_write_takes_only_the_space_it_adds() {
        let fs = MemFs::new();
        let a = fs.open_or_create_pages(Path::new("/a")).unwrap();
        PageFile::write_all_at(&a, b"12345678", 0).unwrap();
        fs.limit_free_space(Some(4));
        PageFile::write_all_at(&a, b"abcdefgh", 0).unwrap();
        PageFile::write_all_at(&a, b"ABCDEF", 6).unwrap();
        let err = PageFile::write_all_at(&a, b"!", 12).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::StorageFull);
        let err = PageFile::write_all_at(&a, b"!", 20).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::StorageFull);
        assert_eq!(fs.read(Path::new("/a")).unwrap(), b"abcdefABCDEF");
        assert_eq!(fs.calls().written, 24);
    }

    #[test]
    #[should_panic(expected = "LogFile writes go only at the end: 1 into 3 bytes")]
    fn a_log_file_is_written_only_at_its_end() {
        let fs = MemFs::new();
        let a = fs.open_or_create(Path::new("/a")).unwrap();
        a.write_all_at(b"abc", 0).unwrap();
        let _ = a.write_all_at(b"x", 1);
    }

    #[test]
    fn a_torn_write_can_land_its_end_without_its_start() {
        let fs = MemFs::new();
        let a = fs.open_or_create(Path::new("/a")).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        a.write_all_at(b"1234", 0).unwrap();
        let disk = fs.disk();
        let mut landed: Vec<Vec<u8>> = disk
            .cuts()
            .into_iter()
            .map(|cut| MemFs::after(&disk, cut).read(Path::new("/a")).unwrap())
            .collect();
        landed.sort();
        landed.dedup();
        assert_eq!(
            landed,
            [
                b"".to_vec(),
                b"\0\0\0\0".to_vec(),
                b"\0\0\x334".to_vec(),
                b"1".to_vec(),
                b"12".to_vec(),
                b"123".to_vec(),
                b"1234".to_vec(),
            ]
        );
    }
}
