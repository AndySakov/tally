//! A `BTreeMap` the store must agree with, for the tests and the fuzz
//! target that run random operations: the operations, how each changes the
//! map and the log, and a harness that runs them against a store.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

use crate::fs::{Fs, LogFile};
use crate::segment::parse_log_name;
use crate::store::{Checkpointed, Did, Inner, Write};
use crate::{
    AutoCompact, Batch, Compression, Error, Key, Options, Snapshot, Store, Table, Transaction,
    TxTable, Value,
};

/// Keys a thread's operations reach. Few, so overwrites, deletes of live
/// keys and deletes of missing keys all happen often.
pub const KEY_SPACE: u8 = 8;

pub type State = BTreeMap<u8, Vec<u8>>;

/// A set (`Some`) or a delete (`None`) of a key.
pub type Change = (u8, Option<Vec<u8>>);

#[derive(Debug, Clone)]
#[cfg_attr(fuzzing, derive(arbitrary::Arbitrary))]
pub enum Op {
    Set(u8, Vec<u8>),
    Get(u8),
    Delete(u8),
    Reopen,
    Compact,
    Batch(Vec<Change>),
    /// Writes committed as one group, as writes from several threads at
    /// once are (DESIGN.md, Group commit).
    Group(Vec<Vec<Change>>),
    /// `Store::sync`, where `SyncMode::Every`'s thread would run it.
    Sync,
    /// A snapshot, checked after every later step against the map as it
    /// was, until a few newer ones replace it.
    Snapshot,
    /// The keys from the first to below the second, from the back if
    /// `true`.
    Range(u8, u8, bool),
    /// Begins a transaction in a slot, dropping the one there.
    Begin(u8),
    /// A transaction's read of a key, in a slot with one live; the others
    /// do nothing in an empty slot.
    TxGet(u8, u8),
    /// A transaction's read of at most the last number of keys from the
    /// first key to below the second, from the back if `true`.
    TxRange(u8, u8, u8, bool, u8),
    TxSet(u8, u8, Vec<u8>),
    TxDelete(u8, u8),
    /// `Transaction::pop_first` if `true`, else `pop_last`.
    TxPop(u8, bool),
    /// `Transaction::retain_in` over the keys from the first to below the
    /// second, keeping those whose bit is set in the mask.
    TxRetain(u8, u8, u8, u8),
    /// `Transaction::extract_from_if` over the keys from the first to
    /// below the second, taking those whose bit is set in the mask, the
    /// iterator dropped after at most the last number of them.
    TxExtract(u8, u8, u8, u8, u8),
    Commit(u8),
    /// Drops a transaction without committing it.
    Abort(u8),
    /// `Store::pop_first` if `true`, else `pop_last`.
    Pop(bool),
    /// `Store::retain_in`, keeping the keys whose bit is set in the mask.
    Retain(u8, u8, u8),
    /// Writes, transactions and pops committed as one group.
    Mixed(Vec<Joined>),
    /// Points the thread's later sets, gets, deletes, batches, ranges,
    /// pops and retains at table `n % TABLES`: 0 is table 0, and the others
    /// the thread's names `[t, n]`, opened through `Store::table`, which
    /// creates a missing one, and kept as a handle.
    Use(u8),
    /// `Store::table` of a name, keeping the handle.
    CreateTable(u8),
    /// Drops the name the number picks among those the thread holds a
    /// handle to, or any of its names if it holds none.
    DropTable(u8),
    RenameTable(u8, u8),
    /// A batch across table 0 and the tables the thread holds handles to.
    TableBatch(Vec<(u8, Change)>),
    /// Points a transaction's later reads and writes at the table the
    /// number picks among table 0 and those the thread holds a handle to.
    TxUse(u8, u8),
    /// Checkpoints the index to `tally.index`.
    Checkpoint,
}

/// One write of a [`Op::Mixed`] group.
#[derive(Debug, Clone)]
#[cfg_attr(fuzzing, derive(arbitrary::Arbitrary))]
pub enum Joined {
    Changes(Vec<Change>),
    Commit(u8),
    Pop(bool),
    Create(u8),
    /// Picks the name to drop as [`Op::DropTable`] does.
    Drop(u8),
    Rename(u8, u8),
}

/// How many transactions a thread keeps open at once.
pub const SLOTS: usize = 3;

/// The tables a thread's key operations reach: table 0, and three names.
pub const TABLES: u8 = 4;

/// The keys a batch of `Store::retain_in` judges in tests, written out.
const RETAIN_BATCH: usize = 2;

/// What one key a group writes costs the store's history.
const HISTORY_ENTRY: usize = KEY_LEN as usize + 96;

/// The most snapshots a thread keeps checking.
const SNAPSHOTS: usize = 3;

/// Key `k % KEY_SPACE` of thread `t`.
pub fn key(t: u8, k: u8) -> Key {
    Key::try_from(&[t, k % KEY_SPACE][..]).unwrap()
}

/// Lengths in the format, written out rather than taken from the code
/// under test, so a change to the format fails here.
const KEY_LEN: u64 = 2;
const HEADER_LEN: u64 = 19;
const BATCH_LEN: u64 = HEADER_LEN + 8;
const FILE_HEADER_LEN: u64 = 17;
/// A compressed value's codec byte and length.
const COMPRESSED_PREFIX_LEN: u64 = 5;
/// The key the catalog keeps the next id under, `next_id`.
const NEXT_ID_LEN: u64 = 7;
/// A name's Set in the catalog: its key in table 1, and a 4-byte id.
const NAME_LEN: u64 = HEADER_LEN + 1 + KEY_LEN + 4;
/// The next id's Set, in table 2.
const COUNTER_LEN: u64 = HEADER_LEN + 1 + NEXT_ID_LEN + 4;
/// A create: a Batch of the name's Set and the next id's.
const CREATE_LEN: u64 = BATCH_LEN + NAME_LEN + COUNTER_LEN;
/// A drop: the name's Delete.
const DROP_LEN: u64 = HEADER_LEN + 1 + KEY_LEN;
/// A rename: a Batch of the old name's Delete and the new one's Set.
const RENAME_LEN: u64 = BATCH_LEN + DROP_LEN + NAME_LEN;

/// The bytes of the id a key of table `id` carries before it: none for
/// table 0, else LEB128, 7 bits a byte.
fn id_len(id: u32) -> u64 {
    match id {
        0 => 0,
        1..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        2_097_152..=268_435_455 => 4,
        _ => 5,
    }
}

/// The bytes `v` takes in its record: an LZ4 block and its prefix, if
/// `compression` is on and that is shorter, else `v` itself.
fn stored_len(compression: Compression, v: &[u8]) -> u64 {
    let raw = v.len() as u64;
    match compression {
        Compression::Lz4 => {
            raw.min(COMPRESSED_PREFIX_LEN + lz4_flex::block::compress(v).len() as u64)
        }
        _ => raw,
    }
}

fn value(v: &[u8]) -> Value {
    Value::try_from(v).unwrap()
}

fn batch(t: u8, changes: &[Change]) -> Batch {
    let mut batch = Batch::new();
    for (k, v) in changes {
        match v {
            Some(v) => batch.set(key(t, *k), value(v)),
            None => batch.delete(key(t, *k)),
        };
    }
    batch
}

/// Applies `changes`, written with one append, to `state`. Returns how
/// many bytes of log they take: a delete of a key that isn't live writes
/// nothing, and more than one record goes inside a Batch record.
fn apply<'c>(
    state: &mut State,
    changes: impl IntoIterator<Item = &'c Change>,
    compression: Compression,
) -> u64 {
    let mut bytes = 0;
    let mut records = 0;
    for (k, v) in changes {
        let k = k % KEY_SPACE;
        let len = match v {
            Some(v) => {
                state.insert(k, v.clone());
                stored_len(compression, v)
            }
            None if state.remove(&k).is_some() => 0,
            None => continue,
        };
        bytes += HEADER_LEN + KEY_LEN + len;
        records += 1;
    }
    if records > 1 {
        bytes += BATCH_LEN;
    }
    bytes
}

/// Bytes of record the live keys of `state` take.
pub fn live_len(state: &State, compression: Compression) -> u64 {
    state
        .values()
        .map(|v| HEADER_LEN + KEY_LEN + stored_len(compression, v))
        .sum()
}

/// Runs `op` against `store` as thread `t` and applies it to `state`,
/// checking that a `Get` reads what `state` holds. Returns the bytes of log
/// it wrote, with values compressed by `compression`. The caller does
/// `Reopen`.
pub fn run<F: Fs>(
    store: &Inner<F>,
    t: u8,
    state: &mut State,
    op: &Op,
    compression: Compression,
) -> u64 {
    if let Op::Get(k) = op {
        let got = store.get(&key(t, *k)).unwrap();
        assert_eq!(
            got.as_ref().map(Value::as_bytes),
            state.get(&(k % KEY_SPACE)).map(Vec::as_slice),
            "thread {t}, key {}",
            k % KEY_SPACE
        );
        return 0;
    }
    if let Op::Range(lo, hi, back) = op {
        let (lo, hi) = (lo % KEY_SPACE, hi % KEY_SPACE);
        let range = store.range(key(t, lo)..key(t, hi));
        let got: Vec<_> = if *back {
            range.rev().map(|item| read(t, item)).collect()
        } else {
            range.map(|item| read(t, item)).collect()
        };
        let mut expected: Vec<_> = state
            .range(lo..hi.max(lo))
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        if *back {
            expected.reverse();
        }
        assert_eq!(got, expected, "thread {t}, keys {lo} to {hi}");
        return 0;
    }
    write(store, t, op).unwrap();
    apply(state, &changes(op), compression)
}

/// Runs `op`, a write or `Compact`, against `store` as thread `t`. A group
/// fails or succeeds as a whole.
pub fn write<F: Fs>(store: &Inner<F>, t: u8, op: &Op) -> Result<(), Error> {
    match op {
        Op::Set(k, v) => store.set(key(t, *k), value(v)),
        Op::Delete(k) => store.delete(key(t, *k)),
        Op::Compact => store.compact(),
        Op::Sync => store.sync(),
        Op::Checkpoint => store.checkpoint().map(drop),
        Op::Batch(changes) => store.write(batch(t, changes)),
        Op::Group(writes) => {
            let group: Vec<Write> = writes
                .iter()
                .map(|w| Write::Batch(batch(t, w).ops).compress(store.compression()))
                .collect();
            let results = store.commit(&group);
            assert!(
                results.iter().all(Result::is_ok) || results.iter().all(Result::is_err),
                "{results:?}"
            );
            results
                .into_iter()
                .try_for_each(|result| result.map(|_| ()))
        }
        _ => unreachable!("not a plain write"),
    }
}

/// The changes `op` makes, in the order it makes them.
pub fn changes(op: &Op) -> Vec<Change> {
    match op {
        Op::Set(k, v) => vec![(*k, Some(v.clone()))],
        Op::Delete(k) => vec![(*k, None)],
        Op::Batch(changes) => changes.clone(),
        Op::Group(writes) => writes.concat(),
        Op::Get(_)
        | Op::Reopen
        | Op::Compact
        | Op::Sync
        | Op::Checkpoint
        | Op::Snapshot
        | Op::Range(..) => Vec::new(),
        _ => unreachable!("not a plain write"),
    }
}

/// The key, which must be thread `t`'s, and value of an item a range
/// read.
fn read(t: u8, item: Result<(Key, Value), Error>) -> (u8, Vec<u8>) {
    let (key, value) = item.unwrap();
    let &[thread, k] = key.as_bytes() else {
        panic!("{key:?} is no thread's");
    };
    assert_eq!(thread, t);
    (k, value.as_bytes().to_vec())
}

/// Checks that `snapshot` holds what `state` held of thread `t`'s keys,
/// read one by one, in order from the front, from the back, and from both
/// ends at once.
pub fn check_snapshot<F: Fs>(snapshot: &Snapshot<F>, t: u8, state: &State) {
    for k in 0..KEY_SPACE {
        let got = snapshot.get(&key(t, k)).unwrap();
        assert_eq!(
            got.as_ref().map(Value::as_bytes),
            state.get(&k).map(Vec::as_slice),
            "a snapshot of thread {t}, key {k}"
        );
    }
    let expected: Vec<_> = state.iter().map(|(k, v)| (*k, v.clone())).collect();
    let thread = || snapshot.range([t]..[t + 1]);
    let front: Vec<_> = thread().map(|item| read(t, item)).collect();
    assert_eq!(front, expected, "a snapshot of thread {t}, from the front");
    let mut back: Vec<_> = thread().rev().map(|item| read(t, item)).collect();
    back.reverse();
    assert_eq!(back, expected, "a snapshot of thread {t}, from the back");
    let mut both = thread();
    let (mut front, mut back) = (Vec::new(), Vec::new());
    while let Some(item) = both.next() {
        front.push(read(t, item));
        let Some(item) = both.next_back() else { break };
        back.push(read(t, item));
    }
    assert!(both.next().is_none() && both.next_back().is_none());
    back.reverse();
    front.extend(back);
    assert_eq!(front, expected, "a snapshot of thread {t}, from both ends");
}

/// Keeps a snapshot of `store` as `state` has it, the oldest dropped past
/// `SNAPSHOTS`.
fn take<F: Fs>(snapshots: &mut Vec<(Snapshot<F>, State)>, store: &Inner<F>, state: &State) {
    snapshots.push((store.snapshot(), state.clone()));
    if snapshots.len() > SNAPSHOTS {
        snapshots.remove(0);
    }
}

/// Checks every key of thread `t` reads what `state` holds.
pub fn check<F: Fs>(store: &Inner<F>, t: u8, state: &State) {
    let mut state = state.clone();
    for k in 0..KEY_SPACE {
        run(store, t, &mut state, &Op::Get(k), Compression::None);
    }
}

/// Small segments, so writes roll into new ones and reads and reopens
/// cross several. Automatic compaction, if on, at half dead with no floor,
/// so it cleans some segments and keeps others, and parity with it.
pub fn options(auto: bool) -> Options {
    Options {
        parity: auto,
        segment_bytes: 100,
        auto_compact: auto.then(|| AutoCompact::new(50, 0)).flatten(),
        ..Options::default()
    }
}

/// [`options`], with values compressed with LZ4.
#[cfg(test)]
pub fn compressing(auto: bool) -> Options {
    Options {
        compression: Compression::Lz4,
        ..options(auto)
    }
}

/// What a group wrote that a transaction can conflict with or the history
/// counts: a key of a table (0 for table 0), one of the thread's names or
/// the next id in the catalog, or a table's drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Written {
    Key(u32, u8),
    Name(u8),
    Counter,
    Drop(u32),
}

impl Written {
    /// What it costs the history: its key's length and 96, or 96 for a
    /// drop.
    fn bytes(self) -> usize {
        match self {
            Written::Key(..) | Written::Name(_) => HISTORY_ENTRY,
            Written::Counter => NEXT_ID_LEN as usize + 96,
            Written::Drop(_) => 96,
        }
    }

    /// The same, with the ids `fresh` holds for the placeholders a group's
    /// creates had.
    fn resolved(self, fresh: &BTreeMap<u32, u32>) -> Written {
        let id = |id: u32| fresh.get(&id).copied().unwrap_or(id);
        match self {
            Written::Key(table, k) => Written::Key(id(table), k),
            Written::Drop(table) => Written::Drop(id(table)),
            other => other,
        }
    }
}

/// What a transaction read: keys of tables, and the tables it read
/// anything of.
#[derive(Debug, Default)]
struct Reads {
    keys: BTreeSet<(u32, u8)>,
    tables: BTreeSet<u32>,
}

/// The keys written since each live transaction began, kept as the
/// store's history keeps them, with groups counted in place of log
/// offsets: when each would expire, and what each would conflict with.
struct History {
    live: BTreeMap<u64, usize>,
    expired_below: u64,
    written: VecDeque<(u64, Written)>,
    bytes: usize,
    cap: usize,
    /// Groups published so far.
    published: u64,
    /// The keys and names written since the last checkpoint, once one is
    /// durable: a compaction carries a Delete of each that is not live
    /// (DESIGN 4.6).
    since_checkpoint: Option<BTreeSet<Written>>,
    /// The Deletes the last compaction carried, until a group writes: a
    /// checkpoint's X is the end of the last group, below their copies,
    /// so the next compaction carries them again.
    carried_since_group: BTreeSet<Written>,
}

impl History {
    fn new(cap: usize) -> History {
        History {
            live: BTreeMap::new(),
            expired_below: 0,
            written: VecDeque::new(),
            bytes: 0,
            cap,
            published: 0,
            since_checkpoint: None,
            carried_since_group: BTreeSet::new(),
        }
    }

    fn begin(&mut self) -> u64 {
        *self.live.entry(self.published).or_default() += 1;
        self.published
    }

    fn end(&mut self, start: u64) {
        if start < self.expired_below {
            return;
        }
        let count = self.live.get_mut(&start).unwrap();
        *count -= 1;
        if *count == 0 {
            self.live.remove(&start);
        }
        self.prune();
    }

    fn prune(&mut self) {
        let oldest = self.live.keys().next().copied().unwrap_or(u64::MAX);
        while self.written.front().is_some_and(|(at, _)| *at < oldest) {
            let (_, written) = self.written.pop_front().unwrap();
            self.bytes -= written.bytes();
        }
    }

    /// A group that wrote `keys`, if it wrote any.
    fn publish(&mut self, keys: &BTreeSet<Written>) {
        if keys.is_empty() {
            return;
        }
        self.carried_since_group.clear();
        if let Some(since) = &mut self.since_checkpoint {
            since.extend(
                keys.iter()
                    .filter(|w| matches!(w, Written::Key(..) | Written::Name(_))),
            );
        }
        let at = self.published;
        self.published += 1;
        if self.live.is_empty() {
            return;
        }
        for &written in keys {
            self.written.push_back((at, written));
            self.bytes += written.bytes();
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

    /// A checkpoint is durable, at the end of the last group.
    fn checkpointed(&mut self) {
        self.since_checkpoint = Some(self.carried_since_group.clone());
    }

    /// The bytes of the Delete records a compaction of the whole log
    /// carries past the checkpoint: one for each key or name written since
    /// that is not live, in a table that is. Forgets those that are live,
    /// whose Delete records it drops.
    fn carried(&mut self, state: &State, named: &Named) -> u64 {
        let Some(since) = &mut self.since_checkpoint else {
            return 0;
        };
        since.retain(|w| match *w {
            Written::Key(0, k) => !state.contains_key(&k),
            Written::Key(id, k) => named
                .keys
                .get(&id)
                .is_some_and(|keys| !keys.contains_key(&k)),
            Written::Name(n) => !named.ids.contains_key(&n),
            Written::Counter | Written::Drop(_) => false,
        });
        self.carried_since_group = since.clone();
        since
            .iter()
            .map(|w| match *w {
                Written::Key(id, _) => HEADER_LEN + id_len(id) + KEY_LEN,
                _ => NAME_LEN - 4,
            })
            .sum()
    }

    fn expired(&self, start: u64) -> bool {
        start < self.expired_below
    }

    /// Whether a transaction that began at `start` and read `reads`
    /// conflicts, given what its group wrote before it in `group`.
    fn conflicts(&self, start: u64, reads: &Reads, group: &BTreeSet<Written>) -> bool {
        let hits = |written: &Written| match written {
            Written::Key(table, k) => reads.keys.contains(&(*table, *k)),
            Written::Drop(table) => reads.tables.contains(table),
            Written::Name(_) | Written::Counter => false,
        };
        self.expired(start)
            || group.iter().any(hits)
            || self
                .written
                .iter()
                .any(|(at, written)| *at >= start && hits(written))
    }
}

/// How a write the model predicts fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failed {
    Conflict,
    NoSuchTable,
    TableExists,
}

impl Failed {
    fn of(err: &Error) -> Failed {
        match err {
            Error::Conflict => Failed::Conflict,
            Error::NoSuchTable => Failed::NoSuchTable,
            Error::TableExists => Failed::TableExists,
            err => panic!("{err}"),
        }
    }
}

/// A thread's named tables as the store must hold them.
#[derive(Debug, Clone, Default)]
pub struct Named {
    /// Each of the thread's names the catalog holds, by `n`, and its id.
    ids: BTreeMap<u8, u32>,
    /// The keys of each table the catalog names.
    keys: BTreeMap<u32, State>,
    /// The greatest id the thread was handed.
    last: u32,
    /// Whether a create has written the next id.
    counted: bool,
}

impl Named {
    fn created(&mut self, n: u8, id: u32) {
        self.ids.insert(n, id);
        self.keys.insert(id, State::new());
    }

    fn dropped(&mut self, n: u8) -> Option<u32> {
        let id = self.ids.remove(&n)?;
        self.keys.remove(&id);
        Some(id)
    }

    /// Renames `n` to `m`, as the catalog does. Returns whether it wrote
    /// anything.
    fn renamed(&mut self, n: u8, m: u8) -> Result<bool, Failed> {
        let Some(&id) = self.ids.get(&n) else {
            return Err(Failed::NoSuchTable);
        };
        if n == m {
            return Ok(false);
        }
        if self.ids.contains_key(&m) {
            return Err(Failed::TableExists);
        }
        self.ids.remove(&n);
        self.ids.insert(m, id);
        Ok(true)
    }

    /// Takes the ids `fresh` holds for the placeholders a group's creates
    /// had, checking each is above every id handed out before.
    fn resolve(&mut self, fresh: &BTreeMap<u32, u32>) {
        for (placeholder, &id) in fresh {
            self.handed(id);
            for named in self.ids.values_mut() {
                if named == placeholder {
                    *named = id;
                }
            }
            if let Some(keys) = self.keys.remove(placeholder) {
                self.keys.insert(id, keys);
            }
        }
    }

    /// The keys of table `id`, if it is table 0, `state`, or a live table.
    fn of<'m>(&'m mut self, state: &'m mut State, id: u32) -> Option<&'m mut State> {
        match id {
            0 => Some(state),
            id => self.keys.get_mut(&id),
        }
    }

    /// Checks `id`, just handed out, is above every id handed out before.
    fn handed(&mut self, id: u32) {
        assert!(id > self.last, "id {id} handed out again");
        self.last = id;
    }

    fn has(&self, id: u32) -> bool {
        id == 0 || self.keys.contains_key(&id)
    }
}

/// Bytes of record the live keys of `named`, its names and the next id
/// take.
pub fn named_live_len(named: &Named, compression: Compression) -> u64 {
    let keys: u64 = named
        .keys
        .iter()
        .flat_map(|(&id, state)| {
            state
                .values()
                .map(move |v| HEADER_LEN + id_len(id) + KEY_LEN + stored_len(compression, v))
        })
        .sum();
    let counter = if named.counted { COUNTER_LEN } else { 0 };
    keys + named.ids.len() as u64 * NAME_LEN + counter
}

/// What a group appends: the bytes of its records, and how many.
#[derive(Default)]
struct Append {
    bytes: u64,
    records: u64,
}

impl Append {
    /// A record of a key and value `len` bytes long.
    fn record(&mut self, len: u64) {
        self.bytes += HEADER_LEN + len;
        self.records += 1;
    }

    /// The bytes it takes: more than one record goes inside a Batch
    /// record.
    fn len(&self) -> u64 {
        self.bytes + if self.records > 1 { BATCH_LEN } else { 0 }
    }
}

/// Applies `changes`, each of a table by id, to `state` and `named` as
/// part of `append`, adding what they write to `keys`: a delete of a key
/// that isn't live writes nothing.
fn apply_changes(
    state: &mut State,
    named: &mut Named,
    changes: &[(u32, Change)],
    compression: Compression,
    append: &mut Append,
    keys: &mut BTreeSet<Written>,
) {
    for (id, (k, v)) in changes {
        let keys_of = named.of(state, *id).expect("a write to a live table");
        let k = k % KEY_SPACE;
        let len = match v {
            Some(v) => {
                keys_of.insert(k, v.clone());
                stored_len(compression, v)
            }
            None if keys_of.remove(&k).is_some() => 0,
            None => continue,
        };
        append.record(id_len(*id) + KEY_LEN + len);
        keys.insert(Written::Key(*id, k));
    }
}

/// A transaction as the map sees it.
struct Tx {
    start: u64,
    /// Each table as it began, by id, with its own writes over it.
    views: BTreeMap<u32, State>,
    writes: BTreeMap<(u32, u8), Option<Vec<u8>>>,
    reads: Reads,
    /// The table its reads and writes reach.
    on: u32,
}

impl Tx {
    fn changes(&self) -> Vec<(u32, Change)> {
        self.writes
            .iter()
            .map(|((id, k), v)| (*id, (*k, v.clone())))
            .collect()
    }

    fn view(&mut self) -> &mut State {
        self.views.entry(self.on).or_default()
    }

    fn write(&mut self, k: u8, v: Option<Vec<u8>>) {
        match &v {
            Some(v) => self.view().insert(k, v.clone()),
            None => self.view().remove(&k),
        };
        self.writes.insert((self.on, k), v);
    }

    /// A read of the table it reaches, of `keys`.
    fn read(&mut self, keys: impl IntoIterator<Item = u8>) {
        self.reads.tables.insert(self.on);
        let on = self.on;
        self.reads.keys.extend(keys.into_iter().map(|k| (on, k)));
    }
}

/// The keys `changes` would write to `state`: a delete of a key that
/// isn't live writes nothing.
fn written(state: &State, changes: &[Change]) -> BTreeSet<Written> {
    let mut state = state.clone();
    let mut keys = BTreeSet::new();
    for (k, v) in changes {
        let k = k % KEY_SPACE;
        let wrote = match v {
            Some(v) => {
                state.insert(k, v.clone());
                true
            }
            None => state.remove(&k).is_some(),
        };
        if wrote {
            keys.insert(Written::Key(0, k));
        }
    }
    keys
}

/// The keys from `lo` to below `hi`.
fn within(lo: u8, hi: u8) -> std::ops::Range<u8> {
    let (lo, hi) = (lo % KEY_SPACE, hi % KEY_SPACE);
    lo..hi.max(lo)
}

/// Name `n` of thread `t`.
fn name(t: u8, n: u8) -> [u8; 2] {
    [t, n % TABLES]
}

/// A transaction in a slot, with the handle of the named table its reads
/// and writes reach, if they reach one.
struct Slot<'s, F: Fs> {
    real: Transaction<'s, F>,
    tx: Tx,
    on: Option<Table<'s, F>>,
}

/// A placeholder for the id a create in a group gets, which only the
/// group's results tell: above any id a test hands out.
const FRESH: u32 = u32::MAX - 64;

/// What one write of a group did.
#[derive(Debug, PartialEq, Eq)]
enum Got {
    Wrote,
    Popped(Option<(u8, Vec<u8>)>),
    Created(u32),
    Dropped,
    Failed(Failed),
}

/// One thread's transactions, tables, and the writes since they began,
/// run against a store and checked against its maps.
pub struct Thread<'s, F: Fs> {
    store: &'s Store<F>,
    t: u8,
    compression: Compression,
    slots: [Option<Slot<'s, F>>; SLOTS],
    history: History,
    /// The thread's named tables as the store must hold them.
    pub named: Named,
    /// The handle of each of the thread's names it opened, by `n`.
    handles: [Option<Table<'s, F>>; TABLES as usize],
    /// The table its key operations reach: 0, or one of `handles`.
    current: u8,
}

impl<'s, F: Fs> Thread<'s, F> {
    /// Thread `t` of `store`, its history `cap` bytes, as the store's is.
    pub fn new(store: &'s Store<F>, t: u8, cap: usize) -> Self {
        Thread {
            store,
            t,
            compression: store.compression(),
            slots: Default::default(),
            history: History::new(cap),
            named: Named::default(),
            handles: Default::default(),
            current: 0,
        }
    }

    /// Runs `op`, anything but `Reopen` and `Snapshot`, and applies it to
    /// `state` and the named tables, checking what it reads. Returns the
    /// bytes of log it wrote.
    pub fn run(&mut self, state: &mut State, op: &Op) -> u64 {
        let (store, t) = (self.store, self.t);
        let slot = |s: &u8| *s as usize % SLOTS;
        if let Op::TxGet(s, ..)
        | Op::TxSet(s, ..)
        | Op::TxDelete(s, ..)
        | Op::TxRange(s, ..)
        | Op::TxRetain(s, ..)
        | Op::TxExtract(s, ..)
        | Op::TxPop(s, ..) = op
        {
            if let Some(Slot { real, tx, on }) = self.slots[slot(s)].as_mut() {
                let mut view = match on {
                    Some(table) => real.table(table),
                    None => real.table0(),
                };
                tx_step(&mut view, tx, t, op);
            }
            return 0;
        }
        if self.current != 0
            && let Op::Set(..)
            | Op::Get(_)
            | Op::Delete(_)
            | Op::Batch(_)
            | Op::Range(..)
            | Op::Pop(_)
            | Op::Retain(..) = op
        {
            let table = self.handles[self.current as usize].expect("a table in use is open");
            return self.run_in(state, table, op);
        }
        match op {
            Op::Use(n) => {
                self.current = n % TABLES;
                match self.current {
                    0 => 0,
                    n => self.open(n),
                }
            }
            Op::CreateTable(n) => match n % TABLES {
                0 => 0,
                n => self.open(n),
            },
            Op::DropTable(n) => match self.held(&self.named, *n) {
                0 => 0,
                n => {
                    store.drop_table(name(t, n)).unwrap();
                    let Some(id) = self.named.dropped(n) else {
                        return 0;
                    };
                    self.history
                        .publish(&BTreeSet::from([Written::Name(n), Written::Drop(id)]));
                    DROP_LEN
                }
            },
            Op::RenameTable(n, m) => {
                let (n, m) = (n % TABLES, m % TABLES);
                if n == 0 || m == 0 {
                    return 0;
                }
                let result = store.rename_table(name(t, n), name(t, m));
                match self.named.renamed(n, m) {
                    Ok(wrote) => {
                        result.unwrap();
                        if !wrote {
                            return 0;
                        }
                        self.history
                            .publish(&BTreeSet::from([Written::Name(n), Written::Name(m)]));
                        RENAME_LEN
                    }
                    Err(failed) => {
                        assert_eq!(result.as_ref().map_err(Failed::of), Err(failed));
                        0
                    }
                }
            }
            Op::TableBatch(changes) => self.table_batch(state, changes),
            Op::TxUse(s, n) => {
                let n = self.tx_table(*n);
                let handle = self.handles[n as usize];
                if let Some(Slot { tx, on, .. }) = self.slots[slot(s)].as_mut() {
                    match (n, handle) {
                        (0, _) => (*on, tx.on) = (None, 0),
                        (_, Some(table)) => (*on, tx.on) = (Some(table), table.id()),
                        (_, None) => {}
                    }
                }
                0
            }
            Op::Begin(s) => {
                self.abort(slot(s));
                let start = self.history.begin();
                let mut views = self.named.keys.clone();
                views.insert(0, state.clone());
                let on = match self.current {
                    0 => None,
                    n => self.handles[n as usize],
                };
                let tx = Tx {
                    start,
                    views,
                    writes: BTreeMap::new(),
                    reads: Reads::default(),
                    on: on.map_or(0, |table| table.id()),
                };
                self.slots[slot(s)] = Some(Slot {
                    real: store.transaction(),
                    tx,
                    on,
                });
                0
            }
            Op::Abort(s) => {
                self.abort(slot(s));
                0
            }
            Op::Commit(s) => {
                let Some(Slot { real, tx, .. }) = self.slots[slot(s)].take() else {
                    return 0;
                };
                let outcome = self.outcome(&tx, &self.named, &BTreeSet::new());
                let result = real.commit();
                let bytes = match outcome {
                    Ok(()) => {
                        result.unwrap();
                        self.publish(state, &tx.changes())
                    }
                    Err(failed) => {
                        assert_eq!(result.as_ref().map_err(Failed::of), Err(failed));
                        0
                    }
                };
                self.history.end(tx.start);
                bytes
            }
            Op::Pop(first) => {
                let got = if *first {
                    store.pop_first()
                } else {
                    store.pop_last()
                };
                let popped = if *first {
                    state.first_key_value()
                } else {
                    state.last_key_value()
                }
                .map(|(k, v)| (*k, v.clone()));
                assert_eq!(got.unwrap().map(|item| read(t, Ok(item))), popped);
                match popped {
                    Some((k, _)) => self.publish(state, &[(0, (k, None))]),
                    None => 0,
                }
            }
            Op::Retain(lo, hi, mask) => {
                let range = within(*lo, *hi);
                store
                    .retain_in(key(t, range.start)..key(t, range.end), |key, _| {
                        mask & (1 << key.as_bytes()[1]) != 0
                    })
                    .unwrap();
                self.retained(state, 0, range, *mask)
            }
            Op::Mixed(joined) => self.mixed(state, joined),
            Op::Checkpoint => {
                match store.checkpoint().unwrap() {
                    Checkpointed::Written(_) => self.history.checkpointed(),
                    Checkpointed::GaveUp => {}
                    Checkpointed::Off => panic!("checkpoints are off"),
                }
                0
            }
            op => {
                let keys = written(state, &changes(op));
                let bytes = run(store, t, state, op, self.compression);
                self.history.publish(&keys);
                bytes
            }
        }
    }

    /// The name `i` picks among those the thread holds a handle to that
    /// `named` still gives that handle's table, or `i % TABLES` if none.
    fn held(&self, named: &Named, i: u8) -> u8 {
        let held: Vec<u8> = (1..TABLES)
            .filter(|&n| match (self.handles[n as usize], named.ids.get(&n)) {
                (Some(table), Some(&id)) => table.id() == id,
                _ => false,
            })
            .collect();
        match held.len() {
            0 => i % TABLES,
            len => held[i as usize % len],
        }
    }

    /// The table `i` picks among table 0 and those the thread holds a
    /// handle to.
    fn tx_table(&self, i: u8) -> u8 {
        let held: Vec<u8> = (0..TABLES)
            .filter(|&n| n == 0 || self.handles[n as usize].is_some())
            .collect();
        held[i as usize % held.len()]
    }

    /// Opens the thread's name `n` through `Store::table`, which creates
    /// it if it is missing, and keeps the handle.
    fn open(&mut self, n: u8) -> u64 {
        let table = self.store.table(name(self.t, n)).unwrap();
        self.handles[n as usize] = Some(table);
        if let Some(&id) = self.named.ids.get(&n) {
            assert_eq!(table.id(), id, "name {n}");
            return 0;
        }
        let id = table.id();
        self.named.handed(id);
        self.named.created(n, id);
        self.named.counted = true;
        self.history
            .publish(&BTreeSet::from([Written::Name(n), Written::Counter]));
        CREATE_LEN
    }

    /// Runs a key operation `op` on the named table `table`, which may be
    /// dropped: then its reads are empty and its writes `NoSuchTable`.
    fn run_in(&mut self, state: &mut State, table: Table<'s, F>, op: &Op) -> u64 {
        let (t, id) = (self.t, table.id());
        let live = self.named.has(id);
        let keys = self.named.keys.get(&id).cloned().unwrap_or_default();
        let wrote = |result: Result<(), Error>| match live {
            true => {
                result.unwrap();
                true
            }
            false => {
                assert!(matches!(result, Err(Error::NoSuchTable)), "{result:?}");
                false
            }
        };
        let in_table = |changes: &[Change]| -> Vec<(u32, Change)> {
            changes.iter().map(|change| (id, change.clone())).collect()
        };
        match op {
            Op::Get(k) => {
                let got = table.get(&key(t, *k)).unwrap();
                assert_eq!(
                    got.as_ref().map(Value::as_bytes),
                    keys.get(&(k % KEY_SPACE)).map(Vec::as_slice),
                    "thread {t}, table {id}, key {}",
                    k % KEY_SPACE
                );
                0
            }
            Op::Range(lo, hi, back) => {
                let range = within(*lo, *hi);
                let iter = table.range(key(t, range.start)..key(t, range.end));
                let got: Vec<_> = if *back {
                    iter.rev().map(|item| read(t, item)).collect()
                } else {
                    iter.map(|item| read(t, item)).collect()
                };
                let mut expected: Vec<_> =
                    keys.range(range).map(|(k, v)| (*k, v.clone())).collect();
                if *back {
                    expected.reverse();
                }
                assert_eq!(got, expected, "thread {t}, table {id}, {op:?}");
                0
            }
            Op::Set(k, v) => match wrote(table.set(key(t, *k), value(v))) {
                true => self.publish(state, &in_table(&[(*k, Some(v.clone()))])),
                false => 0,
            },
            Op::Delete(k) => match wrote(table.delete(key(t, *k))) {
                true => self.publish(state, &in_table(&[(*k, None)])),
                false => 0,
            },
            Op::Batch(changes) => {
                let mut batch = Batch::new();
                for (k, v) in changes {
                    match v {
                        Some(v) => batch.set_in(&table, key(t, *k), value(v)),
                        None => batch.delete_in(&table, key(t, *k)),
                    };
                }
                let result = self.store.write(batch);
                if changes.is_empty() {
                    result.unwrap();
                    return 0;
                }
                match wrote(result) {
                    true => self.publish(state, &in_table(changes)),
                    false => 0,
                }
            }
            Op::Pop(first) => {
                let got = if *first {
                    table.pop_first()
                } else {
                    table.pop_last()
                };
                if !live {
                    assert!(matches!(got, Err(Error::NoSuchTable)), "{got:?}");
                    return 0;
                }
                let popped = if *first {
                    keys.first_key_value()
                } else {
                    keys.last_key_value()
                }
                .map(|(k, v)| (*k, v.clone()));
                assert_eq!(got.unwrap().map(|item| read(t, Ok(item))), popped);
                match popped {
                    Some((k, _)) => self.publish(state, &[(id, (k, None))]),
                    None => 0,
                }
            }
            Op::Retain(lo, hi, mask) => {
                let range = within(*lo, *hi);
                let result = table.retain_in(key(t, range.start)..key(t, range.end), |key, _| {
                    mask & (1 << key.as_bytes()[1]) != 0
                });
                match wrote(result) {
                    true => self.retained(state, id, range, *mask),
                    false => 0,
                }
            }
            _ => unreachable!("not a key operation"),
        }
    }

    /// Applies a `retain_in` of `range` of table `id`, keeping the keys
    /// whose bit is set in `mask`, in batches as the store commits them.
    fn retained(
        &mut self,
        state: &mut State,
        id: u32,
        range: std::ops::Range<u8>,
        mask: u8,
    ) -> u64 {
        let keys: Vec<u8> = self
            .named
            .of(state, id)
            .expect("a live table")
            .range(range)
            .map(|(k, _)| *k)
            .collect();
        let mut bytes = 0;
        for batch in keys.chunks(RETAIN_BATCH) {
            let start = self.history.begin();
            let removed: Vec<(u32, Change)> = batch
                .iter()
                .filter(|k| mask & (1 << **k) == 0)
                .map(|k| (id, (*k, None)))
                .collect();
            bytes += self.publish(state, &removed);
            self.history.end(start);
        }
        bytes
    }

    /// A batch across table 0 and the tables the thread holds handles to,
    /// which fails whole with `NoSuchTable` if one of them is dropped.
    fn table_batch(&mut self, state: &mut State, changes: &[(u8, Change)]) -> u64 {
        let t = self.t;
        let mut batch = Batch::new();
        let mut ops = Vec::new();
        for (n, (k, v)) in changes {
            let table = match n % TABLES {
                0 => None,
                n => match self.handles[n as usize] {
                    Some(table) => Some(table),
                    None => continue,
                },
            };
            match (&table, v) {
                (None, Some(v)) => batch.set(key(t, *k), value(v)),
                (None, None) => batch.delete(key(t, *k)),
                (Some(table), Some(v)) => batch.set_in(table, key(t, *k), value(v)),
                (Some(table), None) => batch.delete_in(table, key(t, *k)),
            };
            ops.push((table.map_or(0, |table| table.id()), (*k, v.clone())));
        }
        let result = self.store.write(batch);
        if ops.iter().all(|(id, _)| self.named.has(*id)) {
            result.unwrap();
            self.publish(state, &ops)
        } else {
            assert!(matches!(result, Err(Error::NoSuchTable)), "{result:?}");
            0
        }
    }

    fn abort(&mut self, slot: usize) {
        if let Some(Slot { tx, .. }) = self.slots[slot].take() {
            self.history.end(tx.start);
        }
    }

    /// How `tx` commits, with `named` as the catalog has it and `group`
    /// what its group wrote before it: `NoSuchTable` if it writes a table
    /// that is gone, checked before a conflict.
    fn outcome(&self, tx: &Tx, named: &Named, group: &BTreeSet<Written>) -> Result<(), Failed> {
        if tx.writes.is_empty() {
            return Ok(());
        }
        if tx.writes.keys().any(|(id, _)| !named.has(*id)) {
            return Err(Failed::NoSuchTable);
        }
        if self.history.conflicts(tx.start, &tx.reads, group) {
            return Err(Failed::Conflict);
        }
        Ok(())
    }

    /// Applies a group's `changes` to the tables and the history, returning
    /// the bytes of log they take.
    fn publish(&mut self, state: &mut State, changes: &[(u32, Change)]) -> u64 {
        let mut append = Append::default();
        let mut keys = BTreeSet::new();
        apply_changes(
            state,
            &mut self.named,
            changes,
            self.compression,
            &mut append,
            &mut keys,
        );
        self.history.publish(&keys);
        append.len()
    }

    fn mixed(&mut self, state: &mut State, joined: &[Joined]) -> u64 {
        let (store, t, compression) = (self.store, self.t, self.compression);
        let mut writes = Vec::new();
        let mut expected = Vec::new();
        let mut ended = Vec::new();
        let mut group = BTreeSet::new();
        let mut append = Append::default();
        let mut after = state.clone();
        let mut named = self.named.clone();
        let mut placeholders = FRESH..;
        let name_key = |n: u8| Key::try_from(&name(t, n)[..]).unwrap();
        for joined in joined {
            match joined {
                Joined::Changes(c) => {
                    writes.push(Write::Batch(batch(t, c).ops).compress(compression));
                    expected.push(Got::Wrote);
                    let c: Vec<_> = c.iter().map(|change| (0, change.clone())).collect();
                    apply_changes(
                        &mut after,
                        &mut named,
                        &c,
                        compression,
                        &mut append,
                        &mut group,
                    );
                }
                Joined::Pop(first) => {
                    writes.push(Write::Pop {
                        table: 0,
                        first: *first,
                    });
                    let popped = if *first {
                        after.first_key_value()
                    } else {
                        after.last_key_value()
                    }
                    .map(|(k, v)| (*k, v.clone()));
                    if let Some((k, _)) = &popped {
                        let c = [(0, (*k, None))];
                        apply_changes(
                            &mut after,
                            &mut named,
                            &c,
                            compression,
                            &mut append,
                            &mut group,
                        );
                    }
                    expected.push(Got::Popped(popped));
                }
                Joined::Commit(s) => {
                    let Some(Slot { real, tx, .. }) = self.slots[*s as usize % SLOTS].take() else {
                        continue;
                    };
                    let (write, registered) = real.into_write();
                    ended.push((registered, tx.start));
                    let Some(write) = write else {
                        continue;
                    };
                    writes.push(write.compress(compression));
                    match self.outcome(&tx, &named, &group) {
                        Ok(()) => {
                            expected.push(Got::Wrote);
                            let c = tx.changes();
                            apply_changes(
                                &mut after,
                                &mut named,
                                &c,
                                compression,
                                &mut append,
                                &mut group,
                            );
                        }
                        Err(failed) => expected.push(Got::Failed(failed)),
                    }
                }
                Joined::Create(n) => {
                    let n = n % TABLES;
                    if n == 0 {
                        continue;
                    }
                    writes.push(Write::Create { name: name_key(n) });
                    let id = match named.ids.get(&n) {
                        Some(&id) => id,
                        None => {
                            let id = placeholders.next().unwrap();
                            named.created(n, id);
                            named.counted = true;
                            append.record(id_len(1) + KEY_LEN + 4);
                            append.record(id_len(2) + NEXT_ID_LEN + 4);
                            group.extend([Written::Name(n), Written::Counter]);
                            id
                        }
                    };
                    expected.push(Got::Created(id));
                }
                Joined::Drop(n) => {
                    let n = self.held(&named, *n);
                    if n == 0 {
                        continue;
                    }
                    writes.push(Write::Drop { name: name_key(n) });
                    if let Some(id) = named.dropped(n) {
                        append.record(id_len(1) + KEY_LEN);
                        group.extend([Written::Name(n), Written::Drop(id)]);
                    }
                    expected.push(Got::Dropped);
                }
                Joined::Rename(n, m) => {
                    let (n, m) = (n % TABLES, m % TABLES);
                    if n == 0 || m == 0 {
                        continue;
                    }
                    writes.push(Write::Rename {
                        from: name_key(n),
                        to: name_key(m),
                    });
                    match named.renamed(n, m) {
                        Ok(wrote) => {
                            if wrote {
                                append.record(id_len(1) + KEY_LEN);
                                append.record(id_len(1) + KEY_LEN + 4);
                                group.extend([Written::Name(n), Written::Name(m)]);
                            }
                            expected.push(Got::Wrote);
                        }
                        Err(failed) => expected.push(Got::Failed(failed)),
                    }
                }
            }
        }
        let mut fresh = BTreeMap::new();
        if !writes.is_empty() {
            let results = store.commit(&writes);
            let got: Vec<_> = results
                .into_iter()
                .map(|result| match result {
                    Ok(done) => match done.did {
                        Did::Popped(popped) => Got::Popped(popped.map(|item| read(t, Ok(item)))),
                        Did::Wrote => Got::Wrote,
                        Did::Created(id) => Got::Created(id),
                        Did::Dropped(_) => Got::Dropped,
                    },
                    Err(err) => Got::Failed(Failed::of(&err)),
                })
                .collect();
            for (expected, got) in expected.iter_mut().zip(&got) {
                if let (Got::Created(placeholder), Got::Created(id)) = (&mut *expected, got)
                    && *placeholder >= FRESH
                {
                    *placeholder = *fresh.entry(*placeholder).or_insert(*id);
                }
            }
            assert_eq!(got, expected, "thread {t}, {joined:?}");
        }
        named.resolve(&fresh);
        *state = after;
        self.named = named;
        let group = group.into_iter().map(|w| w.resolved(&fresh)).collect();
        self.history.publish(&group);
        for (registered, start) in ended {
            drop(registered);
            self.history.end(start);
        }
        append.len()
    }
}

/// Runs a transaction's read or write on `real`, its view of the table
/// `tx` reaches, and on `tx`, checking what it reads.
fn tx_step<F: Fs>(real: &mut TxTable<'_, '_, F>, tx: &mut Tx, t: u8, op: &Op) {
    match op {
        Op::TxGet(_, k) => {
            let k = k % KEY_SPACE;
            let got = real.get(&key(t, k)).unwrap();
            let on = tx.on;
            assert_eq!(
                got.as_ref().map(Value::as_bytes),
                tx.view().get(&k).map(Vec::as_slice),
                "a transaction of thread {t}, table {on}, key {k}"
            );
            if !tx.writes.contains_key(&(tx.on, k)) {
                tx.read([k]);
            }
        }
        Op::TxSet(_, k, v) => {
            real.set(key(t, *k), value(v));
            tx.write(k % KEY_SPACE, Some(v.clone()));
        }
        Op::TxDelete(_, k) => {
            real.delete(key(t, *k));
            tx.write(k % KEY_SPACE, None);
        }
        Op::TxRange(_, lo, hi, back, take) => {
            let range = within(*lo, *hi);
            let iter = real.range(key(t, range.start)..key(t, range.end));
            let take = *take as usize;
            let got: Vec<_> = if *back {
                iter.rev().take(take).map(|item| read(t, item)).collect()
            } else {
                iter.take(take).map(|item| read(t, item)).collect()
            };
            let mut all: Vec<_> = tx
                .view()
                .range(range.clone())
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            if *back {
                all.reverse();
            }
            let expected: Vec<_> = all.iter().take(take).cloned().collect();
            assert_eq!(got, expected, "a transaction of thread {t}, {op:?}");
            tx.read(read_extent(range, *back, take, &expected));
        }
        Op::TxPop(_, first) => {
            let got = if *first {
                real.pop_first()
            } else {
                real.pop_last()
            };
            let popped = if *first {
                tx.view().first_key_value()
            } else {
                tx.view().last_key_value()
            }
            .map(|(k, v)| (*k, v.clone()));
            match &popped {
                Some((k, _)) if *first => tx.read(0..=*k),
                Some((k, _)) => tx.read(*k..KEY_SPACE),
                None => tx.read(0..KEY_SPACE),
            }
            assert_eq!(got.unwrap().map(|item| read(t, Ok(item))), popped);
            if let Some((k, _)) = popped {
                tx.write(k, None);
            }
        }
        Op::TxRetain(_, lo, hi, mask) => {
            let range = within(*lo, *hi);
            real.retain_in(key(t, range.start)..key(t, range.end), |key, _| {
                mask & (1 << key.as_bytes()[1]) != 0
            })
            .unwrap();
            let removed: Vec<u8> = tx
                .view()
                .range(range.clone())
                .map(|(k, _)| *k)
                .filter(|k| mask & (1 << k) == 0)
                .collect();
            tx.read(range);
            for k in removed {
                tx.write(k, None);
            }
        }
        Op::TxExtract(_, lo, hi, mask, take) => {
            let range = within(*lo, *hi);
            let take = *take as usize;
            let got: Vec<_> = real
                .extract_from_if(key(t, range.start)..key(t, range.end), |key, _| {
                    mask & (1 << key.as_bytes()[1]) != 0
                })
                .take(take)
                .map(|item| read(t, item))
                .collect();
            let expected: Vec<_> = tx
                .view()
                .range(range.clone())
                .filter(|(k, _)| mask & (1 << **k) != 0)
                .take(take)
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            assert_eq!(got, expected, "a transaction of thread {t}, {op:?}");
            tx.read(read_extent(range, false, take, &expected));
            for (k, _) in expected {
                tx.write(k, None);
            }
        }
        _ => unreachable!("not a transaction's read or write"),
    }
}

/// The keys an iterator over `range` read, from the back if `back`, when
/// dropped after it yielded `got` of at most `take`: up to the last it
/// yielded, or all of them once it ran out.
fn read_extent(
    range: std::ops::Range<u8>,
    back: bool,
    take: usize,
    got: &[(u8, Vec<u8>)],
) -> std::ops::Range<u8> {
    match got.last() {
        _ if take == 0 => 0..0,
        Some((k, _)) if got.len() == take && back => *k..range.end,
        Some((k, _)) if got.len() == take => range.start..k + 1,
        _ => range,
    }
}

/// Checks that each of thread `t`'s names `named` holds reaches its
/// table, which holds its keys, and that no other of its names does.
pub fn check_named<F: Fs>(store: &Store<F>, t: u8, named: &Named) {
    let names: Vec<Vec<u8>> = store
        .table_names()
        .iter()
        .map(|name| name.as_bytes().to_vec())
        .filter(|name| name[0] == t)
        .collect();
    let expected: Vec<Vec<u8>> = named.ids.keys().map(|n| name(t, *n).to_vec()).collect();
    assert_eq!(names, expected, "thread {t}'s names");
    for (n, id) in &named.ids {
        let table = store.table(name(t, *n)).unwrap();
        assert_eq!(table.id(), *id, "thread {t}, name {n}");
        let keys = &named.keys[id];
        check_snapshot(&table.snapshot(), t, keys);
        assert_eq!(table.len(), keys.len() as u64, "thread {t}, name {n}");
    }
}

/// One thread's operations against a store of its own, which it reopens
/// at each `Reopen`, dropping its transactions. Without automatic
/// compaction, the log must be exactly as long as the writes that reached
/// it; with it, at least as long as the live records. Each transaction's
/// reads, and whether its commit conflicts, are checked against what the
/// map predicts, with the store's history `cap` bytes.
pub struct Model<F: Fs + Clone> {
    fs: F,
    dir: std::path::PathBuf,
    options: Options,
    state: State,
    named: Named,
    log_len: u64,
    snapshots: Vec<(Snapshot<F>, State)>,
    /// Snapshots of the store open now, with the named tables as they
    /// were, by id.
    named_snapshots: Vec<(Snapshot<F>, BTreeMap<u32, State>)>,
    /// What the thread wrote since the last checkpoint, kept across a
    /// reopen, which goes on from that checkpoint.
    since_checkpoint: Option<BTreeSet<Written>>,
}

impl<F: Fs + Clone> Model<F> {
    /// Runs `ops`, checking after each, then reopens the store and checks
    /// every key.
    pub fn run(fs: F, dir: &Path, options: Options, cap: usize, ops: &[Op]) {
        let mut model = Model {
            fs,
            dir: dir.to_path_buf(),
            options,
            state: State::new(),
            named: Named::default(),
            log_len: 0,
            snapshots: Vec::new(),
            named_snapshots: Vec::new(),
            since_checkpoint: None,
        };
        let mut rest = ops;
        loop {
            let store = model.open();
            store.set_history_cap(cap);
            let mut thread = Thread::new(&store, 0, cap);
            thread.named = std::mem::take(&mut model.named);
            // Open publishes the log's end, so a checkpoint after it passes
            // the copies of Deletes carried before it.
            thread.history.since_checkpoint = model.since_checkpoint.take();
            let reopen = rest.iter().position(|op| matches!(op, Op::Reopen));
            let (now, later) = rest.split_at(reopen.unwrap_or(rest.len()));
            for op in now {
                model.step(&store, &mut thread, op);
            }
            model.named = std::mem::take(&mut thread.named);
            model.since_checkpoint = thread.history.since_checkpoint.take();
            drop(thread);
            model.named_snapshots.clear();
            // Before a reopen recounts the dead bytes, so the counts kept
            // as the store ran are checked too.
            store.verify().unwrap();
            drop(store);
            if later.is_empty() {
                break;
            }
            rest = &later[1..];
            let store = model.open();
            model.check(&store, &model.named);
        }
        let store = model.open();
        check(&store, 0, &model.state);
        check_named(&store, 0, &model.named);
        store.verify().unwrap();
    }

    fn open(&self) -> Store<F> {
        Store::open_in(self.fs.clone(), &self.dir, self.options).unwrap()
    }

    /// Runs `op` and checks the log's length, the count of live keys and
    /// every snapshot kept.
    fn step(&mut self, store: &Store<F>, thread: &mut Thread<'_, F>, op: &Op) {
        if let Op::Snapshot = op {
            take(&mut self.snapshots, store, &self.state);
            self.named_snapshots
                .push((store.snapshot(), thread.named.keys.clone()));
            if self.named_snapshots.len() > SNAPSHOTS {
                self.named_snapshots.remove(0);
            }
        } else {
            let wrote = thread.run(&mut self.state, op);
            let compression = self.options.compression;
            self.log_len = match op {
                Op::Compact => {
                    live_len(&self.state, compression)
                        + named_live_len(&thread.named, compression)
                        + thread.history.carried(&self.state, &thread.named)
                }
                _ => self.log_len + wrote,
            };
        }
        self.check(store, &thread.named);
        for (snapshot, tables) in &self.named_snapshots {
            for (&id, state) in tables {
                let view = snapshot.table(&store.table_with_id(id));
                check_snapshot(&view, 0, state);
                assert_eq!(view.len(), state.len() as u64, "a snapshot of table {id}");
            }
        }
    }

    fn check(&self, store: &Store<F>, named: &Named) {
        let on_disk = self.on_disk();
        let live = live_len(&self.state, self.options.compression);
        if self.options.auto_compact.is_some() {
            assert!(on_disk >= live, "{on_disk} bytes of log");
        } else {
            assert_eq!(on_disk, self.log_len);
        }
        assert_eq!(store.len(), self.state.len() as u64);
        let ends = |state: &State| {
            let pair = |(k, v): (&u8, &Vec<u8>)| (*k, v.clone());
            (
                state.first_key_value().map(pair),
                state.last_key_value().map(pair),
            )
        };
        let got = |first: Result<Option<(Key, Value)>, Error>, last| {
            let first: Option<(u8, Vec<u8>)> = first.unwrap().map(|item| read(0, Ok(item)));
            (first, last)
        };
        let last = store.last().unwrap().map(|item| read(0, Ok(item)));
        assert_eq!(got(store.first(), last), ends(&self.state));
        check_named(store, 0, named);
        for (snapshot, state) in &self.snapshots {
            check_snapshot(snapshot, 0, state);
            assert_eq!(snapshot.len(), state.len() as u64);
            let last = snapshot.last().unwrap().map(|item| read(0, Ok(item)));
            assert_eq!(got(snapshot.first(), last), ends(state));
        }
    }

    /// Bytes of record across the log's segment files.
    fn on_disk(&self) -> u64 {
        self.fs
            .list(&self.dir)
            .unwrap()
            .into_iter()
            .filter(|name| parse_log_name(name).is_some())
            .map(|name| {
                let file = self.fs.open_existing(&self.dir.join(name)).unwrap();
                file.size().unwrap() - FILE_HEADER_LEN
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    //! Every `set` and `delete` fsyncs on the real disk (about 5 ms on
    //! macOS), so the default case count is small. For a longer run:
    //! `PROPTEST_CASES=2000 cargo test model::`.

    use std::thread;

    use proptest::prelude::*;

    use super::*;
    use crate::fs::OsFs;

    fn random() -> BoxedStrategy<Vec<u8>> {
        prop::collection::vec(any::<u8>(), 1..64).boxed()
    }

    /// Random bytes, which LZ4 cannot shrink, or a run of one byte, which
    /// it can from 17 bytes.
    fn compressible() -> BoxedStrategy<Vec<u8>> {
        prop_oneof![
            random(),
            (any::<u8>(), 1..64usize).prop_map(|(b, n)| vec![b; n]),
        ]
        .boxed()
    }

    fn changes(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Vec<Change>> {
        prop::collection::vec((0..KEY_SPACE / 2, prop::option::of(value())), 0..6)
    }

    /// Keys from half the key space, so they collide more.
    fn op_of(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => plain_op(value),
            2 => tx_op(value),
            1 => whole_op(value),
        ]
    }

    /// Transactions' operations on a thread's own keys.
    fn tx_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        let key = 0..KEY_SPACE / 2;
        let slot = 0..SLOTS as u8;
        let range = (0..KEY_SPACE, 0..KEY_SPACE);
        prop_oneof![
            3 => slot.clone().prop_map(Op::Begin),
            1 => (slot.clone(), 0..TABLES).prop_map(|(s, n)| Op::TxUse(s, n)),
            3 => (slot.clone(), key.clone()).prop_map(|(s, k)| Op::TxGet(s, k)),
            2 => (slot.clone(), range.clone(), any::<bool>(), 0..4u8)
                .prop_map(|(s, (lo, hi), back, take)| Op::TxRange(s, lo, hi, back, take)),
            3 => (slot.clone(), key.clone(), value()).prop_map(|(s, k, v)| Op::TxSet(s, k, v)),
            2 => (slot.clone(), key).prop_map(|(s, k)| Op::TxDelete(s, k)),
            1 => (slot.clone(), range.clone(), any::<u8>())
                .prop_map(|(s, (lo, hi), mask)| Op::TxRetain(s, lo, hi, mask)),
            1 => (slot.clone(), range.clone(), any::<u8>(), 0..4u8)
                .prop_map(|(s, (lo, hi), mask, take)| Op::TxExtract(s, lo, hi, mask, take)),
            3 => slot.clone().prop_map(Op::Commit),
            1 => slot.clone().prop_map(Op::Abort),
            1 => (range, any::<u8>()).prop_map(|((lo, hi), mask)| Op::Retain(lo, hi, mask)),
            1 => prop::collection::vec(
                prop_oneof![
                    changes(value).prop_map(Joined::Changes),
                    slot.prop_map(Joined::Commit),
                    joined_table(),
                ],
                1..4,
            )
            .prop_map(Op::Mixed),
        ]
    }

    /// Operations that reach past a thread's own keys, so only for a
    /// store of one thread.
    fn whole_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        let slot = 0..SLOTS as u8;
        prop_oneof![
            (slot.clone(), any::<bool>()).prop_map(|(s, first)| Op::TxPop(s, first)),
            any::<bool>().prop_map(Op::Pop),
            prop::collection::vec(
                prop_oneof![
                    changes(value).prop_map(Joined::Changes),
                    slot.prop_map(Joined::Commit),
                    any::<bool>().prop_map(Joined::Pop),
                    joined_table(),
                ],
                1..4,
            )
            .prop_map(Op::Mixed),
        ]
    }

    /// The operations a thread of several runs.
    fn thread_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => plain_op(value),
            2 => tx_op(value),
        ]
    }

    /// A thread's operations on its named tables.
    fn table_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        let table = 0..TABLES;
        let change = (0..KEY_SPACE / 2, prop::option::of(value()));
        prop_oneof![
            3 => table.clone().prop_map(Op::Use),
            1 => table.clone().prop_map(Op::CreateTable),
            1 => table.clone().prop_map(Op::DropTable),
            1 => (table.clone(), table.clone()).prop_map(|(n, m)| Op::RenameTable(n, m)),
            1 => prop::collection::vec((table, change), 0..6).prop_map(Op::TableBatch),
        ]
    }

    /// Catalog changes in a group.
    fn joined_table() -> impl Strategy<Value = Joined> {
        let table = 0..TABLES;
        prop_oneof![
            table.clone().prop_map(Joined::Create),
            table.clone().prop_map(Joined::Drop),
            (table.clone(), table).prop_map(|(n, m)| Joined::Rename(n, m)),
        ]
    }

    fn plain_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        let key = 0..KEY_SPACE / 2;
        prop_oneof![
            2 => table_op(value),
            4 => (key.clone(), value()).prop_map(|(k, v)| Op::Set(k, v)),
            3 => key.clone().prop_map(Op::Get),
            2 => key.prop_map(Op::Delete),
            1 => Just(Op::Reopen),
            1 => Just(Op::Compact),
            1 => Just(Op::Checkpoint),
            2 => changes(value).prop_map(Op::Batch),
            1 => prop::collection::vec(changes(value), 1..4).prop_map(Op::Group),
            1 => Just(Op::Snapshot),
            1 => (0..KEY_SPACE, 0..KEY_SPACE, any::<bool>()).prop_map(|(lo, hi, back)| Op::Range(lo, hi, back)),
        ]
    }

    /// A transaction on a named table that reads it, runs other
    /// operations, writes a table, and commits after a drop: on its own,
    /// or in a group with the commit. Random operations alone almost never
    /// line these up.
    fn drop_template(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Vec<Op>> {
        let slot = 0..SLOTS as u8;
        let key = 0..KEY_SPACE / 2;
        (
            (1..TABLES, slot, key.clone(), key),
            prop::collection::vec(op_of(value), 0..6),
            (any::<u8>(), value(), any::<u8>(), any::<bool>()),
        )
            .prop_map(|((n, s, k, j), middle, (table, v, dropped, grouped))| {
                let mut ops = vec![Op::Use(n), Op::Begin(s), Op::TxGet(s, k)];
                ops.extend(middle);
                ops.extend([Op::TxUse(s, table), Op::TxSet(s, j, v)]);
                ops.push(match grouped {
                    true => Op::Mixed(vec![Joined::Drop(dropped), Joined::Commit(s)]),
                    false => Op::DropTable(dropped),
                });
                ops.push(Op::Commit(s));
                ops
            })
    }

    /// Up to `len` operations, each now and then a [`drop_template`].
    fn ops_of(
        value: fn() -> BoxedStrategy<Vec<u8>>,
        len: std::ops::Range<usize>,
    ) -> impl Strategy<Value = Vec<Op>> {
        let one = prop_oneof![
            TEMPLATE_ODDS => op_of(value).prop_map(|op| vec![op]),
            1 => drop_template(value),
        ];
        prop::collection::vec(one, len).prop_map(|ops| ops.concat())
    }

    /// One element in this many of [`ops_of`] is a template plus one.
    const TEMPLATE_ODDS: u32 = 99;

    const CAP: usize = 16 << 20;

    /// Each file of the store `ops` leave, by name.
    fn files(fs: &crate::mem_fs::MemFs) -> Vec<(String, Option<Vec<u8>>)> {
        let dir = Path::new("/db");
        let mut names = fs.list(dir).unwrap();
        names.sort();
        names
            .into_iter()
            .map(|name| {
                let bytes = fs.read(&dir.join(&name));
                (name, bytes)
            })
            .collect()
    }

    fn matches_a_map(options: Options, ops: &[Op]) {
        let tmp = tempfile::tempdir().unwrap();
        Model::run(OsFs, tmp.path(), options, CAP, ops);
    }

    /// The cases an earlier model test shrank failures to, before its
    /// strategies changed and their seeds stopped reproducing them. Only
    /// the values' lengths are kept: their bytes change no segment's size.
    #[test]
    fn the_store_matches_a_map_in_cases_once_shrunk_to() {
        let cases: [(bool, Vec<Op>); 2] = [
            (false, vec![Op::Delete(0)]),
            (
                true,
                vec![
                    Op::Set(0, vec![7; 1]),
                    Op::Set(0, vec![7; 57]),
                    Op::Batch(vec![(3, Some(vec![7; 9]))]),
                    Op::Set(1, vec![7; 49]),
                    Op::Batch(vec![
                        (3, Some(vec![7; 61])),
                        (0, Some(vec![7; 14])),
                        (3, None),
                        (2, Some(vec![7; 30])),
                    ]),
                ],
            ),
        ];
        for (auto, ops) in cases {
            matches_a_map(options(auto), &ops);
        }
    }

    /// A group's drop before a commit to the table it drops, and a drop
    /// after a transaction read the table, which random cases rarely reach.
    #[test]
    fn the_model_predicts_drops_in_a_group_and_in_the_history() {
        let cases = [
            vec![
                Op::Use(1),
                Op::Set(0, vec![7; 3]),
                Op::Begin(0),
                Op::TxUse(0, 1),
                Op::TxSet(0, 1, vec![7; 4]),
                Op::Mixed(vec![Joined::Drop(1), Joined::Commit(0)]),
            ],
            vec![
                Op::Use(1),
                Op::Set(0, vec![7; 3]),
                Op::Begin(0),
                Op::TxUse(0, 1),
                Op::TxGet(0, 0),
                Op::TxUse(0, 0),
                Op::TxSet(0, 0, vec![7; 4]),
                Op::DropTable(1),
                Op::Commit(0),
            ],
        ];
        for ops in cases {
            let fs = crate::mem_fs::MemFs::new();
            Model::run(fs, Path::new("/db"), options(false), CAP, &ops);
        }
    }

    /// Counts, in `cases` sequences of `strategy` from a fixed seed, those
    /// where (A) a transaction reads a table, the table is dropped, and the
    /// transaction then commits with writes, and those with (B) a group
    /// that drops a table and then commits a transaction that wrote it.
    /// It follows the model's rules for names, handles and picks without
    /// running a store. A TxRetain, TxExtract or TxPop counts as a read
    /// only, so a commit whose only writes come from them is missed.
    fn drop_reach(strategy: impl Strategy<Value = Vec<Op>>, cases: u32) -> (u32, u32) {
        use proptest::strategy::ValueTree;
        use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};

        #[derive(Default)]
        struct Tx {
            on: u32,
            read: BTreeSet<u32>,
            wrote: bool,
            wrote_in: BTreeSet<u32>,
            read_dropped: bool,
        }
        #[derive(Default)]
        struct Reach {
            names: BTreeMap<u8, u32>,
            next: u32,
            handles: [Option<u32>; TABLES as usize],
            current: u8,
            slots: [Option<Tx>; SLOTS],
            a: bool,
            b: bool,
        }
        impl Reach {
            fn open(&mut self, n: u8) {
                let next = &mut self.next;
                let id = *self.names.entry(n).or_insert_with(|| {
                    *next += 1;
                    *next - 1
                });
                self.handles[n as usize] = Some(id);
            }
            fn create(&mut self, n: u8) {
                if !self.names.contains_key(&n) {
                    self.names.insert(n, self.next);
                    self.next += 1;
                }
            }
            fn held(&self, i: u8) -> u8 {
                let held: Vec<u8> = (1..TABLES)
                    .filter(|&n| {
                        self.handles[n as usize].is_some()
                            && self.handles[n as usize] == self.names.get(&n).copied()
                    })
                    .collect();
                match held.len() {
                    0 => i % TABLES,
                    len => held[i as usize % len],
                }
            }
            fn drop_name(&mut self, i: u8) -> Option<u32> {
                let id = match self.held(i) {
                    0 => None,
                    n => self.names.remove(&n),
                }?;
                for tx in self.slots.iter_mut().flatten() {
                    tx.read_dropped |= tx.read.contains(&id);
                }
                Some(id)
            }
            fn rename(&mut self, n: u8, m: u8) {
                let (n, m) = (n % TABLES, m % TABLES);
                if n != 0
                    && m != 0
                    && n != m
                    && !self.names.contains_key(&m)
                    && let Some(id) = self.names.remove(&n)
                {
                    self.names.insert(m, id);
                }
            }
            fn commit(&mut self, s: u8, group: &BTreeSet<u32>) {
                if let Some(tx) = self.slots[s as usize % SLOTS].take() {
                    self.a |= tx.read_dropped && tx.wrote;
                    self.b |= tx.wrote_in.iter().any(|id| group.contains(id));
                }
            }
            fn step(&mut self, op: &Op) {
                let slot = |s: &u8| *s as usize % SLOTS;
                match op {
                    Op::Use(n) => {
                        self.current = n % TABLES;
                        if self.current != 0 {
                            self.open(self.current);
                        }
                    }
                    Op::CreateTable(n) if n % TABLES != 0 => self.open(n % TABLES),
                    Op::DropTable(i) => {
                        self.drop_name(*i);
                    }
                    Op::RenameTable(n, m) => self.rename(*n, *m),
                    Op::Begin(s) => {
                        let on = match self.current {
                            0 => 0,
                            n => self.handles[n as usize].unwrap(),
                        };
                        self.slots[slot(s)] = Some(Tx {
                            on,
                            ..Tx::default()
                        });
                    }
                    Op::TxUse(s, i) => {
                        let held: Vec<u8> = (0..TABLES)
                            .filter(|&n| n == 0 || self.handles[n as usize].is_some())
                            .collect();
                        let n = held[*i as usize % held.len()];
                        let on = match n {
                            0 => 0,
                            n => self.handles[n as usize].unwrap(),
                        };
                        if let Some(tx) = self.slots[slot(s)].as_mut() {
                            tx.on = on;
                        }
                    }
                    Op::TxGet(s, ..)
                    | Op::TxRange(s, ..)
                    | Op::TxRetain(s, ..)
                    | Op::TxExtract(s, ..)
                    | Op::TxPop(s, ..) => {
                        if let Some(tx) = self.slots[slot(s)].as_mut() {
                            tx.read.insert(tx.on);
                        }
                    }
                    Op::TxSet(s, ..) | Op::TxDelete(s, ..) => {
                        if let Some(tx) = self.slots[slot(s)].as_mut() {
                            tx.wrote = true;
                            tx.wrote_in.insert(tx.on);
                        }
                    }
                    Op::Commit(s) => self.commit(*s, &BTreeSet::new()),
                    Op::Abort(s) => self.slots[slot(s)] = None,
                    Op::Reopen => {
                        (self.handles, self.current) = Default::default();
                        self.slots = Default::default();
                    }
                    Op::Mixed(joined) => {
                        let mut group = BTreeSet::new();
                        for joined in joined {
                            match joined {
                                Joined::Create(n) if n % TABLES != 0 => self.create(n % TABLES),
                                Joined::Drop(i) => group.extend(self.drop_name(*i)),
                                Joined::Rename(n, m) => self.rename(*n, *m),
                                Joined::Commit(s) => self.commit(*s, &group),
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        let seed = TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]);
        let mut runner = TestRunner::new_with_rng(Config::default(), seed);
        let (mut a, mut b) = (0, 0);
        for _ in 0..cases {
            let ops = strategy.new_tree(&mut runner).unwrap().current();
            let mut reach = Reach {
                next: 3,
                ..Reach::default()
            };
            for op in &ops {
                reach.step(op);
            }
            a += u32::from(reach.a);
            b += u32::from(reach.b);
        }
        (a, b)
    }

    /// Prints how often the model's sequences line up a drop with a
    /// transaction: `cargo test --release model::tests::drop_reach -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn drop_reach_of_the_model_s_sequences() {
        for len in [1..40, 1..60] {
            let (a, b) = drop_reach(ops_of(random, len.clone()), 20_000);
            println!("{len:?}: (A) {a}, (B) {b} of 20000");
        }
    }

    /// What a thread ends with: table 0's keys, its snapshots, and its
    /// tables.
    type Ended = (State, Vec<(Snapshot, State)>, Named);

    /// Each thread has keys and a map of its own. A reopen in a thread
    /// becomes a compaction, since the threads share the store, and
    /// automatic compaction runs on the store's thread.
    fn threads_match(options: Options, ops: &[Vec<Op>]) {
        let tmp = tempfile::tempdir().unwrap();
        let store = Store::open_in_background(OsFs, tmp.path(), options).unwrap();
        let ended: Vec<Ended> = thread::scope(|scope| {
            let threads: Vec<_> = ops
                .iter()
                .enumerate()
                .map(|(t, ops)| {
                    let store = &store;
                    scope.spawn(move || {
                        let t = t as u8;
                        let mut state = State::new();
                        let mut snapshots = Vec::new();
                        let mut thread = Thread::new(store, t, usize::MAX);
                        for op in ops {
                            match op {
                                Op::Snapshot => take(&mut snapshots, store, &state),
                                Op::Reopen => {
                                    thread.run(&mut state, &Op::Compact);
                                }
                                op => {
                                    thread.run(&mut state, op);
                                }
                            }
                            for (snapshot, state) in &snapshots {
                                check_snapshot(snapshot, t, state);
                            }
                        }
                        check_named(store, t, &thread.named);
                        (state, snapshots, thread.named)
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let states: Vec<&State> = ended.iter().map(|(state, ..)| state).collect();
        let snapshots = || {
            ended.iter().enumerate().flat_map(|(t, (_, snapshots, _))| {
                snapshots
                    .iter()
                    .map(move |(snapshot, state)| (t as u8, snapshot, state))
            })
        };
        let live = states.iter().map(|state| state.len()).sum::<usize>() as u64;
        for (t, state) in states.iter().enumerate() {
            check(&store, t as u8, state);
        }
        assert_eq!(store.len(), live);
        store.verify().unwrap();
        drop(store);
        let store = Store::open_in_background(OsFs, tmp.path(), options).unwrap();
        for (t, (state, _, named)) in ended.iter().enumerate() {
            check(&store, t as u8, state);
            check_named(&store, t as u8, named);
        }
        assert_eq!(store.len(), live);
        store.verify().unwrap();
        store.compact().unwrap();
        for (t, snapshot, state) in snapshots() {
            check_snapshot(snapshot, t, state);
        }
    }

    /// The four-thread case an earlier model test shrank a failure to.
    /// Only the values' lengths are kept.
    #[test]
    fn threads_match_their_maps_in_the_case_once_shrunk_to() {
        threads_match(
            options(true),
            &[
                vec![
                    Op::Get(2),
                    Op::Compact,
                    Op::Delete(0),
                    Op::Delete(1),
                    Op::Set(3, vec![7; 41]),
                    Op::Compact,
                    Op::Set(0, vec![7; 48]),
                    Op::Get(0),
                    Op::Delete(1),
                    Op::Batch(vec![(1, None)]),
                ],
                vec![
                    Op::Set(3, vec![7; 53]),
                    Op::Set(3, vec![7; 51]),
                    Op::Batch(vec![
                        (3, Some(vec![7; 5])),
                        (3, None),
                        (3, Some(vec![7; 2])),
                    ]),
                    Op::Get(1),
                    Op::Delete(2),
                    Op::Compact,
                    Op::Get(2),
                    Op::Get(2),
                    Op::Batch(vec![(0, Some(vec![7; 13])), (3, None), (1, None)]),
                    Op::Delete(3),
                    Op::Set(3, vec![7; 12]),
                    Op::Delete(1),
                    Op::Delete(0),
                    Op::Delete(0),
                    Op::Set(1, vec![7; 45]),
                    Op::Compact,
                    Op::Batch(vec![(2, None), (2, Some(vec![7; 9])), (1, None), (1, None)]),
                    Op::Delete(1),
                    Op::Set(1, vec![7; 8]),
                    Op::Compact,
                    Op::Batch(vec![(0, None)]),
                ],
                vec![
                    Op::Batch(vec![]),
                    Op::Compact,
                    Op::Set(1, vec![7; 51]),
                    Op::Batch(vec![
                        (2, Some(vec![7; 3])),
                        (1, None),
                        (3, Some(vec![7; 54])),
                        (3, None),
                    ]),
                    Op::Set(0, vec![7; 22]),
                    Op::Set(2, vec![7; 48]),
                    Op::Set(0, vec![7; 63]),
                    Op::Batch(vec![]),
                    Op::Delete(3),
                    Op::Get(0),
                    Op::Set(2, vec![7; 56]),
                    Op::Get(0),
                    Op::Set(3, vec![7; 13]),
                    Op::Delete(0),
                    Op::Compact,
                    Op::Get(1),
                    Op::Batch(vec![
                        (3, Some(vec![7; 27])),
                        (0, None),
                        (0, Some(vec![7; 63])),
                        (1, Some(vec![7; 28])),
                        (2, None),
                    ]),
                    Op::Set(1, vec![7; 21]),
                    Op::Set(2, vec![7; 11]),
                    Op::Batch(vec![
                        (1, Some(vec![7; 33])),
                        (2, None),
                        (2, Some(vec![7; 30])),
                        (0, Some(vec![7; 34])),
                    ]),
                    Op::Set(0, vec![7; 50]),
                    Op::Set(2, vec![7; 11]),
                    Op::Get(3),
                    Op::Set(2, vec![7; 47]),
                    Op::Batch(vec![
                        (0, Some(vec![7; 59])),
                        (0, None),
                        (3, Some(vec![7; 21])),
                        (1, None),
                        (3, None),
                    ]),
                    Op::Set(2, vec![7; 10]),
                    Op::Delete(3),
                    Op::Delete(0),
                    Op::Get(0),
                ],
                vec![
                    Op::Delete(3),
                    Op::Delete(2),
                    Op::Set(3, vec![7; 56]),
                    Op::Compact,
                    Op::Compact,
                    Op::Compact,
                    Op::Compact,
                    Op::Batch(vec![
                        (2, Some(vec![7; 6])),
                        (1, Some(vec![7; 30])),
                        (1, Some(vec![7; 34])),
                    ]),
                    Op::Batch(vec![
                        (3, None),
                        (0, Some(vec![7; 35])),
                        (3, None),
                        (0, None),
                    ]),
                    Op::Batch(vec![
                        (2, Some(vec![7; 63])),
                        (2, Some(vec![7; 63])),
                        (2, None),
                        (2, None),
                        (0, Some(vec![7; 9])),
                    ]),
                    Op::Batch(vec![
                        (1, Some(vec![7; 42])),
                        (2, Some(vec![7; 9])),
                        (1, Some(vec![7; 56])),
                        (3, None),
                        (0, Some(vec![7; 26])),
                    ]),
                    Op::Batch(vec![
                        (3, Some(vec![7; 55])),
                        (0, Some(vec![7; 36])),
                        (2, Some(vec![7; 61])),
                    ]),
                    Op::Get(2),
                    Op::Get(1),
                    Op::Delete(1),
                    Op::Get(2),
                    Op::Batch(vec![(1, None), (0, None), (0, None), (0, None)]),
                    Op::Get(2),
                    Op::Batch(vec![
                        (3, Some(vec![7; 11])),
                        (0, Some(vec![7; 53])),
                        (3, Some(vec![7; 42])),
                    ]),
                    Op::Set(2, vec![7; 60]),
                ],
            ],
        );
    }

    const THREADS: u8 = 4;

    fn cases() -> u32 {
        std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(48)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(cases()))]

        #[test]
        fn the_store_matches_a_map(auto in any::<bool>(), ops in ops_of(random, 1..40)) {
            matches_a_map(options(auto), &ops);
        }

        #[test]
        fn threads_on_one_store_match_their_own_maps(
            auto in any::<bool>(),
            ops in prop::collection::vec(
                prop::collection::vec(thread_op(random), 1..30),
                THREADS as usize,
            ),
        ) {
            threads_match(options(auto), &ops);
        }

        #[test]
        fn a_compressing_store_matches_a_map(
            auto in any::<bool>(),
            ops in ops_of(compressible, 1..40),
        ) {
            matches_a_map(compressing(auto), &ops);
        }

        #[test]
        fn threads_on_one_compressing_store_match_their_own_maps(
            auto in any::<bool>(),
            ops in prop::collection::vec(
                prop::collection::vec(thread_op(compressible), 1..30),
                THREADS as usize,
            ),
        ) {
            threads_match(compressing(auto), &ops);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(cases() * 8))]

        /// Compaction by key, run on the test's thread, leaves every file
        /// byte for byte as compaction by a walk of the index did.
        #[test]
        fn compaction_by_key_leaves_the_files_compaction_by_walk_does(
            ops in ops_of(random, 1..60),
        ) {
            let by_key = crate::mem_fs::MemFs::new();
            Model::run(by_key.clone(), Path::new("/db"), options(false), CAP, &ops);
            let walked = crate::mem_fs::MemFs::new();
            crate::store::walking(|| {
                Model::run(walked.clone(), Path::new("/db"), options(false), CAP, &ops);
            });
            prop_assert_eq!(files(&by_key), files(&walked));
        }

        /// On the in-memory disk, where a case costs no fsyncs, with a
        /// history that holds nothing, three keys, or the default, so
        /// transactions expire often, sometimes, or never.
        #[test]
        fn transactions_match_a_map_as_their_history_fills(
            auto in any::<bool>(),
            cap in prop_oneof![Just(0), Just(3 * HISTORY_ENTRY), Just(CAP)],
            ops in ops_of(random, 1..60),
        ) {
            let fs = crate::mem_fs::MemFs::new();
            Model::run(fs, Path::new("/db"), options(auto), cap, &ops);
        }
    }
}
