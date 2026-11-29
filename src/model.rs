//! A `BTreeMap` the store must agree with, for the tests and the fuzz
//! target that run random operations: the operations, how each changes the
//! map and the log, and a harness that runs them against a store.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

use crate::fs::{Fs, LogFile};
use crate::segment::parse_log_name;
use crate::store::{Did, Inner, Write};
use crate::{
    AutoCompact, Batch, Compression, Error, Key, Options, Snapshot, Store, Transaction, Value,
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
}

/// One write of a [`Op::Mixed`] group.
#[derive(Debug, Clone)]
#[cfg_attr(fuzzing, derive(arbitrary::Arbitrary))]
pub enum Joined {
    Changes(Vec<Change>),
    Commit(u8),
    Pop(bool),
}

/// How many transactions a thread keeps open at once.
pub const SLOTS: usize = 3;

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
        Op::Get(_) | Op::Reopen | Op::Compact | Op::Sync | Op::Snapshot | Op::Range(..) => {
            Vec::new()
        }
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

/// The keys written since each live transaction began, kept as the
/// store's history keeps them, with groups counted in place of log
/// offsets: when each would expire, and what each would conflict with.
struct History {
    live: BTreeMap<u64, usize>,
    expired_below: u64,
    written: VecDeque<(u64, u8)>,
    bytes: usize,
    cap: usize,
    /// Groups published so far.
    published: u64,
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
            self.written.pop_front();
            self.bytes -= HISTORY_ENTRY;
        }
    }

    /// A group that wrote `keys`, if it wrote any.
    fn publish(&mut self, keys: &BTreeSet<u8>) {
        if keys.is_empty() {
            return;
        }
        let at = self.published;
        self.published += 1;
        if self.live.is_empty() {
            return;
        }
        for &k in keys {
            self.written.push_back((at, k));
            self.bytes += HISTORY_ENTRY;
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

    fn expired(&self, start: u64) -> bool {
        start < self.expired_below
    }

    /// Whether a transaction that began at `start` and read `reads`
    /// conflicts, given what its group wrote before it in `group`.
    fn conflicts(&self, start: u64, reads: &BTreeSet<u8>, group: &BTreeSet<u8>) -> bool {
        self.expired(start)
            || reads.iter().any(|k| {
                group.contains(k)
                    || self
                        .written
                        .iter()
                        .any(|(at, key)| key == k && *at >= start)
            })
    }
}

/// A transaction as the map sees it.
struct Tx {
    start: u64,
    /// The map as it began, with its own writes over it.
    view: State,
    writes: BTreeMap<u8, Option<Vec<u8>>>,
    /// The keys it read, and those within the ranges it read.
    reads: BTreeSet<u8>,
}

impl Tx {
    fn changes(&self) -> Vec<Change> {
        self.writes.iter().map(|(k, v)| (*k, v.clone())).collect()
    }

    fn write(&mut self, k: u8, v: Option<Vec<u8>>) {
        match &v {
            Some(v) => self.view.insert(k, v.clone()),
            None => self.view.remove(&k),
        };
        self.writes.insert(k, v);
    }
}

/// The keys `changes` would write to `state`: a delete of a key that
/// isn't live writes nothing.
fn written(state: &State, changes: &[Change]) -> BTreeSet<u8> {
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
            keys.insert(k);
        }
    }
    keys
}

/// The keys from `lo` to below `hi`.
fn within(lo: u8, hi: u8) -> std::ops::Range<u8> {
    let (lo, hi) = (lo % KEY_SPACE, hi % KEY_SPACE);
    lo..hi.max(lo)
}

/// One thread's transactions, and the writes since they began, run
/// against a store and checked against its map.
pub struct Thread<'s, F: Fs> {
    store: &'s Store<F>,
    t: u8,
    compression: Compression,
    slots: [Option<(Transaction<'s, F>, Tx)>; SLOTS],
    history: History,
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
        }
    }

    /// Runs `op`, anything but `Reopen` and `Snapshot`, and applies it to
    /// `state`, checking what it reads. Returns the bytes of log it wrote.
    pub fn run(&mut self, state: &mut State, op: &Op) -> u64 {
        let (store, t) = (self.store, self.t);
        let slot = |s: &u8| *s as usize % SLOTS;
        if let Op::TxGet(s, ..)
        | Op::TxSet(s, ..)
        | Op::TxDelete(s, ..)
        | Op::TxRange(s, ..)
        | Op::TxRetain(s, ..)
        | Op::TxExtract(s, ..) = op
        {
            if let Some((real, tx)) = self.slots[slot(s)].as_mut() {
                tx_step(real, tx, t, op);
            }
            return 0;
        }
        match op {
            Op::Begin(s) => {
                self.abort(slot(s));
                let start = self.history.begin();
                let tx = Tx {
                    start,
                    view: state.clone(),
                    writes: BTreeMap::new(),
                    reads: BTreeSet::new(),
                };
                self.slots[slot(s)] = Some((store.transaction(), tx));
                0
            }
            Op::Abort(s) => {
                self.abort(slot(s));
                0
            }
            Op::Commit(s) => {
                let Some((real, tx)) = self.slots[slot(s)].take() else {
                    return 0;
                };
                let conflicts = !tx.writes.is_empty()
                    && self
                        .history
                        .conflicts(tx.start, &tx.reads, &BTreeSet::new());
                let result = real.commit();
                let bytes = if conflicts {
                    assert!(matches!(result, Err(Error::Conflict)), "{result:?}");
                    0
                } else {
                    result.unwrap();
                    self.publish(state, &tx.changes())
                };
                self.history.end(tx.start);
                bytes
            }
            Op::TxPop(s, first) => {
                let Some((real, tx)) = self.slots[slot(s)].as_mut() else {
                    return 0;
                };
                let got = if *first {
                    real.pop_first()
                } else {
                    real.pop_last()
                };
                let popped = if *first {
                    tx.view.first_key_value()
                } else {
                    tx.view.last_key_value()
                }
                .map(|(k, v)| (*k, v.clone()));
                match &popped {
                    Some((k, _)) if *first => tx.reads.extend(0..=*k),
                    Some((k, _)) => tx.reads.extend(*k..KEY_SPACE),
                    None => tx.reads.extend(0..KEY_SPACE),
                }
                assert_eq!(got.unwrap().map(|item| read(t, Ok(item))), popped);
                if let Some((k, _)) = popped {
                    tx.write(k, None);
                }
                0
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
                    Some((k, _)) => self.publish(state, &[(k, None)]),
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
                let keys: Vec<u8> = state.range(range).map(|(k, _)| *k).collect();
                let mut bytes = 0;
                for batch in keys.chunks(RETAIN_BATCH) {
                    let start = self.history.begin();
                    let removed: Vec<Change> = batch
                        .iter()
                        .filter(|k| mask & (1 << **k) == 0)
                        .map(|k| (*k, None))
                        .collect();
                    bytes += self.publish(state, &removed);
                    self.history.end(start);
                }
                bytes
            }
            Op::Mixed(joined) => self.mixed(state, joined),
            op => {
                let keys = written(state, &changes(op));
                let bytes = run(store, t, state, op, self.compression);
                self.history.publish(&keys);
                bytes
            }
        }
    }

    fn abort(&mut self, slot: usize) {
        if let Some((_, tx)) = self.slots[slot].take() {
            self.history.end(tx.start);
        }
    }

    /// Applies a group's `changes` to `state` and the history, returning
    /// the bytes of log they take.
    fn publish(&mut self, state: &mut State, changes: &[Change]) -> u64 {
        let keys = written(state, changes);
        let bytes = apply(state, changes, self.compression);
        self.history.publish(&keys);
        bytes
    }

    fn mixed(&mut self, state: &mut State, joined: &[Joined]) -> u64 {
        let (store, t) = (self.store, self.t);
        let mut writes = Vec::new();
        let mut expected = Vec::new();
        let mut ended = Vec::new();
        let mut group = BTreeSet::new();
        let mut changes = Vec::new();
        let mut after = state.clone();
        for joined in joined {
            let mine = match joined {
                Joined::Changes(c) => {
                    writes.push(Write::Batch(batch(t, c).ops).compress(self.compression));
                    expected.push(Ok(None));
                    c.clone()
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
                    let mine = popped.iter().map(|(k, _)| (*k, None)).collect();
                    expected.push(Ok(popped));
                    mine
                }
                Joined::Commit(s) => {
                    let Some((real, tx)) = self.slots[*s as usize % SLOTS].take() else {
                        continue;
                    };
                    let (write, registered) = real.into_write();
                    ended.push((registered, tx.start));
                    let Some(write) = write else {
                        continue;
                    };
                    writes.push(write.compress(self.compression));
                    if self.history.conflicts(tx.start, &tx.reads, &group) {
                        expected.push(Err(()));
                        Vec::new()
                    } else {
                        expected.push(Ok(None));
                        tx.changes()
                    }
                }
            };
            group.extend(written(&after, &mine));
            apply(&mut after, &mine, self.compression);
            changes.extend(mine);
        }
        if !writes.is_empty() {
            let results = store.commit(&writes);
            let got: Vec<_> = results
                .into_iter()
                .map(|result| match result {
                    Ok(done) => match done.did {
                        Did::Popped(popped) => Ok(popped.map(|item| read(t, Ok(item)))),
                        Did::Wrote => Ok(None),
                        _ => unreachable!("no catalog writes here"),
                    },
                    Err(Error::Conflict) => Err(()),
                    Err(err) => panic!("{err}"),
                })
                .collect();
            assert_eq!(got, expected, "thread {t}, {joined:?}");
        }
        let bytes = self.publish(state, &changes);
        for (registered, start) in ended {
            drop(registered);
            self.history.end(start);
        }
        bytes
    }
}

/// Runs a transaction's read or write, anything but a pop, on `real` and
/// on `tx`, checking what it reads.
fn tx_step<F: Fs>(real: &mut Transaction<'_, F>, tx: &mut Tx, t: u8, op: &Op) {
    match op {
        Op::TxGet(_, k) => {
            let k = k % KEY_SPACE;
            let got = real.get(&key(t, k)).unwrap();
            assert_eq!(
                got.as_ref().map(Value::as_bytes),
                tx.view.get(&k).map(Vec::as_slice),
                "a transaction of thread {t}, key {k}"
            );
            if !tx.writes.contains_key(&k) {
                tx.reads.insert(k);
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
                .view
                .range(range.clone())
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            if *back {
                all.reverse();
            }
            let expected: Vec<_> = all.iter().take(take).cloned().collect();
            assert_eq!(got, expected, "a transaction of thread {t}, {op:?}");
            tx.reads.extend(read_extent(range, *back, take, &expected));
        }
        Op::TxRetain(_, lo, hi, mask) => {
            let range = within(*lo, *hi);
            real.retain_in(key(t, range.start)..key(t, range.end), |key, _| {
                mask & (1 << key.as_bytes()[1]) != 0
            })
            .unwrap();
            let removed: Vec<u8> = tx
                .view
                .range(range.clone())
                .map(|(k, _)| *k)
                .filter(|k| mask & (1 << k) == 0)
                .collect();
            tx.reads.extend(range);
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
                .view
                .range(range.clone())
                .filter(|(k, _)| mask & (1 << **k) != 0)
                .take(take)
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            assert_eq!(got, expected, "a transaction of thread {t}, {op:?}");
            tx.reads.extend(read_extent(range, false, take, &expected));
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
    log_len: u64,
    snapshots: Vec<(Snapshot<F>, State)>,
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
            log_len: 0,
            snapshots: Vec::new(),
        };
        let mut rest = ops;
        loop {
            let store = model.open();
            store.set_history_cap(cap);
            let mut thread = Thread::new(&store, 0, cap);
            let reopen = rest.iter().position(|op| matches!(op, Op::Reopen));
            let (now, later) = rest.split_at(reopen.unwrap_or(rest.len()));
            for op in now {
                model.step(&store, &mut thread, op);
            }
            drop(thread);
            drop(store);
            if later.is_empty() {
                break;
            }
            rest = &later[1..];
            let store = model.open();
            model.check(&store);
        }
        let store = model.open();
        check(&store, 0, &model.state);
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
        } else {
            let wrote = thread.run(&mut self.state, op);
            self.log_len = match op {
                Op::Compact => live_len(&self.state, self.options.compression),
                _ => self.log_len + wrote,
            };
        }
        self.check(store);
    }

    fn check(&self, store: &Store<F>) {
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

    fn plain_op(value: fn() -> BoxedStrategy<Vec<u8>>) -> impl Strategy<Value = Op> {
        let key = 0..KEY_SPACE / 2;
        prop_oneof![
            4 => (key.clone(), value()).prop_map(|(k, v)| Op::Set(k, v)),
            3 => key.clone().prop_map(Op::Get),
            2 => key.prop_map(Op::Delete),
            1 => Just(Op::Reopen),
            1 => Just(Op::Compact),
            2 => changes(value).prop_map(Op::Batch),
            1 => prop::collection::vec(changes(value), 1..4).prop_map(Op::Group),
            1 => Just(Op::Snapshot),
            1 => (0..KEY_SPACE, 0..KEY_SPACE, any::<bool>()).prop_map(|(lo, hi, back)| Op::Range(lo, hi, back)),
        ]
    }

    fn op() -> impl Strategy<Value = Op> {
        op_of(random)
    }

    const CAP: usize = 16 << 20;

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

    /// Each thread has keys and a map of its own. A reopen in a thread
    /// becomes a compaction, since the threads share the store, and
    /// automatic compaction runs on the store's thread.
    fn threads_match(options: Options, ops: &[Vec<Op>]) {
        let tmp = tempfile::tempdir().unwrap();
        let store = Store::open_in_background(OsFs, tmp.path(), options).unwrap();
        let ended: Vec<(State, Vec<(Snapshot, State)>)> = thread::scope(|scope| {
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
                        (state, snapshots)
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let states: Vec<&State> = ended.iter().map(|(state, _)| state).collect();
        let snapshots = || {
            ended.iter().enumerate().flat_map(|(t, (_, snapshots))| {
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
        for (t, state) in states.iter().enumerate() {
            check(&store, t as u8, state);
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
        fn the_store_matches_a_map(auto in any::<bool>(), ops in prop::collection::vec(op(), 1..40)) {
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
            ops in prop::collection::vec(op_of(compressible), 1..40),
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

        /// On the in-memory disk, where a case costs no fsyncs, with a
        /// history that holds nothing, three keys, or the default, so
        /// transactions expire often, sometimes, or never.
        #[test]
        fn transactions_match_a_map_as_their_history_fills(
            auto in any::<bool>(),
            cap in prop_oneof![Just(0), Just(3 * HISTORY_ENTRY), Just(CAP)],
            ops in prop::collection::vec(op(), 1..60),
        ) {
            let fs = crate::mem_fs::MemFs::new();
            Model::run(fs, Path::new("/db"), options(auto), cap, &ops);
        }
    }
}
