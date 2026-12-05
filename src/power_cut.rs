//! Power-cut simulation (DESIGN.md, Testing): run a workload on the
//! in-memory disk, cut the power before every step it takes, and for every
//! way the cut can leave the disk, check that `open` recovers without losing
//! an acknowledged write. Recovery itself is cut at every step too.
//!
//! Unlike the kill test this sees fsync: a write that was never synced is
//! gone after the cut, so a missing `sync` fails here.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::mem_fs::{Calls, Cut, Disk, MemFs};
use crate::model::{self, Op, State};
use crate::parity;
use crate::record::{Place, Record, encode, mark_synced};
use crate::segment::{
    FILE_HEADER_LEN, hint_name, log_name, parity_name, parse_parity_name, segment_file,
};
use crate::store::{Checkpointed, LOG_FILE_NAME, Phase};
use crate::{
    AutoCompact, Batch, Compression, Error, Key, Options, Repaired, SideFile, Store, Value,
};

const DIR: &str = "/db";

/// Compacts whenever half the log is dead, however small, so the workload
/// compacts inside writes and recovery as well as when asked.
fn options() -> Options {
    Options {
        parity: false,
        auto_compact: AutoCompact::new(50, 0),
        segment_bytes: 64,
        ..Options::default()
    }
}

/// [`options`] with parity on, for the workload of its own that covers it.
fn with_parity() -> Options {
    Options {
        parity: true,
        ..options()
    }
}

fn workload() -> Vec<Op> {
    use Op::*;
    vec![
        Set(1, b"one".to_vec()),
        Set(2, vec![b'x'; 300]),
        Set(1, b"uno".to_vec()),
        Delete(2),
        Delete(3),
        Compact,
        Batch(vec![
            (5, Some(b"five".to_vec())),
            (1, None),
            (6, Some(vec![b'z'; 200])),
            (5, Some(b"FIVE".to_vec())),
        ]),
        Reopen,
        Set(3, b"three".to_vec()),
        Delete(1),
        Set(2, b"two again".to_vec()),
        Reopen,
        Compact,
        Compact,
        Set(4, vec![b'y'; 40]),
        Group(vec![
            vec![(5, Some(b"g5".to_vec()))],
            vec![(4, None)],
            vec![(0, None)],
            vec![(6, Some(b"g6".to_vec())), (5, None)],
            vec![(4, Some(b"g4".to_vec()))],
        ]),
        Batch(vec![(6, None), (4, Some(b"four".to_vec())), (2, None)]),
        Compact,
        Set(0, b"zero".to_vec()),
        Set(1, b"one again".to_vec()),
        Compact,
        Set(2, vec![b'w'; 100]),
        Batch(vec![(2, None), (3, None)]),
    ]
}

/// Writes a compaction makes at its phases, as writes land while the
/// store's thread compacts.
type Plan = Vec<(Phase, Vec<model::Change>)>;

/// Writes past the offsets reserved for the copies, before the index points
/// at them, and before the old segments go.
fn during_compaction() -> Plan {
    vec![
        (
            Phase::Reserved,
            vec![(2, Some(b"two during".to_vec())), (5, Some(b"5".to_vec()))],
        ),
        (Phase::Copied, vec![(1, None), (0, Some(b"0".to_vec()))]),
        (Phase::Repointed, vec![(3, Some(b"three".to_vec()))]),
    ]
}

/// Short, since every write of a spilled hint multiplies the disks a cut
/// can leave: two segments sealed by writes, a reopen that starts the
/// newest one's hint, and a write that seals it.
fn spill_workload() -> Vec<Op> {
    use Op::*;
    vec![
        Set(1, b"one".to_vec()),
        Set(2, b"two".to_vec()),
        Set(3, b"three".to_vec()),
        Set(4, b"four".to_vec()),
        Delete(2),
        Set(5, b"five".to_vec()),
        Reopen,
        Set(6, b"six".to_vec()),
    ]
}

/// Short, since parity adds a create, writes, an fsync and a trailer to
/// every seal: segments sealed by writes, one cleaned by a compaction, and
/// a reopen that writes the parity a cut left unwritten.
fn parity_workload() -> Vec<Op> {
    use Op::*;
    vec![
        Set(1, b"one".to_vec()),
        Set(2, b"two".to_vec()),
        Set(3, b"three".to_vec()),
        Delete(1),
        Compact,
        Reopen,
        Set(4, b"four".to_vec()),
    ]
}

fn key(k: u8) -> Key {
    model::key(0, k)
}

/// Every key the workloads reach, after checking the store counts as many
/// live keys as it reads.
fn read_state(store: &Store<MemFs>) -> State {
    let state: State = (0..8)
        .filter_map(|k| {
            let value = store
                .get(&key(k))
                .expect("a recovered store must read back");
            value.map(|v| (k, v.as_bytes().to_vec()))
        })
        .collect();
    assert_eq!(store.len(), state.len() as u64, "live keys");
    state
}

/// One failure injected into a workload's disk once the store is open, at
/// the `n`-th call of its kind from then on. No failed truncate: after one,
/// a write reported failed may come back, as DESIGN.md (Failed write) says.
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// A file sync fails, and what it would have made durable never is.
    Sync(u64),
    /// A directory sync fails, and every later one returns `Ok` and makes
    /// nothing durable, as Linux may.
    DirSync(u64),
    /// Every remove from the `n`-th on fails.
    Remove(u64),
    /// The disk is full `n` bytes into the writes.
    Space(u64),
}

impl Fault {
    /// This fault at the `n % count`-th of the `count` calls of its kind
    /// `calls` holds, or `None` if it holds none.
    fn among(self, calls: Calls) -> Option<Fault> {
        let at = |n: u64, count: u64| (count > 0).then(|| n % count);
        Some(match self {
            Fault::Sync(n) => Fault::Sync(at(n, calls.syncs)?),
            Fault::DirSync(n) => Fault::DirSync(at(n, calls.dir_syncs)?),
            Fault::Remove(n) => Fault::Remove(at(n, calls.removes)?),
            Fault::Space(n) => Fault::Space(at(n, calls.written)?),
        })
    }

    fn inject(self, fs: &MemFs) {
        let count = |n: u64| usize::try_from(n).unwrap();
        match self {
            Fault::Sync(n) => fs.fail_one_sync_after(count(n)),
            Fault::DirSync(n) => fs.fail_one_dir_sync_after(count(n)),
            Fault::Remove(n) => fs.fail_removes_after(count(n)),
            Fault::Space(n) => fs.limit_free_space(Some(n)),
        }
    }
}

/// An operation of the workload that finished: the state after it, the
/// step count then, whether every write acknowledged by then was durable,
/// and for one that failed, the state it would have made, which a cut
/// while it ran may hold.
struct Done {
    state: State,
    end: u64,
    synced: bool,
    failed: Option<State>,
}

/// A plan's change that checkpoints, after the changes before it.
const CHECKPOINT: model::Change = (u8::MAX, None);

/// What the phase hook of every store the workload opens shares with it.
#[derive(Default)]
struct During {
    plan: Plan,
    /// The steps taken once a checkpoint made from a phase was durable.
    checkpointed: Option<u64>,
    /// The state once the operation in progress, if it succeeds, and the
    /// writes made during it are applied.
    state: State,
    /// Before and after each write made during it.
    done: Vec<Done>,
}

fn open_writing_during(
    fs: &MemFs,
    options: Options,
    during: &Arc<Mutex<During>>,
) -> Result<Store<MemFs>, Error> {
    let store = Store::open_in(fs.clone(), Path::new(DIR), options)?;
    let during = Arc::clone(during);
    store.on_phase(move |inner, phase| {
        // A checkpoint made from a phase passes this one itself.
        if phase == Phase::Frozen {
            return;
        }
        let mut during = during
            .try_lock()
            .expect("no compaction runs during a write made from a phase");
        let During {
            plan,
            checkpointed,
            state,
            done,
        } = &mut *during;
        let Some(at) = plan.iter().position(|(at, _)| *at == phase) else {
            return;
        };
        let mut changes = plan[at].1.clone();
        let checkpoint = changes.last() == Some(&CHECKPOINT);
        if checkpoint {
            changes.pop();
        }
        let op = Op::Batch(changes);
        if phase == Phase::Copying {
            plan.remove(at);
        }
        done.push(Done {
            state: state.clone(),
            end: inner.fs().steps(),
            synced: inner.is_synced(),
            failed: None,
        });
        let after = applied(state, &op);
        let failed = match model::write(inner, 0, &op) {
            Ok(()) => {
                *state = after;
                None
            }
            Err(err) => {
                assert!(inner.fs().failures() > 0, "{op:?} failed: {err}");
                Some(after)
            }
        };
        if checkpoint
            && let Ok(Checkpointed::Written(_)) = inner.checkpoint()
            && checkpointed.is_none()
        {
            *checkpointed = Some(inner.fs().steps());
        }
        done.push(Done {
            state: state.clone(),
            end: inner.fs().steps(),
            synced: inner.is_synced(),
            failed,
        });
    });
    Ok(store)
}

/// `state` once `op` is applied.
fn applied(state: &State, op: &Op) -> State {
    let mut state = state.clone();
    for (k, v) in model::changes(op) {
        match v {
            Some(v) => state.insert(k, v),
            None => state.remove(&k),
        };
    }
    state
}

/// A run of [`cut_workload`].
struct Run {
    /// The disk at the cut and the states it may hold, or `None` for a cut
    /// past the end.
    cut: Option<(Disk, Vec<State>)>,
    /// Writes made during compactions.
    writes: usize,
    /// What the disk was asked to do once the store was open.
    calls: Calls,
    /// Failures injected.
    failures: u64,
    /// Whether a checkpoint was durable before the cut: recovery must go
    /// on from one, not build the index from the log.
    checkpointed: bool,
}

/// Runs `ops` on a disk with `blocks`, every compaction during `ops[i]`
/// making the writes of `plans[i]` at their phases, with `fault` injected
/// once the store is open and power cut before `step`. The states the cut
/// may hold are every operation finished before it from the last one after
/// which every acknowledged write was durable, with the one in progress
/// either applied or not, a group as a whole, and a write during a
/// compaction an operation of its own. With `SyncMode::Always` that is the one
/// before the cut and the one in progress. An operation that fails is not
/// applied once it returns. The
/// workload ends at the first `Reopen` after a fault: a reopen in the same
/// boot after a failed directory sync may list a segment whose name never
/// became durable (DESIGN.md, Manifest). One past the last step is a cut
/// after the workload finished.
fn cut_workload(
    ops: &[Op],
    plans: &[Plan],
    fault: Option<Fault>,
    options: Options,
    blocks: Option<usize>,
    step: u64,
) -> Run {
    let fs = blocks.map_or_else(MemFs::new, MemFs::with_blocks);
    fs.cut_before(step);
    // done[i] is the first i operations, the open counting as the first.
    let mut done = vec![Done {
        state: State::new(),
        end: 0,
        synced: true,
        failed: None,
    }];
    let during = Arc::new(Mutex::new(During::default()));
    let mut store = open_writing_during(&fs, options, &during).unwrap();
    let mut state = State::new();
    done.push(Done {
        state: State::new(),
        end: fs.steps(),
        synced: true,
        failed: None,
    });
    // Keys written since every acknowledged write was last durable: a
    // failed fsync makes reads of them `Poisoned`.
    let mut unsynced = BTreeSet::new();
    let opened = fs.calls();
    if let Some(fault) = fault {
        fault.inject(&fs);
    }
    let mut writes = 0;
    let mut checkpointed_at = None;
    for (i, op) in ops.iter().enumerate() {
        let mut failed = None;
        if let Op::Reopen = op {
            if fs.failures() > 0 {
                break;
            }
            drop(store);
            match open_writing_during(&fs, options, &during) {
                Ok(reopened) => store = reopened,
                Err(err) => {
                    assert!(fs.failures() > 0, "reopen failed: {err}");
                    done.push(Done {
                        state: state.clone(),
                        end: fs.steps(),
                        synced: false,
                        failed: None,
                    });
                    break;
                }
            }
        } else {
            *during.lock().unwrap() = During {
                plan: plans.get(i).cloned().unwrap_or_default(),
                checkpointed: None,
                state: applied(&state, op),
                done: Vec::new(),
            };
            let result = model::write(&store, 0, op);
            let made = std::mem::take(&mut *during.lock().unwrap());
            if checkpointed_at.is_none() {
                checkpointed_at = made.checkpointed;
            }
            writes += made.done.len() / 2;
            let planned = plans.get(i).into_iter().flatten();
            let changes = model::changes(op);
            let written = planned.flat_map(|(_, changes)| changes).chain(&changes);
            unsynced.extend(written.map(|(k, _)| *k));
            match result {
                Ok(()) => state = made.state,
                Err(err) => {
                    assert!(fs.failures() > 0, "{op:?} failed: {err}");
                    if let Op::Compact = op {
                        state = made.state;
                    } else {
                        assert!(made.done.is_empty(), "{op:?} failed after compacting");
                        failed = Some(made.state);
                    }
                    reads_after_failure(&store, &state, &unsynced, op);
                }
            }
            done.extend(made.done);
        }
        if let Op::Checkpoint = op
            && checkpointed_at.is_none()
            && store.checkpoint_generation() > 0
        {
            checkpointed_at = Some(fs.steps());
        }
        let synced = store.is_synced();
        if synced {
            unsynced.clear();
        }
        done.push(Done {
            state: state.clone(),
            end: fs.steps(),
            synced,
            failed,
        });
    }
    let calls = fs.calls();
    let checkpointed = checkpointed_at.is_some_and(|at| step > at);
    let run = |cut| Run {
        cut,
        checkpointed,
        writes,
        calls: Calls {
            syncs: calls.syncs - opened.syncs,
            dir_syncs: calls.dir_syncs - opened.dir_syncs,
            removes: calls.removes - opened.removes,
            written: calls.written - opened.written,
        },
        failures: fs.failures(),
    };

    let since_synced = |before: usize| {
        let lo = (0..before).rev().find(|&i| done[i].synced).unwrap_or(0);
        let mut candidates: Vec<State> = Vec::new();
        for state in done[lo..before].iter().map(|d| &d.state) {
            if !candidates.contains(state) {
                candidates.push(state.clone());
            }
        }
        candidates
    };
    if step == fs.steps() + 1 {
        let mut candidates = since_synced(done.len() - 1);
        if !candidates.contains(&state) {
            candidates.push(state);
        }
        return run(Some((fs.disk(), candidates)));
    }
    let Some(snapshot) = fs.snapshot() else {
        return run(None);
    };
    let in_flight = done.iter().position(|d| d.end >= step).unwrap();
    let mut candidates = since_synced(in_flight);
    let Done {
        state: after,
        failed,
        ..
    } = &done[in_flight];
    for state in std::iter::once(after).chain(failed) {
        if !candidates.contains(state) {
            candidates.push(state.clone());
        }
    }
    run(Some((snapshot, candidates)))
}

/// Checks what `store` reads after `op` failed: what `state` holds, but
/// `Poisoned` for a key in `unsynced`, whose write a failed fsync took.
fn reads_after_failure(store: &Store<MemFs>, state: &State, unsynced: &BTreeSet<u8>, op: &Op) {
    for k in 0..8 {
        match store.get(&key(k)) {
            Ok(value) => assert_eq!(
                value.as_ref().map(Value::as_bytes),
                state.get(&k).map(Vec::as_slice),
                "key {k} after {op:?} failed"
            ),
            Err(Error::Poisoned) if unsynced.contains(&k) => {}
            Err(err) => panic!("key {k} after {op:?} failed: {err}"),
        }
    }
    assert_eq!(
        store.len(),
        state.len() as u64,
        "live keys after {op:?} failed"
    );
}

/// Checks the disk `cut` leaves of `snapshot` as [`recover`] does. With
/// `depth > 0`, first cuts power at every step of that recovery and checks
/// the same of each result. Returns how many disks it checked.
fn check_recovery(
    snapshot: &Disk,
    cut: Cut,
    candidates: &[State],
    options: Options,
    depth: u32,
    from_checkpoint: bool,
    context: &str,
) -> usize {
    check_recovery_by(
        snapshot,
        cut,
        options,
        depth,
        context,
        &|disk, cut, context| {
            let (fs, _) = recover(disk, cut, candidates, options, context);
            if from_checkpoint {
                let store = Store::open_in(fs, Path::new(DIR), options).unwrap();
                assert!(
                    store.checkpoint_generation() > 0,
                    "{context}: the index was built from the log, though a checkpoint was durable"
                );
                store
                    .verify()
                    .unwrap_or_else(|err| panic!("{context}: verify after recovery: {err}"));
            }
        },
    )
}

/// Runs `check` on the disk `cut` leaves of `snapshot`, and with
/// `depth > 0`, first on every disk a cut at a step of that recovery
/// leaves, to that depth. Returns how many disks it checked.
fn check_recovery_by(
    snapshot: &Disk,
    cut: Cut,
    options: Options,
    depth: u32,
    context: &str,
    check: &dyn Fn(&Disk, Cut, &str),
) -> usize {
    let dir = Path::new(DIR);
    let mut checked = 1;
    if depth > 0 {
        let fs = MemFs::after(snapshot, cut);
        drop(Store::open_in(fs.clone(), dir, options));
        for step in 1..=fs.steps() {
            let fs = MemFs::after(snapshot, cut);
            fs.cut_before(step);
            drop(Store::open_in(fs.clone(), dir, options));
            let inner = fs.snapshot().unwrap();
            for inner_cut in inner.cuts() {
                let context = format!("{context}, recovery cut before step {step} {inner_cut:?}");
                checked +=
                    check_recovery_by(&inner, inner_cut, options, depth - 1, &context, check);
            }
        }
    }
    check(snapshot, cut, context);
    checked
}

/// Checks that every parity file in the store is exactly a fresh encode of
/// its segment: no torn or stale parity is ever kept.
fn check_parity(fs: &MemFs, context: &str) {
    let dir = Path::new(DIR);
    for base in fs
        .list(dir)
        .unwrap()
        .iter()
        .filter_map(|n| parse_parity_name(n))
    {
        let segment = fs
            .open_existing(&dir.join(log_name(base)))
            .unwrap_or_else(|_| panic!("{context}: parity of a segment that is gone"));
        let len = segment.size().unwrap();
        assert!(
            fs.read(&dir.join(parity_name(base))).unwrap() == parity::encoded(&segment, base, len),
            "{context}: the parity of the segment at {base} does not match it"
        );
    }
}

/// Opens the store on the disk `cut` leaves of `snapshot`, checks it
/// recovered to one of `candidates`, and that it takes a write a reopen
/// keeps. Returns that disk and the state it now holds.
fn recover(
    snapshot: &Disk,
    cut: Cut,
    candidates: &[State],
    options: Options,
    context: &str,
) -> (MemFs, State) {
    let dir = Path::new(DIR);
    let fs = MemFs::after(snapshot, cut);
    let store = Store::open_in(fs.clone(), dir, options)
        .unwrap_or_else(|err| panic!("{context}: open after the cut failed: {err}"));
    let observed = read_state(&store);
    assert!(
        candidates.contains(&observed),
        "{context}: lost an acknowledged write\nobserved: {observed:?}\nallowed: {candidates:?}"
    );
    check_parity(&fs, context);

    store
        .set(key(7), Value::try_from(&b"after"[..]).unwrap())
        .unwrap();
    drop(store);
    let mut expected = observed;
    expected.insert(7, b"after".to_vec());
    let reopened = Store::open_in(fs.clone(), dir, options).unwrap();
    assert_eq!(
        read_state(&reopened),
        expected,
        "{context}: write after recovery"
    );
    (fs, expected)
}

#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step() {
    let mut ops = workload();
    ops.push(Op::Compact);
    let mut plans = vec![Plan::new(); ops.len()];
    plans[ops.len() - 1] = during_compaction();
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at(), options(), None);
    println!("power cut: {checked} disks checked");
    assert_eq!(checked, 37_907_954);
}

/// With values compressed: the workload's runs of one byte are stored
/// compressed, its short values raw.
#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step_with_compression() {
    let mut ops = workload();
    ops.push(Op::Compact);
    let mut plans = vec![Plan::new(); ops.len()];
    plans[ops.len() - 1] = during_compaction();
    let compressing = Options {
        compression: Compression::Lz4,
        ..options()
    };
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at(), compressing, None);
    println!("power cut, compression: {checked} disks checked");
    assert_eq!(checked, 17_699_965);
}

/// `ops` and `plans` with a `Sync` after every `every` operations, where
/// `SyncMode::Every`'s thread would run it.
fn with_syncs(ops: &[Op], plans: &[Plan], every: usize) -> (Vec<Op>, Vec<Plan>) {
    let mut synced = (Vec::new(), Vec::new());
    for (i, op) in ops.iter().enumerate() {
        synced.0.push(op.clone());
        synced.1.push(plans.get(i).cloned().unwrap_or_default());
        if (i + 1) % every == 0 {
            synced.0.push(Op::Sync);
            synced.1.push(Plan::new());
        }
    }
    synced
}

/// Short, since unsynced writes landing as any set of blocks multiply the
/// disks a cut can leave: a roll that seals a segment holding an unsynced
/// write, two unsynced writes in the next segment, a compaction that cleans
/// it and writes during it, then one whose copy follows the active segment
/// while it holds an unsynced write.
fn sync_workload() -> (Vec<Op>, Vec<Plan>) {
    use Op::*;
    let ops = vec![
        Set(1, b"1".to_vec()),
        Set(2, b"2".to_vec()),
        Sync,
        Set(3, b"3".to_vec()),
        Set(4, b"4".to_vec()),
        Delete(2),
        Compact,
        Set(5, b"5".to_vec()),
        Compact,
    ];
    let mut plans = vec![Plan::new(); ops.len()];
    plans[6] = vec![
        (Phase::Reserved, vec![(1, Some(b"one".to_vec()))]),
        (Phase::Copying, vec![(3, Some(b"three".to_vec()))]),
    ];
    (ops, plans)
}

/// Outside `SyncMode::Always`, on a disk that lands unsynced writes as any set
/// of 16-byte blocks: a cut may hold any state from the last sync that
/// returned to the operation in flight, and `open` never reports
/// corruption. The first compaction cleans keys 1 and 3, durable only in
/// the segment it copies them from, and overwrites them, unsynced, once
/// the offsets are reserved and as the copy starts: neither write may be
/// lost unless the overwrite is.
#[test]
fn no_write_before_the_last_sync_is_lost_to_a_power_cut_at_any_step_without_fsyncs() {
    let (ops, plans) = sync_workload();
    let never = Options {
        sync: crate::SyncMode::Never,
        auto_compact: None,
        ..options()
    };
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at(), never, Some(16));
    println!("power cut, SyncMode::Never: {checked} disks checked");
    assert_eq!(checked, 3_537_693);
}

/// With an active segment's hint in a file of its own from its first entry
/// (the 5-byte prefix and a 9-byte entry), written at every second entry
/// after, and the rest written when the segment seals.
#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step_of_a_spilled_hint() {
    let checked = cut_at_every_step(&spill_workload(), &[], 14, options(), None);
    println!("power cut, spilled hints: {checked} disks checked");
    assert_eq!(checked, 482_925);
}

/// With parity on: every parity file a recovered store keeps equals a
/// fresh encode of its segment, wherever the cut lands in its writes.
#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step_of_writing_parity() {
    let checked = cut_at_every_step(
        &parity_workload(),
        &[],
        hint::spill_at(),
        with_parity(),
        None,
    );
    println!("power cut, parity: {checked} disks checked");
    assert_eq!(checked, 2_330_567);
}

/// Each thread takes the next step to cut at until the workload runs out:
/// every step reruns `ops` and `plans` on a disk of its own, with stores
/// that hold `spill_at` bytes of an active hint in memory. Returns how many
/// disks it checked.
fn cut_at_every_step(
    ops: &[Op],
    plans: &[Plan],
    spill_at: usize,
    options: Options,
    blocks: Option<usize>,
) -> usize {
    let planned: usize = plans.iter().map(Vec::len).sum();
    let next = AtomicU64::new(1);
    let checked = AtomicUsize::new(0);
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                hint::SPILL_AT.set(spill_at);
                loop {
                    let step = next.fetch_add(1, Ordering::Relaxed);
                    let run = cut_workload(ops, plans, None, options, blocks, step);
                    assert_eq!(run.writes, planned, "a write at every phase planned");
                    let checkpointed = run.checkpointed;
                    let Some((snapshot, candidates)) = run.cut else {
                        break;
                    };
                    for cut in snapshot.cuts() {
                        let context = format!("cut before step {step} {cut:?}");
                        let disks = check_recovery(
                            &snapshot,
                            cut,
                            &candidates,
                            options,
                            1,
                            checkpointed,
                            &context,
                        );
                        checked.fetch_add(disks, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    checked.into_inner()
}

/// No automatic compaction, so recoveries stay short, as in the sync and
/// catalog workloads.
fn checkpointing() -> Options {
    Options {
        auto_compact: None,
        ..options()
    }
}

/// Checkpoints (DESIGN 12, workload 1): the file's first, one after
/// overwrites and deletes that frees the first's pages, a reopen that goes
/// on from it, one that reuses the freed pages, then a Delete past it and
/// a compaction of the Delete's segment and the Set's (the 4.6 case).
fn checkpoint_workload() -> Vec<Op> {
    use Op::*;
    vec![
        Set(1, b"one".to_vec()),
        Set(2, b"two".to_vec()),
        Set(3, vec![b'x'; 40]),
        Set(4, b"four".to_vec()),
        Checkpoint,
        Set(1, b"uno".to_vec()),
        Batch(vec![(5, Some(b"five".to_vec())), (3, None)]),
        Checkpoint,
        Reopen,
        Set(0, b"zero".to_vec()),
        Checkpoint,
        Delete(4),
        Compact,
        Reopen,
    ]
}

#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step_of_a_checkpoint() {
    let ops = checkpoint_workload();
    let plans = vec![Plan::new(); ops.len()];
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at(), checkpointing(), Some(64));
    println!("power cut, checkpoint: {checked} disks checked");
    assert_eq!(checked, 68_045);
}

/// A checkpoint at each phase of a compaction (DESIGN 12, workload 2):
/// after a write past the reservation, and after a write that overwrites a
/// key the compaction copies, so replay must not move it to its copy.
#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_after_a_checkpoint_at_any_compaction_phase() {
    use Op::*;
    let ops = vec![
        Set(1, b"one".to_vec()),
        Set(2, b"two".to_vec()),
        Set(3, vec![b'x'; 40]),
        Set(1, b"uno".to_vec()),
        Delete(2),
        Compact,
        Reopen,
        Set(5, b"five".to_vec()),
    ];
    let past: model::Change = (4, Some(b"past".to_vec()));
    let over: model::Change = (3, Some(b"three".to_vec()));
    let mut checked = 0;
    for phase in [
        Phase::Reserved,
        Phase::Copying,
        Phase::Renamed,
        Phase::Copied,
        Phase::Repointing,
        Phase::Repointed,
        Phase::Unlisted,
    ] {
        let at_phase = (phase, vec![over.clone(), CHECKPOINT]);
        let plan = if phase == Phase::Reserved {
            vec![(phase, vec![past.clone(), over.clone(), CHECKPOINT])]
        } else {
            vec![(Phase::Reserved, vec![past.clone()]), at_phase]
        };
        let mut plans = vec![Plan::new(); ops.len()];
        plans[5] = plan;
        let disks = cut_at_every_step(&ops, &plans, hint::spill_at(), checkpointing(), Some(64));
        println!("power cut, checkpoint at {phase:?}: {disks} disks checked");
        checked += disks;
    }
    assert_eq!(checked, 7_148_977);
}

/// Checkpoints in `SyncMode::Never` (DESIGN 12, workload 3), on a disk
/// that lands unsynced writes as any set of 16-byte blocks: each
/// checkpoint follows unsynced writes, and syncs them before its meta
/// names the log's end (9.1).
#[test]
fn no_write_before_a_checkpoint_is_lost_to_a_power_cut_at_any_step_without_fsyncs() {
    use Op::*;
    let ops = vec![
        Set(1, b"1".to_vec()),
        Set(2, b"2".to_vec()),
        Checkpoint,
        Set(1, b"one".to_vec()),
        Delete(2),
        Checkpoint,
        Set(3, b"3".to_vec()),
    ];
    let plans = vec![Plan::new(); ops.len()];
    let never = Options {
        sync: crate::SyncMode::Never,
        ..checkpointing()
    };
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at(), never, Some(16));
    println!("power cut, checkpoint, SyncMode::Never: {checked} disks checked");
    assert_eq!(checked, 28_185);
}

/// Checks the store on `fs` verifies, compacts to `state`, and verifies
/// with `state` once reopened.
fn verify_and_compact(fs: &MemFs, state: &State, options: Options, context: &str) {
    let dir = Path::new(DIR);
    let store = Store::open_in(fs.clone(), dir, options).unwrap();
    store
        .verify()
        .unwrap_or_else(|err| panic!("{context}: verify after recovery: {err}"));
    store
        .compact()
        .unwrap_or_else(|err| panic!("{context}: compact after recovery: {err}"));
    assert_eq!(
        &read_state(&store),
        state,
        "{context}: compact after recovery"
    );
    drop(store);
    let store = Store::open_in(fs.clone(), dir, options).unwrap();
    assert_eq!(
        &read_state(&store),
        state,
        "{context}: reopen after compact"
    );
    store
        .verify()
        .unwrap_or_else(|err| panic!("{context}: verify after compact: {err}"));
}

fn xorshift(seed: u64) -> impl FnMut() -> u64 {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    }
}

/// A workload of 14 to 23 operations on 2 to 5 keys, the writes
/// compactions make during each, and a fault, the same for the same seed.
/// Half the seeds make no writes during compactions. In the others,
/// compactions during half the operations write at up to three of their
/// phases. Half the seeds, drawn apart, have a fault, at a call drawn among
/// those of its kind.
fn random_workload(seed: u64) -> (Vec<Op>, Vec<Plan>, Option<Fault>) {
    let mut next = xorshift(seed);
    let keys = 2 + next() % 4;
    let key = |n: u64| (n % keys) as u8;
    let mut ops = Vec::new();
    for _ in 0..14 + next() % 10 {
        let len = 1 + (next() % 30) as usize;
        ops.push(match next() % 11 {
            0..=3 => Op::Set(key(next()), vec![b'a' + (next() % 26) as u8; len]),
            4..=6 => Op::Delete(key(next())),
            7 => Op::Compact,
            8 => Op::Reopen,
            9 => Op::Batch(changes(&mut next, keys)),
            _ => Op::Group(
                (0..2 + next() % 3)
                    .map(|_| changes(&mut next, keys))
                    .collect(),
            ),
        });
    }
    let mut next = xorshift(!seed);
    let planned = next().is_multiple_of(2);
    let mut plans = Vec::new();
    for _ in &ops {
        let mut plan = Plan::new();
        if planned && next().is_multiple_of(2) {
            for phase in [
                Phase::Reserved,
                Phase::Copied,
                Phase::Repointed,
                Phase::Unlisted,
            ] {
                if plan.len() < 3 && next().is_multiple_of(2) {
                    plan.push((phase, changes(&mut next, keys)));
                }
            }
        }
        plans.push(plan);
    }
    let mut next = xorshift(seed ^ 0xFA17);
    let fault = next().is_multiple_of(2).then(|| {
        let n = next();
        match next() % 4 {
            0 => Fault::Sync(n),
            1 => Fault::DirSync(n),
            2 => Fault::Remove(n),
            _ => Fault::Space(n),
        }
    });
    (ops, plans, fault)
}

/// One to three Sets or Deletes on keys below `keys`.
fn changes(next: &mut impl FnMut() -> u64, keys: u64) -> Vec<(u8, Option<Vec<u8>>)> {
    (0..1 + next() % 3)
        .map(|_| {
            let key = (next() % keys) as u8;
            let value = next()
                .is_multiple_of(2)
                .then(|| vec![b'b'; 1 + (next() % 20) as usize]);
            (key, value)
        })
        .collect()
}

/// Each seed's random workload, cut before every step under three segment
/// sizes and compaction triggers, the first again with values compressed,
/// and again on a disk that lands unsynced writes as any set of 16-byte
/// blocks, with `SyncMode::Always` and with `SyncMode::Never` and a `Sync`
/// after every three operations. `TALLY_POWER_CUT_SEEDS` sets how many
/// seeds, from `TALLY_POWER_CUT_SEED`, which a failure names.
#[test]
fn random_workloads_lose_no_acknowledged_write_to_a_power_cut() {
    let env = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |s| {
            s.parse()
                .unwrap_or_else(|_| panic!("{name} must be an integer"))
        })
    };
    let first = env("TALLY_POWER_CUT_SEED", 0);
    let seeds = env("TALLY_POWER_CUT_SEEDS", 8);
    let next = AtomicU64::new(first);
    let checked = AtomicUsize::new(0);
    let written = AtomicUsize::new(0);
    let failed = AtomicUsize::new(0);
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= first + seeds {
                        break;
                    }
                    let (ops, plans, fault) = random_workload(seed);
                    let during: Vec<_> = plans
                        .iter()
                        .enumerate()
                        .filter(|(_, p)| !p.is_empty())
                        .collect();
                    let (synced_ops, synced_plans) = with_syncs(&ops, &plans, 3);
                    for (segment_bytes, dead_percent, compression, sync, blocks) in [
                        (64, 50, Compression::None, crate::SyncMode::Always, None),
                        (40, 30, Compression::None, crate::SyncMode::Always, None),
                        (200, 50, Compression::None, crate::SyncMode::Always, None),
                        (64, 50, Compression::Lz4, crate::SyncMode::Always, None),
                        (64, 50, Compression::None, crate::SyncMode::Always, Some(16)),
                        (64, 50, Compression::None, crate::SyncMode::Never, Some(16)),
                    ] {
                        let options = Options {
                            parity: false,
                            auto_compact: AutoCompact::new(dead_percent, 0),
                            segment_bytes,
                            compression,
                            sync,
                        };
                        let (ops, plans) = match sync {
                            crate::SyncMode::Always => (&ops, &plans),
                            _ => (&synced_ops, &synced_plans),
                        };
                        let fault = fault.and_then(|fault| {
                            fault.among(cut_workload(ops, plans, None, options, blocks, 0).calls)
                        });
                        let mut step = 1;
                        loop {
                            let run = cut_workload(ops, plans, fault, options, blocks, step);
                            if step == 1 {
                                written.fetch_add(run.writes, Ordering::Relaxed);
                                if run.failures > 0 {
                                    failed.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            let Some((snapshot, candidates)) = run.cut else {
                                break;
                            };
                            let place = format!(
                                "TALLY_POWER_CUT_SEED={seed} TALLY_POWER_CUT_SEEDS=1, \
                                 {segment_bytes}-byte segments at {dead_percent}% dead, \
                                 {compression:?}, {sync:?}, \
                                 fault: {fault:?}, cut before step {step}"
                            );
                            let cuts = panic::catch_unwind(AssertUnwindSafe(|| snapshot.cuts()))
                                .unwrap_or_else(|_| panic!("{place}: no cuts"));
                            for cut in cuts {
                                let context = format!(
                                    "{place} {cut:?}\n{ops:?}\n\
                                     writes during compactions in operations: {during:?}"
                                );
                                let (fs, state) =
                                    recover(&snapshot, cut, &candidates, options, &context);
                                verify_and_compact(&fs, &state, options, &context);
                                checked.fetch_add(1, Ordering::Relaxed);
                            }
                            step += 1;
                        }
                    }
                }
            });
        }
    });
    let checked = checked.into_inner();
    let (written, failed) = (written.into_inner(), failed.into_inner());
    println!(
        "power cut: {checked} disks checked over {seeds} random workloads, \
         {written} writes made during compactions, {failed} runs with a failure injected"
    );
    if (first, seeds) == (0, 8) {
        assert_eq!((checked, written, failed), (928_045, 96, 30));
    } else {
        assert!(
            checked > 50 * seeds as usize,
            "only {checked} disks checked"
        );
    }
}

/// The records of the first segment, as `SyncMode::Always` writes them: a Set
/// of "a", a Delete of "a" with its key corrupted at 22, then a Set of "b".
fn log_with_a_corrupt_middle() -> Vec<u8> {
    let records = [
        Record::Set {
            table: 0,
            key: Key::try_from(&b"a"[..]).unwrap(),
            value: Value::try_from(&b"hi"[..]).unwrap(),
            compressed: false,
        },
        Record::Delete {
            table: 0,
            key: Key::try_from(&b"a"[..]).unwrap(),
        },
        Record::Set {
            table: 0,
            key: Key::try_from(&b"b"[..]).unwrap(),
            value: Value::try_from(&b"2"[..]).unwrap(),
            compressed: false,
        },
    ];
    let mut bytes = Vec::new();
    for record in &records {
        let at = bytes.len();
        encode(record, Place::Top, at as u64, &mut bytes);
        mark_synced(&mut bytes[at..], at as u64);
    }
    bytes[22 + 19] ^= 0x01;
    bytes
}

#[test]
fn a_power_cut_during_repair_never_loses_a_byte() {
    let dir = Path::new(DIR);
    let log_path = dir.join(log_name(0));
    let side_path = dir.join(format!("{LOG_FILE_NAME}.corrupt-22"));
    let records = log_with_a_corrupt_middle();
    let original = segment_file(0, &records);
    let kept = &segment_file(0, &records[..22])[..];
    let moved = &records[22..];

    let fs = MemFs::new();
    fs.put(&log_path, &original);
    Store::repair_in(&fs, dir).unwrap();
    let steps = fs.steps();
    assert!(steps > 0);

    for step in 1..=steps {
        let fs = MemFs::new();
        fs.put(&log_path, &original);
        fs.cut_before(step);
        Store::repair_in(&fs, dir).unwrap();
        let snapshot = fs.snapshot().unwrap();
        for cut in snapshot.cuts() {
            let context = format!("repair cut before step {step} {cut:?}");
            let fs = MemFs::after(&snapshot, cut);
            let log = fs.read(&log_path).unwrap();
            let side = fs.read(&side_path);
            if log != original {
                assert_eq!(log, kept, "{context}: log cut at the wrong place");
                assert_eq!(
                    side.as_deref(),
                    Some(moved),
                    "{context}: the log was cut before the side file was durable"
                );
            }

            let rerun = Store::repair_in(&fs, dir).unwrap();
            if log == original {
                assert_eq!(
                    rerun,
                    Some(Repaired {
                        restored: vec![],
                        cut: Some(crate::Cut {
                            offset: 22,
                            dropped: moved.len() as u64,
                            side_file: Some(SideFile {
                                path: side_path.clone(),
                                unreadable: vec![],
                            }),
                        }),
                    }),
                    "{context}"
                );
            } else {
                assert_eq!(rerun, None, "{context}");
            }
            assert_eq!(fs.read(&log_path).unwrap(), kept, "{context}");
            assert_eq!(fs.read(&side_path).unwrap(), moved, "{context}");
            let store = Store::open_in(fs.clone(), dir, options()).unwrap();
            assert_eq!(
                store.get(&Key::try_from(&b"a"[..]).unwrap()).unwrap(),
                Some(Value::try_from(&b"hi"[..]).unwrap()),
                "{context}"
            );
            assert_eq!(store.len(), 1, "{context}");
        }
    }
}

#[test]
fn a_power_cut_while_repairing_a_segment_header_never_loses_a_byte() {
    let dir = Path::new(DIR);
    let damaged_path = dir.join(log_name(0));
    let side_path = dir.join(format!("{LOG_FILE_NAME}.corrupt-0"));
    let set = |k: &[u8], v: &[u8], at: u64| {
        let mut bytes = Vec::new();
        let record = Record::Set {
            table: 0,
            key: Key::try_from(k).unwrap(),
            value: Value::try_from(v).unwrap(),
            compressed: false,
        };
        encode(&record, Place::Top, at, &mut bytes);
        bytes
    };
    let mut original = segment_file(0, &set(b"a", b"hi", 0));
    original[14] ^= 0x01;
    let empty = segment_file(0, b"");
    let later = segment_file(22, &set(b"b", b"2", 22));
    let put = |fs: &MemFs| {
        fs.put(&damaged_path, &original);
        fs.put(&dir.join(log_name(22)), &later);
    };

    let fs = MemFs::new();
    put(&fs);
    Store::repair_in(&fs, dir).unwrap();
    let steps = fs.steps();

    for step in 1..=steps {
        let fs = MemFs::new();
        put(&fs);
        fs.cut_before(step);
        Store::repair_in(&fs, dir).unwrap();
        let snapshot = fs.snapshot().unwrap();
        for cut in snapshot.cuts() {
            let context = format!("repair cut before step {step} {cut:?}");
            let fs = MemFs::after(&snapshot, cut);
            let log = fs.read(&damaged_path).unwrap();
            if log != original {
                assert_eq!(
                    log, empty,
                    "{context}: segment replaced with the wrong bytes"
                );
                assert_eq!(
                    fs.read(&side_path).as_deref(),
                    Some(&original[..]),
                    "{context}: the segment was replaced before the side file was durable"
                );
            }

            let rerun = Store::repair_in(&fs, dir).unwrap();
            assert_eq!(rerun.is_some(), log == original, "{context}");
            assert_eq!(fs.read(&damaged_path).unwrap(), empty, "{context}");
            assert_eq!(fs.read(&side_path).unwrap(), original, "{context}");
            let store = Store::open_in(fs.clone(), dir, options()).unwrap();
            assert_eq!(
                store.get(&Key::try_from(&b"b"[..]).unwrap()).unwrap(),
                Some(Value::try_from(&b"2"[..]).unwrap()),
                "{context}"
            );
            assert_eq!(store.len(), 1, "{context}");
        }
    }
}

/// A process wrote a record and died before its fsync, so the record is in
/// the page cache but not on disk. The next `open` reads it and serves it.
/// A power cut must not then take back what `get` already returned: `open`
/// fsyncs the log before reading it for exactly this.
#[test]
fn what_open_reads_survives_a_power_cut() {
    let dir = Path::new(DIR);
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), dir, options()).unwrap();
    store
        .set(key(1), Value::try_from(&b"synced"[..]).unwrap())
        .unwrap();
    drop(store);

    let log = fs.open_existing(&dir.join(log_name(0))).unwrap();
    let end = log.size().unwrap();
    let mut unsynced = Vec::new();
    encode(
        &Record::Set {
            table: 0,
            key: key(2),
            value: Value::try_from(&b"unsynced"[..]).unwrap(),
            compressed: false,
        },
        Place::Top,
        end - FILE_HEADER_LEN,
        &mut unsynced,
    );
    log.write_all_at(&unsynced, end).unwrap();
    drop(log);

    let store = Store::open_in(fs.clone(), dir, options()).unwrap();
    let served = read_state(&store);
    assert_eq!(
        served,
        State::from([(1, b"synced".to_vec()), (2, b"unsynced".to_vec())])
    );
    drop(store);

    let disk = fs.disk();
    for cut in disk.cuts() {
        let after = MemFs::after(&disk, cut);
        let store = Store::open_in(after.clone(), dir, options()).unwrap();
        assert_eq!(read_state(&store), served, "{cut:?}");
    }
}

/// What `repair` does to a segment cut short of its hint is durable when
/// it returns: after a power cut, `open` reads the segment as it is.
#[test]
fn a_hint_repair_removes_stays_removed_after_a_power_cut() {
    let dir = Path::new(DIR);
    let rolls_at_40 = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 40,
        ..Options::default()
    };
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), dir, rolls_at_40).unwrap();
    for (k, v) in [(1, &b"hi"[..]), (2, b"2"), (4, b"4")] {
        store.set(key(k), Value::try_from(v).unwrap()).unwrap();
    }
    drop(store);
    drop(Store::open_in(fs.clone(), dir, rolls_at_40).unwrap());
    let hint = fs.read(&dir.join(hint_name(0))).unwrap();
    let log = fs.read(&dir.join(log_name(0))).unwrap();
    assert_eq!(log.len() as u64, FILE_HEADER_LEN + 23 + 22);

    let fs = MemFs::new();
    fs.put(
        &dir.join(log_name(0)),
        &log[..FILE_HEADER_LEN as usize + 23],
    );
    fs.put(&dir.join(hint_name(0)), &hint);
    assert_eq!(
        Store::repair_in(&fs, dir).unwrap(),
        Some(Repaired {
            restored: vec![],
            cut: Some(crate::Cut {
                offset: 23,
                dropped: 22,
                side_file: None
            }),
        })
    );

    let disk = fs.disk();
    for cut in disk.cuts() {
        let store = Store::open_in(MemFs::after(&disk, cut), dir, Options::default()).unwrap();
        assert_eq!(
            read_state(&store),
            State::from([(1, b"hi".to_vec())]),
            "{cut:?}"
        );
    }
}

/// Every file in `fs`'s store directory, with its bytes.
fn files(fs: &MemFs) -> Vec<(String, Vec<u8>)> {
    let dir = Path::new(DIR);
    let mut names = fs.list(dir).unwrap();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let bytes = fs.read(&dir.join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

/// A sealed segment with parity, one of its records zeroed: `repair`
/// restores it, and cut at every step, every state gives back the original
/// segment after `open` and a rerun of `repair`, and no side file.
#[test]
#[allow(clippy::single_range_in_vec_init)]
fn a_power_cut_while_repair_restores_from_parity_never_loses_a_byte() {
    let dir = Path::new(DIR);
    let with_parity = Options {
        parity: true,
        auto_compact: None,
        segment_bytes: 40,
        ..Options::default()
    };
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), dir, with_parity).unwrap();
    for (k, v) in [(1, &b"hi"[..]), (2, b"two"), (3, b"3")] {
        store.set(key(k), Value::try_from(v).unwrap()).unwrap();
    }
    drop(store);
    let sealed = dir.join(log_name(0));
    let original = fs.read(&sealed).unwrap();
    let mut damaged = original.clone();
    damaged[FILE_HEADER_LEN as usize + 25..FILE_HEADER_LEN as usize + 35].fill(0);
    let before: Vec<(String, Vec<u8>)> = files(&fs)
        .into_iter()
        .map(|(name, bytes)| {
            let bytes = if dir.join(&name) == sealed {
                damaged.clone()
            } else {
                bytes
            };
            (name, bytes)
        })
        .collect();
    let setup = || {
        let fs = MemFs::new();
        for (name, bytes) in &before {
            fs.put(&dir.join(name), bytes);
        }
        fs
    };
    let restored = Some(Repaired {
        restored: vec![0..original.len() as u64 - FILE_HEADER_LEN],
        cut: None,
    });

    let fs = setup();
    assert_eq!(Store::repair_in(&fs, dir).unwrap(), restored);
    assert_eq!(fs.read(&sealed).unwrap(), original);
    let steps = fs.steps();
    assert!(steps > 0);

    for step in 1..=steps {
        let fs = setup();
        fs.cut_before(step);
        Store::repair_in(&fs, dir).unwrap();
        let snapshot = fs.snapshot().unwrap();
        for cut in snapshot.cuts() {
            let context = format!("repair cut before step {step} {cut:?}");
            let fs = MemFs::after(&snapshot, cut);
            let log = fs.read(&sealed).unwrap();
            assert!(
                log == damaged || log == original,
                "{context}: the segment is neither as it was nor restored"
            );
            let rerun = Store::repair_in(&fs, dir).unwrap();
            if log == damaged {
                assert_eq!(rerun, restored, "{context}");
            } else {
                assert_eq!(rerun, None, "{context}");
            }
            assert_eq!(fs.read(&sealed).unwrap(), original, "{context}");
            let side_files = fs
                .list(dir)
                .unwrap()
                .into_iter()
                .filter(|n| n.starts_with(LOG_FILE_NAME))
                .count();
            assert_eq!(side_files, 0, "{context}");
            let store = Store::open_in(fs.clone(), dir, with_parity).unwrap();
            assert_eq!(
                read_state(&store),
                State::from([
                    (1, b"hi".to_vec()),
                    (2, b"two".to_vec()),
                    (3, b"3".to_vec())
                ]),
                "{context}"
            );
            check_parity(&fs, &context);
        }
    }
}

/// Every table of a store as the catalog workload reads it: table 0's
/// keys, each name's id and keys, and the id the next create gets.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Tables {
    table0: State,
    named: BTreeMap<Vec<u8>, (u32, State)>,
    next: u32,
}

/// An operation of the catalog workload, naming a table by its name, or
/// `""` for table 0.
#[derive(Debug, Clone)]
enum TableOp {
    Create(&'static str),
    Set(&'static str, u8, &'static str),
    Across(Vec<(&'static str, u8, &'static str)>),
    Rename(&'static str, &'static str),
    Drop(&'static str),
    Reopen,
    Compact,
}

/// Each shape a catalog change takes in the log, a batch across tables,
/// and a compaction that drops a dropped table's records and its name's
/// Delete, then a create after it, which takes the next id, not the
/// dropped one's.
fn catalog_workload() -> Vec<TableOp> {
    use TableOp::*;
    vec![
        Create("a"),
        Set("a", 2, "two"),
        Across(vec![("", 0, "zero"), ("a", 2, "deux")]),
        Rename("a", "c"),
        Reopen,
        Drop("c"),
        Compact,
        Create("a"),
        Set("a", 4, "four"),
    ]
}

impl Tables {
    fn new() -> Tables {
        Tables {
            table0: State::new(),
            named: BTreeMap::new(),
            next: 3,
        }
    }

    fn keys(&mut self, name: &str) -> &mut State {
        match name {
            "" => &mut self.table0,
            name => &mut self.named.get_mut(name.as_bytes()).expect("a table").1,
        }
    }

    /// These tables once `op` is applied.
    fn after(&self, op: &TableOp) -> Tables {
        let mut after = self.clone();
        match op {
            TableOp::Create(name) => {
                if !after.named.contains_key(name.as_bytes()) {
                    after
                        .named
                        .insert(name.as_bytes().to_vec(), (after.next, State::new()));
                    after.next += 1;
                }
            }
            TableOp::Set(name, k, v) => {
                after.keys(name).insert(*k, v.as_bytes().to_vec());
            }
            TableOp::Across(sets) => {
                for (name, k, v) in sets {
                    after.keys(name).insert(*k, v.as_bytes().to_vec());
                }
            }
            TableOp::Rename(from, to) => {
                let table = after.named.remove(from.as_bytes()).expect("a table");
                after.named.insert(to.as_bytes().to_vec(), table);
            }
            TableOp::Drop(name) => {
                after.named.remove(name.as_bytes());
            }
            TableOp::Reopen | TableOp::Compact => {}
        }
        after
    }
}

fn table_value(v: &str) -> Value {
    Value::try_from(v.as_bytes()).unwrap()
}

fn run_table_op(store: &Store<MemFs>, op: &TableOp) {
    match op {
        TableOp::Create(name) => drop(store.table(name).unwrap()),
        TableOp::Set("", k, v) => store.set(key(*k), table_value(v)).unwrap(),
        TableOp::Set(name, k, v) => store
            .table(name)
            .unwrap()
            .set(key(*k), table_value(v))
            .unwrap(),
        TableOp::Across(sets) => {
            let mut batch = Batch::new();
            for (name, k, v) in sets {
                match *name {
                    "" => batch.set(key(*k), table_value(v)),
                    name => batch.set_in(&store.table(name).unwrap(), key(*k), table_value(v)),
                };
            }
            store.write(batch).unwrap();
        }
        TableOp::Rename(from, to) => store.rename_table(from, to).unwrap(),
        TableOp::Drop(name) => store.drop_table(name).unwrap(),
        TableOp::Compact => store.compact().unwrap(),
        TableOp::Reopen => unreachable!("the caller reopens"),
    }
}

/// Every table `store` holds, checking each one's `len`, and the id a
/// create of `probe`, a name it does not hold, gets.
fn read_tables(store: &Store<MemFs>, probe: &str) -> Tables {
    let read = |table: &crate::Table<'_, MemFs>| -> State {
        let state: State = (0..8)
            .filter_map(|k| {
                let value = table
                    .get(&key(k))
                    .expect("a recovered table must read back");
                value.map(|v| (k, v.as_bytes().to_vec()))
            })
            .collect();
        assert_eq!(table.len(), state.len() as u64, "live keys of a table");
        state
    };
    let named = store
        .table_names()
        .into_iter()
        .map(|name| {
            let table = store.table(name.as_bytes()).unwrap();
            (name.as_bytes().to_vec(), (table.id(), read(&table)))
        })
        .collect();
    assert!(
        store
            .table_names()
            .iter()
            .all(|name| name.as_bytes() != probe.as_bytes())
    );
    Tables {
        table0: read_state(store),
        named,
        next: store.table(probe).unwrap().id(),
    }
}

/// Runs the catalog workload with power cut before `step`. Returns the
/// disk at the cut and the tables it may hold, or `None` for a cut past
/// the end.
fn cut_catalog_workload(
    ops: &[TableOp],
    options: Options,
    step: u64,
) -> Option<(Disk, Vec<Tables>)> {
    let fs = MemFs::new();
    fs.cut_before(step);
    let mut done = vec![(Tables::new(), 0)];
    let mut store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
    let mut tables = Tables::new();
    done.push((tables.clone(), fs.steps()));
    for op in ops {
        if let TableOp::Reopen = op {
            drop(store);
            store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
        } else {
            run_table_op(&store, op);
            tables = tables.after(op);
        }
        done.push((tables.clone(), fs.steps()));
    }
    if step == fs.steps() + 1 {
        return Some((fs.disk(), vec![tables]));
    }
    let snapshot = fs.snapshot()?;
    let in_flight = done.iter().position(|(_, end)| *end >= step).unwrap();
    let mut candidates = vec![done[in_flight - 1].0.clone()];
    if done[in_flight].0 != candidates[0] {
        candidates.push(done[in_flight].0.clone());
    }
    Some((snapshot, candidates))
}

/// Opens the store on the disk `cut` leaves of `snapshot`, checks it holds
/// one of `candidates`, its next id among them, then that a table created
/// after takes a write a reopen keeps.
fn recover_tables(
    snapshot: &Disk,
    cut: Cut,
    candidates: &[Tables],
    options: Options,
    context: &str,
) {
    let dir = Path::new(DIR);
    let fs = MemFs::after(snapshot, cut);
    let store = Store::open_in(fs.clone(), dir, options)
        .unwrap_or_else(|err| panic!("{context}: open after the cut failed: {err}"));
    let observed = read_tables(&store, "z");
    assert!(
        candidates.contains(&observed),
        "{context}: lost an acknowledged write\nobserved: {observed:?}\nallowed: {candidates:?}"
    );
    store
        .table("z")
        .unwrap()
        .set(key(7), table_value("after"))
        .unwrap();
    store
        .verify()
        .unwrap_or_else(|err| panic!("{context}: verify: {err}"));
    drop(store);
    let mut expected = observed;
    let z = expected.next;
    expected
        .named
        .insert(b"z".to_vec(), (z, State::from([(7, b"after".to_vec())])));
    expected.next = z + 1;
    let reopened = Store::open_in(fs, dir, options).unwrap();
    assert_eq!(
        read_tables(&reopened, "y"),
        expected,
        "{context}: write after recovery"
    );
}

/// Every catalog change is one append: a cut keeps it whole or not at all,
/// and `open`, which reads the catalog once the whole log is applied and
/// drops every table it does not name, never fails, never brings back a
/// dropped table's keys, and never hands out an id twice.
#[test]
fn no_catalog_change_is_lost_or_torn_by_a_power_cut_at_any_step() {
    let options = Options {
        auto_compact: None,
        ..options()
    };
    let ops = catalog_workload();
    let next = AtomicU64::new(1);
    let checked = AtomicUsize::new(0);
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let step = next.fetch_add(1, Ordering::Relaxed);
                    let Some((snapshot, candidates)) = cut_catalog_workload(&ops, options, step)
                    else {
                        break;
                    };
                    for cut in snapshot.cuts() {
                        let context = format!("cut before step {step} {cut:?}");
                        let disks = check_recovery_by(
                            &snapshot,
                            cut,
                            options,
                            1,
                            &context,
                            &|disk, cut, context| {
                                recover_tables(disk, cut, &candidates, options, context);
                            },
                        );
                        checked.fetch_add(disks, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    let checked = checked.into_inner();
    println!("power cut, catalog: {checked} disks checked");
    assert_eq!(checked, 1_645_016);
}
