//! Power-cut simulation (DESIGN.md, Testing): run a workload on the
//! in-memory disk, cut the power before every step it takes, and for every
//! way the cut can leave the disk, check that `open` recovers without losing
//! an acknowledged write. Recovery itself is cut at every step too.
//!
//! Unlike the kill test this sees fsync: a write that was never synced is
//! gone after the cut, so a missing `sync` fails here.

use std::num::NonZero;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::mem_fs::{Cut, Disk, MemFs};
use crate::model::{self, Op, State};
use crate::record::{Place, Record, encode};
use crate::segment::{FILE_HEADER_LEN, hint_name, log_name, segment_file};
use crate::store::{LOG_FILE_NAME, Phase};
use crate::{AutoCompact, Key, Options, Repaired, SideFile, Store, Value};

const DIR: &str = "/db";

/// Compacts whenever half the log is dead, however small, so the workload
/// compacts inside writes and recovery as well as when asked.
fn options() -> Options {
    Options {
        auto_compact: AutoCompact::new(50, 0),
        segment_bytes: 64,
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

fn key(k: u8) -> Key {
    model::key(0, k)
}

fn read_state(store: &Store<MemFs>) -> State {
    (0..8)
        .filter_map(|k| {
            let value = store
                .get(&key(k))
                .expect("a recovered store must read back");
            value.map(|v| (k, v.as_bytes().to_vec()))
        })
        .collect()
}

/// What the phase hook of every store the workload opens shares with it.
#[derive(Default)]
struct During {
    plan: Plan,
    /// The state once the operation in progress and the writes made during
    /// it are applied.
    state: State,
    /// The state and step count before and after each write made during it.
    done: Vec<(State, u64)>,
}

fn open_writing_during(fs: &MemFs, options: Options, during: &Arc<Mutex<During>>) -> Store<MemFs> {
    let store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
    let during = Arc::clone(during);
    store.on_phase(move |inner, phase| {
        let mut during = during
            .try_lock()
            .expect("no compaction runs during a write made from a phase");
        let During { plan, state, done } = &mut *during;
        let Some((_, changes)) = plan.iter().find(|(at, _)| *at == phase) else {
            return;
        };
        done.push((state.clone(), inner.fs().steps()));
        model::run(inner, 0, state, &Op::Batch(changes.clone()));
        done.push((state.clone(), inner.fs().steps()));
    });
    store
}

/// `state` once `op` is applied.
fn applied(state: &State, op: &Op) -> State {
    let changes = match op {
        Op::Set(k, v) => vec![(*k, Some(v.clone()))],
        Op::Delete(k) => vec![(*k, None)],
        Op::Batch(changes) => changes.clone(),
        Op::Group(writes) => writes.concat(),
        Op::Get(_) | Op::Reopen | Op::Compact => Vec::new(),
    };
    let mut state = state.clone();
    for (k, v) in changes {
        match v {
            Some(v) => state.insert(k, v),
            None => state.remove(&k),
        };
    }
    state
}

/// Runs `ops`, every compaction during `ops[i]` making the writes of
/// `plans[i]` at their phases, with power cut before `step`. Returns the
/// disk at the cut, the states it may hold, and how many writes compactions
/// made. The states are every operation finished before the cut, with the
/// one in progress either applied or not, a group as a whole, and a write
/// during a compaction an operation of its own. One past the last step is a
/// cut after the workload finished. `None` beyond that.
fn cut_workload(
    ops: &[Op],
    plans: &[Plan],
    options: Options,
    step: u64,
) -> Option<(Disk, Vec<State>, usize)> {
    let fs = MemFs::new();
    fs.cut_before(step);
    // states[i] is the state after the first i operations, the open counting
    // as the first; ends[i] is the step count once operation i has finished.
    let mut states = vec![State::new()];
    let mut ends = vec![0];

    let during = Arc::new(Mutex::new(During::default()));
    let mut store = open_writing_during(&fs, options, &during);
    states.push(State::new());
    ends.push(fs.steps());
    let mut state = State::new();
    let mut writes = 0;
    for (i, op) in ops.iter().enumerate() {
        if let Op::Reopen = op {
            drop(store);
            store = open_writing_during(&fs, options, &during);
        } else {
            let after = applied(&state, op);
            *during.lock().unwrap() = During {
                plan: plans.get(i).cloned().unwrap_or_default(),
                state: after.clone(),
                done: Vec::new(),
            };
            model::run(&store, 0, &mut state, op);
            assert_eq!(state, after, "{op:?}");
            let During {
                state: after, done, ..
            } = std::mem::take(&mut *during.lock().unwrap());
            writes += done.len() / 2;
            for (during, end) in done {
                states.push(during);
                ends.push(end);
            }
            state = after;
        }
        states.push(state.clone());
        ends.push(fs.steps());
    }

    if step == fs.steps() + 1 {
        return Some((fs.disk(), vec![state], writes));
    }
    let snapshot = fs.snapshot()?;
    let in_flight = ends.iter().position(|&end| end >= step).unwrap();
    let mut candidates = vec![states[in_flight - 1].clone()];
    if states[in_flight] != candidates[0] {
        candidates.push(states[in_flight].clone());
    }
    Some((snapshot, candidates, writes))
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
    context: &str,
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
                    check_recovery(&inner, inner_cut, candidates, options, depth - 1, &context);
            }
        }
    }

    recover(snapshot, cut, candidates, options, context);
    checked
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
    let checked = cut_at_every_step(&ops, &plans, hint::spill_at());
    assert!(checked > 50, "only {checked} disks checked");
    println!("power cut: {checked} disks checked");
}

/// With an active segment's hint in a file of its own from its first entry
/// (the 5-byte prefix and a 9-byte entry), written at every second entry
/// after, and the rest written when the segment seals.
#[test]
fn no_acknowledged_write_is_lost_to_a_power_cut_at_any_step_of_a_spilled_hint() {
    let checked = cut_at_every_step(&spill_workload(), &[], 14);
    assert!(checked > 50, "only {checked} disks checked");
    println!("power cut, spilled hints: {checked} disks checked");
}

/// Each thread takes the next step to cut at until the workload runs out:
/// every step reruns `ops` and `plans` on a disk of its own, with stores
/// that hold `spill_at` bytes of an active hint in memory. Returns how many
/// disks it checked.
fn cut_at_every_step(ops: &[Op], plans: &[Plan], spill_at: usize) -> usize {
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
                    let Some((snapshot, candidates, writes)) =
                        cut_workload(ops, plans, options(), step)
                    else {
                        break;
                    };
                    assert_eq!(writes, planned, "a write at every phase planned");
                    for cut in snapshot.cuts() {
                        let context = format!("cut before step {step} {cut:?}");
                        let disks =
                            check_recovery(&snapshot, cut, &candidates, options(), 1, &context);
                        checked.fetch_add(disks, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    checked.into_inner()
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

/// A workload of 14 to 23 operations on 2 to 5 keys, and the writes
/// compactions make during each, the same for the same seed. Half the seeds
/// make none. In the others, compactions during half the operations write at
/// up to three of their phases.
fn random_workload(seed: u64) -> (Vec<Op>, Vec<Plan>) {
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
    (ops, plans)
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
/// sizes and compaction triggers. `TALLY_POWER_CUT_SEEDS` sets how many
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
    let threads = thread::available_parallelism().map_or(1, NonZero::get);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= first + seeds {
                        break;
                    }
                    let (ops, plans) = random_workload(seed);
                    let during: Vec<_> = plans
                        .iter()
                        .enumerate()
                        .filter(|(_, p)| !p.is_empty())
                        .collect();
                    for (segment_bytes, dead_percent) in [(64, 50), (40, 30), (200, 50)] {
                        let options = Options {
                            auto_compact: AutoCompact::new(dead_percent, 0),
                            segment_bytes,
                        };
                        let mut step = 1;
                        while let Some((snapshot, candidates, writes)) =
                            cut_workload(&ops, &plans, options, step)
                        {
                            if step == 1 {
                                written.fetch_add(writes, Ordering::Relaxed);
                            }
                            let place = format!(
                                "TALLY_POWER_CUT_SEED={seed} TALLY_POWER_CUT_SEEDS=1, \
                                 {segment_bytes}-byte segments at {dead_percent}% dead, \
                                 cut before step {step}"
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
    assert!(
        checked > 50 * seeds as usize,
        "only {checked} disks checked"
    );
    println!(
        "power cut: {checked} disks checked over {seeds} random workloads, \
         {} writes made during compactions",
        written.into_inner()
    );
}

/// The records of the first segment: a Set of "a", a Delete of "a" with
/// its key corrupted at 22, then a Set of "b".
fn log_with_a_corrupt_middle() -> Vec<u8> {
    let records = [
        Record::Set {
            key: Key::try_from(&b"a"[..]).unwrap(),
            value: Value::try_from(&b"hi"[..]).unwrap(),
        },
        Record::Delete {
            key: Key::try_from(&b"a"[..]).unwrap(),
        },
        Record::Set {
            key: Key::try_from(&b"b"[..]).unwrap(),
            value: Value::try_from(&b"2"[..]).unwrap(),
        },
    ];
    let mut bytes = Vec::new();
    for record in &records {
        encode(record, Place::Top, bytes.len() as u64, &mut bytes);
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
                        offset: 22,
                        dropped: moved.len() as u64,
                        side_file: Some(SideFile {
                            path: side_path.clone(),
                            unreadable: vec![],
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
            key: Key::try_from(k).unwrap(),
            value: Value::try_from(v).unwrap(),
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
            key: key(2),
            value: Value::try_from(&b"unsynced"[..]).unwrap(),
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
        auto_compact: None,
        segment_bytes: 40,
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
            offset: 23,
            dropped: 22,
            side_file: None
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
