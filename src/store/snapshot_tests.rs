//! Snapshots and ranges (DESIGN.md, Snapshots).

use std::ops::Bound;
use std::sync::Mutex;
use std::thread;

use super::*;
use crate::mem_fs::MemFs;
use crate::segment::log_name;

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn segmented(segment_bytes: u64) -> Options {
    Options {
        parity: false,
        auto_compact: None,
        segment_bytes,
        ..Options::default()
    }
}

fn open_on(fs: &MemFs, options: Options) -> Store<MemFs> {
    Store::open_in(fs.clone(), Path::new("/db"), options).unwrap()
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn pairs(iter: impl Iterator<Item = Result<(Key, Value), Error>>) -> Pairs {
    iter.map(|item| {
        let (k, v) = item.unwrap();
        (k.as_bytes().to_vec(), v.as_bytes().to_vec())
    })
    .collect()
}

fn owned(pairs: &[(&[u8], &[u8])]) -> Pairs {
    pairs
        .iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect()
}

fn snapshot_get<F: Fs>(snapshot: &Snapshot<F>, k: &[u8]) -> Option<Vec<u8>> {
    snapshot
        .get(&key(k))
        .unwrap()
        .map(|v| v.as_bytes().to_vec())
}

#[test]
fn snapshots_and_iterators_are_send_and_sync() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<Snapshot>();
    send_sync::<Iter>();
}

#[test]
fn a_range_gives_the_live_keys_within_its_bounds_in_byte_order_from_either_end() {
    let fs = MemFs::new();
    let store = open_on(&fs, segmented(40));
    for k in [&b"b"[..], b"ab", b"a", b"c", b"ba", b"d"] {
        store.set(key(k), value(k)).unwrap();
    }
    store.delete(key(b"c")).unwrap();
    store.set(key(b"a"), value(b"2")).unwrap();

    let all = owned(&[
        (b"a", b"2"),
        (b"ab", b"ab"),
        (b"b", b"b"),
        (b"ba", b"ba"),
        (b"d", b"d"),
    ]);
    assert_eq!(pairs(store.iter()), all);
    let mut back = pairs(store.iter().rev());
    back.reverse();
    assert_eq!(back, all);
    assert_eq!(
        pairs(store.range(b"ab".as_slice()..b"ba")),
        owned(&[(b"ab", b"ab"), (b"b", b"b")])
    );
    assert_eq!(
        pairs(store.range(b"b".as_slice()..=b"ba")),
        owned(&[(b"b", b"b"), (b"ba", b"ba")])
    );
    assert_eq!(
        pairs(store.range::<&[u8], _>((Bound::Excluded(&b"b"[..]), Bound::Unbounded))),
        owned(&[(b"ba", b"ba"), (b"d", b"d")])
    );
    // Bounds that are not valid keys.
    assert_eq!(pairs(store.range(&b""[..]..)), all);
    assert_eq!(
        pairs(store.range(..vec![b'b'; 70_000])),
        owned(&[(b"a", b"2"), (b"ab", b"ab"), (b"b", b"b"), (b"ba", b"ba")])
    );
    assert_eq!(pairs(store.range(b"c".as_slice()..b"b")), Pairs::new());
    assert_eq!(pairs(store.range(b"bb".as_slice()..b"c")), Pairs::new());
}

#[test]
fn an_iterator_from_both_ends_gives_each_key_once() {
    let fs = MemFs::new();
    let store = open_on(&fs, segmented(1 << 20));
    let keys: Vec<Vec<u8>> = (0..1_000u32).map(|i| i.to_be_bytes().to_vec()).collect();
    for k in &keys {
        store.set(key(k), value(b"v")).unwrap();
    }
    let mut iter = store.iter();
    let (mut front, mut back) = (Vec::new(), Vec::new());
    for i in 0.. {
        let item = if i % 3 == 0 {
            iter.next_back().map(|item| (&mut back, item))
        } else {
            iter.next().map(|item| (&mut front, item))
        };
        let Some((side, item)) = item else { break };
        side.push(item.unwrap().0.as_bytes().to_vec());
    }
    assert!(iter.next().is_none() && iter.next_back().is_none());
    back.reverse();
    front.extend(back);
    assert_eq!(front, keys);
}

#[test]
fn a_snapshot_reads_what_it_held_after_compaction_removes_its_segments_and_the_store_closes() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), segmented(1)).unwrap();
    store.set(key(b"a"), value(b"1")).unwrap();
    store.set(key(b"b"), value(b"2")).unwrap();
    store.set(key(b"c"), value(b"3")).unwrap();
    let snapshot = store.snapshot();
    store.set(key(b"a"), value(b"4")).unwrap();
    store.delete(key(b"b")).unwrap();
    store.set(key(b"d"), value(b"5")).unwrap();
    store.compact().unwrap();
    let logs = std::fs::read_dir(tmp.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".log")
        })
        .count();
    assert_eq!(logs, 1);
    store.close().unwrap();

    let held = owned(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]);
    assert_eq!(pairs(snapshot.iter()), held);
    assert_eq!(snapshot_get(&snapshot, b"b").as_deref(), Some(&b"2"[..]));
    assert_eq!(snapshot_get(&snapshot, b"d"), None);
    assert_eq!(snapshot.len(), 3);
    let store = Store::open(tmp.path()).unwrap();
    assert_eq!(
        pairs(store.iter()),
        owned(&[(b"a", b"4"), (b"c", b"3"), (b"d", b"5")])
    );
    assert_eq!(pairs(snapshot.clone().iter()), held);
}

/// Every key, read through `snapshot`, as `store` has it.
fn reads_as_store_did<F: Fs>(snapshot: &Snapshot<F>, held: &Pairs) {
    assert_eq!(pairs(snapshot.iter()), *held);
    for (k, v) in held {
        assert_eq!(snapshot_get(snapshot, k).as_ref(), Some(v));
    }
}

/// A snapshot taken before the last run of a repoint publishes holds the
/// index from before it, which points into the segments being cleaned:
/// they stay in its list, because they leave the store's only after that
/// publish. One taken once they have left holds the index after it.
#[test]
fn a_snapshot_taken_at_any_point_of_a_compaction_reads_every_key() {
    for phase in [
        Phase::Reserved,
        Phase::Renamed,
        Phase::Copied,
        Phase::Repointing,
        Phase::Repointed,
        Phase::Unlisted,
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let store = Store::open_with(tmp.path(), segmented(1)).unwrap();
        for (k, v) in [(b"a", b"1"), (b"b", b"2"), (b"a", b"3"), (b"c", b"4")] {
            store.set(key(k), value(v)).unwrap();
        }
        let held = owned(&[(b"a", b"3"), (b"b", b"2"), (b"c", b"4")]);
        let taken = Arc::new(Mutex::new(Vec::new()));
        {
            let taken = Arc::clone(&taken);
            store.on_phase(move |inner, now| {
                if now == phase {
                    hold(&taken).push(inner.snapshot());
                }
            });
        }
        store.compact().unwrap();
        let taken = std::mem::take(&mut *hold(&taken));
        assert_eq!(taken.len(), 1, "{phase:?}");
        reads_as_store_did(&taken[0], &held);
        assert!(!tmp.path().join(log_name(0)).exists(), "{phase:?}");
    }
}

/// The index is published once per run of leaves, not per key moved,
/// and a write between runs goes on and is kept.
#[test]
fn a_write_between_runs_of_a_repoint_is_kept() {
    let fs = MemFs::new();
    let store = open_on(&fs, segmented(1 << 20));
    let keys: Vec<[u8; 4]> = (0..20_000u32).map(u32::to_be_bytes).collect();
    for k in &keys {
        store.set(key(k), value(b"old")).unwrap();
    }
    store.set(key(&keys[0]), value(b"dead")).unwrap();
    let runs = Arc::new(AtomicU64::new(0));
    {
        let runs = Arc::clone(&runs);
        store.on_phase(move |inner, now| {
            if now == Phase::Repointing {
                let run = runs.fetch_add(1, Ordering::Relaxed);
                inner
                    .set(key(&(run as u32).to_be_bytes()), value(b"new"))
                    .unwrap();
                if run == 3 {
                    inner.delete(key(&19_999u32.to_be_bytes())).unwrap();
                }
            }
        });
    }
    store.compact().unwrap();
    let runs = runs.load(Ordering::Relaxed);
    let leaves = 20_000usize.div_ceil(crate::index::leaf_holds(4));
    assert_eq!(runs, leaves.div_ceil(compact::REPOINT_LEAVES) as u64);
    for (i, k) in keys.iter().enumerate() {
        let want: Option<&[u8]> = match i as u64 {
            i if i < runs => Some(b"new"),
            19_999 => None,
            _ => Some(b"old"),
        };
        assert_eq!(
            store.get(&key(k)).unwrap().as_ref().map(Value::as_bytes),
            want,
            "key {i}"
        );
    }
    store.verify().unwrap();
    drop(store);
    open_on(&fs, segmented(1 << 20)).verify().unwrap();
}

/// A group's changes reach the index all at once: a snapshot never holds
/// one key of a batch at a newer value than another.
#[test]
fn a_snapshot_holds_all_of_a_batch_or_none_of_it() {
    let tmp = tempfile::tempdir().unwrap();
    let options = Options {
        sync: SyncMode::Never,
        ..segmented(1 << 12)
    };
    let store = Store::open_with(tmp.path(), options).unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..2_000u32 {
                let mut batch = Batch::new();
                for k in [b"x", b"y", b"z"] {
                    batch.set(key(k), value(&i.to_be_bytes()));
                }
                store.write(batch).unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        let mut checked = 0;
        while !done.load(Ordering::Relaxed) || checked == 0 {
            let snapshot = store.snapshot();
            let values: Vec<_> = pairs(snapshot.iter()).into_iter().map(|(_, v)| v).collect();
            assert!(values.windows(2).all(|w| w[0] == w[1]), "{values:?}");
            checked += 1;
        }
    });
}
