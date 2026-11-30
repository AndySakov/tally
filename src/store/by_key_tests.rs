//! Compaction by key against compaction by a walk of the index, with
//! writes, transactions and drops at each phase, across lookup and repoint
//! batches, and with drops whose dead bytes are still being added.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::mem_fs::MemFs;

type Model = BTreeMap<(String, Vec<u8>), Vec<u8>>;

/// Each file of a store, by name.
type Files = Vec<(String, Option<Vec<u8>>)>;

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn tbl<'s>(inner: &'s Inner<MemFs>, name: &str) -> Table<'s, MemFs> {
    if name.is_empty() {
        Table {
            store: inner,
            id: 0,
        }
    } else {
        inner.table(name.as_bytes()).unwrap()
    }
}

fn set(inner: &Inner<MemFs>, m: &mut Model, t: &str, k: &[u8], v: &[u8]) {
    tbl(inner, t).set(key(k), value(v)).unwrap();
    m.insert((t.to_string(), k.to_vec()), v.to_vec());
}

fn del(inner: &Inner<MemFs>, m: &mut Model, t: &str, k: &[u8]) {
    tbl(inner, t).delete(key(k)).unwrap();
    m.remove(&(t.to_string(), k.to_vec()));
}

fn files(fs: &MemFs) -> Files {
    let dir = Path::new("/db");
    let mut names = fs.list(dir).unwrap();
    names.sort();
    names
        .into_iter()
        .map(|n| {
            let b = fs.read(&dir.join(&n));
            (n, b)
        })
        .collect()
}

fn check(store: &Store<MemFs>, m: &Model, ctx: &str) {
    let names: Vec<String> = store
        .table_names()
        .iter()
        .map(|n| String::from_utf8(n.as_bytes().to_vec()).unwrap())
        .collect();
    let mut got = Model::new();
    for name in std::iter::once(String::new()).chain(names) {
        let t = tbl(store, &name);
        for item in t.iter() {
            let (k, v) = item.unwrap();
            got.insert((name.clone(), k.as_bytes().to_vec()), v.as_bytes().to_vec());
        }
    }
    assert_eq!(&got, m, "{ctx}");
}

fn k(i: usize) -> Vec<u8> {
    format!("k{i:03}").into_bytes()
}

/// A store with tables "", "a", "b", compacted whole with `change` at the
/// `nth` time compaction passes `phase`. Returns the files and the model.
fn scenario(phase: Phase, nth: usize, drop_b: bool) -> (Files, Model) {
    let fs = MemFs::new();
    let options = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 600,
        ..Options::default()
    };
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    let model = Arc::new(Mutex::new(Model::new()));
    {
        let mut m = model.lock().unwrap();
        for round in 0..3 {
            for i in 0..40 {
                let v = format!("r{round}i{i}").into_bytes();
                for t in ["", "a", "b"] {
                    set(&store, &mut m, t, &k(i), &v);
                }
                if round == 2 && i % 7 == 0 {
                    del(&store, &mut m, "", &k(i));
                    del(&store, &mut m, "a", &k(i));
                }
            }
        }
    }
    let seen = Arc::new(AtomicUsize::new(0));
    let seen2 = Arc::clone(&seen);
    let hooked = Arc::clone(&model);
    store.on_phase(move |inner, now| {
        if now != phase || seen2.fetch_add(1, Ordering::Relaxed) != nth {
            return;
        }
        let mut m = hooked.lock().unwrap();
        for i in 0..10 {
            set(inner, &mut m, "", &k(i), b"hook");
        }
        for i in 10..15 {
            if m.contains_key(&(String::new(), k(i))) {
                del(inner, &mut m, "", &k(i));
            }
        }
        for i in 0..5 {
            set(inner, &mut m, "", format!("n{i}").as_bytes(), b"new");
        }
        for i in 20..25 {
            set(inner, &mut m, "a", &k(i), b"hook");
        }
        for i in 25..30 {
            if m.contains_key(&("a".to_string(), k(i))) {
                del(inner, &mut m, "a", &k(i));
            }
        }
        {
            let a = tbl(inner, "a");
            let mut tx = inner.transaction();
            let _ = tx.get(&key(&k(30))).unwrap();
            let _ = tx.table(&a).get(&key(&k(31))).unwrap();
            tx.set(key(&k(32)), value(b"tx"));
            tx.table(&a).set(key(&k(33)), value(b"tx"));
            tx.commit().unwrap();
            m.insert((String::new(), k(32)), b"tx".to_vec());
            m.insert(("a".to_string(), k(33)), b"tx".to_vec());
        }
        if drop_b {
            inner.drop_table(b"b").unwrap();
            m.retain(|(t, _), _| t != "b");
            set(inner, &mut m, "c", &k(0), b"c");
        }
    });
    store.compact().unwrap();
    assert!(
        seen.load(Ordering::Relaxed) > nth,
        "{phase:?} {nth}: hook never ran"
    );
    store.verify().unwrap();
    let m = model.lock().unwrap().clone();
    check(&store, &m, &format!("{phase:?} {nth} {drop_b}"));
    // A second compaction must find the accounting exact.
    drop(store);
    let out = files(&fs);
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    check(&store, &m, &format!("reopened {phase:?} {nth} {drop_b}"));
    store.verify().unwrap();
    store.compact().unwrap();
    check(&store, &m, &format!("recompacted {phase:?} {nth} {drop_b}"));
    store.verify().unwrap();
    (out, m)
}

const PHASES: [(Phase, usize); 9] = [
    (Phase::Reserved, 0),
    (Phase::Copying, 0),
    (Phase::Copying, 40),
    (Phase::Copying, 200),
    (Phase::Renamed, 0),
    (Phase::Copied, 0),
    (Phase::Repointing, 0),
    (Phase::Repointing, 1),
    (Phase::Repointing, 2),
];

#[test]
fn writes_transactions_and_drops_at_each_phase_leave_what_a_walk_does() {
    for drop_b in [false, true] {
        for (phase, nth) in PHASES {
            let (by_key, m1) = scenario(phase, nth, drop_b);
            let (walked, m2) = walking(|| scenario(phase, nth, drop_b));
            assert_eq!(m1, m2);
            assert!(by_key == walked, "{phase:?} {nth} {drop_b}: files differ");
        }
    }
}

/// One segment of more than 65,536 Set records, several per key, in two
/// tables, with more than 65,536 live keys, so both the lookups and the
/// repoint cross a batch boundary.
fn big(walk: bool, damage: bool) -> (Files, Model) {
    let fs = MemFs::new();
    let options = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 4 << 20,
        ..Options::default()
    };
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    let a = store.table("a").unwrap();
    let mut m = Model::new();
    let keys = 90_000usize;
    for round in 0..3u32 {
        for chunk in (0..keys).collect::<Vec<_>>().chunks(5_000) {
            let mut b = crate::Batch::new();
            for &i in chunk {
                // Keys in a scrambled order so a batch holds many leaves.
                let j = (i * 7_919) % keys;
                let kk = format!("k{j:06}").into_bytes();
                let v = format!("{round}").into_bytes();
                b.set(key(&kk), value(&v));
                m.insert((String::new(), kk), v);
            }
            store.write(b).unwrap();
        }
        for i in (0..5_000usize).step_by(1) {
            let kk = format!("a{i:05}").into_bytes();
            let v = format!("{round}").into_bytes();
            a.set(key(&kk), value(&v)).unwrap();
            m.insert(("a".to_string(), kk), v);
        }
    }
    // Overwrite some single records too, and delete some.
    for i in (0..keys).step_by(3) {
        let kk = format!("k{i:06}").into_bytes();
        if i % 2 == 0 {
            store.delete(key(&kk)).unwrap();
            m.remove(&(String::new(), kk));
        } else {
            store.set(key(&kk), value(b"x")).unwrap();
            m.insert((String::new(), kk), b"x".to_vec());
        }
    }
    let lens: Vec<u64> = store.segments().iter().map(|s| s.len()).collect();
    assert!(lens.len() >= 2, "{lens:?}");
    if damage {
        let path = Path::new("/db").join(crate::segment::hint_name(0));
        assert!(fs.read(&path).is_some(), "no hint for segment 0");
        fs.tamper(&path, |offset, bytes| {
            if offset == 0 {
                let n = bytes.len();
                bytes[n - 1] ^= 1;
            }
        });
    }
    let run = || store.compact().unwrap();
    if walk {
        walking(run);
    } else {
        run();
    }
    store.verify().unwrap();
    check(&store, &m, "big");
    drop(store);
    let out = files(&fs);
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    check(&store, &m, "big reopened");
    store.verify().unwrap();
    (out, m)
}

#[test]
fn a_segment_of_more_records_than_a_batch_compacts_as_a_walk_does() {
    let (by_key, m1) = big(false, false);
    let (walked, m2) = big(true, false);
    assert_eq!(m1, m2);
    assert!(by_key == walked, "files differ");
    let (by_key, m1) = big(false, true);
    let (walked, m2) = big(true, true);
    assert_eq!(m1, m2);
    assert!(by_key == walked, "files differ");
}

/// Automatic compaction on the drop's own thread runs once the drop's dead
/// bytes are added, so none removes what it cleaned with a drop pending,
/// and none waits for its own thread's drop.
#[test]
fn a_drop_wakes_compaction_only_once_its_dead_bytes_are_added() {
    let fs = MemFs::new();
    let plain = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 200,
        ..Options::default()
    };
    let store = Store::open_in(fs.clone(), Path::new("/db"), plain).unwrap();
    let a = store.table("a").unwrap();
    for i in 0..40 {
        store.set(key(&k(i % 20)), value(b"keep")).unwrap();
        a.set(key(&k(i)), value(b"v")).unwrap();
    }
    let len = |s: &Store<MemFs>| s.segments().iter().map(|x| x.len()).sum::<u64>();
    let mut i = 0;
    while (store.dead() + 30) * 100 < 50 * (len(&store) + 30) {
        store.set(key(&k(i % 20)), value(b"keep")).unwrap();
        i += 1;
    }
    drop(store);
    let options = Options {
        auto_compact: crate::options::AutoCompact::new(50, 0),
        ..plain
    };
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    let pending_at = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&pending_at);
    store.on_phase(move |inner, now| {
        if now == Phase::Unlisted || now == Phase::Reserved {
            seen.lock().unwrap().push((now, !inner.dropping.none()));
        }
    });
    store.drop_table("a").unwrap();
    let pending = pending_at.lock().unwrap().clone();
    store.verify().unwrap();
    assert_eq!(
        pending,
        [(Phase::Reserved, false), (Phase::Unlisted, false)]
    );
}

/// A drop published after the reservation, whose dead bytes another
/// thread adds while the compaction runs, as `drop_table` does while it
/// walks the dropped tree: the compaction waits for them before it checks
/// that what it cleaned is all dead, and removes it.
#[test]
fn a_compaction_waits_for_a_drop_published_while_it_runs() {
    use super::commit::{Did, Dropped, Write};
    let tmp = tempfile::tempdir().unwrap();
    let options = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 200,
        ..Options::default()
    };
    let store = Store::open_with(tmp.path(), options).unwrap();
    let a = store.table("a").unwrap();
    for i in 0..40 {
        store.set(key(&k(i % 10)), value(b"keep")).unwrap();
        a.set(key(&k(i)), value(b"v")).unwrap();
    }
    let held: Arc<Mutex<Option<Dropped>>> = Arc::default();
    let pending_at = Arc::new(Mutex::new(Vec::new()));
    let (stash, seen) = (Arc::clone(&held), Arc::clone(&pending_at));
    store.on_phase(move |inner, now| match now {
        Phase::Reserved => {
            let Did::Dropped(Some(dropped)) =
                inner.submit(Write::Drop { name: key(b"a") }).unwrap().did
            else {
                panic!("a drop drops")
            };
            *stash.lock().unwrap() = Some(dropped);
        }
        Phase::Unlisted => seen.lock().unwrap().push(!inner.dropping.none()),
        _ => {}
    });
    std::thread::scope(|scope| {
        let counted = scope.spawn(|| {
            let dropped = loop {
                if let Some(dropped) = held.lock().unwrap().take() {
                    break dropped;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            };
            // Time for a compaction that does not wait to remove first.
            std::thread::sleep(std::time::Duration::from_millis(100));
            store.count_dropped(dropped)
        });
        store.compact().unwrap();
        counted.join().unwrap().unwrap();
    });
    assert_eq!(*pending_at.lock().unwrap(), [false]);
    store.verify().unwrap();
    for i in 0..10 {
        assert_eq!(
            store
                .get(&key(&k(i)))
                .unwrap()
                .map(|v| v.as_bytes().to_vec()),
            Some(b"keep".to_vec())
        );
    }
}
