//! Writes, drops and compactions against trees whose nodes below the root
//! are on pages of `tally.index`, read through a cache too small to keep
//! them, so every change reads its leaves from the file.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::mem_fs::MemFs;

const DIR: &str = "/db";

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn k(i: usize) -> Vec<u8> {
    format!("k{i:03}").into_bytes()
}

fn index_path() -> PathBuf {
    Path::new(DIR).join("tally.index")
}

fn plain() -> Options {
    Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 400,
        ..Options::default()
    }
}

/// A store whose table 0 holds `k(0)` to `k(n - 1)`, each set to `v{i}`,
/// paged out.
fn paged(n: usize) -> (MemFs, Store<MemFs>) {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), Path::new(DIR), plain()).unwrap();
    for i in 0..n {
        store
            .set(key(&k(i)), value(format!("v{i}").as_bytes()))
            .unwrap();
    }
    store.page_out(0).unwrap();
    (fs, store)
}

fn log_len(store: &Store<MemFs>) -> u64 {
    store.segments().iter().map(|s| s.len()).sum()
}

fn get(store: &Store<MemFs>, i: usize) -> Option<Vec<u8>> {
    store
        .get(&key(&k(i)))
        .unwrap()
        .map(|v| v.as_bytes().to_vec())
}

fn fail_index_reads(fs: &MemFs, fail: bool) {
    let range = if fail { 0..u64::MAX } else { 0..0 };
    fs.fail_reads(&index_path(), range);
}

fn injected(result: Result<(), Error>) -> String {
    match result {
        Err(Error::Io(err)) => err.to_string(),
        other => panic!("not an injected read failure: {other:?}"),
    }
}

/// Fails every read of `tally.index` once a leader has decided its group,
/// before it appends, while `armed`.
fn fail_once_decided(fs: &MemFs, store: &Store<MemFs>) -> Arc<AtomicBool> {
    let armed = Arc::new(AtomicBool::new(false));
    let hooked = (fs.clone(), Arc::clone(&armed));
    store.on_validated(move || {
        if hooked.1.load(Ordering::Relaxed) {
            fail_index_reads(&hooked.0, true);
        }
    });
    armed
}

fn delete_in_batch(store: &Store<MemFs>, i: usize) -> Result<(), Error> {
    let mut batch = crate::Batch::new();
    batch.delete(key(&k(i)));
    store.write(batch)
}

/// `Group::take` reads whether a deleted key is live from its leaf.
#[test]
fn a_delete_of_a_key_on_a_page_reads_its_leaf_before_anything_is_appended() {
    let (fs, store) = paged(60);
    let len = log_len(&store);
    fail_index_reads(&fs, true);
    assert_eq!(
        injected(delete_in_batch(&store, 30)),
        "injected read failure"
    );
    assert_eq!(log_len(&store), len);
    fail_index_reads(&fs, false);
    let mut batch = crate::Batch::new();
    batch.delete(key(b"absent"));
    store.write(batch).unwrap();
    assert_eq!(log_len(&store), len);
    delete_in_batch(&store, 30).unwrap();
    assert_eq!(get(&store, 30), None);
    assert_eq!(get(&store, 31), Some(b"v31".to_vec()));
    store.verify().unwrap();
}

/// Indexing a Set inserts into a leaf on a page, which the leader read
/// before it appended.
#[test]
fn a_set_into_a_leaf_on_a_page_is_indexed_from_what_was_read_before_the_append() {
    let (fs, store) = paged(60);
    let armed = fail_once_decided(&fs, &store);
    armed.store(true, Ordering::Relaxed);
    store.set(key(&k(30)), value(b"new")).unwrap();
    armed.store(false, Ordering::Relaxed);
    fail_index_reads(&fs, false);
    assert_eq!(get(&store, 30), Some(b"new".to_vec()));
    assert_eq!(get(&store, 29), Some(b"v29".to_vec()));
    let len = log_len(&store);
    fail_index_reads(&fs, true);
    assert_eq!(
        injected(store.set(key(&k(40)), value(b"new"))),
        "injected read failure"
    );
    assert_eq!(log_len(&store), len);
    fail_index_reads(&fs, false);
    assert_eq!(get(&store, 40), Some(b"v40".to_vec()));
    store.verify().unwrap();
}

/// Indexing a Delete removes from a leaf on a page, and reads the
/// neighbour it would merge with, all before the append.
#[test]
fn a_delete_from_a_leaf_on_a_page_is_indexed_from_what_was_read_before_the_append() {
    let (fs, store) = paged(60);
    let armed = fail_once_decided(&fs, &store);
    // Each from a leaf of its own, so each reads its leaf from the file.
    for i in [0, 12, 24, 36, 48] {
        armed.store(true, Ordering::Relaxed);
        delete_in_batch(&store, i).unwrap();
        armed.store(false, Ordering::Relaxed);
        fail_index_reads(&fs, false);
        assert_eq!(get(&store, i), None);
    }
    assert_eq!(get(&store, 10), Some(b"v10".to_vec()));
    assert_eq!(store.len(), 55);
    store.verify().unwrap();
}

/// Once the leader has read what its group reaches, it appends and
/// indexes without reading a page: splits, merges, pops and catalog
/// writes in one group, with every read of `tally.index` failing from
/// the moment the group is decided.
#[test]
fn a_group_reads_every_page_it_changes_before_it_appends() {
    let (fs, store) = paged(120);
    let hooked = fs.clone();
    store.on_validated(move || fail_index_reads(&hooked, true));
    let mut batch = crate::Batch::new();
    for i in (0..120).step_by(2) {
        batch.delete(key(&k(i)));
    }
    for i in 0..40 {
        batch.set(key(format!("k{:03}x", i * 3).as_bytes()), value(b"split"));
    }
    store.write(batch).unwrap();
    fail_index_reads(&fs, false);
    let popped = store.pop_first().unwrap().unwrap();
    fail_index_reads(&fs, false);
    assert_eq!(popped.0.as_bytes(), b"k000x");
    let mut got = Vec::new();
    for item in store.iter() {
        let (k, v) = item.unwrap();
        got.push((
            String::from_utf8(k.as_bytes().to_vec()).unwrap(),
            String::from_utf8(v.as_bytes().to_vec()).unwrap(),
        ));
    }
    let mut want = Vec::new();
    for i in 0..120 {
        if i % 2 == 1 {
            want.push((format!("k{i:03}"), format!("v{i}")));
        }
        if i % 3 == 0 && i > 0 {
            want.push((format!("k{i:03}x"), "split".to_string()));
        }
    }
    want.sort();
    assert_eq!(got, want);
    assert!(store.writable().is_ok());
    store.verify().unwrap();
}

/// A group whose indexing fails once it is durable poisons the store, is
/// not seen until a reopen, and is read back then.
#[test]
fn a_group_indexing_fails_after_its_append_poisons_and_a_reopen_reads_it() {
    let (fs, store) = paged(60);
    store.fail_indexing.store(1, Ordering::Relaxed);
    assert_eq!(
        injected(store.set(key(&k(30)), value(b"durable"))),
        "injected indexing failure"
    );
    assert!(matches!(
        store.set(key(&k(31)), value(b"after")),
        Err(Error::Poisoned)
    ));
    assert_eq!(get(&store, 30), Some(b"v30".to_vec()));
    drop(store);
    let store = Store::open_in(fs, Path::new(DIR), plain()).unwrap();
    assert_eq!(get(&store, 30), Some(b"durable".to_vec()));
    assert_eq!(get(&store, 31), Some(b"v31".to_vec()));
    store.verify().unwrap();
}

/// A table "a" of 60 keys and a table 0 of 5 keys set 12 times each,
/// with every tree paged out.
fn with_table(options: Options) -> (MemFs, Store<MemFs>) {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
    let a = store.table("a").unwrap();
    for i in 0..60 {
        a.set(key(&k(i)), value(b"in a")).unwrap();
        store.set(key(&k(i % 5)), value(b"in 0")).unwrap();
    }
    store.page_out(0).unwrap();
    (fs, store)
}

/// A dropped table whose tree can't be walked owes a recount: the drop
/// reports Ok, its dead bytes are those a rebuild counts, and compaction
/// still runs, asked for or on its own.
#[test]
fn a_dropped_table_that_cannot_be_walked_owes_a_recount_and_compaction_still_runs() {
    let (fs, store) = with_table(plain());
    fail_index_reads(&fs, true);
    store.drop_table("a").unwrap();
    fail_index_reads(&fs, false);
    assert!(store.table_names().is_empty());
    assert!(store.dropping.none());
    let counted = store.dead();
    drop(store);
    let store = Store::open_in(fs.clone(), Path::new(DIR), plain()).unwrap();
    assert_eq!((counted, store.dead()), (3238, 3238));
    store.compact().unwrap();
    store.verify().unwrap();
    assert_eq!(store.dead(), 0);
    drop(store);

    let options = Options {
        auto_compact: crate::options::AutoCompact::new(50, 0),
        ..plain()
    };
    let (fs, store) = with_table(options);
    let unlisted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&unlisted);
    store.on_phase(move |_, now| {
        if now == Phase::Unlisted {
            seen.fetch_add(1, Ordering::Relaxed);
        }
    });
    fail_index_reads(&fs, true);
    store.drop_table("a").unwrap();
    fail_index_reads(&fs, false);
    store.set(key(b"wake"), value(b"up")).unwrap();
    assert!(unlisted.load(Ordering::Relaxed) > 0, "no compaction ran");
    store.verify().unwrap();
}

/// A compaction whose repoint fails lists the segments it cleaned again,
/// since keys may still point into them, and recounts the dead bytes, so
/// the next compaction finds them exact.
#[test]
fn a_compaction_whose_repoint_fails_keeps_what_it_cleaned_and_recounts() {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), Path::new(DIR), plain()).unwrap();
    for round in 0..3 {
        for i in 0..40 {
            store
                .set(key(&k(i)), value(format!("r{round}").as_bytes()))
                .unwrap();
        }
    }
    store.page_out(0).unwrap();
    let bases: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    let failing = Arc::new(AtomicUsize::new(1));
    let left = Arc::clone(&failing);
    let hooked = fs.clone();
    store.on_phase(move |_, now| {
        if now == Phase::Repointing && left.swap(0, Ordering::Relaxed) == 1 {
            fail_index_reads(&hooked, true);
        }
    });
    assert_eq!(injected(store.compact()), "injected read failure");
    fail_index_reads(&fs, false);
    let listed = crate::manifest::read(&fs, Path::new(DIR)).unwrap().unwrap();
    let now: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    assert_eq!(listed, now);
    assert!(
        bases.iter().all(|base| listed.contains(base)),
        "{bases:?} {listed:?}"
    );
    store.compact().unwrap();
    store.verify().unwrap();
    assert_eq!(store.dead(), 0);
    for i in 0..40 {
        assert_eq!(get(&store, i), Some(b"r2".to_vec()));
    }
    drop(store);
    let store = Store::open_in(fs, Path::new(DIR), plain()).unwrap();
    for i in 0..40 {
        assert_eq!(get(&store, i), Some(b"r2".to_vec()));
    }
    store.verify().unwrap();
}

/// A drop whose walk fails during a compaction's repoint leaves the
/// recount it owes to the compaction, which runs it once every run is
/// published: a recount between runs would count the copies not yet
/// pointed at as dead, and the repoint would count them again.
#[test]
fn a_drop_owing_a_recount_during_a_repoint_leaves_it_to_the_compaction() {
    let fs = MemFs::new();
    let options = Options {
        segment_bytes: 64 * 1024,
        ..plain()
    };
    let store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
    for round in 0..3 {
        for i in 0..20_000 {
            store
                .set(
                    key(format!("k{i:06}").as_bytes()),
                    value(format!("r{round}").as_bytes()),
                )
                .unwrap();
        }
    }
    store.page_out(0).unwrap();
    let table_0_pages = fs.read(&index_path()).unwrap().len() as u64;
    let a = store.table("a").unwrap();
    for i in 0..300 {
        a.set(key(&k(i)), value(b"in a")).unwrap();
    }
    // Table "a" goes on the pages after table 0's.
    store.page_out(0).unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&runs);
    let hooked = fs.clone();
    store.on_phase(move |inner, now| {
        if now == Phase::Repointing && seen.fetch_add(1, Ordering::Relaxed) == 1 {
            hooked.fail_reads(&index_path(), table_0_pages..u64::MAX);
            drop(inner.commit(&[Write::Drop { name: key(b"a") }]));
            fail_index_reads(&hooked, false);
        }
    });
    store.compact().unwrap();
    assert!(runs.load(Ordering::Relaxed) > 2);
    assert!(store.table_names().is_empty());
    assert!(!store.recount_owed.load(Ordering::Relaxed));
    store.verify().unwrap();
}

fn set_in(table: u32, k: &[u8], v: &[u8]) -> crate::record::Op {
    crate::record::Op::Set {
        table,
        key: key(k),
        value: value(v),
        compressed: false,
    }
}

/// A drop is durable once its group is appended, so it reports Ok even
/// when the dropped tree's pages can't be read to count its dead bytes,
/// and a reopen finds the table gone.
#[test]
fn a_durable_drop_reports_ok_when_its_tree_cannot_be_walked() {
    let (fs, store) = with_table(plain());
    let armed = fail_once_decided(&fs, &store);
    armed.store(true, Ordering::Relaxed);
    let writes = vec![
        Write::Batch(vec![set_in(3, &k(10), b"x")]),
        Write::Drop { name: key(b"a") },
    ];
    let results = store.commit(&writes);
    armed.store(false, Ordering::Relaxed);
    fail_index_reads(&fs, false);
    assert!(store.table_names().is_empty());
    drop(store);
    let store = Store::open_in(fs, Path::new(DIR), plain()).unwrap();
    assert!(store.table_names().is_empty());
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    store.verify().unwrap();
}

/// A group whose indexing fails at a later op, once it is durable, adds
/// none of the dead bytes of the ops indexed before it: the index goes
/// back to the one published, which they don't match. Only the frame of
/// the group's Batch record, dead once appended, counts; the restored
/// index covers none of the group's records, which a reopen indexes.
#[test]
fn a_group_whose_indexing_fails_at_a_later_op_adds_no_dead_bytes_for_the_ops_before_it() {
    let (fs, store) = paged(60);
    let dead = |store: &Store<MemFs>| {
        store
            .segments()
            .iter()
            .map(|s| s.dead())
            .collect::<Vec<_>>()
    };
    assert_eq!(dead(&store), [0, 0, 0, 0]);
    store.fail_indexing.store(3, Ordering::Relaxed);
    let mut batch = crate::Batch::new();
    batch.set(key(&k(10)), value(b"x"));
    batch.delete(key(&k(20)));
    batch.set(key(&k(30)), value(b"y"));
    batch.set(key(&k(40)), value(b"z"));
    assert_eq!(injected(store.write(batch)), "injected indexing failure");
    assert_eq!(dead(&store), [0, 0, 0, 27]);
    let rebuilt = dead_bytes(&store.segments(), &store.tables().clone()).unwrap();
    assert_eq!(rebuilt, [0, 0, 0, 122]);
    drop(store);
    let store = Store::open_in(fs, Path::new(DIR), plain()).unwrap();
    assert_eq!(get(&store, 10), Some(b"x".to_vec()));
    assert_eq!(get(&store, 20), None);
    store.verify().unwrap();
}

/// With parity, a sealed segment's parity holds `compacting` while it is
/// written; automatic compaction runs at `percent` dead.
fn with_parity(percent: u8) -> Options {
    Options {
        parity: true,
        auto_compact: crate::options::AutoCompact::new(percent, 0),
        ..plain()
    }
}

/// At the first parity written once `armed`, from inside it, drops "a"
/// with its tree unreadable, so the recount it owes can't run there. Counts
/// in `unlisted` each compaction that takes the segments it cleaned out of
/// the list.
fn drop_during_parity(fs: &MemFs, store: &Store<MemFs>) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
    let armed = Arc::new(AtomicBool::new(false));
    let unlisted = Arc::new(AtomicUsize::new(0));
    let (hooked, arm, seen) = (fs.clone(), Arc::clone(&armed), Arc::clone(&unlisted));
    store.on_phase(move |inner, now| match now {
        Phase::Protecting(_) if arm.swap(false, Ordering::Relaxed) => {
            fail_index_reads(&hooked, true);
            let results = inner.commit(&[Write::Drop { name: key(b"a") }]);
            fail_index_reads(&hooked, false);
            assert!(results.iter().all(Result::is_ok), "{results:?}");
            assert!(inner.recount_owed.load(Ordering::Relaxed));
        }
        Phase::Unlisted => {
            seen.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    });
    (armed, unlisted)
}

/// Sets fresh keys, which add no dead bytes, until the active segment
/// seals.
fn seal_one(store: &Store<MemFs>) {
    let sealed = store.segments().len();
    let mut i = 0;
    while store.segments().len() == sealed {
        store
            .set(key(format!("fresh{i:03}").as_bytes()), value(b"f"))
            .unwrap();
        i += 1;
    }
}

/// A recount a drop owes because a parity write holds `compacting` is
/// run by the next automatic compaction, which judges what is due only
/// once it has: here it is due only with the dropped table's records
/// counted dead.
#[test]
fn an_owed_recount_makes_the_next_automatic_compaction_count_before_it_judges() {
    let (fs, store) = with_table(with_parity(60));
    let (armed, unlisted) = drop_during_parity(&fs, &store);
    let (dead, len) = store.dead_and_len();
    assert!(dead * 100 < len * 60, "{dead} of {len}");
    armed.store(true, Ordering::Relaxed);
    seal_one(&store);
    assert!(!armed.load(Ordering::Relaxed), "no parity was written");
    assert!(store.table_names().is_empty());
    assert_eq!(unlisted.load(Ordering::Relaxed), 0);
    store.set(key(b"after"), value(b"x")).unwrap();
    assert_eq!(unlisted.load(Ordering::Relaxed), 1);
    assert!(!store.recount_owed.load(Ordering::Relaxed));
    store.verify().unwrap();
}

/// The same with the store's own thread: the group that leaves a recount
/// owed wakes it, though the dead bytes it can see say nothing is due.
#[test]
fn an_owed_recount_wakes_the_stores_thread_to_count_and_compact() {
    let fs = MemFs::new();
    let store = Store::open_in_background(fs.clone(), Path::new(DIR), with_parity(60)).unwrap();
    let a = store.table("a").unwrap();
    for i in 0..60 {
        a.set(key(&k(i)), value(b"in a")).unwrap();
        store.set(key(&k(i % 5)), value(b"in 0")).unwrap();
    }
    store.page_out(0).unwrap();
    let (armed, unlisted) = drop_during_parity(&fs, &store);
    let (dead, len) = store.dead_and_len();
    assert!(dead * 100 < len * 60, "{dead} of {len}");
    armed.store(true, Ordering::Relaxed);
    seal_one(&store);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while unlisted.load(Ordering::Relaxed) == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(!armed.load(Ordering::Relaxed), "no parity was written");
    assert_eq!(unlisted.load(Ordering::Relaxed), 1);
    assert!(store.table_names().is_empty());
    store.verify().unwrap();
}
