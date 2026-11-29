//! When writes are fsynced (DESIGN.md, Sync modes).

use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::mem_fs::{Cut, MemFs, Torn};

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn with_sync(sync: SyncMode) -> Options {
    Options {
        sync,
        ..Options::default()
    }
}

fn every(millis: u64) -> Options {
    with_sync(SyncMode::every(Duration::from_millis(millis)).unwrap())
}

fn syncs(store: &Store) -> u64 {
    store.inner.log_syncs()
}

/// Waits up to five seconds for `store` to have fsynced its log `n` times.
fn await_syncs(store: &Store, n: u64) -> Duration {
    let start = Instant::now();
    while syncs(store) < n {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{} fsyncs",
            syncs(store)
        );
        thread::sleep(Duration::from_millis(1));
    }
    start.elapsed()
}

#[test]
fn always_fsyncs_each_write_and_sync_adds_none() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(tmp.path()).unwrap();
    store.set(key(b"a"), value(b"1")).unwrap();
    store.set(key(b"b"), value(b"2")).unwrap();
    assert_eq!(syncs(&store), 2);
    store.sync().unwrap();
    assert_eq!(syncs(&store), 2);
    store.close().unwrap();
}

#[test]
fn never_fsyncs_only_when_asked_and_only_what_is_unsynced() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), with_sync(SyncMode::Never)).unwrap();
    for k in [b"a", b"b", b"c"] {
        store.set(key(k), value(b"1")).unwrap();
    }
    assert_eq!(syncs(&store), 0);
    store.sync().unwrap();
    store.sync().unwrap();
    assert_eq!(syncs(&store), 1);
    store.set(key(b"d"), value(b"1")).unwrap();
    let inner = Arc::clone(&store.inner);
    store.close().unwrap();
    assert_eq!(inner.log_syncs(), 2);
}

#[test]
fn every_fsyncs_about_once_an_interval_under_steady_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), every(50)).unwrap();
    let start = Instant::now();
    let mut writes = 0u64;
    while start.elapsed() < Duration::from_secs(1) {
        store.set(key(b"a"), value(&writes.to_le_bytes())).unwrap();
        writes += 1;
        thread::sleep(Duration::from_millis(1));
    }
    let n = syncs(&store);
    assert!(
        (2..=21).contains(&n),
        "{n} fsyncs over {writes} writes in a second"
    );
}

#[test]
fn every_fsyncs_nothing_while_idle_or_after_close() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), every(10)).unwrap();
    thread::sleep(Duration::from_millis(100));
    assert_eq!(syncs(&store), 0, "before any write");
    store.set(key(b"a"), value(b"1")).unwrap();
    await_syncs(&store, 1);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(syncs(&store), 1, "idle after a write");

    store.set(key(b"b"), value(b"1")).unwrap();
    let inner = Arc::clone(&store.inner);
    store.close().unwrap();
    let closed = inner.log_syncs();
    assert!(inner.is_synced());
    thread::sleep(Duration::from_millis(100));
    assert_eq!(inner.log_syncs(), closed, "after close");
}

#[test]
fn every_makes_a_write_durable_within_its_interval_and_one_fsync() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), every(50)).unwrap();
    for n in 1..=3 {
        store.set(key(b"a"), value(b"1")).unwrap();
        assert!(!store.inner.is_synced());
        let took = await_syncs(&store, n);
        assert!(store.inner.is_synced());
        assert!(
            took >= Duration::from_millis(45) && took < Duration::from_secs(1),
            "durable {took:?} after the write"
        );
    }
}

/// The disk once power fails with nothing unsynced landing.
fn power_cut(fs: &MemFs) -> MemFs {
    let nothing = Cut {
        keep: 0,
        torn: Torn::Nothing,
        entries: 0,
        whole: None,
        blocks: None,
    };
    MemFs::after(&fs.disk(), nothing)
}

fn open_on(fs: &MemFs, sync: SyncMode) -> Store<MemFs> {
    Store::open_in(fs.clone(), Path::new("/db"), with_sync(sync)).unwrap()
}

fn get(store: &Store<MemFs>, k: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    Ok(store.get(&key(k))?.map(|v| v.as_bytes().to_vec()))
}

#[test]
fn a_write_outside_always_survives_a_power_cut_once_synced() {
    let fs = MemFs::new();
    let store = open_on(&fs, SyncMode::Never);
    store.set(key(b"a"), value(b"1")).unwrap();
    assert_eq!(
        get(&open_on(&power_cut(&fs), SyncMode::Never), b"a").unwrap(),
        None
    );
    store.sync().unwrap();
    assert_eq!(
        get(&open_on(&power_cut(&fs), SyncMode::Never), b"a").unwrap(),
        Some(b"1".to_vec())
    );
}

#[test]
fn dropping_a_store_syncs_it() {
    let fs = MemFs::new();
    let store = open_on(&fs, SyncMode::Never);
    store.set(key(b"a"), value(b"1")).unwrap();
    drop(store);
    assert_eq!(
        get(&open_on(&power_cut(&fs), SyncMode::Never), b"a").unwrap(),
        Some(b"1".to_vec())
    );
}

#[test]
fn a_failed_sync_poisons_reads_of_what_it_lost_and_a_reopen_has_the_last_sync() {
    let fs = MemFs::new();
    let store = open_on(&fs, SyncMode::Never);
    store.set(key(b"a"), value(b"1")).unwrap();
    store.set(key(b"c"), value(b"1")).unwrap();
    store.sync().unwrap();
    store.set(key(b"a"), value(b"2")).unwrap();
    store.set(key(b"b"), value(b"2")).unwrap();
    store.delete(key(b"c")).unwrap();
    fs.fail_one_sync_after(0);
    assert!(matches!(store.sync(), Err(Error::Io(_))));
    fs.fail_syncs(false);

    assert!(matches!(get(&store, b"a"), Err(Error::Poisoned)));
    assert!(matches!(get(&store, b"b"), Err(Error::Poisoned)));
    assert_eq!(get(&store, b"c").unwrap(), None);
    assert!(matches!(
        store.set(key(b"d"), value(b"1")),
        Err(Error::Poisoned)
    ));
    assert!(matches!(store.sync(), Err(Error::Poisoned)));
    drop(store);

    for fs in [power_cut(&fs), fs] {
        let store = open_on(&fs, SyncMode::Never);
        assert_eq!(get(&store, b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(get(&store, b"b").unwrap(), None);
        assert_eq!(get(&store, b"c").unwrap(), Some(b"1".to_vec()));
        store.verify().unwrap();
    }
}

#[test]
fn a_snapshot_reads_what_a_failed_sync_lost_as_poisoned_and_the_rest_as_it_was() {
    let fs = MemFs::new();
    let store = open_on(&fs, SyncMode::Never);
    store.set(key(b"a"), value(b"1")).unwrap();
    store.set(key(b"c"), value(b"1")).unwrap();
    store.sync().unwrap();
    let synced = store.snapshot();
    store.set(key(b"a"), value(b"2")).unwrap();
    store.set(key(b"b"), value(b"2")).unwrap();
    let unsynced = store.snapshot();
    fs.fail_one_sync_after(0);
    assert!(matches!(store.sync(), Err(Error::Io(_))));
    fs.fail_syncs(false);

    let read = |snapshot: &Snapshot<MemFs>, k: &[u8]| {
        Ok(snapshot.get(&key(k))?.map(|v| v.as_bytes().to_vec()))
    };
    assert!(matches!(read(&unsynced, b"a"), Err(Error::Poisoned)));
    assert!(matches!(read(&unsynced, b"b"), Err(Error::Poisoned)));
    assert_eq!(read(&unsynced, b"c").unwrap(), Some(b"1".to_vec()));
    let items: Vec<_> = unsynced
        .iter()
        .map(|item| item.map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec())))
        .collect();
    assert!(matches!(
        items[..2],
        [Err(Error::Poisoned), Err(Error::Poisoned)]
    ));
    assert_eq!(items[2].as_ref().unwrap(), &(b"c".to_vec(), b"1".to_vec()));
    assert_eq!(items.len(), 3);
    assert_eq!(read(&synced, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(read(&synced, b"b").unwrap(), None);
    drop(store);
    assert!(matches!(read(&unsynced, b"a"), Err(Error::Poisoned)));
    assert_eq!(read(&synced, b"a").unwrap(), Some(b"1".to_vec()));
}

#[test]
fn a_roll_syncs_the_segment_it_seals_before_the_next_exists() {
    let fs = MemFs::new();
    let options = Options {
        segment_bytes: 40,
        sync: SyncMode::Never,
        ..Options::default()
    };
    let store = Store::open_in(fs.clone(), Path::new("/db"), options).unwrap();
    store.set(key(b"a"), value(&[b'a'; 20])).unwrap();
    store.set(key(b"b"), value(&[b'b'; 20])).unwrap();
    assert_eq!(store.inner.segments().len(), 2);
    let store = Store::open_in(power_cut(&fs), Path::new("/db"), options).unwrap();
    assert_eq!(get(&store, b"a").unwrap(), Some(vec![b'a'; 20]));
    assert_eq!(get(&store, b"b").unwrap(), None);
}
