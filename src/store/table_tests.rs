//! Named tables (DESIGN.md, Tables).

use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::thread;

use super::commit::{Did, Write};
use super::*;
use crate::error::Field;
use crate::mem_fs::MemFs;
use crate::record::{Op, Place, Record, encode};
use crate::segment::{hint_name, log_name};

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn options() -> Options {
    Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 1 << 20,
        ..Options::default()
    }
}

fn open_with(fs: &MemFs, options: Options) -> Store<MemFs> {
    Store::open_in(fs.clone(), Path::new("/db"), options).unwrap()
}

fn open_on(fs: &MemFs) -> Store<MemFs> {
    open_with(fs, options())
}

fn get<F: Fs>(table: &Table<'_, F>, k: &[u8]) -> Option<Vec<u8>> {
    table.get(&key(k)).unwrap().map(|v| v.as_bytes().to_vec())
}

fn keys(iter: impl Iterator<Item = Result<(Key, Value), Error>>) -> Vec<Vec<u8>> {
    iter.map(|item| item.unwrap().0.as_bytes().to_vec())
        .collect()
}

fn names<F: Fs>(store: &Store<F>) -> Vec<Vec<u8>> {
    store
        .table_names()
        .iter()
        .map(|name| name.as_bytes().to_vec())
        .collect()
}

/// The bytes of records in the log, file headers aside.
fn log_len<F: Fs>(store: &Store<F>) -> u64 {
    store.segments().iter().map(|segment| segment.len()).sum()
}

/// What the disk was asked to do: writes, syncs and steps.
fn activity(fs: &MemFs) -> (u64, u64, u64) {
    let calls = fs.calls();
    (calls.written, calls.syncs, fs.steps())
}

#[test]
fn a_table_keeps_its_keys_apart_from_table_0_and_other_tables() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    let b = store.table("b").unwrap();
    store.set(key(b"k"), value(b"0")).unwrap();
    a.set(key(b"k"), value(b"a")).unwrap();
    b.set(key(b"k"), value(b"b")).unwrap();
    a.set(key(b"only a"), value(b"1")).unwrap();
    assert_eq!(get(&a, b"k"), Some(b"a".to_vec()));
    assert_eq!(get(&b, b"k"), Some(b"b".to_vec()));
    assert_eq!(store.get(&key(b"k")).unwrap().unwrap().as_bytes(), b"0");
    assert_eq!(get(&b, b"only a"), None);
    assert_eq!(keys(a.iter()), [b"k".to_vec(), b"only a".to_vec()]);
    assert_eq!(keys(store.iter()), [b"k".to_vec()]);
    assert_eq!((store.len(), a.len(), b.len()), (1, 2, 1));
    assert_eq!(names(&store), [b"a".to_vec(), b"b".to_vec()]);
    drop(store);

    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    assert_eq!(a.id(), 3);
    assert_eq!(get(&a, b"k"), Some(b"a".to_vec()));
    assert_eq!(keys(a.iter()), [b"k".to_vec(), b"only a".to_vec()]);
    assert_eq!(keys(store.iter()), [b"k".to_vec()]);
    store.verify().unwrap();
}

#[test]
fn a_create_writes_the_name_and_the_next_id_in_one_batch() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let before = log_len(&store);
    let a = store.table("a").unwrap();
    assert_eq!(log_len(&store) - before, 83);
    assert_eq!(a.id(), 3);
    let b = store.table("b").unwrap();
    assert_eq!(b.id(), 4);
    let again = store.table("a").unwrap();
    assert_eq!(again.id(), 3);
    assert_eq!(log_len(&store) - before, 166);
    a.set(key(b"k"), value(b"v")).unwrap();
    assert_eq!(log_len(&store) - before, 166 + 22);
}

#[test]
fn len_and_is_empty_count_their_own_table() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    for k in [b"1", b"2", b"3"] {
        a.set(key(k), value(b"v")).unwrap();
    }
    assert_eq!((store.len(), store.is_empty()), (0, true));
    assert_eq!((a.len(), a.is_empty()), (3, false));
    assert!(store.snapshot().is_empty());
    assert_eq!(a.snapshot().len(), 3);
    store.set(key(b"0"), value(b"v")).unwrap();
    assert_eq!((store.len(), store.is_empty()), (1, false));
    drop(store);
    let store = open_on(&fs);
    assert_eq!(store.len(), 1);
    assert_eq!(store.table("a").unwrap().len(), 3);
}

#[test]
fn opening_a_table_that_exists_touches_no_file() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.table("a").unwrap();
    let before = activity(&fs);
    assert_eq!(store.table("a").unwrap().id(), 3);
    assert_eq!(activity(&fs), before);
}

#[test]
fn a_poisoned_store_opens_its_tables_and_creates_none() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store
        .table("a")
        .unwrap()
        .set(key(b"k"), value(b"v"))
        .unwrap();
    fs.fail_syncs(true);
    assert!(store.set(key(b"x"), value(b"x")).is_err());
    fs.fail_syncs(false);
    let before = activity(&fs);
    let a = store.table("a").unwrap();
    assert_eq!(get(&a, b"k"), Some(b"v".to_vec()));
    assert!(matches!(store.table("b"), Err(Error::Poisoned)));
    assert_eq!(activity(&fs), before);
    assert_eq!(names(&store), [b"a".to_vec()]);
}

#[test]
fn a_table_name_is_checked_as_a_key() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    assert!(matches!(store.table(""), Err(Error::EmptyKey)));
    assert!(matches!(
        store.table([7u8; 1025]),
        Err(Error::TooLarge {
            field: Field::Key,
            len: 1025,
            max: 1024
        })
    ));
    assert!(matches!(store.drop_table(""), Err(Error::EmptyKey)));
    assert_eq!(store.table([7u8; 1024]).unwrap().id(), 3);
}

#[test]
fn table_names_are_in_byte_order() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for name in ["b", "a", "ab", "\u{1}"] {
        store.table(name).unwrap();
    }
    assert_eq!(
        names(&store),
        [
            b"\x01".to_vec(),
            b"a".to_vec(),
            b"ab".to_vec(),
            b"b".to_vec()
        ]
    );
}

#[test]
fn a_drop_or_rename_that_changes_nothing_touches_no_file() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.table("a").unwrap();
    store.table("b").unwrap();
    let before = activity(&fs);
    store.drop_table("missing").unwrap();
    assert!(matches!(
        store.rename_table("missing", "c"),
        Err(Error::NoSuchTable)
    ));
    assert!(matches!(
        store.rename_table("a", "b"),
        Err(Error::TableExists)
    ));
    store.rename_table("a", "a").unwrap();
    assert_eq!(activity(&fs), before);
    assert_eq!(names(&store), [b"a".to_vec(), b"b".to_vec()]);
}

#[test]
fn a_dropped_table_reads_empty_and_refuses_writes_and_its_name_makes_a_new_one() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let old = store.table("a").unwrap();
    old.set(key(b"k"), value(b"v")).unwrap();
    old.set(key(b"j"), value(b"v")).unwrap();
    store.drop_table("a").unwrap();
    assert_eq!(get(&old, b"k"), None);
    assert_eq!((old.len(), old.is_empty()), (0, true));
    assert!(keys(old.iter()).is_empty());
    assert!(old.first().unwrap().is_none());
    for refused in [
        old.set(key(b"k"), value(b"v")),
        old.delete(key(b"k")),
        old.delete(key(b"never")),
        old.pop_first().map(|_| ()),
        old.pop_last().map(|_| ()),
        old.retain(|_, _| true),
        store.write({
            let mut batch = Batch::new();
            batch.set(key(b"0"), value(b"0"));
            batch.set_in(&old, key(b"k"), value(b"v"));
            batch
        }),
    ] {
        assert!(matches!(refused, Err(Error::NoSuchTable)), "{refused:?}");
    }
    assert_eq!(store.get(&key(b"0")).unwrap(), None);
    assert!(names(&store).is_empty());
    let new = store.table("a").unwrap();
    assert_eq!((old.id(), new.id()), (3, 4));
    assert_eq!(get(&new, b"k"), None);
    new.set(key(b"n"), value(b"new")).unwrap();
    assert_eq!(get(&old, b"n"), None);
    drop(store);

    let store = open_on(&fs);
    let new = store.table("a").unwrap();
    assert_eq!(new.id(), 4);
    assert_eq!(keys(new.iter()), [b"n".to_vec()]);
    assert_eq!(store.table("b").unwrap().id(), 5);
    store.verify().unwrap();
}

#[test]
fn drop_table_is_idempotent() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.table("a").unwrap();
    store.drop_table("a").unwrap();
    let before = activity(&fs);
    store.drop_table("a").unwrap();
    assert_eq!(activity(&fs), before);
}

#[test]
fn a_drop_counts_its_tables_records_as_dead() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    for i in 0..10u8 {
        a.set(key(&[b'k', b'0' + i]), value(b"v")).unwrap();
    }
    let dead = store.dead();
    store.drop_table("a").unwrap();
    assert_eq!(store.dead() - dead, 10 * 23 + 25 + 21);
    drop(store);
    let store = open_on(&fs);
    assert_eq!(store.dead() - dead, 10 * 23 + 25 + 21);
}

/// Drops a table "a" of ten keys, running `between` after the drop is
/// published and before its records are counted dead. Returns the dead
/// bytes before the drop.
fn dropped_across(
    fs: &MemFs,
    between: impl Fn(&Inner<MemFs>) + Send + Sync + 'static,
) -> (Store<MemFs>, u64) {
    let store = open_on(fs);
    let a = store.table("a").unwrap();
    for i in 0..10u8 {
        a.set(key(&[b'k', b'0' + i]), value(b"v")).unwrap();
    }
    let dead = store.dead();
    store.on_phase(move |inner, now| {
        if now == Phase::Dropped {
            between(inner);
        }
    });
    store.drop_table("a").unwrap();
    (store, dead)
}

/// `verify` while a drop's dead bytes are still being added waits for
/// them, instead of finding every segment's dead bytes short.
#[test]
fn verify_during_a_drop_waits_for_its_dead_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(tmp.path()).unwrap();
    let a = store.table("a").unwrap();
    for i in 0..10u8 {
        a.set(key(&[b'k', b'0' + i]), value(b"v")).unwrap();
    }
    let (published, held) = std::sync::mpsc::channel();
    let published = std::sync::Mutex::new(published);
    store.on_phase(move |_, now| {
        if now == Phase::Dropped {
            published.lock().unwrap().send(()).unwrap();
            // Time for a verify that does not wait to finish first.
            thread::sleep(std::time::Duration::from_millis(100));
        }
    });
    let store = &store;
    thread::scope(|scope| {
        let verified = scope.spawn(move || {
            held.recv().unwrap();
            store.verify()
        });
        store.drop_table("a").unwrap();
        assert_eq!(format!("{:?}", verified.join().unwrap()), "Ok(())");
    });
}

#[test]
fn a_recount_between_a_drop_and_its_walk_counts_the_tables_records_once() {
    let fs = MemFs::new();
    let (store, dead) = dropped_across(&fs, |inner| {
        inner
            .count_dead(&inner.compacting(), &inner.writer())
            .unwrap();
    });
    assert_eq!(store.dead() - dead, 10 * 23 + 25 + 21);
}

/// A compaction waits for a drop's walk before it removes what it
/// cleaned, so a segment it lists again after a failed removal is listed
/// after the walk.
#[test]
fn a_segment_listed_again_after_a_drop_is_dead_no_more_than_its_length() {
    let fs = MemFs::new();
    let (store, _) = dropped_across(&fs, |_| {});
    fs.fail_removes_after(0);
    store.compact().unwrap_err();
    let dead: Vec<(u64, u64)> = store
        .segments()
        .iter()
        .map(|s| (s.len(), s.dead()))
        .collect();
    assert_eq!(dead, [(83 + 230 + 21, 83 + 230 + 21), (31, 0)]);
}

#[test]
fn compaction_copies_no_record_of_a_dropped_table() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"v")).unwrap();
    a.set(key(b"j"), value(b"v")).unwrap();
    a.delete(key(b"j")).unwrap();
    let b = store.table("b").unwrap();
    b.set(key(b"k"), value(b"v")).unwrap();
    store.drop_table("a").unwrap();
    store.compact().unwrap();
    // The counter, b's name and b's key.
    assert_eq!(log_len(&store), 31 + 25 + 22);
    assert_eq!(store.dead(), 0);
    drop(store);
    let store = open_on(&fs);
    assert_eq!(names(&store), [b"b".to_vec()]);
    assert_eq!(get(&store.table("b").unwrap(), b"k"), Some(b"v".to_vec()));
    assert_eq!(store.table("c").unwrap().id(), 5);
    store.verify().unwrap();
}

#[test]
fn compaction_moves_every_tables_keys() {
    let fs = MemFs::new();
    let store = open_with(
        &fs,
        Options {
            segment_bytes: 64,
            ..options()
        },
    );
    let a = store.table("a").unwrap();
    for i in 0..20u8 {
        a.set(key(&[i]), value(&[i])).unwrap();
        store.set(key(&[i]), value(&[i, i])).unwrap();
        a.set(key(&[i]), value(&[i, 1])).unwrap();
    }
    store.compact().unwrap();
    for i in 0..20u8 {
        assert_eq!(get(&a, &[i]), Some(vec![i, 1]));
        assert_eq!(store.get(&key(&[i])).unwrap().unwrap().as_bytes(), [i, i]);
    }
    store.verify().unwrap();
    drop(store);
    let store = open_on(&fs);
    assert_eq!(store.table("a").unwrap().len(), 20);
    store.verify().unwrap();
}

#[test]
fn a_rename_keeps_the_keys_and_the_handles() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"v")).unwrap();
    let before = log_len(&store);
    store.rename_table("a", "b").unwrap();
    assert_eq!(log_len(&store) - before, 73);
    assert_eq!(names(&store), [b"b".to_vec()]);
    assert_eq!(get(&a, b"k"), Some(b"v".to_vec()));
    a.set(key(b"j"), value(b"w")).unwrap();
    let b = store.table("b").unwrap();
    assert_eq!(b.id(), 3);
    assert_eq!(keys(b.iter()), [b"j".to_vec(), b"k".to_vec()]);
    assert_eq!(store.table("a").unwrap().id(), 4);
    drop(store);
    let store = open_on(&fs);
    assert_eq!(names(&store), [b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(store.table("b").unwrap().len(), 2);
    store.verify().unwrap();
}

#[test]
fn a_table_pops_and_retains_its_own_keys() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    store.set(key(b"0"), value(b"0")).unwrap();
    for k in [b"b", b"c", b"d", b"e"] {
        a.set(key(k), value(k)).unwrap();
    }
    assert_eq!(a.pop_first().unwrap().unwrap().0.as_bytes(), b"b");
    assert_eq!(a.pop_last().unwrap().unwrap().0.as_bytes(), b"e");
    a.retain(|k, _| k.as_bytes() == b"c").unwrap();
    assert_eq!(keys(a.iter()), [b"c".to_vec()]);
    assert_eq!(keys(store.iter()), [b"0".to_vec()]);
    assert_eq!(store.pop_first().unwrap().unwrap().0.as_bytes(), b"0");
    assert_eq!(keys(a.iter()), [b"c".to_vec()]);
}

#[test]
fn a_snapshot_reads_every_table_as_of_when_it_was_taken() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"old")).unwrap();
    let snapshot = store.snapshot();
    a.set(key(b"k"), value(b"new")).unwrap();
    a.set(key(b"j"), value(b"new")).unwrap();
    let b = store.table("b").unwrap();
    b.set(key(b"k"), value(b"b")).unwrap();
    store.drop_table("a").unwrap();
    let then = snapshot.table(&a);
    assert_eq!(then.get(&key(b"k")).unwrap().unwrap().as_bytes(), b"old");
    assert_eq!(keys(then.iter()), [b"k".to_vec()]);
    assert_eq!(then.len(), 1);
    assert!(snapshot.table(&b).is_empty());
    assert!(snapshot.is_empty());
}

#[test]
fn a_batch_across_tables_is_one_append_seen_all_or_none() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    let b = store.table("b").unwrap();
    let mut batch = Batch::new();
    batch
        .set(key(b"k"), value(b"0"))
        .set_in(&a, key(b"k"), value(b"a"))
        .set_in(&b, key(b"k"), value(b"b"))
        .delete_in(&b, key(b"k"));
    let syncs = fs.calls().syncs;
    store.write(batch).unwrap();
    assert_eq!(fs.calls().syncs - syncs, 1);
    assert_eq!(get(&a, b"k"), Some(b"a".to_vec()));
    assert_eq!(get(&b, b"k"), None);
    assert_eq!(store.get(&key(b"k")).unwrap().unwrap().as_bytes(), b"0");
}

#[test]
fn a_reader_sees_a_batch_across_tables_all_or_none() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), options()).unwrap();
    let a = store.table("a").unwrap();
    let b = store.table("b").unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..300u32 {
                let mut batch = Batch::new();
                batch.set_in(&a, key(b"k"), value(&i.to_be_bytes()));
                batch.set_in(&b, key(b"k"), value(&i.to_be_bytes()));
                store.write(batch).unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        while !done.load(Ordering::Relaxed) {
            let snapshot = store.snapshot();
            let read = |table| {
                snapshot
                    .table(table)
                    .get(&key(b"k"))
                    .unwrap()
                    .map(|v| v.as_bytes().to_vec())
            };
            assert_eq!(read(&a), read(&b));
        }
    });
}

#[test]
#[should_panic(expected = "a batch of two stores' tables")]
fn a_batch_of_two_stores_tables_panics() {
    let (one, two) = (MemFs::new(), MemFs::new());
    let (one, two) = (open_on(&one), open_on(&two));
    let (a, b) = (one.table("a").unwrap(), two.table("a").unwrap());
    let mut batch = Batch::new();
    batch.set_in(&a, key(b"k"), value(b"v"));
    batch.set_in(&b, key(b"k"), value(b"v"));
}

#[test]
#[should_panic(expected = "a batch holds another store's table")]
fn writing_another_stores_batch_panics() {
    let (one, two) = (MemFs::new(), MemFs::new());
    let (one, two) = (open_on(&one), open_on(&two));
    let a = one.table("a").unwrap();
    let mut batch = Batch::new();
    batch.set_in(&a, key(b"k"), value(b"v"));
    let _ = two.write(batch);
}

#[test]
#[should_panic(expected = "a table of another store")]
fn a_snapshot_of_another_stores_table_panics() {
    let (one, two) = (MemFs::new(), MemFs::new());
    let (one, two) = (open_on(&one), open_on(&two));
    let a = one.table("a").unwrap();
    two.snapshot().table(&a);
}

#[test]
#[should_panic(expected = "a table of another store")]
fn a_transactions_view_of_another_stores_table_panics() {
    let (one, two) = (MemFs::new(), MemFs::new());
    let (one, two) = (open_on(&one), open_on(&two));
    let a = one.table("a").unwrap();
    two.transaction().table(&a);
}

#[test]
fn a_transaction_reads_and_writes_tables_and_commits_them_together() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"1")).unwrap();
    a.set(key(b"j"), value(b"2")).unwrap();
    let mut tx = store.transaction();
    let later = store.table("later").unwrap();
    later.set(key(b"k"), value(b"x")).unwrap();
    {
        let mut ta = tx.table(&a);
        assert_eq!(ta.get(&key(b"k")).unwrap().unwrap().as_bytes(), b"1");
        assert_eq!(ta.pop_first().unwrap().unwrap().0.as_bytes(), b"j");
        ta.set(key(b"n"), value(b"3"));
        assert_eq!(keys(ta.iter()), [b"k".to_vec(), b"n".to_vec()]);
    }
    assert!(tx.table(&later).get(&key(b"m")).unwrap().is_none());
    tx.table(&later).set(key(b"m"), value(b"4"));
    tx.set(key(b"0"), value(b"0"));
    assert!(tx.get(&key(b"k")).unwrap().is_none());
    tx.commit().unwrap();
    assert_eq!(keys(a.iter()), [b"k".to_vec(), b"n".to_vec()]);
    assert_eq!(keys(later.iter()), [b"k".to_vec(), b"m".to_vec()]);
    assert_eq!(keys(store.iter()), [b"0".to_vec()]);
}

#[test]
fn a_read_of_one_table_does_not_conflict_with_a_write_of_another() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    let b = store.table("b").unwrap();
    let mut tx = store.transaction();
    assert!(tx.table(&a).get(&key(b"k")).unwrap().is_none());
    assert!(keys(tx.table(&a).iter()).is_empty());
    b.set(key(b"k"), value(b"v")).unwrap();
    store.set(key(&[3, b'k']), value(b"v")).unwrap();
    tx.set(key(b"out"), value(b"v"));
    tx.commit().unwrap();

    let mut tx = store.transaction();
    assert!(tx.table(&a).get(&key(b"k")).unwrap().is_none());
    a.set(key(b"k"), value(b"v")).unwrap();
    tx.set(key(b"out"), value(b"w"));
    assert!(matches!(tx.commit(), Err(Error::Conflict)));
}

#[test]
fn a_drop_of_a_table_a_transaction_read_a_key_of_conflicts_with_it() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"v")).unwrap();
    let mut tx = store.transaction();
    assert!(tx.table(&a).get(&key(b"k")).unwrap().is_some());
    store.drop_table("a").unwrap();
    tx.set(key(b"out"), value(b"v"));
    assert!(matches!(tx.commit(), Err(Error::Conflict)));
    assert_eq!(store.get(&key(b"out")).unwrap(), None);
}

#[test]
fn a_drop_of_a_table_a_transaction_read_an_empty_range_of_conflicts_with_it() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let empty = store.table("empty").unwrap();
    let mut tx = store.transaction();
    assert!(keys(tx.table(&empty).range(&b"a"[..]..&b"z"[..])).is_empty());
    store.drop_table("empty").unwrap();
    tx.set(key(b"out"), value(b"v"));
    assert!(matches!(tx.commit(), Err(Error::Conflict)));
    assert_eq!(store.get(&key(b"out")).unwrap(), None);
}

#[test]
fn a_commit_to_a_dropped_table_is_no_such_table_before_conflict() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    let mut tx = store.transaction();
    assert!(tx.table(&a).get(&key(b"k")).unwrap().is_none());
    tx.table(&a).set(key(b"k"), value(b"v"));
    store.drop_table("a").unwrap();
    assert!(matches!(tx.commit(), Err(Error::NoSuchTable)));
}

fn name(bytes: &[u8]) -> Key {
    key(bytes)
}

#[test]
fn a_group_sees_its_own_creates_and_drops_in_order() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(b"v")).unwrap();
    let set = |table: u32| {
        Write::One(Op::Set {
            table,
            key: key(b"k"),
            value: value(b"w"),
            compressed: false,
        })
    };
    let results = store.commit(&[
        Write::Drop { name: name(b"a") },
        set(3),
        Write::Create { name: name(b"a") },
        Write::Create { name: name(b"a") },
        Write::Create { name: name(b"c") },
        Write::Rename {
            from: name(b"c"),
            to: name(b"a"),
        },
        Write::Rename {
            from: name(b"c"),
            to: name(b"d"),
        },
        set(4),
    ]);
    let did: Vec<String> = results
        .into_iter()
        .map(|result| match result {
            Ok(done) => match done.did {
                Did::Created(id) => format!("created {id}"),
                Did::Dropped(keys) => format!("dropped {keys:?}"),
                Did::Wrote => "wrote".into(),
                Did::Popped(_) => "popped".into(),
            },
            Err(err) => format!("{err:?}"),
        })
        .collect();
    assert_eq!(
        did,
        [
            "dropped Some(1)",
            "NoSuchTable",
            "created 4",
            "created 4",
            "created 5",
            "TableExists",
            "wrote",
            "wrote",
        ]
    );
    assert_eq!(names(&store), [b"a".to_vec(), b"d".to_vec()]);
    assert_eq!(get(&store.table("a").unwrap(), b"k"), Some(b"w".to_vec()));
    drop(store);
    let store = open_on(&fs);
    assert_eq!(names(&store), [b"a".to_vec(), b"d".to_vec()]);
    assert_eq!(store.table("d").unwrap().id(), 5);
    store.verify().unwrap();
}

#[test]
fn opening_a_name_dropped_earlier_in_the_group_creates_a_new_table() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.table("a").unwrap();
    let before = log_len(&store);
    let results = store.commit(&[
        Write::Drop { name: name(b"a") },
        Write::Create { name: name(b"a") },
    ]);
    let ids: Vec<Option<u32>> = results
        .into_iter()
        .map(|result| match result.unwrap().did {
            Did::Created(id) => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(ids, [None, Some(4)]);
    // A batch of the drop's Delete, then the create's two Sets.
    assert_eq!(log_len(&store) - before, 27 + 21 + 25 + 31);
}

#[test]
fn ids_take_more_bytes_past_each_leb128_boundary() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let long = [b'k'; 1024];
    let mut handles = Vec::new();
    for i in 3..=16_384u32 {
        let table = store.table(i.to_be_bytes()).unwrap();
        assert_eq!(table.id(), i);
        if [127, 128, 16_383, 16_384].contains(&i) {
            let before = log_len(&store);
            table.set(key(&long), value(b"v")).unwrap();
            let prefix = if i < 128 {
                1
            } else if i < 16_384 {
                2
            } else {
                3
            };
            assert_eq!(log_len(&store) - before, 19 + prefix + 1024 + 1);
            handles.push(i);
        }
    }
    let check = |store: &Store<MemFs>| {
        for &i in &handles {
            let table = store.table(i.to_be_bytes()).unwrap();
            assert_eq!(table.id(), i);
            assert_eq!(get(&table, &long), Some(b"v".to_vec()), "{i}");
        }
    };
    drop(store);
    let store = open_on(&fs);
    check(&store);
    store.compact().unwrap();
    drop(store);
    let store = open_on(&fs);
    check(&store);
    store.verify().unwrap();
}

#[test]
fn a_thousand_tables_of_a_key_each_survive_compaction_and_reopens() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for i in 0..1000u32 {
        let table = store.table(format!("t{i}")).unwrap();
        table.set(key(b"k"), value(&i.to_le_bytes())).unwrap();
    }
    let check = |store: &Store<MemFs>| {
        assert_eq!(store.table_names().len(), 1000);
        for i in 0..1000u32 {
            let table = store.table(format!("t{i}")).unwrap();
            assert_eq!(get(&table, b"k"), Some(i.to_le_bytes().to_vec()));
        }
    };
    drop(store);
    let store = open_on(&fs);
    check(&store);
    store.compact().unwrap();
    check(&store);
    drop(store);
    let store = open_on(&fs);
    check(&store);
    store.verify().unwrap();
}

#[test]
fn a_table_0_key_that_starts_like_a_tables_id_stays_table_0s() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.set(key(&[3, b'k']), value(b"v")).unwrap();
    store.set(key(&[0, 0, 0, 3, b'k']), value(b"v")).unwrap();
    drop(store);
    let store = open_on(&fs);
    assert_eq!(keys(store.iter()), [vec![0, 0, 0, 3, b'k'], vec![3, b'k']]);
    assert!(store.table_names().is_empty());
    let a = store.table("a").unwrap();
    assert_eq!(a.id(), 3);
    assert_eq!(get(&a, b"k"), None);
    store.verify().unwrap();
}

/// A catalog's records: the next id, then each name and its id.
fn catalog(next: u32, names: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut log = Vec::new();
    let set = |table, k: &[u8], v: &[u8]| Record::Set {
        table,
        key: key(k),
        value: value(v),
        compressed: false,
    };
    encode(
        &set(2, b"next_id", &next.to_le_bytes()),
        Place::Top,
        0,
        &mut log,
    );
    for (name, id) in names {
        let at = log.len() as u64;
        encode(&set(1, name, id), Place::Top, at, &mut log);
    }
    log
}

#[test]
fn a_catalog_no_tally_writes_fails_open() {
    let three = &3u32.to_le_bytes()[..];
    for (next, catalogued, offset) in [
        (4, vec![(&b"a"[..], three)], None),
        (4, vec![(&b"a"[..], &[3, 0, 0][..])], Some(31)),
        (4, vec![(&b"a"[..], &2u32.to_le_bytes()[..])], Some(31)),
        (4, vec![(&b"a"[..], &4u32.to_le_bytes()[..])], Some(31)),
        (
            5,
            vec![(&b"a"[..], three), (&b"b"[..], three)],
            Some(31 + 25),
        ),
        (2, vec![], Some(0)),
    ] {
        let fs = MemFs::new();
        let mut file = crate::segment::file_header(0).to_vec();
        file.extend_from_slice(&catalog(next, &catalogued));
        fs.create_dir(Path::new("/db")).unwrap();
        fs.put(&Path::new("/db").join(log_name(0)), &file);
        let opened = Store::open_in(fs.clone(), Path::new("/db"), options());
        match offset {
            None => assert_eq!(names(&opened.unwrap()), [b"a".to_vec()]),
            Some(offset) => assert!(
                matches!(
                    opened,
                    Err(Error::Corruption {
                        offset: at,
                        reason: CorruptionReason::Catalog
                    }) if at == offset
                ),
                "{next} {catalogued:?}"
            ),
        }
    }
}

/// Segments of 64 bytes: each create, and each 40-byte value, starts one.
fn small() -> Options {
    Options {
        segment_bytes: 64,
        ..options()
    }
}

fn clean_only<F: Fs>(store: &Store<F>, base: u64) {
    assert!(store.clean(&store.compacting(), |_| vec![base]).unwrap());
}

#[test]
fn a_tables_records_before_the_catalog_set_naming_it_are_kept() {
    let fs = MemFs::new();
    let store = open_with(&fs, small());
    store.set(key(b"x"), value(&[0; 40])).unwrap();
    let a = store.table("a").unwrap();
    let catalog = store.entry(1, b"a").unwrap().unwrap();
    a.set(key(b"k"), value(&[1; 40])).unwrap();
    store.set(key(b"x"), value(b"new")).unwrap();
    let base = store.segments()[segment_of(&store.segments(), &catalog).unwrap()].base;
    clean_only(&store, base);
    assert!(store.entry(1, b"a").unwrap().unwrap().offset > a_offset(&store, &a));
    drop(store);
    let store = open_with(&fs, small());
    assert_eq!(get(&store.table("a").unwrap(), b"k"), Some(vec![1; 40]));
    store.verify().unwrap();
}

fn a_offset<F: Fs>(store: &Store<F>, a: &Table<'_, F>) -> u64 {
    store.entry(a.id(), b"k").unwrap().unwrap().offset
}

#[test]
fn a_catalog_delete_stays_while_a_kept_segment_holds_the_set_it_hides() {
    let fs = MemFs::new();
    let store = open_with(&fs, small());
    store
        .table("a")
        .unwrap()
        .set(key(b"k"), value(&[1; 40]))
        .unwrap();
    store.set(key(b"y"), value(&[0; 40])).unwrap();
    store.drop_table("a").unwrap();
    let dropped_in = store.active().base;
    store.set(key(b"y"), value(b"new")).unwrap();
    store.set(key(b"z"), value(&[0; 40])).unwrap();
    clean_only(&store, dropped_in);
    drop(store);
    let store = open_with(&fs, small());
    assert!(store.table_names().is_empty());
    store.verify().unwrap();
}

#[test]
fn a_dropped_tables_deletes_are_not_carried() {
    let fs = MemFs::new();
    let store = open_with(&fs, small());
    let a = store.table("a").unwrap();
    a.set(key(b"k"), value(&[1; 40])).unwrap();
    store.set(key(b"y"), value(b"0")).unwrap();
    a.delete(key(b"k")).unwrap();
    let deleted_in = store.active().base;
    store.drop_table("a").unwrap();
    store.set(key(b"z"), value(&[0; 40])).unwrap();
    assert_eq!(store.active().len(), 21 + 21 + 60);
    clean_only(&store, deleted_in);
    // `z`, and the drop's Delete: the Set naming `a` is in a kept segment.
    assert_eq!(store.segments().last().unwrap().len(), 60 + 21);
    drop(store);
    let store = open_with(&fs, small());
    assert!(store.table_names().is_empty());
    let a = store.table("a").unwrap();
    assert_eq!(a.id(), 4);
    assert!(a.is_empty());
    store.verify().unwrap();
}

/// Where a compaction has copied the records and holds nothing, before
/// its repoint: the copy under its segment's name and not yet listed, so a
/// write starts a segment past it, and listed, so a write lands after it.
const BEFORE_REPOINT: [Phase; 2] = [Phase::Renamed, Phase::Copied];

/// A store with table 0's `z` and table `a`'s `k1` and `k2`, compacted
/// whole, with `change` run at `phase`.
fn compacted_across(phase: Phase, change: impl Fn(&Inner<MemFs>) + Send + Sync + 'static) -> MemFs {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.set(key(b"z"), value(b"0")).unwrap();
    let a = store.table("a").unwrap();
    a.set(key(b"k1"), value(b"v")).unwrap();
    a.set(key(b"k2"), value(b"v")).unwrap();
    let done = AtomicBool::new(false);
    store.on_phase(move |inner, now| {
        if now == phase && !done.swap(true, Ordering::Relaxed) {
            change(inner);
        }
    });
    store.compact().unwrap();
    store.verify().unwrap();
    fs
}

#[test]
fn a_drop_between_a_compactions_copy_and_its_repoint_stays_dropped() {
    for phase in BEFORE_REPOINT {
        let fs = compacted_across(phase, |inner| inner.drop_table(b"a").unwrap());
        let store = open_on(&fs);
        assert!(store.table_names().is_empty(), "{phase:?}");
        // The copies of `a`'s keys and name, and the drop's Delete.
        assert_eq!(store.dead(), 23 + 23 + 25 + 21, "{phase:?}");
        let a = store.table("a").unwrap();
        assert_eq!(a.id(), 4);
        assert!(a.is_empty());
        store.verify().unwrap();
    }
}

#[test]
fn a_rename_between_a_compactions_copy_and_its_repoint_keeps_one_name() {
    for phase in BEFORE_REPOINT {
        let fs = compacted_across(phase, |inner| inner.rename_table(b"a", b"b").unwrap());
        let store = open_on(&fs);
        assert_eq!(names(&store), [b"b".to_vec()], "{phase:?}");
        let b = store.table("b").unwrap();
        assert_eq!(b.id(), 3);
        assert_eq!(keys(b.iter()), [b"k1".to_vec(), b"k2".to_vec()]);
        store.verify().unwrap();
    }
}

#[test]
fn a_create_between_a_compactions_copy_and_its_repoint_takes_the_next_id() {
    for phase in BEFORE_REPOINT {
        let fs = compacted_across(phase, |inner| {
            let c = inner.table(b"c").unwrap();
            assert_eq!(c.id(), 4);
            c.set(key(b"k"), value(b"c")).unwrap();
        });
        let store = open_on(&fs);
        assert_eq!(names(&store), [b"a".to_vec(), b"c".to_vec()], "{phase:?}");
        let c = store.table("c").unwrap();
        assert_eq!(c.id(), 4);
        assert_eq!(get(&c, b"k"), Some(b"c".to_vec()));
        assert_eq!(
            keys(store.table("a").unwrap().iter()),
            [b"k1".to_vec(), b"k2".to_vec()]
        );
        assert_eq!(store.table("d").unwrap().id(), 5);
        store.verify().unwrap();
    }
}

#[test]
fn a_named_tables_keys_read_back_through_a_hint() {
    let fs = MemFs::new();
    let store = open_with(&fs, small());
    let a = store.table("a").unwrap();
    a.set(key(b"k1"), value(&[1; 40])).unwrap();
    a.set(key(b"k2"), value(&[2; 40])).unwrap();
    store.set(key(b"z"), value(b"0")).unwrap();
    let bases: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    assert_eq!(bases, [0, 83, 207]);
    drop(store);
    let read = || fs.bytes_read(&Path::new("/db").join(log_name(83)));
    let before = read();
    let store = open_with(&fs, small());
    // The segment's header: its hint holds the rest.
    assert_eq!(read() - before, 17);
    let a = store.table("a").unwrap();
    assert_eq!(keys(a.iter()), [b"k1".to_vec(), b"k2".to_vec()]);
    assert_eq!(get(&a, b"k2"), Some(vec![2; 40]));
    assert_eq!(keys(store.iter()), [b"z".to_vec()]);
    store.verify().unwrap();
}

/// Table 0's `[3, k]` and table 3's `k` have the same bytes on disk.
#[test]
fn a_carried_delete_is_of_its_own_table() {
    let fs = MemFs::new();
    let store = open_with(&fs, small());
    let a = store.table("a").unwrap();
    assert_eq!(a.id(), 3);
    store.set(key(&[3, b'k']), value(&[0; 45])).unwrap();
    a.set(key(b"k"), value(&[1; 44])).unwrap();
    a.delete(key(b"k")).unwrap();
    let deleted_in = store.active().base;
    store.set(key(b"y"), value(&[0; 45])).unwrap();
    store.set(key(b"z"), value(b"0")).unwrap();
    clean_only(&store, deleted_in);
    // `y`, and `a`'s Delete: the Set it hides is in a kept segment.
    assert_eq!(store.segments().last().unwrap().len(), 65 + 21);
    drop(store);
    let store = open_with(&fs, small());
    assert_eq!(get(&store.table("a").unwrap(), b"k"), None);
    assert_eq!(
        store.get(&key(&[3, b'k'])).unwrap().unwrap().as_bytes(),
        [0; 45]
    );
    store.verify().unwrap();
}

/// A store as main wrote it before tables: `a` = `hi`, then a batch of
/// `b` = `x` and a delete of `a`, then `c` = `yy`, in segments of 40 bytes,
/// so the first is sealed with a hint.
const MAIN_SEGMENT_0: [u8; 107] = [
    0x54, 0x4c, 0x59, 0x53, // "TLYS"
    0x04, // version
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // base: 0
    0x50, 0x3c, 0x48, 0x7c, // CRC32C of the 13 bytes before
    0x17, 0x19, 0x2e, 0x26, // header checksum
    0x09, // type: Set, synced
    0x01, 0x00, 0x02, 0x00, 0x00, 0x00, // key_len 1, value_len 2
    0x31, 0x8d, 0xe2, 0x77, 0x90, 0x61, 0xc1, 0x8f, // payload checksum
    0x61, 0x68, 0x69, // "a", "hi"
    0xdc, 0xbf, 0xc1, 0x46, // header checksum
    0x0b, // type: Batch, synced
    0x00, 0x00, 0x08, 0x00, 0x00, 0x00, // key_len 0, value_len 8
    0x36, 0x56, 0x8a, 0x46, 0xf1, 0x75, 0xde, 0xf8, // payload checksum
    0x29, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // 41 bytes of records in the batch
    0xf9, 0x3a, 0xdb, 0xc2, // header checksum
    0x41, // type: Set, in a batch
    0x01, 0x00, 0x01, 0x00, 0x00, 0x00, // key_len 1, value_len 1
    0xe4, 0x25, 0x26, 0x84, 0xd9, 0x9d, 0x2c, 0x76, // payload checksum
    0x62, 0x78, // "b", "x"
    0xfb, 0xfd, 0x0f, 0x59, // header checksum
    0x42, // type: Delete, in a batch
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, // key_len 1, value_len 0
    0x3c, 0xfc, 0xcb, 0xb4, 0x45, 0x84, 0x2f, 0x8c, // payload checksum
    0x61, // "a"
];

const MAIN_HINT_0: [u8; 60] = [
    0x54, 0x4c, 0x59, 0x48, // "TLYH"
    0x04, // version
    0x01, 0x01, 0x00, 0x02, 0x00, 0x00, 0x00, 0x61, // Set, 1, 2, "a"
    0x03, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, // Batch, 0, 8
    0x41, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x62, // Set in a batch, 1, 1, "b"
    0x42, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x61, // Delete in a batch, 1, 0, "a"
    2, 0, 0, 0, 0, 0, 0, 0, // Set entries
    90, 0, 0, 0, 0, 0, 0, 0, // log_len
    0x0e, 0x15, 0xda, 0x30, 0xdf, 0x8a, 0xc2, 0x8e, // CRC64 of the bytes before
];

const MAIN_SEGMENT_90: [u8; 39] = [
    0x54, 0x4c, 0x59, 0x53, // "TLYS"
    0x04, // version
    0x5a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // base: 90
    0x42, 0x00, 0x7d, 0x32, // CRC32C of the 13 bytes before
    0xde, 0xb5, 0x3a, 0x5c, // header checksum
    0x09, // type: Set, synced
    0x01, 0x00, 0x02, 0x00, 0x00, 0x00, // key_len 1, value_len 2
    0x6d, 0x21, 0x00, 0xef, 0xa5, 0x0e, 0x28, 0x5f, // payload checksum
    0x63, 0x79, 0x79, // "c", "yy"
];

const MAIN_MANIFEST: [u8; 33] = [
    0x54, 0x4c, 0x59, 0x4d, // "TLYM"
    0x04, // version
    2, 0, 0, 0, 0, 0, 0, 0, // count
    0, 0, 0, 0, 0, 0, 0, 0, // base: 0
    90, 0, 0, 0, 0, 0, 0, 0, // base: 90
    0xa8, 0x35, 0x25, 0xcc, // CRC32C of the 29 bytes before
];

#[test]
fn a_store_main_wrote_opens_through_its_hint_as_table_0s_keys() {
    let fs = MemFs::new();
    let dir = Path::new("/db");
    fs.create_dir(dir).unwrap();
    fs.put(&dir.join(log_name(0)), &MAIN_SEGMENT_0);
    fs.put(&dir.join(hint_name(0)), &MAIN_HINT_0);
    fs.put(&dir.join(log_name(90)), &MAIN_SEGMENT_90);
    fs.put(&dir.join(crate::manifest::MANIFEST_NAME), &MAIN_MANIFEST);
    let store = open_on(&fs);
    // The sealed segment's header: its hint holds the rest.
    assert_eq!(fs.bytes_read(&dir.join(log_name(0))), 17);
    assert_eq!(keys(store.iter()), [b"b".to_vec(), b"c".to_vec()]);
    assert_eq!(store.get(&key(b"b")).unwrap().unwrap().as_bytes(), b"x");
    assert_eq!(store.get(&key(b"c")).unwrap().unwrap().as_bytes(), b"yy");
    assert_eq!(store.len(), 2);
    assert!(store.table_names().is_empty());
    store.verify().unwrap();
    assert_eq!(fs.read(&dir.join(log_name(0))).unwrap(), MAIN_SEGMENT_0);
    assert_eq!(store.table("t").unwrap().id(), 3);
}

/// Table 0 writes of every kind, across segments, a compaction and a
/// reopen. Returns the bytes of every segment file, in log order.
fn table_0_workload(fs: &MemFs) -> Vec<u8> {
    let options = Options {
        segment_bytes: 64,
        ..options()
    };
    let store = open_with(fs, options);
    for i in 0..20u8 {
        store.set(key(&[b'k', i]), value(&[i; 10])).unwrap();
    }
    for i in (0..20u8).step_by(3) {
        store.delete(key(&[b'k', i])).unwrap();
    }
    let mut batch = Batch::new();
    batch.set(key(b"b"), value(b"x"));
    batch.delete(key(&[b'k', 1]));
    store.write(batch).unwrap();
    store.pop_first().unwrap();
    store.compact().unwrap();
    drop(store);
    let store = open_with(fs, options);
    store.set(key(b"after"), value(b"a reopen")).unwrap();
    let dir = Path::new("/db");
    store
        .segments()
        .iter()
        .flat_map(|segment| fs.read(&dir.join(log_name(segment.base))).unwrap())
        .collect()
}

#[test]
fn table_0s_records_are_the_bytes_main_wrote() {
    let log = table_0_workload(&MemFs::new());
    // As main before tables wrote them.
    assert_eq!((log.len(), crc32c::crc32c(&log)), (438, 1_191_555_183));
}

/// Runs `f` on a thread of its own, and fails if it has not returned
/// within 20 s, instead of hanging the test run.
fn within<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(std::time::Duration::from_secs(20))
        .expect("still waiting after 20 s")
}

/// A store with no thread of its own, so a drop's caller compacts, and
/// tables "a" and "b" of ten keys each, whose drop makes compaction due.
fn two_tables(dir: &Path) -> (Arc<Store<crate::fs::OsFs>>, Arc<AtomicUsize>) {
    let options = Options {
        parity: false,
        auto_compact: crate::options::AutoCompact::new(50, 0),
        segment_bytes: 200,
        ..Options::default()
    };
    let store = Store::open_in(crate::fs::OsFs, dir, options).unwrap();
    for name in ["a", "b"] {
        let t = store.table(name).unwrap();
        for i in 0..10u8 {
            t.set(key(&[b'k', b'0' + i]), value(b"v")).unwrap();
        }
    }
    let unlisted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&unlisted);
    store.on_phase(move |_, now| {
        if now == Phase::Unlisted {
            seen.fetch_add(1, Ordering::Relaxed);
        }
    });
    (Arc::new(store), unlisted)
}

/// One group that drops two tables, on a thread that compacts once
/// compaction is due: it counts both drops before it compacts, so the
/// compaction waits for neither.
#[test]
fn a_group_of_two_drops_compacts_once_both_are_counted() {
    let tmp = tempfile::tempdir().unwrap();
    let (store, unlisted) = two_tables(tmp.path());
    let committing = Arc::clone(&store);
    let did = within(move || {
        committing
            .commit(&[
                Write::Drop { name: key(b"a") },
                Write::Drop { name: key(b"b") },
            ])
            .into_iter()
            .map(|result| format!("{:?}", result.unwrap().did))
            .collect::<Vec<_>>()
    });
    assert_eq!(did, ["Dropped(Some(10))", "Dropped(Some(10))"]);
    assert_eq!(unlisted.load(Ordering::Relaxed), 1);
    assert!(store.table_names().is_empty());
    store.verify().unwrap();
}
