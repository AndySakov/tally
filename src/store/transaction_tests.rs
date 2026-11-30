//! Transactions, pops and retain (DESIGN.md, Transactions).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use super::commit::Done;
use super::*;
use crate::mem_fs::MemFs;
use crate::record::Op;
use crate::segment::log_name;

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

fn open_on(fs: &MemFs) -> Store<MemFs> {
    Store::open_in(fs.clone(), Path::new("/db"), options()).unwrap()
}

fn get<F: Fs>(store: &Store<F>, k: &[u8]) -> Option<Vec<u8>> {
    store.get(&key(k)).unwrap().map(|v| v.as_bytes().to_vec())
}

fn tx_get<F: Fs>(tx: &mut Transaction<'_, F>, k: &[u8]) -> Option<Vec<u8>> {
    tx.get(&key(k)).unwrap().map(|v| v.as_bytes().to_vec())
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn pairs(iter: impl Iterator<Item = Result<(Key, Value), Error>>) -> Pairs {
    iter.map(|item| {
        let (k, v) = item.unwrap();
        (k.as_bytes().to_vec(), v.as_bytes().to_vec())
    })
    .collect()
}

fn pair(item: Result<Option<(Key, Value)>, Error>) -> Option<(Vec<u8>, Vec<u8>)> {
    item.unwrap()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
}

fn owned(pairs: &[(&[u8], &[u8])]) -> Pairs {
    pairs
        .iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect()
}

fn fill<F: Fs>(store: &Store<F>, keys: &[&[u8]]) {
    for k in keys {
        store.set(key(k), value(k)).unwrap();
    }
}

fn log(fs: &MemFs) -> Vec<u8> {
    fs.read(&Path::new("/db").join(log_name(0))).unwrap()
}

fn conflicted(result: Result<(), Error>) -> bool {
    match result {
        Ok(()) => false,
        Err(Error::Conflict) => true,
        Err(err) => panic!("{err}"),
    }
}

#[test]
fn transactions_and_their_iterators_are_send_and_sync() {
    fn send_sync<T: Send + Sync>() {}
    fn send<T: Send>() {}
    send_sync::<Transaction<'static>>();
    send_sync::<TxIter<'static, 'static>>();
    send::<ExtractIf<'static, 'static, OsFs, fn(&Key, &Value) -> bool>>();
}

#[test]
fn a_transaction_reads_its_own_writes_and_commits_them_all_at_once() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a", b"b", b"c"]);
    let mut tx = store.transaction();
    tx.set(key(b"b"), value(b"2"));
    tx.delete(key(b"c"));
    tx.set(key(b"d"), value(b"4"));
    assert_eq!(tx_get(&mut tx, b"b"), Some(b"2".to_vec()));
    assert_eq!(tx_get(&mut tx, b"c"), None);
    assert_eq!(
        pairs(tx.iter()),
        owned(&[(b"a", b"a"), (b"b", b"2"), (b"d", b"4")])
    );
    assert_eq!(
        pairs(tx.range(b"b".as_slice()..).rev()),
        owned(&[(b"d", b"4"), (b"b", b"2")])
    );
    assert_eq!(pair(tx.first()), Some((b"a".to_vec(), b"a".to_vec())));
    assert_eq!(pair(tx.last()), Some((b"d".to_vec(), b"4".to_vec())));
    assert_eq!(
        pairs(store.iter()),
        owned(&[(b"a", b"a"), (b"b", b"b"), (b"c", b"c")])
    );
    let before = store.snapshot();
    tx.commit().unwrap();
    assert_eq!(
        pairs(store.iter()),
        owned(&[(b"a", b"a"), (b"b", b"2"), (b"d", b"4")])
    );
    assert_eq!(
        pairs(before.iter()),
        owned(&[(b"a", b"a"), (b"b", b"b"), (b"c", b"c")])
    );
    assert_eq!(store.len(), 3);
}

#[test]
fn first_and_last_read_the_ends() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    assert_eq!(pair(store.first()), None);
    assert_eq!(pair(store.last()), None);
    fill(&store, &[b"b", b"a", b"c"]);
    let snapshot = store.snapshot();
    store.delete(key(b"a")).unwrap();
    assert_eq!(pair(store.first()), Some((b"b".to_vec(), b"b".to_vec())));
    assert_eq!(pair(store.last()), Some((b"c".to_vec(), b"c".to_vec())));
    assert_eq!(pair(snapshot.first()), Some((b"a".to_vec(), b"a".to_vec())));
    assert_eq!(pair(snapshot.last()), Some((b"c".to_vec(), b"c".to_vec())));
}

#[test]
fn a_dropped_transaction_writes_nothing_and_calls_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a"]);
    let (calls, bytes) = (fs.calls(), log(&fs));
    let mut tx = store.transaction();
    tx.set(key(b"b"), value(b"2"));
    tx.delete(key(b"a"));
    assert_eq!(tx_get(&mut tx, b"a"), None);
    drop(tx);
    assert_eq!(fs.calls().written, calls.written);
    assert_eq!(fs.calls().syncs, calls.syncs);
    assert_eq!(log(&fs), bytes);
    assert_eq!(get(&store, b"a"), Some(b"a".to_vec()));
    assert_eq!(get(&store, b"b"), None);
    assert_eq!(hold(&store.history).live(), 0);
}

#[test]
fn a_read_only_commit_succeeds_and_calls_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a"]);
    let mut tx = store.transaction();
    assert_eq!(tx_get(&mut tx, b"a"), Some(b"a".to_vec()));
    store.set(key(b"a"), value(b"2")).unwrap();
    let calls = fs.calls();
    tx.commit().unwrap();
    assert_eq!(fs.calls().written, calls.written);
    assert_eq!(fs.calls().syncs, calls.syncs);
}

#[test]
fn a_lost_update_conflicts() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    store.set(key(b"k"), value(b"1")).unwrap();
    assert_eq!(hold(&store.history).live(), 0);
    let mut tx = store.transaction();
    assert_eq!(tx_get(&mut tx, b"k"), Some(b"1".to_vec()));
    store.set(key(b"k"), value(b"2")).unwrap();
    tx.set(key(b"k"), value(b"3"));
    assert!(conflicted(tx.commit()));
    assert_eq!(get(&store, b"k"), Some(b"2".to_vec()));
}

#[test]
fn a_conflicted_commit_calls_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"k"]);
    let mut tx = store.transaction();
    tx_get(&mut tx, b"k");
    store.set(key(b"k"), value(b"2")).unwrap();
    tx.set(key(b"x"), value(b"x"));
    let (calls, bytes) = (fs.calls(), log(&fs));
    assert!(conflicted(tx.commit()));
    assert_eq!(fs.calls().written, calls.written);
    assert_eq!(fs.calls().syncs, calls.syncs);
    assert_eq!(log(&fs), bytes);
    assert_eq!(get(&store, b"x"), None);
}

#[test]
fn a_commit_writes_the_bytes_a_batch_of_its_ops_in_key_order_does() {
    let (by_tx, by_batch) = (MemFs::new(), MemFs::new());
    let (tx_store, batch_store) = (open_on(&by_tx), open_on(&by_batch));
    for store in [&tx_store, &batch_store] {
        fill(store, &[b"c"]);
    }
    let mut tx = tx_store.transaction();
    tx.set(key(b"b"), value(b"2"));
    tx.delete(key(b"c"));
    tx.set(key(b"a"), value(b"1"));
    tx.delete(key(b"z"));
    tx.commit().unwrap();
    let mut batch = Batch::new();
    batch.set(key(b"a"), value(b"1"));
    batch.set(key(b"b"), value(b"2"));
    batch.delete(key(b"c"));
    batch_store.write(batch).unwrap();
    assert_eq!(log(&by_tx), log(&by_batch));

    let calls = by_tx.calls();
    let mut tx = tx_store.transaction();
    tx.delete(key(b"y"));
    tx.delete(key(b"z"));
    tx.commit().unwrap();
    assert_eq!(by_tx.calls().written, calls.written);
    assert_eq!(by_tx.calls().syncs, calls.syncs);
}

#[test]
fn write_skew_is_refused() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"x", b"y"]);
    let mut t1 = store.transaction();
    let mut t2 = store.transaction();
    for tx in [&mut t1, &mut t2] {
        assert!(tx_get(tx, b"x").is_some() && tx_get(tx, b"y").is_some());
    }
    t1.delete(key(b"x"));
    t2.delete(key(b"y"));
    t1.commit().unwrap();
    assert!(conflicted(t2.commit()));
    assert_eq!(get(&store, b"x"), None);
    assert_eq!(get(&store, b"y"), Some(b"y".to_vec()));
}

/// Keys `a`, `c` and `e`, and a transaction that read `a` and `c` from the
/// front, then `write` committed, then the transaction set `z`.
fn front_two_then(write: impl FnOnce(&Store<MemFs>)) -> bool {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a", b"c", b"e"]);
    let mut tx = store.transaction();
    let got = pairs(tx.iter().take(2));
    assert_eq!(got, owned(&[(b"a", b"a"), (b"c", b"c")]));
    write(&store);
    tx.set(key(b"z"), value(b"z"));
    conflicted(tx.commit())
}

#[test]
fn a_write_inside_the_extent_a_range_read_conflicts_and_one_past_it_does_not() {
    assert!(front_two_then(|s| s.set(key(b"b"), value(b"b")).unwrap()));
    assert!(front_two_then(|s| s.set(key(b"0"), value(b"0")).unwrap()));
    assert!(front_two_then(|s| s.set(key(b"c"), value(b"2")).unwrap()));
    assert!(front_two_then(|s| s.delete(key(b"a")).unwrap()));
    assert!(!front_two_then(|s| s.set(key(b"d"), value(b"d")).unwrap()));
    assert!(!front_two_then(|s| s.delete(key(b"e")).unwrap()));
}

/// The same, reading `e` from the back.
fn back_one_then(write: impl FnOnce(&Store<MemFs>)) -> bool {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a", b"c", b"e"]);
    let mut tx = store.transaction();
    assert_eq!(pairs(tx.iter().rev().take(1)), owned(&[(b"e", b"e")]));
    write(&store);
    tx.set(key(b"z"), value(b"z"));
    conflicted(tx.commit())
}

#[test]
fn a_write_at_the_last_key_a_range_read_from_the_back_conflicts() {
    assert!(back_one_then(|s| s.set(key(b"e"), value(b"2")).unwrap()));
    assert!(back_one_then(|s| s.set(key(b"f"), value(b"f")).unwrap()));
    assert!(!back_one_then(|s| s.set(key(b"d"), value(b"d")).unwrap()));
}

#[test]
fn a_range_run_out_read_all_of_it_and_one_never_stepped_read_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a", b"e"]);
    let mut tx = store.transaction();
    assert_eq!(
        pairs(tx.range(b"b".as_slice()..b"d".as_slice())),
        Vec::new()
    );
    drop(tx.range(b"e".as_slice()..));
    store.set(key(b"f"), value(b"f")).unwrap();
    tx.set(key(b"z"), value(b"z"));
    tx.commit().unwrap();
    let mut tx = store.transaction();
    assert_eq!(
        pairs(tx.range(b"b".as_slice()..b"d".as_slice())),
        Vec::new()
    );
    store.set(key(b"c"), value(b"c")).unwrap();
    tx.set(key(b"z"), value(b"z"));
    assert!(conflicted(tx.commit()));
}

#[test]
fn a_blind_write_never_conflicts_and_the_last_committer_wins() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let mut tx = store.transaction();
    tx.set(key(b"k"), value(b"tx"));
    store.set(key(b"k"), value(b"plain")).unwrap();
    tx.commit().unwrap();
    assert_eq!(get(&store, b"k"), Some(b"tx".to_vec()));
}

#[test]
fn reading_its_own_write_is_not_a_read() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"k"]);
    let mut tx = store.transaction();
    tx.set(key(b"k"), value(b"tx"));
    assert_eq!(tx_get(&mut tx, b"k"), Some(b"tx".to_vec()));
    store.set(key(b"k"), value(b"plain")).unwrap();
    tx.commit().unwrap();
    assert_eq!(get(&store, b"k"), Some(b"tx".to_vec()));
}

/// A transaction that read `k` and sets `x`, and its place in the history.
fn reads_k(store: &Store<MemFs>) -> (Write, transaction::Registered<'_, MemFs>) {
    let mut tx = store.transaction();
    tx_get(&mut tx, b"k");
    tx.set(key(b"x"), value(b"x"));
    let (write, registered) = tx.into_write();
    (write.unwrap(), registered)
}

fn set_k() -> Write {
    Write::One(Op::Set {
        table: 0,
        key: key(b"k"),
        value: value(b"2"),
        compressed: false,
    })
}

fn outcomes(results: Vec<Result<commit::Done, Error>>) -> Vec<bool> {
    results
        .into_iter()
        .map(|result| match result {
            Ok(_) => true,
            Err(Error::Conflict) => false,
            Err(err) => panic!("{err}"),
        })
        .collect()
}

#[test]
fn a_commit_conflicts_with_a_write_ahead_of_it_in_its_group_and_not_one_behind() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"k"]);
    let (commit, _registered) = reads_k(&store);
    assert_eq!(outcomes(store.commit(&[set_k(), commit])), [true, false]);
    let (commit, _registered) = reads_k(&store);
    assert_eq!(outcomes(store.commit(&[commit, set_k()])), [true, true]);
    assert_eq!(get(&store, b"x"), Some(b"x".to_vec()));
}

#[test]
fn a_compactions_repoint_is_not_a_commit() {
    let fs = MemFs::new();
    let store = Store::open_in(
        fs.clone(),
        Path::new("/db"),
        Options {
            segment_bytes: 64,
            ..options()
        },
    )
    .unwrap();
    fill(&store, &[b"k", b"d", b"d", b"d", b"d", b"d", b"j"]);
    let at = store.entry(0, b"k").unwrap().unwrap().offset;
    let mut tx = store.transaction();
    tx_get(&mut tx, b"k");
    store.compact().unwrap();
    assert_ne!(store.entry(0, b"k").unwrap().unwrap().offset, at);
    tx.set(key(b"x"), value(b"x"));
    tx.commit().unwrap();
}

#[test]
fn a_transaction_begun_while_a_group_is_written_conflicts_with_it() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_in(OsFs, tmp.path(), options()).unwrap();
    store.set(key(b"k"), value(b"1")).unwrap();
    let (go, began) = (mpsc::channel(), mpsc::channel());
    let armed = AtomicBool::new(true);
    let (go_tx, began_rx) = (go.0, Mutex::new(began.1));
    store.on_validated(move || {
        if armed.swap(false, Ordering::Relaxed) {
            go_tx.send(()).unwrap();
            began_rx.lock().unwrap().recv().unwrap();
        }
    });
    let (done_tx, done_rx) = mpsc::channel();
    let (go_rx, began_tx) = (go.1, began.0);
    thread::scope(|scope| {
        let store = &store;
        let reader = scope.spawn(move || {
            go_rx.recv().unwrap();
            let mut tx = store.transaction();
            assert_eq!(tx_get(&mut tx, b"k"), Some(b"1".to_vec()));
            began_tx.send(()).unwrap();
            done_rx.recv().unwrap();
            tx.set(key(b"x"), value(b"x"));
            conflicted(tx.commit())
        });
        store.set(key(b"k"), value(b"2")).unwrap();
        done_tx.send(()).unwrap();
        assert!(reader.join().unwrap());
    });
}

#[test]
fn pruning_keeps_what_the_oldest_live_transaction_needs() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"k"]);
    let mut t1 = store.transaction();
    tx_get(&mut t1, b"k");
    store.set(key(b"k"), value(b"2")).unwrap();
    drop(store.transaction());
    let mut t2 = store.transaction();
    tx_get(&mut t2, b"j");
    t2.set(key(b"j"), value(b"j"));
    t2.commit().unwrap();
    t1.set(key(b"x"), value(b"x"));
    assert!(conflicted(t1.commit()));
    let history = hold(&store.history);
    assert_eq!((history.live(), history.bytes()), (0, 0));
}

#[test]
fn the_cap_expires_the_oldest_transactions_first() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let entry = 1 + transaction::ENTRY_BYTES;
    store.set_history_cap(3 * entry);
    let mut old = store.transaction();
    tx_get(&mut old, b"z");
    let mut twin = store.transaction();
    tx_get(&mut twin, b"z");
    fill(&store, &[b"a", b"b"]);
    assert_eq!(hold(&store.history).bytes(), 2 * entry);
    let mut new = store.transaction();
    tx_get(&mut new, b"z");
    fill(&store, &[b"c", b"d"]);
    assert_eq!(hold(&store.history).bytes(), 2 * entry);
    assert_eq!(hold(&store.history).live(), 1);
    for tx in [&mut old, &mut twin, &mut new] {
        assert_eq!(tx_get(tx, b"z"), None);
        tx.set(key(b"y"), value(b"y"));
    }
    assert!(conflicted(old.commit()));
    drop(twin);
    new.commit().unwrap();
    let history = hold(&store.history);
    assert_eq!((history.live(), history.bytes()), (0, 0));
}

#[test]
fn a_poisoned_store_refuses_commits_and_pops_and_reads_go_on() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a"]);
    let mut tx = store.transaction();
    fs.fail_syncs(true);
    store.set(key(b"b"), value(b"b")).unwrap_err();
    fs.fail_syncs(false);
    assert_eq!(tx_get(&mut tx, b"a"), Some(b"a".to_vec()));
    let mut read_only = store.transaction();
    assert_eq!(tx_get(&mut read_only, b"a"), Some(b"a".to_vec()));
    read_only.commit().unwrap();
    tx.set(key(b"c"), value(b"c"));
    assert!(matches!(tx.commit(), Err(Error::Poisoned)));
    assert!(matches!(store.pop_first(), Err(Error::Poisoned)));
    assert!(matches!(store.retain(|_, _| false), Err(Error::Poisoned)));
}

#[test]
fn pops_take_the_ends_and_an_empty_pop_writes_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"b", b"a", b"c", b"d"]);
    assert_eq!(
        pair(store.pop_first()),
        Some((b"a".to_vec(), b"a".to_vec()))
    );
    assert_eq!(pair(store.pop_last()), Some((b"d".to_vec(), b"d".to_vec())));
    assert_eq!(
        pair(store.pop_first()),
        Some((b"b".to_vec(), b"b".to_vec()))
    );
    assert_eq!(pair(store.pop_last()), Some((b"c".to_vec(), b"c".to_vec())));
    let (calls, bytes) = (fs.calls(), log(&fs));
    assert_eq!(pair(store.pop_first()), None);
    assert_eq!(pair(store.pop_last()), None);
    assert_eq!(fs.calls().written, calls.written);
    assert_eq!(fs.calls().syncs, calls.syncs);
    assert_eq!(log(&fs), bytes);
    assert_eq!(store.len(), 0);
    drop(store);
    assert_eq!(open_on(&fs).len(), 0);
}

#[test]
fn pops_in_one_group_take_different_keys_and_see_its_earlier_writes() {
    let fs = MemFs::new();
    let store = Store::open_in(
        fs.clone(),
        Path::new("/db"),
        Options {
            compression: Compression::Lz4,
            ..options()
        },
    )
    .unwrap();
    fill(&store, &[b"a", b"b", b"c"]);
    let popped = |results: Vec<Result<commit::Done, Error>>| -> Vec<Option<Vec<u8>>> {
        results
            .into_iter()
            .map(|result| match result.unwrap().did {
                Did::Popped(popped) => popped.map(|(k, _)| k.as_bytes().to_vec()),
                Did::Wrote => None,
                _ => unreachable!("no catalog writes here"),
            })
            .collect()
    };
    let pop = |first| Write::Pop { table: 0, first };
    let results = store.commit(&[pop(true), pop(true), pop(false)]);
    assert_eq!(
        popped(results),
        [
            Some(b"a".to_vec()),
            Some(b"b".to_vec()),
            Some(b"c".to_vec())
        ]
    );
    let long = [7; 40];
    let set = Write::One(Op::Set {
        table: 0,
        key: key(b"0"),
        value: value(&long),
        compressed: false,
    })
    .compress(Compression::Lz4);
    let results = store.commit(&[set, pop(true), pop(true)]);
    let Ok(Done {
        did: Did::Popped(Some((k, v))),
        ..
    }) = &results[1]
    else {
        panic!("{results:?}");
    };
    assert_eq!(
        (k.as_bytes(), v.as_bytes()),
        (b"0".as_slice(), long.as_slice())
    );
    assert!(matches!(
        results[2],
        Ok(Done {
            did: Did::Popped(None),
            ..
        })
    ));
    assert_eq!(store.len(), 0);
    let mut batch = Batch::new();
    batch.set(key(b"1"), value(b"old"));
    batch.set(key(b"1"), value(b"new"));
    batch.set(key(b"2"), value(b"2"));
    batch.delete(key(b"2"));
    let results = store.commit(&[Write::Batch(batch.ops), pop(true), pop(true)]);
    let popped: Vec<_> = results[1..]
        .iter()
        .map(|result| match result {
            Ok(Done {
                did: Did::Popped(popped),
                ..
            }) => popped
                .as_ref()
                .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec())),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(popped, [Some((b"1".to_vec(), b"new".to_vec())), None]);
    assert_eq!(store.len(), 0);
}

#[test]
fn threads_popping_take_each_key_once() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_in(
        OsFs,
        tmp.path(),
        Options {
            sync: SyncMode::Never,
            ..options()
        },
    )
    .unwrap();
    let keys: Vec<Vec<u8>> = (0..500u16).map(|i| i.to_be_bytes().to_vec()).collect();
    let mut batch = Batch::new();
    for k in &keys {
        batch.set(key(k), value(k));
    }
    store.write(batch).unwrap();
    let mut popped: Vec<Vec<u8>> = thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let store = &store;
                scope.spawn(move || {
                    let mut got = Vec::new();
                    loop {
                        let pop = if t % 2 == 0 {
                            store.pop_first()
                        } else {
                            store.pop_last()
                        };
                        let Some((k, v)) = pop.unwrap() else {
                            break got;
                        };
                        assert_eq!(k.as_bytes(), v.as_bytes());
                        got.push(k.as_bytes().to_vec());
                    }
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    popped.sort();
    assert_eq!(popped, keys);
    assert_eq!(store.len(), 0);
}

/// Keys `b` and `d`, a transaction that popped from one end, then `write`
/// committed, then the transaction committed.
fn popped_then(first: bool, write: impl FnOnce(&Store<MemFs>)) -> bool {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"b", b"d"]);
    let mut tx = store.transaction();
    let got = if first { tx.pop_first() } else { tx.pop_last() };
    let expected: &[u8] = if first { b"b" } else { b"d" };
    assert_eq!(pair(got), Some((expected.to_vec(), expected.to_vec())));
    write(&store);
    conflicted(tx.commit())
}

#[test]
fn a_transactions_pop_first_reads_from_the_start_to_the_key_it_took() {
    assert!(popped_then(true, |s| s
        .set(key(b"a"), value(b"a"))
        .unwrap()));
    assert!(popped_then(true, |s| s
        .set(key(b"b"), value(b"2"))
        .unwrap()));
    assert!(!popped_then(true, |s| s
        .set(key(b"c"), value(b"c"))
        .unwrap()));
    assert!(!popped_then(true, |s| s.delete(key(b"d")).unwrap()));
    assert!(popped_then(false, |s| s
        .set(key(b"e"), value(b"e"))
        .unwrap()));
    assert!(popped_then(false, |s| s
        .set(key(b"d"), value(b"2"))
        .unwrap()));
    assert!(!popped_then(false, |s| s
        .set(key(b"c"), value(b"c"))
        .unwrap()));
    assert!(!popped_then(false, |s| s.delete(key(b"b")).unwrap()));
}

#[test]
fn a_transactions_pop_of_nothing_reads_everything() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let mut tx = store.transaction();
    assert_eq!(pair(tx.pop_last()), None);
    store.set(key(b"m"), value(b"m")).unwrap();
    tx.set(key(b"x"), value(b"x"));
    assert!(conflicted(tx.commit()));
}

#[test]
fn a_transactions_pops_walk_past_what_it_popped_and_deleted() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    fill(&store, &[b"a", b"b", b"c", b"d", b"e", b"f"]);
    let mut tx = store.transaction();
    let first = |tx: &mut Transaction<'_, MemFs>| pair(tx.pop_first()).map(|(k, _)| k);
    let last = |tx: &mut Transaction<'_, MemFs>| pair(tx.pop_last()).map(|(k, _)| k);
    assert_eq!(first(&mut tx), Some(b"a".to_vec()));
    tx.delete(key(b"b"));
    assert_eq!(first(&mut tx), Some(b"c".to_vec()));
    tx.set(key(b"0"), value(b"0"));
    assert_eq!(first(&mut tx), Some(b"0".to_vec()));
    assert_eq!(last(&mut tx), Some(b"f".to_vec()));
    tx.set(key(b"z"), value(b"z"));
    assert_eq!(last(&mut tx), Some(b"z".to_vec()));
    assert_eq!(first(&mut tx), Some(b"d".to_vec()));
    assert_eq!(last(&mut tx), Some(b"e".to_vec()));
    assert_eq!(first(&mut tx), None);
    assert_eq!(last(&mut tx), None);
    tx.commit().unwrap();
    assert_eq!(store.len(), 0);
}

fn odd(_: &Key, v: &Value) -> bool {
    v.as_bytes()[0] % 2 == 1
}

#[test]
fn an_extract_if_dropped_early_removes_only_what_it_yielded() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for k in 0..6u8 {
        store.set(key(&[k]), value(&[k])).unwrap();
    }
    let mut tx = store.transaction();
    assert_eq!(pairs(tx.extract_if(odd).take(1)), vec![(vec![1], vec![1])]);
    assert_eq!(tx_get(&mut tx, &[1]), None);
    assert_eq!(tx_get(&mut tx, &[3]), Some(vec![3]));
    tx.commit().unwrap();
    let left: Vec<Vec<u8>> = pairs(store.iter()).into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, [vec![0], vec![2], vec![3], vec![4], vec![5]]);
}

#[test]
fn an_extract_if_removes_nothing_from_the_store_until_its_commit() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for k in 0..4u8 {
        store.set(key(&[k]), value(&[k])).unwrap();
    }
    let mut tx = store.transaction();
    let range = [1u8].as_slice()..;
    assert_eq!(
        pairs(tx.extract_from_if(range, odd)),
        vec![(vec![1], vec![1]), (vec![3], vec![3])]
    );
    assert_eq!(store.len(), 4);
    drop(tx);
    assert_eq!(store.len(), 4);
    let mut tx = store.transaction();
    assert_eq!(pairs(tx.extract_if(odd)).len(), 2);
    store.set(key(&[2]), value(&[2, 2])).unwrap();
    assert!(conflicted(tx.commit()));
    assert_eq!(store.len(), 4);
}

#[test]
fn a_transactions_retain_deletes_on_commit_and_reads_its_range() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for k in 0..6u8 {
        store.set(key(&[k]), value(&[k])).unwrap();
    }
    let mut tx = store.transaction();
    tx.retain_in([2u8].as_slice()..[5u8].as_slice(), |k, v| !odd(k, v))
        .unwrap();
    assert_eq!(store.len(), 6);
    tx.commit().unwrap();
    let left: Vec<Vec<u8>> = pairs(store.iter()).into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, [vec![0], vec![1], vec![2], vec![4], vec![5]]);
    let mut tx = store.transaction();
    tx.retain(|_, _| true).unwrap();
    store.set(key(&[9]), value(&[9])).unwrap();
    tx.set(key(&[8]), value(&[8]));
    assert!(conflicted(tx.commit()));
}

#[test]
fn retain_judges_each_key_once_in_batches_and_keeps_what_it_should() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for k in 0..5u8 {
        store.set(key(&[k]), value(&[k])).unwrap();
    }
    store.set(key(&[9]), value(&[9])).unwrap();
    let judged = AtomicUsize::new(0);
    store
        .retain_in(..[9u8].as_slice(), |k, v| {
            judged.fetch_add(1, Ordering::Relaxed);
            k.as_bytes() == v.as_bytes() && !odd(k, v)
        })
        .unwrap();
    assert_eq!(judged.load(Ordering::Relaxed), 5);
    judged.store(0, Ordering::Relaxed);
    store
        .retain(|_, _| {
            judged.fetch_add(1, Ordering::Relaxed);
            true
        })
        .unwrap();
    assert_eq!(judged.load(Ordering::Relaxed), 4);
    let left: Vec<Vec<u8>> = pairs(store.iter()).into_iter().map(|(k, _)| k).collect();
    assert_eq!(left, [vec![0], vec![2], vec![4], vec![9]]);
    store.retain(|k, _| k.as_bytes() != [9]).unwrap();
    assert_eq!(store.len(), 3);
    let calls = fs.calls();
    store.retain(|_, _| true).unwrap();
    assert_eq!(fs.calls().written, calls.written);
}

#[test]
fn retain_leaves_a_key_written_after_its_batchs_snapshot_and_is_not_atomic() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    for k in 0..4u8 {
        store.set(key(&[k]), value(&[k])).unwrap();
    }
    let batches = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&batches);
    store.on_phase(move |store, phase| {
        if phase != Phase::Judged {
            return;
        }
        let mut seen = seen.lock().unwrap();
        if seen.is_empty() {
            store.set(key(&[0]), value(&[8])).unwrap();
        }
        seen.push(store.live.load(Ordering::Relaxed));
    });
    store.retain(|_, _| false).unwrap();
    assert_eq!(*batches.lock().unwrap(), [4, 3, 1]);
    let left = pairs(store.iter());
    assert_eq!(left, vec![(vec![0], vec![8])]);
}

#[test]
fn retain_on_an_empty_store_calls_nothing() {
    let fs = MemFs::new();
    let store = open_on(&fs);
    let calls = fs.calls();
    store.retain(|_, _| false).unwrap();
    assert_eq!(fs.calls().written, calls.written);
    assert_eq!(fs.calls().syncs, calls.syncs);
}

/// What one thread of the serializability check runs.
#[derive(Debug, Clone, Copy)]
enum Role {
    /// Reads a key and sets it, in a transaction, over and over.
    Increment,
    /// Sets and deletes keys and pops, outside transactions, now and then.
    Plain,
    /// Random transactions, and plain writes now and then.
    Mixed,
    /// Compacts every millisecond, so entries move under transactions.
    Compact,
}

/// A step of a transaction, and what it read.
#[derive(Debug)]
enum Step {
    Get(u8, Option<Vec<u8>>),
    Range {
        lo: u8,
        hi: u8,
        back: bool,
        take: usize,
        got: Vec<(u8, Vec<u8>)>,
    },
    Pop(bool, Option<(u8, Vec<u8>)>),
    Extract {
        lo: u8,
        hi: u8,
        take: usize,
        got: Vec<(u8, Vec<u8>)>,
    },
    Set(u8, Vec<u8>),
    Delete(u8),
}

impl Step {
    fn writes(&self) -> bool {
        match self {
            Step::Get(..) | Step::Range { .. } => false,
            Step::Pop(_, got) => got.is_some(),
            Step::Extract { got, .. } => !got.is_empty(),
            Step::Set(..) | Step::Delete(_) => true,
        }
    }
}

/// A write that took effect, or a transaction that committed.
#[derive(Debug)]
enum Committed {
    Tx(Vec<Step>),
    Set(u8, Vec<u8>),
    Delete(u8),
    Pop(bool, Option<(u8, Vec<u8>)>),
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The most a `Plain` thread waits between writes, so that a transaction
/// sometimes runs with no write to its key while it is live.
const PAUSE_MICROS: u64 = 100;

/// The keys from the lesser of `a` and `b` to the greater.
fn ordered(a: u8, b: u8) -> (u8, u8) {
    (a.min(b), a.max(b) + 1)
}

fn serial_key(k: u8) -> Key {
    key(&[b'k', k])
}

fn serial_item(item: (Key, Value)) -> (u8, Vec<u8>) {
    (item.0.as_bytes()[1], item.1.as_bytes().to_vec())
}

fn odd_last(_: &Key, v: &Value) -> bool {
    v.as_bytes().last().is_some_and(|b| b % 2 == 1)
}

/// Runs one transaction of random steps, or for `Increment` a read of key
/// 0 and a set of it, retrying on `Conflict`. Returns where it committed,
/// whether it wrote, and what it did.
fn transaction<F: Fs>(
    store: &Store<F>,
    rng: &mut Rng,
    keys: u8,
    increment: bool,
    fresh: &AtomicU32,
) -> (u64, bool, Committed) {
    let key_of = |rng: &mut Rng| rng.below(keys.into()) as u8;
    let unique = || fresh.fetch_add(1, Ordering::Relaxed).to_be_bytes().to_vec();
    loop {
        let mut tx = store.transaction();
        let mut steps = Vec::new();
        let count = if increment { 2 } else { 1 + rng.below(4) };
        for i in 0..count {
            let step = match (increment, i, rng.below(6)) {
                (true, 0, _) | (false, _, 0) => {
                    let k = if increment { 0 } else { key_of(rng) };
                    let got = tx.get(&serial_key(k)).unwrap();
                    Step::Get(k, got.map(|v| v.as_bytes().to_vec()))
                }
                (true, _, _) | (false, _, 1) => {
                    let k = if increment { 0 } else { key_of(rng) };
                    let v = unique();
                    tx.set(serial_key(k), value(&v));
                    Step::Set(k, v)
                }
                (false, _, 2) => {
                    let k = key_of(rng);
                    tx.delete(serial_key(k));
                    Step::Delete(k)
                }
                (false, _, 3) => {
                    let (lo, hi) = ordered(key_of(rng), key_of(rng));
                    let (back, take) = (rng.below(2) == 0, 1 + rng.below(3) as usize);
                    let iter = tx.range(serial_key(lo)..serial_key(hi));
                    let got: Vec<_> = if back {
                        iter.rev()
                            .take(take)
                            .map(|i| serial_item(i.unwrap()))
                            .collect()
                    } else {
                        iter.take(take).map(|i| serial_item(i.unwrap())).collect()
                    };
                    Step::Range {
                        lo,
                        hi,
                        back,
                        take,
                        got,
                    }
                }
                (false, _, 4) => {
                    let first = rng.below(2) == 0;
                    let got = if first { tx.pop_first() } else { tx.pop_last() };
                    Step::Pop(first, got.unwrap().map(serial_item))
                }
                (false, _, _) => {
                    let (lo, hi) = ordered(key_of(rng), key_of(rng));
                    let take = 1 + rng.below(3) as usize;
                    let got = tx
                        .extract_from_if(serial_key(lo)..serial_key(hi), odd_last)
                        .take(take)
                        .map(|i| serial_item(i.unwrap()))
                        .collect();
                    Step::Extract { lo, hi, take, got }
                }
            };
            steps.push(step);
        }
        let wrote = steps.iter().any(Step::writes);
        match tx.commit_ordered() {
            Ok(order) => return (order, wrote, Committed::Tx(steps)),
            Err(Error::Conflict) => {}
            Err(err) => panic!("{err}"),
        }
    }
}

fn plain<F: Fs>(store: &Store<F>, rng: &mut Rng, keys: u8, fresh: &AtomicU32) -> (u64, Committed) {
    let k = rng.below(keys.into()) as u8;
    let (write, committed) = match rng.below(4) {
        0 | 1 => {
            let v = fresh.fetch_add(1, Ordering::Relaxed).to_be_bytes().to_vec();
            let write = Write::One(Op::Set {
                table: 0,
                key: serial_key(k),
                value: value(&v),
                compressed: false,
            });
            (write, Committed::Set(k, v))
        }
        2 => {
            let write = Write::One(Op::Delete {
                table: 0,
                key: serial_key(k),
            });
            (write, Committed::Delete(k))
        }
        _ => {
            let first = rng.below(2) == 0;
            (Write::Pop { table: 0, first }, Committed::Pop(first, None))
        }
    };
    let done = store.submit(write).unwrap();
    let order = done.order();
    let committed = match (committed, done.did) {
        (Committed::Pop(first, _), Did::Popped(got)) => Committed::Pop(first, got.map(serial_item)),
        (committed, _) => committed,
    };
    (order, committed)
}

type State = BTreeMap<u8, Vec<u8>>;

fn ends(state: &State, first: bool) -> Option<(u8, Vec<u8>)> {
    let end = if first {
        state.first_key_value()
    } else {
        state.last_key_value()
    };
    end.map(|(k, v)| (*k, v.clone()))
}

/// Runs a transaction's steps on `state` and checks each read.
fn replay(state: &mut State, steps: &[Step]) -> Result<(), String> {
    let check = |ok: bool, step: &Step, state: &State| {
        if ok {
            Ok(())
        } else {
            Err(format!("{step:?} on {state:?}"))
        }
    };
    for step in steps {
        match step {
            Step::Get(k, got) => check(state.get(k) == got.as_ref(), step, state)?,
            Step::Range {
                lo,
                hi,
                back,
                take,
                got,
            } => {
                let range = state.range(*lo..*hi).map(|(k, v)| (*k, v.clone()));
                let expected: Vec<_> = if *back {
                    range.rev().take(*take).collect()
                } else {
                    range.take(*take).collect()
                };
                check(&expected == got, step, state)?;
            }
            Step::Pop(first, got) => {
                check(&ends(state, *first) == got, step, state)?;
                if let Some((k, _)) = got {
                    state.remove(k);
                }
            }
            Step::Extract { lo, hi, take, got } => {
                let expected: Vec<_> = state
                    .range(*lo..*hi)
                    .filter(|(_, v)| v.last().is_some_and(|b| b % 2 == 1))
                    .take(*take)
                    .map(|(k, v)| (*k, v.clone()))
                    .collect();
                check(&expected == got, step, state)?;
                for (k, _) in got {
                    state.remove(k);
                }
            }
            Step::Set(k, v) => {
                state.insert(*k, v.clone());
            }
            Step::Delete(k) => {
                state.remove(k);
            }
        }
    }
    Ok(())
}

fn serial_millis() -> u64 {
    std::env::var("TALLY_SERIAL_MILLIS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2000)
}

/// Runs `roles` against one store for a while, then replays every write
/// that took effect and every transaction that committed, in the order the
/// leaders took them, each transaction with no writes where it began, and
/// checks that each read what the replay holds there, and that the store
/// ends as the replay does, before and after a reopen. Returns how many
/// transactions committed.
fn serializes(roles: &[Role], keys: u8, segment_bytes: u64) -> usize {
    let tmp = tempfile::tempdir().unwrap();
    let options = Options {
        parity: false,
        segment_bytes,
        auto_compact: None,
        sync: SyncMode::Never,
        ..Options::default()
    };
    let store = Store::open_in(OsFs, tmp.path(), options).unwrap();
    let seed: u64 = std::env::var("TALLY_SERIAL_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x9e37_79b9_7f4a_7c15);
    let deadline = Instant::now() + Duration::from_millis(serial_millis());
    let fresh = AtomicU32::new(0);
    let mut committed: Vec<(u64, bool, Committed)> = thread::scope(|scope| {
        let threads: Vec<_> = roles
            .iter()
            .enumerate()
            .map(|(t, role)| {
                let (store, fresh) = (&store, &fresh);
                scope.spawn(move || {
                    let mut rng = Rng(seed ^ (t as u64 + 1).wrapping_mul(0x2545_f491_4f6c_dd1d));
                    let mut done = Vec::new();
                    while Instant::now() < deadline {
                        match role {
                            Role::Compact => {
                                store.compact().unwrap();
                                thread::sleep(Duration::from_millis(1));
                            }
                            Role::Increment => {
                                done.push(transaction(store, &mut rng, keys, true, fresh))
                            }
                            Role::Mixed if rng.below(4) > 0 => {
                                done.push(transaction(store, &mut rng, keys, false, fresh));
                            }
                            Role::Plain | Role::Mixed => {
                                let (order, write) = plain(store, &mut rng, keys, fresh);
                                done.push((order, true, write));
                                if let Role::Plain = role {
                                    let until = Instant::now()
                                        + Duration::from_micros(rng.below(PAUSE_MICROS));
                                    while Instant::now() < until {
                                        std::hint::spin_loop();
                                    }
                                }
                            }
                        }
                    }
                    done
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    committed.sort_by_key(|(order, wrote, _)| (*order, *wrote));
    let mut state = State::new();
    let mut transactions = 0;
    for (order, wrote, done) in &committed {
        let checked = match done {
            Committed::Tx(steps) => {
                transactions += 1;
                let mut after = state.clone();
                let checked = replay(&mut after, steps);
                if *wrote {
                    state = after;
                }
                checked
            }
            Committed::Set(k, v) => {
                state.insert(*k, v.clone());
                Ok(())
            }
            Committed::Delete(k) => {
                state.remove(k);
                Ok(())
            }
            Committed::Pop(first, got) => {
                let expected = ends(&state, *first);
                if let Some((k, _)) = got {
                    state.remove(k);
                }
                if &expected == got {
                    Ok(())
                } else {
                    Err(format!("pop got {got:?}, expected {expected:?}"))
                }
            }
        };
        if let Err(err) = checked {
            panic!("at {order}, {done:?}: {err}");
        }
    }
    let expected: Vec<(Vec<u8>, Vec<u8>)> = state
        .iter()
        .map(|(k, v)| (vec![b'k', *k], v.clone()))
        .collect();
    assert_eq!(pairs(store.iter()), expected);
    drop(store);
    let store = Store::open_in(OsFs, tmp.path(), options).unwrap();
    assert_eq!(pairs(store.iter()), expected);
    store.verify().unwrap();
    transactions
}

#[test]
fn transactions_serialize_with_each_other_and_plain_writes() {
    let transactions = serializes(
        &[[Role::Mixed; 6].as_slice(), &[Role::Compact]].concat(),
        4,
        4096,
    );
    assert!(transactions > 100, "{transactions} committed");
}

#[test]
fn increments_serialize_with_plain_writes_to_their_key() {
    let roles = [Role::Increment, Role::Plain, Role::Plain];
    let transactions = serializes(&roles, 1, 1 << 20);
    assert!(transactions > 100, "{transactions} committed");
}

/// The tree descents of one group that deletes the first 1,000 keys from
/// one end, then pops 50 from it, checking it pops the next 50.
fn descents_of_pops_behind_deletes(first: bool) -> u64 {
    const KEYS: u16 = 2_000;
    const DELETED: u16 = 1_000;
    const POPS: u16 = 50;
    let fs = MemFs::new();
    let store = open_on(&fs);
    let mut batch = Batch::new();
    for i in 0..KEYS {
        batch.set(key(&i.to_be_bytes()), value(&i.to_be_bytes()));
    }
    store.write(batch).unwrap();
    let at = |n: u16| if first { n } else { KEYS - 1 - n };
    let mut deletes = Batch::new();
    for n in 0..DELETED {
        deletes.delete(key(&at(n).to_be_bytes()));
    }
    let mut writes = vec![Write::Batch(deletes.ops)];
    writes.extend((0..POPS).map(|_| Write::Pop { table: 0, first }));
    let before = crate::index::DESCENTS.with(|d| d.get());
    let results = store.commit(&writes);
    let descents = crate::index::DESCENTS.with(|d| d.get()) - before;
    let popped: Vec<Vec<u8>> = results[1..]
        .iter()
        .map(|result| match result {
            Ok(Done {
                did: Did::Popped(Some((k, _))),
                ..
            }) => k.as_bytes().to_vec(),
            other => panic!("{other:?}"),
        })
        .collect();
    let expected: Vec<Vec<u8>> = (DELETED..DELETED + POPS)
        .map(|n| at(n).to_be_bytes().to_vec())
        .collect();
    assert_eq!(popped, expected);
    descents
}

#[test]
fn pops_in_a_group_pass_its_deletes_once_each() {
    assert_eq!(descents_of_pops_behind_deletes(true), 1_050);
    assert_eq!(descents_of_pops_behind_deletes(false), 1_050);
}
