//! Checkpoints of the index to `tally.index`: what they write, what they
//! free and when they reuse it, and how they fail.

use std::sync::atomic::{AtomicU64, Ordering};

use super::checkpoint::{Checkpointed, INDEX_FILE_NAME};
use super::*;
use crate::fs::PageFile;
use crate::mem_fs::MemFs;

const DIR: &str = "/db";

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn k(i: usize) -> Key {
    key(format!("k{i:03}").as_bytes())
}

fn v(i: usize, round: usize) -> Value {
    value(format!("v{i}.{round}").as_bytes())
}

fn plain() -> Options {
    Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 400,
        ..Options::default()
    }
}

/// A store whose leaves are read from `tally.index` once checkpointed:
/// it caches none.
fn store(options: Options) -> (MemFs, Store<MemFs>) {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), Path::new(DIR), options).unwrap();
    store.set_checkpoint_cache(0);
    (fs, store)
}

fn fill(store: &Store<MemFs>, n: usize, round: usize) {
    for i in 0..n {
        store.set(k(i), v(i, round)).unwrap();
    }
}

fn written(store: &Store<MemFs>) -> u64 {
    match store.checkpoint().unwrap() {
        Checkpointed::Written(generation) => generation,
        other => panic!("no checkpoint written: {other:?}"),
    }
}

fn index_file(fs: &MemFs) -> <MemFs as Fs>::Pages {
    fs.open_existing_pages(&Path::new(DIR).join(INDEX_FILE_NAME))
        .unwrap()
}

fn log_len(store: &Store<MemFs>) -> u64 {
    store.segments().iter().map(|s| s.len()).sum()
}

fn index_page(result: Result<Option<Value>, Error>) {
    match result {
        Err(Error::Corruption {
            reason: CorruptionReason::IndexPage,
            ..
        }) => {}
        other => panic!("not IndexPage: {other:?}"),
    }
}

/// A leaf a leader faults in from its page to change is written to a new
/// page by the next checkpoint, which frees its old one: with the root
/// above it and the last checkpoint's state, retired at that generation.
#[test]
fn a_leaf_faulted_in_and_changed_frees_its_page_at_the_next_checkpoint() {
    let (_fs, store) = store(plain());
    fill(&store, 40, 0);
    assert_eq!(written(&store), 1);
    assert_eq!(store.tables().tree(0).unwrap().height(), 1);
    // The meta pages, 7 leaves, the root and the state's 2 pages.
    assert_eq!(store.index_pages(), (12, 0, 0));
    store.set(k(5), v(5, 1)).unwrap();
    assert_eq!(written(&store), 2);
    // The leaf, the root and the state's 2 pages, written again.
    assert_eq!(store.index_pages(), (16, 0, 4));
    assert_eq!(store.get(&k(5)).unwrap(), Some(v(5, 1)));
    assert_eq!(store.get(&k(6)).unwrap(), Some(v(6, 0)));
}

/// A snapshot keeps every page its version reaches from reuse, across
/// checkpoints that free them all: it reads every value it held.
#[test]
fn a_snapshot_taken_before_three_checkpoints_reads_every_value() {
    let (_fs, store) = store(plain());
    fill(&store, 60, 0);
    written(&store);
    let snapshot = store.snapshot();
    for round in 1..=3 {
        fill(&store, 60, round);
        written(&store);
    }
    for i in 0..60 {
        assert_eq!(snapshot.get(&k(i)).unwrap(), Some(v(i, 0)), "key {i}");
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 3)), "key {i}");
    }
    let pinned = store.index_pages();
    drop(snapshot);
    fill(&store, 60, 4);
    written(&store);
    assert!(store.index_pages().0 <= pinned.0);
}

/// The pages of a dropped table are freed by the next checkpoint and
/// reused by a later one: filling another table as large leaves the file
/// as long.
#[test]
fn the_pages_of_a_dropped_table_are_reused_by_another() {
    let (_fs, store) = store(plain());
    let a = store.table("a").unwrap();
    for i in 0..40 {
        a.set(k(i), v(i, 0)).unwrap();
    }
    assert_eq!(written(&store), 1);
    assert_eq!(store.index_pages(), (14, 0, 0));
    store.drop_table("a").unwrap();
    // Its 8 pages, the catalog's leaf that named it, and the state's 2.
    assert_eq!(written(&store), 2);
    assert_eq!(store.index_pages(), (16, 0, 11));
    // Free once the meta that no longer reaches them is durable.
    assert_eq!(written(&store), 3);
    assert_eq!(store.index_pages(), (16, 9, 2));
    let b = store.table("b").unwrap();
    for i in 0..40 {
        b.set(k(i), v(i, 1)).unwrap();
    }
    // 13 pages written, 11 of them free ones.
    assert_eq!(written(&store), 4);
    assert_eq!(store.index_pages(), (18, 0, 3));
    assert_eq!(b.get(&k(39)).unwrap(), Some(v(39, 1)));
}

/// A leaf changed after a freeze and before its checkpoint assigns pages
/// replaces the node that checkpoint writes, not the page the node
/// replaced: the next checkpoint frees what the first wrote (DESIGN 6.3).
#[test]
fn a_leaf_changed_while_a_checkpoint_assigns_frees_what_it_wrote() {
    let (_fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    fill(&store, 40, 1);
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let once = Arc::clone(&armed);
    store.on_phase(move |inner, now| {
        if now == Phase::Frozen && once.swap(false, Ordering::Relaxed) {
            inner.set(k(0), v(0, 2)).unwrap();
        }
    });
    written(&store);
    let two = store.index_pages();
    written(&store);
    assert_eq!((two, store.index_pages()), ((23, 0, 10), (23, 5, 5)));
    // Pages freed twice would be reused while a leaf still lives there.
    for round in 3..6 {
        store.set(k(39), v(39, round)).unwrap();
        written(&store);
    }
    assert_eq!(store.get(&k(0)).unwrap(), Some(v(0, 2)));
    for i in 1..39 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 1)));
    }
    store.verify().unwrap();
    assert_eq!(store.index_pages(), (18, 0, 5));
}

/// A failed fsync of `tally.index` stops checkpoints until the store is
/// reopened: none writes another byte, and the trees stay as they were.
#[test]
fn a_failed_index_fsync_stops_checkpoints() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    fill(&store, 40, 1);
    fs.fail_one_sync_after(0);
    assert_eq!(store.checkpoint().unwrap(), Checkpointed::Off);
    let calls = fs.calls();
    fill(&store, 40, 2);
    let writes = fs.calls().written - calls.written;
    assert_eq!(store.checkpoint().unwrap(), Checkpointed::Off);
    assert_eq!(fs.calls().written - calls.written, writes);
    for i in 0..40 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 2)));
    }
    store.verify().unwrap();
}

/// A full disk while a checkpoint writes its pages gives it up, and the
/// next takes the same generation once there is room (DESIGN 9.2): the
/// pages it wrote are free again, and checkpoints are not stopped.
#[test]
fn a_full_disk_gives_a_checkpoint_up_for_the_next() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    fill(&store, 40, 1);
    fs.limit_free_space(Some(128 * 3));
    assert_eq!(store.checkpoint().unwrap(), Checkpointed::GaveUp);
    for i in 0..40 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 1)));
    }
    fs.limit_free_space(None);
    assert_eq!(written(&store), 2);
    // The first checkpoint's 10 pages retired, and 11 written past them:
    // 7 leaves, the root, and the state, 3 pages now with more segments.
    assert_eq!(store.index_pages(), (23, 0, 10));
    for i in 0..40 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 1)));
    }
    store.verify().unwrap();
}

/// A page read where another page's pointer leads, or written by another
/// checkpoint than the pointer says, is damage.
#[test]
fn a_page_copied_to_another_id_or_of_another_generation_reads_as_index_page() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    let file = index_file(&fs);
    let size = file.size().unwrap() as usize;
    let mut first = vec![0; size];
    file.read_exact_at(&mut first, 0).unwrap();
    // Every value set again, twice, so every leaf goes to a page the
    // first checkpoint wrote, freed by the second and reused by the
    // fourth.
    fill(&store, 40, 1);
    written(&store);
    written(&store);
    fill(&store, 40, 2);
    written(&store);
    file.write_all_at(&first[128 * 2..], 128 * 2).unwrap();
    index_page(store.get(&k(0)));

    let (fs, store) = super::checkpoint_tests::store(plain());
    fill(&store, 40, 0);
    written(&store);
    let file = index_file(&fs);
    let mut page = vec![0; 128];
    file.read_exact_at(&mut page, 128 * 2).unwrap();
    file.write_all_at(&page, 128 * 3).unwrap();
    let hit = (0..40).map(|i| store.get(&k(i))).find(Result::is_err);
    index_page(hit.expect("a key on page 3"));
}

/// A checkpoint while a dropped table's dead bytes are still being added
/// gives up: its live bytes would count the table's records forever.
#[test]
fn a_checkpoint_while_a_drop_is_being_counted_gives_up() {
    let (_fs, store) = store(plain());
    let a = store.table("a").unwrap();
    for i in 0..10 {
        a.set(k(i), v(i, 0)).unwrap();
    }
    let tried = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&tried);
    store.on_phase(move |inner, now| {
        if now == Phase::Dropped {
            *seen.lock().unwrap() = Some(inner.checkpoint().unwrap());
        }
    });
    store.drop_table("a").unwrap();
    assert_eq!(*tried.lock().unwrap(), Some(Checkpointed::GaveUp));
    assert_eq!(written(&store), 1);
}

/// In `Never`, the freeze makes the log durable to the end its meta
/// names (DESIGN 9.1).
#[test]
fn a_checkpoint_syncs_the_log_first() {
    let (_fs, store) = store(Options {
        sync: SyncMode::Never,
        ..plain()
    });
    fill(&store, 3, 0);
    let active = store.active();
    assert!(active.synced() < active.len());
    written(&store);
    assert_eq!(active.synced(), active.len());
}

/// A checkpoint during a compaction's repoint starts its replay at the
/// copies, which it does not point at, though writes landed after them;
/// one after the repoint starts at the log's end.
#[test]
fn a_checkpoint_during_a_repoint_replays_from_the_copies() {
    let (_fs, store) = store(plain());
    fill(&store, 20, 0);
    fill(&store, 10, 1);
    let base = store.active().end();
    let x = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&x);
    store.on_phase(move |inner, now| match now {
        Phase::Reserved => inner.set(key(b"late"), value(b"1")).unwrap(),
        Phase::Copied => {
            assert_eq!(inner.checkpoint().unwrap(), Checkpointed::Written(1));
            seen.store(inner.durable_x(), Ordering::Relaxed);
        }
        _ => {}
    });
    store.compact().unwrap();
    assert!(store.published_end.load(Ordering::Relaxed) > base);
    assert_eq!(x.load(Ordering::Relaxed), base);
    assert_eq!(written(&store), 2);
    assert_eq!(
        store.durable_x(),
        store.published_end.load(Ordering::Relaxed)
    );
}

/// A Delete at or past the last checkpoint's X is carried by a compaction
/// that cleans the Set it hides: the checkpoint may still point at it
/// (DESIGN 4.6). Before any checkpoint, it is dropped as before.
#[test]
fn a_delete_past_the_checkpoint_is_carried_by_compaction() {
    let compacted = |checkpoint: bool| {
        let (_fs, store) = store(plain());
        fill(&store, 20, 0);
        if checkpoint {
            written(&store);
        }
        store.delete(k(3)).unwrap();
        store.compact().unwrap();
        assert_eq!(store.get(&k(3)).unwrap(), None);
        log_len(&store)
    };
    // The Delete record is 23 bytes.
    assert_eq!(compacted(false), 523);
    assert_eq!(compacted(true), 523 + 23);
}

/// A Delete carried only because it is past the checkpoint's X is dead
/// but not reclaimable until a later checkpoint's X passes its copy:
/// cleaning the copy before then would only carry it again.
#[test]
fn a_delete_carried_past_x_is_reclaimable_once_a_checkpoint_passes_it() {
    let (_fs, store) = store(plain());
    fill(&store, 20, 0);
    written(&store);
    store.delete(k(3)).unwrap();
    store.compact().unwrap();
    let carried = |store: &Store<MemFs>| {
        let segments = store.segments();
        let copy = segments.iter().find(|s| s.dead() > 0).expect("the copy");
        (copy.dead(), copy.reclaimable())
    };
    assert_eq!(carried(&store), (23, 0));
    // A checkpoint's X is at most the end of the last group published, so
    // it passes the copy only once a write lands after it.
    written(&store);
    assert_eq!(carried(&store), (23, 0));
    store.set(k(30), v(30, 0)).unwrap();
    written(&store);
    assert_eq!(carried(&store), (23, 23));
}

/// A compaction that copies nothing unmarks its reservation before it
/// lets go of it (DESIGN 4.3): a write at the reserved base afterwards is
/// not a copy, so a checkpoint replays from past it.
#[test]
fn a_compaction_that_copies_nothing_unmarks_its_copies_first() {
    let (_fs, store) = store(plain());
    store.set(k(1), v(1, 0)).unwrap();
    store.delete(k(1)).unwrap();
    let seen = Arc::new(AtomicU64::new(0));
    let saw = Arc::clone(&seen);
    store.on_phase(move |inner, now| {
        if now == Phase::Unlisted {
            inner.set(k(2), v(2, 0)).unwrap();
            assert_eq!(inner.checkpoint().unwrap(), Checkpointed::Written(1));
            saw.store(inner.durable_x(), Ordering::Relaxed);
        }
    });
    store.compact().unwrap();
    assert_eq!((log_len(&store), seen.load(Ordering::Relaxed)), (27, 77));
}

/// A first checkpoint that fails once its meta may be on disk still
/// carries Deletes past its X (DESIGN 9.2 and 4.6): a later open may load
/// that meta.
#[test]
fn a_first_checkpoint_failed_after_its_meta_carries_deletes_past_it() {
    let (fs, store) = store(plain());
    store.set(k(1), v(1, 0)).unwrap();
    fs.fail_one_sync_after(1);
    assert_eq!(store.checkpoint().unwrap(), Checkpointed::Off);
    store.delete(k(1)).unwrap();
    store.compact().unwrap();
    assert_eq!(log_len(&store), 23);
}

/// A root changed and checkpointed again and again keeps one origin, not
/// one for each checkpoint (DESIGN 6.3).
#[test]
fn origins_stay_one_link_deep_across_checkpoints() {
    let (_fs, store) = store(plain());
    for round in 0..10 {
        store.set(k(1), v(1, round)).unwrap();
        written(&store);
    }
    store.set(k(1), v(1, 10)).unwrap();
    assert_eq!(store.tables().tree(0).unwrap().origin_depth(), 1);
}

fn reopen(fs: &MemFs) -> Store<MemFs> {
    let store = Store::open_in(fs.clone(), Path::new(DIR), plain()).unwrap();
    store.set_checkpoint_cache(0);
    store
}

fn index_path() -> std::path::PathBuf {
    Path::new(DIR).join(INDEX_FILE_NAME)
}

/// `open` goes on from the newest checkpoint: the trees on its pages, and
/// the records past its X replayed, new tables' among them. The next
/// checkpoint takes the next generation.
#[test]
fn open_goes_on_from_the_newest_checkpoint() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    let x = store.durable_x();
    fill(&store, 20, 1);
    store.delete(k(39)).unwrap();
    store.table(b"t").unwrap().set(k(1), v(1, 7)).unwrap();
    drop(store);
    let store = reopen(&fs);
    assert!(store.tables().tree(0).unwrap().paged());
    assert_eq!(store.durable_x(), x);
    let check = |store: &Store<MemFs>| {
        for i in 0..39 {
            let round = usize::from(i < 20);
            assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, round)), "{i}");
        }
        assert_eq!(store.get(&k(39)).unwrap(), None);
        assert_eq!(
            store.table(b"t").unwrap().get(&k(1)).unwrap(),
            Some(v(1, 7))
        );
        assert_eq!(store.len(), 39);
        store.verify().unwrap();
    };
    check(&store);
    assert_eq!(written(&store), 2);
    assert_eq!(store.index_pages(), (24, 0, 8));
    drop(store);
    let store = reopen(&fs);
    check(&store);
}

/// A damaged newest meta leaves the checkpoint before it, and two leave
/// none: `open` removes the file and builds the index from the log.
#[test]
fn a_damaged_meta_falls_back_to_the_other_and_two_to_the_log() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    fill(&store, 40, 1);
    assert_eq!(written(&store), 2);
    fill(&store, 10, 2);
    let page = store.tables().tree(0).unwrap().page_size();
    drop(store);
    let damage = |at: usize| {
        let mut bytes = fs.read(&index_path()).unwrap();
        bytes[at..at + 8].fill(0);
        fs.put(&index_path(), &bytes);
    };
    let check = |store: &Store<MemFs>| {
        for i in 0..40 {
            let round = if i < 10 { 2 } else { 1 };
            assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, round)), "{i}");
        }
        store.verify().unwrap();
    };
    // Generation 2 is in slot 0.
    damage(0);
    let store = reopen(&fs);
    check(&store);
    assert_eq!(written(&store), 2);
    drop(store);
    damage(0);
    damage(page);
    let store = reopen(&fs);
    assert!(fs.read(&index_path()).is_none());
    assert!(!store.tables().tree(0).unwrap().paged());
    check(&store);
}

/// A power cut at any step after a checkpoint taken at each phase of a
/// compaction leaves every acknowledged write, read from that checkpoint
/// and the log past its X (DESIGN 4.3).
#[test]
fn a_cut_after_a_checkpoint_at_each_compaction_phase_loses_nothing() {
    for phase in [
        Phase::Reserved,
        Phase::Copied,
        Phase::Repointing,
        Phase::Repointed,
        Phase::Unlisted,
    ] {
        let (fs, store) = store(plain());
        fill(&store, 30, 0);
        for i in 0..10 {
            store.delete(k(i)).unwrap();
        }
        fill(&store, 5, 1);
        let taken = Arc::new(std::sync::Mutex::new(None));
        let take = Arc::clone(&taken);
        let disk = fs.clone();
        store.on_phase(move |inner, now| {
            if now == phase && take.lock().unwrap().is_none() {
                inner.set(k(40), v(40, 0)).unwrap();
                // A key the compaction copies, newer than its copy.
                inner.set(k(15), v(15, 9)).unwrap();
                assert!(matches!(
                    inner.checkpoint().unwrap(),
                    Checkpointed::Written(_)
                ));
                inner.set(k(41), v(41, 0)).unwrap();
                *take.lock().unwrap() = Some(disk.disk());
            }
        });
        store.compact().unwrap();
        store.set(k(42), v(42, 0)).unwrap();
        drop(store);
        let at_phase = taken.lock().unwrap().take().expect("the phase came");
        let mut from_checkpoint = 0;
        for (disk, all) in [(at_phase, false), (fs.disk(), true)] {
            for cut in disk.cuts() {
                let store = reopen(&MemFs::after(&disk, cut));
                from_checkpoint += usize::from(store.tables().tree(0).unwrap().paged());
                for i in 0..30 {
                    let want = match i {
                        0..5 => Some(v(i, 1)),
                        5..10 => None,
                        15 => Some(v(15, 9)),
                        _ => Some(v(i, 0)),
                    };
                    assert_eq!(store.get(&k(i)).unwrap(), want, "{phase:?} {i} {cut:?}");
                }
                for i in [40, 41] {
                    assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 0)), "{phase:?} {i}");
                }
                if all {
                    assert!(store.get(&k(42)).unwrap().is_some() || cut.keep == 0);
                }
                store.verify().unwrap();
            }
        }
        eprintln!("{phase:?}: {from_checkpoint} opens from the checkpoint");
        assert!(from_checkpoint > 0, "{phase:?}");
    }
}

/// The X of the checkpoint `open` went on from holds for compaction
/// (DESIGN 4.6): a Delete past it is carried.
#[test]
fn open_keeps_the_loaded_checkpoint_x_for_compaction() {
    let (fs, store) = store(plain());
    store.set(k(1), v(1, 0)).unwrap();
    written(&store);
    drop(store);
    let store = reopen(&fs);
    store.delete(k(1)).unwrap();
    store.compact().unwrap();
    assert_eq!(log_len(&store), 23);
}

/// A segment the checkpoint points into may be gone once a compaction
/// cleaned it, when every record of it the checkpoint points at is dead
/// past X: replay removes those entries, and `open` goes on from the
/// checkpoint, carrying the Delete again.
#[test]
fn a_checkpoint_into_a_segment_compacted_away_still_opens() {
    let (fs, store) = store(plain());
    store.set(k(1), v(1, 0)).unwrap();
    written(&store);
    store.delete(k(1)).unwrap();
    store.compact().unwrap();
    let x = store.durable_x();
    drop(store);
    let store = reopen(&fs);
    assert!(store.tables().tree(0).unwrap().paged());
    assert_eq!((store.durable_x(), store.get(&k(1)).unwrap()), (x, None));
    store.compact().unwrap();
    assert_eq!(log_len(&store), 23);
    store.verify().unwrap();
}

/// `repair` removes `tally.index` before it moves damage aside: a
/// checkpoint may point into what it moves.
#[test]
fn repair_removes_the_index() {
    let (fs, store) = store(plain());
    fill(&store, 5, 0);
    written(&store);
    drop(store);
    let log = Path::new(DIR).join(crate::segment::log_name(0));
    let mut bytes = fs.read(&log).unwrap();
    let third = crate::segment::FILE_HEADER_LEN as usize + 2 * 27;
    bytes[third + 20] ^= 1;
    fs.put(&log, &bytes);
    assert!(Store::repair_in(&fs, Path::new(DIR)).unwrap().is_some());
    assert!(fs.read(&index_path()).is_none());
    let store = reopen(&fs);
    for i in 0..2 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 0)));
    }
    assert_eq!(store.get(&k(2)).unwrap(), None);
    store.verify().unwrap();
}

/// The first checkpoint after `open` finds the pages the loaded checkpoint
/// doesn't reach, and writes into them (DESIGN 5.4): here the pages of the
/// checkpoint before it, so the file doesn't grow.
#[test]
fn the_first_checkpoint_after_open_reuses_pages_the_loaded_one_does_not_reach() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    fill(&store, 40, 1);
    written(&store);
    let pages = store.index_pages().0;
    drop(store);
    let store = reopen(&fs);
    fill(&store, 40, 2);
    written(&store);
    assert_eq!((pages, store.index_pages()), (23, (24, 0, 11)));
    for i in 0..40 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 2)));
    }
    store.verify().unwrap();
}

/// A damaged page of `tally.index` fails the reads that reach it, after
/// every reopen, since each loads the same pages: `repair` removes the
/// index though the log is sound (DESIGN 9.2, decision 9).
#[test]
fn repair_removes_an_index_with_a_damaged_page() {
    let (fs, store) = store(plain());
    fill(&store, 40, 0);
    written(&store);
    drop(store);
    let mut bytes = fs.read(&index_path()).unwrap();
    bytes[128 * 3 + 40] ^= 1;
    fs.put(&index_path(), &bytes);
    let store = reopen(&fs);
    let hit = (0..40).map(|i| store.get(&k(i))).find(Result::is_err);
    index_page(hit.expect("a key on page 3"));
    drop(store);
    assert!(Store::repair_in(&fs, Path::new(DIR)).unwrap().is_none());
    assert!(fs.read(&index_path()).is_none());
    let store = reopen(&fs);
    for i in 0..40 {
        assert_eq!(store.get(&k(i)).unwrap(), Some(v(i, 0)));
    }
    store.verify().unwrap();
}

/// A table dropped after the checkpoint open goes on from: its records
/// count as dead, from a walk of its tree alone (DESIGN 4.5).
#[test]
fn a_table_dropped_after_the_checkpoint_counts_dead_at_open() {
    let (fs, store) = store(plain());
    let a = store.table("a").unwrap();
    for i in 0..30 {
        a.set(k(i), v(i, 0)).unwrap();
    }
    fill(&store, 10, 0);
    written(&store);
    store.drop_table("a").unwrap();
    drop(store);
    let store = reopen(&fs);
    let dead: u64 = store.segments().iter().map(|s| s.dead()).sum();
    assert_eq!(
        (store.checkpoint_generation(), dead, log_len(&store)),
        (1, 933, 1234)
    );
    store.verify().unwrap();
}

/// A compaction of an all-dead active segment copies nothing and rolls
/// the active segment back to the start of its reservation. A checkpoint
/// frozen while it was reserved recorded those offsets as copies; what is
/// written there after must still replay.
#[test]
fn a_write_after_a_compaction_that_copies_nothing_survives_a_checkpoint_taken_during_it() {
    let (fs, store) = store(plain());
    store.set(k(0), v(0, 0)).unwrap();
    store.delete(k(0)).unwrap();
    store.on_phase(|inner, phase| {
        if phase == Phase::Reserved {
            inner.checkpoint().unwrap();
        }
    });
    store.compact().unwrap();
    store.set(k(2), v(2, 0)).unwrap();
    drop(store);
    let store = reopen(&fs);
    assert_eq!(
        (store.checkpoint_generation(), store.get(&k(2)).unwrap()),
        (1, Some(v(2, 0)))
    );
}
