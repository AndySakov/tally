//! Parity of sealed segments, and `repair` restoring from it
//! (REDUNDANCY.md).

#![allow(clippy::single_range_in_vec_init)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::*;
use crate::mem_fs::MemFs;
use crate::parity;
use crate::segment::{FILE_HEADER_LEN, hint_name, parity_name, restore_name};
use crate::{CorruptionReason, Cut, Error, Key, Value};

const DIR: &str = "/db";
/// Each record is 1,022 bytes: a 3-byte key and a 1,000-byte value.
const RECORD: u64 = 19 + 3 + 1_000;
/// 294 records fill the first segment, 300,468 bytes in a file of 300,485:
/// 74 blocks, so 64 data shards of 2 blocks, 4 parity shards, and 2 rows.
const SEALED_LEN: u64 = 294 * RECORD;

fn options(parity: bool) -> Options {
    Options {
        auto_compact: None,
        segment_bytes: 300_000,
        parity,
        ..Options::default()
    }
}

fn key(i: u32) -> Key {
    Key::try_from(format!("{i:03}").as_bytes()).unwrap()
}

fn value(i: u32) -> Value {
    Value::try_from(&[(i % 251) as u8; 1_000][..]).unwrap()
}

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn path(name: String) -> PathBuf {
    dir().join(name)
}

/// A store whose first segment is sealed, with 294 records, and whose
/// second holds one more.
fn sealed(fs: &MemFs, parity: bool) -> Store<MemFs> {
    let store = Store::open_in(fs.clone(), dir(), options(parity)).unwrap();
    for i in 0..295 {
        store.set(key(i), value(i)).unwrap();
    }
    assert_eq!(store.segments()[1].base, SEALED_LEN);
    store
}

fn reads_back(store: &Store<MemFs>, keys: std::ops::Range<u32>) {
    for i in keys {
        assert_eq!(store.get(&key(i)).unwrap(), Some(value(i)), "key {i}");
    }
}

/// Sets the bytes of `blocks` of the segment file at `base` to `byte`.
fn damage(fs: &MemFs, base: u64, blocks: &[u64], byte: u8) {
    let path = path(log_name(base));
    let mut bytes = fs.read(&path).unwrap();
    for &block in blocks {
        let at = (block * 4096) as usize;
        let end = (at + 4096).min(bytes.len());
        bytes[at..end].fill(byte);
    }
    fs.put(&path, &bytes);
}

fn parity_files(fs: &MemFs) -> Vec<u64> {
    let mut bases: Vec<u64> = fs
        .list(dir())
        .unwrap()
        .iter()
        .filter_map(|n| crate::segment::parse_parity_name(n))
        .collect();
    bases.sort_unstable();
    bases
}

/// The parity a fresh encode of the segment at `base` gives.
fn fresh_parity(fs: &MemFs, base: u64) -> Vec<u8> {
    let file = fs.open_existing(&path(log_name(base))).unwrap();
    let len = file.size().unwrap();
    parity::encoded(&file, base, len)
}

#[test]
fn a_sealed_segment_gets_parity_that_matches_a_fresh_encode() {
    let fs = MemFs::new();
    let store = sealed(&fs, true);
    assert_eq!(parity_files(&fs), [0]);
    let bytes = fs.read(&path(parity_name(0))).unwrap();
    assert_eq!(bytes.len(), 29 + 8 * 4096 + 4 * (74 + 8) + 8);
    assert_eq!(bytes, fresh_parity(&fs, 0));
    store.verify().unwrap();
}

#[test]
fn repair_restores_damage_within_m_blocks_a_row_byte_for_byte() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let original = fs.read(&path(log_name(0))).unwrap();
    // Blocks 10 to 17: four in each of the two rows.
    damage(&fs, 0, &[10, 11, 12, 13, 14, 15, 16, 17], 0);
    assert!(matches!(
        Store::open_in(fs.clone(), dir(), options(true)).map(drop),
        Ok(())
    ));
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![40_943..73_711],
            cut: None,
        })
    );
    assert_eq!(fs.read(&path(log_name(0))).unwrap(), original);
    assert!(fs.read(&path(hint_name(0))).is_some(), "the hint stays");
    assert_eq!(
        fs.read(&path(parity_name(0))).unwrap(),
        fresh_parity(&fs, 0)
    );
    assert_eq!(Store::repair_in(&fs, dir()).unwrap(), None);
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    reads_back(&store, 0..295);
    store.verify().unwrap();
}

#[test]
fn repair_restores_a_block_that_fails_to_read() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let original = fs.read(&path(log_name(0))).unwrap();
    fs.fail_reads(&path(log_name(0)), 5 * 4096 + 100..5 * 4096 + 101);
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![20_463..24_559],
            cut: None,
        })
    );
    assert_eq!(fs.read(&path(log_name(0))).unwrap(), original);
}

#[test]
fn repair_restores_a_damaged_file_header() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let original = fs.read(&path(log_name(0))).unwrap();
    let mut bytes = original.clone();
    bytes[14] ^= 1;
    fs.put(&path(log_name(0)), &bytes);
    assert!(matches!(
        Store::open_in(fs.clone(), dir(), options(true)).map(drop),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::SegmentHeader
        })
    ));
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![0..4_079],
            cut: None,
        })
    );
    assert_eq!(fs.read(&path(log_name(0))).unwrap(), original);
}

#[test]
fn damage_parity_cannot_restore_is_moved_aside_after_what_it_can() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    // Block 5 alone in row 1; blocks 20 to 28 give row 0 five.
    damage(&fs, 0, &[5, 20, 22, 24, 26, 28], 0xff);
    let first_bad = 80 * RECORD;
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![20_463..24_559],
            cut: Some(Cut {
                offset: first_bad,
                dropped: SEALED_LEN - first_bad,
                side_file: Some(SideFile {
                    path: dir().join(format!("tally.log.corrupt-{first_bad}")),
                    unreadable: vec![],
                }),
            }),
        })
    );
    assert_eq!(parity_files(&fs), [] as [u64; 0], "it no longer matches");
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    reads_back(&store, 0..80);
    assert_eq!(store.get(&key(80)).unwrap(), None);
    reads_back(&store, 294..295);
    store.verify().unwrap();
}

#[test]
fn a_restore_over_records_that_rotted_before_their_parity_is_refused_and_moved_aside() {
    let fs = MemFs::new();
    drop(sealed(&fs, false));
    let rotten = 10 * RECORD;
    let log = path(log_name(0));
    let mut bytes = fs.read(&log).unwrap();
    bytes[(FILE_HEADER_LEN + rotten + 30) as usize] ^= 1;
    fs.put(&log, &bytes);
    drop(Store::open_in(fs.clone(), dir(), options(true)).unwrap());
    assert_eq!(parity_files(&fs), [0], "encoded over the rotten record");
    damage(&fs, 0, &[5], 0xff);
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![],
            cut: Some(Cut {
                offset: rotten,
                dropped: SEALED_LEN - rotten,
                side_file: Some(SideFile {
                    path: dir().join(format!("tally.log.corrupt-{rotten}")),
                    unreadable: vec![],
                }),
            }),
        })
    );
    assert!(fs.read(&path(restore_name(0))).is_none());
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    reads_back(&store, 0..10);
    assert_eq!(store.get(&key(10)).unwrap(), None);
    reads_back(&store, 294..295);
    store.verify().unwrap();
}

#[test]
fn a_sealed_segment_cut_short_on_a_record_boundary_fails_open_and_repair_restores_its_tail() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let original = fs.read(&path(log_name(0))).unwrap();
    fs.put(
        &path(log_name(0)),
        &original[..original.len() - RECORD as usize],
    );
    assert!(matches!(
        Store::open_in(fs.clone(), dir(), options(true)).map(drop),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::CutShort
        })
    ));
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![298_991..SEALED_LEN],
            cut: None,
        })
    );
    assert_eq!(fs.read(&path(log_name(0))).unwrap(), original);
    reads_back(
        &Store::open_in(fs.clone(), dir(), options(true)).unwrap(),
        0..295,
    );
}

#[test]
fn missing_parity_passes_verify_and_open_writes_it() {
    let fs = MemFs::new();
    let store = sealed(&fs, true);
    fs.remove(&path(parity_name(0))).unwrap();
    store.verify().unwrap();
    drop(store);
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    assert_eq!(parity_files(&fs), [0]);
    assert_eq!(
        fs.read(&path(parity_name(0))).unwrap(),
        fresh_parity(&fs, 0)
    );
    store.verify().unwrap();
}

#[test]
fn damaged_parity_fails_verify_and_repair_removes_it_for_open_to_write_again() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let mut bytes = fs.read(&path(parity_name(0))).unwrap();
    bytes[29 + 100] ^= 1;
    fs.put(&path(parity_name(0)), &bytes);
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    assert!(matches!(
        store.verify(),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::Parity
        })
    ));
    drop(store);
    assert_eq!(Store::repair_in(&fs, dir()).unwrap(), None);
    assert_eq!(parity_files(&fs), [] as [u64; 0]);
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    assert_eq!(
        fs.read(&path(parity_name(0))).unwrap(),
        fresh_parity(&fs, 0)
    );
    store.verify().unwrap();
}

#[test]
fn parity_for_another_length_is_removed_by_open_and_fails_verify() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    // Valid parity, for the first 5,000 bytes of the segment's file.
    let scratch = MemFs::new();
    scratch.put(
        Path::new("/s"),
        &fs.read(&path(log_name(0))).unwrap()[..5_000],
    );
    let file = scratch.open_existing(Path::new("/s")).unwrap();
    let shorter = parity::encoded(&file, 0, 5_000);
    fs.put(&path(parity_name(0)), &shorter);
    let store = Store::open_in(fs.clone(), dir(), options(false)).unwrap();
    assert_eq!(parity_files(&fs), [] as [u64; 0]);
    fs.put(&path(parity_name(0)), &shorter);
    assert!(matches!(
        store.verify(),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::Parity
        })
    ));
}

#[test]
fn with_parity_off_none_is_written_but_what_exists_still_restores() {
    let fs = MemFs::new();
    let store = sealed(&fs, false);
    store.compact().unwrap();
    for i in 295..600 {
        store.set(key(i), value(i)).unwrap();
    }
    drop(store);
    drop(Store::open_in(fs.clone(), dir(), options(false)).unwrap());
    assert_eq!(parity_files(&fs), [] as [u64; 0]);

    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let original = fs.read(&path(log_name(0))).unwrap();
    drop(Store::open_in(fs.clone(), dir(), options(false)).unwrap());
    assert_eq!(parity_files(&fs), [0], "kept");
    damage(&fs, 0, &[3], 0);
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![12_271..16_367],
            cut: None,
        })
    );
    assert_eq!(fs.read(&path(log_name(0))).unwrap(), original);
}

#[test]
fn compaction_removes_parity_with_its_segment() {
    let fs = MemFs::new();
    let store = sealed(&fs, true);
    for i in 295..590 {
        store.set(key(i), value(i)).unwrap();
    }
    let bases: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    assert_eq!(bases, [0, SEALED_LEN, 2 * SEALED_LEN]);
    assert_eq!(parity_files(&fs), [0, SEALED_LEN]);
    store.compact().unwrap();
    let bases: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    assert_eq!(bases, [2 * SEALED_LEN + 2 * RECORD]);
    assert_eq!(parity_files(&fs), [] as [u64; 0]);
    reads_back(&store, 0..590);
}

#[test]
fn open_removes_parity_whose_segment_is_gone_and_the_newest_segments() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let parity = fs.read(&path(parity_name(0))).unwrap();
    fs.put(&path(parity_name(999_999)), &parity);
    fs.put(&path(parity_name(SEALED_LEN)), &parity);
    drop(Store::open_in(fs.clone(), dir(), options(true)).unwrap());
    assert_eq!(parity_files(&fs), [0]);
}

#[test]
fn parity_not_yet_written_passes_verify_and_repair_moves_damage_aside() {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    {
        // A compaction running on this thread: the parity waits for it.
        let _compacting = store.compacting();
        for i in 0..295 {
            store.set(key(i), value(i)).unwrap();
        }
    }
    assert_eq!(store.unprotected(), [0]);
    store.verify().unwrap();
    assert_eq!(parity_files(&fs), [] as [u64; 0]);
    drop(store);
    damage(&fs, 0, &[10], 0);
    let first_bad = 40_943 / RECORD * RECORD;
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        Some(Repaired {
            restored: vec![],
            cut: Some(Cut {
                offset: first_bad,
                dropped: SEALED_LEN - first_bad,
                side_file: Some(SideFile {
                    path: dir().join(format!("tally.log.corrupt-{first_bad}")),
                    unreadable: vec![],
                }),
            }),
        })
    );
}

#[test]
fn segments_waiting_for_parity_get_it_oldest_first() {
    let fs = MemFs::new();
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    {
        let _compacting = store.compacting();
        for i in 0..885 {
            store.set(key(i), value(i)).unwrap();
        }
    }
    assert_eq!(store.unprotected(), [0, SEALED_LEN, 2 * SEALED_LEN]);
    let order = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&order);
    store.on_phase(move |_, phase| {
        if let Phase::Protecting(base) = phase {
            seen.lock().unwrap().push(base);
        }
    });
    store.set(key(0), value(0)).unwrap();
    assert_eq!(*order.lock().unwrap(), [0, SEALED_LEN, 2 * SEALED_LEN]);
    assert_eq!(parity_files(&fs), [0, SEALED_LEN, 2 * SEALED_LEN]);
}

/// The store's thread writes parity, and a drop stops it partway: the next
/// `open` removes what it wrote and writes it again. The drop waits for the
/// thread to start on the parity: dropped before, the thread stops without
/// creating the file.
#[test]
fn a_parity_cut_short_by_drop_is_removed_and_written_again_by_open() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), options(true)).unwrap();
    let (started, protecting) = std::sync::mpsc::channel();
    let started = Mutex::new(started);
    store.on_phase(move |inner, phase| {
        if let Phase::Protecting(0) = phase {
            inner.ask_to_stop();
            hold(&started).send(()).unwrap();
        }
    });
    for i in 0..295 {
        store.set(key(i), value(i)).unwrap();
    }
    protecting.recv().unwrap();
    drop(store);
    let parity_path = tmp.path().join(parity_name(0));
    let left = std::fs::read(&parity_path).unwrap();
    assert_eq!(
        left.len(),
        0,
        "stopped in the first pass, before the header"
    );

    let store = Store::open_in(OsFs, tmp.path(), options(true)).unwrap();
    let file = OsFs.open_existing(&tmp.path().join(log_name(0))).unwrap();
    let len = file.size().unwrap();
    assert_eq!(
        std::fs::read(&parity_path).unwrap(),
        parity::encoded(&file, 0, len)
    );
    store.verify().unwrap();
}

/// With parity on and automatic compaction off, the store still has a
/// thread, and a write does not wait for the parity of the segment it
/// sealed.
#[test]
fn the_stores_thread_writes_parity_with_automatic_compaction_off() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), options(true)).unwrap();
    assert!(store.background.is_some());
    let (sent, written) = std::sync::mpsc::channel();
    let sent = Mutex::new(sent);
    store.on_phase(move |_, phase| {
        if let Phase::Protecting(base) = phase {
            sent.lock().unwrap().send(base).unwrap();
        }
    });
    for i in 0..295 {
        store.set(key(i), value(i)).unwrap();
    }
    assert_eq!(
        written
            .recv_timeout(std::time::Duration::from_secs(60))
            .unwrap(),
        0
    );
    drop(store);
    let off = Store::open_with(tmp.path(), options(false)).unwrap();
    assert!(off.background.is_none());
}

#[test]
fn a_copy_sealed_by_a_write_during_its_compaction_gets_parity() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fs = MemFs::new();
    let store = sealed(&fs, true);
    assert_eq!(parity_files(&fs), [0]);
    let done = AtomicBool::new(false);
    store.on_phase(move |inner, phase| {
        if phase == Phase::Reserved && !done.swap(true, Ordering::Relaxed) {
            inner.set(key(900), value(900)).unwrap();
        }
    });
    store.compact().unwrap();
    let bases: Vec<u64> = store.segments().iter().map(|s| s.base).collect();
    assert_eq!(bases, [SEALED_LEN + RECORD, 2 * SEALED_LEN + 2 * RECORD]);
    assert_eq!(parity_files(&fs), [SEALED_LEN + RECORD]);
    assert_eq!(
        fs.read(&path(parity_name(SEALED_LEN + RECORD))).unwrap(),
        fresh_parity(&fs, SEALED_LEN + RECORD)
    );
}

/// Block 5 alone in row 1, which parity could restore, and in row 0
/// blocks 20, 22, 24 and 26 damaged and 28 failing to read: five, too many.
fn damage_with_an_unreadable_block(fs: &MemFs) {
    damage(fs, 0, &[5, 20, 22, 24, 26], 0xff);
    fs.fail_reads(&path(log_name(0)), 28 * 4096 + 10..28 * 4096 + 11);
}

/// What `repair` returns for [`damage_with_an_unreadable_block`]: the
/// first bad record is block 5's, and block 28's bytes are marked as
/// failing to read.
fn moved_aside_with_block_28_unreadable() -> Option<Repaired> {
    let first_bad = 20 * RECORD;
    Some(Repaired {
        restored: vec![],
        cut: Some(Cut {
            offset: first_bad,
            dropped: SEALED_LEN - first_bad,
            side_file: Some(SideFile {
                path: dir().join(format!("tally.log.corrupt-{first_bad}")),
                unreadable: vec![94_231..98_327],
            }),
        }),
    })
}

#[test]
fn a_block_that_fails_to_read_in_a_row_parity_cannot_restore_is_moved_aside_as_unreadable() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    damage_with_an_unreadable_block(&fs);
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        moved_aside_with_block_28_unreadable()
    );
    assert_eq!(parity_files(&fs), [] as [u64; 0]);
    assert!(fs.read(&path(restore_name(0))).is_none());
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    reads_back(&store, 0..20);
    reads_back(&store, 294..295);
}

#[test]
fn without_parity_a_block_that_fails_to_read_is_moved_aside_as_unreadable() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    fs.remove(&path(parity_name(0))).unwrap();
    damage_with_an_unreadable_block(&fs);
    assert_eq!(
        Store::repair_in(&fs, dir()).unwrap(),
        moved_aside_with_block_28_unreadable()
    );
}

#[test]
fn parity_open_cannot_remove_does_not_fail_open_and_is_written_again() {
    let fs = MemFs::new();
    drop(sealed(&fs, true));
    let torn = fs.read(&path(parity_name(0))).unwrap()[..100].to_vec();
    fs.put(&path(parity_name(0)), &torn);
    fs.fail_removes_after(0);
    let store = Store::open_in(fs.clone(), dir(), options(true)).unwrap();
    assert_eq!(
        fs.read(&path(parity_name(0))).unwrap(),
        fresh_parity(&fs, 0)
    );
    reads_back(&store, 0..295);
    store.verify().unwrap();
}
