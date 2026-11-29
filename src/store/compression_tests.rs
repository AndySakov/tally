//! Values stored compressed (DESIGN.md, Compression).

use std::fs;
use std::path::Path;

use super::*;
use crate::record::tests::SET_A_COMPRESSED;
use crate::record::{COMPRESSED, Place, SYNCED, encode};
use crate::segment::{FILE_HEADER_LEN, log_name, segment_file};
use crate::{Compression, UnsupportedReason};

fn key(bytes: &[u8]) -> Key {
    Key::try_from(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    Value::try_from(bytes).unwrap()
}

fn lz4() -> Options {
    Options {
        compression: Compression::Lz4,
        ..Options::default()
    }
}

/// The records of every segment, in log order.
fn log_bytes(dir: &Path) -> Vec<u8> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| crate::segment::parse_log_name(name).is_some())
        .collect();
    names.sort();
    names
        .iter()
        .flat_map(|name| fs::read(dir.join(name)).unwrap()[FILE_HEADER_LEN as usize..].to_vec())
        .collect()
}

fn get(store: &Store, k: &[u8]) -> Option<Vec<u8>> {
    store.get(&key(k)).unwrap().map(|v| v.as_bytes().to_vec())
}

/// 960 bytes that LZ4 stores in under 100.
fn text() -> Vec<u8> {
    b"tally ".repeat(160)
}

/// Every byte value once: no run LZ4 can copy.
fn noise() -> Vec<u8> {
    (0..=255).collect()
}

#[test]
fn lz4_stores_a_value_compressed_and_get_returns_it_whole() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), lz4()).unwrap();
    store.set(key(b"a"), value(&text())).unwrap();
    assert_eq!(get(&store, b"a"), Some(text()));
    let log = log_bytes(tmp.path());
    assert_eq!(log[4], 0x01 | SYNCED | COMPRESSED);
    assert_eq!(log[HEADER_LEN + 1..HEADER_LEN + 6], [1, 0xc0, 0x03, 0, 0]);
    assert!(log.len() < 120, "{} bytes of log", log.len());
    drop(store);

    let store = Store::open(tmp.path()).unwrap();
    assert_eq!(get(&store, b"a"), Some(text()));
    store.verify().unwrap();
}

#[test]
fn a_record_written_by_hand_reads_back_its_value() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(
        tmp.path().join(log_name(0)),
        segment_file(0, &SET_A_COMPRESSED),
    )
    .unwrap();
    let store = Store::open(tmp.path()).unwrap();
    assert_eq!(get(&store, b"a"), Some(vec![b'a'; 20]));
    store.verify().unwrap();
}

#[test]
fn an_incompressible_value_is_stored_as_it_is() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), lz4()).unwrap();
    store.set(key(b"a"), value(&noise())).unwrap();
    store.set(key(b"b"), value(b"hi")).unwrap();
    assert_eq!(get(&store, b"a"), Some(noise()));
    let log = log_bytes(tmp.path());
    assert_eq!(log.len(), (HEADER_LEN + 1 + 256) + (HEADER_LEN + 1 + 2));
    assert_eq!(log[4], 0x01 | SYNCED);
    assert_eq!(log[HEADER_LEN + 1..HEADER_LEN + 1 + 256], noise()[..]);
    assert_eq!(log[HEADER_LEN + 1 + 256 + 4], 0x01 | SYNCED);
}

#[test]
fn an_empty_value_is_stored_as_it_is() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), lz4()).unwrap();
    store.set(key(b"a"), value(b"")).unwrap();
    assert_eq!(get(&store, b"a"), Some(Vec::new()));
    let log = log_bytes(tmp.path());
    assert_eq!(log.len(), HEADER_LEN + 1);
    assert_eq!(log[4], 0x01 | SYNCED);
}

/// Each record carries its own flag, so a store reopened with another
/// setting reads what it holds, and compaction copies each record as it
/// was stored.
#[test]
fn a_store_reopened_with_another_setting_reads_both_kinds_of_record() {
    let tmp = tempfile::tempdir().unwrap();
    let plain = Store::open(tmp.path()).unwrap();
    plain.set(key(b"a"), value(&text())).unwrap();
    plain.set(key(b"gone"), value(b"x")).unwrap();
    drop(plain);

    let compressing = Store::open_with(tmp.path(), lz4()).unwrap();
    let mut batch = Batch::new();
    batch
        .set(key(b"b"), value(&text()))
        .set(key(b"c"), value(&noise()))
        .delete(key(b"gone"));
    compressing.write(batch).unwrap();
    assert_eq!(get(&compressing, b"a"), Some(text()));
    assert_eq!(get(&compressing, b"b"), Some(text()));
    drop(compressing);

    let plain = Store::open(tmp.path()).unwrap();
    let before = log_bytes(tmp.path());
    let a_len = HEADER_LEN + 1 + text().len();
    assert_eq!(before[4], 0x01 | SYNCED, "a, raw");
    assert_eq!(before[a_len + 4], 0x01 | SYNCED, "gone, raw");
    let batch_at = a_len + HEADER_LEN + 4 + 1;
    assert_eq!(before[batch_at + 4], 0x03 | SYNCED);
    assert_eq!(
        before[batch_at + 27 + 4],
        0x41 | COMPRESSED,
        "b, in the batch"
    );
    plain.compact().unwrap();
    let after = log_bytes(tmp.path());
    let b_header = batch_at + 27;
    let b_len =
        u32::from_le_bytes(before[b_header + 7..b_header + 11].try_into().unwrap()) as usize;
    assert_eq!(after[4], 0x01 | SYNCED, "a copied raw");
    assert_eq!(
        after[a_len + 4],
        0x01 | SYNCED | COMPRESSED,
        "b copied compressed"
    );
    assert_eq!(
        after[a_len + HEADER_LEN..a_len + HEADER_LEN + 1 + b_len],
        before[b_header + HEADER_LEN..b_header + HEADER_LEN + 1 + b_len],
        "b's stored bytes copied as they are"
    );
    assert_eq!(
        after[a_len + HEADER_LEN + 1 + b_len + 4],
        0x01 | SYNCED,
        "c, raw"
    );
    for k in [&b"a"[..], b"b"] {
        assert_eq!(get(&plain, k), Some(text()));
    }
    assert_eq!(get(&plain, b"c"), Some(noise()));
    assert_eq!(get(&plain, b"gone"), None);
    drop(plain);

    let store = Store::open_with(tmp.path(), lz4()).unwrap();
    assert_eq!(get(&store, b"b"), Some(text()));
    store.verify().unwrap();
}

#[test]
fn a_corrupted_compressed_payload_fails_its_checksum() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open_with(tmp.path(), lz4()).unwrap();
    store.set(key(b"a"), value(&text())).unwrap();
    let path = tmp.path().join(log_name(0));
    let mut file = fs::read(&path).unwrap();
    let in_codec_bytes = FILE_HEADER_LEN as usize + HEADER_LEN + 1 + 8;
    file[in_codec_bytes] ^= 0x01;
    fs::write(&path, file).unwrap();
    assert!(matches!(
        store.get(&key(b"a")),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::PayloadChecksum
        })
    ));
    assert!(matches!(
        store.verify(),
        Err(Error::Corruption {
            offset: 0,
            reason: CorruptionReason::PayloadChecksum
        })
    ));
}

/// A store whose records are `b` = `hi` at 0, then `a` = `stored` at 22,
/// flagged compressed, with valid checksums.
fn store_with_compressed(dir: &Path, stored: &[u8]) -> Store {
    let mut log = Vec::new();
    for (k, v, compressed) in [(&b"b"[..], &b"hi"[..], false), (b"a", stored, true)] {
        let record = Record::Set {
            table: 0,
            key: key(k),
            value: value(v),
            compressed,
        };
        encode(&record, Place::Top, log.len() as u64, &mut log);
    }
    fs::write(dir.join(log_name(0)), segment_file(0, &log)).unwrap();
    Store::open(dir).unwrap()
}

#[test]
fn a_value_that_fails_to_decompress_after_its_checksum_passed_is_corrupt() {
    let tmp = tempfile::tempdir().unwrap();
    let mut stored = SET_A_COMPRESSED[HEADER_LEN + 1..].to_vec();
    stored[1] = 21;
    let store = store_with_compressed(tmp.path(), &stored);
    let decompress = Error::Corruption {
        offset: 22,
        reason: CorruptionReason::Decompress,
    };
    assert_eq!(
        store.get(&key(b"a")).unwrap_err().to_string(),
        decompress.to_string()
    );
    assert_eq!(get(&store, b"b"), Some(b"hi".to_vec()));
    assert_eq!(
        store.verify().unwrap_err().to_string(),
        decompress.to_string()
    );
    store.compact().unwrap();
}

#[test]
fn a_reserved_codec_or_a_length_over_the_limit_is_unsupported_and_kept() {
    for (stored, reason) in [
        (vec![2, 1, 0, 0, 0, 0], UnsupportedReason::UnknownCodec(2)),
        (vec![0, 1, 0, 0, 0, 0], UnsupportedReason::UnknownCodec(0)),
        (
            vec![1, 0x01, 0x00, 0x00, 0x01, 0],
            UnsupportedReason::OverLimit {
                field: crate::Field::Value,
                len: (16 << 20) + 1,
                max: 16 << 20,
            },
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let store = store_with_compressed(tmp.path(), &stored);
        let unsupported = Error::Unsupported { offset: 22, reason };
        assert_eq!(
            store.get(&key(b"a")).unwrap_err().to_string(),
            unsupported.to_string()
        );
        assert_eq!(
            store.verify().unwrap_err().to_string(),
            unsupported.to_string()
        );
        store.compact().unwrap();
        drop(store);
        let store = Store::open(tmp.path()).unwrap();
        let kept = store.get(&key(b"a")).unwrap_err();
        assert!(
            matches!(kept, Error::Unsupported { reason: r, .. } if r == reason),
            "compaction kept it: {kept}"
        );
    }
}
