//! Writes a store whose sealed segments have parity, damages segments and
//! parity files at will, and repairs until nothing is left to repair.
//!
//! `repair` must never change a byte of a segment to anything but its
//! original value: every byte left is the one written or the damage that
//! was there. Then `open` succeeds, no key reads an error, a key that reads
//! a value reads one written to it, and with only segments' parity
//! damaged every key reads back its last.

#![no_main]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use tally::{Compression, Key, Options, Store, Value};

#[derive(Arbitrary, Debug)]
struct Damage {
    /// A parity file instead of a segment.
    parity: bool,
    file: u8,
    at: u32,
    len: u16,
    byte: u8,
}

#[derive(Arbitrary, Debug)]
struct Input {
    /// Values compressed with LZ4, each a run of one byte broken every 16
    /// bytes, so that it compresses and the sets still fill segments.
    compress: bool,
    sets: Vec<(u8, u16, u8)>,
    damage: Vec<Damage>,
}

fn files(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_str().unwrap().ends_with(suffix))
        .collect();
    paths.sort();
    paths
}

fn key(k: u8) -> Key {
    Key::try_from(&[k][..]).unwrap()
}

fuzz_target!(|input: Input| {
    let dir = tempfile::tempdir().unwrap();
    let mut options = Options::default();
    options.auto_compact = None;
    options.segment_bytes = 8 << 10;
    if input.compress {
        options.compression = Compression::Lz4;
    }
    let store = tally::fuzz::open_inline(dir.path(), options).unwrap();
    let mut written: HashMap<u8, Vec<Vec<u8>>> = HashMap::new();
    for (k, len, byte) in input.sets.into_iter().take(200) {
        let mut value = vec![byte; usize::from(len % 3000) + 1];
        if input.compress {
            for (i, b) in value.iter_mut().enumerate().step_by(16) {
                *b = i as u8;
            }
        }
        store
            .set(key(k), Value::try_from(&value[..]).unwrap())
            .unwrap();
        written.entry(k).or_default().push(value);
    }
    drop(store);

    let original: BTreeMap<PathBuf, Vec<u8>> = files(dir.path(), ".log")
        .into_iter()
        .map(|p| {
            let bytes = std::fs::read(&p).unwrap();
            (p, bytes)
        })
        .collect();
    let parity = files(dir.path(), ".parity");
    let mut damaged_segments = false;
    for d in input.damage.iter().take(8) {
        let targets: Vec<&PathBuf> = if d.parity {
            parity.iter().collect()
        } else {
            original.keys().collect()
        };
        if targets.is_empty() {
            continue;
        }
        let path = targets[usize::from(d.file) % targets.len()];
        let mut bytes = std::fs::read(path).unwrap();
        if bytes.is_empty() {
            continue;
        }
        let at = d.at as usize % bytes.len();
        let end = (at + usize::from(d.len) + 1).min(bytes.len());
        bytes[at..end].fill(d.byte);
        damaged_segments |= !d.parity;
        std::fs::write(path, &bytes).unwrap();
    }
    let damaged: BTreeMap<PathBuf, Vec<u8>> = original
        .keys()
        .map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect();

    for _ in 0..64 {
        match Store::repair(dir.path()) {
            Ok(None) => break,
            Ok(Some(_)) => {}
            Err(_) => return,
        }
    }
    for (path, before) in &original {
        let Ok(now) = std::fs::read(path) else {
            continue;
        };
        let was = &damaged[path];
        for (i, &b) in now.iter().enumerate() {
            assert!(
                before.get(i) == Some(&b) || was.get(i) == Some(&b),
                "{}: byte {i} is neither written nor damaged",
                path.display()
            );
        }
    }

    let store = Store::open(dir.path()).unwrap();
    for (k, values) in &written {
        let read = store.get(&key(*k)).unwrap();
        if damaged_segments {
            if let Some(v) = read {
                assert!(values.iter().any(|w| w[..] == *v.as_bytes()), "key {k}");
            }
        } else {
            let last = values.last().unwrap();
            assert_eq!(
                read.map(|v| v.as_bytes().to_vec()).as_ref(),
                Some(last),
                "key {k}"
            );
        }
    }
});
