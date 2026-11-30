//! `cargo bench`. `set` is bounded by fsync, so it is paired with a
//! baseline of a bare append + `sync_all` of the same size: the gap between
//! the two is tally's own cost.

use std::fs::{self, OpenOptions};
use std::hint::black_box;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tally::{Batch, Error, Key, Store, Value};

const VALUE_LEN: usize = 1024;

fn key_bytes(i: u64) -> String {
    format!("key-{i:010}")
}

fn key(i: u64) -> Key {
    Key::try_from(key_bytes(i).as_bytes()).unwrap()
}

/// Sample count for a group: `default`, or `TALLY_BENCH_SAMPLES` if set.
/// Groups set their own count, which overrides criterion's `--sample-size`.
fn samples(default: usize) -> usize {
    std::env::var("TALLY_BENCH_SAMPLES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn value(len: usize) -> Value {
    Value::try_from(&vec![0x5a; len][..]).unwrap()
}

/// Encodes one Set record at the end of `out`, whose first byte is at log
/// offset 0. A second, independent implementation of the format, so large
/// fixtures can be written without one fsync per record.
fn encode_set(out: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    let offset = out.len() as u64;
    let mut header = [0u8; 19];
    header[4] = 0x01;
    header[5..7].copy_from_slice(&(key.len() as u16).to_le_bytes());
    header[7..11].copy_from_slice(&(value.len() as u32).to_le_bytes());
    let mut digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64Nvme);
    digest.update(key);
    digest.update(value);
    header[11..19].copy_from_slice(&digest.finalize().to_le_bytes());
    let header_checksum =
        crc32c::crc32c_append(crc32c::crc32c(&offset.to_le_bytes()), &header[4..]);
    header[..4].copy_from_slice(&header_checksum.to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(key);
    out.extend_from_slice(value);
}

/// Writes `n` distinct Set records to the first segment in `dir`, then
/// checks that a store opened on it agrees, so a broken fixture fails
/// loudly.
fn write_fixture(dir: &Path, n: u64, value_len: usize) {
    let value_bytes = vec![0x5a; value_len];
    let mut out = Vec::new();
    for i in 0..n {
        encode_set(&mut out, key_bytes(i).as_bytes(), &value_bytes);
    }
    // Magic, version 4, base 0, and the CRC32C of those 13 bytes.
    let mut file = b"TLYS\x04".to_vec();
    file.extend_from_slice(&0u64.to_le_bytes());
    file.extend_from_slice(&crc32c::crc32c(&file).to_le_bytes());
    file.extend_from_slice(&out);
    fs::write(dir.join("tally.00000000000000000000.log"), file).unwrap();
    let store = Store::open(dir).unwrap();
    assert_eq!(store.get(&key(n - 1)).unwrap(), Some(value(value_len)));
}

fn set(c: &mut Criterion) {
    let mut group = c.benchmark_group("set");
    group
        .throughput(Throughput::Elements(1))
        .sample_size(samples(20))
        .measurement_time(Duration::from_secs(10));

    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(tmp.path()).unwrap();
    let mut i = 0;
    group.bench_function("1KiB value", |b| {
        b.iter_batched(
            || {
                i += 1;
                (key(i), value(VALUE_LEN))
            },
            |(k, v)| store.set(k, v).unwrap(),
            BatchSize::SmallInput,
        )
    });

    let mut record = Vec::new();
    encode_set(&mut record, key_bytes(0).as_bytes(), &[0x5a; VALUE_LEN]);
    let baseline = tempfile::tempdir().unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(baseline.path().join("baseline.log"))
        .unwrap();
    group.bench_function("baseline: write + sync_all", |b| {
        b.iter(|| {
            file.write_all(&record).unwrap();
            file.sync_all().unwrap();
        })
    });

    // Overwrites keep the log at the default trigger, so the store's
    // thread compacts every few hundred writes while they go on.
    const KEYS: u64 = 1000;
    let churn = tempfile::tempdir().unwrap();
    let store = Store::open(churn.path()).unwrap();
    let mut writes = 0;
    group.bench_function("1KiB value, overwriting 1,000 keys", |b| {
        b.iter_batched(
            || {
                writes += 1;
                (key(writes % KEYS), value(VALUE_LEN))
            },
            |(k, v)| store.set(k, v).unwrap(),
            BatchSize::SmallInput,
        )
    });
    group.finish();
    // Lets a running compaction finish, so its copies don't count twice.
    drop(store);
    let log_len: u64 = fs::read_dir(churn.path())
        .unwrap()
        .map(Result::unwrap)
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.len() == 30 && name.starts_with("tally.") && name.ends_with(".log")
        })
        .map(|e| e.metadata().unwrap().len())
        .sum();
    assert!(
        log_len <= 2 * KEYS * record.len() as u64,
        "{writes} overwrites left a {log_len}-byte log: compaction never ran"
    );
}

/// Sets from many threads at once share fsyncs (DESIGN.md, Group commit):
/// time per set, across all threads.
fn concurrent_set(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent set");
    group
        .throughput(Throughput::Elements(1))
        .sample_size(samples(10))
        .measurement_time(Duration::from_secs(10));
    for threads in [1u64, 4, 16, 64] {
        let tmp = tempfile::tempdir().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let next = AtomicU64::new(0);
        group.bench_with_input(
            BenchmarkId::new("1KiB value, threads", threads),
            &threads,
            |b, &threads| {
                b.iter_custom(|iters| {
                    let start = Instant::now();
                    thread::scope(|scope| {
                        for t in 0..threads {
                            let (store, next) = (&store, &next);
                            let share = iters / threads + u64::from(t < iters % threads);
                            scope.spawn(move || {
                                for _ in 0..share {
                                    let i = next.fetch_add(1, Ordering::Relaxed);
                                    store.set(key(i), value(VALUE_LEN)).unwrap();
                                }
                            });
                        }
                    });
                    start.elapsed()
                })
            },
        );
    }
    group.finish();
}

fn get(c: &mut Criterion) {
    let mut group = c.benchmark_group("get");
    group.throughput(Throughput::Elements(1));
    for n in [10_000u64, 1_000_000] {
        let tmp = tempfile::tempdir().unwrap();
        let value_len = if n > 10_000 { 100 } else { VALUE_LEN };
        write_fixture(tmp.path(), n, value_len);
        let store = Store::open(tmp.path()).unwrap();
        let keys: Vec<Key> = (0..n).map(key).collect();

        // A stride coprime to n visits every key, not just neighbours.
        let mut i = 0usize;
        let hit = format!("hit, {value_len}B value, warm cache");
        group.bench_with_input(BenchmarkId::new(hit, n), &n, |b, _| {
            b.iter(|| {
                i = (i + 7919) % keys.len();
                black_box(store.get(&keys[i]).unwrap())
            })
        });

        // Shares its first 8 bytes with every key, as a key of a
        // prefixed table would.
        let missing = Key::try_from(&b"key-0000absent"[..]).unwrap();
        group.bench_with_input(BenchmarkId::new("miss", n), &n, |b, _| {
            b.iter(|| black_box(store.get(&missing).unwrap()))
        });

        if n == 1_000_000 {
            let table = store.table("t").unwrap();
            for chunk in keys.chunks(10_000) {
                let mut batch = Batch::new();
                for k in chunk {
                    batch.set_in(
                        &table,
                        Key::try_from(k.as_bytes()).unwrap(),
                        value(value_len),
                    );
                }
                store.write(batch).unwrap();
            }
            let hit = format!("hit in a named table, {value_len}B value, warm cache");
            group.bench_with_input(BenchmarkId::new(hit, n), &n, |b, _| {
                b.iter(|| {
                    i = (i + 7919) % keys.len();
                    black_box(table.get(&keys[i]).unwrap())
                })
            });
            group.bench_with_input(BenchmarkId::new("miss in a named table", n), &n, |b, _| {
                b.iter(|| black_box(table.get(&missing).unwrap()))
            });
        }
    }
    group.finish();
}

/// Reading 1,000 keys in order, against 1,000 `get`s of the same keys.
fn range(c: &mut Criterion) {
    const N: u64 = 100_000;
    let mut group = c.benchmark_group("range");
    group.throughput(Throughput::Elements(1_000));
    let tmp = tempfile::tempdir().unwrap();
    write_fixture(tmp.path(), N, 100);
    let store = Store::open(tmp.path()).unwrap();
    let (from, to) = (key_bytes(50_000), key_bytes(51_000));
    group.bench_function("1,000 keys, 100B values", |b| {
        b.iter(|| {
            let read = store.range(from.as_bytes()..to.as_bytes());
            assert_eq!(read.map(Result::unwrap).count(), 1_000);
        })
    });
    let keys: Vec<Key> = (50_000..51_000).map(key).collect();
    group.bench_function("1,000 gets, 100B values", |b| {
        b.iter(|| {
            for key in &keys {
                black_box(store.get(key).unwrap());
            }
        })
    });
    group.finish();
}

fn open(c: &mut Criterion) {
    let mut group = c.benchmark_group("open");
    group.sample_size(samples(10));

    let empty = tempfile::tempdir().unwrap();
    group.bench_function("empty log, nothing dirty to sync", |b| {
        b.iter(|| Store::open(empty.path()).unwrap())
    });

    for n in [10_000u64, 100_000] {
        let tmp = tempfile::tempdir().unwrap();
        write_fixture(tmp.path(), n, 100);
        group.throughput(Throughput::Elements(n));
        group.bench_with_input(BenchmarkId::new("records, 100B values", n), &n, |b, _| {
            b.iter(|| Store::open(tmp.path()).unwrap())
        });
    }
    group.finish();
}

/// The pause a `set` or `delete` takes when it triggers compaction: every
/// live record read back, rewritten, fsynced, renamed and the directory
/// fsynced.
fn compact(c: &mut Criterion) {
    let mut group = c.benchmark_group("compact");
    group.sample_size(samples(10));
    for n in [10_000u64, 100_000] {
        let tmp = tempfile::tempdir().unwrap();
        write_fixture(tmp.path(), n, 100);
        let store = Store::open(tmp.path()).unwrap();
        group.throughput(Throughput::Elements(n));
        group.bench_with_input(
            BenchmarkId::new("live records, 100B values", n),
            &n,
            |b, _| b.iter(|| store.compact().unwrap()),
        );
    }
    group.finish();
}

/// Writes per second when one fsync covers a whole batch.
fn write(c: &mut Criterion) {
    let mut group = c.benchmark_group("write");
    group
        .sample_size(samples(20))
        .measurement_time(Duration::from_secs(10));
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(tmp.path()).unwrap();
    let mut i = 0;
    for size in [10u64, 100, 1000] {
        group.throughput(Throughput::Elements(size));
        group.bench_with_input(
            BenchmarkId::new("1KiB values, batch of", size),
            &size,
            |b, &size| {
                b.iter_batched(
                    || {
                        let mut batch = Batch::new();
                        for _ in 0..size {
                            i += 1;
                            batch.set(key(i), value(VALUE_LEN));
                        }
                        batch
                    },
                    |batch| store.write(batch).unwrap(),
                    BatchSize::SmallInput,
                )
            },
        );
    }
    group.finish();
}

/// A transaction that reads a key and sets it, from 1 and 16 threads over
/// 1,000 keys, retried on `Conflict`: time per commit, across all threads.
fn transaction(c: &mut Criterion) {
    let mut group = c.benchmark_group("transaction");
    group
        .throughput(Throughput::Elements(1))
        .sample_size(samples(10))
        .measurement_time(Duration::from_secs(10));
    for threads in [1u64, 16] {
        let tmp = tempfile::tempdir().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let next = AtomicU64::new(0);
        group.bench_with_input(
            BenchmarkId::new("read-modify-write of 1 of 1,000 keys, threads", threads),
            &threads,
            |b, &threads| {
                b.iter_custom(|iters| {
                    let start = Instant::now();
                    thread::scope(|scope| {
                        for t in 0..threads {
                            let (store, next) = (&store, &next);
                            let share = iters / threads + u64::from(t < iters % threads);
                            scope.spawn(move || {
                                for _ in 0..share {
                                    let k = key(next.fetch_add(1, Ordering::Relaxed) % 1_000);
                                    loop {
                                        let mut tx = store.transaction();
                                        let old = tx.get(&k).unwrap();
                                        let len = old.map_or(0, |v| v.as_bytes().len());
                                        tx.set(key_from(&k), value(1 + len % VALUE_LEN));
                                        match tx.commit() {
                                            Err(Error::Conflict) => continue,
                                            result => break result.unwrap(),
                                        }
                                    }
                                }
                            });
                        }
                    });
                    start.elapsed()
                })
            },
        );
    }
    group.finish();
}

fn key_from(k: &Key) -> Key {
    Key::try_from(k.as_bytes()).unwrap()
}

/// Removing 100k keys from the front in one transaction, with
/// `extract_if`, and as one batch of deletes, each one commit; and
/// `Store::pop_first` alone, one commit each.
fn pop(c: &mut Criterion) {
    const N: u64 = 100_000;
    let mut group = c.benchmark_group("pop");
    group.sample_size(samples(10));
    let fixture = || {
        let tmp = tempfile::tempdir().unwrap();
        write_fixture(tmp.path(), N, 100);
        let store = Store::open(tmp.path()).unwrap();
        (tmp, store)
    };
    group.throughput(Throughput::Elements(N));
    group.bench_function(
        "100k keys, 100B values, pop_first in one transaction",
        |b| {
            b.iter_batched(
                fixture,
                |(_tmp, store)| {
                    let mut tx = store.transaction();
                    while tx.pop_first().unwrap().is_some() {}
                    tx.commit().unwrap();
                    assert_eq!(store.len(), 0);
                },
                BatchSize::PerIteration,
            )
        },
    );
    group.bench_function(
        "100k keys, 100B values, extract_if in one transaction",
        |b| {
            b.iter_batched(
                fixture,
                |(_tmp, store)| {
                    let mut tx = store.transaction();
                    assert_eq!(tx.extract_if(|_, _| true).count() as u64, N);
                    tx.commit().unwrap();
                    assert_eq!(store.len(), 0);
                },
                BatchSize::PerIteration,
            )
        },
    );
    group.bench_function("100k keys, 100B values, a batch of deletes", |b| {
        b.iter_batched(
            fixture,
            |(_tmp, store)| {
                let mut batch = Batch::new();
                for i in 0..N {
                    batch.delete(key(i));
                }
                store.write(batch).unwrap();
                assert_eq!(store.len(), 0);
            },
            BatchSize::PerIteration,
        )
    });
    group.throughput(Throughput::Elements(1));
    group.measurement_time(Duration::from_secs(10));
    let (_tmp, store) = fixture();
    group.bench_function("Store::pop_first, 100B values", |b| {
        b.iter(|| assert!(store.pop_first().unwrap().is_some()))
    });
    group.finish();
}

criterion_group!(
    benches,
    set,
    concurrent_set,
    write,
    get,
    range,
    open,
    compact,
    transaction,
    pop
);
criterion_main!(benches);
