# tally

A crash-safe, log-structured key-value store in Rust, written from scratch. By default a write returns `Ok` only
after its record is fsynced. No acknowledged write was lost in 1,000 runs killed with `kill -9`, or in a simulated power
cut before every disk operation of a workload, across 37,907,954 possible disk states, 2,330,567 more of a
workload that writes parity, and 17,699,965 more of the same workload with values compressed.

## Status

v1 is done. tally is an embedded library for one process, shared by its threads:

- an append-only log split into segment files, with an in-memory index of the keys in byte order;
- range scans from either end, and snapshots that cost O(1) and read alongside writes and compaction;
- serializable transactions that read a snapshot and commit all or nothing in one group, checked against what was
  written since they began; `pop_first` and `pop_last`, and `retain` in batches;
- writes of one record, or of a batch that applies all or nothing, each with one fsync, shared by writes from
  other threads that arrive while it waits, or, if asked, fsynced on a timer or only on `sync`;
- reads that take no lock while they read, alongside writes and compaction;
- recovery from torn tails on `open`, which saves what it cuts, `repair` for any other damage, and `verify` to check
  every record;
- parity for every sealed segment, Reed-Solomon over its 4 KiB blocks at 6.26% of its size, so `repair` restores
  damaged or unreadable blocks, up to a 16 MiB run in a 256 MiB segment, instead of moving them aside;
- compaction on a thread of the store's own, alongside writes, that cleans only the segments with the most dead bytes,
  and stalls writes if it falls behind; the same thread writes each sealed segment's parity, so no write waits for it;
- hint files, written by compaction, by writes as each segment fills, and by `open` for any segment left without
  one, so `open` reads each sealed segment's keys without its values.

## Use

```rust
use tally::{Batch, Key, Store, Value};

fn main() -> Result<(), tally::Error> {
    let store = Store::open("data")?;

    store.set(Key::try_from(&b"user:42"[..])?, Value::try_from(&b"Ada"[..])?)?;

    let key = Key::try_from(&b"user:42"[..])?;
    let value = store.get(&key)?.expect("just written");
    assert_eq!(value.as_bytes(), b"Ada");

    let mut batch = Batch::new();
    batch
        .set(Key::try_from(&b"user:43"[..])?, Value::try_from(&b"Grace"[..])?)
        .delete(key);
    store.write(batch)?; // both or neither, one fsync
    Ok(())
}
```

Keys are 1 byte to 1 KiB and values 1 byte to 16 MiB. `Key::try_from` and `Value::try_from` refuse anything
else, so `set` never sees invalid input. A second `open` of the same directory fails with `Error::Locked`.

Keys are in byte order. `range` and `iter` read the live keys from either end, as of the moment they are called,
and `snapshot` keeps that moment to read later. A snapshot is two `Arc` clones and holds no lock: writes and
compaction go on, and it holds all of a batch or none of it.

```rust
let snapshot = store.snapshot();
store.set(Key::try_from(&b"user:44"[..])?, Value::try_from(&b"Edsger"[..])?)?;
let users: Vec<_> = snapshot.range(&b"user:"[..]..&b"user;"[..]).rev().collect::<Result<_, _>>()?;
assert_eq!(users.len(), 1); // user:43; user:44 came after the snapshot
assert_eq!(store.range(&b"user:"[..]..&b"user;"[..]).count(), 2);
```

A snapshot holds open the segment files its index points into, so it reads the same values after compaction has
removed them, and after the store is dropped. That relies on POSIX unlink semantics: a removed file stays readable
until its last descriptor closes. Windows is not supported, since an open handle blocks deletion there. The cost is
disk space: as in LMDB, where a long read transaction keeps freed pages from reuse and the file grows, a segment
compaction removes keeps its space until every snapshot holding it, and every iterator taken from one, is dropped.
Hold snapshots briefly on a store that is compacting.

A transaction reads a snapshot taken when it began, with its own writes over it, and commits them all or none,
as one group. `commit` returns `Error::Conflict`, and writes nothing, if a write committed since it began set or
deleted a key it read, or one inside the part of a range it read. Run it again from the start:

```rust
loop {
    let mut tx = store.transaction();
    let visits = Key::try_from(&b"visits"[..])?;
    let n = match tx.get(&visits)? {
        Some(v) => u64::from_be_bytes(v.as_bytes().try_into().expect("8 bytes")),
        None => 0,
    };
    tx.set(visits, Value::try_from(&(n + 1).to_be_bytes()[..])?);
    match tx.commit() {
        Err(tally::Error::Conflict) => continue,
        result => break result?,
    }
}
```

Transactions are serializable: each one that commits behaves as if it ran alone at its place in the log. A write to
a key it never read doesn't conflict, and the last one wins. `Store::pop_first` and `pop_last` remove the least or
greatest key, chosen in the queue, so they never conflict and two never take the same key. `Store::retain` deletes
in batches of 1,024 keys, each all or nothing, and leaves a key written after its batch's snapshot as that write left
it; `Transaction::retain` and `extract_if` delete all or nothing on commit.

Every method takes `&self`. To use a store from several threads, put it in an `Arc`: writes that arrive
together share one fsync. If an fsync fails, that write returns the error and every later write returns
`Error::Poisoned` until the store is reopened; reads keep working.

Overwrites and deletes leave dead bytes in the log. By default, once 40% of the log is dead and it is at least
1 MiB, `open`, and after that a thread of the store's own while writes go on, cleans the segments with the largest
share of dead bytes until it no longer is. If compaction falls behind, writes slow down at 45% and wait for it at
50%, so the log stays under twice its live size or 1 MiB, whichever is larger. Past that go one group of writes, a
running compaction's copies, and Delete records compaction must keep while an older segment may hold a value they
hide. To
set the thresholds or the segment size, or turn compaction off and call `compact` yourself:

```rust
use tally::{AutoCompact, Compression, Options, Store};

let mut options = Options::default();
options.auto_compact = AutoCompact::new(30, 64 << 20); // 30% dead, 64 MiB floor; writes slow at 35%, stop at 40%
options.auto_compact = options.auto_compact.and_then(|a| a.with_stalls(40, 60)); // or slow at 40%, stop at 60%
// options.auto_compact = None; // only on store.compact()
options.segment_bytes = 64 << 20; // default 256 MiB
options.parity = false; // on ZFS or a checksummed mirror; default on
options.compression = Compression::Lz4; // default None
let store = Store::open_with("data", options)?;
```

### Sync modes

`options.sync` says when a write is fsynced:

| Mode | A write returns `Ok` once | It survives a power cut once |
| --- | --- | --- |
| `SyncMode::Always` (default) | it is fsynced | it returns |
| `SyncMode::every(d)` | it is written to the file | a fsync on a thread of the store's own, `tally-sync`, returns: at most `d`, plus the wait for the writer and one fsync, after it returned |
| `SyncMode::Never` | it is written to the file | a later `sync`, `close`, segment roll or compaction returns |

```rust
use std::time::Duration;
use tally::{Options, Store, SyncMode};

let mut options = Options::default();
options.sync = SyncMode::every(Duration::from_millis(100)).unwrap(); // or SyncMode::Never
let store = Store::open_with("data", options)?;
store.set(key, value)?; // written, not yet fsynced
store.sync()?; // every write acknowledged before it is durable
store.close()?; // syncs, stops the store's threads, returns the sync's error
```

In every mode a write is one `write` call, never held in a buffer of the process, so it survives `kill -9` once it
returns. After a power cut, `open` returns a prefix of the writes in the order they were made, holding every one
acknowledged before the last sync that returned, and never reports a crash as corruption. Outside `Always`, a read
can see a write a power cut then takes. `Every` does no fsync while nothing is unsynced. Dropping a store syncs it
and logs a failure. A failed fsync poisons the store: the writes since the last sync are gone, and a `get` of one
returns `Error::Poisoned` until a reopen, which gives the store as of that sync.

With `Compression::Lz4`, a write stores each value compressed with LZ4 when that takes fewer bytes, and `get`
returns it whole. Each record says whether its value is compressed, so a store can be reopened with another
setting and still reads every value.

`Store::repair(dir)` returns what it did: `restored`, the log ranges it rewrote from parity, and `cut`, the damage it
could not restore and moved to a side file, if any. Run `verify` on a schedule: parity restores damage only while
it is within its budget, and `verify` also fails with `Parity` when the parity itself is damaged. `open` removes and
writes again parity that fails its own checksum or is for another length, and `repair` removes parity whose blocks
are damaged, for the next `open` to write again.

This version reads only stores in its own format, version 4. `open` refuses a directory written by an earlier
tally, v1's included, with `Unsupported`, without changing it. Don't open a store with parity in a tally without parity: it would leave the
parity files behind as it compacts, and a later `repair` could restore from them.

## Numbers

Criterion on an M1 Pro running macOS, where `sync_all` is `F_FULLFSYNC` and flushes the drive's cache, measured
from 2026-11-25 to 2026-11-26.

| Operation | Time |
| --- | --- |
| `set`, 1 KiB value | 5.53 ms, 181 writes/s |
| `set`, 1 KiB value, overwriting 1,000 keys with automatic compaction | 5.24 ms, 191 writes/s |
| Baseline: bare append and `sync_all` of the same record | 5.51 ms, 181 writes/s |
| `set`, 1 KiB value, from 16 threads at once | 0.37 ms each, 2,736 writes/s |
| `set`, 1 KiB value, from 64 threads at once | 0.10 ms each, 9,739 writes/s |
| `write`, a batch of 100 sets of 1 KiB | 5.97 ms, 16,752 sets/s |
| `write`, a batch of 1,000 sets of 1 KiB | 10.6 ms, 93,993 sets/s |
| `get`, 1 KiB value | 1.03 µs |
| `get`, missing key | 14 ns |
| `open`, 100k records | 12.6 ms |
| `compact`, 100k live records of 100 B | 44.2 ms |

A write costs what its fsync costs: `set` is within the run-to-run noise of the bare baseline, and a batch
shares one fsync across its records, as writes from several threads share one across the group.

The same benchmarks on v1 (`f2eec5a`), on GitHub's shared runners on 2026-11-29: a `macos-latest` VM (Apple M1,
virtual, 3 cores, 7 GiB) and an `ubuntu-latest` VM (4 x86_64 vCPUs on Azure). Their virtual disks need not flush a
drive on fsync, so the write rows measure the VM's fsync, not a drive's, and runs vary: `set` took 205 µs in one
Linux run and 513 µs in the next.

| Operation | `macos-latest` | `ubuntu-latest` |
| --- | --- | --- |
| `set`, 1 KiB value | 354 µs | 513 µs |
| `set`, 1 KiB value, overwriting 1,000 keys with automatic compaction | 442 µs | 365 µs |
| Baseline: bare append and `sync_all` of the same record | 352 µs | 415 µs |
| `set`, 1 KiB value, from 16 threads at once | 35.4 µs each | 43.2 µs each |
| `set`, 1 KiB value, from 64 threads at once | 13.7 µs each | 18.0 µs each |
| `write`, a batch of 100 sets of 1 KiB | 1.14 ms | 752 µs |
| `write`, a batch of 1,000 sets of 1 KiB | 3.18 ms | 5.46 ms |
| `get`, 1 KiB value | 1.15 µs | 677 ns |
| `get`, missing key | 20 ns | 20 ns |
| `open`, 100k records | 15.7 ms | 17.8 ms |
| `compact`, 100k live records of 100 B | 37.8 ms | 91.4 ms |

Both tables predate the ordered index, which costs reads a descent of the tree and `open` its rebuild.

On the same M1 Pro on 2026-11-25, from runs with no harness in the repo: at 10M keys of 100 B, written in batches of 10,000 and then overwritten 20M times at random, with compaction at
50% on the write path: the slowest batch took 0.88 s, since each automatic compaction cleans a few 256 MiB
segments (9.01 s when it rewrote the whole log), and `open` of the 2.6 GB that leaves takes 0.9 s with a hint for
every sealed segment (1.8 s without them). At a tenth of that, with 25 MiB segments, on the same machine shared with other
work on 2026-11-28, compaction on the store's thread took the slowest batch from 390 to 616 ms down to 120 to 165 ms, and the p99
from 382 to 486 ms down to 111 to 158 ms.

## How it's tested

Each layer below was checked by breaking the code on purpose and watching it fail.

- **Power-cut simulation** (`src/power_cut.rs`): an in-memory disk that keeps only what was synced. A workload of
  sets, deletes, batches, compactions and a group of writes sharing one fsync, with 64-byte segments so most compactions clean some segments and keep
  others, has the power cut before each write, truncate, fsync, rename and directory sync, and after its last
  one. Every way the disk could be left is checked: any prefix of each file's unsynced writes, the next one torn,
  zeroed or landing its end without its start, one file's writes landing while another's don't, and any of the directory changes since the last directory sync, in any order that keeps each name's
  changes in order. `open` must then return every acknowledged write, and recovery is itself cut at every step.
  The workload runs again with values compressed. A short one runs with `SyncMode::Never`, rolls and compactions over
  unsynced writes, and writes during a compaction that overwrite keys it cleans, on a disk that lands unsynced
  writes as any set of 16-byte blocks: a cut may then keep any prefix of the writes since the last sync, and `open`
  must never report corruption, across 3,537,693 disk states.
  The same is done for `repair`, moving damage aside and restoring it from parity, and every parity file a
  recovered store keeps must equal a fresh encode of its segment. When a compaction drops a Delete record, a single directory fsync after removing
  all of its cleaned segments, instead of one after each, fails it: a deleted key comes back.
- **Kill test** (`tests/kill.rs`): the test binary runs itself as a child, applies a seeded sequence of sets,
  deletes, batches, reopens and compactions with 16 KiB segments, and is killed after 0 to 40 ms, three times per
  run on the same directory. Every other run, four threads share the store, each with keys of its own, and half the runs use `SyncMode::Never`
  or `SyncMode::every(1 ms)`. Every acknowledged operation must survive. CI runs 1,000 runs on Linux. Making `set` update the
  index without writing the record fails it.
- **Model test** (`src/model.rs`): random sets, gets, deletes, batches, groups, compactions, reopens, ranges and
  snapshots against a `BTreeMap`, with 100-byte segments and, in half the cases, automatic compaction with no floor,
  checking every read and the log's length, and every snapshot after every later step against the map as it was. A second test runs four threads on one store, each against its own map, with compactions between them. The same broken
  `set` fails it, and so does dropping the Delete records compaction must keep. Both run again with values
  compressed.
- **Transactions**: the model test runs transactions too, in groups mixed with batches and pops, and predicts every
  commit's outcome and expiry. A differential test runs threads of random transactions, sets, deletes and pops on 4
  keys, then replays every commit in the order the leaders took them, and each transaction must have read what the
  replay holds at its place. Skipping the check of a range read fails both, and taking a transaction's snapshot
  before registering it fails a narrower one, which only a race shows, in 20 of 20 runs.
- **Fuzzing** (`fuzz/`): `decode` on arbitrary bytes at arbitrary offsets, `open` on cut, changed and zeroed logs, `hint` on damaged hint files,
  `parity` on damaged segments and parity files, where `repair` may only put back bytes that were written, and
  `ops` as a coverage-guided model test on the in-memory disk.
- **Recovery tests**: every recovery rule, the cases that must fail and leave the log byte-for-byte unchanged,
  and `repair` when the log is intact, torn, corrupt mid-file, unreadable, already repaired, unsupported or locked.

CI runs lint and tests on Linux and macOS, because fsync and directory sync behave differently on each, and
fuzzes each target for 60 seconds on every pull request.

```sh
cargo test
TALLY_KILL_RUNS=1000 cargo test --test kill
PROPTEST_CASES=2000 cargo test model::
cargo +nightly fuzz run open
cargo bench
```

## Design

Every record is a 19-byte header with its own CRC32C, which also covers the record's offset, then the key and value
with a 64-bit CRC (CRC-64/NVME), so a corrupted value goes unnoticed about once in 2⁶⁴ instead of once in 2³², and a
valid record found anywhere but where it was written fails. Because the header is checked on its own, a torn tail
can't be mistaken for a corrupted length mid-file, which would otherwise drop acknowledged records. Every write is
one record, or one batch record around several, and the first record after each fsync carries a flag saying the
log was durable up to it, so damage after which no flagged record starts is the writes since the last fsync, torn
by a crash in whatever order their blocks landed. `open` saves those bytes to a side file, truncates, fsyncs and logs.
Any other damage fails `open` with its offset. `Store::repair` restores what it can of each damaged sealed segment
from its parity, into a new file it checks before renaming it in, and moves the rest to a side file before
truncating, with zeros for any block it cannot read. A failed fsync stops all writes until a reopen instead of retrying, because on Linux a retry can
report success for data that never reached the disk.

The log is a run of segment files, each named for the log offset of its first record and starting with a header
that names its format and base, so offsets in the index and in errors address the whole log. Compaction copies the
live records of the segments it cleans into a new segment, under a temporary name until the copies are durable,
with a hint file of its keys, then deletes the cleaned segments oldest first. If it dropped a Delete record, it
fsyncs the directory after each removal, so the Delete never outlives the value it hides, and otherwise once after
all of them. A Delete record is copied forward only while an older, kept segment may still hold a value it hides,
which a filter of each segment's keys answers. The new segment is durable before the first old one goes, so a crash
at any point leaves the same live data. A manifest lists every segment, replaced by an fsynced rename whenever a
segment starts or a compaction ends, so a segment that goes missing fails `open` instead of reading as a hole
compaction left. The lock lives on a separate `tally.lock`, which no compaction removes.

The on-disk format, durability contract, recovery rules and trade-offs are in [DESIGN.md](DESIGN.md).
