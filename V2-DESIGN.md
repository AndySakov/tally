# tally v2

A proposal. v2 means feature parity with the embedded stores tally will be benchmarked against: RocksDB, LMDB, redb, fjall, sled and SQLite. The list is frozen:

1. writes that don't fsync, or fsync on a timer
2. `len()` (approved separately and being built; covered here only where it touches the rest)
3. ordered keys, range scans, `pop_first`/`pop_last`, `retain`, `extract_if`
4. read snapshots and transactions (read-modify-write)
5. value compression (being built behind the record flag that section A settles)
6. an index larger than RAM
7. access from several processes
8. named tables

Section A settles the on-disk format, B the sync modes, C the index that items 3, 4, 6, 7 and 8 need, and D named tables and how the rest fits the chosen index. A and B were sent ahead of the rest so the builds waiting on them could start.

## A. Format

### One version for all of v2

v2 is store format **4**, and every v2 feature fits in it. No feature bumps it again. The first v2 PR to land (compression) bumps the version and defines every bit in this section. A build that does not implement a bit's feature yet treats the bit as reserved, so it refuses the record as `Unsupported`. No v2 release ships until the list above is done. Stores written between those PRs only need to open in later builds. The version bump, the type byte layout, `COMPRESSED` and the compressed value layout are fixed once the compression PR lands. The meanings of `TABLE` (`0x04`) and `SYNCED` (`0x08`) stay provisional until sections B and D are approved. The compression PR refuses both as reserved, so no store holds either bit before its meaning is settled.

| Constant | v1 | v2 | Why |
| --- | --- | --- | --- |
| Segment header `version` (`src/segment.rs`, `VERSION`) | 3 | **4** | This is the gate. `check_file_header` returns `Foreign` for any other version, and `open` refuses with `Unsupported(OtherFormat)` before it reads a record. |
| Manifest `version` (`src/manifest.rs`) | 3 | **4** | Its layout doesn't change. `open` reads the manifest before any segment, so with the bump a v1 tally given a v2 store refuses at the first file it reads and changes nothing. Without it, v1 would get as far as the segments, refuse there, and still have read a manifest it took for its own. |
| Hint `version` (`src/hint.rs`) | 3 | **4** | An entry is still the record's header bytes 4 to 11, with `SYNCED` cleared, plus the key. But the type byte now carries flags, and `value_len` is the stored length (see below), so a v3 entry means something else. A hint of another version is already rejected and its segment read in full. |
| Record type byte format nibble (`src/record.rs`, `FORMAT = 0x30`) | `0x30` | **removed** | Raising it to 4 collides with the inner bit `0x40`. Bits `0x30` become reserved and must be zero (see Record header). Every v1 type byte has both bits set, so a v1 record in a v2 segment reads as `Unsupported`, never as a v2 record. |
| Parity `version` (`src/parity.rs`) | 1 | **1** | The parity file covers 4 KiB blocks of a segment file and knows nothing of records. v2 changes nothing it describes. `base`, `file_len` and `file_crc` already tie it to its segment. |
| New v2 files (index, table catalog checkpoint, reader table for other processes; see C and D) | none | **4** in each header | One number to read. Each one is derived from the log, and `open` rebuilds it when it is missing, of another version, or fails its checks. So a build that adds such a file opens a format-4 store written before it existed. |

The log stays the source of truth. Values stay in segments, and every other file can be rebuilt from the segments. Section C keeps to this in all three options.

### Record header

The header stays 19 bytes, laid out as in v1 (DESIGN.md, On-disk format). The only byte that changes is the type byte:

| Bit | Mask | v2 meaning | Legal on |
| --- | --- | --- | --- |
| 0 to 1 | `0x03` | kind: 1 Set, 2 Delete, 3 Batch; 0 is invalid | |
| 2 | `0x04` | `TABLE`: the stored key starts with a table id (see Tables) | Set, Delete, top-level or inner |
| 3 | `0x08` | `SYNCED`: every byte of the segment before this record was durable before this record could be read in the log (section B) | top-level records only |
| 4 to 5 | `0x30` | reserved, zero | |
| 6 | `0x40` | inner: inside a batch (unchanged) | Set, Delete |
| 7 | `0x80` | `COMPRESSED`: the stored value is a compressed value (see Compression) | Set, top-level or inner |

v2 writes `0x01`, `0x02` and `0x03` for a plain Set, Delete and Batch, and `0x41` and `0x42` for the same records inside a batch, each plus its flags.

Decoding, in the order recovery step 4 (DESIGN.md, Recovery) already uses: the header checksum first. Then:

- Kind 0: `Corrupt(ZeroType)`, as now. A zero-filled region still never parses.
- A reserved bit set: `Unsupported(UnknownType(byte))`. A newer tally wrote it, so it is never truncated or moved aside.
- A legal bit on a kind it isn't legal on (`COMPRESSED` on a Delete or Batch, `TABLE` on a Batch, `SYNCED` on an inner record, inner on a Batch): `Corrupt`, with a new reason, `BadFlags`. The checksum passed, so the bytes are what was written, and no tally writes them.

The torn-tail search (`starts_a_record`) still accepts any type byte that is nonzero, lacks `0x40` and passes the checksum at its offset, so a newer version's record is never cut. Section B adds which of those records end the search.

**Why bits in the type byte, not a flags byte.** A 20th byte would hold 8 flags. It would also cost every record a byte, and every place that knows 19 (`HEADER_LEN`, the hint entry's `FIELDS_LEN`, the 27-byte Batch record, `get`'s single read, the fuzz oracles) would change. v2 needs three flags. The type byte has exactly enough room once the format nibble goes, plus two reserved bits. The segment header already carries the version, so the nibble was redundant.

### Compression

This is the builder's proposal, accepted as is. A single flag bit says the value is compressed, and the value says how:

```text
stored value: codec u8 | raw_len u32 LE | codec bytes
codec 1: LZ4 block format (lz4_flex block API, no frame, no checksum of its own)
codec 2: zstd frame
codec 0, 3 to 255: reserved
```

- `value_len` in the header is the stored length, codec byte and `raw_len` included. The index, dead-byte counts, hint entries and `get`'s single read all use stored lengths, so they don't change. `raw_len` is the value's length after decompression.
- `payload_checksum` covers the stored bytes. `open`, `verify`, compaction and `repair` check a record without decompressing it. Compaction copies the stored bytes as they are, and `move_header` re-seals the header as it does today.
- **Rules:** `value_len >= 6`, so a stored value has at least one codec byte. `raw_len` from 1 to `MAX_VALUE_LEN`, checked before anything is allocated, so a damaged length can't make `get` allocate more than 16 MiB. A `raw_len` over the limit is `Unsupported(OverLimit)`, as an over-limit `value_len` is now. A `raw_len` of 0 is `Corrupt(BadFlags)`.
- **Errors:** a reserved codec, or codec 2 in a build without zstd, makes `get` return `Unsupported(UnknownCodec(codec))`. That is a new reason. The record is intact, and a build that has the codec reads it. A codec that fails, or yields other than `raw_len` bytes, after the checksum passed is `Corrupt(Decompress)`. That is also a new reason: the stored bytes are the ones written, so the encoder or decoder is wrong. `open` and compaction never decompress, so neither ever sees these errors. `verify` decompresses every compressed value, since it exists to find what `get` would find.
- **Why the codec goes in the value, not in more type bits.** It costs one flag bit instead of two or three, leaves room for 253 more codecs, and keeps the codec byte under the payload checksum. It costs 5 bytes per compressed value. The writer stores a value compressed only when that, all 5 bytes included, is shorter than the value raw, so a compressed record is never longer than a raw one.
- **Codecs.** Codec 1 is the one v2 builds by default. `lz4_flex` 0.14.2 is pure Rust and has no C dependency; its default features include `safe-encode`, `safe-decode` and `checked-decode` ([Cargo.toml](https://docs.rs/crate/lz4_flex/latest/source/Cargo.toml.orig)). It needs the output length to decode a block, which is what `raw_len` is for. Codec 2 has its number reserved now so a later zstd build needs no format change. The `zstd` crate wraps the C library. Whether it ships behind an off-by-default feature is Temi's call, and the format is the same either way.
- When a value is compressed (the size threshold and the `Options` field) is policy for the build to measure, not format. Each record carries its own flag, so a store can mix compressed and raw records, and changing the policy needs no migration.

### Tables

When `TABLE` is set, the stored key is `table_id ++ user_key`. `table_id` is a u32 written as unsigned LEB128, 1 to 5 bytes, with no padding bytes.

- Table 0 is the default table. Its records never set `TABLE` and have no prefix, so a store with no named tables writes exactly what it would without the feature. A prefixed id of 0, a non-minimal encoding, or an id with no user key after it is `Corrupt(BadFlags)`.
- `key_len` counts the prefix. The user key alone must be 1 byte to `MAX_KEY_LEN`, so `key_len` reaches `MAX_KEY_LEN + 5` at most.
- The payload checksum covers the prefix, and the 128-bit hash and every index key are over the stored key. So the same user key in two tables is two keys, with nothing further to check.
- Ids are never reused (section D), so a record of a dropped table can never be read as a record of a new one.
- **Why a prefix, not a u32 field in the header.** A field would cost all records 4 bytes, the default table's included. The prefix costs nothing in the default table, 1 byte for each of the first 127 tables and 2 bytes up to 16,383.

The table catalog is itself a table: name to id, written as ordinary Set and Delete records in reserved table id 1. Reserved table id 2 holds the store's own keys, of which v2 has one, the next table id. So named tables need no new record kind (section D).

### What v2 does not add to records

- **No new record kinds.** A transaction commits as one Batch record, which is already all or nothing. The sync point is a flag. The catalog uses ordinary Set and Delete. The kind field keeps its 2 bits.
- **No sequence number.** Every index option in section C orders versions by log offset or by its own commit counter. None needs a number in the record.
- **Room left:** bits `0x10` and `0x20` of the type byte, and codecs 3 to 255. A later format may use the two bits as flags, or widen the kind field into them.

### v1 stores: refuse, and migrate offline into a new directory

`open` keeps refusing a v1 store with `Unsupported(OtherFormat)`, without changing it, as v1 refuses older formats now (DESIGN.md, Segment file header). Migration is a separate, explicit step: `tally-migrate <v1-dir> <v2-dir>`. It is a binary in its own crate that depends on v1 by git revision under another name (`tally_v1 = { package = "tally", git = ..., rev = "161409d" }`; tally is 0.1.0 and not published). It reads every live key through v1's `Store` and writes them in batches into a new v2 store. Swapping the directories is the operator's job.

Why not migrate in `open`:

- **`open` must not carry a v1 decoder.** Recovery is the most heavily tested path: 37.9 million power-cut states, the kill test, the `open` fuzz target. Teaching it a second format, or a store that is half v1 and half v4 while a migration runs, adds crash states to all of that, for a step each store takes once.
- **No new crash states.** The source directory is never written. The destination is an ordinary v2 store, whose writes, rolls and manifest are already crash-safe, so a crash just means running it again into an empty directory. An in-place migration would need its own manifest states, and power-cut tests for them, much like compaction's.
- **It costs** twice the disk space while it runs. It takes about as long as a full `compact()` of the store, which writes the same bytes: 44.2 ms for 100k live records of 100 B on the M1 Pro (README.md, Numbers).
- Today the only v1 stores are this project's. If that changes before v2 ships, the binary is already the answer.

## B. Sync modes (item 1)

### The modes

`Options::sync: Sync`, default `Sync::Always`:

| Mode | A write returns `Ok` once | Survives `kill -9` | Survives a power cut |
| --- | --- | --- | --- |
| `Always` | its group is fsynced (v1) | yes | yes |
| `Every(d)` | its group is written to the file with one `write`, and the index points at it | yes | once a sync that started after it returns: at most `d`, plus the wait for the writer lock and one fsync, after it returned, unless a sync fails first |
| `Never` | the same | yes | once a later `Store::sync`, `close`, segment roll or compaction returns: each of these syncs the active segment (a compaction before it unlists the segments it cleaned, see below) |

`Sync::every(d) -> Option<Sync>` refuses a zero `d`, so `Every` always has an interval. Every mode makes the same promise after a power cut: `open` returns the writes of a prefix of the groups, in commit order. That prefix holds every group acknowledged before the last sync that returned. A crash leaves no state that `open` reports as corruption. Damage before the last point the log proves durable is still corruption (see Telling a torn tail from corruption).

A group is still one append. In every mode it is written with one `write` call, never held in a buffer in user space, so a write survives the death of its process as soon as it returns. The kill test can therefore check every mode against the same oracle. A buffer would save system calls but lose acknowledged writes to a `kill -9`. Only a power cut separates the modes.

Outside `Always`, reads can see a write that a power cut will take. v1's rule that "a read never sees a write that is not durable" (DESIGN.md, Group commit) holds only in `Always`. LMDB's `MDB_NOSYNC` and RocksDB's `sync = false` make the same trade.

### Across files: every seal fsyncs

Nothing orders writes to two files. Without an fsync, a new segment's records can land while the tail of the one before it does not. That sealed segment then fails `open` with `CutShort`, or the prefix breaks. So `seal`, the one function every segment passes through when it stops being the active one (DESIGN.md, Hints written by writes), first fsyncs the segment if its synced length is short of its length. On failure it poisons the store, as a failed fsync does now. `seal` must come before anything is written past the segment:

- **`roll`** fsyncs the full segment before it creates the next one. Today `roll` creates the next segment first and calls `seal` last, so the fsync moves ahead of `create`. The hint trailer and the parity queueing stay where they are.
- **A compaction whose copy follows the active segment** (`clean`, DESIGN.md, Compaction step 4) fsyncs the active segment before it renames the copy in. In v1 the active segment had nothing unsynced when the writer lock was taken; outside `Always` it can.
- **Compaction copies of unsynced records.** These are already safe. A copy is fsynced before its rename, so a compaction makes the records it copies durable sooner. It never makes a later write durable ahead of an earlier one, because the segment before the copy was fsynced by the step above.
- **A compaction syncs the active segment before it unlists what it cleaned.** `copy_live` decides what is live from the index, and outside `Always` the index already holds unsynced writes. Say K=v1 is durable in segment S, and K=v2 lands unsynced in the active segment, before the segments are chosen or during the copy. S is chosen, v1 is dead so it isn't copied, and `remove_cleaned` deletes S and fsyncs the directory. A power cut then takes v2 too, and K is gone. No prefix of groups leaves that state. The same happens to a Delete dropped because a newer unsynced record hides it, and to any cleaned segment holding the only durable copy of something an unsynced write superseded. So under the writer lock, before the manifest write that unlists the cleaned segments (DESIGN.md, Compaction, step 4), the compaction syncs the active segment up to its current length, and poisons the store if that fails. Every record that made something dead is then durable before anything dead is removed. In `Always` this costs nothing, since `synced_len` already equals the length.

Once every seal fsyncs, only the newest segment can hold unsynced bytes, and every older segment was fsynced whole before the next one started, as v1's recovery assumes (DESIGN.md, Segments). The cost is one fsync per `segment_bytes`, 256 MiB by default, which `Always` already pays.

### Telling a torn tail from corruption

Today a valid record after damage proves the damage is corruption, because each append was fsynced before the next began. Outside `Always` that proof is gone: many appends can be unsynced, and a disk can land a later page before an earlier one, so a hole followed by valid records is a normal crash state. `open` must find the newest point it can prove was durable. Damage before it is corruption, and damage after it is a torn tail. Three ways to know that point:

| | Cost | What it gets wrong |
| --- | --- | --- |
| 1. A durable last-synced offset in its own file, fsynced after each data fsync | A second fsync per sync, after the first, so `Store::sync` takes two fsyncs, about 11 ms instead of 5.5 ms on the M1 Pro (README.md, Numbers). A new file with its own crash states in the power-cut model. In `Always`, either two fsyncs per write, or a second rule for that mode. | Nothing, as long as the file is right |
| 2. Any damage in the newest segment is a torn tail. This is RocksDB's default since 6.6, `kPointInTimeRecovery`, which "stops at the first IO error" ([WAL Recovery Modes](https://github.com/facebook/rocksdb/wiki/WAL-Recovery-Modes)) | Nothing | Bit rot anywhere in the newest segment, up to 256 MiB of synced writes, is cut without asking, even in `Always`, where v1 refuses |
| 3. **Chosen:** the log proves its own durable points, with the `SYNCED` flag (section A) | One bit on top-level records. No bytes, records, fsyncs or files. One rule for every mode | Bit rot in at most one sync interval of synced data, and only if the record after the last sync did not land: it is cut as a torn tail instead of refused |

**The rule for writers.** The store keeps `synced_len`, how far the active segment is known durable. A new segment starts with it at the header, which `start_file` fsyncs. An fsync that returns raises it to the segment's length as of that fsync. A group's top-level record is written with `SYNCED` exactly when the group starts at `synced_len`. A sync never runs alongside an append: `Store::sync`, the timer and `seal` take the writer lock and sync as the leader of an empty group. So the first group after any sync starts at `synced_len`:

- `Always`: every group starts at `synced_len`, so every top-level record carries `SYNCED`.
- `Every` and `Never`: the first group after each sync carries it.
- A compaction's copies all carry it (`move_header` sets it). The copy file is fsynced whole before its rename, so every byte before each copy is durable by the time the copy can be read in the log.

**The rule for `open`.** It applies only to the newest segment. Every older segment was fsynced at its seal, so damage there is corruption, as in v1. In the newest segment, a record cut short or damaged at `pos` is corruption if a top-level record carrying `SYNCED` starts anywhere after `pos`. That means a header whose checksum passes at its offset, whose type lacks `0x40` and has `0x08`, whatever its kind or reserved bits, and whose payload, by the header's lengths, passes its checksum if the record ends by the end of the file. A candidate that runs past the end is accepted on its header alone. Such a record proves every byte before it was durable, `pos` included. The payload check is there because random bytes pass a header checksum with `0x08` set about once in 2^34 offsets, and outside `Always` the unsynced tail can be most of a 256 MiB segment: on headers alone, about one crash in 64 with a full tail would refuse, with `Corruption`, a store that has only a torn tail. The accepted cost is a double fault, durable damage plus the payload of the next real `SYNCED` record torn, which reads as a torn tail. Otherwise it is a torn tail: `open` saves `pos..end` to `tally.log.torn-<pos>-<crc>`, truncates and fsyncs as it does now. The warning also gives the number of valid records it dropped after `pos`, since those were acknowledged but never synced.

In `Always` this is v1's rule exactly, since every record after the damage carries the flag. The search is the one `open` already runs, a CRC per byte of the tail, and it runs only on damage.

**What option 3 gets wrong, and why it is accepted.** Say sync S1 made `[0, X1)` durable and sync S2 made `[0, X2)` durable. If the group right after S2 never landed, the newest flagged record left is the one after S1. Damage from bit rot in `[X1, X2)` is then cut as torn. The bytes go to the side file and the warning is logged, but `open` succeeds where it should refuse. That needs a crash that loses the record after a sync, and bit rot in the interval before it, at once. The loss is never more than v1's `repair` would cut, which is the damaged record to the end of the segment. Option 1 avoids it by doubling every sync's cost and adding a file to every crash state. Option 2 widens it to the whole segment in every mode.

**What no option catches.** A truncated tail whose blocks the file system hands back stale after a crash. One case: `open` cut a torn tail at `pos`, later writes reused those offsets, and a block of them did not land. The stale block holds an older record at the same offset, and its offset-covering checksum passes. v1 has the same exposure (ext4 `data=writeback`, DESIGN.md, On-disk format), but only one append can be unsynced there. Closing it would take an epoch in every header checksum, bumped at each truncate, which is out of scope here. This is listed under Left out.

### Group commit

Groups form as they do today, with the same queue, leader and limits (1,024 writes or 4 MiB). In `Every` and `Never` a leader appends, points the index, and hands out results without an fsync. It does not wait for its group to fill: the 10% wait exists to share an fsync, and these groups have none to share. A write costs its encoding and one `write` call, shared with its group. That is not measured yet. The build measures `set` and batches in each mode beside RocksDB with `sync = false` and LMDB with `MDB_NOSYNC`, the incumbents' equivalents.

### `Store::sync`, `close`, drop

- **`Store::sync(&self) -> Result<(), Error>`** makes every write acknowledged before the call durable. It takes the writer lock as the leader of an empty group, fsyncs the active segment if `synced_len` is short of its length, raises `synced_len`, and returns. Writes that arrive meanwhile queue behind it, as behind any group. In `Always` it returns at once.
- **`close(self) -> Result<(), Error>`** syncs, stops the store's threads, and returns the sync's error.
- **`Drop`** syncs best effort and logs a failure. DESIGN.md, Durability contract, already promised `sync()`, `close` and a best-effort sync in `Drop` once a batched policy came.

### `Every(d)` timing

A thread of its own, `tally-sync`, sleeps until the oldest unsynced write is `d` old, then calls `sync`. It sleeps without a deadline while nothing is unsynced, so an idle store does no fsyncs. It is not `tally-background`. That thread can spend over a second on one parity file or a compaction's copy (DESIGN.md, When it runs, 1.1 s for a 1.3 GB segment), which would stretch `d` by as much.

The bound, as a write sees it: a write acknowledged at `t` is durable by `t + d + w + f`. `w` is the wait for the writer lock, at most one group's append. `f` is one fsync. With `d` = 100 ms, the timer costs 10 fsyncs a second at most, and each one delays the writes queued behind it by one fsync, as every write in `Always` is delayed now.

A store on the in-memory disk has no threads (`Store::open_in`). `Every` behaves as `Never` there, and the power-cut workload calls `sync` where the timer would fire, so every run takes the same steps.

### Poison

A failed fsync anywhere (in `sync`, the timer, a seal, the truncate after a failed write) poisons the store, as now. Outside `Always`, one failed fsync covers every write acknowledged since `synced_len`, so it fails more than its own group:

- The store truncates the active segment to `synced_len` and fsyncs that, for the reason v1 truncates a failed group (DESIGN.md, Failed fsync). Pages Linux marked clean would otherwise read back as valid after a reopen and vanish after a power cut, leaving a hole before later writes.
- The index still points at those writes. A `get` whose entry lies past its segment's length returns `Poisoned` when the store is poisoned. Today it panics, because that can only be a bug. Every other read goes on. A reopen gives the state as of the last sync that returned, which is what a power cut at that moment could leave anyway.
- `sync` and `close` return the I/O error. The timer has no caller, so it logs the error, and the next write returns `Poisoned`.
- A failed append (disk full) truncates back to the group's start and fsyncs, as now. A successful fsync there raises `synced_len`, and the store stays writable.

The window v1 has is still here: the process dying between the failed fsync and the truncate. The reopen then reads the unsynced writes back from the page cache.

### Tests

**MemFs: unsynced writes land in any order, block by block.** Today a cut keeps each file's synced bytes, a prefix of its pending changes, and the next write torn, zeroed or landing its end without its start (`Torn::Holes`). Sync mode needs a hole followed by data that landed, across many writes. `MemFs::with_blocks(b)` cuts a file's pending writes since its last sync into blocks of `b` bytes, aligned to the file. A cut lands any set of those blocks, each one whole with its newest bytes, or not at all. A block that does not land keeps the synced bytes, or zeros past the synced length. A pending `SetLen` ends the run: the changes after it keep today's in-order model. tally fsyncs every truncate before it writes again, so this costs no reachable state. With `n` unsynced blocks in a file, a cut tries every set when `n <= 10`. Otherwise it tries every prefix, every prefix plus each single later block, and every set missing a single block. `whole`, nothing ordering one file against another, stays as it is. The power-cut tests use `b` = 16 with 64-byte segments, so a group spans several blocks and a few groups make a segment.

**A power-cut workload in `Never`.** It runs the main workload with `Op::Sync` added every few operations, where a timer would fire, with rolls, and with a compaction that cleans the active segment while it holds unsynced writes. That last case alone does not reach the compaction hazard above. So the workload also has a hook write at `Phase::Reserved` and one at `Phase::Copying`. Each overwrites a key whose only durable copy is in a chosen segment, and is still unsynced when the power is cut. The oracle widens from "the state before or after the operation in flight" to any state from the last returned sync to the operation in flight: `candidates` in `cut_workload` becomes a range of `done`. After each cut, `open` must succeed, the state must be one of those prefixes, and a write, `verify` and a reopen must follow. Recovery is itself cut at every step, as now. `Always` keeps its own workload and its strict oracle, now on `with_blocks` too. The state count is measured first. If it is far above the main workload's 37.9 million, sync mode gets a workload of its own, as parity did (REDUNDANCY.md, Decisions 7).

Each of these breaks must fail a test, and the tests must fail on main (161409d) where they can:

- `seal` without its fsync: a sealed segment's tail is lost while the next segment landed, so `open` fails with `CutShort`, or the prefix breaks.
- The v1 torn-tail rule (any valid record after damage means corruption): `open` reports corruption for a hole before unsynced records. Main fails this test, since it has no sync mode.
- `SYNCED` on every record: the same failure.
- Ignoring `SYNCED`, every damage in the newest segment taken as torn: a corruption test flips a byte in synced data before a flagged record, and `open` must refuse.
- `clean` renaming the copy before it fsyncs the active segment: `CutShort` after a cut.
- No sync before unlisting the cleaned segments: after a cut, the key the hook write overwrote is gone, which matches no prefix.
- A random-workload fault, a failed `sync` with acknowledged unsynced writes: afterwards `get` of each such key returns `Poisoned`, the other reads match, and a reopen gives the last synced state.

**Kill test.** Half the runs use `Never` or `Every(1 ms)`, and every acknowledged write must survive. The page cache survives `kill -9`, so this checks that nothing is buffered in user space.

**Store tests.** On real files, a test-only count of fsyncs. Under steady writes, `Every(50 ms)` fsyncs about 20 times a second. It fsyncs none while idle, and none after `close`. `sync` in `Always` does no fsync. A write is durable, counted by the next fsync, within `d` plus one group.

## C. The index (items 3, 4, 6, 7, 8)

### Why the hash index cannot stay as it is

The v1 index (`src/index.rs`) maps a 128-bit keyed hash to a 16-byte `Entry`, and the key itself is not stored. That is why it costs 32 bytes per slot whatever the key's length, and why a missing key costs 14 ns. It is also why it gives no order, since a hash has none. It is updated in place, so it has no snapshots, and it lives in one process's memory, all of it. Items 3, 4, 6 and 7 each need something it lacks.

### What all three options share

These parts are the same whichever index is chosen, so they are designed once:

- **The log stays the WAL and the source of truth.** A commit is still one append and, in `Always`, one fsync. The index is derived from the log: it is checkpointed lazily, and `open` replays the log past the last checkpoint into it. Values stay in segments. Every index file carries format 4 and checksums. A damaged or missing index is rebuilt from the log, the way v1 builds its index from hints today. So index files need no parity, and the log keeps v1's rule that a Delete is carried while an older kept segment may hold a Set it hides: a rebuild from the whole log must still come out right.
- **A version is a log offset.** Offsets only grow, and compaction's copies sit at offsets above every write before their reservation and below every write after it (DESIGN.md, Compaction, step 1). Replaying in offset order already gives the right state. A snapshot is therefore "the index as of log offset `s`".
- **The checkpoint offset `X` is below every copy its root has not been repointed to.** This applies to (iii)'s checkpoint and to (ii)'s flush alike, which both record a log offset `X` that `open` replays from. Copies are not appended at the log's end as they are written: they fill a reservation that writes after it skip over. So "the log's end when the root froze" can lie above copies the frozen root doesn't know about.
  - **The failure.** A checkpoint freezes its root after a write past a reservation, but before that compaction's repoint, and records `X` at the log's end. The cleaned segments are removed, then the power is cut. `open` loads the checkpoint, replays from `X`, and never reads the copies. The index then points into segments that are gone, and nothing marks the checkpoint as damaged.
  - **The rule.** `X` = the lower of the log's end when the root froze and the base of every reservation whose repoint is not in that root. The frozen root records that `X` with its generation, so the meta page or LSM manifest edit carries it.
  - **Why it is enough.** Replay from `X` then applies, in offset order, every copy the root lacks and every write after it. Writes the root already reflects come through again, and since a key ends at its last record, replaying them again changes nothing. Removing the cleaned segments needs no wait for a checkpoint, which would delay reclaiming space by a checkpoint interval: the other rule tally-5d offered, rejected for that cost.
  - **The cost** is replaying the reservation's copies and the writes since, once, at an `open` after a crash mid-compaction.
  - **The test.** A power-cut workload runs a checkpoint, or a flush, at each compaction phase (`Phase::Reserved`, `Copying`, `Renamed`, `Copied`, `Repointed`, and after the cleaned segments are out of the list), with a write past the reservation before it. Its mutant, `X` taken as the log's end at the freeze, must fail with a key that reads an error or a missing segment, or with `verify` reporting `IndexMismatch`.
- **Transactions are optimistic and serializable.** A transaction reads from a snapshot at `s` and buffers its writes. It commits through the group commit queue as one Batch record, which is all or nothing already. The leader validates it under the writer lock, in queue order, with the group's earlier writes in view, as it already does for deletes. Validation means no commit after `s` wrote a key the transaction read, or a key inside a range it scanned. The leader keeps an ordered map of key to the offset of its last commit, for commits since the oldest live transaction's snapshot, and prunes it as transactions end. A compaction's repointing is not a commit, so moving a key causes no conflict. Blind writes don't conflict, and the last committer wins. That is backward-validation OCC with range checks: serializable, with no phantoms, and a failed commit writes nothing and returns `Conflict`. If the map grows past a cap, the oldest transactions fail with `Conflict`, which RocksDB's optimistic transactions also do when the history they need is gone ([Transactions](https://github.com/facebook/rocksdb/wiki/Transactions)). `pop_first` and `pop_last` resolve the first or last key in the leader at commit time, so they never conflict. `retain` and `extract_if` scan a snapshot and delete in validated batches, so `extract_if` returns exactly what it removed.
- **Several processes: one writer process, any number of reader processes, on one host.** The writer holds `tally.lock` as now. `Store::open_reader(dir)` takes no lock on it.
  - **Publishing.** After each group's fsync, or after its append outside `Always`, the writer publishes to `tally.head` with an in-place `pwrite`, under a checksum and without an fsync. It publishes the committed end of the log, the newest checkpoint's generation and its `X`, and a **view number** that grows by one at every checkpoint and every compaction repoint. The file lives in the page cache, which every process on the host shares, so this is the same-host limit SQLite's WAL has ([WAL](https://www.sqlite.org/wal.html): "All processes using a database must be on the same host computer").
  - **Reading.** A reader starts a snapshot by reading `tally.head`. If only the log's end moved since its last snapshot, it replays the log from where it stopped up to the published end, into an overlay of its own. A reader never reads past the published end, so in `Always` it never sees a write whose fsync has not returned.
  - **Compactions.** A compaction's copies land below where a reader stopped, so a reader that only replays forward never learns of a repoint. Its overlay, and the checkpoint root it started from, can keep entries that point into a cleaned segment, and those entries come from replay, not from anything a generation pins. So when a reader sees that the view number moved past a repoint, it drops its overlay and builds a new one: it loads the newest checkpoint's roots and replays from that checkpoint's `X` to the published end. By the rule for `X` above, that replay covers every copy the root lacks. Old snapshots keep their old overlay until they end. The cost is one replay from `X` per compaction per reader, bounded by how often checkpoints run.
  - **What a pin means.** Everything the writer frees, whether a segment, an index file, or index pages, it retires at a view number `r`: no state built at view `r` or later can reach it. A reader's pin is the oldest view any of its live snapshots or its overlay was built at. The writer removes a retired item only once every pin is at least `r`, and every in-process snapshot too. For a cleaned segment, `r` is the view its repoint published. So a cleaned segment stays on disk, out of the manifest, until every reader has rebuilt past the repoint. Compaction's step 6 removals (DESIGN.md, Compaction) are deferred until then, in the same order and with the same directory fsyncs. A crash in between leaves cleaned segments the manifest no longer lists, which `open` already reads and lists again (DESIGN.md, Manifest, the crash table).
  - **Pinning, and its order.** Each reader has a file of its own, `tally.reader.<id>`, holding its pin, and holds an exclusive `flock` on it. A reader file the writer can lock belongs to a dead reader, and the writer removes it. The order is LMDB's (`mdb_txn_renew0` stores the txnid it read, then checks it again):
    1. The reader writes its file under a temporary name with pin 0, which pins everything, `flock`s it, and renames it into place. The writer looks only at final names, so it can never take a file not yet locked for a dead reader's.
    2. To pin, the reader reads view `v` from `tally.head` and writes pin `v` into its file.
    3. Then it reads `tally.head` again. If the view moved, it goes back to step 2 with the new one. It uses view `v` only once two reads in a row agree.

    The writer publishes a new view first, then reads every pin, then removes what is retired below the lowest pin. If the reader's second read came before the writer published, its pin write came before the writer read the pins, so the writer sees the pin. If it came after, the reader sees the new view and pins again. This relies on a `pwrite` being visible to any later `pread` of that file on the same host, which the page cache gives. No `mmap` and no shared memory are used, so `#![forbid(unsafe_code)]` stands.
  - **Long readers.** A reader that holds a pin forever keeps the writer from removing what it pins, as LMDB warns: "Read transactions prevent reuse of pages freed by newer write transactions, thus the database can grow quickly" ([lmdb.h](https://raw.githubusercontent.com/LMDB/lmdb/mdb.master/libraries/liblmdb/lmdb.h)). `Store::stalls`, or a new stat, reports the oldest pin.
  - **Several writer processes are left out.** redb's README lists "a single or several writer processes" ([redb](https://github.com/cberner/redb)). tally's group commit and compaction assume the writer lives in one process.
- **Snapshots in one process** pin what they read the same way, without files: a snapshot holds an `Arc` of the segment list, as every read does now (DESIGN.md, Reads), plus an `Arc` of its index root.

### Option (i): keep the hash index, add sorted runs

A sealed segment gets a sorted run next to its hint: its keys in byte order, each with an offset. The active segment keeps an ordered map of its keys in memory. A range scan merges the runs, and keeps a key only if the hash index still points at that run's offset.

- **Commit path.** As v1: one append and one fsync, plus an insert into the active segment's map. Runs are written at seal, like hints, and are best effort.
- **Reads.** `get` is unchanged, 1.03 µs for a hit. A range scan of `n` keys merges `R` runs, one per segment, so it reads every version and Delete still in the log, not just the live keys. `pop_first` on a queue skips every popped key until a compaction removes it: the LSM tombstone problem without an LSM's compaction to bound it.
- **Snapshots.** The hash map is changed in place, so there are none. Transactions can still validate at commit (see above), but their reads do not come from one consistent state.
- **Several processes.** Each reader would build its own full hash index from the hints and tail the log. At 10M keys that is the 0.87 s and 854 MB an `open` takes now (DESIGN.md, Hints written by open), per reader process.
- **Memory.** 32 bytes per slot in RAM, as now. The runs add key plus 8 bytes per record on disk.
- **Size and risk.** Small: a run format, a merge iterator, and runs written at seal. Low risk.

### Option (ii): WiscKey, an LSM of key to log pointer

The index is an LSM tree whose values are `Entry`s pointing into the log: a memtable, immutable memtables flushed to sorted tables (SSTs) with a block index and a Bloom filter, and leveled compaction. tally's segments are WiscKey's value log, and it needs no LSM log of its own: the log is the WAL, as WiscKey's vLog is ([Lu et al., FAST '16](https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu)). RocksDB's BlobDB is the same idea inside RocksDB: large values in blob files, "small pointers" in the tree, and blob garbage collection integrated with compaction ([BlobDB](https://github.com/facebook/rocksdb/wiki/BlobDB)).

- **Commit path.** One append and one fsync, then a memtable insert. A full memtable is flushed in the background to an SST. The SST is fsynced, then an edit to the LSM manifest, naming the SST and the log offset `X` it covers, is fsynced too. `open` replays the log from `X`. So that's one fsync per commit, and flushes are amortized.
- **Group commit.** Unchanged. The leader inserts the group into the memtable after the append.
- **Reads.** `get` checks the memtable, the L0 tables, then one table per level. Each table's Bloom filter and block index sit in RAM, so a hit reads at most one data block per level the filters let through, then the value from the log. A Bloom filter of 10 bits per key is wrong about 0.82% of the time (0.6185¹⁰), which makes a missing key nearly free. A range scan merges the memtable and every level, then reads each value from the log at random. That is WiscKey's known cost for small values: the paper wins on random lookups and loading, and leans on prefetching for scans.
- **Snapshots and isolation.** Entries carry their version, the log offset. A snapshot at `s` ignores newer entries, and LSM compaction keeps every version a live snapshot can see. Transactions are as above.
- **Several processes.** As above. A reader loads the SST list from the manifest and replays the log tail into a private memtable. Pins hold SSTs and segments.
- **Recovery.** The power-cut tests must cut every step of a flush (the SST's writes and fsync, the manifest edit) and of every level compaction, plus the replay from `X`. A manifest edit may never name an SST that did not land whole.
- **GC and parity.** tally's compaction is WiscKey's value-log GC. Today it checks liveness with a hash lookup, about what a missing-key `get` costs, 14 ns. Here each record read costs an LSM lookup: the memtable, filters, and maybe a block read. Repointing writes new entries through the leader, checked as now: an entry moves only if it still points at the old offset. A cleaned segment is unlisted, and removed once every pin has passed the view its repoint published (see What a pin means). So tally runs two compactions, the log's and the LSM's, and the second must not drop an entry version a pinned snapshot still reads. Segment parity is unchanged. SSTs are checksummed per block and rebuilt from the log if damaged.
- **Memory per key.** About 1.25 bytes of Bloom filter at 10 bits, plus the block index, a small part of the SSTs (one entry per data block). The memtable is bounded and a block cache is optional. On disk, each version is the key, plus about 20 bytes of entry and version, times the LSM's space amplification.
- **`len`.** An LSM does not know whether a `set` adds a key without looking it up. redb's table shows `len()` at 701 ms for RocksDB and 972 ms for fjall, against 0 ms for redb and LMDB ([redb](https://github.com/cberner/redb)). Keeping tally's exact count means a lookup per `set`, which the Bloom filter makes cheap for new keys and a block read for overwrites.
- **Size and risk.** Large. It is a memtable, an SST format, a block index, Bloom filters, leveled compaction, a manifest of versions, merging iterators and versioned entries, all on top of tally's own compaction. The `lsm-tree` crate (3.1.10, fjall's engine) ships no write-ahead log, so it would fit with tally's log as the WAL. But its docs name no file system abstraction ([docs.rs](https://docs.rs/lsm-tree/latest/lsm_tree/)), and without one it cannot run on the in-memory disk. The index would then be the one part of tally the power-cut tests don't reach. DESIGN.md also counts the index among the parts tally writes itself (Dependencies).

### Option (iii): a copy-on-write B+tree, as in LMDB and redb, with values in the log

The index is a B+tree of 4 KiB pages: branch pages of keys and child page numbers, and leaf pages of keys and `Entry`s, in `tally.index`. Two meta pages alternate, as in LMDB. Each holds a generation, the root of every table, the free-page list, the checkpoint offset `X` and a checksum. In memory, the newest pages form a persistent tree: a group copies the path to each leaf it changes, once per group, not once per write. A snapshot is an `Arc` of a root.

**Inline values considered and dropped.** Keeping small values in the leaves, as redb and LMDB do, would make range scans of small values sequential. But it puts values in two places, so the tree would become primary data that needs parity, its own crash rules and its own repair. That breaks the rule that every file but the log is derived. Values stay in the log.

- **Commit path.** One append and one fsync, then the group's changes applied to the in-memory tree. A checkpoint runs on the background thread from a frozen root, while writes go on. It writes that version's dirty pages to free pages, fsyncs, writes the other meta page, and fsyncs. That is two fsyncs per checkpoint, off the commit path, run every few MiB of log or few seconds, and at each seal. LMDB pays two flushes per transaction by default; `MDB_NOMETASYNC` is documented as "Flush system buffers to disk only once per transaction, omit the metadata flush" ([lmdb.h](https://raw.githubusercontent.com/LMDB/lmdb/mdb.master/libraries/liblmdb/lmdb.h)). tally pays one per commit because the log is the WAL.
- **Group commit.** Unchanged. The leader applies its group to the tree before it hands out results.
- **Reads.** `get` descends the tree: branch pages stay cached, a leaf is cached or read with one `pread` and checked, then the value is read from the log. A hit costs two reads cold and one warm. A missing key costs a leaf lookup, since there is no Bloom filter. A range scan walks the leaves in order and reads each value from the log. `pop_first` and `pop_last` are a descent to the leftmost or rightmost leaf, with no tombstones to skip.
- **Snapshots and isolation.** A snapshot is an `Arc` of a root, O(1). A page reachable from a pinned root is never reused. Transactions are as above. Each table's root holds its count, so `len` is exact and free for every snapshot, as in redb and LMDB.
- **Several processes.** As above. A reader reads the newest valid meta page, then pages with `pread`, and replays the log from `X` to the published end into a private overlay. Pins hold generations: a page freed in generation `g` is reused only once the meta page of a later generation is durable and no pin is at or below `g`. LMDB's reader table plays the same role.
- **Recovery.** `open` takes the newer meta page that checks, loads the roots, and replays the log from `X`, through hints where whole sealed segments lie past `X`. The power-cut tests must cut every step of a checkpoint, with page writes landing in any order (`MemFs::with_blocks`) and either meta page torn. The classic mutant must fail: reusing a page the newest durable meta page can still reach, before the next meta page is durable. So must the `X` mutant, under the checkpoint-at-every-compaction-phase workload (see The checkpoint offset).
- **GC and parity.** The liveness check is a tree lookup, with upper levels cached. Repointing is a tree update in a group, checked as now, so a write that landed since is never undone. A cleaned segment is removed once every pin has passed the view its repoint published (see What a pin means). Segment parity is unchanged. Pages carry CRC32C, and a damaged index is rebuilt from the log. There is one compaction, the log's. The tree needs no merging, only free-page bookkeeping.
- **Memory per key.** Branch pages, about one entry per leaf page, cached, plus whatever leaf cache is set. On disk, each live key is the key plus a 14-byte entry and slot overhead, divided by how full the pages are. Only live keys take space, not versions.
- **Size and risk.** Large, but one structure: pages, a persistent in-memory tree, checkpoints, a free list, a page cache, meta pages. The hardest part is free-page reuse with pins, which is what the power-cut and process tests target. redb 5.0.0 exposes a `StorageBackend` trait, with `len`, `read`, `set_len`, `sync_data` and `write` ([docs.rs](https://docs.rs/redb/latest/redb/trait.StorageBackend.html)), so redb could in principle sit over tally's `Fs` as the index and stay under the power-cut tests. That would cut the size a lot, but it goes against the Dependencies rule as (ii)'s crate does, and whether redb's commits can be held lazy until tally's checkpoint is unchecked.

### What each delivers

| Item | (i) hash + sorted runs | (ii) WiscKey LSM | (iii) COW B+tree |
| --- | --- | --- | --- |
| 3. ordered keys, ranges | yes, but scans read dead versions too | yes | yes |
| 3. `pop_first`/`pop_last`, `retain`, `extract_if` | yes; `pop` slows with every dead key ahead of it | yes; `pop` slows behind tombstones until compaction | yes; `pop` is a descent |
| 4. read snapshots | **no** | yes | yes, O(1) |
| 4. transactions (read-modify-write) | validated at commit, reads not from one snapshot | yes, serializable | yes, serializable |
| 6. index larger than RAM | **no**: 32 bytes per slot in RAM | yes | yes |
| 7. several processes | each reader rebuilds the whole index in its own RAM | one writer, readers with pins | one writer, readers with pins |
| 8. named tables | yes | yes | yes |
| `len` per snapshot | no | no; exact live `len` costs a lookup per `set` | yes, free |

(i) leaves out 4 and 6, and most of 7, so it does not meet the frozen list. It is in the table as the smallest change, to show what it leaves.

### Against the incumbents

The only table that measures all six incumbents on one machine is redb's, on a Ryzen 9950X3D with a Samsung 9100 PRO NVMe, with no dataset size given ([redb README](https://github.com/cberner/redb); sled is not in it):

| | redb | lmdb | rocksdb | fjall | sqlite |
| --- | --- | --- | --- | --- | --- |
| individual writes (txn/s) | 1.11K | 620 | 408 | 414 | 142 |
| nosync writes (txn/s) | 88.9K | 125K | 382K | 595K | 58.3K |
| random reads (key/s) | 1.18M | 1.59M | 423K | 360K | 370K |
| random range reads (scan/s) | 522K | 933K | 155K | 190K | 85.5K |
| `len()` | 0 ms | 0 ms | 701 ms | 972 ms | 25 ms |
| pop (key/s) | 1.73M | 6.36M | 1.94K | 2.63K | 110K |
| extract_if (key/s) | 1.92M | 3.50M | 544K | 327K | 105K |

What can be said without inventing numbers:

- **Durable writes.** Every option keeps one fsync per commit, which is what a write costs (README.md: `set` matches a bare append plus `sync_all`). LMDB flushes twice per transaction by default.
- **Reads.** Every option adds a log read to each hit, where LMDB and redb read the value from the leaf, often the same page. v1's hit is 1.03 µs on the M1 Pro. In (iii) the descent comes on top of that. Expect (iii) behind LMDB on hits, and ahead of it for large values, which LMDB and redb rewrite into copied pages.
- **Range scans of small values will trail LMDB and redb by a wide margin.** With values in the log, a range scan in (ii) or (iii) is one random log read per key, where LMDB and redb read the next entries of a leaf they already hold. On "random range reads" (933K and 522K scans a second for LMDB and redb) expect tally far behind, though how far is unmeasured. This is the price of keeping values out of the index (see Inline values considered and dropped), and Temi should weigh it before PR 7.
- **`pop`, `retain`, `extract_if`, `len`.** The two LSMs are 1.94K and 2.63K pops a second against 1.73M and 6.36M for the B+trees, and 701 and 972 ms for `len`. (ii) would inherit that shape, (iii) the B+tree shape.
- **Loading and random writes with the index far larger than RAM.** This is where (ii) wins. WiscKey is "2.5x–111x faster than LevelDB for loading a database and 1.6x–14x faster for random lookups". A checkpoint in (iii) rewrites a 4 KiB leaf for each leaf it touches, so random updates across many more keys than fit in RAM cost a page per updated key per checkpoint. An LSM writes them sequentially.
- **Measured, not guessed.** tally joins redb's own harness (`crates/redb-bench-compare/benches/lmdb_benchmark.rs`), so all seven run on one machine, as do the sync modes from B against `nosync writes`.

### Build order

PRs 4 to 6 are the same for (ii) and (iii). The choice is only needed before PR 7.

1. Format 4 and compression (being built).
2. Sync modes (section B).
3. `len` (being built).
4. **An ordered in-memory index.** The hash map becomes a persistent B+tree of stored key to `Entry`, rebuilt from hints at `open`, with snapshots as `Arc` roots. This delivers item 3 and read snapshots. It is (iii)'s in-memory tree and (ii)'s memtable alike. The cost is storing keys: in a hash map at 10M keys of 16 bytes, keys took the index from 528 to 681 MB (DESIGN.md, Index). The tree's figure is measured in this PR, as is `get` of a missing key, which hashed in 14 ns and now descends.
5. **Transactions:** the validation map, `Conflict`, and `pop_first`/`pop_last`, `retain` and `extract_if` on top.
6. **Named tables** (section D).
7. **The index on disk** (item 6). For (iii): pages, checkpoints, the free list, the page cache and replay from `X`, with their power-cut workload. For (ii): SSTs, Bloom filters, the LSM manifest, flushes and level compaction, with theirs.
8. **Reader processes** (item 7): `tally.head` with its view number, reader pins in LMDB's order, the reader's rebuild after a repoint, and deferred removal. The tests:
   - A deterministic interleaving test runs every order of the reader's steps (read head, write pin, read head again) against the writer's (publish a view, read the pins, remove). The reader must never use a removed file. The mutant that reads head once, then writes its pin, must fail it.
   - A kill and power-cut test runs reader processes while the writer compacts mid-way. Readers must never get an error for a missing segment, never see an unacknowledged write in `Always`, and never read backwards. The mutant reader that ignores the view number must fail once the cleaned segment is removed.

Each PR carries its power-cut workload, model test changes and mutants, as v1's PRs did. PR 4's model test gains snapshots, and PR 5's gains transactions with conflicts.

### Recommendation

**(iii), built in tally on its `Fs`, with values in the log.**

- It delivers every item, and `pop`, `retain`, `extract_if` and `len` take the B+tree shape, not the LSM's.
- Snapshots and `len` per snapshot are a root.
- Several processes follow the model LMDB and redb already ship.
- It adds one structure and one background job, the checkpoint, beside tally's one compaction. (ii) adds flushes and level compaction, a second compaction that has to agree with the first about pinned versions.

**Choose (ii) instead if** the workload that matters is loading or random updates over far more keys than RAM holds, or many lookups of missing keys. There an LSM's sequential writes and Bloom filters win, and (iii)'s checkpoints rewrite a page per touched leaf.

The two options share PRs 4 to 6, so Temi can decide at PR 7, with PR 4's measurements and the redb harness numbers in hand.

## D. Named tables, and how the rest fits the index

### Named tables

- **API.** `Store::table(name) -> Result<Table, Error>` opens or creates a table. `Store::drop_table(name)` and `Store::rename_table(from, to)` remove and rename one. A `Table` has the `Store`'s methods: `get`, `set`, `delete`, ranges, `pop_first`/`pop_last`, `retain`, `extract_if`, `len`. `Store`'s own methods act on the default table, table 0, so v1 callers change nothing. A `Batch` or a transaction can span tables, and commits as one Batch record across all of them, as RocksDB's column families and fjall's keyspaces do ("cross-keyspace atomic semantics", [fjall](https://github.com/fjall-rs/fjall)).
- **On disk.** Records of a named table set `TABLE` and prefix the key with the table's id (section A). The catalog is table 1: the key is the name, the value is the id as a u32. Table 2 holds the store's own keys, apart from the catalog so that no table name can collide with them. Its one key in v2 holds the next id. That key is never deleted, so an id is never handed out twice, even after a dropped table's catalog entry is compacted away. Ids start at 3. A name is any 1 to `MAX_KEY_LEN` bytes.
- **Create** is a Batch of the catalog Set and the new next id in table 2. **Rename** is a Batch of a catalog Delete and Set with the same id. **Drop** is a catalog Delete. A `Table` handle holds its id, and its writes fail with a new `TableDropped` error once that id is gone from the catalog.
- **Compaction** needs no new rule. A dropped table's records are dead, because its index is gone, so they are not copied. A catalog Delete is an ordinary Delete, carried while an older kept segment's filter may hold the catalog Set it hides (DESIGN.md, Compaction, step 3). That is what keeps a rebuild from bringing a dropped table back. Deletes of a dropped table's keys need not be carried. On a rebuild, every record of a table missing from the final catalog is dropped, and ids are never reused, so no later table can claim them.
- **Index.** Each table has its own tree, keyed by user key: its own root in (iii), its own LSM or a prefix of one in (ii). A single tree over stored keys would mix the default table's keys, which have no prefix, in with the rest.

### `len`

The `len` being built is one `AtomicU64` of live keys, set by the holder of the writer lock once a group is in the index (the `len` PR being built). With tables it becomes a count per table. `Store::len` is the default table's, which equals the whole store's while no named table exists, and `Table::len` gives a table's. In (iii) each root holds its table's count, so a snapshot's `len` is exact. In (ii), `len` is exact for the live store only, at the cost of a lookup per `set` (section C).

### Iteration

Order is bytewise on the user key, the default in LMDB, redb and RocksDB. Custom comparators are left out.

- A range iterates a snapshot. It holds its pins, so compaction cannot remove what it will still read, and it sees no write that committed after it began.
- Each value is read from the log as `get` reads one: both checksums and the key checked.
- In a reader process, the iterator reads the overlay and the pages it pinned.

### Compression

Compression is per record and store-wide policy. A range decompresses each value as it yields it. Compaction copies stored bytes, and the index holds stored lengths, so neither changes with compression. Per-table compression settings are left out: the format allows them, since each record has its own flag.

### Sync

There is one log, so there is one sync mode per store, and one fsync covers every table's writes in a group. A Batch across tables is all or nothing in every mode. Checkpoints in (iii), or flushes in (ii), are not syncs: they never decide what a power cut keeps. The log and section B's rules do.

## Left out

- Several writer processes, and stores on a network file system.
- Custom comparators, merge operators, range deletes, TTLs, and options per table.
- Values inline in the index (section C).
- An epoch in the header checksum against stale blocks after a truncate (section B).
- zstd by default. Codec 2 is reserved, and Temi decides whether it ships behind an off-by-default feature.
- Migrating a v1 store in place (section A).
