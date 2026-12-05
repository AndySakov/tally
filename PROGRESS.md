# PR 7 progress (index on disk, option iii)

Working file for the checkpoint-write branch. Drop it before merging if it isn't wanted in main.

Session started 2026-12-05 04:05 EAT. Hard stop 10:05 EAT, or once the PR 7 PRs are open and green.

## Where PR 7 stands

Merged on main (70d584b): #66 7a pages/pager, #67 memfs-default, #68 7b tree on pages, #69 7b2 compaction by key, #70 shared-prefix compare, #71 drop-group-wake, #72 7c1 pager and leader fault-in.

Approved split of what is left (tally-5d, 2026-12-01/02):

- **7c2a, checkpoint write path** (this branch): freeze, assign, write, meta, commit; epochs and reuse (`reusable(k)`); 6.3 origins; the unrepointed marker and X; the 4.6 Delete rule; 9.1 log sync before the meta; the 9.2 failure table; the owed-recount liveness fix.
- **7c2b, open from a checkpoint**: meta pick, blob load and checks, condition 1, replay from X with the merge, 4.5 live bytes across open, the free-page walk (5.4), `repair` removing `tally.index`, the `index` fuzz target, the three power-cut workloads and their pinned counts.
- **7d, policy and surface**: `tally-checkpoint` thread, triggers and `Options`, public `Store::checkpoint`, `close` checkpointing, cache default, stats, kill-test half, coalesced reads, DESIGN.md, benches and the 7e baseline.
- **7e, sorted bulk build**, gated on the ubuntu-runner numbers (tally-5d ruling 2026-12-01).

## Gap list, from the code at cb58258 plus the uncommitted work (2026-12-05)

Present in the uncommitted work (builds, clippy clean, 12 checkpoint tests pass):

- `src/index/checkpoint.rs`: `Frozen`, `Checkpoints` (assign children first from free runs, write pages, fsync, meta to slot `k & 1`, fsync; `fail` undoes `written` slots and puts runs back; `commit` retires frees at `k`; `swap` turns written nodes into pages), `reusable(k)` from durable generation plus epoch pins.
- `src/index.rs`: `Node { body, id: Arc<NodeId> }`, `NodeId { written, origin, born }`, `Origin::{None, Page, Of}`, `touch` replacing `Arc::make_mut`, `Held` slots (`Child::Page(at, OnceLock)`), `Unlinked` list of nodes and dropped trees, `Epoch`.
- `src/store/checkpoint.rs`: `Inner::checkpoint` (crate-private): freeze under `writing` and `indexing` (gives up while a drop is being counted or a recount is owed; syncs the active segment first, DESIGN 9.1), write with no store lock, commit under both, `durable_x`, `pass_x`. `Marked` guard for the unrepointed copies, narrowed when the copy is listed, cleared after the repoint.
- `src/store/compact.rs` and `segment.rs`: a Delete at or past `durable_x` is carried (4.6); such Deletes are left out of reclaimable bytes until a checkpoint's X passes the copy.
- `src/store/mod.rs`: `open` removes any `tally.index` (nothing loads it yet, and a first checkpoint into an old file would leave a stale meta in the other slot).
- `src/store/checkpoint_tests.rs`: 9 store tests (fault-in frees at k, snapshot pins across 3 checkpoints, dropped table's pages reused, failed fsync stops checkpoints, wrong id / wrong generation is `IndexPage`, freeze gives up during a drop, `Never` syncs first, X during a repoint, Delete past X carried, open removes a stale index).

Missing for 7c2a:

1. Model test: no `Op::Checkpoint`, so the model and the `ops` fuzz target never run a checkpoint, and the exact log length after a compaction doesn't count Deletes carried past X.
2. Store test for the 9.2 `StorageFull` row: a full disk during page writes gives up, retries at the next checkpoint and succeeds.
3. Mutants run by hand with results (design section 14 rows that 7c2a can kill): own-frees reuse, epoch pins ignored, Delete past X dropped, no log sync before the meta, freeze during a pending drop, retry after failed fsync, dropped table's pages never freed, swap before meta fsync.
4. The six pinned power-cut counts confirmed unchanged on this branch.
5. PR body: the #72 review notes that must go in it (MemFs operations not atomic across threads; 6.3 origins now built).

Missing for 7c2b (not started):

6. `open` from `tally.index`: read both metas, pick, load and check the blob, segment-length checks, `E` within the log, condition 1 (a blob-listed missing segment with live bytes > 0 discards the index), entries outside segments as `Corruption`.
7. Replay from X: sorted-map gather, `[B, copies_end)` "points below B" rule, skip `[X, E)` except probing the copy's segment, apply `>= E`, merge in key order reading each leaf once; catalog after replay, dropped tables' live bytes subtracted.
8. 4.5 dead bytes across open from the blob plus the merge's changes.
9. 5.4 free-page walk at the first checkpoint after open (branches and blob chain), allocating past `pages` until it ends.
10. `repair` removes `tally.index` in the side file's directory fsync.
11. Model `Reopen` loads the checkpoint; `verify` after each reopen.
12. `index` fuzz target and CI matrix entry.
13. Power-cut workloads: checkpoint (blocks of 64), checkpoint at every compaction phase, `Never`; no-rebuild oracle; pinned counts; fourth CI matrix entry if Linux passes 35 min.
14. Their mutants (X = E, copies skipped or replayed unconditionally, `[X, E)` counted twice, meta always one slot, older meta picked, open walk missing the blob, no fsync between pages and meta).

Missing for 7d and 7e: as listed above, untouched today.

## Plan for today

1. Commit the uncommitted work in pieces (tree identities and origins; checkpoint write path; compaction and X; tests).
2. Fill gaps 1 to 5, push, open the 7c2a PR against main, get CI green.
3. Start 7c2b on a branch stacked on checkpoint-write if time remains.
4. PR 8 only if PR 7 is done, which it won't be today.
5. Report on merge-small and seal-compaction.

## Verified

- 2026-12-05 04:15: `cargo build --all-targets`, `cargo clippy --all-targets -- -D warnings` clean; `cargo test --lib checkpoint` 12/12 pass.

## Not verified yet

- Full suite, pinned power-cut counts, mutants.

## Open questions

None yet.

## Blockers

None.
