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
- 04:45: power-cut counts at 9f5a0b4's code equal main's: spilled 482,925; random 928,045; catalog 1,645,016; parity 2,330,567; `Never` 3,537,693. The pinned four are asserted in `src/power_cut.rs`, so CI's Linux jobs check them all at the PR head.
- Uncommitted work committed in three pieces (118409c index side, 681e5dd store side, 9f5a0b4 Delete rule); each builds alone, the first two with dead-code warnings only.
- 05:08: model tests with `Op::Checkpoint` pass in release with debug assertions, including the four shrunk cases saved in `proptest-regressions/model.txt`.
- 05:24 at 66fd5f8's code: release suite without `power_cut::` (as macOS CI) 527 lib tests pass plus kill and recovery tests; clippy `-D warnings` and both `fmt --check` clean; `--cfg fuzzing` lib build clean.
- Each new regression test failed before its fix: StorageFull and reclaimable tests (literals fixed against the real store), `a_compaction_that_copies_nothing_unmarks_its_copies_first` (X 50, want 77), `a_first_checkpoint_failed_after_its_meta_carries_deletes_past_it` (log 0, want 23), `origins_stay_one_link_deep_across_checkpoints` (depth 10, want 1).

## Findings while filling the gaps

- `Op::Checkpoint` in the model found that the store read `durable_x == 0` as "no checkpoint", so a checkpoint of an empty log carried no Deletes while the model expected them. X is 0 only while the log is empty (`published_end` starts at the log's end), so the store was not wrong, but "none" is now `u64::MAX` and the rule is just `offset >= durable_x`.
- A checkpoint's E is `published_end`, the end of the last group, which a compaction's copies don't move. So Deletes carried past X in a copy stay unreclaimable, and are carried again by another compaction, until a write lands after the copy and a later checkpoint passes it. That follows the design (4.2 step 1: E = published end) and costs one Delete per key at most. 7c2b's replay should expect copies at or past E in a checkpoint taken after the repoint, and apply them as no-ops.
- An adversarial review of the committed diff found four real problems, all fixed in 66fd5f8: live bytes read after the freeze let go of `indexing` (no test: the window is inside the freeze and needs a hook there); a compaction that copied nothing cleared its marker after releasing its reservation; a failed first checkpoint left `durable_x` at none though its meta may be durable; committed origins never cut (unbounded chain, deep recursive drop).
- Follow-up, not fixed: a Delete carried both against a kept segment and past X is counted only in `Carried::bytes`, so once that segment is cleaned it reads reclaimable before X passes it and one later compaction carries it again. Wasted work, no data effect.

- 05:45: 15 mutants, each applied alone against `store::checkpoint_tests` (the last against the model): all killed. The born-before-freeze origin mutant survived until d3e6429 added a `Phase::Frozen` hook and a test in that window. Table in the PR body.
- d3e6429 (test-only hook and test): checkpoint tests 16/16, clippy and fmt clean. The full release suite last ran at 66fd5f8.

## Gaps for 7c2a: status

1. Model `Op::Checkpoint`: done (7f80a6e).
2. StorageFull test: done (7f80a6e).
3. Mutants: done, 15 of 15 killed.
4. Pinned counts: asserted in tests, so CI checks them; five confirmed locally at 9f5a0b4.
5. PR body with the #72 notes: done.

## Not verified yet

- Main and compression power-cut counts on this branch locally (sweep still running; CI checks them).
- The full release suite at d3e6429 (it ran at 66fd5f8; d3e6429 only adds a test-only hook and a test).

## merge-small and seal-compaction (task 4)

Neither is merged into main, and neither has code main needs.

- `merge-small` (d06314b, 2026-11-28, on origin too): 4 commits ahead and 120 behind main. It tried cleaning small sealed segments alongside the deadest (3893830), then reverted that (5017cca) after measuring it copied 1.2 to 1.8 times as much for fewer segments than the bar. What is left net is an `#[ignore]` measurement test (`what_compaction_copies`), test-only counters in compact.rs and mod.rs, and a DESIGN.md line for the test. None of it is on main. Temi's open call from v1 ("merge-small trade-off is Temi's call") is answered by its own revert: the change didn't meet the bar.
- `seal-compaction` (339a5a2, 2026-11-28, local only): 1 commit ahead and 179 behind. An earlier version of the same measurement test, plus an `ended_newest` counter. The seal itself landed on main separately (6f16291, "Hang parity off one seal() function", in #52).
- Superseded in effect: the feature work is either on main (seal) or rejected (merge-small). The only unique content is the measurement test, which would need rewriting against today's compaction (compaction by key since #69). Both kept, nothing deleted.

## State

- 7c2a is #73 against main, all CI green at 71c8347, awaiting Temi's merge.
- 7c2b on `open-checkpoint` is #74, stacked on checkpoint-write. Blocked: see the blocker below. Retarget it to main once #73 merges.

## 7c2b, branch open-checkpoint (stacked on checkpoint-write)

Commits: 37517f8 open from a checkpoint, f0b3433 repair removes `tally.index`, 64f767d power-cut workloads.

Done:

- Open loads the newest valid meta (falls back to the other slot, then to the log), the blob and each table's root page; checks blob segment lengths (sealed exact, last recorded at least as long) and that the log reaches E after the torn cut.
- Replay from X: a record at or past E is applied; a copy in `[B, copies_end)` moves its key only if the key points below B (a Delete copy is skipped); anything else below E is skipped. The catalog is read after replay.
- An index that doesn't fit the log is removed, the directory fsynced, and the index built from the log as before. `durable_x` is the loaded X.
- 5.4 walk at the first checkpoint after open: branch pages and blob pages of the loaded checkpoint are reachable, the rest free.
- `repair` removes `tally.index` before it moves damage aside (both `move_aside` and the hint-only branch).
- Model `Reopen` carries `since_checkpoint`; six shrunk cases saved.
- Power-cut workloads with a no-rebuild oracle: checkpoint 68,045; checkpoint at each of 7 phases 7,148,977; `Never` 28,185 disks. Together about 3 min locally in release.

Verified (2026-12-05):

- 07:00: release suite without `power_cut::` at f0b3433: 534 lib tests pass, plus kill and recovery tests. Clippy `-D warnings` and fmt clean.
- 07:15: the three new workloads plus the old `Never` (3,537,693) and spilled (482,925) workloads pass at the 64f767d code.
- Mutants, each applied alone, all killed:
  - durable_x not restored at open (`open_keeps_the_loaded_checkpoint_x_for_compaction`)
  - copies skipped; copies applied unconditionally (store cut test and phase workload)
  - repair's index removal deleted (`repair_removes_the_index`)
  - no 5.4 walk; walk missing the blob (`the_first_checkpoint_after_open_reuses_...`, `open_goes_on_...`)
  - checkpoint never loaded; meta always slot 0; older meta picked; no fsync between pages and meta (checkpoint workload)
  - no log sync before the meta (`Never` workload)

Deviations from the design, left for later in 7c2b:

- 4.5 dead bytes across open are not taken from the blob: open still walks every entry (`count_dead`), and `outside_the_log` walks them again. Open from a checkpoint is correct but reads every leaf, so it isn't yet faster than a rebuild for a large index.
- Replay applies per key through the tree, not as a sorted merge reading each leaf once.
- Replay scans sealed segments past X instead of reading their hints.
- "Condition 1" as I wrote it in the gap list (a blob segment that is gone with live > 0 discards the index) is wrong: compaction legitimately removes such a segment after the checkpoint, and the model caught it (log 226, want 291). Replaced by a check after replay that every entry lies inside a listed segment. The phrase "condition 1" is not in V2-DESIGN.md or the PR 7 proposal; it came from my gap list.
- `Checkpoints::load` uses `CACHE_BYTES`, not the test cache setter.
- No `index` fuzz target yet.
- The `outside_the_log` fallback has no direct test (the skip-copies mutant reaches it through the phase workload).

CI estimate: Linux job +3 to 5 min for the new workloads.

## Blocker for #74: replay loses writes after a compaction that copies nothing (08:15)

#74's Linux CI fails `threads_on_one_store_match_their_own_maps` and `threads_on_one_compressing_store_match_their_own_maps`. Locally the compressing one fails about half the runs at 37517f8 and later, and passed 17 of 17 at 71c8347. So #73 is not affected: nothing reads its checkpoints, and a stale copy range there only lowers X, which carries a few extra Deletes.

Cause, confirmed with prints in replay and a deterministic test:

1. A compaction reserves `[B, B + most)` and marks it unrepointed. A checkpoint frozen now records copies `[B, copies_end)` in its blob.
2. The compaction finds nothing to copy (every chosen record dead). It unmarks, releases the reservation and, when the active segment was among the chosen, rolls the new active segment to B (`self.roll(&writing, base)` in compact.rs). If the active segment wasn't chosen, the next write appends at B anyway.
3. Ordinary writes, catalog records included, now sit in `[B, copies_end)`. Replay takes them for copies and applies one only if its key points below B, so a new key is dropped.

Deterministic test (on branch `open-checkpoint-live-bytes`, fails there and on `open-checkpoint`): `a_write_after_a_compaction_that_copies_nothing_survives_a_checkpoint_taken_during_it`. It sets and deletes k0, checkpoints at `Phase::Reserved` of a compaction, writes k2, reopens: k2 is `None` (copies recorded `[50, 100)`, k2 at 50).

The design (4.3) assumes `[B, copies_end)` only ever holds copies. The code hands those offsets back. Fixes that would work, which is Temi's call:

- a. **Never reuse reserved offsets.** After a compaction that copies nothing, roll the next write past the reservation's end, as writes during a compaction already do (`roll(writing, reserved.end)` in commit.rs). Keeps the design's replay rule. Changes segment layout after such compactions, so it likely moves pinned power-cut counts and adds a roll (fsync, directory sync, manifest write) to those compactions.
- b. **The same, but only when a checkpoint froze while marked.** No layout change for stores that never checkpoint mid-compaction. One more piece of state.
- c. **Replay decides what is a copy.** For example, count a record as a copy only if it lies in a segment based at B. That fixes the not-chosen case but not the rolled-active case, where the segment at B holds ordinary writes. There is no copy flag in the record header, so this needs a format change or a weaker test.

I lean to (a): smallest rule and closest to the design, at the cost of re-pinning counts. Not done, since it changes compaction's layout and the brief says to stop at a design call.

#74 must not merge until this is fixed. Its PR body says so.

## 4.5 (dead bytes from the blob): on branch `open-checkpoint-live-bytes`, not in #74

- Replay keeps each segment's live bytes from the blob. The copy segment is recounted from 0, with a probe for records in `[copies_end, E)` still pointed at. Each applied change subtracts the old entry and adds the new one, and tables dropped since the checkpoint are subtracted by walking their trees alone. A blob segment that is gone must end at 0 live bytes, or the index is unfit. That replaces `outside_the_log`, and open no longer reads every leaf.
- Chosen segments are not forced to 0 as the design says: a cut before the copies are durable leaves keys in them, and per-change accounting already subtracts each key the copy rule moves. `verify` compares dead bytes with a recount, and passes on every store test and the new power-cut workloads (which now call `verify` after each recovery from a checkpoint).
- With it, open succeeds over a damaged leaf and only the read that reaches it fails, as the design says.
- Mutants (store tests): killed: copy segment not recounted, old entry not subtracted past E, dropped table not subtracted, copy's old entry not subtracted. Survived: the `[copies_end, E)` probe (copies get a segment of their own, so it may be dead code), and the gone-segment check (no test reaches a gone segment with live bytes outside the phase workload).
- The threaded model failures above happen with or without it.

## Open questions

1. The fix for the blocker above: (a), (b) or (c).

## Blockers

- #74: replay loses writes after a compaction that copies nothing. Needs the fix chosen (Open questions 1).
