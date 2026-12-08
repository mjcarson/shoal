# 448. An order index merged one stretch at a time, so its commits piled up behind a large merge past what a manifest names

## Symptom

**A declared table under writes that outrun its merges stopped compacting on a shard.** An order index merges its runs
by tiering, four runs of a level into one of the next ([F162](../../features/order-index-storage.md)). Its merges
ran **one at a time**, on a task beside the compactor ([F164](../../features/order-index-at-apply.md)). The merge of
level 7 reads 65,536 commits' entries, and while it runs no smaller merge can. Every commit adds a run of level 0
meanwhile.

A manifest names at most 256 runs (`MOST_RUNS`), so a commit that would make the 257th is refused:

1. its job tries it again in place;
2. the job fails `Fatal`;
3. **the table's compactor on that shard ends.** No segment of the table is compacted again until the node restarts,
   and its WAL and rows stay held.

At M27's exit's loads (0.6 to 3 commits a second of about 35,000 entries each), an index would refuse its commits
within about two to thirty hours. Found while [M27's exit](../../future-work/scans/m27-exit.md) looked into item 447
(2026-11-22).

## Cause

- **`OrderIndex::merge_due`** returned at once while a merge was under way (`merging: Cell<bool>`).
- **The compactor's `spawn_order_merges`** ran one task that looped `merge_due` until no merge was due.
- So **a merge's time grew with its level**, and every merge below it waited the whole of it.
- [Resolved #447](order-index-merges-strand-no-run.md) made the rule keep levels in order beside commits, but it still
  took one stretch at a time.

## Evidence

**Modelled first, then reproduced by two tests before the fix.**

**The models.** `i448-model.py` (`shoal-spike-scan/results/m27-exit/`) runs the old rule: one merge at a time, each
taking a time in proportion to its entries, over 100,000 commits of one size. A merge's speed is the commits'
entries it reads in one commit's time.

| A merge reads, in a commit's time | Most runs | First past 256 |
| --- | ---: | ---: |
| 19 commits' entries | 3,460 | commit 17,111 |
| 50 commits' entries | 1,325 | commit 16,799 |
| 81 commits' entries | 822 | commit 66,191 |
| 140 commits' entries | 481 | commit 66,017 |
| 1,000 commits' entries | 75 | never |

M27's exit's writes legs merged at 19 to 81 commits' entries a commit's time: the `on` side's medians were europa's
`insert256` 19, `insert100` 68 and `rw50` 81, and titan's `insert256` 50. `i448-levels.py` runs the fix's direction,
one merge a level at once with the speed shared evenly; it held at most 25 to 27 runs at the same speeds.

**The tests, on the unfixed scheduling.** Each was written with a test's gate, which holds a merge of a level before
its install, and run before the fix:

```text
thread 'server::tables::storage::fs::order_index::tests::a_commit_under_a_large_merge_is_merged_with_its_level' (2027925) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:621:27:
four of level 0 were due beside a merge of level 1 under way
thread 'server::tables::storage::fs::order_index::tests::a_commit_past_a_full_manifest_waits_for_a_merge' (2027924) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:660:21:
commit 257 was refused at 256 runs: GlommioGeneric("an order index of 257 runs cannot be named by one manifest")
```

- The first holds four runs of level 1 merging. Four commits land beside it, and a second `merge_due` returned
  nothing.
- The second holds every merge. Its 257th commit was refused, as a compactor's would be.

## The fix

**Merges of different levels run at once, one a level**, each on a task of its own, and **a commit at a full manifest
waits for a merge** rather than being refused.

1. **The rule passes over a level a merge reads.** `merge::plan(runs, held)` skips every level that has a run a merge
   under way holds, and never takes a stretch holding one. Only a merge of level L reads level L's runs, so this is
   one merge a level.
   - The whole level is skipped, not just its held runs. Skipping only the held runs would let a newer four of the
     level merge while its oldest four do, and land a run of the next level above runs of its own, so the level
     would fall.
   - A level's merge takes its oldest four, so every run older than them is of a higher level. A merge of a lower
     level lands newer than them, and a commit lands newest.
2. **A merge reserves its stretch.** `reserve_due` plans over the runs and the stretches reserved, and reserves the
   one it chose, with nothing awaited between. A `Reservation` guard holds it.
   - The guard gives the stretch back at the merge's install, before its reap, under the install's lock.
   - On any other way out it gives it back too: a failure, a let-go install, a dropped merge, a task never spawned.
   - The install still finds its inputs by id. Commits add only the newest run, and other merges replace only the
     stretches they hold, so a held stretch never moves apart.
3. **A merge is a task of its own.** `OrderIndex::start_merges` reserves every merge the rule allows now and spawns
   a task for each into the caller's queue, at most 16 at once.
   - The compactor calls it after every job but its shutdown, since a segment's or a log's commit and an install's
     or a drop's reconcile all add runs.
   - A task whose merge installed starts the merges it made due before it gives its place back. One that failed
     starts nothing, and the next job tries again.
   - Tasks of one queue take its turns a step each, so the merges under way share the queue's time evenly, as the
     model has them.
4. **A merge ends before its index closes.** `end_merges` stops new tasks and waits for every place:
   - the compactor's shutdown calls it;
   - so does `close`, between the commits' turn and the install's lock, since every merge takes that lock to
     install.
5. **A commit is never refused for its index's runs** (`hold_for_room`).
   - **When it waits.** Before it seals anything, a commit whose run would pass the 256 runs a manifest names merges
     a free stretch itself, or waits for a merge under way to install, looking again every millisecond.
   - **When it goes on.** Where no merge is due and none is under way, nothing can lower the runs, and the commit goes
     on. Runs whose levels never fall reach that only past 86 levels.
   - **Why at the cap.** If the merges' time falls below what the commits need, about a level's worth of rewriting
     a commit, the runs grow whatever the scheduling. Holding the commit pushes that debt back on the writes behind
     its checkpoint, as item 216's is, where a refusal ended the table's compactor.
   - **Boxed.** The inline merge is boxed, so a commit's future is not laid out with a merge's whole chain inside
     it. Unboxed, it took the bench schema's `hotpath` build past the runbook's 112.
6. **Figures.** `OrderFigures` counts the merges under way and the most at once (`merging`, `merging_max`), and the
   commits held and how long (`holds`, `held_ns`). A WARN, at most every ten seconds, says so once a hold passes a
   second or the runs pass 64. These are not carried in the wire's `OrderStats`.

**The same models on the fix's rule** (`one_merge_a_level_holds_the_runs_down`, the rule as built, 100,000 commits):

| A merge reads, in a commit's time | Most runs | Commits landed |
| --- | ---: | ---: |
| 16 commits' entries | 27 | every one |
| 19, 50, 81 or 140 | 25 | every one |
| 4, the commit held at a full manifest | 256 | 61,462 |
| 4, not held (5,000 commits) | 744 | every one |

## Alternatives rejected

- **A manifest past one page.** It makes every range read a page of each run its encodings lie in, so the runs
  merges fall behind on cost every read, and it puts the cap further off without removing it.
- **Commits held whenever a merge is under way.** [Resolved #447](order-index-merges-strand-no-run.md) rejected this:
  a commit holds its job's report, and every checkpoint waits for that, so a merge would hold the shard's writes for
  as long as it runs. This fix holds a commit only at a full manifest.
- **Several merges in one future**, such as a `FuturesUnordered` over every merge due. One poll of it polls each merge
  ready, so a poll would hold the shard for a step of each, where a task of its own holds it for one.
- **Skipping only the held runs**, not their level. A level would fall, as the first point of the fix says.
- **Priority to the low levels**, one merge at a time with a small one let in before a large one. A large merge
  would still stop whenever small ones came, and merges of the same level would still queue behind each other. The
  even share holds the runs at 25 to 27 as it is.
- **Merges spawned by `spawn_local`.** This glommio polls a task `spawn_local` makes before the call returns, so a
  task spawned by a merge that just ended would run its first step inside that one's. `spawn_local_into` the
  caller's queue only schedules it.

## Invariants to uphold

- **One merge a level, and a level any of whose runs a merge holds is passed over whole.** Only commits add runs, at
  level 0 and newest, and every merge takes the oldest four of its level, so levels never fall from the newest run to
  the oldest.
- **A stretch is reserved with nothing awaited between its plan and its reservation, and given back on every way
  out**: at its install, under the install's lock and before any await after it, and by the guard's `Drop` otherwise.
  A stretch held forever passes its level over forever, and a commit waiting at a full manifest would wait on it.
- **Each merge is a task of its own, spawned into the queue, never polled with another in one future.**
- **A task starts the next merges only after its merge installed**, and before it gives its place back, so ending the
  merges never waits for one started after it began.
- **A commit makes room before it seals anything.** Only commits add runs and it holds their turn, so the runs only
  fall between its check and its install. A commit waiting after its write would hold a written run's file and filter
  through the wait.
- **The hold always merges, waits or ends.** It goes on where nothing is reserved and nothing is due, so it never
  waits on a merge that will not come.
- **A commit's merge is boxed.** Every chain that commits would otherwise be laid out with a merge's chain inside it.

## Still open

- **Merges too slow for their commits still hold the writes.** The hold bounds the runs, but a node whose merges
  cannot keep up holds its commits, and so its writes, as long as they cannot. That is the debt
  [item 216](../known-issues.md#216-writes-faster-than-a-nodes-merges-hold-it-past-its-memory-budget) names for a
  table's merges, now the index's too, and nothing measures it yet. The hold's figures say when it happens.
- **A merge's buffers are not charged to its shard's memory.** Each merge holds about 1.15 MiB:
  - its stream writer's 128 KiB, written behind up to four times;
  - two 64 KiB blocks an input;
  - its filter and directory, about 1.7 to 1.9 bytes an input entry.

  At one merge a level that is about 4/3 of the largest merge's own, more for an index of updates to a small key set:
  about 36 MB at a million keys over five full levels, beside the delta's charge alone. Since
  [O193](../optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits) such an index's oldest run
  takes in the stretch above it, so it holds fewer levels, and fewer merges at once; but a merge into the oldest reads
  five inputs, two blocks more.
- **A commit's steps share the queue with every merge under way.** At nine merges a commit of 35,000 entries, about
  250 steps, waits about 50 ms longer, against commits 0.3 to 1.6 s apart on M27's exit. Not measured.
- **A shutdown waits out every merge under way** rather than cancelling it, so a level 7 merge at a ninth of the
  queue's time can hold a node's stop for minutes. Cancelling one is safe, since its run is named only by a manifest
  saved after it, but nothing does yet.
- **A merge is unpaced**, as it was ([F162](../../features/order-index-storage.md#limitations)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `one_merge_a_level_holds_the_runs_down` (`merge.rs`) | `plan` takes no held runs, and the model of one merge a level cannot be written; a rule that passes over only the held runs makes a level fall |
| `a_commit_under_a_large_merge_is_merged_with_its_level` (`order_index/tests.rs`) | Four runs of level 0 beside a merge of level 1 under way are not merged: `merge_due` answers nothing |
| `a_commit_past_a_full_manifest_waits_for_a_merge` (`order_index/tests.rs`) | The 257th commit is refused, `an order index of 257 runs cannot be named by one manifest` |
| `a_commit_with_nothing_to_merge_goes_on_past_its_hold` (`order_index/tests.rs`) | A commit past its hold with nothing to merge waits for a merge that never comes, past its timeout |
| `a_merge_dropped_or_failed_gives_its_stretch_back` (`order_index/tests.rs`) | A dropped or failed merge keeps its stretch, and the next merge of its level never comes |
| `merges_of_two_levels_run_at_once_on_tasks_of_their_own` (`order_index/tests.rs`) | Merges of levels 0 and 1 never run at once, or ending the merges does not wait for one under way, or one starts after |
| `commits_landing_during_a_merge_strand_no_run`, `a_commit_during_a_merge_strands_no_run` ([Resolved #447](order-index-merges-strand-no-run.md)) | Still pass: one merge at a time under the new rule merges as the old one did |

## Related

- [Resolved #447](order-index-merges-strand-no-run.md), the rule's order beside commits, which this builds on.
- [F162](../../features/order-index-storage.md), the index's storage and its tiering, and
  [F164](../../features/order-index-at-apply.md), whose compactor starts its merges.
- [Resolved #452](hotpath-attribute-on-its-impl.md), found by this fix's run of the runbook's `hotpath` lines.
- [Item 216](../known-issues.md#216-writes-faster-than-a-nodes-merges-hold-it-past-its-memory-budget), the table's
  merges' debt the hold now shares.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it, and
  [its run again on the fixes](../../future-work/scans/m27-exit-again.md#the-writes-legs) (2026-11-27). At the exit's
  loads the writes legs' indexes held the runs the first run's did, at most 3 to 8 on europa and 0 to 5 on titan. The
  pages leg's, loaded far longer, held at most 11 to 15 on every layout of both hosts, where the first run's held up to
  31 before item 447's fix. Every merge's poll is timed under its own task's phase there.
