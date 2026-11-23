# 447. A commit that landed while an order index merged stranded runs no merge took again

## Symptom

An order index merges its runs by tiering, four of a level into one of the next, and so holds at most three runs a
level ([F162](../../features/order-index-storage.md)). On M27's exit's pages leg (2026-11-22) **titan's index on
its SSD layout held 51 to 60 runs** where europa's held 15 to 20, and none merged at rest. Sixty runs at three a
level would be twenty levels, 4^20 commits. Every covering ordered page read a page of each run its value lay in:

- 0.45 index pages a partition, 45 a page of 100, against 0.07 on europa's same layout;
- 982 entries a second at one in flight, where europa's same layout read 32,255 and titan's mixed one 47,713.

And past 256 runs, the most a manifest names (`MOST_RUNS`), a manifest cannot be saved. **Every commit is then
refused**, tried again in place, and fails its job: the compactor's job fails `Fatal`, and its segment is never
compacted.

## Cause

`merge::plan` merged **the newest four runs, when all four were of one level**. F162's rule test took every merge
the rule asked for at once after each commit, so the next merge was always due at the newest run.

Since [F164](../../features/order-index-at-apply.md) a table's merges run on a task of their own beside its
compactor (`spawn_order_merges`), while the jobs go on committing. A commit that lands while a merge is under way
puts a level 0 run newest. So, for example:

1. The runs are `0 0 0 0 1 1 1`, newest first, and the four of level 0 merge.
2. A commit lands under the merge. Its install leaves `0 1 1 1 1`: four runs of level 1 that are not the newest
   four, which the rule never merged.
3. Three commits later the four of level 0 merge again, into a fifth run of level 1.
4. The newest four of level 1 then merge into a run of level 2 above the oldest run of level 1. That run's level
   now falls below a newer one, and no merge takes it again.

Each lap strands another run.

## Evidence

**Reproduced before the fix**, by M27's exit and then by two tests.

`commits_landing_during_a_merge_strand_no_run` (`merge.rs`) models 10,000 commits, each merge installed only once
one, two or three commits more have landed. Against the old rule:

```text
thread 'server::tables::storage::fs::order_index::merge::tests::commits_landing_during_a_merge_strand_no_run' (1958180) panicked at shoal-core/src/server/tables/storage/fs/order_index/merge.rs:708:17:
9 runs of 2 levels after 24 commits, each merge landing 1 commits late
```

The same model without its bound, at a lag of one, two or three commits alike:

| Commits | Runs |
| ---: | ---: |
| 100 | 28 |
| 1,000 | 253 |
| 1,016 | 257, past a manifest's 256 |
| 10,000 | 2,503 |

`a_commit_during_a_merge_strands_no_run` (`tests.rs`) runs the real index:

1. Sixteen commits leave three runs of level 1 and four of level 0.
2. The four of level 0 merge while a seventeenth commit lands.
3. Every merge after them is taken.

Against the old rule:

```text
thread 'server::tables::storage::fs::order_index::tests::a_commit_during_a_merge_strands_no_run' (1958181) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:567:9:
assertion `left == right` failed: the newest commit's run and one of level 2
  left: 5
 right: 2
```

## The fix

`merge::plan` takes **the lowest level that has four adjacent runs, and merges its oldest four** into one of the
next level.

This keeps levels in order:

- Levels never fall from the newest run to the oldest, so a level's runs lie together.
- Its oldest four lie against an older run of a higher level and a newer run of the same level or a lower one.
- The merged run takes the next level, so the order is kept.
- Commits only add runs of level 0, newest, so a merge beside them keeps it too.

The merges' task still takes every merge the rule asks for, one after another. Where every merge is taken at once,
as F162's rule test takes them, there are never more than four runs of a level and the rule merges what the old one
did.

## Alternatives rejected

- **The newest four of a level wherever they lie.** Of five runs of level 1, the newest four merge into a level 2
  above the fifth: the fall that strands it.
- **Commits held while a merge is under way.** A commit holds its job's report, and every checkpoint waits for that
  report, so a merge would hold the shard's writes for as long as it runs.
- **A fall mended by merging the stranded run into its newer neighbour.** No fall arises under this rule. Only
  indexes written before it hold falls, and those were the lab's and the tests'.

## Invariants to uphold

- **Levels never fall from the newest run to the oldest.** Only commits add runs, at level 0 and newest. A merge
  takes four adjacent runs of one level whose older neighbour is of a higher level.
- **The rule never assumes the newest run is where the last merge left off**, since merges run beside commits.
- **A merge's inputs are adjacent, and are found again by id at its install**, wherever commits since have put them.

## Still open

- ~~**One merge runs at a time**, so a merge of a high level holds every smaller one, and runs of level 0 pile up
  behind it. See [item 448](../known-issues.md).~~ Merges of different levels run at once since
  [Resolved #448](order-index-merges-a-level-at-once.md), one a level, and a commit at a full manifest waits for one.
- **An index written before the fix keeps the runs it stranded** below a fall. Only lab indexes and test indexes
  were written so.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `commits_landing_during_a_merge_strand_no_run` (`merge.rs`) | With each merge landing a commit late, nine runs of two levels after 24 commits, and 2,503 after 10,000 |
| `a_commit_during_a_merge_strands_no_run` (`order_index/tests.rs`) | A commit under a merge leaves five runs at rest where two are due, four of level 1 never merged |
| `many_commits_rewrite_an_entry_once_a_level` (`merge.rs`) | The rule merges other runs than the old one where every merge is taken at once |

## Related

- [F162](../../features/order-index-storage.md), the index's storage and its tiering.
- [F164](../../features/order-index-at-apply.md), whose merges run beside its commits.
- [O193](../optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), what an index's runs cost
  a page.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it.
