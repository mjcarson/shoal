# 435. A standalone start replayed the intent logs a crash left rotated, then removed them before they were compacted

## Symptom

A standalone node's table logs every write in its active intent log, and when the log fills it rotates: the log is
renamed `{shard}-inactive-{generation}` and a compaction job for that generation is queued, which merges its intents
into archives and removes it. A crash between a rotation and its compaction leaves the inactive log on disk with rows
that are in no archive.

The next start replayed every inactive log into memory, and then removed each one. Its rows were then in memory
alone: in no archive, since no job compacted them, and in no log, since the start had removed theirs. The start served
them, so they read back, but **at the following start, clean or not, every one of them was gone**: acknowledged
writes lost. Rows the replay stamped with the start's generation were also marked evictable by that generation's
compaction, which held none of them, so an eviction could lose them before any restart.

## Cause

`FileSystem::read_intents` (`shoal-core/src/server/tables/storage/fs.rs`) removed each replayed inactive log once
every log had been replayed, on the reading that a replayed log was done with. A replayed log is in memory, not on
disk: only its compaction puts its rows where a start finds them. The start then rotated its own active log as
generation one and compacted that alone, so a log left from before was never anyone's job. Every replayed intent was
also stamped with the start's one generation, whatever log it came from.

## Evidence

**Found by reading the source**, by the design review of M27's plan (2026-11-22), which asked what a standalone
start's replay leaves for the order index to rebuild from. **Reproduced before the fix**:
`a_replayed_inactive_log_survives_the_next_restart` kills a child server once it has acknowledged 64 rows, renames
its active log to `-inactive-5`, the disk a crash between a rotation and its compaction leaves, then starts a server
that reads every row back and exits cleanly, and starts another:

```text
thread 'a_replayed_inactive_log_survives_the_next_restart' panicked at shoal/tests/persistent_unsorted_table.rs:1253:5:
assertion `left == right` failed: rows replayed from an inactive log were lost at the next start
  left: 0
 right: 64
```

The first start read all 64; the second read none.

## The fix

A start replays each inactive log **at its own generation**, the active log at the generation after the last of them,
and hands every inactive log to the compactor as that generation's job, in order, ahead of the active log's, which its
forced rotation queues next. The compactor removes each log once its rows are archived, as it does every rotated
log's, and a crash before then finds it and replays it again. The table's generation continues from the active log's,
so a later rotation never takes the name of a log still waiting for its compaction.

## Alternatives rejected

- **Compacting the replayed logs before the start serves.** Correct, but it makes a start wait for a merge of
  every leftover log, and the compactor already orders its jobs: a log queued at the start is compacted before
  anything the start then writes.
- **Writing every replayed partition into the fresh active log.** It would duplicate the logs' bytes into another log
  and compact them twice.
- **Keeping one generation for every replayed log**, as before. A compaction of the oldest log would then mark
  evictable a partition whose newest intent is in a later log it has not merged.

## Invariants to uphold

- **An intent log is removed only by the compaction that archived its rows**, never by a start.
- **A replayed partition is stamped with the generation of the log its last intent came from**, so it is marked
  evictable only once that log is compacted.
- **A start's active log takes a generation past every inactive log's**, so names never collide and replay order is
  generation order.

## Still open

Nothing of this fix. The same start is where a declared order's index is reconciled with the rows replayed
([F164](../../features/order-index-at-apply.md)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_replayed_inactive_log_survives_the_next_restart` (`shoal/tests/persistent_unsorted_table.rs`) | Rows replayed from a log a crash left rotated are gone at the next start, 0 of 64 |
| `empty_rotated_intent_logs_are_deleted` (`shoal/tests/persistent_sorted_table.rs`) | A rotated log outlives its compaction, which the fix must still remove |

## Related

- [M27's plan](../../future-work/scans/whats-left-todo.md#finishing-m27), whose review found it.
- [Resolved #91](compaction-retry.md), the compactor's retry of a failed intent-log job, which a queued replayed log
  now rides too.
