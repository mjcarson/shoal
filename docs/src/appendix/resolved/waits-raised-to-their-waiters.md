# 513, 514, 515, 546. A read's answer waits at the highest level waiting on it, and the log's completions at System

## Symptom

Found by M40's review (2026-12-27), reading [F174](../../features/latency-levels-in-the-shard.md)'s placements, and
546 by the first fix's own row.

- **513.** A replicated apply that waits on a partition read a Bulk get asked for waits behind the Bulk backlog. With
  a shard kept busy at Standard and three hundred Bulk gets queued, an update's apply went on three seconds after its
  read landed, and every write behind it in its group with it.
- **514.** A Critical or Standard get parked on a Bulk get's in-flight read is answered at Bulk, behind the same
  backlog: three seconds for a Critical get. F174 listed it as a limitation.
- **515.** On a standalone node a write's `DataFlushed`, which its answer waits on, and a cluster's `WalSealed` waited
  at Standard, the default of a message no request names, behind every Standard request queued before them.
- **546.** A Bulk get of a cold partition on a shard over its memory budget was never answered: the shard read the
  partition, evicted it, and read it again, for good.

## Cause

**A read's answer was placed at the level of the request that asked for it, whatever waited on it after.**

- A partition's answer (`ServerMsg::Partition`, `PartitionLoadFailed`) carried the asking request's `LatencyLevel`,
  and waited at it. A Critical get that parked on a Bulk get's read (`sorted.rs`, `unsorted.rs`: "queue behind that
  load rather than requesting it again") waited for an answer queued at Bulk (514).
- A replicated apply's read, or a read an apply parked on, was answered at its asker's level too, though the apply
  waits at System (513).
- Everything `ServerMsg::placement` did not name waited at Standard, the log's completions among them (515).
- **546.** A landed read replays the queries it released through the inbox, each at its level, then sends a
  `MarkEvictable` that lists its partition once they are done. The marking waited at Standard and a Bulk get's replay at
  Bulk, so the marking was taken first. A shard over its budget evicts what is listed between messages: the partition
  went before the get replayed, and the replay asked for the read again.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in):

```text
thread 'an_apply_parked_on_a_bulk_read_is_answered_at_system' panicked at shoal/tests/levels.rs:732:5:
the apply waited 3.083710004s behind the Bulk backlog
thread 'a_critical_get_parked_on_a_bulk_read_is_answered_at_critical' panicked at shoal/tests/levels.rs:598:5:
the Critical get waited 3.034372466s behind the Bulk backlog
test the_logs_completions_wait_at_system ... FAILED
  left: "At(Standard)"
 right: "At(System)"
thread 'a_bulk_get_of_a_cold_partition_is_answered_over_the_memory_budget' panicked at shoal/tests/levels.rs:639:9:
the Bulk get was never answered over the memory budget
```

546 was found when 514's first fix hung the levels suite, and was then reproduced on the tree before any of this.

## The fix

- **`LoadLevel`** (`shard/inbox.rs`) is a read's level, shared between the table that waits on the read and the
  loader's task that sends its answer: the level whose task queue the read runs in, the asker's, which never changes,
  and the level its answer waits at, which only rises. A query or a write that parks on a read raises it to its own
  level (`raise_load`); an apply's read, or one an apply parks on, is answered at System (`LoadLevel::apply`).
- **An answer already held in the inbox is moved up.** A rise is noted on the shard's thread (`take_raised`), and the
  loop calls `LeveledInbox::raise` before it takes its next message, which moves each held answer whose level rose
  into its new level's queue, in the order the messages came.
- **The log's completions wait at System:** `DataFlushed`, `WalSealed`, `SegmentCompacted` and
  `CheckpointWritten`, whose handlers each record a fact.
- **A landed read's marking follows every query it released** (546): `MarkEvictable` carries `behind`, the lowest
  level of the released queries and Standard at least (`messages::released_behind`, emitted by the derive), and is a
  fence at it. The compactor's marking keeps Standard.

## Alternatives rejected

- **Raise the read's I/O priority too.** Its SQE is in flight at the asker's priority, and glommio has no way to
  change it. The read is already issued; what waited was its answer.
- **Place every answer at System.** An answer replays its queries at once, so a Bulk get's answer at System would put
  Bulk's replay ahead of every Critical request.
- **Requeue a raised answer only when it is taken.** It would be taken at its old level's turn, which is the wait this
  removes.

## Invariants to uphold

- **A read's answer waits at the highest level of anything waiting on it**, and only rises.
- **The read keeps the task queue and the I/O priority of the request that asked for it.**
- **A held message moved up keeps its place among its new level's messages by when it came.**
- **A landed read's marking is taken after every query it released replays**, so no partition is evicted under them.
- **The log's completions wait at System.**

## Still open

- A Critical get parked on a Bulk read still waits for the read's own I/O at Bulk's priority
  ([F176](../../features/latency-levels-io-priority.md)).
- ~~A Critical write's answer on a standalone node still comes last behind a held queue of Standard gets: its log's
  write is a task the loop runs only once it suspends, filed as item 547. Its row,
  `levels::a_critical_writes_answer_is_not_held_behind_the_standard_queue`, is ignored until then.~~ Fixed by
  [Resolved #547](log-io-held-by-a-burst.md): the loop polls its rings within `storage.loop_poll_budget`, and the
  row runs.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `levels::an_apply_parked_on_a_bulk_read_is_answered_at_system` | the apply waits seconds behind the Bulk backlog |
| `levels::a_critical_get_parked_on_a_bulk_read_is_answered_at_critical` | the Critical get waits seconds behind the Bulk backlog |
| `levels::the_logs_completions_wait_at_system` | a completion of the log waits at Standard |
| `levels::a_bulk_get_of_a_cold_partition_is_answered_over_the_memory_budget` | the Bulk get is never answered, its partition evicted before it replays |
| `inbox::tests::a_raised_message_moves_up_in_the_order_it_came` | a held answer whose level rose is taken at its old level |
| `inbox::tests::a_message_never_moves_down_or_sideways` | a held message moves to a level no higher than its own |
| `inbox::tests::a_reads_answer_level_only_rises` | a read's answer level falls, or an apply's read is not answered at System |
| `inbox::tests::a_fence_at_the_lowest_level_before_it_follows_all_of_them` | a marking is taken ahead of a Bulk query it released |

## Related

- [F174](../../features/latency-levels-in-the-shard.md), the inbox and its placements, whose limitation 514 was.
- [Resolved #504](apply-reads-left-unlisted.md), the marking a landed read sends.
- [Resolved #121](resident-copy-collision.md), which made a query park behind a read already asked for.
