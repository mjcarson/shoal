# 547. A write's log I/O waited until its shard's loop went idle

## Symptom

A Critical write on a standalone node was answered after every message its shard's loop held. One shard was
held while two thousand Standard gets queued behind it, and then a write was sent at Critical. The write was
handled at Critical, near the head of the queue, and committed, but its answer came back 2,000th of 2,001.
With twenty thousand gets, its log's completion was the 40,080th message of 40,080. A write naming no level,
sent ahead of the same burst, was answered last too.

Nothing was lost and nothing was acknowledged early. The defect was a latency: a write waited for its loop to
empty a queue it had nothing to do with.

## Cause

**A standalone write's log I/O is a task of the shard's executor, and the loop never let it run.**

- A write stages its record in its table's `StreamWriter`. When the loop flushes (`tables.flush()`), the
  writer spawns its DMA write with `glommio::spawn_local` (`tables/storage/fs/stream.rs`, `StreamWriter::write`).
  Each task that follows is spawned the same way: `write_helper`, then `start_sync`'s fdatasync, then its
  `ServerMsg::DataFlushed`. All of them run in the loop's own task queue.
- That queue is glommio's default: `Latency::NotImportant`, so while it is the only queue with work, its
  preempt timer is 100 ms.
- The shard's mesh is unbounded, and `next_message` takes the next held message without suspending. The
  loop's one yield, `glommio::yield_if_needed()` at the top of each turn
  ([item 284](a-burst-starves-its-replication.md)), gives way only when a latency-ring event or that
  timer fires.
- In a burst nothing else is active. So each step of a write's chain waits a whole timer: the write task's
  first poll, the submission of its I/O at a poll of the rings, the reaping of its completion, the sync's
  task, its submission and completion, `DataFlushed`, and the relay that writes the answer. A queue of a few
  thousand messages is handled in less than one timer, so the write was not even issued before the queue
  was empty.

Item 515 had already made the completion wait at System in the inbox, and a Critical message was already
taken first. Neither helps a completion that has not happened.

## Evidence

**Reproduced against the unfixed tree** at `e569b967`, by the row M40's review left ignored and a second row
written first:

```text
---- a_writes_answer_is_not_held_behind_the_burst_it_came_before stdout ----
the write sent ahead of the burst was answered 2000 of 2001
thread 'a_writes_answer_is_not_held_behind_the_burst_it_came_before' panicked at shoal/tests/levels.rs:692:5:
the write sent ahead of the burst was answered 2000 of 2001
---- a_critical_writes_answer_is_not_held_behind_the_standard_queue stdout ----
the Critical write was answered 2000 of 2001
thread 'a_critical_writes_answer_is_not_held_behind_the_standard_queue' panicked at shoal/tests/levels.rs:628:5:
the Critical write was answered 2000 of 2001
test result: FAILED. 0 passed; 2 failed; 0 ignored; 0 measured; 11 filtered out; finished in 3.31s
```

After the fix, in eleven runs at a budget of 250 µs and five at the default of 100 µs, the Critical write was
answered 0th of 2,001 every time. The write sent ahead of the burst was answered 262nd to 451st at 250 µs, and
190th to 301st at 100 µs. That is about as long as its fdatasync and a handful of budgets take beside the gets' answers.

## The fix

**The loop also yields once a budget has passed since its executor last polled its rings.** The turn's yield
is `glommio::yield_if_past(budget)` (the glommio fork's, which
[O224](../optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)
added for a scan's steps). Past the budget it asks for a preemption, which holds until the next poll, so the
executor polls its rings before any queue runs again. Within the budget it costs what `yield_if_needed` does
and a read of the clock. A loop that has just woken from waiting on its mesh has polled already, so a loop that
keeps up pays nothing more.

- **`storage.loop_poll_budget`** sets the budget: `100us` unless set (`DEFAULT_LOOP_POLL_BUDGET`), and `null`
  for the preempt timer alone, as before. A budget of nothing is refused by name at start, as
  `scans.poll_budget`'s is, since it would poll the rings between every two messages. The shard reads it once
  as it is built, as it reads `flush_interval`.
- **A message taken at Critical has its staged writes written out after it.** The loop's flush condition also
  holds for a message the inbox took at Critical, so a Critical write is never batched behind
  `flush_interval` (1 ms). A Critical message is rare by its grant, and a flush with nothing staged costs a
  length check a table.

The budget is the loop's, so it moves everything the loop hands work to: a write's log I/O, its connections'
relays, and its timers. A cluster node's loop takes it too.

**What it moved in a cluster.** The workspace run found it, by
`an_overloaded_group_sheds_rather_than_timing_out` (item 129). That row slows one group's followers to an append every
100 ms, then floods 8,000 writes through its leader and 8,000 through a follower at once.

- **Before:** at `null` the group committed about 3,100 of them in 2.8 s, and the leader's gate shed the rest from both
  paths.
- **After:** at the default budget it committed 8,300 to 13,600 in 4 to 6 s, since its links' sends and answers no
  longer wait a busy loop's 100 ms timer. Its sheds then came from its identity memory, not its gate: a write that
  waited until its group forgot identities minted after its own was refused by name and counted on the node that
  proposed it ([Resolved #180](first-write-past-identity-memory.md)).

Every write was still committed or refused by name. But one path's 8,000 could all commit while only the other's
were shed, so the row's claim that both paths shed failed, alone three times in three. So the row runs at
`null`, where both paths' bundles reach the gate as bursts, the arrival it was written for. A new row floods the
default and asserts what holds whatever the arrival: every write committed or shed, none `OutcomeUnknown`, and every
shed counted in the members' figures under its cause. The fixture's `loop_poll_budget` sets a node's budget.

### Performance

**On europa, as a guide to the default** (2026-12-29, in process). The runs used `shoal-workload` built
`--release` at the fix, two shards on cores 8 and 9, the client on cores 12 and 13, and storage on the
Optane. Europa's tmdb node and reef ran beside it, so nothing here is quoted as an A/B. There were eight
rounds an arm a budget, the budgets' order turned by round, and each run was a few seconds. Medians
[ranges]:


#### macro/get_resident
| figure | null | 100 µs | 250 µs | 500 µs |
|---|---|---|---|---|
| get p50 µs | 140 [127–159] | 134 [122–147] | 124 [121–172] | 125 [120–145] |
| get p99 µs | 755 [670–819] | 808 [276–921] | 670 [259–873] | 787 [266–867] |
| ops/s | 93,701 [86,911–96,919] | 97,349 [86,770–108,807] | 100,776 [83,572–111,547] | 98,611 [91,909–100,965] |

#### macro/grid/unsorted/r50/1024
| figure | null | 100 µs | 250 µs | 500 µs |
|---|---|---|---|---|
| read p50 µs | 156 [142–272] | 156 [149–169] | 157 [138–170] | 158 [141–242] |
| read p99 µs | 395 [382–544] | 412 [386–465] | 402 [356–446] | 398 [375–523] |
| write p50 µs | 871 [796–899] | 887 [832–907] | 870 [809–895] | 876 [821–914] |
| write p99 µs | 2,654 [1,914–3,134] | 2,542 [2,267–3,116] | 2,555 [2,384–3,219] | 2,631 [1,754–3,103] |
| ops/s | 48,957 [46,272–51,260] | 49,446 [46,876–50,216] | 49,590 [45,216–51,850] | 49,290 [47,218–51,874] |

#### macro/insert_unsorted
| figure | null | 100 µs | 250 µs | 500 µs |
|---|---|---|---|---|
| insert p50 µs | 31,181 [27,935–34,787] | 32,839 [27,909–36,818] | 30,619 [25,327–33,705] | 28,581 [26,944–32,264] |
| insert p99 µs | 83,342 [81,061–104,970] | 88,885 [78,286–116,011] | 86,929 [74,520–91,711] | 83,338 [72,264–93,757] |
| ops/s | 125,112 [112,946–137,468] | 119,128 [102,690–132,501] | 123,900 [116,975–139,210] | 133,080 [108,129–136,046] |


Every budget is within noise of null on every figure: each range overlaps null's. The shortest, 100 µs, is
the default.

**On the lab** (2026-12-29, hyperion: Zen1, `performance`, [the record](../../../../shoal-spike-scan/results/i547-ab/README.md)).
One znver1 build of `shoal-workload` at the fix's commit, `dde43714`, ran with three confs as its sides: `null` (the
timer alone, as before), `100us` and `250us`. Each run had two shards on cpus 2 and 4 and the client on 6 and 7, on
a wiped `/opt/shoal`, with the sides' order turned by round. There were eight rounds of four arms, and sixteen of
`get_resident`. Medians [ranges]; a difference is a result only where the ranges are apart:

| Arm, figure | `null` | `100us` | after / before | `250us` |
| --- | --- | --- | --- | --- |
| `insert_unsorted`, operations a second | 25,294 [20,290, 31,822] | **37,834 [33,024, 45,007]** | **1.496, apart** | 39,874 [27,442, 45,069] |
| `insert_unsorted`, insert p50 | 96.4 ms [79.6, 188.9] | **54.3 ms [46.0, 63.4]** | **0.564, apart** | |
| `insert_unsorted`, insert p99 | 605 ms [452, 706] | 487 ms [398, 618] | 0.805 | 491 ms [399, 556] |
| `grid/unsorted/r50/1024`, operations a second | 8,036 [7,827, 8,267] | 8,068 [7,778, 8,183] | 1.004 | 8,023 [7,846, 8,075] |
| `grid/unsorted/r50/1024`, read p99 | 406 µs [394, 437] | 419 µs [382, 504] | 1.033 | 402 µs [377, 536] |
| `grid/unsorted/r50/1024`, write p99 | 14.8 ms [13.4, 16.5] | 15.0 ms [14.6, 16.4] | 1.016 | 15.0 ms [14.2, 16.1] |
| `get_resident` (16 rounds), operations a second | 52,557 [48,668, 56,883] | 51,568 [44,219, 55,299] | 0.981 | 53,841 [46,402, 55,977] |
| `get_resident` (16 rounds), get p99 | 737 µs [478, 1,027] | 849 µs [525, 1,099] | 1.152 | 774 µs [520, 954] |
| `cluster/overhead/nodes/1`, operations a second | 5,780 [5,717, 5,813] | 5,749 [5,724, 5,817] | 0.995 | 5,747 [5,681, 5,792] |
| `cluster/overhead/nodes/1`, write p99 | 17.3 ms [17.0, 19.7] | 17.4 ms [17.1, 19.7] | 1.004 | 18.7 ms [17.4, 20.0] |

**Saturated inserts gain half again**, the one result: a burst of inserts never drains its queue, so without the
budget each write's log I/O waited the loop's 100 ms timer a step, and the client's window of writes waited with
it. Nothing else is apart. A resident get's p99 at `100us` was higher than `null`'s in 13 of 16 paired rounds, by 2 µs
to 418, its ranges within. That is no result by the rule, but it is filed as
[O256](../optimizations.md#o256-a-resident-gets-p99-at-the-loops-100-µs-poll-budget-higher-in-13-of-16-paired-rounds-on-a-zen1).

## Alternatives rejected

- **The log's I/O in a task queue of its own, above the loop's**, which item 547's filing suggested. Spawning
  into a queue never preempts the running task: glommio runs another queue only when the running one yields
  or its timer fires, and a completion is reaped only at a poll of the rings. The loop has to poll its rings
  either way, and once it does, a queue of its own adds nothing the loop's own queue lacks.
- **A yield only after a flush spawned log I/O.** One yield submits the write. Its completion, the sync's task,
  the sync's completion and the relay each need another poll, so the loop has to keep polling until the
  chain is through.
- **The budget only while the log has I/O in flight**, a count kept a thread. Asked of the user, who chose the
  loop's budget. It costs nothing in a burst of reads, but the answer's relay is woken after the last of the
  log's I/O and would wait for the timer again unless more state kept the budget on after a release. A burst's
  Standard answers and timers would still wait on the 100 ms timer.
- **A shorter preempt timer for the executor**, or a goal for the loop's queue. Either would preempt every queue
  as often, the merge's and the scan's included, which O192 measured costing a saturated shard 5.6% of its
  inserts at 100 µs. The budget is asked only by the loop, only past its own poll.

## Invariants to uphold

- **The loop's turn polls its rings past `storage.loop_poll_budget`.** Never leave a busy loop's yield to the
  preempt timer alone: its queue's timer is 100 ms, and everything it spawned waits that long a step.
- **A budget of nothing is refused**, never taken as polling after every message.
- **The drain check and `flush_interval` stay.** The Critical flush is one more reason to flush, never the
  only one.

## Still open

- A resident get's p99 at the default budget was higher than the timer alone's in 13 of 16 paired rounds on a Zen1,
  its ranges within ([O256](../optimizations.md#o256-a-resident-gets-p99-at-the-loops-100-µs-poll-budget-higher-in-13-of-16-paired-rounds-on-a-zen1)).
- A Critical get beside Standard saturation still waits for O253's two waits: its frame's readiness, reaped only
  at a poll, and its woken queue's turn behind the busy queue's next poll
  ([O253](../optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)). The budget
  bounds the first at 100 µs past the loop's last poll; neither is this item's.
- At the default budget an overloaded group sheds by its identity memory before its gate, and which path's writes are
  shed is the order they arrive in. Both are definite and counted, and neither is new, but the gate's quarter of its
  budget no longer decides most sheds in the fixture's flood.
- No row measures a cluster node's write behind a held burst. Its WAL's writer and its groups' tasks are spawned
  on the loop's executor too, and are polled within the budget now.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `levels::a_critical_writes_answer_is_not_held_behind_the_standard_queue` (no longer ignored) | The Critical write is answered 2,000th of 2,001 |
| `levels::a_writes_answer_is_not_held_behind_the_burst_it_came_before` | A write sent ahead of the burst is answered 2,000th of 2,001 |
| `cluster_fixture::an_overloaded_group_answers_every_write_by_name_at_the_loops_budget` | Nothing of this fix's own: it holds the default budget's flood to answering every write committed or shed, and to every shed counted under its cause, which item 129's row, at `null` since, no longer asserted there |
| `conf::tests::a_loop_poll_budget_is_read_and_zero_refused` (`shoal-core`) | The budget is not read, `null` is not taken as the timer alone, its default is not 100 µs, or a budget of nothing is taken |

## Related

- [Resolved #36](staged-tail-deadline.md): a staged write written out on a busy queue after `flush_interval`,
  whose write then waited for this item's yield
- [Resolved #284](a-burst-starves-its-replication.md): the yield between two messages, at the timer alone
- [Resolved #515](waits-raised-to-their-waiters.md): the log's completions waiting at System
- [O224](../optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short):
  `yield_if_past`, a scan step's own clock
- [F174](../../features/latency-levels-in-the-shard.md): a shard's loop and its tasks by level
- [Resolved #129](overload-sheds.md) and [Resolved #180](first-write-past-identity-memory.md): the gate and the identity
  memory whose sheds the budget moved between, in item 129's row
