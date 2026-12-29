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

**On the lab**: the A/B at the fix's commit is taken after it, and its figures are added here.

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

- A Critical get beside Standard saturation still waits for O253's two waits: its frame's readiness, reaped only
  at a poll, and its woken queue's turn behind the busy queue's next poll
  ([O253](../optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)). The budget
  bounds the first at 100 µs past the loop's last poll; neither is this item's.
- No row measures a cluster node's write behind a held burst. Its WAL's writer and its groups' tasks are spawned
  on the loop's executor too, and are polled within the budget now.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `levels::a_critical_writes_answer_is_not_held_behind_the_standard_queue` (no longer ignored) | The Critical write is answered 2,000th of 2,001 |
| `levels::a_writes_answer_is_not_held_behind_the_burst_it_came_before` | A write sent ahead of the burst is answered 2,000th of 2,001 |
| `conf::tests::a_loop_poll_budget_is_read_and_zero_refused` (`shoal-core`) | The budget is not read, `null` is not taken as the timer alone, its default is not 100 µs, or a budget of nothing is taken |

## Related

- [Resolved #36](staged-tail-deadline.md): a staged write written out on a busy queue after `flush_interval`,
  whose write then waited for this item's yield
- [Resolved #284](a-burst-starves-its-replication.md): the yield between two messages, at the timer alone
- [Resolved #515](waits-raised-to-their-waiters.md): the log's completions waiting at System
- [O224](../optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short):
  `yield_if_past`, a scan step's own clock
- [F174](../../features/latency-levels-in-the-shard.md): a shard's loop and its tasks by level
