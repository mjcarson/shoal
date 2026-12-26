# F117. A scan class on every table shard

Every table shard now has a **scan queue**, below its high and medium queues: 100 shares and a
100 µs latency goal, the object store's background queue's shape. A scan's page reads there, in
**steps** of 64 KiB of work that offer the core up between them, so a get's partition read, which
runs in the medium queue, never queues behind a scan's. And the shard's loop has a **second inbox**:
steps a background read takes on the loop itself, run only while no message waits in the main
inbox, or one ahead of a waiting message once a bound is due, so a shard that is never idle cannot
starve a scan for ever. Its first use is a scan page's capture: admitted on the loop as before,
then captured from the second inbox, where its copy is checked again and everything the page
reports is read. A driver's page, an operator's and every other kind of work run exactly as they
did, until M23's seventh step: since [F129](drivers-on-the-rebuilt-walk.md) a driver's page is planned, its steps
yielding in the medium queue and its encodes taken from the loop's main inbox.

## Context

This is [W1](../future-work/scans/prerequisites.md#a-scan-class-on-every-table-shard)'s scan class
row, one of the four the scans plan's M23 begins with, built before M23 for scan pages alone by the
user's decision of 2026-10-29.

A table shard had two queues of its own: high, 1,000 shares and a 500 µs goal, for listeners and
connections; medium, 500 shares and a 100 ms goal, for the compactor, the loader, the sweeper,
**every get's partition read**, and a walk page's reads. The loop runs in glommio's default queue,
1,000 shares and no goal. Nothing in table code yielded inside a computation, and glommio gives a
queue's core up at a yield only once a preemption is due, which only a queue with a goal makes
come ([S13](../object-storage/isolation.md#shared-executors-or-dedicated-ones)). So a scan built on
the walk as it stood would compete as an equal with the reads a get waits on, and its merge would
hold the core for a page at a time. [X9](../object-storage/table-latency.md) measured what holds a
table's tail: steps of 64 KiB under a 100 µs goal kept the reference cell's p99 under its line at
100 MiB/s, and a step of a whole mebibyte moved it 2.0 to 3.8 times.

And a page's capture, synchronous on the loop, ran as soon as its message did, ahead of every
message queued behind it: a capture of a large resident keyword partition held the loop for 4.7 ms
on the lab ([F87](tablet-walk.md#limitations)).

## What it does

### The queue

`Shard::new` (`shoal-core/src/server/shard.rs`) makes `ScanPriority:{shard}`,
`Shares::Static(100)` and `Latency::Matters(100 µs)`, beside the other two. When the shard is busy
the queue gets about a twenty-sixth of its core; when it is idle, all of it. A scan page's reads,
`PendingWalk::finish` (`shoal-core/src/server/tables/walk.rs`), are spawned there; a driver's stay
in the medium queue.

### Steps

`Steps` (`shoal-core/src/server/steps.rs`) counts the bytes a piece of work handled and calls
`glommio::yield_if_needed` once `STEP`, 64 KiB, is done since the last yield; every handling counts
at least 256 bytes, so a run of empty partitions ends a step too. `finish` takes one and counts every
partition it handles by the bytes it took, captured and read, never the rows it kept. A scan page's
are ~~`Steps::yielding()`~~ `Steps::scan(scans.poll_budget)` since
[O224](../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short);
a driver's are `Steps::unyielding()`, which count nothing, so a driver's page is scheduled exactly as
before.

Since O224 a scan's step also ends its poll by its own clock: once its shard's last io poll is
`scans.poll_budget` (40 µs) past, it asks for a preemption that lasts until the next io poll
(`glommio::yield_if_past`, in the fork), so the shard polls its rings before any queue runs again.
A get's arrival on a Shoal connection is a `PollAdd` on glommio's main ring, which only such a poll
reaps and which never makes a preemption due, so at the timer alone a scan's poll ran to its first
step past 100 µs with the get waiting ([item 471](../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)).
An offer, which follows each row a filter or a fold holds, reads the clock once in sixteen
(`OFFERS_A_CLOCK`), since a row may cost less than a read of the clock. A driver's planned page in
the medium queue keeps `Steps::yielding()`, its queue's timer alone.

Since [O223](../appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)
a client page that cuts a partition inside its archived records takes a step between its cut and its look
(`Steps::between` in `split_archived`), which reads the clock every time, unlike an offer. The cut validates the
window's last record and the look counts a record's live rows, about 64 and 45 µs on europa with no await between
them, so at the timer alone or a budget read only at 64 KiB the two shared a poll past 100 µs; past the budget the
poll now ends after the cut. A chunk's serialize gets no such step: the row loop's step that crosses 64 KiB falls on
the row that fills a chunk, so the clock is read just before every chunk already.

### The second inbox

`IdleSteps` (`shoal-core/src/server/shard/idle.rs`) is a plain queue on the shard, since only the
loop fills or drains it. At the top of the loop, after the yield item 284 added, the loop runs the
queue's steps while no message waits in the main inbox:

- **The common case costs one length check a message**: the queue's own length is read before the
  main inbox's, whose `is_empty` takes the channel's lock.
- **A step runs ahead of a waiting message only once one is due**: no sooner than 10 ms after the
  last such step, nor than fifty times that step's hold, so forced steps take at most a fiftieth of
  a loop that is never idle. One forced step, then the message it ran ahead of.
- **A shard that is stopping refuses what waits** (`Unavailable`), never capturing a page.
- **Since [F174](latency-levels-in-the-shard.md) the main inbox is two places**: the channel, and the inbox by level
  the loop drains it into. A step waits while either holds a message, and is due ahead of a message of any level.

### A scan page captured from it

A scan page is admitted on the loop as every page is - its table, bounds, host, copy and class's
count checked, so it is refused early by name - and then queued in the second inbox, counted
against the scan class from that moment. Its capture step checks the tablet is still hosted here
and the copy again (`walk_copy`: starting, down, installing, quarantined, behind `at_least`), and
only then captures, with nothing awaited between the copy check, the resident capture and the
archive's view. The page's group, installs, boundary and leadership are all read at the capture, so
a walk raising its floor to the page's boundary never steps back past what the copy held when it
was read, and the end check against an install begun under the page holds as it did. The answer
says how long the page waited for its capture (`WalkAnswer::queued_us`, left out at zero, which a
driver's page always is); the bench keeps it by member ([F115](bench-scans.md)).

## Design choices

**A queue of its own, never the medium one.** The medium queue carries every get's partition read;
a scan there would be an equal of the reads a get waits on.

**A 100 µs goal, the object background queue's.** It is the shape X9 measured. A goal is what
makes a yield real, and it is also what has the executor poll its I/O often while a scan is
runnable: disk completions are noticed only when a preemption is due (glommio's `run_task_queues`),
since disk reads go on the poll or the main ring and only a socket's receive goes on the latency
ring. A queue with no goal and an unconditional yield would keep other queues fed but could leave a
get's completed read unnoticed for up to 100 ms behind a busy step. The cost is named below.

**Steps by bytes handled.** A step's time is its work's, and its work is the bytes it read and
merged; a filter that keeps little still yields as often as one that keeps much, which is W5's rule.

**The second inbox is a queue on the shard, not a channel.** Only the loop fills it, so nothing has
to wake it, and no receive is raced against another (`shoal-channel/tests/no_raced_receives.rs`):
the loop takes a step at its top, before its one receive.

**A bound on starving a scan, scaled by its steps' holds.** W5 runs a page's steps only when the
loop has nothing else to do; a loop that always has something would starve a scan for good. A fixed
10 ms bound alone would let a 5 ms capture take half of a busy loop, so the bound scales with the
last forced step's hold.

**The capture checked again where it runs.** The copy can begin an install, be quarantined, or move
off the executor between admission and capture; checking at admission alone would capture from a
copy the page no longer may read, and reporting admission's boundary would let a floor step back.

**Drivers untouched.** By the user's decision of 2026-10-29: the drivers move onto the rebuilt walk
at M23, with their own figures measured then.

## Alternatives rejected

**Moving a scan page's reads off the shard.** The rows belong to the shard; another executor would
need its files and resident partitions, or their bytes hopped across
([W7](../future-work/scans/isolation.md#alternatives-rejected)).

**A second channel raced against the main inbox.** It would need a kept receiver on every message's
path, and a wake the loop has no need of: everything that queues a step runs on the loop already.

**Capturing a scan page at admission, as a driver's is.** Its capture would run ahead of every
message queued behind it, which is the hold this row removes for a scan.

**Splitting the capture into steps now.** Encoding resident partitions 64 KiB at a time, each step
with a fresh lookup, is W5's step 4 and M23's, with its three facts and their tests; done here it
would rebuild the walk ahead of X16's baseline and X17's measurements.

## Limitations

- **The capture is still whole.** A scan page's capture runs as one step from the second inbox: it
  waits for an idle loop, but once it runs it holds the loop as the walk's capture always did, up
  to milliseconds for a large resident partition. M23's plan and encode steps are what bound it.
- **A forced step can run ahead of a waiting message**, at most a fiftieth of a busy loop, by design.
- **A runnable scan task shortens every queue's slice.** While the scan queue has a task, glommio's
  preempt timer is its 100 µs where the high queue's 500 µs set it before, so every queue is
  preempted, and the executor polls its I/O, five times as often. X16's side with this row measures
  it beside a scan; X17 owns the switch between this, a longer goal and none.
- **A step's first stretch runs under the timer its last poll armed.** glommio arms the preempt
  timer at an I/O poll for the queues active then, so work that starts just after a poll made while
  no queue with a goal was active runs under that poll's timer, 100 ms, until it fires once. A scan's
  reads park on I/O often enough that this is a page's first stretch at most~~, and a socket's receive
  preempts it regardless~~: a Shoal connection's read waits on a `PollAdd` on the main ring, which
  preempts nothing (item 471); `a_scan_step_yields_to_the_foreground` measures past it. Since O224 a
  scan's step ends that stretch at its poll budget too, which is judged from the last io poll, not
  the timer it armed.
- **Only a scan's page uses any of this.** Compaction, a backup's copy and the drivers' pages run as
  they did (the drivers' pages, since [F129](drivers-on-the-rebuilt-walk.md), in steps that yield in the medium queue, never in
  the scan queue or its second inbox) ([W1](../future-work/scans/prerequisites.md#a-scan-class-on-every-table-shard) lists them
  as what else gains).
- **Index pages a page's view reads are read before its steps**, in the read task, unstepped.

## Invariants to uphold

- **A scan's reads never run in the medium queue**, which carries every get's partition read.
- **Every partition a scan page handles is counted into its steps by the bytes it took**, and a step
  is never more than 64 KiB of work between two offers of the core.
- **Only the loop fills or drains the second inbox, and a step never awaits**; it spawns with
  `spawn_local_into`, which only schedules (item 242).
- **A scan page's copy, group, installs, boundary and leadership are read at its capture**, with
  nothing awaited between them and the capture, never carried from its admission.
- **A scan page waiting for its capture counts against the scan class**, so the queue is bounded by
  `scans.pages_in_flight` a shard, at the page's latency level since [F178](latency-levels-places-and-budget.md).
- **An empty second inbox costs one length check a message.**
- **A capture step takes its page's next tablets ahead of their walks only within an encode step's
  bound** ([O174](../appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)):
  no tablet once the step has held its loop 50 µs, none its table's counts call large, at most sixteen.
  Such a tablet's copy is still read at its capture, and its walk reads it, on its own message in the
  main inbox, only while that copy is the one the walk's admission finds (its group, its installs, an
  applied index no lower); anything else lets it go and the walk waits here for a capture of its own.
- **A tablet taken ahead never outlives its page**: its page's end, its shard's stop and its page passing
  it each let it go.
- **A capture step encodes its small tablets' planned partitions only within the same bound**
  ([O205](../appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)):
  one encode step's room summed over the step, its copy's deadline never past the step's 50 µs, every
  partition whole or left, and the first tablet left short ends it. What it encodes of a tablet taken ahead is
  drawn for at the step and let go with the tablet.

## Performance

On the query path: one length check of an empty queue at the top of every loop iteration. No
other path a query takes changed. Beside a scan, the scan queue's share of a busy core, the 100 µs
preempt timer while it is runnable, and a capture that waits for an idle loop: what those cost and
buy the foreground is measured on the lab beside the walk as it stood, with the other rows, in X16's
window ([the plan's lab window](../future-work/scans/spikes.md#x16-the-walk-beside-the-foreground)).
~~No figure is claimed here before it.~~

**On the lab** ([X16](../future-work/scans/walk-beside-the-foreground.md), 2026-10-29, four rounds a side): the empty second inbox cost the query path
nothing measurable, the cell alone being the same on both sides. A scan page's hold on its loop was
the same as the walk's as it stood, 0.1 ms at p99, since its capture is still whole; a page waited
0.02 ms at p99 for an idle loop beside an archived table's scan and 0.1 ms beside a resident one's.
The scan queue's price: a resident sorted table scanned alone at 44,200 partitions a second against
the walk's 52,600, its pages' reads 12.7 ms at p99 against 9.2, the one difference of the window
whose ranges are disjoint. Beside the cell, neither the read nor the insert tail moved from the
walk's.

**A poll's budget** ([O224](../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short), 2026-12-22,
[the record](../../../shoal-spike-scan/results/o224/README.md)). A scan's step ends its poll once its shard's last io
poll is `scans.poll_budget` (40 µs) past, where it had run to its first step after the 100 µs timer. In `page_holds`
on europa a walk page's merge polls past 100 µs fell from 1,302 a run to none, and a client page's long polls with a
get across their end from 705 to 173, while every get's p99 beside client pages rose from 70 to 96 µs, inside W7's read
clause. On the lab, twelve rounds at the timer alone, 40 and 20 µs: a Zen1 member's task polls past 100 µs scanning
Big alone fell from 5,740 a 10,000 to 770, and Big's whole scan beside the cell took 26.55 s on both sides, Big alone
151,700 partitions a second against 150,600, the cell's read p99 beside it 2.877 ms against 3.04, every range
overlapping.

**A step between a page's cut and its look** ([O223](../appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll),
2026-12-22, [the record](../../../shoal-spike-scan/results/o223/README.md)). In `page_holds` on europa, eight runs
alternating a build before it and one with it, both at 40 µs: a client page's merge polls past 100 µs fell from 302 a
run to none, the longest from 147 to 83 µs, and its long polls with a get across their end from 223 to 1 or 2, every
one a task's chunk alone
([O244](../appendix/optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)).
Every get's p99 beside the pages rose from 87.5 to 94.5 µs, inside W7's read clause, and the pages and a page's cost
on its shard's cpu did not move.

## Tests

| Test | Proves |
| --- | --- |
| `a_scan_step_yields_to_the_foreground` (`shoal-core/src/server/steps.rs`) | Work in steps in a queue of 100 shares at a 100 µs goal leaves a foreground task waiting for a step, never for the work left |
| `a_step_is_offered_up_every_64_kib` (same) | A step offers its core up every 64 KiB and every few hundred empty handlings; a driver's steps never do |
| `a_step_between_parts_reads_its_clock` (same) | A step between two parts ends its poll past a scan's budget at one call, where one offer and steps at the queue's timer alone go on (O223) |
| `a_pages_cut_and_its_look_take_two_polls` (`shoal/tests/scan_encodes.rs`) | A client page that cuts a partition inside its records ends the poll its cut held past the budget before its look: no merge poll a stretched cut held holds a look too (O223) |
| `an_idle_step_runs_ahead_of_a_queued_message_only_when_due` (`shoal-core/src/server/shard/idle.rs`) | A forced step waits 10 ms and fifty holds after the last; an unforced step moves nothing |
| `queued_captures_drain_with_no_other_message` (`shoal/tests/scan_admission.rs`) | Eight scan pages queued together in a shard's second inbox are all captured with no other message to wake the loop |
| `a_scan_page_reports_the_boundary_of_its_capture` (`shoal/tests/cluster_fixture.rs`) | A scan page held in node zero's second inbox while writes land reports a boundary at or past the copy's applied index when it was let go, hands out the rows written while it waited, and says it waited |
| `every_kind_of_table_walks_in_key_order_as_a_scan` and four more (`shoal/tests/tablet_walk.rs`) | Every in-process walk test of F87, again with every page asked as a scan's: the contract kept with the capture deferred and the reads stepped |

The fixture's `HOLD_IDLE on|off|status` holds every shard's second inbox in a child and counts the
scan pages waiting for their capture (`faults::hold_idle_steps`, `faults::captures_waiting`).

## Related

[W7](../future-work/scans/isolation.md#cpu) and [W5](../future-work/scans/tablet-reader.md) for the
design; [X9](../object-storage/table-latency.md) for the evidence; [F116](scan-admission.md) for the
class a page is asked in; [F87](tablet-walk.md) for the walk.
