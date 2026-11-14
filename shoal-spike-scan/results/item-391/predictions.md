# Item 391's diagnostic: predictions, written before the rounds

Written 2026-11-13, before any round of the diagnostic (`PACE_ONLY=1 m24-exit-lab.sh` with the items
below); a `QUICK` pass proves the arms run and is no measurement. The node, the driver, the hosts and
the data are [the share's sweep](../../../docs/src/future-work/scans/link-pace.md#the-sweep)'s:

- `m24-node` on titan, five shards on cpus 1 to 4 and 6, its NIC's interrupts on cpu 5;
- `m24-exit` on europa;
- a million resident tagged rows, the cell at sixteen in flight.

Every arm is the cell beside a scan in rows at the default share, 25% of titan's gigabit, on a node
made fresh and loaded, each moved by one thing. The control is the cell alone.

The sweep found the cell's read p99 at 2.07 times beside that scan, about 0.4 ms over its own, raised
the same every second while its median does not move. The shards are 11% busy, and another client's
cell rises the same. Paced scans pass 100 µs in three times the share of their steps the unpaced scan
does, and about 9% of those long steps took page faults, where the unpaced scan's took none.

The sampler now reads each node thread's schedstat too, so a shard kept off its cpu by another thread
is seen as its run delay.

## The arms

| Tag | Moved by | The cause it tests |
| --- | --- | --- |
| `p25` | nothing | The sweep's own arm again, the reference |
| `purge25` | `MIMALLOC_PURGE_DELAY=-1`, the allocator never returning memory | A slow scan's buffers given back between its pages and faulted in again, which the unpaced scan, reusing them within the 100 ms delay, never meets |
| `iowq25` | `resources.io_worker_cpus: spare`, io_uring's workers on cpus 5 and 7 | A shard kept off its cpu by its own io_uring workers, which run on it by default (F139) and appeared beside paced scans alone |
| `bigpage25` | pages of 10,000 rows and 4 MiB of answer, against 1,000 and 1 MiB | A page's fixed costs: its admission, plan, capture and draws, a fifth as many a second |
| `ctl` | no scan | The control |

## Predictions

1. **`p25` repeats the sweep's**: read p99 1.95 to 2.20 times, insert p99 1.10 to 1.30, the read
   median within 15 µs of the control's.
2. **`purge25` takes off part of the floor and not all**: read p99 1.4 to 1.8 times, its long steps
   back to the unpaced scan's 30 to 40 in 10,000 and none faulted. Why part: only a tenth of the long
   steps faulted, but a purge also shoots down every thread's TLB, which costs the cell's own reads
   beside the scan's.
3. **`iowq25` moves the read p99 little**, within 0.1 of `p25`, and the shards' run delay falls,
   since the workers ran at about 2% of a cpu beside paced scans. Its insert p99 may rise, since a
   sync sent from two cpus goes through two of the 970 EVO's queues (O147's A/B, O171).
4. **`bigpage25` moves the read p99 little**, within 0.15 of `p25`: a page's fixed costs are a
   capture of about 55 µs a page, and at a fifth of the pages a second that is 3 ms a second of
   loop time less, across five shards.
5. **The shards' run delay is under 1 ms a second in every arm**, the control's included: the node's
   threads are the only work on their cpus but for the sampler's cpu 7 and the NIC's cpu 5.

6. **The node's own wait shows the rise.** Since the quick pass, `m24-node` also writes each
   shard's query counters (`ReadVerb::Queries`): how long every get and insert waited on the node,
   from its frame's arrival to its answer's write. Beside `p25` the node's get p99 rises by 0.25 to
   0.4 ms over its before, most of what the cell sees at the client, since another client's cell
   rose as much and the link is a quarter used.

Amended after the quick pass, before any round: the quick pass (ten-second windows, no measurement)
had `purge25`, `iowq25` and `bigpage25` each at 0.86 to 0.88 ms beside `p25`'s 0.90, against 0.40
for the control, so predictions 2 to 4 already look wrong in kind. Prediction 6 and the node's
counters were added for that reason.

## What would surprise

- **None of the three moving the read p99 by more than 0.15**: then the floor is the scan's steps
  themselves, beside the cell's own work on the same shards, and the next arm is a scan whose steps
  run on cpus the cell's reads do not, which needs a node built for it.
- **`purge25` curing the floor whole**: then item 391 is item 353's purge again, at a slower scan's
  pace, and its cure is the allocator's, not the scan's.
- **The shards' run delay in milliseconds a second beside a paced scan**: then something does keep
  them off their cpus, and the run delay names which thread did.

## The rounds' result, and the next test's predictions (2026-11-13, before any fq round)

Rounds 1 and 2 ran clean; rounds 3 and 4 were disturbed by an unpinned sampler of mine on titan and are
set apart ([diag/disturbed](diag/disturbed/README.md)). Against the predictions:

- 1 held: `p25` 1.97 times on the read p99, 1.35 on the insert.
- 2 to 4 were wrong in kind. Each arm left the read p99 where `p25` had it: `purge25` 2.08, `iowq25` 2.53 from a
  lower before (906 µs during against `p25`'s 938), `bigpage25` 2.07.
- 5 was wrong for the control too: the shards waited 51 ms a second to run in every arm, on their own io_uring
  workers, and 2.7 with the workers on spare cpus, which moved the cell's read tail not at all.
- 6 was wrong, and is the finding. The node's own get p99 rose 0.27 to 0.31 ms while the client's rose 0.47 to
  0.94. A ping from hyperion, answered in titan's kernel, rose 0.15 to 0.70 ms at p99 beside every scan arm and
  not beside the control.

So the wait is in titan's network path, at a quarter of the link. titan's NIC queue took bursts of the paced
scan of up to 65 KB, about half a millisecond of the gigabit, which a packet behind them in the ring waits out.

**The next test**: the same 25% arm with titan's root qdisc `fq` in place of `fq_codel`, which paces each flow
itself and hands the NIC a flow's quantum at a time, and the cell alone under `fq`.

7. **Under `fq` the ping's p99 beside a 25% scan is under 0.25 ms**, and the cell's read p99 rises at most
   0.15 ms, holding W7's budget or within 0.05 ms of it. The NIC queue's bytes in flight stay under 10 KB.
8. **The insert p99 holds too**, within 1.15 times.
9. **The cell alone under `fq` is the cell alone under `fq_codel`**, its read p99 within 30 µs.

If 7 is wrong, the burst is not the qdisc's to shape and the wait is titan's NAPI or its NIC's own, and the
next test is a lower BQL limit.

## The fq quick pass, and the bulk flow's predictions (2026-11-13, before any bulk round)

The fq test's quick pass (ten-second windows, no measurement) had prediction 7 wrong already: under `fq` the
ping's p99 beside a 25% scan still rose 0.15 to 0.68 ms and the cell's read p99 0.45 to 0.89, the cell alone
under `fq` flat. Ethernet flow control is off on both titan's and europa's NICs (`ethtool -a`), both
Realtek r8169s. So the next arm leaves Shoal out of the flow: two TCP connections from titan to a sink on
europa, paced together by `SO_MAX_PACING_RATE` to 31.25 MB a second, a quarter of the gigabit as the 25%
scan's two connections are, their unsent bytes bounded to 256 KiB, in the middle window of the cell alone
(`item-391-bulk.py`).

10. **The bulk flow costs the cell what the 25% scan does**: its read p99 0.85 to 1.0 ms during against
    about 0.46 before, its median unmoved, and the ping's p99 about 0.7 ms. If so, item 391 is any paced
    bulk flow out of titan's NIC and not Shoal's, and the budget's resident clause on the lab's hosts is a
    question about their NICs.
11. **If instead the bulk flow costs the cell nothing**, the cost is in how a node's scan connection sends,
    and the next arm is the scan with its frames written smaller.

## The bulk rounds' result, and the insert part's predictions (2026-11-13, before any of its rounds)

Three rounds held prediction 10: a bulk flow at a quarter of the link with no Shoal in it cost the cell's reads
1.93 [1.85, 2.64] times against the scan's 2.03 [2.00, 2.17], the ping 0.74 ms against 0.69; at an eighth, 1.50.
It left the inserts where they were, 1.00 [0.99, 1.02] against the scan's 1.27 [1.19, 1.29], and the node's own
insert wait with them (40.3 to 40.0 ms at p99, where beside the scan it rose 40.6 to 48.6, 42.2 to 53.9, 40.3
to 50.4). Beside the scan one shard's cpu carried about 3% softirq, which the bulk flow put on the sampler's cpu.
Decided with the user: the read clause is judged against a flow of the same rate as its twin, and M24 waits on
the insert part.

The next arm sends the same bulk flow from a shard's cpu (`sendcpu=2`), so the kernel's transmit work and its
pacing timers land where a scan's do, with none of a scan's work on the shards.

12. **The bulk flow from a shard's cpu raises the inserts as the scan does**, 1.15 to 1.30 times, and the node's
    own insert wait with them: the scan's cost to the inserts is its sends on the shards' cpus, the kernel copying
    and segmenting every frame where the shard runs, on a NIC that offloads neither.
13. **If instead the inserts hold**, the cost is the scan's own work on the shards, and the next arm is a scan whose
    node work is larger for its bytes (the projected scan at its share).

## The shard-cpu rounds' result, and the stages' predictions (2026-11-13, before any stages round)

Three rounds had prediction 12 wrong and 13 right. The bulk flow sent from a shard's cpu left the inserts at
1.02 [0.99, 1.02] times and the node's own insert wait at 1.00, where the 25% scan raised them 1.23 [1.13, 1.61]
and 1.20 [1.13, 1.62]. So the insert part is the scan's own work on the shards, not its sends. A code reading
(an Explore agent's, 2026-11-13) found nothing a scan shares with the intent log's flush but its shard's thread
and executor: the writes and fdatasyncs go to the ring only when the executor polls its I/O, which a
stretch of runnable tasks can put off until a latency event or the preempt timer.

The next run is a `stage-profile` build of the node: each sampled write's stages on the node, the cell beside
the 25% scan and the cell alone, three rounds.

14. **The time the scan adds to a write is in `staged` and `waited for its sync`**, a write sitting unsubmitted
    or waiting for its fdatasync's slot while the shard runs the scan's work, and not in `synced`, the
    fdatasync itself, which no scan touches: the p99 of those two intervals beside the scan up by several
    milliseconds each, `synced` within a tenth of its own before.
15. **If `synced` grows instead**, a scan's work changes the drive's flushes: more of them, or later, and the
    next arm counts the device's flushes a second.

## The stages' result corrected, and the polling test's predictions (2026-11-13, before any of its rounds)

Prediction 14 held in part. Beside the scan a write's p99 on the node rose in waiting for its sync and in the sync as
the shard sees it, not in its write and not in its staging. Its reading of more, smaller syncs did not hold: over the
share's sweep's four rounds the scan arms flushed 0.80 to 0.93 times as often beside their scans, fewer, the drive no
slower. The syncs come later. A sync is stamped issued before its submission reaches the ring and synced when its task
runs again after the completion is reaped, and a shard's executor submits and reaps its ring only when it polls.

The test: the glommio fork's `GLOMMIO_PREEMPT_ON_DEADLINE=1` (a diagnostic, `4fb93d2`) makes a preemption due once the
shortest latency of the queues active now has passed since the last poll, where today the timer a poll armed for the
queues active then decides, up to 100 ms. Arms on the stage-profile node: the 25% scan and the cell alone, each with
the switch off and on, three rounds.

16. **With the switch on, the 25% scan's insert rise is gone**: the cell's insert p99 within 1.10 times its before, the
    node's own within 1.10, and a write's waited-for-its-sync and synced p99 within 2 ms of their before.
17. **The cell alone is unchanged by the switch**, its insert and read p99 within the control's range.
18. **The scan's read rise is unchanged by the switch**, about 2 times: that part is the network path's.

## The polling test's result, and the trace's predictions (2026-11-13, before any traced round)

Three rounds (round 1's untraced control set apart, [poll/disturbed](poll/disturbed/README.md)) had prediction 16
wrong and 17 and 18 right. With the switch on the 25% scan still raised the cell's inserts 1.27 [1.15, 1.35] times against
1.40 [1.18, 1.41] with it off, the ranges overlapping, and the node's own insert p99 40.7 to 52.7 ms against 40.5 to
55.7; a write's wait for its sync rose 19.7 to 27.7 ms at p99 and the sync 23.8 to 32.0, where with it off they rose 19.3
to 29.0 and 23.4 to 34.2. The cell alone was the same with it on (0.96) and off (0.97), and the scan's reads rose 1.84
and 2.05 times. So a shard's polling of its ring is not where the sync's time goes.

The same run showed the insert tail a second population: a write whose intent log rotated under it carries no
durability stages and `m24-node` leaves it out, and a few arms had seconds of 130 to 300 ms on the node's own insert
wait that no write in the stage file held. They are rare and are not the scan's (no scan window held more than one).

The test: each fdatasync of the node's traced on titan by `item-391-fsync.bt` (bpftrace, pinned to the sampler's cpu,
an arm's item `trace=1`), the 25% scan and the cell alone, each traced, and the round's untraced control beside them,
three rounds on the stage-profile node. The trace times every fsync twice: the kernel's own (`vfs_fsync_range`, in the
io-wq worker that runs it: XFS's log force and the device's flush) and its ring's (from the shard's submission to the
completion posted). A write's `synced` stage less the ring's time is the executor's: spawning the sync's task, running
it to its submission and reaping the completion. And it sums how long the node's io-wq workers and the kworkers waited
for a shard's cpu a second.

19. **The scan's rise is in the kernel's fsync**: beside the 25% scan its p99 rises about as much as `synced` does
    (about 9 ms in the polling test, 1.3 to 1.5 times), the ring's p99 with it, and the fsyncs a second fall as the flushes did (0.80 to
    0.93 times). Why: the polling switch, which shortens only the executor's part, moved nothing.
20. **The kworkers' run delay on the shards' cpus rises beside the scan**, at least doubling its milliseconds a second,
    and the io-wq workers' with it: XFS's log work and the fsync's own wakeups wait behind a shard busier with the
    scan's steps, which a bulk flow sent from a shard's cpu did not make busy.
21. **The traced cell alone is the untraced one**, its insert p99 within the control's range: the probes cost the cell
    nothing that shows.

If 19 is wrong and the kernel's fsync holds while `synced` rises, the time is the executor's after all, in the sync's
task waiting for its queue's turn rather than in its ring's polling, and the next arm moves the intent log's sync onto a
queue of its own.

## The trace's result, and the slice's predictions (2026-11-13, before any of its rounds)

Three rounds had 19 and 21 right and 20 wrong as written. Beside the 25% scan the kernel's own fdatasync p99 rose 23.4 to
34.7 ms and a write's `synced` stage 23.8 to 34.9, the ring adding 0.1 ms to the kernel's time and the fsyncs a second
falling 364 to 329. The kworkers' run delay rose 1.7 times, not twice, and the io-wq workers' total 1.17 times, but the
workers' waits past 1 ms for a shard's cpu rose from 0.8 a second to 15.6 (the cell alone, traced: 0.8 and 0.7). The
traced cell alone's inserts held, 0.99 against the untraced control's 0.98.

On titan the scheduler is Linux 7.0's EEVDF with `RUN_TO_PARITY` and `PREEMPT_SHORT`, a base slice of 2.8 ms: a woken
task of the same slice waits for the running one to finish its own. The test: every thread of the node given a custom
slice of 100 µs once it is made and loaded (`chrt -a -o -T 100000`, an arm's item `nodeslice=`; a forked thread inherits
it, so the io-wq workers made after do too), the 25% scan and the cell alone, each traced, beside the 25% scan traced at
the default slice and the round's untraced control, three rounds. The trace now names the thread that ran just before
each long wait.

22. **With the node's slice at 100 µs the scan's insert part is gone**: the io-wq workers' waits past 1 ms beside the
    scan under 2 a second, the kernel's fdatasync p99 within 2 ms of its before, and the cell's insert p99 within 1.10
    times its before.
23. **The cell alone at 100 µs is the cell alone**, its insert and read p99 within the control's range: a shard
    preempted sooner by its own workers pays a few more switches and nothing that shows.
24. **Beside the scan at the default slice most long waits follow a shard's thread**: more than seven in ten name an
    executor (`unnamed-<n>`) as the thread that ran before the worker.
25. **The scan's reads are unchanged by the slice**, about twice the control's: that part is the network path's.

If 22 is wrong while 24 holds, a shard's protection is not its slice alone, and the next arm turns `RUN_TO_PARITY` off
on the host. If 24 is wrong, the waits are behind something else on the shards' cpus, which the trace's names say.

## The slice test's result (2026-11-13)

Three rounds had 23, 24 and 25 right and 22 right in two rounds of three. At the default slice 87% of the io-wq
workers' waits past 1 ms beside the scan came straight after a shard's executor ran (24); with every thread of the node
at 100 µs those waits fell to the cell alone's (0.2 a second) and the cell's inserts rose 1.04 [1.03, 1.25] times
against 1.34 [1.31, 1.39], the ranges disjoint, but round 2 still rose 1.25 with the kernel's fdatasync p99 9 ms
longer, and rounds 1 and 3 ran with the drive flushing more often and faster beside the scan than before it, which no
arm at the default slice did (22). The cell alone at 100 µs was the cell alone (23), and the scan's reads rose 1.85
times (25).

titan's NVMe counters, read again across every run, said what the scan's figures had not: beside a scan of resident
rows the node read its drive about 250 times a second, 3,858 beside a projected scan, where the cell alone read it 20
times. A reading of the code found every page of a scan reading its table's archive map from the device, unpaced and
uncounted, filed as item 392. The slice is filed as O179, optional and unsettled. Item 392's cure and O179 go to the
user; the next rounds wait on that choice.

## The spike's predictions: the map's runs in memory (2026-11-13, before any of its rounds)

Decided with the user: item 392 is cured by pacing and counting a scan's reads of its map and by keeping a stream's run
cursors from page to page, and O179 is measured again once 392 is fixed. Before building the cure, a spike checks the
cause directly: branch `i392-spike` (`05d92122`, never merged), whose runs read every page into memory at open when the
node's environment names `SHOAL_SPIKE_RUNS_IN_MEMORY=1` and whose cursors read from there, so a scan does all its work
and reads none of its map from the device. Arms on the stage-profile node, each traced: the 25% scan and the cell alone
with the switch, the 25% scan without it, and the untraced control, three rounds.

26. **With the runs in memory the scan's insert part is gone**: titan's NVMe reads beside the 25% scan under 40 a second,
    the kernel's fdatasync p99 within 2 ms of its before, the fsyncs a second within 0.95 to 1.05 times their before,
    and the cell's insert p99 within 1.10 times its before.
27. **The cell alone with the runs in memory is the cell alone**, within the control's range.
28. **The scan's read rise is unchanged**, about twice: the network path's part.

If 26 is wrong, with the reads gone and the inserts still raised, the scan's work on the shards is part of the insert
part, and O179's slice is measured beside the spike.

## The spike's result (2026-11-14)

Three rounds had 26 and 27 right and 28 wrong in part. With the map's runs in memory titan's NVMe read 28 times a second
beside the 25% scan against 246 when the scan read its map, the kernel's fdatasync p99 held at 22.8 ms against its
before's 23.5 (34.1 beside the scan that read), the fsyncs a second 1.03 times their before, and the cell's insert p99
0.90 [0.87, 0.95] times its before against 1.30 [1.12, 1.42] (26). The cell alone with the switch was the cell alone,
1.00 (27). The scan's read rise was not unchanged: 2.38 [2.09, 2.67] times with the map in memory against 1.92
[1.89, 1.98], disjoint, the node's own get p99 rising the same in both (373 and 377 µs), so the difference is outside
the node's threads (28). The io-wq workers' long waits stayed beside the scan with its map in memory (8.7 a second) and
cost the fdatasyncs nothing, so O179 is not the insert part.

## The fix's predictions (2026-11-14, before any of its rounds)

Decided with the user: item 392 is fixed by reading the map ahead through a scans' cache of its own and by pacing and
counting every read a scan's page makes of it (`fad49b35`, [Resolved #392](../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md)).
Arms on the stage-profile node built at the fix: the 25% scan and the cell alone, each traced, and the round's untraced
control, three rounds.

29. **The insert part is cured**: beside the 25% scan titan's NVMe reads under 60 a second (the cell alone's 20 and a few
    dozen 64 KiB reads of the map), the kernel's fdatasync p99 within 2 ms of its before, and the cell's insert p99 within
    1.10 times its before, as the spike had it (0.90 [0.87, 0.95]).
30. **The scan's figures count its map**: its walk class's `map_reads` beside the scan fewer than a twentieth of its
    pages, and `map_cached` more than ten times `map_reads`.
31. **The scan's read rise is the network path's**, 1.8 to 2.6 times, the spike's 2.38 [2.09, 2.67] or the sweep's
    1.92 [1.89, 1.98]: no longer waiting on the drive, the scan's answers leave as they did beside the spike.
32. **The cell alone is the cell alone**, within the control's range.

If 29 is wrong while the reads are gone, something of the scan's work beyond its reads costs the inserts, and O179's
slice is measured next beside the fix, as decided.

## The fix's result (2026-11-14)

Three rounds had 29 and 32 right, 30 right in part and 31 wrong. Beside the 25% scan titan's NVMe read 42 times a second,
the kernel's fdatasync p99 rose 23.4 to 24.2 ms and the cell's inserts held 1.01 to 1.04 times second by second, 1.06
[0.95, 1.18] over the window, round 2's 1.18 six stall seconds on the node of the kind other arms have had (29). The scan's
pages read the map once in about twelve, not one in twenty, and took about 27 pages from the cache for each read (30).
The cell's reads rose 2.78 [2.26, 2.79] times over the window and 2.16 to 2.21 second by second, more than before the fix
and more than the twin's 1.93, the node's own get p99 rising alike (31). The cell alone was the cell alone (32).

## The read part's predictions (2026-11-14, before any of its rounds)

Decided with the user: the read part is chased next. Beside the scan with the fix the cell's reads rose 2.16 to 2.21 times
second by second, where before it they rose 1.90 to 1.98 and beside the paced bulk flow with no Shoal in it 1.93 over the
window, the node's own get wait rising alike. Two places can hold the difference: the scanning client, whose one process
on cpus 12-15 and 28-31 receives the scan's pages and decodes each whole beside the cell's own work, where the bulk flow's
sink was a process of its own on cpu 1; or titan's network path, if the scan's flow leaves titan otherwise than the bulk
flow does. The node is the fix's build. Arms: the 25% scan beside the cell (`p25`); the cell driven from hyperion beside
the same scan from europa (`other25`); the cell beside two TCP connections from titan to a sink on europa paced together to
31.25 MB a second, as the scan's are (`bulk25`); and the control, three rounds, none traced. A smaller send was to be a
third arm, a cap on titan's NIC's largest segment, but titan's r8169 runs with segmentation offload off and generic
segmentation off with it, so the kernel hands it single packets already and there is no burst for the cap to shorten.

33. **The scan's own client's reads rise as they did with the fix**, 2.1 to 2.3 times second by second.
34. **Another client's cell rises as the bulk flow costs**, 1.8 to 2.0 times second by second: the difference beside the
    scan is the scanning client's own work, its pages decoded beside the cell on its cpus.
35. **The bulk flow costs 1.8 to 2.0 times second by second**, as it did (1.93 over the window).
36. **The control is flat.**

If 34 is wrong and another client's cell rises as much as the scanning client's, the scan's flow leaves titan otherwise
than the bulk flow does, and the next arm samples titan's NIC queue, pinned, beside each.

## The read part's result (2026-11-14)

Three rounds had 33, 35 and 36 right and 34 wrong. The scanning client's cell rose 2.07 [2.03, 2.25] times second by second
(33, a little under its range's floor of 2.1); another client's cell beside the same scan rose 2.09 [2.06, 2.18], as much,
not the bulk flow's (34); the bulk flow cost 1.88 [1.83, 2.58] (35); the control was flat (36). The scan's cost to the
reads is not its client's work, and is within the spread of a paced bulk flow's of its rate, its medians a tenth above.
