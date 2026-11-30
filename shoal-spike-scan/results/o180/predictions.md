# O180's arms: a paced resident scan's long encode steps, placed

Written 2026-11-30, before any round.

[O180](../../../docs/src/appendix/optimizations.md#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety)
was filed from M24's confirmation ([the record](../../../docs/src/future-work/scans/link-pace.md#the-confirmation)).
A resident scan paced to a quarter of titan's gigabit ran encode steps past W7's 100 µs on their own cpu 100 to 139
times in 10,000, against the exit's unpaced scan's 34 and 77. Its entry proposed counting the steps' cache misses
beside a paced scan and an unpaced one. It also asked whether a step made after an idle wait costs more.

## What the captures on europa already say

The confirmation's raw captures (`target/lab/link-pace-confirm/`, eight rounds on `947b09ea`) and the sweep's
(`target/lab/link-pace-sweep/`, four rounds on `d24c0777`) were read again before this run. Each node writes every
shard's step figures each second, and the sampler reads titan's `/proc/stat` each second. Both are cut to each
scan's seconds here.

**Interrupts are not it, as item 353 found
([Resolved #353](../../../docs/src/appendix/resolved/capture-allocations.md)).**

- Titan's kernel has no irq time accounting (`# CONFIG_IRQ_TIME_ACCOUNTING is not set` in 7.0.0-44), so an
  interrupt's time is a step's own cpu.
- In each paced arm one shard's cpu took 30 to 130 ticks of softirq over the scan. That cpu was a different one each
  time, the paced sockets' pacing timer being wherever it was first armed. Every other shard's cpu took 0 or 1.
- The long encode steps were spread over the five shards alike. In round 1's scan in rows, cpu 3 took 108 ticks and
  the shards ran 135, 94, 98, 117 and 99 a 10,000. No shard stood out in any of the 24 arms.

**A long step is the same event in every arm, and only its count differs.** The table is the sweep, four rounds,
a 10,000 of the encode steps over the scan's seconds:

| Arm | Past 100 µs on their own cpu | Of them faulted, an arm | A long step's rows | Its own cpu a row, µs | Every step's rows |
| --- | --- | --- | --- | --- | --- |
| Unpaced (`none`) | 25.7 to 28.0 | 0, 0, 0, 0 | 12.8 to 14.0 | 13.1 to 14.6 | 21 to 22 |
| Projected and filtered at 25%, almost nothing sent | 28.5 to 33.2 | 3 to 8 | 12.5 to 13.0 | 14.9 to 15.9 | 22 to 23 |
| 12.5% | 75.7 to 90.9 | 34 to 41 | 11.4 to 12.4 | 14.3 to 16.1 | 23 |
| 25% | 89.0 to 109.3 | 33 to 56 | 12.1 to 12.7 | 14.0 to 16.4 | 22 to 23 |
| 50% | 67.2 to 114.6 | 22 to 52 | 11.7 to 12.3 | 13.5 to 16.0 | 21 to 22 |
| 75% | 51.8 to 64.0 | 3 to 7 | 14.6 to 15.1 | 9.9 to 10.4 | 23 |

In the confirmation, the 25% scan in rows ran 121 [83, 137] a 10,000, 9.8% of them faulted, and its long steps
took 14.7 rows each.

- **A long step holds about 12.5 rows** in every arm, about 190 µs of its own cpu. Every step's mean is 22 rows at
  about 1.1 µs a row.
  - A step stops taking keys once its copy has held the loop 25 µs (`ENCODE_COPY_TIME`, item 350). So a long step
    is one in which something of about 170 µs happened early, after which the deadline cut it short.
  - Cold caches would raise every row's cost, and a step's rows would stay as they are. They do not.
- **A projected or filtered scan at the same share is as clean as an unpaced one.** It reads and encodes every row
  but sends almost nothing, so its pace never binds. It is the scan waiting on its link that matters, not the share
  it was given.
- **Only a scan that waits on its link faults inside its long steps.** No unpaced scan's long step faulted in four
  rounds.

## The mechanism

This is Resolved #353's.
- mimalloc v2 hands a page of freed memory back to the kernel once it has been empty for the purge delay, 100 ms on
  every node (`MIMALLOC_PURGE_DELAY=100`).
- It does so with `madvise(MADV_DONTNEED)`, which waits for every other cpu running the process to flush its TLB.
  That runs inside whichever allocation or free comes next on the thread.
- The next use of the purged memory faults it back in, a page at a time.

An encode step copies each partition it captures into a buffer of its own (`Captured::Whole`'s `AlignedVec`, from
`encode_batch`), and a scan's frames are buffers of the heap too. An unpaced scan reuses its freed memory within
milliseconds, so nothing it frees stays empty for 100 ms. A paced scan's frames wait on the link, and its steps come
further apart. So its freed pages sit empty past the delay, are purged, and fault on their reuse. The faults are the
part item 353 saw as faults. The purge itself is a system call, with no fault.

## The run

M24's exit harness in its pace sweep (`PACE_ONLY=1`), four rounds, on the product's build at the commit. Each arm is
a node made fresh and loaded, and the arms' order reverses by round:

- `none`: the cell beside a scan of its resident rows, unpaced (`link_share: null`);
- `p25`: the same at the default share, 25%;
- `nopurge`: the same at 25%, the node's allocator never purging (`MIMALLOC_PURGE_DELAY=-1`). This is a diagnostic
  only: never purging is rejected for a node (Resolved #353 and #149);
- the round's control: the cell alone at the defaults, untraced.

Every scan arm is traced the same way, so the three compare among themselves:

- `alloctrace=1` runs `o180-alloc.bt` on titan, on the sampler's cpu. Each second it reports the node's threads'
  `madvise`, `munmap` and `mmap` calls on the shards' cpus (their count, time and longest, and those past 100 µs),
  the remote TLB shootdowns those cpus took, and the node's page faults there. It also writes a line for each call
  past 50 µs.
- `perf=1` counts the shards' cpus each second (`perf stat -C 1-4,6 -A -I 1000`): cycles, kernel cycles,
  instructions, L2 misses (`l2_cache_req_stat.ic_dc_miss_in_l2`) and L1 dTLB misses (`ls_l1_d_tlb_miss.all`).
  These are the cpus' figures, the cell's work among them. A scan's share is its seconds' rise over the window
  before it, divided by the rows it encoded a second.

## Predictions

1. **`p25` is the confirmation's.** 90 to 140 of its encode steps a 10,000 pass 100 µs on their own cpu, and 5 to 15%
   of those fault.
2. **`none` is the sweep's**: 25 to 35 a 10,000, and none faulted.
3. **`nopurge` falls to `none`'s**: 25 to 40 a 10,000, and fewer than one faulted an arm. Its range is disjoint from
   `p25`'s.
4. **Only the purge calls `madvise` on a shard's cpu.** `p25`'s shard threads call `MADV_DONTNEED` many times a second
   and `nopurge`'s never do. `none`'s call it less than a fifth as often as `p25`'s, at the scan's own rate.
5. **The calls past 100 µs are the long steps.** `p25`'s `madvise` calls past 100 µs over its scan are at least half
   its long encode steps above `none`'s base, a 10,000 of its steps. The rest of the excess is the faults' steps.
6. **The shootdowns are the purge's.** The shards' cpus take remote TLB shootdowns in `p25` at least three times as
   often a second as in `nopurge`.
7. **Cold caches are not it.** The shards' L2 misses and dTLB misses an encoded row lie within 20% of each other
   across the three scan arms. The kernel cycles an encoded row are higher in `p25` than in `nopurge` and `none`.
8. **A long step keeps about 12.5 rows**, 10 to 16, and 12 to 17 µs of its own cpu a row, in every arm.
9. **No arm costs the cell more than its share does.**
   - `p25`'s and `nopurge`'s read and insert p99 overlap each other's.
   - Every scan arm's insert p99 overlaps the control's.
   - The reads rise about twice beside every scan, as any steady quarter of the link raises them
     ([the twin](../../../docs/src/future-work/scans/link-pace.md#the-read-part-beside-its-twin)).

## What would change the plan

- **3 wrong, `nopurge`'s long steps as many as `p25`'s**: the purge is not it. 7 then says whether the caches are.
  If neither, the next diagnostic is each step's own counters, read across it, filed as a follow-up.
- **3 right and 7 right**: the purge is placed. Choosing a remedy is the user's call:
  - an encode step's copies drawn from room its shard keeps, as
    [F136](../../../docs/src/features/capture-allocates-nothing.md) did for a capture's collections;
  - or the remainder kept apart, measured and not taken, since no run has measured a cost of these steps to the
    foreground.

  A longer purge delay and never purging stay rejected.
- **3 right and 4 wrong, no `madvise` on the shards' cpus in `p25`**: the purge runs on another thread, and the
  shards take only its shootdowns and its faults. 6 then carries the placement.
- **8 wrong, the long steps' rows moving with the arm**: the event is not of a fixed size, and the reading above is
  wrong.

## The first run's result (2026-11-30)

Four rounds, 07:09 to 08:57 UTC, 16 arms on the build at `4cb60e90`. Every scan handed out every row once, no cell
operation failed, and both hosts matched their snapshots after. The whole output is
[report.md](report.md).

1. **Wrong in number.** `p25` passed 100 µs on its own cpu in 62.0 [59.8, 70.9] of its encode steps a 10,000, not 90
   to 140, and 2.7 [1.9, 3.7] of them faulted, 4%. That is fewer than the confirmation's 121, on a build sixteen
   days later and traced; why was not followed.
2. **Held at its edge**: `none` 35.1 [31.4, 37.6], and 0.1 a 10,000 faulted.
3. **Wrong.**
   - `nopurge` passed it in 57.5 [53.0, 61.1], its range overlapping `p25`'s. The purge's faults went with it, 0.3
     a 10,000.
   - The purge is not what makes a paced scan's steps long. At most it makes a few of them long: about 4 a 10,000
     at the medians.
4. **Held.** `p25`'s shard threads called `madvise(MADV_DONTNEED)` 16.1 [13.5, 17.9] times a second and `nopurge`'s
   never did. `none`'s called it 1.8 [0.3, 2.6] times a second, under a fifth of `p25`'s.
5. **Held in number, and not the cause.**
   - 2.4 of `p25`'s calls a second passed 100 µs, against its 2.9 long steps a second above `none`'s base.
   - The calls run wherever the shard next allocates, encode steps or not, and `nopurge` lost them all and kept its
     long steps.
6. **Held at the medians alone.** The shards' cpus took 40.4 [15.1, 134.5] shootdowns a second beside `p25` and 6.2
   [3.1, 128.8] beside `nopurge`, the ranges overlapping. The second run's trace found most of a run's shootdowns sent
   by other processes on titan.
7. **Wrong**, since a paced scan's rows are colder:
   - its L2 misses an encoded row were 252 [209, 287] at `p25` and 218 [210, 248] at `nopurge`, against `none`'s 171
     [167, 181];
   - its kernel cycles a row were 29,300, 27,900 and 23,400;
   - the dTLB misses were noisy, 24, 10 and 20.

   These are all of the scan's work on the shards' cpus, the cell's rise beside it included.
8. **Wrong.** A long step took 16 to 20 rows, at 7 to 9 µs of its own cpu a row in every arm, not about 12.5 at 12 to
   17. It is still a fixed-size event: every step took 27 to 32 rows at 0.8 to 0.9 µs.
9. **Held.**
   - `p25`'s and `nopurge`'s read p99 overlapped, 1,021 [971, 1,102] µs against 1,031 [1,002, 1,083].
   - Every scan arm's insert p99 overlapped the control's, at 1.02 to 1.04 times its before.
   - The unpaced scan raised the reads 5.7 times, as M24's exit found.

Not predicted: with the purge off, every encode step's rows cost 0.77 µs of its own cpu, against 0.93 at the default.
A shard reusing its memory without faulting it back saves a sixth of a row's cost.

## The second run: each long step taken apart

Written 2026-11-30 at 08:40 UTC, after three rounds of the first run and before any round of the second, which the
user chose to run (08:35) once the purge was shown not to hold the paced excess.

Three rounds of the first run put the paced scan at 62.8 [59.8, 70.9] a 10,000 and `nopurge` at 59.0 [56.0, 61.1],
the ranges overlapping, against `none`'s 36.2 [33.9, 37.6]. The purge's faults went with it, 2.7 to 0.3 a 10,000,
and its calls past 100 µs, 2.4 a second. So prediction 3 is wrong, and about 25 a 10,000 of a paced scan's long
steps are held by something else. Neither the per-cpu softirq nor the per-shard figures place it.
- In every paced arm, two shards' cpus took 70 to 145 ticks of softirq over the scan, a pacing timer's each. Every
  other shard's cpu took 0 to 3.
- The long steps did not follow those cpus from round to round.

The second run traces every step of a shard (`stepstrace=1`, `o180-steps.bt`). It marks each one's bounds by its
clock's own system calls, then splits each long step's wall into these parts:
- time off its cpu;
- its cpu's interrupts and softirqs;
- its page faults;
- its system calls;
- what is left, its work.

It counts the steps by the idle gap before each one. Arms: `none` and `p25` traced, and the control untraced, over
three rounds.

### Predictions

10. **The kernel holds few of them.** In `p25`, fewer than a fifth of the long steps are held most by a fault or a
    system call. The purge's share was small in the first run.
11. **Interrupts and softirqs hold under a third of them,** and those that do are on the two cpus taking their
    paced sockets' softirq.
12. **Most are held by their own work**, more than half in both arms. This is the reading the sweep gave and nobody
    showed: a step made after its thread has been idle finds its caches cold.
13. **The gap decides it.** In `p25`, a step made 10 ms or more after its thread's last interval passes 100 µs at
    least twice as often as one made within 100 µs. A paced scan makes more of its steps after long gaps than an
    unpaced one does. At each gap the two arms' rates lie within a factor of 1.5 of each other.
14. **The trace costs the steps something.** Each traced arm's long steps a 10,000, by the node's own figures, lie
    within 1.3 times the first run's same arm. A probe runs on every system call of a shard's thread.

### What would change the plan

- **12 and 13 right**: a cold start after an idle wait holds them.
  - The remedies left are the step's own: a smaller first step after a gap, a step bound in rows lower than item
    347's, or keeping the remainder apart.
  - The user chooses, since no run has measured a cost to the foreground.
- **11 wrong, softirqs holding most**: the paced sockets' transmit work lands inside the steps on their cpus. The
  remedy is where a connection's writes and its pacing timer run.
- **10 wrong, faults or system calls holding most**: a part of the allocator other than the purge, and the trace
  names the call.

## The second run's result (2026-11-30)

Three rounds, 14:46 to 15:33 UTC, 9 arms on the build at `7e2a1233`. Every scan handed out every row once, no
cell operation failed, and both hosts matched their snapshots after. The whole output is
[steps-report.md](steps-report.md).

The trace marked 127,311 of `none`'s steps and 154,803 of `p25`'s over the scans' seconds. It found these past
100 µs by the wall, a 10,000, each by the part that took the most of it:

| Arm | Every long step | Its work | Off its cpu | Softirqs | System calls | Faults |
| --- | --- | --- | --- | --- | --- | --- |
| `none` | 61.4 | 48.9 | 11.8 | 0.4 | 0.3 | 0 |
| `p25` | 77.0 | 39.3 | 13.6 | 13.8 | 9.4 | 0.8 |

10. **Held.** 13% of `p25`'s long steps were held most by a fault or a system call. The longest call of 168 of them
    was `madvise` (28), the purge's.
11. **Held.**
    - Softirqs held 18% of them. The vector that took the most of a long step was HRTIMER in 267 of them,
      against NET_RX's 29.
    - The softirq-held steps were on one or two cpus a round, 109 of round 1's on cpus 1 and 4. `madvise`'s were
      spread over every shard.
    - HRTIMER is TCP's own pacing: a paced socket's timer fires on the cpu that armed it, a shard's, and sends the
      next burst from its softirq.
    - titan's r8169 has no segmentation, scatter-gather or generic segmentation offload (`ethtool -k`), so a burst
      is sent a packet at a time.
    - Inside a long step whose top vector it was, HRTIMER took a median of 95 µs (90th percentile 114, at most
      145; 287 steps). `madvise` took a median of 121 µs inside its long steps (90th percentile 224, at most 529;
      183 steps).
12. **Held in share, wrong in its reading.**
    - Their work held 51% of `p25`'s long steps and 80% of `none`'s.
    - But a paced scan's steps were held by their work less often than an unpaced one's, 39.3 a 10,000 against
      48.9. Their work is not what a paced scan adds.
13. **Wrong.**
    - A step made 100 µs to 10 ms after its thread's last interval passed 100 µs 2.5 times as often as one made
      within 100 µs, in both arms: 195 and 152 a 10,000 against 77 and 60.
    - Under 1% of either arm's steps came after such a gap, and none 10 ms or more after one, since the scan's
      polls keep the thread busy. An idle wait explains almost none of the excess.
14. **Half held.** By the wall, the traced arms' long steps were the first run's: 80.1 and 47.5 a 10,000 against
    80.2 and 48.6. On their own cpu they were fewer, 49.1 and 25.6 against 62.0 and 35.1. The trace's probes raised
    what a row was learned to cost, so each step took 19 rows rather than 27. The cell paid for the probes too:
    its reads rose 2.9 and 7.8 times rather than 2.1 and 5.7.

## So

A paced scan's extra long steps are the kernel's work landing inside them. Of its 15.6 a 10,000 over an unpaced
scan, about 13 come from its own paced sockets' sends, made from TCP's pacing timer on the shard's cpu. About 10 come
from the allocator's purge and its faults. Its own work holds about 10 fewer. Titan's kernel has no irq time
accounting, so the sends count as a step's own cpu. On a NIC with segmentation offload a burst would be one packet
to the driver.

The user chose on 2026-11-30 to keep the remainder apart: the sends are the host's, and no run has measured a cost
to the foreground. They also chose to file the purge's part as
[O202](../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps):
an encode step's copies drawn from room its shard keeps, as F136 did for a capture's collections. With the purge
off, every row cost 0.77 µs of its step's own cpu against 0.93.
