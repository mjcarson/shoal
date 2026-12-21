# 467. A solid state device's scan cost was taught by the reads that woke it, and held a mixed layout's covering pages to a fifteenth

## Symptom

[M27's exit again](../../future-work/scans/m27-exit-again.md#the-pages-leg) (2026-11-27) ran X21's pages leg in process
on titan. On the day-major mixed layout, the order index and the archive maps lie on the 970 EVO's `/xfs` and the
archives on the disk. There, an archived covering page with one in flight read **624 entries a second** [535, 1,344].
The same pages read 9,224 on the SSD layout, and europa read about 64,000 on both. Each page read as many index pages
from the SSD as on the SSD layout, so the SSD's pace held it, at a cost a byte several times what the reads took.

The arms before the covering pages were not alone in teaching it. In round 1 the 16-in-flight covering arm ran first
after the restarts and the index's check, and read 499 a second. In round 4 the covering arm ran before both arms of
whole rows, and read 535.

## Cause

**A 970 EVO left idle sleeps, and its next read wakes it.** Under the kernel's default autonomous power state
transitions (`nvme_core.default_ps_max_latency_us` 100,000), titan's 970 EVO answers a 4 KiB direct read in about
100 µs while it is kept busy. After 120 ms idle it takes 0.4 to 1 ms, and after 300 ms or more about 14 ms, its
deepest state's exit ([Evidence](#evidence)).

**An ordered page of whole rows on a mixed layout reads its SSD a few reads at a time, far apart.** A step's index
pages and the maps' runs come from the SSD, then its partitions from the disk, a seek each. A step of whole rows holds
the SSD idle for hundreds of milliseconds between its bursts, so the first read of each burst woke it.

**The pace learned what a byte costs from every read** ([F128](../../features/device-time-pace.md)). A device is busy
for its scans while any scan read is in flight on it, and each window of a mebibyte its scans read sets what a byte
costs it: the first outright, each later one a quarter of the way. A wake's 14 ms over a 4 KiB read is about 3.4 µs a
byte, 140 times what the drive costs awake. About a third of the check's SSD reads were wakes, so the first window
after the restart taught the SSD **942 ns a byte**.

**The cost then held the reads that would have unlearned it.** At 942 ns a byte, a 4 KiB read is charged 3.9 ms of the
share's 75 ms a second, so covering pages read about 20 index pages a second. Those reads came close enough together to
keep the drive awake, and showed about 150 µs each. But a mebibyte of them took twelve seconds to read, and each
window moved the cost only a quarter of the way down, so the arm of 20 s ended near where it began.

The SSD layout never showed it: its archives are on the same drive, and their reads kept it awake. Europa's Optane has
no such power states.

## Evidence

**Established by reproducing it on titan** (2026-12-11), on an instrumented lab branch (`i467-lab`, never merged). The
branch counts every scan read's place by its kind and logs every window a device learns from. The records are in
`../shoal-benchmarks/shoal-spike-scan/results/i467/`.

- **The quick pass** (`quick/`, X21's pages leg at a tenth of its sensors, day-major mixed and SSD layouts):
  - In the check after the restart, **84 of 189 index page reads and 18 of 149 map reads held their place 8 to 16 ms**
    on the SSD, the rest 64 to 256 µs.
  - The first window the SSD learned from, 148 index and 108 map reads, was busy 988 ms over its mebibyte and taught
    **942 ns a byte**.
  - Archived covering pages then read 637 entries a second at sixteen in flight and 899 at one. On the SSD layout,
    whose check reads took about 130 µs, with none past 8 ms, they read 909,991 and 322,115.
- **The same arms with the check skipped** (`probe/`, `--archived-arms each:1,covering:1 --skip-check`):
  - The arm of whole rows read only 26 SSD reads, too few for a window, so the SSD had learned nothing when the
    covering arm began.
  - Covering pages read **353,277 entries a second**, the SSD layout's rate, on the mixed layout.
  - Three of the 26 reads still took 8 to 16 ms.
- **The shard threads never waited on the disk.** A `bpftrace` probe over that run
  (`shoal-spike-scan/results/i467/offcpu.bt`) found them off their cpus in `io_cqring_wait` alone, but for two `openat`
  calls of 2 to 8 ms growing the file table. The 970 EVO's own requests, issue to completion in the block layer, were
  bimodal past the drive's usual 16 to 128 µs: 490 at 1 to 2 ms and 110 at 8 to 32 ms.
- **The drive's wakes, measured alone.** fio's 4 KiB direct random reads on `/xfs`, the tmdb node held, by the idle gap
  before each read:

  | Gap | 0 | 2 ms | 10 ms | 50 ms | 120 ms | 300 ms | 1 s | 3 s |
  | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
  | p50, µs | 84 | 99 | 107 | 117 | 436 | 14,090 | 13,828 | 13,828 |
  | p99, µs | 109 | 125 | 153 | 151 | 1,044 | 14,221 | 13,828 | 13,828 |

- **Reproduced before the fix by a test** (`scans.rs`). Two rounds each left the device idle 80 ms, woke it with a
  4 KiB read held 14 ms, then read half a mebibyte awake in 2 ms. Every read taught it:

  ```text
  thread 'unnamed-1' (3145019) panicked at shoal-core/src/server/scans.rs:1412:17:
  the device learned that a mebibyte costs 32211206 ns: its wakes taught it
  ```

  A mebibyte read awake took about 4 ms there.

## The fix

**No read that may be waking a solid state device teaches it what a byte costs** (`scans.rs`: `WAKE_GAP`,
`TablePace::place`, `end_place`, `add_busy`).

1. **A read placed on an idle device may be waking it** when the device's scans left it idle `WAKE_GAP` (50 ms) or
   longer, and no foreground read is in flight on it.
2. **So may every read placed before the first such read ends**, since each waits for the same wake. Once that read
   ends, the device has answered awake, and reads placed after it teach.
3. **A waking read is charged and counted busy as any read is.** Its take from the share, its place among the reads
   in flight and the busy time a node's figures show are unchanged. But the window learns time only while a read not
   waking the device is in flight, and bytes only from such reads.
4. **A rotational disk is never taken to be waking** (`TablePace::with_wakes`, from `devices::probe` as a device's
   pace is made, or every device under `SHOAL_TEST_ROTATIONAL`). A disk leaves no power state in milliseconds, and its
   scans' reads after any idle are seeks the share must see.

The test above passes after it: the two wakes taught nothing, and the mebibyte read awake taught about 4 ms.

**Measured on titan** (2026-12-11), X21's pages leg on the fix (`e7a35dc1`, lab `5c43a9c5`), day-major SSD and mixed
layouts, four rounds each, the `performance` governor, the tmdb node and maintenance timers held
([shoal-spike-scan/results/i467](../../../../shoal-spike-scan/results/i467/README.md)):

- Every round's check set about 90 index and 80 map reads aside as wakes, and taught the SSD 32 to 38 ns a byte,
  where it taught 942 before.
- Archived covering pages, one in flight, read **23,230 entries a second** [22,972, 27,827] on the mixed layout and
  **25,292** [25,087, 25,533] on the SSD layout: **0.918** of it, where M27's exit again read 0.068 (624 against 9,224).
- Both layouts' covering pages are now held at the share: the SSD busy about 75 ms a second for them at 34 to 35 ns a
  byte.

## Alternatives rejected

- **Turning the lab's power states off** (`pm_qos_latency_tolerance_us` 0 on the 970 EVOs), with no change to Shoal.
  Every titan and hyperion baseline would move, and any host on a drive that sleeps would keep the mis-learning.
  Decided with the user (2026-12-11). [Tuning](../../operations/tuning.md#if-a-node-scans-while-it-takes-writes) says
  what the power states cost.
- **Each read's time capped at some multiple of its window's median.** It cuts outliers of any cause, but fails once
  half a window's reads are wakes, as a page of whole rows on a disk can make them.
- **A read after the gap taught, if a paced take waited just before it.** The form put to the user (2026-12-11) kept
  such reads, so that a disk paced at its share, about 100 ms between reads, still learns. Building it showed the
  flaw: an SSD whose cost was ever learned too high would be paced far enough apart to sleep, and every one of its
  reads would teach a wake again, this item's trap. A disk is told apart by the kernel's rotational flag instead.
- **A foreground read's end timestamped**, so a read after a foreground read that ended within the gap teaches. It
  puts a clock read on every foreground read of a device. Leaving such a scan read out only loses a sample, never
  teaches a wake.
- **A window that falls faster when it shows less than the cost.** It shortens the trap, but the wake still sets
  the first window after every restart, and a window paced at a wake's cost still takes seconds to read.

## Invariants to uphold

- ~~**A read that may be waking a solid state device teaches it nothing**~~ **A read of a wake a solid state device
  answered slower than twice its learned cost teaches it nothing**, nor any read of a wake while no cost is learned
  ([Resolved #488](scan-cost-unlearned-past-a-wake.md)): not its time, not its bytes. It is still charged, placed and
  counted busy.
- **A read placed beside a waking read waits for the same wake**, and is taken for waking until the first ends.
- **A rotational disk's every scan read teaches**, after any idle.
- **Idle is the scans' and the foreground's in flight**: a scan read's placement after the device's last scan read
  ended `WAKE_GAP` ago, with no foreground read in flight on it. Nothing else a node does to the device is seen.
- [Resolved #449](scan-cost-taught-by-device-bytes.md)'s invariants hold: what teaches is charged the same bytes, and
  every read a scan's page makes holds a place while it is in flight.

## Still open

- **A wake is told by a gap, not seen.** A drive whose power states begin under 50 ms, or a sleep the node's other I/O
  ended, is taught or not by this guess. The 970 EVO's states began between 50 and 120 ms. ~~A read the gap took for a
  wake taught nothing, however it answered.~~ Since [Resolved #488](scan-cost-unlearned-past-a-wake.md) a wake is judged
  by the time its opening read took: one answered within twice its learned cost teaches. Before it, a share that binds
  spaced its reads past the gap, so a cost learned too high from anything took every read that would have unlearned it
  for a wake, this item's trap the other way round (M27's side cluster read whole rows beside the cell at a quarter of
  its rate).
- **A dense scan's first read after a long pause on a disk** still teaches its seek, as it should, and a cold disk's
  spin-up, which takes seconds, would teach it too. No lab disk spins down.
- **Device figures a device at a time.** A node's figures still carry only its dearest device's cost (`cost_ps`), the
  disk's on a mixed layout, which is why this was not seen in the node's own figures. Filed in
  [todos](../todos.md#a-nodes-scan-figures-a-device-at-a-time).
- **A learned cost still outlives the scans that taught it**, as [#449](scan-cost-taught-by-device-bytes.md#still-open)
  says, and still falls a quarter of the way a window.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_read_that_wakes_its_device_teaches_it_nothing` (`scans.rs`) | Two wakes of 14 ms beside a mebibyte read awake in about 4 ms teach the device that a mebibyte costs 32 ms |
| `a_wake_holds_the_reads_placed_during_it_and_no_more` (`scans.rs`) | Does not build: the rule's placement, the reads placed during a wake, a foreground read saying the device is awake, and a disk's reads always taught are what it holds |

## Related

- [F128](../../features/device-time-pace.md), a device's share and its learned cost.
- [Resolved #449](scan-cost-taught-by-device-bytes.md), what a read teaches its device, and [#443](ordered-index-paced-by-its-own-device.md)
  and [#445](scan-map-reads-paced-by-their-device.md), the device an index's and a map's reads are paced on.
- [M27's exit again](../../future-work/scans/m27-exit-again.md#the-pages-leg), which found it, and
  [W43](../../future-work/scans/latency-levels.md), which asks whether a pace should bind while nothing else uses its
  device.
