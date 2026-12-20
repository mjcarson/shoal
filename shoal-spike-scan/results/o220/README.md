# O220: a shard's place queue bound by how fast it drains, measured in process

## What was measured

[O220](../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)
was filed by [O198](../o198/README.md)'s measurement, the criterion of its own O198 missed. Since O198 a shard queued
four scan pages a place, and a page finding the queue full was shed at its door. It asked again after the client's
least shed wait of 2 ms, which is 27 pages' time at 74 µs. So sixteen fresh ordered scans on one shard of two places
read a page p99 of 3.26 ms, 44 times the p50 at two at once.

Planned with the user on 2026-12-19:

- **The bound by drain.** The queue holds as many pages as it drains in the client's least shed wait
  ([`SCAN_SHED_WAIT_LEAST`](code:shoal-proto/src/shared/protocol/scan/frames.rs::SCAN_SHED_WAIT_LEAST), 2 ms), never under four a place nor over 32. Its drain is the mean time between pages placed
  from it while it held more. A client wait kept short could not serve, since tokio's timer waits in whole
  milliseconds. The door saying how long would have needed a wire, and met the same timer.
- **The before and after** in process on europa only, as O198's was, with an arm at 32 at once past O198's sixteen.

## How it was run

- **The harness** is O198's [`what_scans_past_a_shards_places_read`](../../../shoal/tests/ordered_pages.rs), ignored,
  which since `4179fa32` prints the place queue's figures beside each arm: the pages queued, those displaced at its
  door, and their microseconds waiting. Its setup is O198's:
  - one standalone shard at its default two scan places, kept off physical cores 0 to 7, so on cpu 8;
  - the client on cpus 12 to 14 (cpu 15 is reef's);
  - 64 sensors of 100 days on the Optane (`/optane/o220`);
  - each unit a fresh ordered scan of one sensor's days, its entries (covering) or its whole rows (rows), resident and
    after a restart that evicts every partition (archived);
  - 1, 2, 4, 8, 16 and 32 at once, 10 s an arm.
- **The runs** are [`inproc.sh`](inproc.sh), O198's with the arm at 32: A B B A on 2026-12-19, 23:22 to 23:57, each run
  a process of two rounds, so four rounds a side. Nothing on the host was changed: the tmdb node and reef.service ran
  on, and the governor was europa's `powersave`.
- **The binaries** are each commit's release `ordered_pages` test binary, built one after the other in the
  repository's `target/`: before at `4179fa32` (sha256 `33cf656f…`), after at `b88f5411` (`7428348b…`).
- **The report** is [`report.py`](report.py), its whole output [`ab-report.md`](ab-report.md). The raw runs are in
  `../shoal-benchmarks/shoal-spike-scan/results/o220/inproc/ab/`.

## Before and after

**Past the places, taken within each round against 2 at once:** pages a second over two's, and the page p99 over two's
p50. Medians of four rounds with their range; *apart* says whether the two sides' ranges are disjoint.

| State | Way | At once | Over 2, before | Over 2, after | p99 over 2's p50, before | p99 over 2's p50, after | Apart |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| resident | covering | 16 | 1.374 [1.350, 1.395] | 1.459 [1.422, 1.526] | 46.0 [45.6, 47.3] | **9.0** [8.5, 9.3] | both |
| resident | covering | 32 | 1.302 [1.269, 1.319] | 1.424 [1.386, 1.449] | 50.7 [50.6, 52.1] | **19.4** [19.2, 19.7] | both |
| resident | rows | 16 | 1.073 [1.063, 1.089] | 1.107 [1.104, 1.120] | 20.4 [20.2, 20.4] | **12.0** [11.4, 12.0] | both |
| resident | rows | 32 | 1.018 [1.006, 1.028] | 1.070 [1.061, 1.077] | 43.3 [42.5, 43.5] | **29.1** [28.5, 29.5] | both |
| archived | covering | 16 | 1.342 [1.335, 1.353] | 1.441 [1.405, 1.465] | 45.7 [45.0, 46.5] | **9.3** [9.1, 9.4] | both |
| archived | covering | 32 | 1.268 [1.258, 1.273] | 1.385 [1.359, 1.406] | 51.0 [50.5, 51.5] | **20.0** [19.2, 20.0] | both |
| archived | rows | 16 | 0.816 [0.741, 0.882] | 0.858 [0.819, 0.917] | 7.9 [7.8, 7.9] | 7.9 [7.9, 7.9] | neither |
| archived | rows | 32 | 0.810 [0.740, 0.882] | 0.857 [0.818, 0.917] | 19.1 [19.0, 19.2] | 19.2 [18.7, 19.2] | neither |

**The door's sheds an arm** (`Shed full`, the shard's), and the page p99:

| State | Way | At once | Shed full, before | Shed full, after | p99 before | p99 after |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 16 | 8,887 [8,701, 9,035] | 0 | 3,257 µs | 638 µs |
| resident | covering | 32 | 39,613 [39,388, 39,702] | 0 | 3,594 µs | 1,367 µs |
| resident | rows | 16 | 13,479 [13,462, 13,521] | 0 | 4,599 µs | 2,692 µs |
| resident | rows | 32 | 33,693 [33,612, 33,731] | 18,955 [18,717, 19,123] | 9,716 µs | 6,553 µs |
| archived | rows | 16 | 6,707 [6,627, 6,797] | 6,678 [6,589, 6,725] | 34.9 ms | 34.8 ms |

## What it shows

- **Past the places, no page waits out a shed it need not.** At sixteen at once, a queue of 71 µs covering pages
  drains far more than sixteen in 2 ms, so all sixteen wait their turn in it and none is shed. The page p99 is 9.0
  times two's p50, where O198 asked at most 16, and 46.0 before. Whole rows read 12.0 against 20.4. At 32 at once the
  covering pages still fit, every one queued, at 19.4 times against 50.7.
- **A queue that drains slower than a shed waits still sheds.** Whole rows at 32 at once are shed about 19,000 times an
  arm, where before they were shed 33,700. A page of 225 µs at two places places one every 112 µs or so, so the queue
  holds about seventeen. A page past that waits its client's 2 ms, about what the seventeen ahead of it take, as the
  bound means. Its p99 is 29.1 times, under twice a fair turn (32).
- **Where a device's share binds, nothing moves.** An archived whole-row page takes about 4.4 ms at two at once, so the
  queue drains under eight in 2 ms and keeps O198's eight. Sheds, rates and tails are the same within their ranges.
- **The rate past the places rose a little.** At sixteen the resident covering pages read 1.46 times two's against
  1.37, and at 32 1.42 against 1.30, ranges apart: a page that waited out a shed wait was a slot idle in the client.
- **The p50 at sixteen rose**, 394 µs against 342 for covering pages and 1,653 against 1,230 for whole rows. Before,
  six of the sixteen were away waiting out their shed wait, so the ten on the shard waited behind fewer. Every page
  now waits its turn behind fifteen, and none waits a shed wait.
- **At and below the places nothing moved:** at 1 and 2 at once every figure's ranges overlap, and nothing is queued.
  Resident covering pages at 8 at once read 36,859 a second against 35,731, 3% more with ranges apart, where neither
  side sheds and the queue holds what it held. Archived covering pages at 8, and whole rows at 8 both ways, overlap.
  No cause in the change is known: a page placed from the queue reads the clock once on both sides.

**Not measured:** `queue_peak`, which the harness does not print, so the bound reached is inferred from the sheds; on
the lab, nothing, as the user chose. Only a page that finds its shard's class full does any work the change adds, and
that work is its placement's mean taking one interval.
