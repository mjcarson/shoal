# O198: a page past a shard's scan places waits on the shard, measured in process

## What was measured

[O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) was filed
fixing [item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md): since that fix a shard's scan class sheds
a page that finds it full, and a freed place is held for the scan of its principal shed there longest ago until that
scan asks again, after a client's shed wait that doubles from 2 to 250 ms. It was to be taken only once the idle places
were measured costing a scan's rate. M27's exit again had read 106 covering pages a second at sixteen ordered scans in
flight on europa's SSD against 642 at one, a figure no one had read for this.

Planned with the user on 2026-12-10:

- **The gate.** Build the queue in the same session only if, resident, sixteen scans at once read under 0.8 times the
  pages a second of two at once, at the medians of four rounds.
- **The door.** A lone principal may fill the queue, and a page finding it full displaces the page ranked last where
  it ranks ahead of it.
- **The before and after** in process on europa only, no lab run.

## How it was run

- **The harness** is [`what_scans_past_a_shards_places_read`](../../../shoal/tests/ordered_pages.rs), ignored:
  - a standalone node of one shard at its default two scan places, the shard kept off physical cores 0 to 7, so on
    cpu 8, clear of the tmdb node's cpus 0 to 7, 16 and 23, and the client on cpus 12 to 14 (cpu 15 is reef's);
  - 64 sensors of 100 days, rows of about a hundred bytes, on the Optane (`/optane/o198`);
  - each unit of work a fresh ordered scan of one sensor's 100 days, one page and one scan identity, the sensors taken
    in turn, 1, 2, 4, 8 and 16 of them at once (`buffer_unordered`), as X21's pages leg asks them;
  - two ways: covering pages, the index's entries alone, and whole rows; and two states: resident, and after a
    restart at a node memory of one byte with every partition evicted;
  - 10 s an arm, the arms' order turned by the round, a second's rest between arms.
- **The runs** are [`inproc.sh`](inproc.sh): one process a run, its rounds inside it, the sides alternating by run.
  Nothing on the host was changed: the tmdb node and reef.service ran on, and the governor was europa's `powersave`.
- **The report** is [`report.py`](report.py): each arm's pages a second, page p50 and p99, and sheds, the median over
  every round of a side with the range in brackets.
- The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o198/inproc/`.

## The gate (before O198, `48887fa2`)

Four rounds in one process, 2026-12-10 04:38 to 04:54.

| State | Way | 2 at once, pages a second | 16 at once, pages a second | 16 over 2 | 16's page p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | covering | 26,166 [25,487, 26,605] | 16.6 [14.8, 20.4] | 0.0006 | 2.02 s |
| resident | whole rows | 7,923 [7,905, 7,936] | 13.8 [13.0, 15.9] | 0.0017 | 1.90 s |
| archived | covering | 25,254 [24,661, 25,739] | 18.9 [15.5, 19.8] | 0.0007 | 2.02 s |
| archived | whole rows | 519 [496, 533] | 11.2 [11.0, 11.7] | 0.0217 | 2.02 s |

Past the places the class is idle but for a page's turn: at 8 and 16 at once nearly every shed is a turn's (1,354 of
1,383 a 10 s arm at 16, resident covering), the page p50 is a quarter to one and a half seconds, and the pages a second
are those of two places each taken a few times a second. At 4 at once it is caught half way: 6,922 resident covering
pages a second, about a quarter of two's, its p99 17.6 ms. The gate held by more than three orders of magnitude.

## Before and after (`48887fa2` and `92bf6b5e`)

The sides were run A B B A on 2026-12-10 05:14 to 05:45, each run a process of two rounds, so four rounds a side. The
binaries are each commit's release `ordered_pages` test binary, built one after the other in the repository's
`target/`. Medians over the four rounds, the range in brackets; the whole table is `report.py`'s output over
`inproc/ab`.

**Pages a second at 16 at once, and 16 over 2 taken within each round**

| State | Way | Before | After | 16 over 2, before | 16 over 2, after |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | covering | 18.4 [16.7, 18.7] | 35,345 [35,163, 35,483] | 0.0007 [0.0006, 0.0007] | 1.338 [1.316, 1.365] |
| resident | whole rows | 12.9 [11.5, 14.0] | 8,466 [8,451, 8,467] | 0.0016 [0.0015, 0.0018] | 1.065 [1.064, 1.079] |
| archived | covering | 17.5 [17.3, 18.5] | 32,392 [32,272, 32,571] | 0.0007 [0.0007, 0.0007] | 1.317 [1.301, 1.349] |
| archived | whole rows | 12.6 [12.0, 14.4] | 469 [464, 493] | 0.0269 [0.0255, 0.0296] | 0.945 [0.902, 1.007] |

**At and below the places nothing moved.** At 1 and 2 at once every figure's ranges overlap: resident covering 13,275
and 13,209 pages a second at one, 25,474 [25,322, 25,834] and 26,479 [25,766, 26,842] at two; archived whole rows
469 [467, 486] and 509 [467, 515] at two. No page is shed and none queued there, and a get or a write takes nothing of
the queue.

**Past them the places stay busy.** With the queue, more pages at once read more until the class is busy: resident covering pages read 31,251 a second at 4 (before 7,204 [5,086, 14,519]), 34,320 at 8
(before 25.5) and 35,345 at 16, and resident whole rows 8,644, 8,630 and 8,466. Where a device's share binds, archived
whole rows read 482, 474 and 469, its pace; before, 248, 17 and 12.6.

**The tail past the queue.** Sixteen scans on two places and a queue of eight leave six shed at the queue's door, about
8,900 a 10 s arm (resident covering, `Shed full`), each asking again after the client's shed wait. So the page p99 at
16, against the p50 at 2:

| State | Way | Before | After |
| --- | --- | ---: | ---: |
| resident | covering | 28,780 times [23,008, 30,708] | 44.3 [43.2, 45.3] (3.26 ms) |
| resident | whole rows | 9,032 [7,008, 10,016] | 19.0 [18.8, 19.0] (4.74 ms) |
| archived | covering | 24,278 [22,155, 26,274] | 41.6 [40.9, 42.9] |
| archived | whole rows | 424 [396, 563] | 7.8 [7.8, 7.9] |

O198 asked at most 16 times, twice a fair turn, and missed it; what is left is filed as
[O220](../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait).

**Item 446's six paced scans** ([`scans_past_a_shards_places_are_served_in_turn`](code:shoal/tests/ordered_pages.rs::scans_past_a_shards_places_are_served_in_turn), one place a shard, a ceiling of
64 KiB a second) read in 42.1 s before and after: their pace binds, about 1.9 MB at 64 KiB a second.

**Not measured:** the queue's own figures (`queued`, `placed_ahead`, `queue_displaced`, `queued_us`) are not printed by
the harness, which was committed before they existed, so the A/B runs one binary of each commit's; the integration rows
read them. On the lab, nothing, as the user chose: the queue adds work only to a scan's page that finds its class full.
