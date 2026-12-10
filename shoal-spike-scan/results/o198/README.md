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
