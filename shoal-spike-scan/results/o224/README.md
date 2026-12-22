# O224: a scan's poll ends by its own clock

[O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)
gives a scan's step a clock: once its shard's last io poll is `scans.poll_budget` past (40 µs by default, `null` for
the timer alone), the step asks glommio for a preemption that holds until the next io poll (`glommio::yield_if_past`,
the fork's `ff55577`), so a get whose readiness landed meanwhile is reaped before any queue runs again. Built at
`22e9d4c6`; the predictions were committed before any run ([predictions.md](predictions.md)), the third lab side added
after the in-process runs and before the lab's.

## In process: page_holds on europa

Item 471's set-up at `22e9d4c6` (2026-12-22): the shard on cpu 8 alone (`PAGE_HOLD_EXCLUDE_CORES=0,...,7`), the harness
under `taskset -c 9-14`, storage on the Optane, mimalloc at a purge delay of 100 ms, governor powersave, europa's tmdb
node running on its own cpus. One archived 64 MiB partition in records of 1 MiB, its pages back to back for 8 s beside
a resident cell's gets on the same shard, by an admin walk's whole page (`walk`) and by a client's pages of 1,000 rows
(`client`). Four runs with the timer alone and 40 µs alternating A B B A by run ([page-holds.md](page-holds.md)), then
two runs of a sweep, 0 to 80 µs in opposite orders ([page-holds-sweep.md](page-holds-sweep.md)). Every output is in
`../shoal-benchmarks/shoal-spike-scan/results/o224/page-holds*/`.

| Path, figure | Timer alone | 40 µs | Ranges |
| --- | --- | --- | --- |
| Walk, merge polls past 100 µs a run | 1,302 [1,301, 1,302] | 0 [0, 0] | disjoint |
| Walk, longest merge poll | 157 [152, 167] µs | 90 [84, 93] µs | disjoint |
| Walk, long polls with a get across their end | 1,258 [1,257, 1,260] | 0 | disjoint |
| Walk, gets across a long poll's end, p50 | 656 gets, 260 µs | none | |
| Walk, every get beside, p99 | 49 [48, 51] µs | 53 [53, 54] µs | disjoint |
| Walk, pages beside the gets | 31 | 31 | |
| Client, merge polls past 100 µs a run | 729 [697, 739] | 226 [194, 679] | disjoint |
| Client, task polls past 100 µs a run | 42 [31, 47] | 1 [0, 1] | disjoint |
| Client, long polls with a get across their end | 705 [675, 712] | 173 [168, 579] | disjoint |
| Client, those gets' p99 | 254 [253, 300] µs | 192 [190, 198] µs | disjoint |
| Client, every get beside, p99 | 70 [70, 71] µs | 96 [87, 98] µs | disjoint |
| Client, every get beside, max | 706 [672, 754] µs | 658 [623, 753] µs | overlapping |
| Client, pages beside the gets | 774 [731, 774] | 774 [731, 774] | overlapping |

**The sweep** (two runs a budget, the median and its range):

| Budget | Walk polls past 100 µs | Walk p99 | Client long polls with a get | Client p99 | Client max |
| --- | --- | --- | --- | --- | --- |
| Timer alone | 1,302 | 48 [47, 48] µs | 780 [723, 837] | 70 [69, 70] µs | 755 [715, 795] µs |
| 20 µs | 0.5 [0, 1] | 54 [53, 54] µs | 319 [135, 503] | 69 [69, 69] µs | 648 [626, 669] µs |
| 40 µs | 0 | 54 [53, 54] µs | 480 [459, 501] | 97 [97, 97] µs | 604 [562, 646] µs |
| 60 µs | 773 [762, 784] | 52 [51, 52] µs | 178 [152, 204] | 74 [73, 75] µs | 876 [681, 1,070] µs |
| 80 µs | 1,270 [1,269, 1,271] | 50 [49, 50] µs | 162 [140, 184] | 70 [70, 70] µs | 646 [625, 667] µs |

**What it shows.**

- **A walk page's long polls end at the budget.** Every one was two records' looks, not one as item 471 read it: a
  look takes about 58 µs on europa (a poll's longest at 40 µs, 82 to 102 µs over six runs, is a look's own length,
  since a poll holds one at least), and the timer, 100 µs from the last io poll, fired inside the second. At 20 or 40
  µs a poll ends at its first look; at 60 the second look starts about half the time, and at 80 as at the timer. So
  O225's premise, a look of about 120 µs, does not hold on europa; a Zen1 look is not measured.
- **A client page's long polls with a get fall by three quarters in most runs, and what is left is O223's.** Every
  merge poll left past 100 µs is a page's cut and its look together (fit 64 µs, look 45), with no step between, and
  the task's long polls fall to none or one, a chunk's serialize alone at 102 to 105 µs. The count is bimodal at 40
  µs, 168 to 177 in three runs and 459 to 579 in three, and the sweep's other budgets scatter as widely.
- **A get still waits for two polls, now shorter ones** (O242). glommio gives a queue that wakes the active queues'
  least vruntime plus one, so a get reaped at the io poll after its arrival waits for the scan queue's next whole poll
  first. Beside a walk page at the timer alone 650 to 656 gets were in flight across the ends of 1,257 to 1,260 long
  polls, about two each, at 258 to 263 µs p50. Under the budget the second poll is a budget and an item long.
- **More gets meet a scan poll.** Every get's p99 rose: beside walk pages 49 to 53 µs at 20 and 40 µs, and beside
  client pages from 70 µs to 87 to 98 at 40 µs alone, where 20, 60 and 80 µs left it at 69 to 74. The waits past 100 µs
  are fewer and shorter, but gets back to back are more often behind a scan poll of 40 to 100 µs. Both are inside W7's
  read clause, `alone + 0.1 ms` (35 µs alone). Why 40 µs and not 20 beside client pages is not established: the
  client path's long polls are bimodal at 40 µs, and a closed loop of gets at about 29 µs each and a page's items of
  15 to 106 µs may fall into step at one budget and not at another.
- **The scan's own pages did not slow**: 31 walk pages and 731 to 774 client pages in each 8 s window on both sides,
  each page's cost on its shard's cpu within its range.

**Against the predictions** ([predictions.md](predictions.md)): 1 was wrong for the walk path, whose long polls were two
looks and ended, and partly right for the client's, which kept its cut-and-look polls; 2 held (the task's long polls 42
to 1); 3 was wrong, the gets across a long poll's end fell from 656 to none beside walk pages and to a quarter beside
client pages; 4 was wrong, every other get's p99 rose on both paths; 5 held, no page lost.

## On the lab: a full scan's rate beside the cell

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1` (2026-12-22, 03:23 to 06:17 UTC): one build at `22e9d4c6`, znver1 and one
codegen unit (`x16-node` sha256 `34f7dec29d71a73a…`), for every side, twelve rounds in the order A B C C B A A B C C B
A, each a fresh `m23` cluster of europa, titan and hyperion preloaded and restarted, then Big's capture: Big scanned
beside the cell (`rw50/b1/scan`), the cell alone, Big alone and Keyword alone. Side A ran `scans: {poll_budget: null}`
(the timer alone), B `40us` (the default) and C `20us`, each side's line confirmed in its capture. The script held
tmdb, the maintenance timers and the governors at `performance` and put them back; `reef.service` ran throughout on
cpu 15; `verify` found every host identical to its snapshot after. The captures are in
`../shoal-benchmarks/shoal-spike-scan/results/o224/cluster/m23/`; [cluster-report.md](cluster-report.md) is
`ab-report.py big` for each pair of sides and [lab-polls.py](lab-polls.py)'s table of each member's long scan polls.

| Figure, median [range] of four rounds | A, timer alone | B, 40 µs | C, 20 µs |
| --- | --- | --- | --- |
| Big's whole scan beside the cell, s | 26.55 [25.8, 27.5] | 26.55 [25.7, 26.7] | 26.15 [25.9, 26.9] |
| The cell's read p99 beside the scan, ms | 3.04 [2.845, 3.177] | 2.877 [2.843, 2.953] | 2.903 [2.871, 3.045] |
| The cell's inserts a second beside the scan | 1,717 [1,661, 1,929] | 1,724 [1,695, 1,748] | 1,720 [1,708, 1,733] |
| The cell's insert p99 beside the scan, ms | 32.47 [30.99, 33.53] | 32.4 [31.49, 33.15] | 31.84 [31.76, 32.37] |
| Big alone, partitions a second over its arm | 150,600 [149,600, 153,600] | 151,700 [150,100, 152,200] | 153,000 [151,100, 153,500] |
| Big alone, a Zen1 member's partitions a second | 42,540 [41,330, 43,440] | 42,410 [42,260, 42,440] | 42,810 [42,230, 42,910] |
| Big alone, node cpu ms a 1,000 partitions over its arm | 13.09 [12.9, 13.21] | 13.11 [13.09, 13.14] | 13.1 [13.02, 13.12] |
| Keyword alone, partitions a second over its arm | 612,900 [503,800, 635,900] | 531,300 [523,200, 625,000] | 577,900 [514,800, 624,200] |
| Big alone, titan's and hyperion's merge polls past 100 µs a 10,000 | 1,134 and 1,162 | 430 and 432 | 392 and 392 |
| Big alone, titan's and hyperion's task polls past 100 µs a 10,000 | 5,740 and 5,796 | 770 and 772 | 493 and 528 |
| Big alone, europa's merge and task polls past 100 µs a 10,000 | 360 and 624 | 221 and 23 | 211 and 9 |
| Beside the cell, titan's and hyperion's task polls past 100 µs a 10,000 | 6,197 and 6,314 | 1,082 and 1,176 | 751 and 828 |
| Keyword alone, europa's and hyperion's merge polls past 100 µs a 10,000 | 408 and 1,743 | 459 and 1,858 | 455 and 1,862 |
| Keyword alone, titan's and hyperion's task polls past 100 µs a 10,000 | 1,108 and 1,143 | 116 and 123 | 82 and 82 |

No figure of the scan's rate, the cell's or the cpu a partition costs has disjoint ranges between any two sides. Every
member's long scan polls fell, every range apart: a Zen1 member's task polls past 100 µs beside Big alone by seven
eighths at 40 µs and more at 20, its merge polls by three fifths. A poll the budget ends is one more io poll, and B and
C made 2.5 and 3.3 times A's task polls on a Zen1 member alone at no cost the rate shows.

**Keyword's long merge polls rose.** Scanned alone, Keyword's merge polls past 100 µs a 10,000 rose on europa from 405
to 409 a round to 450 to 472 on B and 451 to 458 on C, and on hyperion from 1,521 to 1,753 to 1,832 to 1,890, every
range apart; titan's overlapped. Its task polls past 100 µs fell by nine tenths, so its long polls together are about as
many: what holds a small-row page's merge poll past 100 µs once its tasks end at the budget is not attributed
([O243](../../../docs/src/appendix/optimizations.md#o243-a-small-row-scans-long-merge-polls-rise-about-a-tenth-under-o224s-budget)). Keyword's own rate is bimodal on every
side, about 504,000 to 537,000 partitions a second at 11.1 to 11.6 ms of node cpu a 1,000 or 612,000 to 636,000 at 9.5
to 9.9: A had three rounds in the faster mode, B one and C two, so its medians differ by the count of rounds in each
mode, not by the budget.

**The default.** The rule written before the rounds ([predictions.md](predictions.md)): the budget with the lower cell
read p99 beside the scan, its scan no more than 3% longer than A's; at a tie of ranges, 40 µs stays. B's read p99 and
C's overlap (2.843 to 2.953 against 2.871 to 3.045 ms), so 40 µs stays the default.

## The predictions judged

| # | Prediction | Held? |
| --- | --- | --- |
| 1 | The long merge polls are about as many, held by a single item | **No** beside walk pages: each was two looks and ends at one, 1,302 to none. In part beside client pages: 729 to 226, the rest a page's cut and look in one poll (O223) |
| 2 | The task's long polls fall, none held but by `chunk` | **Yes**: 42 to 1, a chunk's serialize alone |
| 3 | The gets across a long poll's end are about as many and wait as long | **No**: 656 gets to none beside walk pages, 705 long polls with a get to 173 beside client pages, their p99 254 to 192 µs |
| 4 | Every other get's tail falls beside client pages, not beside walk pages | **No**: it rose on both, 49 to 53 µs and 70 to 96 µs, inside W7's read clause |
| 5 | The pages' rate falls by no more than a few percent | **Yes**: 31 = 31 walk pages and 774 = 774 client pages in the window |
| 6 | Big's whole scan beside the cell no more than 3% longer on B, or the ranges overlap | **Yes**: 26.55 s on both |
| 7 | Big alone loses up to 5% on B | **Yes**, and nothing lost: 151,700 against 150,600 partitions a second, overlapping |
| 8 | The cell's read p99 beside the scan does not rise on B | **Yes**: 2.877 against 3.04 ms, overlapping |
| 9 | C as 6 and 7 against A | **Yes**: 26.15 s against 26.55; Big alone 153,000 against 150,600 |
| 10 | The cell's read p99 no higher on C than on A or B | **Yes**: 2.903 ms, overlapping both |

## Files

- [predictions.md](predictions.md): written before the runs.
- [report.py](report.py): `page_holds`' outputs a path and budget, median and range
  (`python3 -I shoal-spike-scan/results/o224/report.py <dir>`); [page-holds.md](page-holds.md) and
  [page-holds-sweep.md](page-holds-sweep.md) are its reports.
- [lab-polls.py](lab-polls.py): each lab member's scan polls past 100 µs a side; [cluster-report.md](cluster-report.md)
  holds its table and `ab-report.py big` for each pair.
- The outputs and captures: `../shoal-benchmarks/shoal-spike-scan/results/o224/` (`page-holds/`,
  `page-holds-sweep/`, `cluster/`).
