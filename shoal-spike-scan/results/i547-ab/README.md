# Item 547's loop poll budget on the lab: before and after

The A/B of [Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md) on hyperion, taken on
2026-12-29 at `dde43714` (the fix's commit), as the resolved page's *Performance* quotes it. The runs are in
`../shoal-benchmarks/shoal-spike-scan/results/i547-ab/`.

## How it was run

- **One build, three confs.** `shoal-workload` was built once at `dde43714` in its own target dir
  (`target/lab/i547/znver1`) with `RUSTFLAGS="-C target-cpu=znver1"` and
  `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, sha256 `b25a1061f4606240777aa30c39885cbd1793cdcf33460eaac6cc09b875b4785d`.
  The sides differ only by `storage.loop_poll_budget` in their conf:
  - `before` sets `null`, the loop's queue's preempt timer alone, as before the fix (`conf-before.yml`);
  - `after` sets `100us`, the default (`conf-after.yml`);
  - `b250` sets `250us` (`conf-b250.yml`).
- **The host.** hyperion is a Zen1 with 4 cores and 8 threads, and its 970 EVO under `/opt/shoal`, wiped before each
  run. The governor was at `performance`, the tmdb node stopped, and locked memory unlimited. Each run took two
  shards on cpus 2 and 4 (`exclude_cores: [0, 3]`) and its client on cpus 6 and 7; the cluster arm's client took
  0, 1, 6 and 7, since its control thread needs cpu 0. One `ps -L` a arm in the first round showed it so.
- **The script.** `../i547-ab-host.sh` ran in a system unit on hyperion
  (`sudo systemd-run --uid=mcarson -p LimitNOFILE=524288`). It turned the sides' order by round, so each pair went
  first in half the rounds, and put the governor and the node back on every way out.
- **The rounds.** The arms were `macro/insert_unsorted`, `macro/grid/unsorted/r50/1024`, `macro/get_resident` and
  `macro/cluster/overhead/nodes/1`, at `--scale full`, eight rounds (`runs/`). Eight more rounds of
  `macro/get_resident` alone followed (`runs-get/`, rounds 9 to 16), since its p99 was higher after in seven of the
  first eight pairs. Every run took 3 to 10 s, short of the 970 EVO's change of flush (Resolved #351). No run failed,
  and every shard registered its buffers.
- **The holds.** Each hold of hyperion's tmdb node alone stayed under the cluster's 30 minute grace (item 508), and
  `status` read 3 of 3 up after. The first QUICK pass ran in a user unit, which hyperion's user manager stopped
  with the ssh session that started it (no lingering) before its trap could run. The node stayed stopped and the
  governor at `performance` for 11 minutes, until they were put back by hand. The QUICK pass ran again in a system
  unit (`runs-quick/`, one round). From `host-changes.txt`:

```text
2026-12-29T20:09:10Z hyperion: shoal-tmdb stopped (was active)
2026-12-29T20:09:10Z hyperion: governor performance (was schedutil)
2026-12-29T20:20:07Z hyperion: governor schedutil (restored by hand: the quick unit was stopped with its session)
2026-12-29T20:20:07Z hyperion: shoal-tmdb started (restored by hand)
2026-12-29T20:21:11Z hyperion: shoal-tmdb stopped (was active)
2026-12-29T20:21:11Z hyperion: governor performance (was schedutil)
2026-12-29T20:22:35Z hyperion: governor schedutil
2026-12-29T20:22:35Z hyperion: shoal-tmdb started
2026-12-29T20:23:18Z hyperion: shoal-tmdb stopped (was active)
2026-12-29T20:23:18Z hyperion: governor performance (was schedutil)
2026-12-29T20:34:15Z hyperion: governor schedutil
2026-12-29T20:34:15Z hyperion: shoal-tmdb started
2026-12-29T20:35:16Z hyperion: shoal-tmdb stopped (was active)
2026-12-29T20:35:16Z hyperion: governor performance (was schedutil)
2026-12-29T20:38:48Z hyperion: governor schedutil
2026-12-29T20:38:48Z hyperion: shoal-tmdb started
```

## The europa sweep that picked the default

Before the lab, `europa-sweep.sh` ran on europa with the `europa-conf-*.yml` confs. It used a native release
`shoal-workload` with the fix in the tree, two shards on cores 8 and 9, the client on 12 and 13, and storage on the
Optane, beside europa's tmdb node and reef, so it is a guide and no A/B. It ran eight rounds of inserts, the r50 grid
arm and resident gets at `null`, 100, 250 and 500 µs, the budgets' order turned by round. Every budget was within
noise of `null`, so the shortest, 100 µs, is the default; the resolved page's *Performance* has its table. Its runs
are in `../shoal-benchmarks/shoal-spike-scan/results/i547-ab/europa-sweep/`.

## Before against after, eight rounds

`python3 -I shoal-spike-scan/results/m24-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/i547-ab/runs`.
A difference is a result only where the ranges are apart.

### macro_cluster_overhead_nodes_1

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 5780 [5717, 5813] | 5749 [5724, 5817] | 0.995 | within | 8 |
| read p50 us | 213 [207, 220] | 213 [213, 223] | 1.001 | within | 8 |
| read p99 us | 479 [454, 531] | 492 [479, 506] | 1.027 | within | 8 |
| read mean us | 230 [223, 240] | 230 [228, 237] | 1.000 | within | 8 |
| write p50 us | 10785 [10762, 10895] | 10834 [10703, 10963] | 1.005 | within | 8 |
| write p99 us | 17338 [16990, 19690] | 17407 [17129, 19730] | 1.004 | within | 8 |
| write mean us | 10267 [10223, 10383] | 10289 [10195, 10374] | 1.002 | within | 8 |

### macro_get_resident

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 53411 [50966, 56883] | 52298 [44219, 54282] | 0.979 | within | 8 |
| get p50 us | 270 [245, 296] | 274 [251, 349] | 1.016 | within | 8 |
| get p99 us | 670 [478, 851] | 906 [583, 983] | 1.353 | within | 8 |
| get mean us | 275 [257, 292] | 285 [271, 342] | 1.034 | within | 8 |

### macro_grid_unsorted_r50_1024

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 8036 [7827, 8267] | 8068 [7778, 8183] | 1.004 | within | 8 |
| read p50 us | 178 [174, 181] | 175 [173, 181] | 0.981 | within | 8 |
| read p99 us | 406 [394, 437] | 419 [382, 504] | 1.033 | within | 8 |
| read mean us | 190 [187, 191] | 189 [183, 200] | 0.997 | within | 8 |
| write p50 us | 7010 [6726, 7065] | 6930 [6871, 7192] | 0.989 | within | 8 |
| write p99 us | 14804 [13396, 16479] | 15039 [14625, 16359] | 1.016 | within | 8 |
| write mean us | 7337 [7118, 7507] | 7325 [7239, 7592] | 0.998 | within | 8 |

### macro_insert_unsorted

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 25294 [20290, 31822] | 37834 [33024, 45007] | 1.496 | apart | 8 |
| insert p50 us | 96359 [79558, 188858] | 54343 [46001, 63351] | 0.564 | apart | 8 |
| insert p99 us | 605226 [451833, 706045] | 487186 [398278, 618484] | 0.805 | within | 8 |
| insert mean us | 161675 [126423, 201109] | 107114 [88018, 122449] | 0.663 | apart | 8 |

**Inserts are the result:** at the 100 µs default a saturated insert arm ran 1.50 times as many operations a second,
37,834 [33,024, 45,007] against 25,294 [20,290, 31,822], its p50 0.56 of before and its mean 0.66, all apart. A burst
of inserts never drains the queue, so without the budget each write's log I/O waited the loop's queue's 100 ms timer
a step, and the client's window of writes waited with it. Nothing else is apart.

## Before against 250 µs, eight rounds

### macro_cluster_overhead_nodes_1

| figure | before median [range] | b250 median [range] | b250 / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 5780 [5717, 5813] | 5747 [5681, 5792] | 0.994 | within | 8 |
| read p99 us | 479 [454, 531] | 471 [445, 519] | 0.984 | within | 8 |
| write p99 us | 17338 [16990, 19690] | 18678 [17362, 20009] | 1.077 | within | 8 |

### macro_get_resident

| figure | before median [range] | b250 median [range] | b250 / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 53411 [50966, 56883] | 53705 [51008, 55892] | 1.006 | within | 8 |
| get p99 us | 670 [478, 851] | 825 [653, 954] | 1.231 | within | 8 |

### macro_grid_unsorted_r50_1024

| figure | before median [range] | b250 median [range] | b250 / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 8036 [7827, 8267] | 8023 [7846, 8075] | 0.998 | within | 8 |
| read p99 us | 406 [394, 437] | 402 [377, 536] | 0.990 | within | 8 |
| write p99 us | 14804 [13396, 16479] | 15029 [14227, 16086] | 1.015 | within | 8 |

### macro_insert_unsorted

| figure | before median [range] | b250 median [range] | b250 / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 25294 [20290, 31822] | 39874 [27442, 45069] | 1.576 | within | 8 |
| insert p99 us | 605226 [451833, 706045] | 491039 [399263, 556074] | 0.811 | within | 8 |

## Resident gets, sixteen rounds

The first eight rounds' get p99 at 100 µs was 1.35 times before's, its ranges within, and higher in seven of eight
pairs. In the eight rounds after it was 0.79 times, 628 µs [525, 1,099] against 798 [523, 1,027]. All sixteen:

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 52557 [48668, 56883] | 51568 [44219, 55299] | 0.981 | within | 16 |
| get p99 us | 737 [478, 1027] | 849 [525, 1099] | 1.152 | within | 16 |

| operations a second | 52557 [48668, 56883] | 53841 [46402, 55977] | 1.024 | within | 16 |
| get p99 us | 737 [478, 1027] | 774 [520, 954] | 1.050 | within | 16 |

Each round's get p99 in µs, before / after / b250:

- r1: 851/933/768
- r2: 684/968/653
- r3: 805/983/845
- r4: 655/917/804
- r5: 812/583/780
- r6: 514/760/954
- r7: 478/896/901
- r8: 570/822/851
- r9: 523/525/807
- r10: 1027/1099/725
- r11: 869/631/520
- r12: 957/559/876
- r13: 790/876/746
- r14: 589/624/760
- r15: 570/596/562
- r16: 805/929/702

At 100 µs the p99 was higher than before's in 13 of 16 pairs, by 2 µs to 418, and at 250 µs in 7 of 16. Neither
side's range is apart from before's, so by the rule it is no result. It is filed as
[O256](../../../docs/src/appendix/optimizations.md#o256-a-resident-gets-p99-at-the-loops-100-µs-poll-budget-higher-in-13-of-16-paired-rounds-on-a-zen1),
since a sign that often one way is worth pricing.
