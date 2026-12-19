# O219: a thread's purge spends from a budget, measured in process and on the lab

## What was measured

[O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget) is what
[O195](../o195/README.md) left: mimalloc v2 returns every expired range of a due segment at once, inside whatever
allocation or free touches it. A shard's polls then carry bursts of `madvise(MADV_DONTNEED)` of 1 to 2.5 ms, and
no setting of mimalloc's bounds them. Started 2026-12-18 at the user's "Start O219". The plan: build the budget in a
fork of `libmimalloc-sys` beside the repo, measure it in process against today's 100 ms purge with O195's harness,
then **stop for the user's choice** before it goes on to the lab's cell or into any node's unit.

**The fork** is `../libmimalloc-sys`: 0.1.44 as published (`fb5f641`), then `a3dc725` and `996af4d`, entered
through `[patch.crates-io]`. With `MIMALLOC_PURGE_BUDGET` unset, every purge is mimalloc 2.2.4's own. Set, in µs:

- A thread's budget is its own time, renewed at `MIMALLOC_PURGE_BUDGET_SHARE` percent of the thread's time (25
  unless set).
- A thread returns its own due segments in **episodes**. One starts only once the budget has renewed whole, and
  spends it in one go.
- Each return is a piece of at most 2 MiB that crosses no huge page's boundary. Its size is what is left of the
  budget at what a 64 KiB unit's return has cost the thread lately (until `51a7662`, which prices a call and a unit
  apart: [below](#priced-per-call-and-per-unit-the-forks-51a7662-the-users-choice)).
- What is left once the budget is spent stays due on its segment. The segment goes on the thread's list of purges
  owed, which the thread's later page frees and allocations pay as the budget renews.
- An arena's purge pass runs as mimalloc makes it, and its time is spent from the budget.
- The fork's `tests/purge_budget.rs` holds all of it, in release and under `--features debug`.

**The gates** are O195's, the user's: no burst past 500 µs in any round, and bursts past 100 µs at most a quarter of
`d100`'s, at the medians. O219 adds a second: at a node memory under the run's peak, partitions evicted for memory
at most 5% above `d100`'s, and no check past the floor that `d100` did not have.

[The predictions](predictions.md) were written before any round.

## How it was run

- **The harness** is [`inproc.sh`](inproc.sh), O195's with the budget's sides, over
  [`what_a_merge_holds`](../../../shoal/tests/merge_holds.rs). It runs a cluster of one in the test's process: four
  shards kept off cores 12 to 15, new 1 KiB partitions at 256 in flight, a 10 s warmup and a 30 s window, on the
  Optane, at a node's 6 GiB unless `MERGE_HOLD_NODE_MEMORY` says otherwise. O195's bpftrace script
  ([`o195-bursts.bt`](../o195-bursts.bt)) traces every shard's returns, and joins returns less than 20 µs apart into
  one burst.
- **The sides.** Every side runs `MIMALLOC_PURGE_DELAY=100` and `MIMALLOC_GENERIC_COLLECT=1000000`, as deployed.

  | Side | Budget | Share |
  | --- | --- | --- |
  | `d100` | none: mimalloc's own purge, every node's today | |
  | `b50` | 50 µs | 25% |
  | `b25` | 25 µs | 25% |
  | `b50s50` | 50 µs | 50% |

- **One binary**, built at `1fdb7797` with the fork at `996af4d` (sha256 `a8deda3525d25d76…`). Each run's
  output shows mimalloc's version and every option it took. [The report](inproc-report.md) checks them against the
  side, and every run matched.
- **The runs**, each round's order of sides moving on by one, with 20 s between runs. All ran on europa on
  2026-12-18, with `shoal-tmdb` and the maintenance timers held and the `performance` governor. `reef.service`
  ran throughout, on cpu 15.

  | Run | Sides | Rounds | Node memory | When (UTC) |
  | --- | --- | --- | --- | --- |
  | `quick-a3dc725` | d100, b50, b25 | 1 of 8 s | 6 GiB | 17:20 to 17:22, the fork at `a3dc725` |
  | `quick` | d100, b50, b25 | 1 of 8 s | 6 GiB | 17:27 to 17:28 |
  | `runs` | d100, b50, b25 | 4 | 6 GiB | 17:29 to 17:42 |
  | `pressed` | d100, b50 | 4 | 4 GiB | 17:42 to 17:51 |
  | `pressed2` | d100, b50, b50s50 | 6 | 4 GiB | 17:52 to 18:12 |

## What the quick pass changed

At `a3dc725` a spent budget trickled. The thread returned one unit each time a little of its budget came back, a few
µs apart, and the tracer joined those runs into bursts. At 25 µs, 8 bursts passed 100 µs, the longest 269 µs, of
which the thread spent 54 µs returning memory. `996af4d` made returns come in episodes, and its quick pass had b50 at
no burst past 100 µs (the longest 75 µs) and b25 at one: a single 320 KiB return the kernel took 115 µs over.
[The predictions](predictions.md#changed-after-the-quick-pass-before-any-round) say so, written before any round.

## What it found

Medians, with each side's range in brackets. [The report](inproc-report.md) has every figure.

### At 256 in flight, a node's 6 GiB, four rounds a side

| Figure | `d100` | `b50` | `b25` |
| --- | ---: | ---: | ---: |
| bursts past 100 µs a run | 235 [228, 240] | **2.5** [1, 6] | **8** [3, 14] |
| bursts past 500 µs a run | 9 [5, 13] | 0 [0, 0] | 0 [0, 0] |
| longest burst, µs | 1,270 [1,007, 1,574] | 202.5 [106, 245] | 254.5 [158, 433] |
| its returns | 66 [34, 115] | 1 [1, 1] | 1 [1, 1] |
| returns a second | 271.8 [257.1, 289.3] | 341.2 [313.8, 348.5] | 379.5 [361.2, 402.8] |
| MiB returned a second | 68.75 [68.06, 78.66] | 44.37 [40.26, 45.44] | 36.17 [33.46, 41.37] |
| process's minor faults a second | 13,312 [12,167, 14,396] | 8,857 [8,296, 10,037] | 7,997 [6,662, 10,697] |
| TLB shootdowns sent a second | 558.1 [435.2, 696.8] | 473.2 [444.9, 532.1] | 555.8 [431, 744.7] |
| resident at the window's end, MiB | 6,464 [6,336, 6,935] | 6,589 [6,239, 6,861] | 6,736 [6,532, 7,088] |
| inserts a second | 113,536 [109,565, 123,207] | 115,635 [107,049, 121,248] | 117,142 [111,988, 125,138] |
| insert p99, ms | 7.95 [7.142, 8.189] | 7.97 [7.497, 8.258] | 7.602 [7.235, 7.848] |

- **Both budgets meet the burst gate**, b50 at 0.011 of `d100`'s bursts past 100 µs and b25 at 0.034, with none
  past 500 µs in any round. The longest in any round was 245 µs at b50 and 433 µs at b25.
- **What is left is single returns.** Every burst past 100 µs on a budget's side is one `madvise` of 64 KiB to
  448 KiB that the kernel took that long over. No budget splits one call, and `d100`'s longest single return (210.5 µs
  [104, 254]) is as long. b25 makes more returns than b50, so it meets more of them.
- **Less is returned, for less churn.** b50 returned 35% fewer bytes a second than `d100`, b25 47% fewer. Their
  resident sets ended 2% and 4% higher, within the ranges, and their faults fell by a third: a range due for return
  is used again before the budget reaches it, so it is neither returned nor faulted back.
- **Inserts and their tails** are unchanged, every range overlapping.

### At a node memory of 4 GiB, `pressed` and `pressed2` pooled, ten rounds a side

| Figure | `d100` | `b50` |
| --- | ---: | ---: |
| bursts past 100 µs a run | 347 [292, 400] | **3** [0, 7] |
| bursts past 500 µs a run | 31.5 [26, 45] | 0 [0, 0] |
| longest burst, µs | 1,997 [1,256, 2,744] | 141.5 [100, 215] |
| returns a second | 405.4 [314.1, 451] | 629.5 [570.5, 723.6] |
| MiB returned a second | 112 [92.97, 135.7] | 106.6 [98.39, 126.8] |
| TLB shootdowns sent a second | 458.1 [366.8, 508.3] | 608.4 [549.1, 682.4] |
| partitions evicted for memory a run | 2,632,089 [2,138,579, 3,396,479] | 2,785,157 [2,451,282, 3,263,576] |
| eviction passes a run | 11 [8, 13] | 12 [10, 14] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,875 [3,398, 4,138] | 3,666 [3,405, 3,821] |
| resident at its peak, MiB | 4,117 [4,060, 4,217] | 4,094 [4,060, 4,158] |
| inserts a second | 117,766 [111,280, 124,848] | 118,166 [109,579, 124,723] |

- **The burst gate holds under pressure**: b50 at 0.009 of `d100`'s, the longest 215 µs in any round.
- **The eviction gate is not told apart.** Pooled, b50 evicted 1.058 times `d100`'s median, past the 5% the gate
  allows. Alone, `pressed` read 1.253 and `pressed2` 1.026. b50's range lies wholly inside `d100`'s, so no
  difference was measured either way, as the predictions said four rounds might not tell 5% apart. No side had a
  check past the floor, and b50's resident set ended lower than `d100`'s.
- **`b50s50`** (`pressed2` only, six rounds): bursts past 100 µs 7 [4, 11], the longest 223 µs; evicted 0.999 times
  `d100`'s median (2,679,776 [2,308,074, 3,299,578]), with 11.5 passes against 11.5. A share of 50% lets a thread spend
  twice the time returning memory while it owes.
- **Its cost** is more, smaller returns: 1.55 times the returns a second and 1.33 times the TLB shootdowns sent, at
  the same bytes a second.

## Against the predictions

| Prediction | Found |
| --- | --- |
| `d100` near O195's: 200 to 260 past 100 µs, the longest 1.0 to 2.5 ms | Held: 235, the longest 1.0 to 1.6 ms |
| b50 at most 30 past 100 µs, b25 at most 15, none past 500 µs | Held: 2.5 and 8, none |
| The longest held by an arena's purge pass | **Missed**: single returns, as long as `d100`'s |
| MiB returned a second within 10% | **Missed**: 35% and 47% fewer at 6 GiB, for churn not returned; 5% fewer under pressure |
| Returns a second up to 2 and 3 times | Held: 1.26 and 1.40 times |
| TLB shootdowns sent up to 1.5 and 2 times | Held at 6 GiB: 0.85 and 1.00 times; under pressure b50 1.33 times |
| Resident within 5% | Held: 2% and 4% higher, within the ranges; under pressure lower |
| Inserts within 5%, p99 within 10% | Held |
| Evictions under pressure within 5% | **Not told apart**: 1.058 pooled, ranges wholly overlapping |
| No check past the floor | Held |

## On the lab's cell (2026-12-18, the user's choice)

The user chose to take b50, at the default share, to the lab's reference cell. [The lab predictions](lab-predictions.md)
were written and committed before any round (`7a3c3559`).

- **The cell:** O194's cell alone (`../m23-lab.sh`, `CELL_ONLY=1`, `rw50,insert100`), eight side-rounds a leg,
  A B B A A B B A, each on M23's side cluster bootstrapped fresh on europa, titan and hyperion. The cell's first
  100,000 rows are preloaded, and each arm is warmed 100 s and measured 120 s.
- **One build for both sides,** at `7a3c3559` (node `e07d1808…`), the fork at `996af4d`.
  - Side A is today's unit.
  - Side B takes `MIMALLOC_PURGE_BUDGET=50` through the lab's drop-in.
  - `env.txt` showed the budget on every node of side B's rounds and on none of side A's, in both legs.
- **Every node traced** through the cell's arms by O195's tracer (`ALLOCTRACE=1`, `o195-bursts.bt`), its first run
  on the lab. [`lab-alloc-report.py`](lab-alloc-report.py) reads it over each arm's measured window.
- **When:**
  - a quick pass at 20:05 UTC;
  - the 6 GiB leg from 20:11 to 21:29;
  - the leg at 1350 MiB a node from 21:30 to 22:48.
- **The hosts:**
  - The tmdb node, the timers and the governors were held and put back.
  - Every host was identical to its snapshot after each leg.
  - `reef.service` was untouched.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `lab-quick/`, `lab/` and `lab-pressed/`.
The reports at 6 GiB are [the cell](lab-report.md), [beyond the rows](lab-overhead-report.md) and
[the returns](lab-alloc-report.md). At 1350 MiB they are [the cell](lab-pressed-report.md),
[beyond the rows](lab-pressed-overhead-report.md) and [the returns](lab-pressed-alloc-report.md). Medians over the four
side-rounds a side, the range beside each.

### The bursts were cut on every host

Bursts of returns past 100 µs over a side-round's two measured arms (240 s):

| Host | 6 GiB, 100 ms | 6 GiB, b50 | B / A | 1350 MiB, 100 ms | 1350 MiB, b50 | B / A |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| europa | 45 [38, 49] | 0 [0, 0] | 0.000 | 106 [86, 110] | 1 [0, 2] | 0.009 |
| hyperion | 253 [244, 261] | 33.5 [28, 42] | 0.132 | 190.5 [161, 198] | 35.5 [27, 57] | 0.186 |
| titan | 237.5 [229, 258] | 37.5 [34, 48] | 0.158 | 179 [176, 196] | 43 [37, 58] | 0.240 |

| Longest burst a side-round, µs | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| 6 GiB, 100 ms | 1,087 | 4,084 | 4,498 |
| 6 GiB, b50 | 79 | 251 | 740 |
| 1350 MiB, 100 ms | 1,805 | 2,964 | 2,825 |
| 1350 MiB, b50 | 125 | 419 | 278 |

- **At 100 ms a Zen1 shard returns in long runs.** Runs reached 150 returns back to back, 3.5 to 6.5 ms at 6 GiB, with
  44 to 59 past 500 µs a side-round.
- **The bursts left with the budget are single returns.** Every burst of side B's past 500 µs in either leg was one
  64 KiB return the kernel took 0.5 to 1.2 ms over, on titan and hyperion, except one. That one was on europa under
  pressure: five returns of 34 MiB in 1,069 µs, larger than any budgeted piece. It took a path the budget does not split,
  an arena's purge or a segment returned whole.

### What it cost: memory, on the Zen1 hosts

| Figure, B / A (ranges disjoint?) | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| 6 GiB, resident loaded | 1.029 (no) | 1.114 (yes) | 1.117 (yes) |
| 6 GiB, resident at rest | 1.028 (no) | 1.113 (yes) | 1.116 (yes) |
| 6 GiB, beyond rows and indexes, insert100 | 1.025 (no) | 1.268 (yes) | 1.256 (yes) |
| 6 GiB, MiB returned a second, rw50 / insert100 | 0.967 / 1.048 | 0.513 / 0.585 | 0.630 / 0.595 |
| 1350 MiB, partitions evicted over both arms | 1.118 (no) | 1.121 (yes) | 1.245 (yes) |
| 1350 MiB, evicted a thousand rows acked, insert100 | 1.009 (no) | 1.293 (yes) | 1.349 (yes) |
| 1350 MiB, floor checks in insert100, A / B | 5,247 / 5,246.5 | 0 / 1,246 | 167 / 935.5 |

- **At 6 GiB, titan and hyperion held about 180 MiB more** with the budget: 1,592 against 1,774 MiB loaded on
  hyperion and 1,588 against 1,773 on titan. That is 11 to 12%, the ranges disjoint, and still so 60 s after the arms.
  europa held 2.9% more, within its range. No node evicted on either side.
- **Under pressure the extra memory became evictions.** The Zen1 hosts evicted 12 to 25% more partitions over both
  arms. hyperion checked its floor in insert100 on side B, 1,246 times a side-round, and never on side A.
- **What a client sees did not move.**
  - Inserts a second were within 1%.
  - The insert p99 read 0.988 to 1.015.
  - The get p99 read 1.047 at 6 GiB and 1.065 under pressure, within the criterion's 1.10.
  - The get p99.9 read 1.050 and 1.053, not told apart.

### Why: a Zen1 return's cost is its call's, not its bytes'

| Per return at 6 GiB, every traced second | europa, 100 ms | europa, b50 | Zen1, 100 ms | Zen1, b50 |
| --- | ---: | ---: | ---: | ---: |
| mean size | 870 KiB | 240 KiB | 450 KiB | 104 KiB |
| mean time | 15.7 µs | 7.2 µs | 31 µs | 18 µs |
| time a 64 KiB unit | 1.1 µs | 2.0 µs | 4.3 µs | 11 µs |

- **The call costs, not the bytes.** Fitted over side A's seconds, whose returns vary widely in size:
  - a return on titan or hyperion costs 20 to 25 µs a call and 0.7 to 1.2 µs a 64 KiB unit;
  - one on europa costs 15 µs a call and next to nothing a unit.

  The call's cost is most likely its TLB shootdown, which waits on every cpu the node's threads run on.
- **The fork learns one cost, a unit's** (`unit_ns`, each piece's time over its units), from its own pieces.
  - On a Zen1 host its pieces are small, so the call's cost lands on few units. It reads as about 11 µs a unit, and the
    next pieces are sized smaller again.
  - A 50 µs episode there buys two calls of about 100 KiB, where one call of up to 2 MiB would fit.
- **So side B returned less, and the rest stayed resident.** On titan and hyperion it returned 0.51 to 0.63 of side
  A's MiB a second at 6 GiB, and 0.74 to 0.83 under pressure.
- **It made far more returns, and each risks a slow one.** Its returns a second were 1.75 to 4.7 times side A's, and
  on a Zen1 host each one risks the 0.5 to 1.2 ms single returns above.

### O219's lab criteria

| Criterion | Reading | Met |
| --- | --- | --- |
| 6. At 6 GiB, each host's resident set, loaded and at rest, at most 5% above side A's | europa 1.029 and 1.028; hyperion 1.114 and 1.113 and titan 1.117 and 1.116, disjoint | no |
| 7. At 6 GiB, no node evicts for its memory on side B | none on either side | yes |
| 8. Both legs: inserts a second within 5%, insert and get p99 within `max(1.10 ×, + 0.1 ms)` | rates 0.992 to 1.004; insert p99 0.988 to 1.015; get p99 1.047 and 1.065 | yes |
| 9. At 1350 MiB, each host's evictions over both arms at most 5% above side A's, and no floor check where side A's rounds made none | 1.118, 1.121 and 1.245; hyperion checked its floor in insert100 on side B alone | no |
| 10. Both legs: each host's bursts past 100 µs at most a quarter of side A's | 0.000, 0.132 and 0.158 at 6 GiB; 0.009, 0.186 and 0.240 under pressure | yes |

### Against the lab predictions

| Prediction | Found |
| --- | --- |
| 1. `env.txt` shows each side's setting | Held |
| 2. Side A bursts on every host, the Zen1 longest past 1 ms | Held: 3.5 to 6.5 ms at 6 GiB |
| 3. The burst criterion met on every host, every burst of B's past 500 µs a single return | Held, except one burst of five returns on europa under pressure |
| 4. B's returns 1.1 to 1.6 times; TLB sent up to 1.5 times; MiB returned and faults the same or lower | **Missed**: returns 1.75 to 4.7 times, and TLB sent up to 2.03 times, on europa. Held: MiB returned lower (0.51 to 0.83 on Zen1) and faults lower (0.66 to 0.74 on Zen1) |
| 5. At 6 GiB, resident within 3% | **Missed** on the Zen1 hosts: 11 to 12% |
| 6. No eviction at 6 GiB | Held |
| 7. Rates and p99s within 2%; get p99.9 the same or lower | Rates and insert p99 held. Get p99 1.047 and 1.065, past 2% but within the criterion. Get p99.9 1.05, not told apart |
| 8. Under pressure, evictions within 5% | **Missed**: 1.118 to 1.245 over both arms, disjoint on the Zen1 hosts |
| 9. Under pressure, resident the same within 2% | **Missed**, narrowly: 0.960 to 1.045, none told apart |
| 10. europa checks its floor on both sides, titan and hyperion on neither | Held for europa (5,247 a side-round). **Missed** for the Zen1 hosts: in insert100, titan checked on both sides and hyperion on side B alone |

## Priced per call and per unit (the fork's `51a7662`, the user's choice)

The lab's first cell found the flaw was the piece's price, and the user chose to fix it before any unit sets the budget.
The fork's `51a7662` learns a return's cost as two parts: a call's part, whatever the return's length, and a 64 KiB
unit's part past it.

- **The fit.** The two parts are a least-squares fit over the thread's returns, each weighed down by 31/32 at every
  later one, so the fit reads about the thread's last 32 returns. It is seeded at 15 µs a call and 1 µs a unit.
- **Outliers.** A return is taken as at most twice what the price says it costs, so one slow call moves the price by
  under a tenth.
- **One length.** Returns that spread their units by less than two either way cannot split the cost. While they do,
  the price keeps its split, scaled to what they took.
- **A piece** is what the tokens left pay for past one call, at a unit's part each, up to the next huge page's
  boundary. A whole budget always returns one unit, and tokens that pay for no unit past a call return none.
- On a Zen1 host at 50 µs this is one piece of about 30 units where the old price made two of one or two.

The fork's tests grew to 12, five of them the price's, and pass in release and under mimalloc's debug checks
(eight runs and five). [The predictions](predictions.md#the-fork-priced-per-call-and-per-unit-51a7662-before-any-round)
were committed before any round (`2197b3f7`).

### In process, on europa (2026-12-18, 23:10 to 23:45 UTC)

Run as before, with `d100` and `b50` alone, at the tree's `2197b3f7` and the fork at `51a7662` (sha256
`4f2bd4aa09bf53ed`, then `2b0052e4cb8ce5cb` once rebuilt). A third run, `prices`, ran the old price beside both
in the same session. That side, `xb50`, is the same settings run by a binary built with the fork at `996af4d`
(`83e604c3fd046043`), through `inproc.sh`'s new `ALT_BIN`. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o219/inproc-priced/`. The reports are [6 GiB](inproc-priced-report.md),
[4 GiB](inproc-priced-pressed-report.md) and [the two prices](inproc-prices-report.md).

**Europa was noisier than in the first pass.** At 6 GiB `d100`'s TLB shootdowns taken rose from 1,302 a second to
2,496 and 3,303 (`runs` and `prices`). Its insert p99.9 rose from 12 ms to 31 and 25 ms, and its longest merge poll
from 24 ms to 76 and 97 ms. Single 64 KiB
returns past 100 µs were common on every side.

reef's unit sat at its `MemoryHigh` (1.9 of 2 GiB, 2.7 GiB of it swapped) for part of the evening, and kworkers ran
on the shards' cpus. The 4 GiB rounds ran on a calmer host, `d100`'s insert p99.9 there at 11 ms as in the first
pass.

| At 6 GiB, four rounds a side, `prices` | `d100` | `b50`, new price | `xb50`, old price |
| --- | ---: | ---: | ---: |
| bursts past 100 µs a run | 214.5 [180, 229] | **23.5** [19, 35] | 22.5 [13, 28] |
| bursts past 500 µs a run | 18 [15, 24] | 0 [0, 0] | 0 [0, 0] |
| longest burst, µs | 1,934 [1,463, 2,288] | 257 [245, 373] | 340 [198, 492] |
| returns a second | 240.7 [214.4, 264.8] | **245.1** [229.6, 256.2] | 332.4 [305.8, 364.2] |
| MiB returned a second | 65.87 [58.87, 79.85] | 46.99 [39.9, 51.78] | 41.71 [38.18, 46.97] |
| a return's mean size, KiB | 280 | 196 | 128 |
| TLB shootdowns sent a second | 1,550 [1,261, 1,877] | **1,179** [855, 1,876] | 1,598 [1,194, 1,650] |
| process's minor faults a second | 19,074 [17,738, 19,817] | 13,160 [12,243, 17,102] | 16,135 [13,472, 17,025] |
| resident at the window's end, MiB | 6,696 [6,446, 6,926] | 6,430 [6,288, 6,775] | 6,848 [6,359, 6,941] |
| inserts a second | 118,105 [111,287, 123,995] | 111,553 [108,204, 118,198] | 119,378 [108,155, 122,910] |
| insert p99, ms | 7.584 [7.321, 8.044] | 8.059 [7.794, 8.284] | 7.78 [7.195, 8.123] |

- **The price does not move the bursts.** In one session both prices made 0.11 of `d100`'s bursts past 100 µs, none
  past 500 µs. The rise from the first pass's 2.5 is the host's: what is left past 100 µs is single returns the kernel
  was slow on, and each episode can meet one.
- **The new price makes fewer, larger returns.** It made 0.74 of the old price's returns a second and 0.74 of its TLB
  shootdowns sent. Each return was 1.5 times as large, and the new price returned 1.13 times the MiB a second.
  Its returns a second were `d100`'s, 1.02 times.
- **Its resident set ended 0.94 of the old price's**, and 0.96 of `d100`'s, the ranges overlapping.
- **Inserts and the insert p99** read 0.94 and 1.06 of `d100`'s, the ranges overlapping, in a session whose own
  `d100` rounds spread 11%.

| At 4 GiB, four rounds a side, `pressed` | `d100` | `b50`, new price |
| --- | ---: | ---: |
| bursts past 100 µs a run | 401.5 [289, 447] | **7.5** [7, 9] |
| bursts past 500 µs a run | 29 [18, 47] | 0 [0, 0] |
| longest burst, µs | 2,399 [1,715, 3,625] | 143 [129, 159] |
| returns a second | 455.2 [365.2, 561.1] | 432.2 [379.7, 454.8] |
| MiB returned a second | 129.5 [107.8, 156.7] | 113.7 [86.61, 117] |
| TLB shootdowns sent a second | 514.3 [409.4, 616.4] | 476 [417.1, 744.1] |
| partitions evicted for memory a run | 2,885,116 [2,425,434, 3,472,763] | **2,838,228** [2,732,645, 3,564,362] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at its peak, MiB | 4,089 [4,052, 4,115] | 4,110 [4,079, 4,208] |
| inserts a second | 118,716 [113,684, 121,196] | 120,390 [116,412, 124,988] |

- **Both gates hold under pressure.** Bursts past 100 µs were 0.019 of `d100`'s, the longest 159 µs. Evictions were
  0.984 of `d100`'s, where the old price's pooled rounds read 1.058, and no side checked its floor.
- **Its returns came down to `d100`'s.** Returns a second were 0.95 of `d100`'s, where the old price's were 1.55,
  and its TLB shootdowns sent 0.93, where the old price's were 1.33.

The first set at 6 GiB (`runs`, `d100` and `b50` alone, in the noisiest stretch) had `b50` at 0.154 of `d100`'s
bursts past 100 µs. One of its rounds held a single 64 KiB return of 537 µs, past the in-process gate's 500 µs,
which no budget can split, `d100`'s longest single return that evening being 340 µs. Its resident set ended 1.033 of
`d100`'s, the ranges overlapping.

#### Against the predictions

| Prediction | Found |
| --- | --- |
| Bursts past 100 µs at most a quarter of `d100`'s, and at most 30 | The quarter held: 0.154, 0.110 and 0.019. **At most 30 missed** in the noisiest set, 35.5, with the old price at 22.5 in the next |
| None past 500 µs in any round | Held under pressure and in `prices`. **Missed** once in `runs`: one 64 KiB return of 537 µs |
| Returns a second 1.0 to 1.2 times `d100`'s | Held: 1.09 and 1.02 at 6 GiB, 0.95 under pressure |
| A return's mean size at least twice the old 133 KiB, near `d100`'s | **Missed** at 6 GiB: 196 KiB, 1.5 times the old price's in the same session. Near `d100`'s under pressure: 269 against 291 KiB. A piece ends where its due run ends, and europa's runs in process are short |
| MiB returned a second 0.75 to 1.0 times `d100`'s at 6 GiB | **Missed** narrowly: 0.69 and 0.71, the old price at 0.63 |
| TLB shootdowns sent at most 1.1 times | Held in `prices` (0.76) and under pressure (0.93). **Missed** in `runs`: 1.23 |
| Resident within 3% at 6 GiB | Not told apart: 1.033 and 0.960, the ranges overlapping |
| Inserts within 5%, insert p99 within 10% | Held in `runs` and under pressure. In `prices` inserts read 0.945, the ranges overlapping |
| At 4 GiB, evictions within 5% | Held: 0.984 |
| At 4 GiB, no check past the floor | Held |

## On the lab's second cell (2026-12-19, the fork priced per call and per unit)

The same cell, legs and tracing as the first, to measure the fork's `51a7662` on the hosts whose call is the cost.
[Its predictions](lab-predictions.md#the-second-cell-a-return-priced-per-call-and-per-unit) were committed before any
round (`63329833`).

- **One build for both sides,** at `63329833` (node `8930c0b0…`), the fork at `51a7662`. Side A is today's unit,
  side B takes `MIMALLOC_PURGE_BUDGET=50` through the drop-in. `env.txt` showed the budget on every node of side B's
  rounds and on none of side A's, in both legs.
- **When:** a quick pass from 23:54 UTC on 2026-12-18, the 6 GiB leg from 23:59 to 01:17, and the leg at 1350 MiB a
  node from 01:17 to 02:36.
- **The hosts** were held and put back, and were identical to their snapshots after each leg. `reef.service` was
  untouched.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `lab2-quick/`, `lab2/` and
`lab2-pressed/`. The reports at 6 GiB are [the cell](lab2-report.md), [beyond the rows](lab2-overhead-report.md)
and [the returns](lab2-alloc-report.md). At 1350 MiB they are [the cell](lab2-pressed-report.md),
[beyond the rows](lab2-pressed-overhead-report.md) and [the returns](lab2-pressed-alloc-report.md). Medians over the
four side-rounds a side, the range beside each.

### The bursts: cut on every host, but by less than the first cell's on the Zen1 hosts

Bursts of returns past 100 µs over a side-round's two measured arms (240 s):

| Host | 6 GiB, 100 ms | 6 GiB, b50 | B / A | 1350 MiB, 100 ms | 1350 MiB, b50 | B / A |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| europa | 48 [45, 51] | 3 [1, 6] | 0.062 | 109 [103, 123] | 9.5 [9, 10] | 0.087 |
| hyperion | 250 [220, 262] | 79 [72, 96] | 0.316 | 193.5 [182, 200] | 60 [50, 70] | 0.310 |
| titan | 245.5 [233, 263] | 74 [68, 87] | 0.301 | 162.5 [147, 175] | 62.5 [58, 83] | 0.385 |

| Longest burst a side-round, µs | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| 6 GiB, 100 ms | 1,214 | 4,568 | 4,658 |
| 6 GiB, b50 | 116 | 300 | 372 |
| 1350 MiB, 100 ms | 1,344 | 3,283 | 3,032 |
| 1350 MiB, b50 | 136 | 502 | 440 |

- **The long runs are gone again.** Side A's Zen1 shards made 176 runs of more than one return past 100 µs a
  side-round at 6 GiB, and about 54 bursts past 500 µs. Side B made 1.5 to 3 at the medians.
- **Every burst of side B's past 500 µs was a single return:** 6 at 6 GiB, all on titan and hyperion, and 7 at
  1350 MiB, one of them europa's, each of 64 KiB to 1,984 KiB.
- **But on titan and hyperion side B kept 0.30 to 0.39 of side A's bursts past 100 µs,** where the first cell's kept
  0.13 to 0.24. What is left past 100 µs is single returns, and the new price's are longer: 29 µs at the mean on a Zen1
  host, against the first cell's 18 µs. So more of them cross 100 µs.

### Memory: as in the first cell

| Figure, B / A (ranges disjoint?) | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| 6 GiB, resident loaded | 1.026 (yes) | 1.137 (yes) | 1.132 (yes) |
| 6 GiB, resident at rest | 1.025 (yes) | 1.137 (yes) | 1.130 (yes) |
| 6 GiB, beyond rows and indexes, insert100 | 1.044 (yes) | 1.282 (yes) | 1.271 (yes) |
| 6 GiB, MiB returned a second, rw50 / insert100 | 0.984 / 0.912 | 0.688 / 0.559 | 0.656 / 0.605 |
| 1350 MiB, partitions evicted over both arms | 1.048 (no) | 1.149 (no) | 1.227 (yes) |
| 1350 MiB, evicted a thousand rows acked, insert100 | 0.931 (yes) | 1.256 (yes) | 1.228 (yes) |
| 1350 MiB, floor checks in insert100, A / B | 5,246 / 5,247.5 | 0 / 1,442 | 84.5 / 1,553.5 |

- **At 6 GiB titan and hyperion held about 210 MiB more** with the budget: 1,583 against 1,800 MiB loaded on
  hyperion, and 1,583 against 1,792 on titan. That is 13 to 14%, the ranges disjoint, where the first cell read 11 to
  12%. europa held 2.6% more, disjoint but within the gate. No node evicted on either side.
- **Under pressure the Zen1 hosts evicted 15 to 23% more** over both arms, and 23 to 26% more a thousand rows acked in
  insert100, disjoint. hyperion checked its floor in insert100 on side B alone, as in the first cell, and titan's side B
  checked past side A's range.
- **What a client sees did not move.**
  - Inserts a second read 0.997 to 1.019.
  - The insert p99 read 0.959 to 0.993.
  - The get p99 read 1.029 at 6 GiB and 0.962 under pressure, and the get p99.9 0.971 and 0.950.

### Why: a Zen1 host's pieces are still small

| Per return, every traced second | europa, 100 ms | europa, b50 | Zen1, 100 ms | Zen1, b50 | Zen1, b50, first cell |
| --- | ---: | ---: | ---: | ---: | ---: |
| 6 GiB, mean size | 822 KiB | 601 KiB | 451 KiB | 246 KiB | 104 KiB |
| 6 GiB, mean time | 15.4 µs | 13.5 µs | 30.8 µs | 29.2 µs | 18 µs |
| 1350 MiB, mean size | 559 KiB | 428 KiB | 325 KiB | 182 KiB | |

- **The new price made a Zen1 return 2.4 times the first cell's, and still about half of side A's.** Over the arms'
  windows it was 131 to 138 KiB in insert100 and 357 to 421 KiB in rw50. The prediction asked for at least 400 KiB, and
  the price meant one return of about 30 units, near 2 MiB.
- **Side B's slow returns are mostly one unit.** Of side B's single returns past 50 µs on titan and hyperion at 6 GiB,
  11,781 of 19,408 were one 64 KiB unit. Side A made 3,685 such returns, so side B made 3.2 times as many, with 1.17
  times side A's returns.
- **The likely cause is the price itself, not yet read off a node.**
  - A Zen1 call alone often takes 50 µs or more, one unit included: 53 to 56% of side A's single returns past 50 µs
    were one unit.
  - Each such return teaches the price a call near the budget. A return is taken at up to twice its price, so a run of
    slow ones raises the price at every step.
  - Once a call's part reaches the budget less a unit, a whole budget buys one unit and no more.
  - Returns all of one unit no longer spread their units, so the fit keeps its split and only scales it. The price can
    stay there.
- **So side B returned less, and the rest stayed.** On titan and hyperion side B returned 0.56 to 0.69 of side A's MiB
  a second at 6 GiB. What it did not return was used again before it was returned (faults 0.65 to 0.79 of side A's) or
  held, which a node at its memory judges as resident.
- **What would settle it** is a node built to print each shard's `mi_thread_purge_figures` (`call_ns`, `unit_ns`,
  what is owed and how often an episode was cut short), as the predictions said.

### O219's lab criteria, on the second cell

| Criterion | Reading | Met |
| --- | --- | --- |
| 6. At 6 GiB, each host's resident set, loaded and at rest, at most 5% above side A's | europa 1.026 and 1.025; hyperion 1.137 and 1.137 and titan 1.132 and 1.130, disjoint | no |
| 7. At 6 GiB, no node evicts for its memory on side B | none on either side | yes |
| 8. Both legs: inserts a second within 5%, insert and get p99 within `max(1.10 ×, + 0.1 ms)` | rates 0.997 to 1.019; insert p99 0.959 to 0.993; get p99 1.029 and 0.962 | yes |
| 9. At 1350 MiB, each host's evictions over both arms at most 5% above side A's, and no floor check where side A's rounds made none | 1.048, 1.149 and 1.227; hyperion checked its floor in insert100 on side B alone | no |
| 10. Both legs: each host's bursts past 100 µs at most a quarter of side A's | 0.062, 0.316 and 0.301 at 6 GiB; 0.087, 0.310 and 0.385 under pressure | no |

### Against the second cell's predictions

| Prediction | Found |
| --- | --- |
| 1. `env.txt` shows each side's setting | Held |
| 2. Side A as the first cell's | Held: Zen1 bursts past 100 µs 250 and 245.5 a side-round at 6 GiB, the longest 4.6 ms |
| 3. The burst criterion met on every host, both legs, the Zen1 ratios at most the first cell's; every burst of B's past 500 µs a single return | **Missed** on the Zen1 hosts: 0.30 to 0.39. Held on europa (0.062 and 0.087), and every burst past 500 µs was a single return |
| 4. Returns 0.8 to 1.3 times side A's; TLB sent at most 1.2 times; a Zen1 return's mean size at least 400 KiB; MiB returned 0.75 to 1.1 times | Returns held at 6 GiB in insert100 (1.11 to 1.16) and on europa. **Missed** elsewhere on the Zen1 hosts: 1.45 to 1.70 in rw50 at 6 GiB, and 1.48 to 2.10 under pressure. TLB sent held but for titan's insert100 under pressure, 1.206, the ranges overlapping. **Missed**: the mean size, 131 to 421 KiB over the windows, and MiB returned on the Zen1 hosts, 0.56 to 0.69 at 6 GiB |
| 5. At 6 GiB, resident within 3%, beyond the rows within 5% | **Missed** on the Zen1 hosts: 13 to 14%, and 1.27 to 1.28 beyond the rows. Held on europa: 2.6% and 1.044 |
| 6. No eviction at 6 GiB | Held |
| 7. Inserts within 2%, the p99s within criterion 8's bound | Held |
| 8. Under pressure, evictions within 5% | **Missed**: 1.048, 1.149 and 1.227 over both arms, titan's disjoint |
| 9. Under pressure, resident within 2% | **Missed**: 0.958, 1.022 (disjoint) and 1.086 |
| 10. europa checks its floor on both sides; titan's and hyperion's side B within side A's range | Held for europa (5,246 and 5,247.5). **Missed** for the Zen1 hosts: hyperion 0 against 1,442, titan 84.5 against 1,553.5, past side A's most |

The predictions named this case: the mean size missed on the Zen1 hosts, so the price did not split there, and its
`call_ns` and `unit_ns` are the next thing to read.

## Reading the price (2026-12-19, the user's choice)

The user chose to read the price before choosing a fix. The second cell's node, unchanged (`63329833`, node
`8930c0b0…`, the fork at `51a7662`), calls the fork's exported `mi_purge_piece_units` out of line, so a uprobe reads
the price at every piece with no rebuild. [`o219-price.bt`](../o219-price.bt) ran on every node beside O195's tracer
(`m23-lab.sh`'s new `PRICETRACE=1`). It read:

- the price each piece was sized by;
- what the piece bought, against what its run's rest up to the next huge page could have given it;
- each episode;
- each return's time by its length.

[Its predictions](lab-predictions.md#reading-the-price-side-b-alone-traced-2026-12-19) were committed before any round
(`10c8755b`).

- **Side B alone**, the cell's two arms: a quick pass at 03:17 UTC, two side-rounds at 6 GiB from 03:19 to 03:40, and two
  at 1350 MiB from 03:40 to 04:00. `env.txt` showed the budget on every node.
- **The hosts** were held and put back, and were identical to their snapshots after each leg. `reef.service` was
  untouched.
- **Checked in process first,** one `b50` run of 30 s through `inproc.sh`'s `TRACE` (`price-check/`).

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `price-check/`, `price-quick/`, `price/` and
`price-pressed/`. The reports are [6 GiB](price-report.md) and [1350 MiB](price-pressed-report.md), by
[`lab-price-report.py`](lab-price-report.py). Medians over the two side-rounds, the range beside each.

### On titan and hyperion the price is trapped

| Side B, both arms at 6 GiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| call's part, each thread read every 10 s: p10 / p50 / p90, µs | 13.2 / 36.4 / 43.4 | 44.5 / 77.0 / 94.2 | 26.6 / 76.6 / 90.4 |
| readings at or past 45 µs | 5% | 90% | 82% |
| unit's part, p50, ns | 1 | 1 | 1 |
| whole budgets that paid for no unit past the call | 0 | 0.862 [0.831, 0.893] | 0.840 [0.837, 0.843] |
| pieces cut short of their run | 0.094 [0.075, 0.113] | 0.695 [0.671, 0.720] | 0.706 [0.696, 0.716] |
| units a piece | 8.8 [8.1, 9.5] | 1.56 [1.51, 1.62] | 1.60 [1.55, 1.66] |
| units its run's rest could have given | 9.4 [8.9, 10.0] | 7.7 [7.5, 7.9] | 8.2 [8.0, 8.3] |
| pieces priced at none, the budget spent | 0.423 | 0.491 | 0.492 |

At 1350 MiB the same, more so: 0.884 and 0.928 of whole budgets trapped on titan and hyperion, and 1.2 units a piece
where the run's rest could give 6.3 to 6.4. europa trapped none, and its pieces were 4.4 of a rest of 4.8.

| A return, by its length, as the fork's `_mi_os_purge` took it at 6 GiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| one 64 KiB unit | 23 µs (3,055) | 44 µs (22,792) | 43 µs (24,118) |
| 2 to 8 units | 22 to 27 µs | 31 to 41 µs | 31 to 39 µs |
| 32 units, a whole 2 MiB | 12 µs (977) | 28 µs (124) | 24 µs (138) |

- **Length costs nothing.** On every host a 2 MiB return cost no more than a 64 KiB one, and less on a huge page.
- **So the fit puts all of a return's cost in its call.** Every host's unit part sits at its 1 ns floor.
- **On a Zen1 host the call's part reaches the budget,** and a whole budget then buys one unit: one call for 64 KiB,
  where the run could give about 500 KiB.
- **Pieces of one length cannot split the cost again,** since their units do not spread, so the price stays there.
- **europa's call is under the budget,** so its pieces end where their runs end.

### The tracer moved what it read

| Side B on titan and hyperion | second cell, untraced | traced |
| --- | ---: | ---: |
| a return's mean size, every traced second, 6 GiB | 246 KiB | 102 KiB |
| the madvise's own mean time, the same | 29.2 µs | 23.2 µs |
| MiB returned a second, insert100 / rw50, 6 GiB | 3.3 to 3.6 / 4.5 to 5.1 | 2.6 to 2.7 / 1.9 to 2.5 |
| bursts past 100 µs over both arms, 6 GiB | 74 to 79 | 21.5 to 23.5 |

- **Each uprobe adds its own time to the return the fork times.** The fork's `_mi_os_purge` took 43 to 44 µs on a Zen1
  host where its madvise took 23 µs, so the probes add about 20 µs a return. The probes on `mi_purge_piece_units` add
  to the piece's time too. The price reads all of it, and its call part rose past the budget at nearly every piece.
- **So this read overstates how often the second cell's nodes were trapped.** Untraced, a Zen1 madvise took 29 µs at the
  mean, and the 2× clamp lets the slow ones push the price up. Its call part would sit near the 50 µs budget, trapped
  part of the time. That fits the second cell's returns of 246 KiB, between the 64 KiB a trapped piece returns and
  the 500 KiB a run's rest would.
- **What it does not change** is the mechanism. Length costs nothing on any host, so a price per unit can only cut a
  piece short of its run, never buy it more, and on a Zen1 host the call alone is about the budget.

### Against the predictions

| Prediction | Found |
| --- | --- |
| 1. On titan and hyperion the price is trapped: a quarter of readings at or past 45 µs and the p50 past 35 µs; a quarter of whole budgets trapped; a quarter of pieces cut, their units at most two thirds of their run's rest | Held, by far: 82 and 90% of readings, p50 77 µs; 0.84 to 0.93 trapped; 0.61 to 0.71 cut, their units 0.19 to 0.21 of their run's rest |
| 2. On europa: the call's p50 15 to 25 µs, under 5% trapped, under 10% cut | Trapped and cut held: none, and 0.056 to 0.094. **Missed**: the call's p50 was 36.4 µs over the 6 GiB leg's readings, under the budget |
| 3. A Zen1 return of one unit 25 µs or more, one of 32 units no more than twice that | Held: 43 to 44 µs, and 24 to 28 µs for 32 units |
| 4. Side B's own figures within the second cell's ranges | **Missed**: the probes' time, read by the price, trapped it more, as above |

## A whole run a whole budget (the fork's `5a8e0a6`, the user's choice)

After the price read, the user chose a whole run per whole budget (2026-12-19). The fork's `5a8e0a6` makes each piece its
run's whole rest up to the next huge page, never cut short:

- **A whole budget pays for one whole piece**, whatever the price reads.
- **Past it, the price decides only whether what is left pays for the next whole piece**: a call's part, and a unit's
  part for each of the piece's units. Otherwise the episode is spent.
- **Why never part of a run:** the first rule alone, a whole piece and then a priced part, began the next huge page with
  a priced piece of 3 to 4 units. That split the page and started the next episode off its boundary, so no piece was
  ever a whole 2 MiB. The fork's new test found it in its first run.

**Tests** (the fork's `tests/purge_budget.rs`, 13 passing, twice with and twice without mimalloc's `debug` checks):

| Test | What breaks if the change is reverted |
| --- | --- |
| `a_thread_priced_past_its_budget_returns_whole_runs` | A call priced at 77 µs against a 50 µs budget, as the traced Zen1 threads read theirs, must still return a whole 2 MiB. At `51a7662` the largest piece was 917,504 bytes, and 65 returns took 31 MiB back |
| `a_whole_budget_returns_its_run_and_the_rest_is_priced` | A whole budget's piece is `most` whatever the price; at `51a7662` a whole 50 µs at a 20 µs call bought 30 of 32 units |
| `a_spent_budget_leaves_the_rest_owed_and_paying_returns_it` | Now says a budget too small for any price returns one whole piece a whole budget, where it said one unit |
| `a_spent_budget_rests_until_it_is_whole_again` | Now says a spent episode's tokens pay for no whole piece more, where it said no unit past a call |

The crate's own unit tests do not build under `--features extended` alone (`mi_malloc` not in scope in
`src/extended.rs`'s test). That predates this change: it fails the same way at `51a7662`.

**In process**, one traced `b50` run of 30 s on europa (`whole-check/`, by `inproc.sh`'s `TRACE`, the hosts held and put
back, `reef.service` untouched):

| | the price read's check, `51a7662` | `5a8e0a6` |
| --- | ---: | ---: |
| pieces cut short of their run | 5.9% | 0 |
| units a piece, against its run's rest | 3.22 of 3.67 | 3.475 of 3.475 |
| whole budgets trapped | 0 | 0 |
| returns a second | 227.7 | 197.6 |
| KiB a return | 206 | 222 |
| µs a return | 16.1 | 16.9 |

By length, with the probes on: one unit 15 µs, two 13, eight 22, ten to 24 units 30 to 63 µs, and a whole huge page
11 µs. A run that splits a huge page costs more than its call on europa, so some single Zen1 returns may be longer.
europa was not trapped before, so this run shows only that the pieces now end where their runs end, and that nothing
else moved.

**The lab's third cell** is the measure: the second cell again with the fork at `5a8e0a6`. Its predictions are
[lab-predictions.md's last section](lab-predictions.md#the-third-cell-a-whole-run-a-whole-budget), committed before any
round.

## On the lab's third cell (2026-12-19, a whole run a whole budget)

The second cell again, with the fork at `5a8e0a6`: one build both sides at `9abdad55` (node `4e7181b2…`), side A today's
unit and side B `MIMALLOC_PURGE_BUDGET=50`. A quick pass came first (04:24 UTC; side B alone took the budget), then eight
side-rounds A B B A A B B A at 6 GiB (04:28 to 05:47), then eight at 1350 MiB (05:47 to 07:06). The hosts were held and
put back, and were identical to their snapshots after each leg. `reef.service` was untouched.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `lab3-quick/`, `lab3/` and `lab3-pressed/`.
The reports are:

- the cell, [6 GiB](lab3-report.md) and [1350 MiB](lab3-pressed-report.md);
- beyond the rows, [6 GiB](lab3-overhead-report.md) and [1350 MiB](lab3-pressed-overhead-report.md);
- the returns, [6 GiB](lab3-alloc-report.md) and [1350 MiB](lab3-pressed-alloc-report.md).

Each figure is B over A at the medians. A result is marked disjoint when the sides' ranges do not overlap.

### The bursts: the long ones cut on every host, but more past 100 µs on titan and hyperion

| Over both arms, a side-round | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| bursts past 100 µs, 6 GiB, A → B | 47.5 → 5.5 (0.116) | 231 → 297 (1.286) | 239.5 → 284.5 (1.188) |
| the same at 1350 MiB | 119.5 → 11 (0.092) | 171 → 157 (0.918) | 171 → 146 (0.854) |
| bursts past 500 µs, 6 GiB | 8 → 0 | 54 → 0 | 48 → 0.5 |
| the same at 1350 MiB | 44.5 → 0 | 55 → 0.5 | 53.5 → 0 |
| longest burst, 6 GiB, µs | 1,011 → 134 | 4,800 → 454 | 5,474 → 492 |
| the same at 1350 MiB | 1,435 → 164 | 2,597 → 495 | 2,637 → 423 |

- **Every side-B burst past 500 µs was a single return:** 4 at 6 GiB and 7 at 1350 MiB, the longest 661 and 683 µs.
- **Side B's bursts past 100 µs on titan and hyperion are single returns, almost all:** 3,188 of 3,198 over every
  traced second at 6 GiB. Side A's are runs of calls: 2,073 of its 3,512 are four calls or more.

### Why: on a Zen1 host a whole run passes 100 µs more often

| Zen1 returns, every traced second at 6 GiB | side A | second cell's B | third cell's B |
| --- | ---: | ---: | ---: |
| returns | 66,197 | 78,504 | 56,827 |
| KiB a return | 436 | 246 | 394 |
| µs a return, its madvise's own | 29.9 | 29.2 | 36.1 |
| single returns past 100 µs | 664 (1.0%) | 1,301 (1.7%) | 3,188 (5.6%) |

By length, side B's single returns past 100 µs:

| length | 1 unit | 2 to 8 | 9 to 16 | 17 to 31 | 32, a huge page |
| --- | ---: | ---: | ---: | ---: | ---: |
| count | 179 | 1,552 | 1,019 | 355 | 83 |
| mean | 131 µs | 130 µs | 143 µs | 171 µs | 153 µs |

At 1350 MiB the Zen1 hosts' side B made 303 KiB a return at 35.5 µs, 4.0% of them past 100 µs.

- **A return that splits a huge page costs more** on a Zen1 host. Runs of 2 to 31 units make most of side B's slow
  single returns, and in process on europa returns of 10 to 24 units took 30 to 63 µs against a huge page's 11 µs.
- **Side A pays its slow returns inside its bursts,** many calls back to back, so they count once, as one long burst.
  Side B pays each alone, inside an allocation or free, so each counts.

### Memory: closer to side A, but not within 5% on titan, and more evictions under pressure

| At 6 GiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| resident (VmRSS) loaded | 1.042 | 1.044, disjoint | 1.059, disjoint |
| resident at rest | 1.042 | 1.044, disjoint | 1.059, disjoint |
| beyond rows and indexes, insert100 | 1.065 | 1.090, disjoint | 1.120, disjoint |
| beyond rows and indexes, rw50 | 0.990 | 1.041 | 1.020 |
| MiB returned a second, insert100 / rw50 | 0.804 / 0.978 | 0.832, disjoint / 0.855 | 0.769, disjoint / 0.827 |
| faults a second, insert100 | 0.908 | 0.736, disjoint | 0.690 |

The second cell read resident at 1.026, 1.137 and 1.132. No node evicted for its memory at 6 GiB on either side.

| At 1350 MiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| partitions evicted over both arms | 1.074 | 1.187, disjoint | 1.177, disjoint |
| floor checks in insert100, A / B | 5,253 / 5,253.5 | 0 / 256.5, disjoint | 531.5 / 345.5 |
| resident loaded | 1.011 | 1.110 | 0.947 |

The second cell read evictions at 1.048, 1.149 and 1.227, and hyperion's floor checks at 0 / 1,442.

- **What side B holds is no longer its pieces,** which are whole runs of 394 KiB at the mean on Zen1.
- **It returns less than side A and faults less:** 0.77 to 0.86 of side A's MiB a second on the Zen1 hosts, and 0.69
  to 0.74 of its faults in insert100.
- **The likeliest reason is reuse before return.** A range a thread uses again before its budget reaches it is no longer
  due. So it is never returned, and it stays resident. Under pressure the node judges its budget on that resident
  memory, so it evicts partitions in its place.

**Clients** did not move on either leg: inserts a second 1.004 to 1.007 at 6 GiB and 0.991 at 1350 MiB; the insert p99
0.989 to 1.011; the get p99 0.972 and 1.059, its p99.9 0.989 and 1.041.

### O219's lab criteria, on the third cell

| Criterion | Met | Reading |
| --- | --- | --- |
| 6. Resident at 6 GiB within 5% of side A's, every host | no | europa 1.042 and hyperion 1.044, met; titan 1.059 |
| 7. No node evicts for its memory at 6 GiB on side B | yes | none on either side |
| 8. Clients within the bound, both legs | yes | as above |
| 9. Evictions at 1350 MiB within 5%, no floor check side A's rounds did not make | no | 1.074, 1.187 and 1.177; hyperion checked its floor on side B alone again |
| 10. Bursts past 100 µs at most a quarter of side A's, both legs | no | europa 0.116 and 0.092; titan and hyperion 0.85 to 1.29 |

### Against the third cell's predictions

| Prediction | Found |
| --- | --- |
| 1. `env.txt` shows the budget on side B alone | Held |
| 2. Side A is the second cell's | Held: its bursts past 100 µs were 47.5, 231 and 239.5, within the second cell's ranges |
| 3. On Zen1, a return of at least 350 KiB; returns a second 0.6 to 1.2 of side A's; MiB a second 0.85 to 1.1 | Size and count held: 394 KiB, and 0.80 to 1.15. **MiB a second missed** on three of four, 0.769 to 0.832; rw50 on hyperion 0.855 |
| 4. Resident within 5% every host, europa within 3%; beyond the rows on Zen1 within 10% | **Missed**: titan 1.059, europa 1.042; beyond the rows hyperion 1.090, titan 1.120 |
| 5. No node evicts at 6 GiB | Held |
| 6. Evictions at 1350 MiB within 5% | **Missed**: 1.074 to 1.187 |
| 7. Floor checks on Zen1 within side A's range | Titan held; **hyperion missed**, 256.5 where side A made none |
| 8. europa's bursts at most a quarter; Zen1's 0.15 to 0.45; no side-B burst past 500 µs of more than one return; the longest under 1 ms | europa, single returns and the longest held. **Zen1's missed**: 0.85 to 1.29 |
| 9. Clients do not move | Held |

Two of [its readings](lab-predictions.md#what-would-say-a-whole-run-is-not-enough) apply:

- **Prediction 3's size held while 4 and 6 missed on Zen1,** so what side B holds is not its pieces. It is memory it uses
  again before returning it.
- **Bursts past half of side A's on Zen1,** so a whole run costs too much there. Its slow returns are runs of 2 to 31
  units, which split a huge page, at 130 to 171 µs.

## Returned before evicting (the fork's `0d219d5`, the user's choice)

After the third cell, the user chose to return what a budget leaves owed before evicting (2026-12-19). There are two
halves:

- **The fork's `0d219d5`:** `mi_thread_purge_owed_whole()` returns everything the calling thread owes at once, each
  owed segment's due ranges as mimalloc's own purge returns them, whatever is left of its budget, and says the bytes. Its
  time is not spent from the budget.
- **The node:** a shard whose check finds the process past `node_memory` calls it first, through `memory::return_owed` (since replaced by [the payment in steps](#paid-in-steps-the-forks-178cf74-the-users-choice))
  in `Shard::over_memory`, and counts it ([`EvictionFigures::owed_returns`](code:shoal-proto/src/shared/protocol/stats.rs::EvictionFigures::owed_returns) and `owed_bytes`). It reads the process
  again, and goes on to the caches and the rows only if still over. The figures reach a capture's `MemberMemory` and
  `merge_holds`' lines.

A shard pays only its own thread's list, since a thread owns its segments. Without a budget nothing is owed, and a call
is one load of a thread local.

**Tests:**

| Test | What breaks if the change is reverted |
| --- | --- |
| the fork's `paying_whole_returns_everything_owed_at_once` | A 1 µs budget leaves a segment owed. Paid whole, nothing is owed after, every owed byte is returned and said, and no budgeted piece is made. Without the export it does not link |
| `shoal/tests/owed_purges.rs` `a_node_past_its_memory_returns_what_it_owes_first` | At a 1 µs budget a node past its memory returns what its shard owes. On the unfixed tree: "no check returned what the shard owed (4 passes evicted)" |
| `shoal/tests/owed_purges.rs` `a_node_with_no_budget_returns_nothing_owed` | Without a budget, nothing is returned first, and the node still evicts |
| `shoal-proto`'s `an_owed_return_is_counted_apart_from_evictions` | The figures are counted apart from every pass, summed over shards, and read as none from an older build |

**In process**, a short pressed check on europa: `d100` and `b50`, two rounds each at a 4 GiB node (`owed-check/`,
through `inproc.sh`). One `b50` round returned what its shards owed at 2 of its 14 checks, 3.4 MB together; the
other, and both `d100` rounds, returned none. europa never showed the eviction gap, and two rounds a side measure
nothing, so this shows only that the return happens under load. **It also shows little owed at a check**, so this may
close little of the gap on the Zen1 hosts.

**The lab's fourth cell** is the measure. Its predictions are
[lab-predictions.md's last section](lab-predictions.md#the-fourth-cell-returned-before-evicting), committed before any
round.

## On the lab's fourth cell (2026-12-19, returned before evicting)

The third cell again, with the fork at `0d219d5` and the node's `memory::return_owed`. One build served both sides, at
`0b79ade5` (node `0d150129…`). Side A was today's unit, and side B `MIMALLOC_PURGE_BUDGET=50`.

- **The runs:** a quick pass came first (07:50 UTC; side B alone took the budget). Then eight side-rounds A B B A A B B A
  at 6 GiB (07:55 to 09:13), then eight at 1350 MiB (09:14 to 10:32).
- **The hosts** were held and put back, and were identical to their snapshots after each leg. `reef.service` was
  untouched.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `lab4-quick/`, `lab4/` and `lab4-pressed/`.
The reports are:

- the cell, [6 GiB](lab4-report.md) and [1350 MiB](lab4-pressed-report.md);
- beyond the rows, [6 GiB](lab4-overhead-report.md) and [1350 MiB](lab4-pressed-overhead-report.md);
- the returns, [6 GiB](lab4-alloc-report.md) and [1350 MiB](lab4-pressed-alloc-report.md);
- what was owed and returned first, [6 GiB](lab4-owed-report.md) and [1350 MiB](lab4-pressed-owed-report.md), by the new
  [`lab-owed-report.py`](lab-owed-report.py).

Each figure is B over A at the medians. A result is marked disjoint when the sides' ranges do not overlap.

### Returned first: every pressed node, hundreds of MiB a round

| Over both arms at 1350 MiB, a side-round, side B | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| checks that returned what a shard owed | 74 [51, 82] | 32 [25, 35] | 28 [22, 43] |
| MiB they returned | 1,021 [696, 1,119] | 271 [190, 372] | 311 [198, 465] |
| MiB a check | 13.8 | 8.5 | 11.1 |

Side A returned nothing first, as it owes nothing. At 6 GiB no node was past its memory, so neither side returned
anything first.

### Memory under pressure: hyperion within 5%, titan not

| At 1350 MiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| partitions evicted over both arms | 1.043 | 1.046 | 1.071, disjoint |
| the third cell's | 1.074 | 1.187, disjoint | 1.177, disjoint |
| floor checks in insert100, A / B | 5,259.5 / 5,259 | 0 [0, 5] / 0 [0, 69] | 314.5 / 0 |
| resident loaded | 0.975 | 1.026 | 0.945 |

- **On hyperion the gap closed:** 1.187 to 1.046, and its floor checks fell from the third cell's 256.5 a side-round to
  none at the median. One side-B round made 69, where side A's most was 5.
- **On titan it closed by half:** 1.177 to 1.071, still disjoint and past the gate's 5%.
- **In insert100, side B still holds fewer rows on the Zen1 hosts** (0.74 and 0.82 of side A's rows' MiB) and evicts
  more a thousand rows acked (1.19 and 1.11). It still faults less (0.79 and 0.89), the sign of ranges used again before
  their return, which no payment reaches.

### The bursts under pressure: longer than side A's

| Over both arms, a side-round | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| bursts past 100 µs, 1350 MiB, A → B | 111 → 33.5 (0.302) | 185.5 → 105.5 (0.569) | 150.5 → 94.5 (0.628) |
| the third cell's | 0.092 | 0.918 | 0.854 |
| bursts past 500 µs, 1350 MiB | 40 → 16.5 | 61 → 15 | 51 → 12.5 |
| the third cell's | 44.5 → 0 | 55 → 0.5 | 53.5 → 0 |
| longest burst, 1350 MiB, µs | 1,530.5 → 1,818 | 2,415.5 → 3,184.5 | 2,691.5 → 3,762.5 |
| runs of returns past 100 µs, side B, fourth / third cell | 31 / 3.5 | 17 / 1 | 16 / 0 |

- **A whole payment is a run of returns.** What a shard owes at a check is 8 to 14 MiB, paid back to back in one poll.
  That this takes milliseconds says much of it is in short ranges, since whole huge pages would take about 0.1 ms on a
  Zen1 host. Side B's runs past 100 µs came back at 16 to 31 a side-round, and its bursts past 500 µs at 12.5 to 16.5.
- **Its longest bursts are longer than side A's** on every host (1.19, 1.32 and 1.40 times, the ranges overlapping).
  Side A returns a segment's due ranges when a free or allocation touches it. A payment returns every segment the
  thread owes at once, so it can run longer.
- **It has fewer bursts past 500 µs than side A,** a quarter to two fifths as many.

### At 6 GiB: the third cell's behaviour, nothing returned first

| At 6 GiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| resident (VmRSS) loaded | 1.049 | 1.023, disjoint | 1.038, disjoint |
| resident at rest | 1.046 | 1.022, disjoint | 1.037, disjoint |
| the third cell's, loaded | 1.042 | 1.044, disjoint | 1.059, disjoint |
| bursts past 100 µs, A → B | 49 → 7 (0.143) | 236 → 322 (1.364) | 250 → 347.5 (1.390) |
| bursts past 500 µs | 8.5 → 0 | 56 → 0 | 52 → 0 |
| longest burst, µs | 1,120 → 137 | 3,907.5 → 344.5 | 3,820 → 329 |

- **No node was past its memory, so the code ran as the third cell's.** Titan's side B held 1,644 MiB loaded, under the
  third cell's range (1,668 to 1,707), and side A was within its own.
- **So resident within 5% here is that run, not the change.** The gate sits between the two cells' 3.8% and 5.9% on
  titan, and europa read 4.9% here.

**Clients** did not move on either leg.

| Leg | inserts a second | insert p99 | get p99 |
| --- | --- | --- | --- |
| 6 GiB | 1.000 to 1.001 | 0.999 and 1.014 | 1.015 |
| 1350 MiB | 0.996 and 1.008 | 0.979 and 1.005 | 1.019, its p99.9 1.053 |

### O219's lab criteria, on the fourth cell

| Criterion | Met | Reading |
| --- | --- | --- |
| 6. Resident at 6 GiB within 5% of side A's, every host | yes, this run | 1.049, 1.023 and 1.038; the same code read 1.059 on titan in the third cell |
| 7. No node evicts for its memory at 6 GiB on side B | yes | none on either side |
| 8. Clients within the bound, both legs | yes | as above |
| 9. Evictions at 1350 MiB within 5%, no floor check side A's rounds did not make | no | europa 1.043 and hyperion 1.046, met; titan 1.071, disjoint |
| 10. Bursts past 100 µs at most a quarter of side A's, both legs | no | 6 GiB: europa 0.143, the Zen1 hosts 1.36 and 1.39; 1350 MiB: 0.30 to 0.63 |

### Against the fourth cell's predictions

| Prediction | Found |
| --- | --- |
| 1. `env.txt` shows the budget on side B alone | Held |
| 2. Side A is the third cell's | Held, near enough. Its bursts past 100 µs at 6 GiB were 49, 236 and 250 (the third cell's ranges 42 to 61, 206 to 244 and 218 to 246). Its resident was within the third cell's ranges |
| 3. At 6 GiB, side B is the third cell's B, and no node returns anything first | No return first, held. The rest held in part. Resident read 1.049, 1.023 and 1.038, under the predicted 1.04 to 1.06 on hyperion and titan. Titan's bursts past 100 µs, 347.5, were past the third cell's range (236 to 334) |
| 4. At 1350 MiB, side B's nodes return what they owe at some checks on every host, and side A's never | Held: 28 to 74 checks a side-round, 271 to 1,021 MiB |
| 5. Each host's evictions over both arms within 5% of side A's | Missed on titan (1.071, disjoint). Held on europa (1.043) and hyperion (1.046) |
| 6. Floor checks in insert100 on titan and hyperion within side A's range | Held at the medians: hyperion 0 and 0, titan 314.5 and 0. One side-B round on hyperion made 69, past side A's most of 5 |
| 7. Side B's bursts past 500 µs never more than side A's, and its longest burst under side A's on every host | The first half held: 12.5 to 16.5 against 40 to 61. The second missed: side B's longest was longer on every host, 1.19 to 1.40 times |
| 8. What a client sees does not move | Held |

**Against "What would say returning first is not enough":** prediction 4 held and prediction 5 missed on titan alone.
So returning first closes most of the gap, all of hyperion's, and half of titan's. What titan still holds on side B is
not what its shards owe at a check.

## Paid in steps (the fork's `178cf74`, the user's choice)

After the fourth cell, the user chose to pay what a budget leaves owed in steps (2026-12-19). The fourth cell closed most
of the eviction gap under pressure, but each whole payment held its poll for 1.8 to 3.8 ms, longer than side A's purge.
There are two halves:

- **The fork's `178cf74`:** `mi_thread_purge_owed_piece()` returns one piece of what the calling thread owes: the first
  due run on its oldest owed segment, up to the next huge page's boundary, as a budgeted piece is cut. It is one return,
  outside the budget, and says the bytes; it returns zero once nothing is owed.
- **The node:** a check that finds the process past `node_memory` pays the first piece itself, which says whether
  anything is owed (`Shard::begin_owed_payment` in `shoal-core/src/server/shard.rs`). A
  task in the shard's medium queue pays the rest ([`memory::pay_owed`](code:shoal-core/src/server/memory.rs::pay_owed)).
  After each piece it sleeps for the rest of the budget's share of the piece's time
  ([`memory::owed_pause`](code:shoal-core/src/server/memory.rs::owed_pause)), three times it at the default 25% and never
  under 10 µs. So a payment spends no more of its thread than the budget would, and whatever waits runs between two
  pieces. A payment still running when the next check comes is left to finish.
- **The eviction waits a check.** The check that begins a payment puts the eviction it would have made off to the next
  check, unless the check before it put one off, so a node that stays past its memory still evicts at every other check.
- **The counts** are `owed_returns` (now the payments begun), `owed_pieces`, `owed_bytes` and `owed_deferrals`
  ([`EvictionFigures::owed_pieces`](code:shoal-proto/src/shared/protocol/stats.rs::EvictionFigures::owed_pieces)), in
  `merge_holds`' lines and a capture's [`MemberMemory`](code:shoal-loadgen/src/results.rs::MemberMemory). [`lab-owed-report.py`](lab-owed-report.py) prints all four.

**What it costs.** An eviction waits one check, 250 ms, when that check begins a payment. A payment of the fourth cell's
8 to 14 MiB at a check takes a few milliseconds to a few tens of them, so it is paid long before the next check.

**Tests:**

| Test | What breaks if the change is reverted |
| --- | --- |
| the fork's `paying_a_piece_returns_one_run_to_its_boundary_a_call` | A 1 µs budget leaves a segment owed. Paid a piece a call, each call is one return of whole units, never past 2 MiB, its bytes the ones said, until nothing is owed and a call returns nothing. Every owed byte is paid, and no budgeted piece is made. 15 of 15 pass with `extended`, and twice with `extended,debug` |
| `shoal/tests/owed_purges.rs` [`a_node_past_its_memory_pays_what_it_owes_in_pieces_first`](code:shoal/tests/owed_purges.rs::a_node_past_its_memory_pays_what_it_owes_in_pieces_first) | At a 1 µs budget renewed at 1%, a node past its memory begins paying what its shard owes, pays it in pieces, puts an eviction off for it and still evicts. Against the fourth cell's code (with the row then at a 25% share) it failed: "no payment paid a piece: Pressed { returns: 1, pieces: 0, bytes: 19857408, deferrals: 0, passes: 2 }". Seven runs since, in either order, paid 30 to 67 pieces, 7 to 48 MB, in 1 to 3 payments, each putting an eviction off |
| `shoal/tests/owed_purges.rs` [`a_node_with_no_budget_returns_nothing_owed`](code:shoal/tests/owed_purges.rs::a_node_with_no_budget_returns_nothing_owed) | Without a budget nothing is paid nor put off, and the node still evicts |
| `memory.rs`'s `a_payments_pause_gives_its_thread_back_the_rest_of_its_share`, `a_payments_counts_are_taken_once` and `a_payment_owing_nothing_ends_after_its_first_pause` | The pause at the budget's share, clamped as mimalloc clamps it, never under its floor; a payment's counts taken once; a payment owing nothing ends |
| `shoal-proto`'s `an_owed_return_is_counted_apart_from_evictions` | Pieces and deferrals are summed over shards, and read as none from the fourth cell's build |

**At a 25% share the row met nothing owed, by luck.** The budgeted row passed alone, but met nothing owed in each of three
runs after the row with no budget (`returns: 0`, `passes: 4`). At 1 µs renewed at a quarter of the thread's time, the
thread's own frees pay what it owes within microseconds of its falling due, so a check meets it only when the thread went
idle just after. The fourth cell's form of the row met it at a single check. At 1% the budget pays one piece every few
milliseconds, and every run met it. It is on [the flaky tests' page](../../../docs/src/appendix/flaky-tests.md#single-failures).

**In process**, a short pressed check on europa at `dbdf32d3`: `d100` and `b50`, two rounds each at a 4 GiB node,
then one round of `b50s1` (the budget renewed at 1%), all through `inproc.sh` (`steps-check/`).

- **At the default 25% no check met anything owed**, in either `b50` round, as the row found: the thread's own frees
  pay its debt before a check comes. The budget alone made bursts past 100 µs 39.5 a run against `d100`'s 358, none
  past 500 µs against 57.5, and the longest 304.5 µs against 2,268.
- **At 1% the payment ran under load.** 6 of the round's 9 checks began a payment and put their eviction off; 689 pieces
  paid 250.4 MiB, about 372 KiB a piece. No burst passed 500 µs, the longest was 271 µs (one return), and 18 passed
  100 µs.
- europa never showed the eviction gap, and one round at a share no node runs at measures nothing. This shows only that
  a payment in steps holds no poll past one piece's return.

**The lab's fifth cell** is the measure. Its predictions are
[lab-predictions.md's last section](lab-predictions.md#the-fifth-cell-paid-in-steps), committed before any round.

## On the lab's fifth cell (2026-12-19, paid in steps)

The fourth cell again, with the fork at `178cf74` and the node's payment in steps. One build served both sides, at
`dbdf32d3` (node `d5cf87ef…`). Side A was today's unit, and side B `MIMALLOC_PURGE_BUDGET=50`.

- **The runs:** a quick pass came first (16:00 UTC; side B alone took the budget). Then eight side-rounds A B B A A B B A
  at 6 GiB (16:05 to 17:23), then eight at 1350 MiB (17:24 to 18:42).
- **The hosts** were held and put back, and were identical to their snapshots after each leg. `reef.service` was
  untouched.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o219/`: `lab5-quick/`, `lab5/` and `lab5-pressed/`,
and the in-process check's in `steps-check/`. The reports are:

- the cell, [6 GiB](lab5-report.md) and [1350 MiB](lab5-pressed-report.md);
- beyond the rows, [6 GiB](lab5-overhead-report.md) and [1350 MiB](lab5-pressed-overhead-report.md);
- the returns, [6 GiB](lab5-alloc-report.md) and [1350 MiB](lab5-pressed-alloc-report.md);
- the payments, [6 GiB](lab5-owed-report.md) and [1350 MiB](lab5-pressed-owed-report.md).

### Paid in steps: every pressed node, in pieces of 200 to 385 KiB

| Over both arms at 1350 MiB, a side-round, side B | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| checks that began a payment | 82 [69, 91] | 22 [18, 30] | 54 [27, 74] |
| pieces | 2,595 [2,089, 3,122] | 1,299 [1,241, 1,646] | 1,754 [1,287, 2,773] |
| MiB they returned | 976 [839, 1,226] | 255 [237, 280] | 386 [248, 654] |
| evictions put off | 78 [64, 87] | 22 [18, 30] | 48 [26, 69] |
| MiB a payment, KiB a piece | 11.9, 385 | 11.6, 201 | 7.1, 225 |
| the fourth cell's checks and MiB, paid whole | 74, 1,021 | 32, 271 | 28, 311 |

Side A paid nothing, as it owes nothing. At 6 GiB no node was past its memory, so neither side paid or put anything off.

### The bursts under pressure: none past 500 µs

| At 1350 MiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| bursts past 500 µs a side-round, A and B | 45 and 0 | 58.5 and 0 [0, 1] | 56.5 and 0 |
| the fourth cell's B | 16.5 | 15 | 12.5 |
| longest burst, µs, A and B | 1,780.5 and 144.5 | 2,350 and 406 | 3,123.5 and 416 |
| the fourth cell's B | 1,818 | 3,184.5 | 3,762.5 |
| side B's longest single return, µs | 129 | 397 | 408 |
| bursts past 100 µs, B over A | 0.094 | 0.565 | 0.602 |
| the fourth cell's | 0.302 | 0.569 | 0.628 |

Every figure but the bursts past 100 µs is disjoint from side A's.

- **The whole payments' long polls are gone.** Side B's longest burst is now its longest single return, under 0.42 ms
  on every host, against side A's 1.8 to 3.1 ms and the fourth cell's 1.8 to 3.8.
- **Bursts past 100 µs did not rise** as predicted. On europa they fell to 0.094 of side A's, and on the Zen1 hosts they
  stayed at the fourth cell's: most pieces return in under 100 µs, and those that do not are the Zen1 single returns
  every budgeted cell has shown.

### Memory under pressure: side B evicted as in the fourth cell

| At 1350 MiB | europa | hyperion | titan |
| --- | ---: | ---: | ---: |
| partitions evicted over both arms, B over A | 1.025 | 1.064 | 1.098, disjoint |
| the fourth cell's | 1.043 | 1.046 | 1.071, disjoint |
| side B's medians, the fifth cell and the fourth | 974,806 and 980,537 | 948,812 and 922,198 | 799,984 and 796,852 |
| side A's | 951,328 and 940,524 | 891,379 and 881,672 | 728,756 and 744,128 |
| floor checks in insert100, A / B | 5,259.5 / 5,194.5 | 0 / 0 | 0.5 [0, 20] / 368 [0, 470] |
| resident loaded, B over A | 0.936 | 1.020 | 1.097, disjoint |

- **Putting an eviction off cost nothing seen.** Each host's side-B median lies within the fourth cell's side-B range.
  The ratios moved with side A's rounds, titan's evicting 2% fewer than in the fourth cell.
- **Titan's floor checks change sides from cell to cell.** A titan insert100 round either reaches its floor or does
  not, and the side does not decide it:

  | Cell | Side A's rounds | Side B's rounds |
  | --- | --- | --- |
  | third | 0, 1,083, 2,017, 1 | 364, 1,512, 327, 60 |
  | fourth | 313, 280, 1,299, 335 | 0, 460, 0, 0 |
  | fifth | 0, 0, 1, 20 | 298, 2, 439, 471 |

  Titan's resident follows: side B's rounds at the floor held 1.097 of side A's this time, against 0.945 in the
  fourth cell, when side A's were at the floor.

### At 6 GiB: the fourth cell's side B

- **Nothing was paid, put off or evicted** on either side.
- **Resident:** loaded 1.021, 1.055 and 1.053 of side A's, at rest 1.007, 1.056 and 1.055, disjoint on the Zen1 hosts.
  The same code read 1.049, 1.023 and 1.038 in the fourth cell, and 1.059 on titan in the third. Criterion 6's 5% sits
  inside the spread between runs.
- **Bursts, as the fourth cell's:**
  - past 500 µs, none on side B, against side A's 9, 53.5 and 51.5;
  - past 100 µs, 0.104 of side A's on europa and 1.143 and 1.208 on the Zen1 hosts (the fourth cell's 0.143, 1.364 and
    1.390);
  - the longest, 0.118, 0.070 and 0.075 of side A's.

### Clients

| Leg | inserts a second, B over A, rw50 and insert100 | insert p99 | get p99 |
| --- | --- | --- | --- |
| 6 GiB | 1.011 and 1.007 | 0.997 and 0.983 | 0.957 |
| 1350 MiB | 0.991 and 1.012 | 1.010 and 0.998 | 0.988 |

### Against the fifth cell's predictions

| Prediction | Held | Reading |
| --- | --- | --- |
| 1. `env.txt` shows the budget on side B alone | yes | 1 of the quick pass's 2 side-rounds; every report names it on side B alone |
| 2. Side A is the fourth cell's, within its ranges on each host | no, as written | Three quarters of side A's medians fall within the fourth cell's ranges, the rest mostly by a few percent. The largest is hyperion's longest burst at 6 GiB, 5,687 µs against 2,826 to 5,080 |
| 3. At 6 GiB side B is the fourth cell's B | yes | No payment or deferral; resident 1.021 to 1.055; on the Zen1 hosts more bursts past 100 µs than side A's (1.143 and 1.208), none past 500 µs |
| 4. Pieces at least four times the payments, deferrals above 0 and at most the payments | yes | Pieces 32, 59 and 32 times the payments; deferrals 78 of 82, 22 of 22 and 48 of 54; side A none |
| 5. Evictions within 5% on europa and hyperion, 1.00 to 1.08 on titan | no | europa 1.025, held; hyperion 1.064 and titan 1.098 (disjoint), missed. Side B's own evictions are within the fourth cell's ranges |
| 6. Floor checks in insert100 on titan and hyperion within side A's range | no | hyperion 0 and 0, held; titan 368 against side A's 0 to 20, as above |
| 7. Bursts past 500 µs at most a third of side A's, the longest at most 0.4 of it | yes | None past 500 µs but one round's one on hyperion; the longest 0.081, 0.173 and 0.133. Past 100 µs fewer than predicted: 0.094 on europa, 0.565 and 0.602 on the Zen1 hosts |
| 8. Clients do not move | yes | As above |

By the predictions' own test, paying in steps is enough. Prediction 7 held, and prediction 5 missed by less than the
fourth cell's ranges: side B evicted what it did there.

### O219's lab criteria, on the fifth cell

| Criterion | Met | Reading |
| --- | --- | --- |
| 6. Resident at 6 GiB within 5% of side A's, every host | no, this run | Loaded 1.021, 1.055 and 1.053; at rest 1.007, 1.056 and 1.055 |
| 7. No node evicts for its memory at 6 GiB on side B | yes | None on either side |
| 8. Clients within the bound, both legs | yes | As above |
| 9. Evictions at 1350 MiB within 5%, no floor check side A's rounds did not make | no | europa 1.025, met; hyperion 1.064; titan 1.098, disjoint, with its floor checks |
| 10. Bursts past 100 µs at most a quarter of side A's, both legs | no | 6 GiB: europa 0.104, the Zen1 hosts 1.143 and 1.208; 1350 MiB: 0.094, 0.565 and 0.602 |
| 16. At 1350 MiB bursts past 500 µs at most a third of side A's, the longest under side A's | yes | None past 500 µs but one; the longest 0.081 to 0.173 of side A's |

## What it leaves

- ~~**Neither cell agrees, so no unit sets the budget.**~~ **Every unit `shoaladm` renders sets it to 50 µs since 2026-12-19**, the user's choice after the fifth cell; until then every node and test ran mimalloc's own purge 100 ms
  after a free. The cut in bursts is real on every host, and every burst left past 500 µs is a single return but one in the
  first cell. What it
  costs on the Zen1 hosts is past the gate's 5% in both cells: 11 to 14% more resident at 6 GiB, and 12 to 25% more
  evictions under pressure.
- **The price per call did not fix it on a Zen1 host.** The fork's `51a7662` made a Zen1 return 2.4 times the first
  cell's, still about half of side A's, and side B still returned 0.56 to 0.69 of side A's MiB a second. Its bursts
  past 100 µs rose to 0.30 to 0.39 of side A's, past criterion 10's quarter, as its longer single returns cross
  100 µs more often.
- **The likely cause is a price that reaches the budget.** A Zen1 call alone often costs 50 µs, so the fit learns a
  call near the budget, a whole budget then buys one unit, and returns of one unit cannot split the cost again. It is
  read from the traces' sizes, not yet from a node's figures.
- ~~What comes next is the user's to choose.~~ **The user chose to read the price first** (2026-12-19), and
  [the read](#reading-the-price-2026-12-19-the-users-choice) found the trap: on every host a return's length costs
  nothing, so the fit's unit part sits at its floor and its call part is the whole price, and on a Zen1 host that
  call is about the budget, so a whole budget buys one 64 KiB unit of a run that could give about 500 KiB. The
  tracer's own time made it worse while it read. ~~Which fix, if any, is the user's to choose.~~ **The user chose a
  whole run a whole budget** (2026-12-19): [the fork's `5a8e0a6`](#a-whole-run-a-whole-budget-the-forks-5a8e0a6-the-users-choice),
  measured on the lab's third cell. [The third cell](#on-the-labs-third-cell-2026-12-19-a-whole-run-a-whole-budget)
  did not agree either: resident within 5% on europa and hyperion but 5.9% on titan, 7 to 19% more evictions under
  pressure, and on the Zen1 hosts more bursts past 100 µs than side A at 6 GiB (0.85 to 0.92 of them at 1350 MiB),
  each a single return of 100 to 700 µs, though none past 500 µs of more than one call and the longest under 0.7 ms
  against side A's 5 ms. ~~What comes next is the
  user's to choose.~~ **The user chose to return before evicting** (2026-12-19):
  [the fork's `0d219d5` and the node's `memory::return_owed`](#returned-before-evicting-the-forks-0d219d5-the-users-choice),
  measured on the lab's fourth cell.
  [The fourth cell](#on-the-labs-fourth-cell-2026-12-19-returned-before-evicting) closed most of the eviction gap
  under pressure: 1.043 and 1.046 on europa and hyperion, but 1.071 on titan, past the gate and disjoint. It brought
  back what the choice traded away: at 1350 MiB side B's longest bursts were longer than side A's on every host (1.8 to
  3.8 ms against 1.5 to 2.7), each a whole payment of 8 to 14 MiB in one poll, though it had a quarter to two fifths of
  side A's bursts past 500 µs. At 6 GiB nothing differed, and the Zen1 hosts' single returns past 100 µs still made 1.36
  and 1.39 times side A's bursts past 100 µs. ~~What comes next is the user's to choose.~~ **The user chose to pay it in
  steps** (2026-12-19): [the fork's `178cf74` and the node's payment](#paid-in-steps-the-forks-178cf74-the-users-choice),
  a piece a poll with the eviction put off a check, measured on the lab's fifth cell.
  [The fifth cell](#on-the-labs-fifth-cell-2026-12-19-paid-in-steps) took back what the fourth traded away: at
  1350 MiB no burst passed 500 µs on any host but one, and side B's longest was a single return of 0.14 to 0.42 ms
  against side A's 1.8 to 3.1. Side B evicted what it did in the fourth cell, though against this cell's side A that
  read 1.025, 1.064 and 1.098 (titan disjoint). What is left is what the budget does in every cell: on the Zen1 hosts
  single returns past 100 µs (1.14 and 1.21 of side A's bursts past 100 µs at 6 GiB), titan's evictions past 5%, and a
  resident at 6 GiB at the edge of 5% (1.055 and 1.053 this run). ~~What comes next is the user's to choose.~~ **The user
  chose to deploy it at 50 µs** (2026-12-19): every unit `shoaladm` renders sets `MIMALLOC_PURGE_BUDGET=50`
  ([`ALLOCATOR_PURGE_BUDGET_US`](code:shoaladm/src/deploy/unit.rs::ALLOCATOR_PURGE_BUDGET_US)), and criteria 6, 9 and 10 are
  restated to what the cells measured: resident at 6 GiB at most 6% above side A's, evictions at 1350 MiB at most 10%
  above, and no burst past 500 µs on side B, with bursts past 100 µs at most a quarter of side A's on europa and 1.25
  and 0.65 of them on the Zen1 hosts at 6 GiB and 1350 MiB. A lab A/B against no budget now names it on side A:
  `AB_A_ENV="MIMALLOC_PURGE_BUDGET=0"`.
- **O214's criterion still waits on it.**
