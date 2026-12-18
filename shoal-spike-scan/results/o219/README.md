# O219: a thread's purge spends from a budget, measured in process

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
  budget at what a 64 KiB unit's return has cost the thread lately.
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

## What it leaves

- **The decision is the user's**: whether b50 goes on to the lab's cell (O194's, 6 GiB and 1350 MiB) and then into
  every node's unit, as O219 was planned. Nothing is deployed: every node and test runs the fork unset, which is
  mimalloc's own purge.
- **O214's criterion waits on it.** Once a budget is in the units, `o214/inproc.sh` runs `on` again at the node's
  setting.
