# O219's predictions, written before any round

Written 2026-12-18, before `QUICK=1` or any round of [`inproc.sh`](inproc.sh), at the tree after `ef0037d1` with the
fork at `a3dc725` (`../libmimalloc-sys`). Each figure is a run's, a median over its side's rounds unless it says
otherwise. `d100` is the fork with no budget, mimalloc's own purge at 100 ms as every node runs it; `b50` and `b25`
spend from a budget of 50 and 25 µs renewed at 25% of a thread's time.

## Why these budgets

A burst O195 counted is a thread's returns back to back. A budgeted purge stops once its budget is spent, and the
budget renews while the purge runs, so a burst is the budget over three quarters of itself (67 µs at 50, 33 µs at 25)
plus what the last piece overran its estimate by. The gate's quarter needs bursts past 100 µs to all but vanish: a
budget near 200 µs would only cut each long burst into pieces still past 100 µs, more of them than today.

## At 256 in flight, four rounds a side, no node memory

| Figure | `d100` | `b50` | `b25` |
| --- | --- | --- | --- |
| bursts past 100 µs a run | 200 to 260, O195's `d100` | at most 30 | at most 15 |
| longest burst in any round | 1.0 to 2.5 ms | under 500 µs | under 500 µs |
| what holds the longest | a segment's whole mask | an arena's purge pass, a single call left as mimalloc makes it (up to 350 µs in O195) | the same |
| MiB returned a second | O195's, about 75 | within 10% of `d100`'s | within 10% |
| returns a second | O195's | up to 2 times `d100`'s: a nearly spent budget returns a unit at a time | up to 3 times |
| TLB shootdowns sent a second | O195's | up to 1.5 times `d100`'s | up to 2 times |
| resident at the window's end | at the 6 GiB budget | within 5% | within 5% |
| inserts a second | O195's | within 5% | within 5% |
| insert p99 | O195's | within 10% | within 10% |
| longest merge poll by its cpu | O195's | lower than `d100`'s | lower |

**The burst gate:** both budgets meet it, no burst past 500 µs in any round and those past 100 µs at most a quarter of
`d100`'s. If an arena's purge pass makes the longest bursts past 100 µs, it says so, and the arena's pass is the
next to bound.

## At a node memory of 4 GiB, four rounds of `d100` and the budget taken

- **Partitions evicted for memory:** the budget's within 5% of `d100`'s at the medians. At a 25% share a shard
  drains its due purges at about 5 MiB a ms, so what an eviction frees is returned well inside the 250 ms before
  the next check. O195's two runs of `d100` spanned 2.29 to 3.53 million, so four rounds may not tell 5% apart;
  the record says so if they cannot.
- **Checks past the floor:** none on either side, as O195's `d100` had none.

## Changed after the quick pass, before any round

The quick pass (`QUICK=1`, one 8 s window a side, at `939b670a` with the fork at `a3dc725`) found the budget
trickling. Once its budget was spent, a thread returned one 64 KiB unit each time a little of it came back, a few
µs apart, and the tracer, which joins returns less than 20 µs apart, read those runs as single bursts. At 25 µs, 8
bursts passed 100 µs, the longest 269 µs, though their thread spent only 54 µs of it returning memory. At 50 µs only
1 burst passed 100 µs (102 µs).

The fork's `996af4d` makes a budget's returns come in episodes. One starts only once the budget has renewed
whole, and spends it in one go. A 25 µs budget renewed at 25% then returns about 25 µs, then nothing for 100 µs. The
rounds run at that commit. The predictions above stand as written, since the burst gate's figures are what an episode
is meant to meet.

## The fork priced per call and per unit (`51a7662`), before any round

Written 2026-12-18, after the lab's first cell and before `QUICK=1` or any round at the fork's `51a7662`. The
lab found the fork's one price, a unit's, read about 11 µs a unit on the Zen1 hosts, where a return there costs 20 to
25 µs a call and 0.7 to 1.2 µs a unit ([the lab's record](README.md#why-a-zen1-returns-cost-is-its-calls-not-its-bytes)).
`51a7662` learns the two apart and sizes a piece as what is left of the budget past one call's part, at a unit's part
each. The budget, its share and its episodes are as they were.

In process the old price made small pieces on europa too: `b50`'s 44.37 MiB returned a second over its 341.2
returns is about 133 KiB a return, against `d100`'s about 259 KiB. These runs take `d100` and `b50` alone, at
the same four rounds of 6 GiB and four of 4 GiB; the old `b50`'s figures above are the comparison, from another
build.

| Figure, `b50` at `51a7662` | Predicted |
| --- | --- |
| bursts past 100 µs a run | at most a quarter of `d100`'s, and at most 30, more than the old `b50`'s 2.5: a piece may now be a whole 2 MiB, and a long call the kernel is slow on is longer |
| bursts past 500 µs, any round | none, each past 100 µs a single return |
| returns a second | 1.0 to 1.2 times `d100`'s, from the old 1.26 at 6 GiB and 1.55 at 4 GiB: a piece still ends at a huge page's boundary, where `d100`'s call runs on |
| a return's mean size (MiB a second over returns a second) | at least twice the old `b50`'s 133 KiB, near `d100`'s |
| MiB returned a second at 6 GiB | 0.75 to 1.0 times `d100`'s, from the old 0.65 |
| TLB shootdowns sent a second | at most 1.1 times `d100`'s at both memories, from the old 1.33 under pressure |
| resident at the window's end at 6 GiB | within 3% of `d100`'s |
| inserts a second, insert p99 | within 5% and 10% |
| at 4 GiB, partitions evicted for memory | within 5% of `d100`'s at the medians, the ranges overlapping; four rounds may not tell it apart, as before |
| at 4 GiB, checks past the floor | none on either side |

Europa's returns cost about a call whatever their length, so in process the price should read a small unit's part,
and a 50 µs episode return two or three whole pieces. What these runs cannot show is a Zen1 host's call: the lab's
second cell is the measure of that.
