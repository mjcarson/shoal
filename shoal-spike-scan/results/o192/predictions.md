# O192's predictions

Written 2026-12-07, before any side B run of `what_a_merge_holds`, from reading the code and side A's quick pass
(`../shoal-benchmarks/shoal-spike-scan/results/o192/inproc-sideA/quick.jsonl`: one round, a 3 s warmup and an 8 s
window, at `395ace40` with the harness alone).

## What side A showed

One run a depth on europa, four shards, new 1 KiB partitions, the tree before O192:

| Depth | Inserts a second | p99.9 | Max | Merge polls | Past 100 µs | Past 1 ms | Past 10 ms | Longest |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 53,778 | 9.2 ms | 38.8 ms | 3,647 | 1,904 | 59 | 12 | 14.0 ms |
| 256 | 126,229 | 27.6 ms | 46.4 ms | 8,804 | 4,293 | 177 | 29 | 18.0 ms |

At 256, the long polls by the phases they ran in:

- **The read**: one poll a job decoded every frame, 28 past 1 ms, all in that phase alone, the longest 18 ms.
- **The apply, the sort and the first writes**: one poll, 28 past 1 ms, the longest 11.5 ms.
- **The repoint and the map's commit (settle)**: 28 past 1 ms, the longest 3.3 ms; and the commit's own stage and run
  merges, 1,619 past 100 µs and 89 past 1 ms.
- **The load** (`lookup_many` over 36,000 keys): 32 past 1 ms, the longest 1.7 ms.
- **The writes**: 2,593 past 100 µs, one each between two waits for the writer's buffers.

A job held 36,000 partitions and took 167 ms of wall, 60 ms of it the map's commit.

## Predictions, held against on, eight rounds a side

1. **The longest merge poll's own cpu is under 1 ms on at both depths**, against 14 to 45 ms held. Most polls end
   between 100 and 200 µs: the merge queue's goal and an item.
2. **Polls past 1 ms fall to a few a run or none**, under a hundredth of held's 59 and 177 a window of 8 s. Polls
   past 100 µs do not fall as far, since a poll ends at the first step after the goal's timer, a little past it.
3. **A merge's polls rise eight to twelve times**: its own cpu is the same, cut at about 120 µs a poll.
4. **Insert p99.9 falls** at 32, from about 9 ms toward the WAL's sync tail, 2 to 3 ms, and **the max falls under
   10 ms**. At 256 the p99.9 falls less, to about 10 ms, since its tail is mostly queueing behind 256 in flight.
   Both ranges are disjoint from held's.
5. **Insert p50 is unchanged at 32, and p99 is unchanged or lower**: a merge is under a millisecond of a write's
   tail once its holds go.
6. **Inserts a second at 256 are within 5% of held's**, perhaps 1 to 3% lower: the goal's timer polls the reactor
   every 100 µs while a merge runs, a few µs each.
7. **A merge job's wall rises at 256**, by 1.1 to 1.5 times, because a merge now takes its share of a saturated
   core in steps instead of holding it. At 32, where the shard is not saturated, it stays within 10%. The merge
   jobs a window stay within 10% of held's, so merges keep up.

## Added before side B's full runs: the merge goal at 500 µs

Side B's quick pass (one round, an 8 s window) met predictions 1 and 2 at 32 and missed them at 256: two polls
past 1 ms remained there, a read of a whole segment's span whose kernel copy is made as it is submitted (now read in
spans of 512 KiB) and the map's commit writing and opening a large run's footer (filed apart). It also cost 5% of
the inserts a second at 256, with p50 14% higher, and merge jobs ran 1.4 and 2.3 times as long. So a third side runs
beside `held` and `on`: `on500`, the merge queue at the write queue's own 500 µs goal, which never preempts a write
queue's poll sooner than its own goal does.

8. **`on500`'s longest merge poll is under 1 ms too**, most polls ending between 500 and 600 µs.
9. **`on500` costs at most 2% of the inserts a second at 256**, against `on`'s 3 to 5%, since the timer fires a
   fifth as often.
10. **`on500`'s insert p99.9 at 32 sits between `held`'s and `on`'s**: a WAL sync's completion waits up to a merge
    step of 500 µs, where `on` waits 100 µs and `held` the whole poll.
