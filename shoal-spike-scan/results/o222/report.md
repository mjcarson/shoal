# O222: the one slow step of each hand-off on Zen1, attributed and removed

[O222](../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond)'s
attribution and its before and after (2026-12-21). [O200](../o200/report.md) left about one step of each sealed
segment's hand-off past a quarter of a millisecond on the Zen1 hosts, whatever the step's size, and its likeliest
cause unestablished. Both runs are the cell alone on the `m23` side cluster (`CELL_ONLY=1`), each side-round a
cluster bootstrapped fresh, the cell's first 100,000 rows preloaded, and `rw50` and `read100` each warmed 100 s and
measured 120 s, every member's figures read each second. Both sides are `loop-profile` builds of
`shoal-spike-scan` for znver1:

- **A**, `f3eb9350`: the tree since O200 with O222's instrument. Each step of the loop's second inbox is counted by
  what it did (`handoff:finish`, `handoff:faulted`, `handoff:clean`, beside O200's `step:handoff`), its faults
  (`count:handoff-faults`) and the 2 MiB regions of a list its pushes reached first (`count:handoff-regions`). Every
  hand-off step past 128 µs, a sweep's or the inbox's, is logged whole (`O222STEP`) with its thread and its start
  on the monotonic clock.
- **B**, `6bc2a096`: A with each table's frame list taken from room its shard's thread keeps between hand-offs
  (`wal::kept::FrameList`), given back emptied when its compactor lets it go.

`FAULTTRACE=1` ran [`o222-faults.bt`](o222-faults.bt) on every host through each cell capture. It traced each
huge page the node's threads faulted in (`do_huge_pmd_anonymous_page`), with its page's allocation
(`vma_alloc_anon_folio_pmd`), and each direct compaction and reclaim, on the same clock. [`report.py`](report.py)
joins each logged step to what the kernel did on its thread inside it.

The hosts were titan and hyperion (Zen1, Ubuntu's 7.0.0-48, THP `enabled` and `defrag` at `madvise`) and europa,
with the tmdb nodes and timers held and the governors at `performance` by `m23-lab.sh`. Every host was identical to
its snapshot after each run. The data is in `../shoal-benchmarks` at `shoal-spike-scan/results/o222/attribution`
and `lab`.

```bash
L=$PWD/target/lab/o222
LAB=$L BUILD=$L/wt-a FEATURES=loop-profile sh shoal-spike-scan/results/m23-lab.sh build
LAB=$L BUILD=$L/wt-a CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-a AB_ORDER="A A" FAULTTRACE=1 \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o222/attribution sh shoal-spike-scan/results/m23-lab.sh start
LAB=$L BUILD=$L/wt-b CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-b AB_ORDER="A B B A A B B A" FAULTTRACE=1 \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o222/lab sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o222/report.py target/lab/o222/captures   # the attribution's moved to captures-attribution
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o222/lab/cell
```

## The attribution: side A alone, two rounds

Over two side-rounds, a trace saw 37 slow hand-off steps on titan and 27 on hyperion, each past 128 µs, and none on
europa. Each was given a verdict by its thread's kernel time inside it:

| member | verdict | steps | past 256 µs | wall | the huge page's allocation |
| --- | --- | --- | --- | --- | --- |
| titan | a huge page's fault | 22 (19 of the inbox, 3 of a sweep) | 20 | 227 to 453 µs | 170 to 327 µs |
| titan | the finishing step | 12 | 0 | 141 to 202 µs | |
| titan | its own walk or sizing | 3 | 0 | 128 to 142 µs | |
| hyperion | a huge page's fault | 13 (10 of the inbox, 3 of a sweep) | 9 | 246 to 456 µs | 174 to 331 µs |
| hyperion | the finishing step | 12 | 0 | 129 to 195 µs | |
| hyperion | its own walk | 2 | 0 | 144 and 158 µs | |

- **Every step past a quarter of a millisecond took one 2 MiB page's fault inside it**: 29 of 29. In 28 of them the
  step's pushes reached a 2 MiB region of the table's frame list for the first time (`regions` 1). The 29th is
  hyperion's finishing step of 278 µs, which faulted a page in outside its lists, not attributed further.
- **The fault is the page's allocation, not a compaction.** Of a fault's 186 to 363 µs, 170 to 331 were
  `vma_alloc_anon_folio_pmd`, which on Ubuntu's kernel zeroes the page as it allocates it (`init_on_alloc`).
  No step held a direct compaction or reclaim. Each host began each round with hundreds of free 2 MiB blocks (titan
  740 and 511, hyperion 678 and 421, since the tmdb node was held) and ended it with almost none (2 and 10, 17 and 3).
- **The list was fresh memory.** Each hand-off sized each table's list fresh, about 1.1 MiB a segment (34,100 frames
  of 32 bytes). The last hand-off's list had been freed by its compactor seconds before, and purged by mimalloc
  100 ms after that, so the arena madvised for huge pages
  ([O157](../../../docs/src/appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages)) faulted a whole
  page in when a push first wrote to it. A 1.1 MiB list lies in one or two 2 MiB regions, so a hand-off paid the
  fault about once. This is why lowering the step did not take it away.
- **The finishing step is the other slow cost, and under the target.** A step that finds a hand-off's last frames
  and sends its jobs took 129 to 202 µs, never 256.
- **europa had no slow step.**

## The before and after: eight side-rounds, A B B A A B B A

Each figure is `rw50`'s and `read100`'s measured windows together. A member hands about five segments a round in
them, so twenty over a side's four rounds. Each mean is the median of a side's four rounds with their range, every
shard of a member summed. A top bucket of 128 µs means every hold was under 128 µs.

| member | kind | A mean | B mean | A top | B top | A past 128 / 256 µs | B past 128 / 256 µs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| titan | `step:handoff` (640 steps a side) | 45.3 [44.0, 51.5] | 35.1 [34.9, 40.9] | 512 µs | 128 µs | 11 / 7 | 0 / 0 |
| hyperion | `step:handoff` (640) | 45.4 [36.5, 52.8] | 36.0 [33.6, 38.2] | 512 µs | 128 µs | 9 / 8 | 0 / 0 |
| europa | `step:handoff` (768) | 28.8 [27.3, 29.9] | 23.1 [22.7, 23.3] | 128 µs | 64 µs | 0 / 0 | 0 / 0 |
| titan | `sweep:frames` | 1.1 | 1.0 | 1,024 µs | 128 µs | 4 / 2 | 0 / 0 |
| hyperion | `sweep:frames` | 1.0 | 1.0 | 512 µs | 256 µs | 1 / 1 | 2 / 0 |

| member | side | steps that faulted | their faults |
| --- | --- | --- | --- |
| titan | A | 200 | 1,528 |
| titan | B | 1 | 1 |
| hyperion | A | 148 | 1,108 |
| hyperion | B | 1 | 1 |
| europa | A | 425 | 3,311 |
| europa | B | 0 | 0 |

- **No step of a hand-off held a Zen1 shard's loop past 128 µs in B's measured windows**, where A's held it past
  256 µs 7 times on titan and 8 on hyperion, up to the 512 µs bucket. O222's target, none past a quarter of a
  millisecond over four rounds, is met, and with it O200's on the Zen1 hosts. The sweep's part of a hand-off
  (`sweep:frames`), whose first step sizes the lists, fell with it: A's top buckets of 1,024 and 512 µs are 128 and
  256 µs on B.
- **A hand-off's steps no longer fault.** On A, 31% of titan's steps faulted, 23% of hyperion's and 55% of europa's,
  about 7.5 faults each. In B's windows one step faulted on each Zen1 host, once. The
  mean step fell about a fifth: titan's and europa's ranges are disjoint, hyperion's overlap.
- **A shard's first hand-off after its start still faults its lists in.** Its room is empty then. In the traces
  every slow step of B's that held a huge page's fault (14 on titan, 14 on hyperion over the four rounds, 237 to
  506 µs) was in its shard's first hand-off, about 32 s into a round. So were B's three finishing steps past
  256 µs (265 to 355 µs, one preempted). All of them came before any measured window, in the preload's last
  segments. A's slow steps came in every wave of hand-offs, at about 32, 78 and 163 s.
- **`count:handoff-regions` counts where a list's pushes cross into a 2 MiB region, not faults.** It is an address
  count, so B's kept lists cross regions as often as A's fresh ones (9 to 13 a member over the windows), but on B no
  step faulted in the region it entered.
- **The cell does not move.** No read or insert figure of `rw50` or `read100` separates. Under `rw50`, reads are
  0.769 ms at p99 on B against 0.792 ms on A, and inserts 1,762 a second against 1,764. A node's resident set at
  rest is about 1% larger on B (titan 1,463 MiB against 1,446, hyperion 1,465 against 1,446), with the ranges
  overlapping. The kept lists account for about 6 MiB of that: each shard keeps about 1.25 MiB for its big table's
  list, and a node has five shards.
- **No fault was a compaction.** No traced step on either side held a direct compaction or reclaim. The hosts began
  each round with 247 to 424 free 2 MiB blocks on the Zen1 hosts and ended it with 0 to 8.

The reports' whole output is kept beside this record: [the attribution's](attribution-report.md), [the A/B's
steps](lab-report.md) and [the A/B's cell](lab-cell.md).

## What is left

- **The first hand-off after a shard's start** still pays the fault, once a list. A list made and touched at a
  shard's start would move it out of the loop. That is not taken: it is once a start, before any measured window,
  and it would hold about 1.25 MiB a shard from the start, whether or not the shard hosts a group.
- **The finishing step** holds a Zen1 shard 72 to 91 µs at the mean (`handoff:finish`, B's medians' ranges), its
  top bucket 128 µs in the windows. It is the hand-off's longest step now, and under the target.
