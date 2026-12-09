# O194: every node's allocator collects its heap at mimalloc's ceiling

## What was measured

[O194](../../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)
is M27's first step's finding that mimalloc v2 walks a thread's whole heap every 10,000 of its slow-path allocations
(`generic_collect`), inside whichever of a shard's polls allocated. In process on europa that was some thirty walks a
second a shard, about 600 µs each and up to 3.8 ms. At 1,000,000, the most mimalloc's clamp allows, it was 21 or 22 a
run of a minute.

The lab has run at the ceiling since M27's first step. O194 gives it to every deployed node, once its memory beside
the cell is measured. Planned on 2026-12-09 with the user, and built in this order:

1. **O194's acceptance** put on its reef node before any code. The memory gate is 5% at the medians, the user's
   choice, and the user also asked for a second leg under memory pressure.
2. **The change**, `c0f9742c`:
   - every unit `shoaladm` renders sets `Environment=MIMALLOC_GENERIC_COLLECT=1000000` ([`ALLOCATOR_GENERIC_COLLECT`](code:shoaladm/src/deploy/unit.rs::ALLOCATOR_GENERIC_COLLECT)),
     beside item 353's purge delay;
   - [`every_unit_collects_its_allocators_heap_at_its_ceiling`](code:shoaladm/src/deploy/unit.rs::tests::every_unit_collects_its_allocators_heap_at_its_ceiling)
     holds the line to once, in the service before the start, for a node alone, plaintext and colocated.
3. **[The predictions](predictions.md)**, written before any run.
4. **On the lab**, the reference cell alone (`../m23-lab.sh`, `CELL_ONLY=1`, `CELL_ARMS=rw50,insert100`), at the cell's
   6 GiB and again at 1350 MiB a node.

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o194/`: `lab-quick/` and `lab/` at 6 GiB, and
`lab-pressed/` at 1350 MiB.

## How it was run

- **One build, both sides.** Both sides ran the change's commit `c0f9742c` (node `7fd8bd41…`), built for znver1 in a
  worktree under `target/lab/o194`. Its units render the ceiling.
  - Side A took mimalloc's default back through the drop-in the lab writes (`AB_A_ENV="MIMALLOC_GENERIC_COLLECT=10000"`),
    whose `Environment=` overrides the unit's.
  - Side B ran the unit as it is deployed.
  - Every node's own environment, read from `/proc` after its start (`env.txt`), showed 10000 on every node of side
    A's rounds and 1000000 on every node of side B's, and `MIMALLOC_PURGE_DELAY=100` on both.
- **The cluster.** M23's side cluster `m23` on the lab's three hosts at M23's cores, a factor of three, every setting
  its default.
- **The side-rounds.** Eight a leg, A B B A A B B A, each on a cluster bootstrapped fresh:
  - the cell's first 100,000 rows preloaded;
  - `rw50` and then `insert100`, each warmed 100 s past the 970 EVOs' change of flush and measured 120 s;
  - every member's own figures read each second;
  - each node's resident set read at ready, once loaded, and 60 s after.
- **The hosts.** The tmdb node was stopped on each host, the maintenance timers held and the governors at
  `performance`, all put back after (`m23-host-changes.txt`). Every host was identical to its snapshot after each leg
  (`verify`). `reef.service` was untouched.
- **A quick pass** ran first, one side-round a side with 15 s arms. It ran every step and showed both sides'
  environments as above.

## At 6 GiB (2026-12-09, 18:23 to 19:40 UTC)

**The lab's drives drifted over the leg, the same on both sides.** The cell's inserts fell from 3,208 a second in
round 1 to about 1,800 by round 4, and held there through round 8:

| Round | 1A | 2B | 3B | 4A | 5A | 6B | 7B | 8A |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| rw50 inserts a second | 3,208 | 2,670 | 2,006 | 1,841 | 1,847 | 1,807 | 1,800 | 1,770 |
| insert100 inserts a second | 2,943 | 2,273 | 1,888 | 1,857 | 1,811 | 1,775 | 1,782 | 1,783 |

This is the 970 EVOs moving into their loaded state, as the cell's climb and its fall record
([Resolved #359](../../../docs/src/appendix/resolved/the-cells-own-climb.md),
[Resolved #351](../../../docs/src/appendix/resolved/the-cells-fall-is-the-drives.md)). europa's Optane wrote in
0.02 ms throughout, and the Zen1 drives were at 35 to 48 °C, far below throttling.

The drift lands on round 1, an A, and on rounds 2 and 3, both B. Fewer inserts leave fewer rows resident, so side B's
resident sets are biased up by more rows. The memory is read two ways:

- the resident sets the criteria name, from `cell-ab-report.py`;
- what each node holds beyond what its engine counts for its rows and indexes, which does not move with how many rows
  a round inserted. It comes from `overhead-report.py`, at the last second of each arm.

Medians over the four side-rounds a side, the range beside each
([every figure](lab-report.md), [beyond the rows](lab-overhead-report.md)):

| Figure | Side A (10,000) | Side B (1,000,000) | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| resident loaded MiB, europa | 1,804 [1,771, 2,164] | 1,836 [1,756, 1,921] | 1.018 | no |
| resident loaded MiB, hyperion | 1,678 [1,651, 2,098] | 1,736 [1,606, 1,877] | 1.034 | no |
| resident loaded MiB, titan | 1,671 [1,638, 2,072] | 1,741 [1,619, 1,916] | 1.042 | no |
| resident at rest MiB, europa | 1,803 [1,770, 2,163] | 1,836 [1,756, 1,921] | 1.018 | no |
| resident at rest MiB, hyperion | 1,683 [1,653, 2,100] | 1,742 [1,611, 1,879] | 1.035 | no |
| resident at rest MiB, titan | 1,673 [1,639, 2,070] | 1,747 [1,624, 1,919] | 1.044 | no |
| rows MiB at insert100's end, each host | 633 | 656 | 1.036 | no |
| beyond rows and indexes MiB, insert100, europa | 1,013 [956, 1,109] | 956 [920, 1,050] | 0.943 | no |
| beyond rows and indexes MiB, insert100, hyperion | 828 [793, 1,004] | 837 [784, 964] | 1.012 | no |
| beyond rows and indexes MiB, insert100, titan | 863 [801, 1,009] | 875 [792, 944] | 1.014 | no |
| beyond rows and indexes MiB, rw50, europa | 874 [864, 907] | 791 [782, 924] | 0.905 | no |
| beyond rows and indexes MiB, rw50, hyperion | 669 [666, 822] | 686 [670, 772] | 1.026 | no |
| beyond rows and indexes MiB, rw50, titan | 672 [666, 937] | 694 [677, 781] | 1.033 | no |
| partitions evicted for memory, any host, either arm | 0 | 0 | - | - |
| rw50 inserts a second | 1,844 [1,770, 3,208] | 1,907 [1,800, 2,670] | 1.034 | no |
| insert100 inserts a second | 1,834 [1,783, 2,943] | 1,835 [1,775, 2,273] | 1.001 | no |
| rw50 insert p99, ms | 30.73 [21.44, 31.92] | 30.18 [25.54, 31.42] | 0.982 | no |
| insert100 insert p99, ms | 31.62 [25.01, 32.42] | 31.97 [28.56, 32.53] | 1.011 | no |
| rw50 get p99, ms | 0.855 [0.809, 0.915] | 0.845 [0.784, 0.910] | 0.988 | no |
| insert100 insert p99.9, ms | 39.12 [32.43, 40.06] | 39.49 [36.19, 39.78] | 1.009 | no |

- **The resident sets are within the gate on every host**: 1.8% to 4.4% higher on side B at the medians, the ranges
  overlapping, in the direction the drift puts more rows.
- **Beyond its rows and indexes, a node held no more at the ceiling**: 0.905 to 1.033 of side A's, about the 3.6% more
  rows side B's rounds held at most. So the rarer collection left no memory behind that the engine does not count.
- **No node evicted a partition on either side**: the cell peaks under a third of a 6 GiB budget.
- **Nothing a client sees moved**: the rates, p50s, p99s and p99.9s are within 4%, the ranges overlapping. The cell's
  tail in the drives' loaded state is their flushes of about 3 ms (Resolved #351), behind which a write waits
  whatever its shard's polls do. A Zen1 shard's collections were not timed here.

## Under pressure, at 1350 MiB a node (2026-12-09, 19:40 to 20:57 UTC)

The same build and sides as at 6 GiB, the cluster's memory set to 1350 MiB a node (`NODE_MEMORY=1350MiB`). Every node
reported a budget of 1,286 MiB (`memory_budget`, 1,348,403,200 bytes). That is about three quarters of what the cell
left a node holding at 6 GiB once the drives were loaded, so every node evicted through both arms. The leg started
under a minute after the first ended, and its rounds held steady from the first: rw50 at 1,699 to 1,742 inserts a
second and insert100 at 1,660 to 1,679 through all eight. Round 1's warmup opened at about 3,700 inserts a second and
fell within 20 s, its get p99 rising from 0.9 to 3.2 ms as it did. Every node of side A's rounds ran 10000 and every
node of side B's 1000000 (`env.txt`).

Medians over the four side-rounds a side, the range beside each ([every figure](lab-pressed-report.md),
[beyond the rows](lab-pressed-overhead-report.md)):

| Figure | Side A (10,000) | Side B (1,000,000) | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| partitions evicted for memory, both arms, europa | 934,648 [915,515, 964,878] | 930,884 [910,361, 1,011,792] | 0.996 | no |
| partitions evicted for memory, both arms, hyperion | 895,247 [870,896, 971,216] | 922,750 [900,185, 947,322] | 1.031 | no |
| partitions evicted for memory, both arms, titan | 807,818 [722,294, 900,369] | 785,972 [758,333, 816,125] | 0.973 | no |
| evicted a thousand rows acked, rw50, europa / hyperion / titan | 908 / 852 / 664 | 947 / 861 / 620 | 1.043 / 1.010 / 0.934 | no |
| evicted a thousand rows acked, insert100, europa / hyperion / titan | 947 / 964 / 928 | 908 / 956 / 942 | 0.959 / 0.992 / 1.014 | no |
| resident loaded MiB, europa | 2,374 [2,319, 2,470] | 2,392 [2,263, 2,463] | 1.008 | no |
| resident loaded MiB, hyperion | 1,399 [1,308, 1,446] | 1,421 [1,338, 1,452] | 1.016 | no |
| resident loaded MiB, titan | 1,316 [1,305, 1,346] | 1,334 [1,329, 1,364] | 1.014 | no |
| beyond rows and indexes MiB, insert100, europa / hyperion / titan | 1,325 / 967 / 975 | 1,375 / 968 / 973 | 1.038 / 1.001 / 0.998 | no |
| beyond rows and indexes MiB, rw50, europa / hyperion / titan | 949 / 1,013 / 927 | 971 / 1,011 / 906 | 1.024 / 0.999 / 0.978 | no |
| rw50 inserts a second | 1,725 [1,718, 1,742] | 1,720 [1,699, 1,736] | 0.998 | no |
| insert100 inserts a second | 1,675 [1,664, 1,679] | 1,668 [1,660, 1,677] | 0.996 | no |
| rw50 insert p99, ms | 32.04 [31.97, 32.14] | 32.10 [32.06, 32.96] | 1.002 | no |
| insert100 insert p99, ms | 33.66 [33.41, 33.89] | 34.02 [33.57, 34.27] | 1.010 | no |
| rw50 get p99, ms | 3.904 [3.677, 3.923] | 3.936 [3.771, 4.907] | 1.008 | no |
| rw50 get p99.9, ms | 8.35 [8.22, 9.02] | 8.91 [8.45, 9.56] | 1.067 | no |

- **A node at its budget evicted no more at the ceiling**: 0.973 to 1.031 of side A's partitions over both arms on each
  host, and 0.934 to 1.043 for every thousand of the cell's rows, the ranges overlapping on every reading. Every eviction
  was begun by the resident set (`evicted_by_resident`), never by the budget's count of rows, except europa's in
  insert100, below.
- **The resident sets held where eviction holds them**, within 1.6% of side A's.
- **What a client sees did not move**: the rates within 0.4%, the insert and get p99 within 1%. The get p99.9 was 6.7%
  higher, the ranges overlapping, from reads of evicted rows reaching the 970 EVOs, whose own tail it is (Resolved #359).
- **europa passed its floor in insert100 on both sides**, as `tables/memory-and-eviction.md` describes a node whose
  budget is under what no eviction can free: about 5,250 floor checks an arm, every eviction of that arm at the floor
  (`evicted_at_floor`), and a resident set of about 2.4 GiB loaded. europa leads every group and runs six shards, so it
  holds the most WAL rows not yet merged and the most of what its engine does not count (1,325 MiB beyond its rows and
  indexes, against hyperion's and titan's 970). It ran the same on both sides, so it is the budget's, not the
  setting's.

## O194's criteria

| Criterion | Reading | Met |
| --- | --- | --- |
| 1. Every unit sets `MIMALLOC_GENERIC_COLLECT=1000000` once, before its start | `every_unit_collects_its_allocators_heap_at_its_ceiling` passes, and failed before the change | yes |
| 2. At 6 GiB each host's resident set, loaded and at rest, at most 5% above side A's | 1.018 to 1.044 at the medians, the drift's extra rows on side B included; 0.905 to 1.033 beyond the rows and indexes | yes |
| 3. At 6 GiB no node evicts for its memory | none on either side | yes |
| 4. Both legs: inserts a second within 5%, insert and get p99 within `max(1.10 ×, + 0.1 ms)` | 0.996 to 1.034 and 0.982 to 1.011 | yes |
| 5. Under pressure each host's partitions evicted at most 5% above side A's | 0.973 to 1.031 over both arms, every eviction counted whatever began it | yes |

## The predictions

[Written before any run](predictions.md), and not amended. Held:

1. **`env.txt` showed the setting each side ran**: 10000 on every node of side A's rounds, from the drop-in over the
   unit's, and 1000000 on every node of side B's, both legs, `MIMALLOC_PURGE_DELAY=100` on all.
3. **No eviction at 6 GiB** on either side.
5. **The insert p99.9 the same at 6 GiB**: 1.009 on insert100 and 1.000 on rw50, the ranges overlapping. It did not
   fall: the cell's tail there is the drives' flushes.
6. **Evictions under pressure within 5%**: 0.973 to 1.031 over both arms on each host.
7. **The resident sets under pressure the same within 2%**: 1.008 to 1.016 loaded.

Missed, both by the 6 GiB leg's drive drift, which put more rows on side B:

2. **Resident sets at 6 GiB within 3%**: 1.018 on europa, but 1.034 to 1.044 on hyperion and titan, though within the
   5% gate. Beyond the rows and indexes they were 0.905 to 1.033, the drift's extra rows taken out.
4. **The rate and p99 within 2% at 6 GiB**: the p99s were (0.982 to 1.011), but rw50's inserts a second were 1.034,
   side B's rounds 2 and 3 having run before the drives settled. At 1350 MiB, its rounds steady, every rate and p99
   was within 1%.

## What it does not show

- **A Zen1 shard's collections themselves.** Neither leg timed a poll, so how long a collection holds a Zen1 shard
  is not measured here. The cell's tail in the drives' loaded state is their flushes, so the cell could not show it.
  O194's in-process figures on europa are the poll's measure.
- **A heavier mix of cross-thread frees.** The cell's rows are one size and its writes one shape. A load whose shards
  free many of each other's blocks in size classes they then stop allocating in would hold more until a collection,
  which this cell does not make.
