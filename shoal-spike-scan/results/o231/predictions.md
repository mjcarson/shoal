# O231's predictions, written before the fix is built

Written 2026-12-24, after the first A/B ([system malloc](inproc-system-report.md), [mimalloc](inproc-mimalloc-report.md)) placed the slow run and before a line of the fix. The fix, decided
with the user from that placement: a partition a count's walk counts and does not copy, at its capture (O184) or
from its entry (O185), adds its rows to a running count on the walk's page and pushes no `WalkedPartition`, so a
count's walk of 65,536 such partitions allocates nothing for them. A page that counts its rows alone folds that
count as it folds each partition's rows today.

**Side C** is the fix, built beside the first A/B's two sides: A (`032831ad`, the commit before O204 with O231's
harness) and B (`1c4bbea0`, O231's harness at the tip). C runs alternated with them, twelve rounds a side on each
allocator: the system's malloc (the criterion's set, as O204 measured) and mimalloc at a node's setting. Each figure
is a side's median over its rounds and its range, as `inproc-report.py` reads them.

## On the archived tick count

1. **The criterion: C's slowest run of three is no slower than A's, the ranges overlapping**, on the system's
   malloc (`tick-count-slowest-seconds-archived`, A 0.129 s [0.128, 0.131] in the first A/B). And on mimalloc
   too (A 0.1275 [0.126, 0.128]).
2. **C's shards fault no page in its second and third runs** on the system's malloc, as A's do (B: 23,560 a run),
   and fault no more in its first run than A's range allows (A: 4,818 [4,714, 6,663]; B: 40,560).
3. **C's shards spend less cpu a run than B's, disjoint, on both allocators,** at least half of B's rise over A
   gone: on mimalloc at most 115 ms a run (A 104.6, B 124.7), on the system's malloc at most 128 ms (A 104.8,
   B 150).
4. **Its walks, pages and map reads are B's:** 10 walks a run, 4 of them at `AGGREGATE_WALK_LIMIT`, 4 pages and 176
   map reads, every round.
5. **Its median run is no slower than B's**, the ranges overlapping or C's below.

## Everything else

6. **No other way is slower than on B**, the ranges overlapping or C's below: the rows control and every sum,
   resident and archived, whose walks hand out partitions with bytes and are not touched.
7. **The resident tick count**, whose 43 walks a run hand out about 9,300 partitions a count's capture counted,
   **and both sales counts keep their walks**, and none is slower than on B.
8. **Every total is every row**, counted once and summed to the client's own, in every run of every side, as the
   harness asserts.
