# I453's lab A/B: every table's queries name their keys

## What was measured

[Item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md) names every query's key beside its identity:
a client encodes each key's name into the query, and a node checks the names cover the query's keys, narrows them with
the keys for every shard and every parked read, and compares each partition's live row's key with them where it reads
or writes. An insert is judged against its partition's live row too, which probes the archive map where nothing is
resident. This is the lab's before and after of the paths a schema's benchmark workloads drive.

- **Side a** is `44a486ae`, the tree before (its one change past `2c3670b6` is a test). **Side b** is `fb0da259`, the fix.
- **The driver** is `shoal-workload` of each side, built with znver1 and one codegen unit
  (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, the note `codegen-units-move-ab-figures`), each in a worktree of its own.
- **The arms**: `macro/insert_unsorted`, `macro/get_resident`, `macro/get_archived`, `macro/fanout/evicted/64` (a get of
  64 keys), and the read-write grids `macro/grid/unsorted/r50/1024` and `macro/grid/sorted/r50/1024`, each one run of
  `shoal-workload run` at full scale.
- **Where.** titan (Zen1, kernel 7.0.0-44), governor `performance`, its tmdb node stopped, both put back after
  (`schedutil`, tmdb active). A standalone node of two shards on cpus 2 and 4 (`exclude_cores: [0, 3]`, `conf.yml`), the
  client under `taskset -c 6,7`, `/opt/shoal` wiped before every run, locked memory unlimited,
  `MIMALLOC_PURGE_DELAY=100`. Every run is under 10 s, short of the 970 EVO's change of flush.
- **Rounds.** Four, `ab-host.sh`, side a first in odd rounds and b in even ones (2026-12-08, 04:48 to 04:55 UTC).

The runs and the host's log are in `../shoal-benchmarks/shoal-spike-scan/results/i453/`. `report.py` made the table.

## Results

Each cell is the median over four rounds `[least, greatest]`; a change is a result only where the ranges are disjoint.

| Arm | Figure | Before (a) | After (b) | Change | Disjoint |
| --- | --- | ---: | ---: | ---: | --- |
| `macro/fanout/evicted/64` | wall ms | 118.3 [116.6, 118.8] | 127.8 [127.1, 129.0] | +8.1% | yes |
| `macro/fanout/evicted/64` | get p50 µs | 665.0 [646.4, 669.7] | 774.5 [759.3, 788.7] | +16.5% | yes |
| `macro/fanout/evicted/64` | get p99 µs | 10,783.8 [10,639.8, 11,161.3] | 11,321.1 [11,025.4, 12,119.0] | +5.0% | no |
| `macro/get_archived` | wall ms | 1,610.1 [1,584.4, 1,699.3] | 1,691.8 [1,616.4, 1,781.4] | +5.1% | no |
| `macro/get_archived` | get p50 µs | 521.2 [514.5, 550.2] | 544.7 [521.8, 565.9] | +4.5% | no |
| `macro/get_archived` | get p99 µs | 1,003.4 [964.1, 1,072.9] | 1,060.4 [992.3, 1,202.3] | +5.7% | no |
| `macro/get_resident` | wall ms | 801.3 [786.3, 824.8] | 872.7 [830.9, 911.1] | +8.9% | yes |
| `macro/get_resident` | get p50 µs | 238.6 [236.9, 261.0] | 270.7 [239.3, 284.6] | +13.5% | no |
| `macro/get_resident` | get p99 µs | 448.2 [426.3, 550.6] | 520.7 [474.4, 654.2] | +16.2% | no |
| `macro/grid/sorted/r50/1024` | wall ms | 2,588.9 [2,533.2, 2,646.6] | 2,603.8 [2,569.0, 2,647.7] | +0.6% | no |
| `macro/grid/sorted/r50/1024` | read p50 µs | 518.8 [503.9, 543.8] | 512.4 [471.4, 522.6] | -1.2% | no |
| `macro/grid/sorted/r50/1024` | read p99 µs | 2,555.9 [2,356.4, 3,673.0] | 3,016.6 [2,366.4, 3,822.1] | +18.0% | no |
| `macro/grid/sorted/r50/1024` | write p50 µs | 7,195.2 [7,036.7, 7,312.8] | 7,212.8 [7,104.9, 7,415.3] | +0.2% | no |
| `macro/grid/sorted/r50/1024` | write p99 µs | 15,051.0 [14,110.8, 15,865.7] | 15,637.6 [15,152.0, 16,341.1] | +3.9% | no |
| `macro/grid/unsorted/r50/1024` | wall ms | 2,339.0 [2,302.2, 2,366.5] | 2,344.3 [2,310.8, 2,363.1] | +0.2% | no |
| `macro/grid/unsorted/r50/1024` | read p50 µs | 170.4 [166.8, 174.6] | 171.1 [163.3, 175.0] | +0.4% | no |
| `macro/grid/unsorted/r50/1024` | read p99 µs | 389.2 [360.2, 394.0] | 378.2 [357.7, 408.4] | -2.8% | no |
| `macro/grid/unsorted/r50/1024` | write p50 µs | 6,920.7 [6,636.8, 6,974.9] | 6,891.6 [6,803.3, 6,983.7] | -0.4% | no |
| `macro/grid/unsorted/r50/1024` | write p99 µs | 14,615.0 [14,417.9, 15,208.1] | 14,357.8 [12,919.6, 16,155.4] | -1.8% | no |
| `macro/insert_unsorted` | wall ms | 8,807.9 [7,675.2, 9,503.2] | 7,930.0 [6,365.8, 8,554.4] | -10.0% | no |
| `macro/insert_unsorted` | insert p50 µs | 164,411.0 [121,689.0, 200,181.8] | 128,824.5 [97,887.1, 143,375.2] | -21.6% | no |
| `macro/insert_unsorted` | insert p99 µs | 586,127.9 [517,990.9, 788,295.5] | 576,317.5 [408,163.1, 651,536.7] | -1.7% | no |

- **A get pays for its names.** A resident get's run took 8.9% longer, disjoint: 48,000 gets of one key at sixteen in
  flight, 16.7 µs a get of wall before and 18.2 after, about 1.5 µs a get. A get of 64 evicted keys took 8.1% longer,
  disjoint, about 19.5 µs a get or 0.3 µs a key, its p50 16.5% higher, disjoint. An archived get's 5% is within its
  ranges. Where it goes is not attributed: a name a key is encoded and sorted on the client, carried, deserialized,
  checked to cover the keys, narrowed into new buffers for every shard and every parked read, and compared with each
  live row's key. Filed as O217.
- **Writes moved nothing.** The grids' reads and writes and the inserts are within their ranges, an unsorted insert's
  probe of the archive map among them. No arm inserts into an evicted partition, so the read an insert asks there (O216)
  is not measured here.
