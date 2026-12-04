# I378's lab A/B: an update held to its node's row bound

## What was measured

[Item 378](../../../docs/src/appendix/resolved/update-row-bound.md) puts a judgment on every update's path: the row is
measured as the update would leave it, with the update's values swapped in and back out, and the update is refused
`RowTooLarge` if it would grow the row past its node's row bound. In process that judgment costs about 8 ns at any row
width (the resolved page's Performance). This is the lab's before and after of the whole update path.

- **Side a** is `95863904`, the tree before. **Side b** is `021fbd8c`, the fix. Its intents archived 8 bytes larger,
  every bounded payload held inline, until the follow-up commit boxed them; the shipped tree writes side a's bytes.
- **The driver** is `i378_updates`, a lab branch's program on each side (`lab/i378-a`, `lab/i378-b`, never merged; its
  source is beside the runs). It starts a standalone node of a two-field schema in process from `conf.yml`, inserts
  10,000 rows at a width, updates for 3 s to warm, then times 20 s of 16 writers updating every row in turn, each update
  a fresh value of the width. Every update is within the default frame's row bound, so every one is judged and applied.
- **Where.** titan (Ryzen Embedded V1756B, Zen1, kernel 7.0.0-44), governor `performance`, its tmdb node stopped, both
  put back after (`schedutil`, tmdb active). The node's two shards on cpus 2 and 4 (`exclude_cores: [0, 3]`), the
  client under `taskset -c 6,7`, storage on `/opt/shoal` wiped before every run, locked memory unlimited, mimalloc with
  `MIMALLOC_PURGE_DELAY=100`. Both sides built with znver1 and one codegen unit.
- **Rounds.** Four, `ab-host.sh`, side a first in odd rounds and b in even ones, at 64 B, 1 KiB and 16 KiB. A run is
  about 57 s, most of it the inserts one at a time, short of the 970 EVO's change of flush past a minute.

The runs, the host's log and the driver are in `../shoal-benchmarks/shoal-spike-scan/results/i378/`. `report.py` made
the table.

## Results

Each cell is the median over four rounds `[least, greatest]`.

| Width | Figure | Before (a) | After (b) | Change | Disjoint |
| ---: | --- | ---: | ---: | ---: | --- |
| 64 B | updates/s | 2,133 [1,437, 2,148] | 2,130 [804, 2,139] | -0.1% | no |
| 64 B | p50 µs | 7,138 [7,094, 9,373] | 7,080 [6,965, 19,682] | -0.8% | no |
| 64 B | p99 µs | 14,999 [13,728, 24,454] | 14,732 [14,405, 30,005] | -1.8% | no |
| 1,024 B | updates/s | 1,974 [1,764, 2,147] | 2,008 [1,751, 2,118] | +1.8% | no |
| 1,024 B | p50 µs | 7,259 [7,121, 7,544] | 7,247 [7,002, 7,586] | -0.2% | no |
| 1,024 B | p99 µs | 19,174 [15,466, 23,777] | 18,638 [15,291, 22,953] | -2.8% | no |
| 16,384 B | updates/s | 757 [705, 886] | 757 [687, 829] | -0.1% | no |
| 16,384 B | p50 µs | 21,044 [18,538, 21,784] | 20,300 [18,926, 22,165] | -3.5% | no |
| 16,384 B | p99 µs | 45,590 [44,591, 45,847] | 46,476 [43,567, 49,582] | +1.9% | no |

- **No difference is a result**: every pair of ranges overlaps, and every median moved by under 4%, either way.
- **The path is bound by its syncs.** Sixteen writers wait about 7 ms each for their update's flush at 64 B and 1 KiB,
  21 ms at 16 KiB; 8 ns of judgment is a millionth of that.
- **Round 4 at 64 B was slower on both sides** (a 1,437 updates/s, b 804, against 2,125 to 2,148 for every other run at
  that width), so it was the host, not either build; rounds 1 to 3 agree within 1%.
