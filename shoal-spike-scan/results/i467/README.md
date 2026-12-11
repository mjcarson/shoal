# I467: a mixed layout's covering pages on titan

[Resolved #467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md)'s runs on titan,
2026-12-11. X21's pages leg runs in process (`x21-lab.sh`, `x21-host.sh`) on the lab branch `i467-lab` in
`target/lab/i467/wt`, never merged. That branch adds X21's harness on the product's order index (M27's exit's two lab
commits) and I467's instrumentation:

- each scan read's place is counted by its kind (index page, map run, records, chain, a record alone), with how long
  it was held;
- every window a device learns its cost from is logged, with its reads by kind and its longest;
- the driver records every device's pace by arm, by the index's check and by each start, with a 1 s series;
- `PAGE_ARMS` and `PAGE_SKIP_CHECK` run archived arms alone.

The records are in `../shoal-benchmarks/shoal-spike-scan/results/i467/`. The reports here are written by
`i467-report.py` from them, and `offcpu.bt` is the probe that told the drive's latency from the shard's.

| Run | Build | What it ran | Report |
| --- | --- | --- | --- |
| `quick` | `515ed68b`, HEAD `5497d7fd` and the lab | day-major mixed and SSD layouts once at a tenth of the sensors, before the fix | [quick-report.md](quick-report.md) |
| `probe` | the same | day-major mixed, the check skipped, `each:1` then `covering:1`, `offcpu.bt` beside it from the restart | [probe-report.md](probe-report.md) |
| `quick-fixed` | `5c43a9c5`, the fix `e7a35dc1` and the lab | the quick pass again on the fix | [quick-fixed-report.md](quick-fixed-report.md) |
| `after` | the same | day-major SSD and mixed layouts, four rounds each, the layouts turned by round | [report.md](report.md) |

## What they found

- **Before the fix** (`quick`), a third of the check's SSD reads after the restart held their place 8 to 16 ms. The
  first window taught the SSD 942 ns a byte, and archived covering pages read 899 entries a second on the mixed layout
  against 322,115 on the SSD layout.
- **With the check skipped** (`probe`), the SSD learned nothing before the covering arm, which read 353,277 a second
  on the mixed layout. `offcpu.bt` found the shard threads never blocked on the disk, and the 970 EVO's own requests
  bimodal at 1 to 2 ms and 8 to 32 ms.
- **The drive alone.** fio's 4 KiB direct reads on `/xfs`, the tmdb node held: about 100 µs under 50 ms idle, 0.4 ms at
  120 ms, about 14 ms from 300 ms (the resolved page's table).
- **On the fix** (`after`), every round's check set its wake reads aside (about 90 index and 80 map reads a round) and
  taught the SSD 32 to 38 ns a byte. Archived covering pages, one in flight:

  | Layout | Entries a second, median [range] |
  | --- | ---: |
  | day-major, SSD | 25,292 [25,087, 25,533] |
  | day-major, mixed | 23,230 [22,972, 27,827] |
  | **mixed over SSD** | **0.918** |

  M27's exit again read 624 against 9,224 there (0.068). Both layouts' covering pages are now held at the share,
  their SSD busy about 75 ms a second at 34 to 35 ns a byte, and the SSD layout reads 2.7 times what M27's build did.

Every host matched its snapshot after the runs (`verify`). Each run's holds and restores are in its `host-changes.txt`.
