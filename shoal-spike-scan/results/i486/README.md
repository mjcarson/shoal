# I486: an ordered range's copy merged over its maps

[Resolved #486](../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md)'s runs, 2026-12-20. The
records are in `../shoal-benchmarks/shoal-spike-scan/results/i486/`; the reports here are written from them.

- `host.sh` is item 468's (`../i468/host.sh`) renamed: it runs `what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`)
  on a lab host in a unit, from release test binaries built for znver1, each at each intent log size
  (`SHOAL_ORDERED_LOG`), two binaries turned ABBA by round, and holds the host's tmdb node, timers and governor and
  puts them back.
- `ab.py` is item 468's with each run's open maps beside its runs, read from its `loaded:` and `restarted:` lines.

| Run | Build | What it ran | Records |
| --- | --- | --- | --- |
| `wip` | the merge alone, each map searched for the lower bound, from the tree before its commit | titan, default, 256 KiB and 16 KiB logs, one round | `wip/titan` |
| `wip2` | and each map's least and greatest read from its leaves | titan, the same, two rounds | `wip2/titan` |
| `wip3` | and kept in its tree, the fix as committed | titan, the same, two rounds | `wip3/titan` |
| `ab` | `a69ca656` against the fix `975a0d90` | four rounds ABBA, titan | `ab/titan`, [ab-report.md](ab-report.md) |
| `ab2` | `a69ca656` against the fix with its lone map's path | four rounds ABBA, titan and europa | `ab2/<host>`, [ab2-report.md](ab2-report.md) |

## What they found

- **The merge alone was not enough at hundreds of maps.** It held a copy to what the range answers, but every step
  searched every map for its lower bound, about 190 ns a map on titan: at 232 maps 13 to 55 steps a read past 100 µs on
  their own cpu (`wip`).
- **Reading each map's bounds from its leaves left about 50 ns a map**, three dependent loads to its first encoding:
  2 to 6 a read (`wip2`). Kept in the tree, a key cost what it costs with no delta, and 0 or 1 a read passed (`wip3`).
- **At one map the heap cost a key 6 to 7%** on titan (`ab`, 159 to 171 ns), its step after every entry; copying a
  lone map's entries straight on made it 6% cheaper than before instead (`ab2`, 161 to 151).
- **The fix as it stands** (`ab2`): at 217 to 236 open maps on titan no first resident read held a step past 100 µs
  on its own cpu where 2,830 to 2,856 had, and a key cost 562 ns where 25,181; later reads held 0 or 1, full steps of
  90 to 160 keys, which reads with no delta hold too (item 487). On europa at 268 to 274 maps none of any read where
  2,145 to 2,197 had, a key 127 ns where 9,648.
