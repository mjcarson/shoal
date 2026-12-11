# I468: an ordered page's index steps on the Zen1 hosts

[Resolved #468](../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md)'s runs, 2026-12-11. The
records are in `../shoal-benchmarks/shoal-spike-scan/results/i468/`; the reports here are written from them.

- `host.sh` runs `what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`) on a lab host in a unit, from release
  test binaries built for znver1, each at each intent log size (`SHOAL_ORDERED_LOG`), two binaries turned ABBA by
  round. It holds the host's tmdb node, timers and governor and puts them back.
- `ab.py` sets the A/B's sides beside each other, a table a host; `steps.py` reads a side cluster's captures, each
  arm's index steps by member.

| Run | Build | What it ran | Records |
| --- | --- | --- | --- |
| `parts` | the lab branch `i468-lab` (`e2baeff2`, on `3db44109`), never merged | each range read whole in one hold timed by its parts on the thread's cpu clock, its page searches counted; titan and europa, default, 256 KiB and 16 KiB logs, one round | `parts/<host>` |
| `wip` | the fix before its commit | titan, the same three shapes, one round: a check before the commit | `wip/titan` |
| `holds`, `holds3` | `i468-lab` (`c722bdd6`, `816822e0`), never merged | every hold past 100 µs printed with its keys, rows, device reads and its range's copy (`I468HOLD`); titan at 256 KiB logs | `holds*/titan` |
| `ab` | `i468-before` (`bfd0db9b`: `3db44109` with the timing's harness) against the fix `0d6ab693` | four rounds ABBA, three shapes, titan and europa | `ab/<host>`, [ab-report.md](ab-report.md) |
| `side-quick` | the fix as it first stood, `0d6ab693`, `m27-node` and `m27` built by `m27-exit-lab.sh` in `target/lab/i468/after` | M27's exit side cluster, one quick round: a cold read after a restart still took 256 a step, so the fix learns over a step's holds since `43f82639` | `side-quick/captures`, [side-quick-steps.md](side-quick-steps.md) |
| `ab2` | `i468-before` against `43f82639` | the A/B again on the fix as it stands | `ab2/<host>`, [ab2-report.md](ab2-report.md) |
| `side` | `43f82639`, built the same way | M27's exit side cluster, four rounds, 2026-12-11 19:47 to 22:38 UTC | `side/captures`, [side-steps.md](side-steps.md), and M27's exit report against M27's exit again, [side-report.md](side-report.md) |

## What they found

- **The merge held the core.** A range's merge searched every run's page for every entry it took, about 40 ns a key
  a run on europa and 130 to 160 on titan; a step of 256 over three runs held titan's core 147 µs (`parts`).
- **A resident index's copy is a second cost**, item 486: right after a load its first ranges copied every open map's
  share, 223 µs at six to nine maps on titan (`holds3`).
- **On the fix as it first stood** (`ab`, `0d6ab693`), after a restart no step of titan's later reads passed 100 µs on
  its own cpu where 187 and 195 a read had, but a first read's cold steps stayed at 256 (124 past in the first resident
  read), and the side cluster's quick pass met them after a restart.
- **On the fix as it stands** (`ab2`, `43f82639`, a step learning over all its holds), no step of titan's reads after
  a restart passed 100 µs on its own cpu, first or later, where 29 to 254 a read had, and its first resident read one
  at most where 140 had; a key cost 0.40 to 0.49 of what it did. Europa's steps stayed at 256. On an index of hundreds
  of open generations a read costs 1.4 times the cpu on titan and 2.1 on europa, in shorter steps (item 486).
- **On M27's exit side cluster at `43f82639`** (`side`), 162 of 2,354,694 index steps on titan and hyperion passed 100
  µs on their own cpu where 16,995 of 2,259,855 had in M27's exit again: 1 to 18 a capture of a read of entries where
  135 to 1,357. A key cost them 299 to 322 ns where 535 to 589. The criterion, none in any round, is not met; the steps
  left are not attributed, the longest 160 keys in 242 µs, five times the mean a key (item 487).
- **The same run read whole rows beside the cell at 250 rows a second where 891**, each node's devices keeping the cost
  a byte the read of entries before it taught them, 101 to 204 ns on hyperion where the first run's fell to 23 to 40 in
  a minute (item 488, suspected to be Resolved #467's wake rule).
