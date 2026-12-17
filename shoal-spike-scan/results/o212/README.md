# O212: a scan page's polls counted by their wall

[O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)
took the thread-cpu clock out of a page's merge, wave reader and task polls (F157): each poll counts its wall as its
own cpu unless a test asks for the thread's clock (`faults::exact_poll_cpu`, `SHOAL_EXACT_POLL_CPU=1`). Decided with
the user on 2026-12-17, after a mapped perf event was ruled out (europa's `perf_event_paranoid` is 4) and a read only
past a bound could not skip a poll's start. This is its before and after, in process on europa.

## How it was run

- **Sides.** A is `f44ea802`, the commit before; B is O212's commit `4f88c389`. Each was built as one codegen unit
  (`build.sh`, `target/lab/o212-ab/wt-{a,b}/target-cgu1`), and with frame pointers for its profile (`target-prof-fp`),
  every build one after the other.
- **Runs.** `inproc.sh`: `what_a_merge_costs` on mimalloc, eight rounds A B B A B A A B, the data directory on
  `/optane` wiped before each, the shard on cpu 8 and the client on 12 to 14. Side B ran as a node does, its parts by
  the wall. Europa's tmdb node was stopped for the runs and started again after the workspace run; reef.service was
  left running.
- **Profiles.** `perf.sh`: one whole run a side under `perf record -C 8 -e cycles -F 1000 --call-graph fp -k mono`,
  read by O189's `perf-groups.py` and summed by `clock-share.py`.
- The runs, profiles and groups are in `../shoal-benchmarks/shoal-spike-scan/results/o212/`.

## What it found

- **The shard thread's cpu a row fell on every way, every range disjoint**
  ([the report](inproc-report.md)):
  - archived rows of a kibibyte, every row handed out: from 2,367 ns [2,361, 2,373] to 2,220 [2,217, 2,230], 147 ns
    or 6.2% less. O212's criterion was at least 100 ns less, disjoint.
  - archived ways 6 to 14% less;
  - resident ways 7 to 22% less, the most where a tablet's walk holds about 12 partitions (kibibyte items at a
    quarter of the rows: 1,435 to 1,177 ns a row on the sum).
- **Resident scans ended 7 to 21% sooner by the wall**, and the archived kibibyte table about 4% sooner.
- **The page parts' clock syscalls are gone** ([the profiles](profile-report.md)): 339 to 668 M kernel cycles a table
  and state on side A, none on side B. The clock in all fell from 3.3 to 10.3% of the shard to 0.3 to 2.7%.
- **What is left is F130's steps' clock**: 2.0 to 2.7% of a resident scan's shard, filed as
  [O235](../../../docs/src/appendix/optimizations.md#o235-a-walks-loop-step-reads-its-threads-cpu-clock-by-syscall-twice-and-its-counters-once).
  An archived scan's steps are under 0.2%.
- **The parts' own figures are now walls.** Side B's merges and readers read 5 to 19% less than side A's
  thread-clock figures, though a wall is the larger of the two: side A's figures held part of each clock read.
- **A side effect, small**: an archived kibibyte table of 200,000 rows took about 5% more merge and reader polls a
  walk on side B (1.93 to 2.02), its polls ending sooner against the same reads.
