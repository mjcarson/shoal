# I379's lab run: a bench's kill event, its catch-up judged on the node that came back

## What was measured

[Items 209 and 379](../../../docs/src/appendix/resolved/bench-catch-up-on-the-victim.md): a `shoaladm bench` `kill` or
`stop` event marked its node `converged` on a member that stayed up, whose own lag reads none whatever the node does.
The fix judges the node's own copies against what the other members' copies committed. This run is the build before
and the fix side by side, on the same cluster shape and load. It is not an A/B of anything's speed.

- **Sides.**
  - *before*: `6dd260ce`, the tree before the fix.
  - *after-e3c058ed*: the fix as first committed, judging the node against the others' reads of the same poll.
  - *after*: `5db0e6ec`, the fix as kept, judging against the others' reads of the poll before.

  Each side's `tmdb-dataset-loader` is built in a worktree beside the repo with znver1, `--release`. Every side runs
  one node program, the fix's, since the engine is the same on all three.
- **The cluster.** `i379-bench`, the bench's own copy of `lab.yml`: europa, titan and hyperion at a factor of three, two
  shards and 2 GiB a node. europa's roots are on the Optane and titan's and hyperion's on `/xfs`, with one pool device a
  node in a directory made for the run and removed after. It ran beside the user's `tmdb` cluster
  (`--allow-neighbours`), which kept running.
- **The run** (`side.sh`): `rw50` at 16 a bundle, a 5 s warmup and 60 s measured, 20,000 rows preloaded, titan killed
  at 20% and started again at 45% (about 15 s down), `--event-timeout 300`. Two runs a side, each after a wipe and a
  preload. The driver ran on europa.
- **Where it ran:** titan and hyperion are Ryzen Embedded V1756B (Zen1, kernel 7.0.0-44), and europa is a Ryzen 9
  7945HX. Governors were as found, and the run was taken on 2026-12-05.

The captures, the run logs and `report.md` (from `report.py`) are in
`../shoal-benchmarks/shoal-spike-scan/results/i379/`.

## Results

Times are seconds on the arm's clock. A sample is `time: entries`.

| Side | Run | Kill | Restart | Converged | Converged less restart | Inserts ran out | First sample |
| --- | --- | --- | --- | --- | --- | --- | --- |
| before | 0 | 18.5 | 34.0 | 35.0 | 1.0 | 57.0 | 0 at 35.0 s |
| before | 1 | 18.4 | 33.5 | 37.5 | 4.0 | 55.4 | 0 at 34.5 s |
| after-e3c058ed | 0 | 18.5 | 33.5 | 60.1 | 26.6 | 59.2 | 46,588 at 35.2 s |
| after-e3c058ed | 1 | 19.1 | 33.5 | 56.8 | 23.3 | 57.0 | 45,466 at 35.0 s |
| after | 0 | 18.5 | 33.9 | 40.7 | 6.8 | 57.3 | 44,393 at 35.4 s |
| after | 1 | 18.5 | 33.5 | 39.1 | 5.5 | 57.7 | 31,161 at 35.0 s |

- **before** marked `converged` 1.0 s and 4.0 s after the restart. Its samples are the lag of a member that stayed
  up, which was 0, 4 and 56 entries.
- **after-e3c058ed** shows titan 45,000 to 46,600 entries behind 1.5 s after its restart, the moment the build before
  had marked it caught up, and about 2,000 behind by 7 s. It then held 30 to 1,800 entries short of the others' reads
  of the same poll for twenty seconds and more, and marked `converged` only when the arm's inserts ran out.
  - That remainder is the reads' age, not titan's lag. A member's `Replication` read is its shards' last report, up to
    a detector tick (500 ms) old, so two nodes' reads of one poll differ by up to a tick of a steady load.
- **after** judges titan against the others' reads of the poll before. It shows titan 44,393 and 31,161 entries
  behind, falling to none, and marks `converged` 6.8 s and 5.5 s after the restart, while the load still ran (inserts
  until 57 s).

```text
before, run 1:          34.5 s: 0, 35.5 s: 4, 36.5 s: 56, 37.5 s: 0, 38.5 s: 0
after, run 0:           35.4 s: 44,393, 36.6 s: 37,644, 37.6 s: 28,338, 38.7 s: 11,117, 39.7 s: 7,004, 40.7 s: 0, 41.8 s: 0
after, run 1:           35.0 s: 31,161, 36.0 s: 29,652, 37.0 s: 19,233, 38.1 s: 10,923, 39.1 s: 0, 40.1 s: 0
```

## Afterwards

- `shoal-tmdb` was active on all three hosts.
- No `*-bench` unit, drop-in or deploy directory of `i379-bench` was left.
- The three device directories made for the run were empty, and were removed.
- `target/lab/i379/state` was empty.
