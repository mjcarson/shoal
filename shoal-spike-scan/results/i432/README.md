# Item 432's loop

[Item 432](../../../docs/src/appendix/known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable):
a fixture cluster's start found no control leader for fifteen seconds under a workspace run's load, both voters
reachable. Since I432 (`f8acc2b5`) a start refused for want of a leader, or slower than 2 s, carries every node's
control metrics, and `SHOAL_FIXTURE_STARTS` records every start as a JSON line. These scripts looked for it on
2026-12-06; every record is in `../shoal-benchmarks` at this path.

| Script | What it runs | Its record |
| --- | --- | --- |
| `loop.sh <label> <rounds> <binary>` | item 432's five rows beside the seven heaviest at six threads, on btrfs `target/`, europa's tmdb node stopped and started again on every way out; the five rows' child logs at INFO, kept under `target/lab/i432/logs` only for a round that failed or met a start past 5 s | `before/`: I432l, ten rounds, 150 starts, slowest 803 ms, none refused |
| `suite.sh <label> <binary>` | the whole fixture once at six threads on btrfs, the tmdb node left running as in the runs that met item 432, no child logs | `suite-tmdb/`: I432s, 330 starts, p99 654 ms, none refused but the two rows that cut every control lane |
| `workspace.sh` | the workspace recount in `/optane/shoal-target`, the tmdb node stopped | `workspace/`: 3,745 run, five known rows failing |
| `report.py <dir> [slow_ms]` | reads a record's `starts/r*.jsonl`: each round's starts and percentiles, and each slow or refused start's tries and every node over its window (terms, candidacies, leaders, vote and append answer times on both ends, vote saves) | |

Run every script from the repository's root, as a `systemd-run --user` unit with `-p LimitNOFILE=524288 -p
LimitMEMLOCK=infinity`, on a fixture binary copied out of `target/` so a rebuild cannot change it mid-loop. Never two
glommio test binaries at once. `reef.service` is never touched.
