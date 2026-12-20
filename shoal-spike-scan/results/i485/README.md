# Item 485's records

[Item 485](../../../docs/src/appendix/resolved/merge-quarantine-waited-by-its-count.md):
`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` failed three workspace runs, *the merge's corrupt
record never quarantined its copy*, and passed alone after each. The row looked at the follower's copies quarantined
now, and the leader's repair lifted the merge's quarantine within a second, judging the copy clean with nothing
installed ([item 496](../../../docs/src/appendix/resolved/unreadable-copy-installed-whatever-its-digest.md)). These
scripts and runs established it on 2026-12-20; every record is in `../shoal-benchmarks` at this path.

| Script or run | What it runs | Its record |
| --- | --- | --- |
| `loop.sh <label> <rounds> <binary>` | the row beside the fixture's seven heaviest at six threads, one fixture binary from `/optane/shoal-target`, europa's tmdb node stopped and started again on every way out; the row's children log the repair, compactor and groups at INFO, kept under `target/lab/i485/logs` only for a round the row failed; each round's quarantine and lift read into `windows.txt` | `before/`: 30 rounds with the row's looks recorded and its old wait, 30 passing, the quarantine held 510 to 1,061 ms |
| the row widened, by hand | a scratch build with 1.5 s asleep before each `GROUPS` look, alone, three runs each with the old wait and the new | `widened/`: the old wait failed 3 of 3 with the workspace's message; the new one passed it and failed 3 of 3 at the install, which found item 496 |
| the row on the engine before item 496, by hand | the row as committed, asking for the install and for the follower's checkpoint past every later write, alone, three runs on `ac42f4bf` with the row's change | `i496-unfixed/`: 3 of 3 failed, *never repaired by an install*, 62.7 to 62.9 s, and its repair events |
| the row with item 496's fix, by hand | the same, alone, three runs | `fixed-alone/`: 3 of 3 passed, 3.33 to 3.50 s, and its repair events |
| `workspace.sh <label>` | the workspace RUNS times back to back in `/optane/shoal-target` at six threads, europa's tmdb node stopped; only the row's children keep logs | `workspace/`: I485a to I485c |

The scratch build is not kept: it was the committed row with `std::thread::sleep(Duration::from_millis(1500))` before
each look's `groups_of`, marked and removed after. The loop loaded the row too lightly to fail it, since the row
starts before the heavy rows reach their load; no second loop was run after the fix, the three workspace runs
standing in for it.

Run every script from the repository's root, as a `systemd-run --user` unit with `-p LimitNOFILE=524288 -p
LimitMEMLOCK=infinity`. Never two glommio test binaries at once. `reef.service` is never touched.
