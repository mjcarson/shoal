# I483's lab run: an upgrade's wait on a restarted titan, under load

## What was measured

[Item 483](../../../docs/src/appendix/resolved/upgrade-judged-against-the-others.md): `shoaladm upgrade`, `--rollback`
and `reconfigure` waited on a restarted node until it read no lag of its own (`lag_max == 0`). The fix judges the
node's copies' applied index against what the other members' copies committed a poll before, held two polls in a
row. This run puts the build before and the fix side by side on one cluster and load, and records when each wait let
titan go. It is not an A/B of anything's speed.

- **Sides.**
  - *before*: `tmdb-dataset-loader` at `83a8c698`, the tree before the fix.
  - *after*: at `a1829703`, the fix.

  Each is built in a worktree beside the repo (`../shoal-i483-{before,after}`) with znver1, `--release`, into its own
  target dir, one after the other. Both drive one node program, the fix's, since the engine is the same at both.
- **The cluster.** `i483` (`lab.yml`): europa, titan and hyperion at a factor of three, two shards and 2 GiB a node,
  deployed as it is beside the user's `tmdb` cluster on ports 13000-13002. europa's root is on the Optane and titan's
  and hyperion's on `/xfs`, with one pool device a node in a directory made for the run and removed after. It was
  isolated by `SHOAL_BIN_DIR` and `SHOAL_DEPLOY_HOME` under `target/lab/i483/`.
- **A round** (`side.sh`):
  - An attached `rw50` load at 16 a bundle runs, with 20,000 rows preloaded, a 5 s warmup and 90 s measured. It is
    driven by the after side's loader from its worktree in both sides, since its load is the same at both commits.
  - At the arm's 15th second titan's node of this cluster is stopped (`systemctl stop shoal-i483`), and kept down
    15 s.
  - Then the side's own `reconfigure --force titan` starts it again. It takes a down node it names as a repair
    ([Resolved #136](../../../docs/src/appendix/resolved/upgrade-a-down-node.md)) and waits on it through
    `restart_and_wait`, as an upgrade does. Every line is stamped.
  - Two rounds a side, alternating, 30 s apart.
- **Why titan is stopped first.** The first trial was a bare `reconfigure --force titan`, as planned. It kept titan
  down about 4 s, and the fixed wait's first judgment already read titan at 0 behind (`trial-restart-only`). So a
  restart alone could not show either wait on a node behind. Stopped 25 to 29 s, titan comes back tens of thousands
  of entries behind, as in I379's 15 s kill.
- **Where it ran:** titan and hyperion are Ryzen Embedded V1756B (Zen1, kernel 7.0.0-48), and europa is a Ryzen 9
  7945HX. Governors were as found, and the run was taken on 2026-12-17.

The logs, the captures and the nodes' journal lines on leads are in
`../shoal-benchmarks/shoal-spike-scan/results/i483/`.

## Results

Seconds are after titan's restart, read off the stamped logs.

| Side | Round | Titan down | Wait let titan go | Load ended | First judged behind | Load under 2,000 inserts/s |
| --- | --- | --- | --- | --- | --- | --- |
| before | 1 | 27.2 s | 68.6 s | 76.1 s | (not judged) | 26.8 to 44.8 s |
| after | 1 | 25.0 s | 72.0 s | 77.4 s | 59,609 | 44.6 to 66.6 s |
| before | 2 | 28.6 s | **97.2 s** | **82.2 s** | (not judged) | 7.2 to 8.2 s, 58.2 s |
| after | 2 | 26.0 s | 22.9 s | 74.3 s | 24,882 | 3.9 to 20.9 s |
| after, trial | stopped | 27.5 s | 45.6 s | 73.9 s | 23,770 | 18.4 to 20.4 s |
| after, trial | restart only | about 4 s | 6.3 s | | 0 | (unstamped) |

- **The fixed wait held titan until it was judged at none, and let it go under load.** It first judged titan 59,609,
  24,882 and 23,770 entries behind, about 2 s after the restart, and let it go 72.0, 22.9 and 45.6 s after the
  restart, each while the load still ran.
- **The build before did not move on while titan was behind, in either round.** What it showed instead is item 483's
  other half, the wait at the mercy of a steady load:
  - In round 2 the load was back to 7,000 to 22,000 inserts a second 9 s after the restart and held there to its end.
    For those 73 s the old wait never let titan go, and it did 15.0 s after the load ended. A load longer than the
    wait's 180 s would have timed it out and reverted a healthy node.
  - In round 1 it let titan go 68.6 s after the restart, under about 7,000 inserts a second.
  - The old wait prints which of its conditions held it only on a timeout. Titan logged no snapshot install in any
    round, and its groups had started about 2 s after each restart, so what held it was most likely its own lag of a
    few entries a poll.
- **So the lab did not reproduce the early move on.** That a node restarted behind reads no lag of its own stands on
  the source and the unit test (the resolved page's Evidence). On this shape every leader reached titan within its
  first poll, and its own gap stayed open while it applied its backlog.

```text
after, round 1:   03:41:07.322 [titan] restarting shoal-i483.service
                  03:42:19.317 [titan] back and caught up: first judged 59609 behind, at none 2 polls in a row 72.0 s after its restart
after, round 2:   03:46:11.893 [titan] restarting shoal-i483.service
                  03:46:34.829 [titan] back and caught up: first judged 24882 behind, at none 2 polls in a row 22.9 s after its restart
before, round 2:  03:43:29.504 [titan] restarting shoal-i483.service
                  03:44:51.725 [1/1] done: ... (the load ended)
                  03:45:06.703 [titan] back and caught up
```

## Found on the way: item 494

In every round with titan stopped, the whole closed-loop load fell to under 2,000 inserts a second, often to none,
for 2 to 23 s while titan caught up. Each stall began within about a second of europa handing titan a lead
(`handing a group to the voter its lead belongs with`, in `europa-leads.log`). The hand-backs came two at a time
every 5 s, the first 1 to 7 s after the restart. In both after rounds the stall ended within about 2 to 5 s of the fixed
wait judging titan at none.

The balancer judges a voter caught up by the log it has matched, never by what it applied, and `MayLead` answers
only for the disk and the links. So a lead goes back to a member that holds the log but still has to apply it, and
every write to that group waits behind its backlog. That is filed as
[item 494](../../../docs/src/appendix/known-issues.md#494-a-restarted-member-is-handed-its-leads-back-while-it-still-applies-its-backlog-and-the-load-stalls).
It also made the catch-up times vary: a round's stall and its catch-up end together.

## Afterwards

- `i483` was destroyed with its own `SHOAL_DEPLOY_HOME`, and its three pool directories were empty and removed.
- `shoal-tmdb` was active on all three hosts, and tmdb's cluster id was still `521395ff-…`.
- No `shoal-i483` unit, deploy directory, root or pool was left on any host, and `target/lab/i483/state` was empty.
- `reef.service` was active and untouched.
