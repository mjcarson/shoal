# 475. A restarted member was called down again for its last run's silence, and a scrub asked then passed over it

A light scrub lists each placement group's chunks on every holder its map has serving and judges each stripe; a
chunk no row names, whose object its consumer names nowhere, is removed under a seal
([F92](../../features/reclamation-and-device-lifecycle.md)). A holder whose node the driving shard's map has down is
not asked, and its group is judged without it, by design: a pass cannot wait for a node that may stay down for days.
The control leader's failure detector calls members down by the silence since their last fresh report
([F39](../../features/membership.md)).

Found by O166's workspace run (2026-11-29), and fixed 2026-12-13.

## Symptom

`a_scrub_refused_for_now_judges_its_group_again` (`shoal/tests/cluster_fixture.rs`) kills node two, deletes an
object, starts node two again holding a copy no row names, arms every node to refuse its scrubs' next two reads of
an owner for now, asks a light scrub and waits for its end. In O166's, I379's, O198's and O200's workspace runs the
pass ended with the copy still there:

```text
the light scrub ended with node two's unexplained copy still there
```

It failed alone too: 1 run in 20 at `774bbe69` and 2 in 13 at `77e4834c` (2026-12-12), and 1 in 20 at `11bd6887`.
Its sibling `unexplained_chunk_is_found_and_reclaimed` failed once in X44's run waiting 60 s for the same removal.

## Cause

**The control leader judged a restarted member by its last run's silence, and called it down again under its new
incarnation.**

1. **Node two comes back up.** Its observation of itself commits it `Up` at its new incarnation, and it reports
   `joined`. The fixture's `wait_joined` returns.
2. **Its first report comes later.** It reaches the control leader one report interval or more after that.
3. **The leader's detector still held node two's last run.** That run's reports had stopped at the kill.
   `Detector::observe` starts a newer run's clock only at that run's first report. `Detector::seed`, which
   `judge_members` calls for every up member before it judges ([Resolved #459](unreported-member-never-judged.md)),
   did nothing to a member already held.
4. **The next judging tick called node two down.** It found phi at its cap, 300, for the old run's seconds of
   silence. It proposed `SetHealth Down` with the member's committed incarnation, the new one, so the guard against
   an older run's evidence (`incarnation < state.record.incarnation`, fenced) let it through.
5. **Node two was up again at its first report.** Until then every map had it `down`.

**The row asks its light scrub in that window.** Node one's driver began its pass with node two `down` in its map.
`holder_serving` passed node two over in its first 15 placement groups, the orphan's among them, and each was stepped
as done. The pass ended, the scrub was served, and nothing had listed the copy. Passing over a holder the map has
down is the scrub's design; the verdict was the defect.

**A second way the row failed was the scrub's end read too soon.** With the verdict fixed, the row failed once more in
40 runs alone. Its pass had not ended: the copy went 752 ms later. The row waited for its scrub's end through
`PoolStatus`, which sums the scrub gauges of each member's last report, each member counting only the groups it leads.
Node zero's figures counted two of the three stripe groups (`light_passes` 2, `scrubbed` 3,915 of 4,096). Leads go
back to their primary about ten seconds after a member rejoins, so a group whose lead moved between two members'
reports was counted by neither, and the scrub read served while that group's pass ran. That is
[item 491](scrub-served-by-every-group.md), filed rather than
fixed here and resolved since.

## Evidence

**Established by reproducing it.** The row was looped alone on the Optane (`/optane/shoal-target`), first with three
diagnostics, which this fix keeps:

- the scrub's INFO line at a pass's end counts the holders it passed over and could not list;
- the row's failure says whether the copy went in a further 30 s, node zero's scrub and reclamation figures, node
  two's health in every map, and how many of each node's refused owner reads were left (`REFUSE_SCRUB_OWNER_READS`
  now answers it);
- `SHOAL_CHILD_LOG_LEVEL` takes a filter's directives as well as a level.

**Children logging at INFO hid it.** The row passed 62 runs in a row with every child logging at INFO, failed at
the twentieth run with no logs, and failed at the fifth with the scrub, reclamation and control plane alone at INFO
(`warn,shoal_core::server::shard::objects::scrub=info,shoal_core::server::shard::objects::reclaim=info,shoal_core::server::control::plane=info`).
That failure:

```text
the light scrub ended with node two's unexplained copy still there: it was still there 30s later, so its pass ended
without it; node 0's scrub figures {... "light_against":1, ... "light_passes":3,"light_pending":0, ... "scrubbed":4096,
...}; its reclamation's {"chunks":2, ... "objects":1, ...}; node 2's health in each map ["node 0: up", "node 1: up",
"node 2: up"]; refused owner reads left ["node 0: 2", "node 1: 2", "node 2: 2"]
```

No refusal was taken anywhere, so no scrub ever asked the orphan's owner: no pass judged its stripe with node two's
copy listed. The children's logs, times in seconds past 01:52 (node zero leads the control group):

| Time | Node | What |
| --- | --- | --- |
| 51.825 | zero | *a member fell silent*, node two, phi 15.4: its first run, killed; committed `down` at version 17 |
| 52.971 | two | *joined* at incarnation 3, its observation committing it `up` |
| 53.019 | zero | the row's scrub, asked at version 18 and committed at 19 |
| 53.325 | zero | *a member fell silent*, node two, **phi 300.0**; committed `down` at version 20 |
| 53.391 | one | *a scrub pass began*, group `04c41d6b736741a5` |
| 53.471 | zero | node two committed `up` at version 21, by its new run's first report |
| 62.274 (01:53:02) | one | *a scrub pass finished*, group `04c41d6b736741a5`, 1,365 groups, **`passed_over=15`**, `unlisted=0` |

The two other groups' passes passed nothing over. The excerpt is in `target/lab/i475/run-5-excerpt.log`.

**The defect without the race.** `a_newer_run_is_not_judged_by_an_older_runs_silence` (`control/detector.rs`) seeds
a member held silent at run 1 with run 2. On the tree before, it still held run 1:

```text
[DetectorEntry { node: NodeId(0205b90d-b49d-42f8-b93e-d8ae9418eb8c), samples: 5, seeded: false, mean_ms: 100.0,
stddev_ms: 25.0, since_last_ms: 3500.0, phi: 300.0, last_seq: 6 }]
```

`a_restarted_member_is_not_called_down_for_its_last_runs_silence` restarts a member whose new run withholds every
report, so the leader holds nothing of it but its last run. On the tree before:

```text
the leader called the restarted member "down" 384.46355ms after it rejoined, by its last run's silence:
{"episode":"ce06a4c5-…", ... "health":"down", ... "record":{ ... "incarnation":3, ... }, ... "state_name":"down", ...}
test result: FAILED. 0 passed; 1 failed; ... finished in 4.10s
```

**The second way, after the fix.** With the verdict fixed the row passed 17 runs alone and failed the eighteenth:

```text
the light scrub ended with node two's unexplained copy still there: it went 752.566672ms later, so its pass had not
ended; node 0's scrub figures {... "deep_pending":2, ... "light_against":1, ... "light_passes":2,"light_pending":0, ...
"scrubbed":3915, ...}; ... node 2's health in each map ["node 0: up", "node 1: up", "node 2: up"]; refused owner reads
left ["node 0: 2", "node 1: 0", "node 2: 0"]
```

Two groups counted, each pending by its deep cursor, where the pool has three; the refusals were taken, so the
orphan's stripe was judged, by a pass that had not ended when its end was read. Item 491's reproduction, through a
member that does not lead the control group, is under *Still open*, and kept in the suite since
[Resolved #491](scrub-served-by-every-group.md).

## The fix

**A seed replaces what the detector holds of an older run than the member's committed one.**

- `Detector::seed` returns early only when the held samples' run is at or past the committed incarnation. A member
  restarted and committed `up` is seeded as one never heard from: a grace of five intervals, then judged at the
  expected pace.
- Its new run's first report replaces the seed, as any seed's does. A new run that dies before reporting is still
  called down, once the grace has passed.

~~**The two rows wait for every group's own cursor** as well as for `PoolStatus` (`wait_every_group_scrubbed`).~~
**The two rows check every group's own cursor** once `PoolStatus` reads served (`assert_every_group_scrubbed`, since
[Resolved #491](scrub-served-by-every-group.md)). Every stripe group of the bucket, named by the `GROUPS` view each
running node gives, must have a light cursor on its leader's copy (`PLACEMENT`) that served the pool's latest
request. What `PoolStatus` ~~gets~~ got wrong ~~is~~ was item 491's.

After the fix the row passed 40 runs alone in a row and its sibling 20, with no logs. The workspace run is on
[the flaky page](../flaky-tests.md#runs) as I475.

## Alternatives rejected

- **The rows waiting for every map to have node two up before the scrub.** That was the fix chosen before the
  evidence, for a holder still down in a lagging map. Here the maps had node two up, and the leader called it down
  again about 350 ms after it rejoined. It would also have hidden a defect every restart meets: each scrub, rebuild,
  placement or routing decision in that window took the member for down.
- **Stamping the verdict with the run its evidence came from**, so that `SetHealth`'s guard fences it. The leader
  would propose a fenced `Down` at every tick until the first report. A new run that died before reporting would
  never be called down, Resolved #459's defect again.
- **Forgetting the member when the leader applies its observation.** The effect is the same, but it needs a second
  place that knows which observations are new runs. The tick's seed already reads the committed incarnation.
- **The scrub holding a pass at a group whose holder is down.** A node down for days would hold every operator's
  scrub for days. The pass's INFO line now counts what it passed over.
- **Fixing item 491 here.** Counting which groups each report noted, so `PoolStatus` calls a scrub served only once
  every group the map places is counted once, changes the gauges every member sends and what a member that does
  not lead the control group can answer. It is filed as a node of its own, with its reproduction, and
  [resolved so](scrub-served-by-every-group.md).

## Invariants to uphold

- **The detector judges a member only by its committed run.** What is held of an older run is replaced by a seed
  of the committed one. What is held of the committed run, or of a newer one whose report arrived first, stays.
- **A seed never replaces evidence of the committed run.** A member whose reports stopped is judged by the silence
  since its last report, not since the next tick (Resolved #459's invariant, narrowed to the run it is about).
- **A pass that passes over a holder says so** in its *a scrub pass finished* line (`passed_over`, `unlisted`).
- ~~**A row that asserts what a scrub removed waits for every group's cursor**, until item 491 is fixed: `PoolStatus`
  alone can call it served while a group's pass runs.~~ Since [Resolved #491](scrub-served-by-every-group.md) `PoolStatus` calls a scrub served
  only once every stripe group the map places is counted once, and the two rows check every group's cursor once it does.

## Still open

- ~~**A pass's served state does not say it passed over a holder.** Only its INFO line does. A figure beside
  `light_pending` is filed in [the todos](../todos.md#a-scrubs-figures-say-what-its-passes-passed-over).~~ ✅
  [F172](../../features/scrub-shortfall.md): every step past wire 29 says what its placement group was judged without,
  and a pool's figures count the groups judged short (`light_short`, `deep_short`) until a later pass reaches them.
- ~~**Item 491.**~~ **[Resolved #491](scrub-served-by-every-group.md).** A scrub ~~is~~ was
  called served from the groups each report counts. A read through a member that does not lead the control group
  counts that member's alone, and a group whose lead moves between reports counts nowhere. It was found on the way
  and reproduced by this row, ~~which is not kept in the suite~~ kept in the suite since as
  `a_scrubs_end_is_not_read_from_one_members_groups`, beside a check that a non-leader names the leader:

  <details><summary>The reproduction row</summary>

  ```rust
  /// A scrub's end is never read from one member's groups alone (item 475)
  ///
  /// The control leader's scrub drivers are paused, so the groups it leads never begin the light pass
  /// asked for, while every other member's groups finish it. No node's `PoolStatus` may call the
  /// scrub served while groups it does not count have not begun; a member that does not lead the
  /// control group holds no figures but its own.
  #[tokio::test(flavor = "multi_thread")]
  async fn a_scrubs_end_is_not_read_from_one_members_groups() -> Result<(), FixtureError> {
      let mut cluster =
          replicated_cluster(three_copies(), |builder| builder.decide_after(Duration::from_secs(2))).await?;
      // an object, so its bucket's stripe groups hold placement state, as every scrub row's do
      let client = objects_client(cluster.node(0).endpoints.client.to_string()).await?;
      put_when_ready(&client, "ended.bin", &object_bytes(1 << 20, 650), Duration::from_secs(60)).await?;
      drop(client);
      // the control leader's scrub drivers paused, so the groups it leads never begin the pass
      let leader = control_leader(&mut cluster, 0)?.expect("a control leader");
      cluster.node_mut(leader).command("SCRUBS off")?;
      let members: Vec<usize> = (0..3).filter(|node| *node != leader).collect();
      scrub_now(&mut cluster, members[0], "light")?;
      // every group another member leads finishes the pass asked for
      let deadline = Instant::now() + Duration::from_secs(300);
      let finished_on = loop {
          let mut finished_on = Vec::new();
          let mut running = false;
          for node in &members {
              for (id, (pass, finished, ..)) in light_cursors(&mut cluster, *node)?.into_iter().filter(|(_, (.., leads))| *leads) {
                  if pass >= 1 && finished {
                      finished_on.push((*node, id));
                  } else {
                      running = true;
                  }
              }
          }
          if !running && !finished_on.is_empty() {
              break finished_on;
          }
          assert!(Instant::now() < deadline, "the other members' groups never finished: {finished_on:?}");
          tokio::time::sleep(Duration::from_millis(200)).await;
      };
      // a few reports later, no node calls the scrub served while the leader's groups wait
      tokio::time::sleep(Duration::from_secs(3)).await;
      for via in 0..3 {
          let status = admin_read(&mut cluster, via, "PoolStatus")?;
          assert!(
              !scrub_served(&status, "light"),
              "node {via} called the light scrub served while the groups control leader {leader} leads had not \
               begun it, the groups {finished_on:?} finished: {}",
              pool_scrub(&status)
          );
      }
      // let go, every group finishes, and the scrub is served
      cluster.node_mut(leader).command("SCRUBS on")?;
      wait_scrubbed(&mut cluster, leader, "light", Duration::from_secs(300))?;
      Ok(())
  }
  ```

  </details>

- **A restarted member that dies before its first report** is called down about 7.4 intervals after the first tick
  past its observation, as a joiner is (Resolved #459's *Still open*).

## Tests

| Test | Where | What breaks if the fix is reverted |
| --- | --- | --- |
| `a_restarted_member_is_not_called_down_for_its_last_runs_silence` | `shoal/tests/cluster_fixture.rs` | The leader calls the restarted member `down` within an interval of its rejoining, every run |
| `a_newer_run_is_not_judged_by_an_older_runs_silence` | `shoal-core/src/server/control/detector.rs` | A seed at run 2 leaves run 1's silence held, phi 300 |
| `a_scrub_refused_for_now_judges_its_group_again`, `unexplained_chunk_is_found_and_reclaimed` | `shoal/tests/cluster_fixture.rs` | A scrub asked as node two rejoins passes it over and leaves its copy, about 1 run in 20 alone; ~~without their wait for every group's cursor, they read the scrub's end before a group whose lead moved has finished (item 491), about 1 run in 40~~ since [Resolved #491](scrub-served-by-every-group.md) they read it from `PoolStatus` alone and check every group's cursor then |

## Related

- [Resolved #459](unreported-member-never-judged.md): the tick's seed, which now replaces an older run's evidence.
- [Resolved #101](short-lived-member-detection.md) and [Resolved #147](paused-detector-verdicts.md): the detector's
  other cases of judging by the wrong silence.
- [Resolved #330](scrub-refused-for-now.md): the row's own fix, a group refused for now judged again.
- [F39](../../features/membership.md), [F89](../../features/scrub-and-repair.md),
  [F92](../../features/reclamation-and-device-lifecycle.md).
- [Tests That Fail Under Load](../flaky-tests.md): both rows' history.
