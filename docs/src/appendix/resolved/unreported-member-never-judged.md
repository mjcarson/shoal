# 459. A member that joined under a standing control leader and died before its first report was never called down

## Symptom

`maintenance_suspends_automatic_removal` and `removal_grace_survives_control_leader_restart`
(`shoal/tests/cluster_fixture.rs`) each start four nodes, three placed and a spare. Each kills node one and waits
up to 30 s for node zero to see it `down`. With the fixture's storage on the Optane's XFS (`/optane/shoal-target`)
they failed in most workspace runs from 2026-11-26 on, and alone there in most runs after:

```text
Error: NotReady("member 1 never became down as node 0 sees it: {\"episode\":null,\"free_bytes\":null,\"grace\":null,
\"grace_remaining_ms\":null,\"health\":\"up\",\"held_bytes\":null,\"phase\":\"member\", ... \"incarnation\":2, ...
\"role\":\"voter\", ... \"state_name\":\"up\",\"weight\":1}\nplans: {\"ok\":[]}")
```

In the repository's `target/` on btrfs they passed alone in about 16 s, and failed once in a workspace run (ws30).
Item 459 was filed on 2026-11-26. `removal_grace_survives_control_leader_restart` came to 25 workspace runs on
[the flaky page](../flaky-tests.md#left-the-page), and `maintenance_suspends_automatic_removal` to 5.

## Cause

**The control leader's failure detector judged only members it held, and it held a member that joined after the
leader's election only from that member's first status report.**

The detector (`shoal-core/src/server/control/detector.rs`) runs on the control leader. `judge_members`
(`control/plane.rs`) asks it on every report tick for the members whose phi is past the threshold, and
`Detector::suspects` names only members in its table. A member entered that table in one of three ways:

- **When this node became leader.** `handle_metrics` reset the detector and seeded every up member with the
  expected pace and a grace of five intervals.
- **When this node's own loop stood still.** `judge_members` reset and seeded the same way
  ([Resolved #147](paused-detector-verdicts.md)).
- **When the member's first fresh report arrived.** `handle_report` calls `Detector::observe`, which inserts a
  member it has not seen.

A member that joined under a standing leader got in only the third way. A member reports once it has joined (its
observation of itself committed), on its next report tick, and every `failure_detector.interval_ms` after that. One
killed between joining and that first tick never entered the table. It stayed `Up` for as long as that leader led.
[Resolved #101](short-lived-member-detection.md) fixed a member silent before its fifth report; this one was silent
before its first.

**Both rows kill node one within about 130 ms of its joining.** Node zero bootstraps the cluster and leads it from
the start, so every other node joins under it. The rows wait only for three voters before the kill, and the rows'
detector intervals are 200 ms (`maintenance_suspends_automatic_removal`) and 250 ms
(`removal_grace_survives_control_leader_restart`). Whether a report tick fell between node one's joining and its
kill decided the row:

- **Tick before the kill:** the leader held node one, and called it down about half a second after the kill.
- **No tick:** the leader never held it, and the row waited out its 30 s.

On the Optane the whole start, four nodes joined and the placement initialized, takes about half a second, so the
kill lands inside node one's first interval in most runs. On btrfs the start is slower, and the first report almost
always got through. The filesystem decided only how fast the start ran.

## Evidence

**Established by reproducing it** with both rows alone on the Optane at `b6ef24dd`, each child logging at DEBUG
(`SHOAL_CHILD_LOG`). In the same pass, `removal_grace_survives_control_leader_restart` failed with the message above
and `maintenance_suspends_automatic_removal` passed. Their children's logs, times in seconds past the minute:

| | Node zero control leader | Node one `joined` | Node one's log ends (killed) | Node zero's verdict on node one |
| --- | --- | --- | --- | --- |
| `removal_grace_survives_control_leader_restart` (250 ms) | 11.337, alone | 11.655 | 11.790, 135 ms after | none: no `a member fell silent`, no `stood still`, one leader throughout |
| `maintenance_suspends_automatic_removal` (200 ms) | 54.752, alone | 55.097 | 55.218, 121 ms after | `a member fell silent` at 55.754, phi 15.5, committed at 55.764 |

A node's report timer starts with its control plane and sleeps a whole interval before each tick:

- **Failing row.** Node one's plane was ready at 11.328, so its ticks came at about 11.578 and 11.828, either side of
  its join at 11.655 and its kill at 11.790. It never sent a report.
- **Passing row.** Node one's plane was ready at 54.748, so a 200 ms tick came at about 55.148, inside its 121 ms.
  The leader judged it from that one report.

**The defect without the race.** `a_member_that_never_reported_is_called_down` makes the same silence on purpose:

- A three-node cluster, its third node started once a leader stands, with every status report withheld
  (`faults::withhold_reports`, armed by `ChildOverrides::withhold_reports` before its pool starts).
- The node joins, and is alive and never heard from.

Against the unfixed tree it failed with item 459's message, word for word, for member 2:

```text
Error: NotReady("member 2 never became down as node 0 sees it: {\"episode\":null,\"free_bytes\":null,\"grace\":null,
\"grace_remaining_ms\":null,\"health\":\"up\",\"held_bytes\":null,\"phase\":\"member\", ... \"incarnation\":2, ...
\"state_name\":\"up\",\"weight\":1}\nplans: {\"ok\":[]}")
test result: FAILED. 0 passed; 1 failed; ... finished in 10.71s
```

## The fix

**The leader seeds every up member it holds no evidence about before it judges, on every tick.**

- `seed_unheard(detector, state, me, now)` (`control/plane.rs`) seeds every member of the applied state that is not
  this node, is `Up` and is not `Removed`. It uses the predicate a new leader's seed used. `Detector::seed` does
  nothing to a member already held, so a member that has reported keeps its evidence (since
  [Resolved #475](restarted-member-judged-by-its-last-run.md), a member held at its committed run or a newer one).
- `judge_members` calls it before `suspects`, once the leader and stall checks have passed. A member the leader first
  sees in the state gets a new leader's grace from that tick: five intervals, then judged at the expected pace,
  about 7.4 intervals of silence in all (1.5 s at 200 ms).
- The two seeding loops it replaces, a new leader's in `handle_metrics` and the stalled loop's in `judge_members`,
  call it too, so every path seeds alike.

After the fix the new row and both of item 459's rows passed alone on the Optane in every one of ten rounds and the
first try. The workspace run is recorded on [the flaky page](../flaky-tests.md#runs) as I459.

## Alternatives rejected

- **The rows waiting for node one's first report before the kill.** That would have hidden a real defect. A node
  that crashes right after it joins is a deployed cluster's case too, and it would have stayed `up`, and its grace
  never opened, until the control leader changed.
- **Seeding when the applied state gains a member (`handle_applied`).** It is the same within one report tick, and it
  needs a second place that knows which members are new. Seeding on the tick needs nothing beyond what
  `Detector::seed` already does.
- **A shorter first interval: a joiner reporting at once on joining.** It narrows the window, and does not close it.
  A member can still die between its admission and that first report, and a report can be lost on the way.

## Invariants to uphold

- **Every up member that is not removed is in the leader's detector before the leader judges.** It is held from a
  report, or seeded. A member `Detector::suspects` cannot name is a member nobody will call down.
- ~~**A seed never replaces evidence.** `Detector::seed` does nothing to a held member, so a member whose reports
  stopped is judged by its silence since its last report, not since the next tick.~~ **A seed never replaces
  evidence of the member's committed run.** `Detector::seed` does nothing to a member held at its committed
  incarnation, so a member whose reports stopped is judged by its silence since its last report, not since the next
  tick. Since [Resolved #475](restarted-member-judged-by-its-last-run.md) it replaces what is held of an older run: a
  member restarted and committed up was called down again by its last run's silence until its first report.
- **A member held down is never seeded**, since its next fresh report is what proposes it `Up`.

## Still open

- **A joiner whose join outlasts the grace is called down before its first report**, and comes back `Up` at that
  report. The window is about 7.4 intervals, 3.7 s at the default 500 ms, from the first tick after its admission
  commits. A new leader's seed always did the same to a member mid-join. No run has shown it.
- **Item 459's rows still kill node one within its first report interval on the Optane**, so there the seed, not a
  report, is what calls it down. Both paths are now covered.

## Tests

| Test | Where | What breaks if the fix is reverted |
| --- | --- | --- |
| `a_member_that_never_reported_is_called_down` | `shoal/tests/cluster_fixture.rs` | Node two, joined under a standing leader and withholding its reports, stays `up` for the whole 10 s wait, every run |
| `removal_grace_survives_control_leader_restart`, `maintenance_suspends_automatic_removal` | `shoal/tests/cluster_fixture.rs` | They fail again whenever node one dies before its first report tick: most runs on the Optane, an occasional one on btrfs |
| `a_seeded_member_gets_a_grace_period` | `shoal-core/src/server/control/detector.rs` | Unchanged; it pins the grace and pace a seed gives, which the fix gives every unheard member |

## Related

- [Resolved #101](short-lived-member-detection.md): a member silent before its fifth report.
- [Resolved #147](paused-detector-verdicts.md): a stalled loop re-seeds instead of judging, now through the same
  function.
- [F39](../../features/membership.md): the detector and its reports.
- [F46](../../features/capacity-rebalancing.md): the grace a down member is under, which both rows count.
- [Tests That Fail Under Load](../flaky-tests.md#left-the-page): both rows' history.
