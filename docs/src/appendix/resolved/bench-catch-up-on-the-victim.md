# 209, 379. A bench's restarted node was judged caught up by a member that stayed up

A `kill` or `stop` event of `shoaladm bench` ([F67](../../features/dataset-benchmarks.md)) starts its node
again and keeps `catchup.converged_ms`, when the node's groups caught up, which the event arm's capture
reports. Item 209 was filed by [Resolved #202](append-batch-bytes.md)'s lab check, which reproduced it.
Item 379 was filed later, by [O149](../optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)'s
planning, by reading the source, and named the same defect without finding 209. Both are resolved
here, in one change, since they are one cause.

## Symptom

An arm marked `converged` a second or two after the restart, whatever the node was doing. On the lab,
an insert-only arm of 256 KiB rows with titan stopped from 10% to 60% of it marked `converged at
37.7s` against a restart at 36.7s. That was on a build where titan could not catch up at all: it was
left with 51.6 MiB archived against 506 MiB and 997 MiB on the other members, minutes later (item 209).
So `converged_ms` said when the members saw the node up again, never when it caught up, and every
capture's catch-up figure measured nothing.

## Cause

`catch_up` (`shoaladm/src/bench/events.rs`) polled the cluster model through the event's admin client,
a member that stayed up. It waited for the node to be `up` among the members and for `lag_max` to hold
at zero twice. `ClusterModel::lag_max` is the `Replication` read of the node the client reached: that
node's own largest committed-to-applied gap over the groups it hosts (`NodeReplication::fold`,
`shoal-core/src/server/replication/report.rs`). A member that stayed up applies what its group commits
as it commits it, so its gap was zero, and the mark followed the node's `up` by two samples.

Reading the returning node itself, as item 379's fix direction proposed with `upgrade::caught_up`,
would not have been enough either. The figure is asked of the wrong question as much as of the wrong
node.

- **A copy's `committed` is what its leader last sent it.** It is openraft's `cluster_committed`
  (the `GroupReport` build in `shoal-core/src/server/shard/groups.rs`), which a follower takes from
  each append's `leader_commit` (`handle_append_entries_request` in the openraft fork's
  `src/core/raft_core.rs`).
- **So it reads zero until each leader reaches the node.** A copy restarted far behind, not yet sent
  an append, is told of no commit past what it applied, so its gap is zero.
- **And it is rarely zero twice under steady writes.** A healthy follower applies a few entries after
  it is told of them, so a node caught up under load shows a gap of a few entries on most polls.

## Evidence

**Item 209 was reproduced** on the lab, as the symptom says, while Resolved #202 was checked. Item
379 was established by reading the source. That a node's own gap is the wrong question was also
established by reading: the report's `committed` field and the fork's append handler, as the cause
says. Not reproduced by a test against the unfixed tree: the defect was in which node the bench
asked, through a cluster, and no in-process test reaches the bench's event path.

**On the lab** (2026-12-05), `rw50` at 16 a bundle ran on a side cluster of europa, titan and hyperion at a factor
of three, beside the user's `tmdb`. Titan was killed for about 15 s, with two runs a side. The record is
`shoal-spike-scan/results/i379/`, and its captures are in `../shoal-benchmarks` at the same path.

| Build | Converged after the restart | Its samples |
| --- | --- | --- |
| `6dd260ce`, before | 1.0 s, 4.0 s | a survivor's own lag: 0, 4, 56 |
| `e3c058ed`, the others' reads of the same poll | 26.6 s, 23.3 s, once the arm's inserts ran out | titan 46,588 and 45,466 behind at 1.5 s, then 30 to 1,800 short under load |
| `5db0e6ec`, the others' reads of the poll before | 6.8 s, 5.5 s, under load | titan 44,393 and 31,161 behind at 1.5 s, falling to none |

So the build before marked titan caught up while it was tens of thousands of entries behind. The first commit of the
fix found the reads' age, below.

## The fix

**The judgment** is `crate::cluster::catchup::behind` (`shoaladm/src/cluster/catchup.rs`), a pure
function of three things: the returning node's `Replication` read, and the other members' reads taken
a poll before it.

- A sample is the most entries any of the node's copies applied short of the largest `committed` the
  other members' copies of that group reported. Zero is caught up.
- **The others' reads are a poll older than the node's.** A member's read is what its shards last
  reported, up to a detector tick old (`cluster.failure_detector.interval_ms`, 500 ms by default), so
  two nodes' reads of one poll differ by up to a tick of a steady load. A copy that applied what the
  others had committed a poll (a second) before is within a poll of its group, which holds under a
  load and does not hold for a node seconds behind.
- A copy installing a snapshot is at least one behind.
- **A poll is not judged** while ~~nothing was read of the others,~~ the node has reported no shard
  or has groups starting, while a group the others say it hosts is missing from its report or not
  up, or while a group with members elsewhere was reported by none of them.
- A group whose every member is on the node is judged by its own commit. ~~A poll that read no
  other member was refused before that rule was reached.~~ Since
  [Resolved #483](upgrade-judged-against-the-others.md) it reaches it, so a node whose every group
  lives on it alone is judged with no other read; a group with members elsewhere is unjudged then,
  as before.

It is the rule shoal-bench's catch-up arms have judged a returning node by since
[F43](../../features/node-recovery.md) (`shoal-bench/src/workloads/harness/catchup.rs`), against
node zero's committed index. The bench reads every other member rather than one, since a
deployed cluster's members need not each hold every group.

**The event** (`down_and_back` and `catch_up`, `shoaladm/src/bench/events.rs`):

- It gets the node's client address (`EventPlan::addr`, from the record) and a `Returning`: an
  admin client of every member but the node, made before the arm's clock starts
  (`Cluster::admin_members`, `shoaladm/src/bench/orchestrate.rs`), and the admin's login.
- Both are checked before the node is taken down, so an event missing either never takes it down
  for nothing.
- After the `restart` mark it dials the node with the login until it answers, on a connection of its
  own, as shoaladm's upgrade waits on one.
- It then takes, once a second (`POLL`), every other member's read and then the node's own, judges
  the node's against the others' of the poll before, pushes each poll that can be judged (never the
  first), and marks `converged` at loadgen's `converged`, the first of two samples in a row at zero.
- **A node that never answers by `--event-timeout` fails the event**, by name. It used to leave it
  `unfinished`, which a capture also says when the node answered and did not catch up.

**The dial.** `AdminLogin` (`shoaladm/src/deploy/ops.rs`) is the admin's principal, password and
object congestion control, carried to the event's task. Its `Debug` never prints the password.
`Deployment::connect_as_admin` and `connect_with` dial through the same free `connect_as`, so there
is one path.

**The capture's shape is unchanged.** `Catchup` is still `(ms, entries)` samples and a
`converged_ms`; what a sample counts is now the node's own copies against the others'.

## Alternatives rejected

- **`upgrade::caught_up` on the returning node**, item 379's fix direction. It reads the node's own
  committed-to-applied gap, which says nothing until each leader reaches the node and is a few
  entries under load, as the cause says. It was filed against the upgrade as item 483, since
  [resolved](upgrade-judged-against-the-others.md) by giving the upgrade this judgment.
- **The leaders' view of each follower's matched index.** openraft's leader knows it, and it would be
  the exact figure, but no report carries it. Adding it moves a report every node sends and every
  build reads, for a measurement the other copies' `committed` already bounds within a poll.
- **The node's archived bytes or WAL segments settling level with the others'**, item 209's fallback.
  They settle on a compaction's schedule, not on the log, and a node's bytes need not match its
  peers' when its tablets differ.
- **The others' reads of the same poll**, which the fix was first committed with (`e3c058ed`). On the
  lab, a titan caught up under a steady load stayed 30 to 1,800 entries short of them for twenty
  seconds and more, and its `converged` came only when the arm's inserts ran out: a tick of reports'
  age, read as lag. A tolerance in entries would have to know each group's rate; a poll's age needs
  none.
- **Reusing a client of the node made before it went down.** Its pool would have to reconnect to a
  restarted process under the old client's state. A fresh connection, opened once the node answers,
  is what the upgrade's wait already trusts.

## Invariants to uphold

- **Judge the node against the others' reads of the poll before, and keep the poll longer than a
  member's report tick.** Reads of one poll differ by up to a tick of a steady load, which reads as
  a lag that never ends while the load runs (the lab's first run of the fix, below). A
  `failure_detector.interval_ms` past a second would bring it back.
- **Never judge a node by its own `committed`** while any other member's copy of the group answered.
- **The event's clients are made before the arm's clock starts.** Dialing the members inside the arm
  would put a connection's cost in its seconds.
- **The judgment reads the `Replication` read's field names** (`shards`, `groups`, `group`,
  `members[].node`, `applied`, `committed`, `up`, `installing`, `starting`). A rename in
  `GroupReport` or `NodeReplication` breaks it, and leaves no sample, since shoaladm links no engine
  to name the types.

## Still open

- ~~**shoaladm's upgrade, rollback and `reconfigure` still wait on a node's own gap**
  (`upgrade::caught_up`), with the same weakness (item 483). The judgment here lives under `cluster`
  so the upgrade can take it up.~~ Resolved by
  [#483](upgrade-judged-against-the-others.md): the upgrade's wait takes this judgment through
  `cluster::catchup::Judge`, which the event's `catch_up` takes too.
- A sample is a lower bound. When only some of a group's other copies answer, the largest commit among
  them may be under the leader's, and the node is judged against that.
- **Caught up means within a poll of its groups**, a second of commits, not level with them: a node
  that keeps a second behind under a load is called caught up.
- Nothing ties the poll to a cluster's `failure_detector.interval_ms`. One set past a second reads a
  caught-up node as behind under a load.

## Tests

| Test | What breaks if the fix is reverted |
|---|---|
| `cluster::catchup::tests::behind_by_the_gap_to_the_others_commit` | The node is judged behind by its worst group's gap to the largest commit any other copy reported |
| `cluster::catchup::tests::caught_up_once_it_applied_what_they_committed` | A node that applied what the others had committed is caught up, though they moved on |
| `cluster::catchup::tests::the_survivors_lag_says_nothing_of_the_victim` | The defect's shape: survivors and node both at a `lag_max` of zero, the node 50,000 behind |
| `cluster::catchup::tests::a_group_it_should_host_and_does_not_report_is_unjudged` | A group missing or not up, a group starting, or no shard reported, is never caught up |
| `cluster::catchup::tests::an_installing_copy_is_never_caught_up` | A copy installing a snapshot is at least one behind |
| `cluster::catchup::tests::a_group_no_other_copy_answered_is_unjudged` | A group with members elsewhere that no other member reported, or no other member read, leaves the poll unjudged |
| `cluster::catchup::tests::a_group_with_no_copy_elsewhere_is_judged_by_its_own_commit` | A group on the node alone is judged by its own commit |
| `deploy::ops::tests::an_admin_login_never_prints_its_password` | The login carried to the event's task prints its principal and never its password |

The event's path itself is covered by the lab run.

## Related

- [F67](../../features/dataset-benchmarks.md): the bench's events and captures.
- [Resolved #137](upgrade-waits-for-groups.md): the upgrade's wait, which learned that a node whose
  shards had not started reports no lag.
- [Resolved #202](append-batch-bytes.md): the lab check that reproduced item 209.
- [F43](../../features/node-recovery.md): shoal-bench's catch-up arms, which judge a returning node
  against node zero's commit by the same rule.
- [O149](../optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer):
  timed its restarts by `reconfigure --force` because of item 379.
