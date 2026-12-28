# 494. A restarted member was handed its leads back while it still applied its backlog

## Symptom

Found by [I483's lab run](../../../shoal-spike-scan/results/i483/README.md) (2026-12-17), which judged a rolling
upgrade's wait. Each round stopped titan of a three-node side cluster for 25 to 29 s under an attached `rw50` load at
16 a bundle, then started it again. In every round the load fell under 2,000 inserts a second, often to none, for 2 to
23 s. Each stall began within about a second of europa handing titan a lead, two every 5 s from 1 to 7 s after the
restart. In both rounds of the fixed wait the stall ended 2 to 5 s before that wait judged titan at none behind the
other members: 59,609 behind at first, at none 72.0 s after the restart, the stall 44.6 to 66.6 s; and 24,882 behind,
at none at 22.9 s, the stall 3.9 to 20.9 s. Which hand-back held which writes was not established: a stall can follow
one hand-back of several, and an early hand-back in one round stalled nothing.

## Cause

**The balancer judged a member by what its log held, never by what it had applied.**
[`Shard::balance_leadership`](code:shoal-core/src/server/shard/groups.rs::Shard::balance_leadership) (`shoal-core/src/server/shard/groups.rs`) hands a group it has led for `BALANCE_SETTLE`
back to the voter its lead belongs with ([O63](../optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary),
[F58](../../features/weighted-leadership.md)) once every other voter's **matched** index is within [`BALANCE_LAG`](code:shoal-core/src/server/shard/groups.rs::BALANCE_LAG) (16)
of its last entry. It asks that voter `MayLead` first, and the answer read only whether the node was under the append
reserve ([#156](wal-failure-stops-the-node.md)) and whether its links were judged slow
([#182](slow-link-leadership.md)).

Matched is what the leader's replication knows of the member's log. A member restarted behind is fed its groups'
entries within a second or two, while its shard applies them a batch at a time between its other messages, so it is
matched long before it has applied them. Handed a lead then, it commits each new write and answers it once its own
copy applies it, behind tens of thousands of entries. Every write to the group waits, and a closed-loop client's whole
load with it.

Two smaller gaps made it worse:

- **Any failed ask was a yes.** The handback refused only on `Ok(false)`, so a member too busy to answer within
  `MAY_LEAD_TIMEOUT` (500 ms), as one applying a backlog may be, or one its link could not reach, was handed the lead.
- **A refused group waited `BALANCE_RETRY` (60 s)**, the retry meant for a transfer that did not take. Once a member
  could refuse while it applied, its leads would have come back up to a minute after it had caught up.

## Evidence

**Established on the lab and by reading the source, then reproduced by a test** against the unfixed tree (2026-12-28,
`fd4beffc` with the row and its fault added).

[`a_lead_is_handed_back_only_once_its_member_has_applied`](code:shoal/tests/cluster_fixture.rs::a_lead_is_handed_back_only_once_its_member_has_applied) starts three nodes of one core each at a factor of three,
waits until each leads a share, and holds node one's applies (`HOLD_APPLIES on`, below). It pauses node one until
nodes zero and two lead every group, writes 300 keys to each of the three tables through node zero, and lets node one
run again. Node one's copies were fed and matched and had applied about a hundred entries fewer, and node zero handed
it a group within the watch:

```text
node one is behind on 3 groups: ["17424288009098499926: applied 7 committed 109 last log 109",
  "4575714255745453457: applied 7 committed 109 last log 109", "6435940414363530832: applied 7 committed 109 last log 109"]

thread 'a_lead_is_handed_back_only_once_its_member_has_applied' panicked at shoal/tests/cluster_fixture.rs:24073:17:
node 0 names node one the leader of ["4575714255745453457"] while it still applies: ["17424288009098499926: applied 7
committed 109 last log 109", "4575714255745453457: applied 7 committed 110 last log 110", "6435940414363530832:
applied 7 committed 109 last log 109"]
```

The handed group's commit moved to 110: node one's own blank entry as its leader, committed and not applied. The row
failed 15.7 s after it began.

After the fix the row passes beside the balancer's five other rows (six at six threads, 56 s). Node one held all nine
groups 88 to 111 entries short of their commits (7 or 8 applied of 96 to 119); no peer named it the leader of any
through the 30 s watch, and once its applies were let go it led its three groups again within the minute.

## The fix

**A copy still applying what it was told committed says it may not lead, and a handback goes ahead only on an
answer.** `MayLead` still answers one bool, so nothing changes on the wire.

- **`MayLead` answers no while the copy has applied more than `BALANCE_LAG` short of what it was told committed**
  ([`may_lead`](code:shoal-core/src/server/shard/groups.rs::may_lead), beside `grants_above_floor`), as it does under the reserve or with slow links. Applied is the loop's
  (`MachineState::applied_index`). Committed is the greater of openraft's `local_committed` and `cluster_committed`,
  since a follower is told the leader's commit before its log holds the entries. Both are read on the loop, from what
  it holds, as the answer is made.
- **A copy refused for its backlog alone says so** at INFO, *a copy still applying what it was told committed may not
  lead*, with the group, applied and committed: the line item 494 asked for to tell a stall's cause on the lab.
- **No answer is a no** ([`takes_lead`](code:shoal-core/src/server/shard/groups.rs::takes_lead)). An ask never sent (`RpcFailure::NotSent`) or not answered within
  `MAY_LEAD_TIMEOUT` (`Unreachable`) keeps the lead where it is, and the leader logs it. A refusal (`Remote`), which a
  member on an older build that does not know the question gives, still hands the lead back, as before.
- **A refused group is asked again after [`MAY_LEAD_RETRY`](code:shoal-core/src/server/shard/groups.rs::MAY_LEAD_RETRY) (10 s).** `handed_back` holds each group's next try and is
  shared with the ask's task (`Rc<RefCell<..>>`): a handback sets it `BALANCE_RETRY` ahead, and the task's no brings
  it to `MAY_LEAD_RETRY` from then. A balancer round hands one group back every `BALANCE_INTERVAL` (5 s), so a member
  that has caught up is asked again within ten seconds.
- **A fault to hold a node's applies**, the test's lever. [`faults::hold_applies`](code:shoal-core/src/server/faults.rs::hold_applies) holds every batch the node's group
  machines are handed, in [`GroupMachine::apply`](code:shoal-core/src/server/replication/machine.rs::GroupMachine::apply) on openraft's state machine task, before it is posted to the loop,
  looking again every 20 ms ([`APPLY_HOLD_POLL`](code:shoal-core/src/server/replication/machine.rs::APPLY_HOLD_POLL)). The loop goes on answering appends, votes and `MayLead`, so the copy
  is fed and matched and applies nothing. The fixture's verb is `HOLD_APPLIES on|off`.

## Alternatives rejected

- **The leader asking the member's `Applied` ([F45](../../features/replica-migration.md)) and comparing it to its own
  commit.** One more round trip a handback, and the leader's commit runs ahead of what it has sent the member, so under
  steady writes it would refuse a caught-up member or need a slack of its own. The member judges against what it was
  told, which it holds.
- **Judging against the copy's local commit alone.** Its log is fed before its commit is, so right after a feed a copy
  whose log is short and wholly applied would read as caught up. The leader's matched check guards most of that, and
  the greater of the two costs nothing.
- **A wire change to give the answer a reason.** The member logs why it refused and the leader logs the no; a reason
  on the wire would take a wire version for a log line.
- **Keeping the one-minute retry for a refusal.** A member that refused while it applied would wait up to a minute
  after it caught up, leading none of its share.

## Invariants to uphold

- **`MayLead` is answered on the shard loop from what the loop holds**, the slot's applied index and openraft's watched
  metrics, borrowed for the answer alone and never across an await.
- **A lead is handed only to a voter whose log is within `BALANCE_LAG` of the leader's and whose copy has applied
  within `BALANCE_LAG` of what it was told committed.** The first is the leader's judgment, from its progress; the
  second the member's own. Neither stands for the other.
- **No answer is a no.** A transfer once begun cannot be taken back ([#156](wal-failure-stops-the-node.md)), so a
  handback goes ahead only on a yes, or on a refusal from a member that does not know the question.
- **`handed_back` holds the next try, and only the balancer and its ask's task write it**, each in a borrow that ends
  before any await or spawn.
- **The apply hold waits off the loop.** It sleeps on openraft's state machine task; on the loop it would stop the
  appends and votes that keep the copy matched.

## Still open

- **The lab's stall is not measured again**, as decided with the user: the fixture row is the evidence. A rerun of
  I483's rounds would say how much of each round's 2 to 23 s this removes, and the INFO line names any refusal a stall
  still follows.
- **The other hand-offs do not ask.** A node under the reserve ([#156](wal-failure-stops-the-node.md)), with slow links
  ([#182](slow-link-leadership.md)) or stopping ([#139](leadership-handoff-on-stop.md)) hands its leads to the voter
  furthest along by its log ([`hand_off_leadership`](code:shoal-core/src/server/shard/groups.rs::hand_off_leadership)), and may hand one to a copy still applying. The node handing off
  can no longer lead either way.
- **An election does not judge what a candidate applied.** When a leader dies its voters elect by the log, as Raft
  does, so a copy still applying its backlog can be elected; only the handback asks.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-core` [`server::shard::groups::tests::a_copy_still_applying_may_not_lead`](code:shoal-core/src/server/shard/groups.rs::tests::a_copy_still_applying_may_not_lead) | A copy more than `BALANCE_LAG` short of what it was told committed answers yes, or one within it no, or the disk and links no longer decide for one caught up |
| `shoal-core` [`server::shard::groups::tests::an_unanswered_may_lead_keeps_the_lead`](code:shoal-core/src/server/shard/groups.rs::tests::an_unanswered_may_lead_keeps_the_lead) | An ask never sent or not answered in time hands the lead back, or an older build's refusal keeps it |
| `cluster_fixture` [`a_lead_is_handed_back_only_once_its_member_has_applied`](code:shoal/tests/cluster_fixture.rs::a_lead_is_handed_back_only_once_its_member_has_applied) | A member that holds the log and has applied none of it is named the leader of a group it still applies within 30 s of running again, or once it applies it does not lead its share within a minute |
| `cluster_fixture` `a_returning_node_is_handed_back_its_groups`, `leads_follow_the_members_lead_weights`, `a_node_under_the_append_reserve_leads_nothing_and_serves`, `a_node_with_slow_links_hands_its_leads_on`, `a_routed_clients_strong_reads_follow_a_lead_moved_back` | A member that has caught up is no longer handed its leads, by placement or by weight, or a node under the reserve or with slow links takes one back |

## Related

- [O63](../optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary): the handback this judges.
- [F58](../../features/weighted-leadership.md): the lead weights, which choose the voter it hands to.
- [Resolved #156](wal-failure-stops-the-node.md): `MayLead` and the reserve's handoff.
- [Resolved #182](slow-link-leadership.md): the slow links' no.
- [Resolved #483](upgrade-judged-against-the-others.md): the lab run that found it, whose wait judges a restarted node
  by what it applied.
