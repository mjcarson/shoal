# 469. Several groups quarantined at once on one leader were repaired thirty seconds apart

## Symptom

A shard that led several groups whose copies were committed `Unreadable` at once repaired one of them and left the
rest quarantined for 30 s each. The first group's repair was driven at once. The second was driven only 30 s after
its leader first asked for it, and a third 30 s after that. Reads were routed to the other replicas meanwhile and
nothing was lost, but each copy stayed quarantined much longer than its repair took.

It was found by [Resolved #363](lost-archive-repaired.md)'s leader row,
`a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired`. In one run a node asked for the repairs of groups
`0e52…` and `eee5…` 42 µs apart. `eee5…` was repaired within 2 s, and `0e52…` only after its retry, 30 s later. The
row passed inside its 180 s bound. Since #363, one lost archive quarantines every group its shard hosts, so the
case is the usual one.

## Cause

**Every ask in a pass was written against the same version, and only the first could land.** A group's leader asks
for the repair of a member committed `Unreadable` itself, as the process (`repair_stalled_copies`,
`shoal-core/src/server/shard/repair.rs`, [Resolved #160](unreadable-partition-stalls-one-copy.md)). On each tick it
collected every group it led that was due, and proposed one `ControlCommand::Repair` for each at
`expected_version: map.version`.

The control state refuses a `Repair` written against any version but its current one (`check_version`,
`shoal-core/src/server/control/types.rs`). Committing the first repair's record moves that version, so every ask
after the first was refused `StaleVersion`. Each refusal was then lost twice over:

- **Nobody read it.** The reply's receiver was dropped where the ask was sent.
- **Each group's next try was set 30 s on** (`STALL_REPAIR_RETRY`), whether its ask landed or not.

The same race met asks from different shards or nodes, and a repair driver's progress commits, which move the
version too.

## Evidence

**Established first by a run's logs, its cause by reading the source** (2026-11-28), as the symptom says.

**Reproduced on the unfixed tree** (2026-12-11, at `908948a0`) by the row written first,
`stalled_copies_of_two_groups_one_node_leads_are_repaired_together`. It gives node zero a lead weight of 1000
against 1, so node zero leads nearly every Note group
([F58](../../features/weighted-leadership.md)). It stalls node one's copies of two groups node zero leads, each on a
corrupt record an update has to read, as [#160](unreadable-partition-stalls-one-copy.md)'s row stalls one, and
times from both being committed quarantined to both lifted. On europa, alone, three runs of three failed alike:

```text
thread 'stalled_copies_of_two_groups_one_node_leads_are_repaired_together' panicked at shoal/tests/cluster_fixture.rs:24977:5:
node one's two stalled copies took 31.514986392s to be repaired: the second waited out the retry
```

The other two took 31.516 s and 31.513 s. That is the 30 s retry and the second repair's own second and a half. The
same figure every time suggests node zero's shard found both due in one pass each run: the two stalls are
milliseconds apart, within one of node one's reports. That was inferred from the timing, not read from a log.

**Fixed, three runs of three passed**, both copies lifted in 2.44 s, 2.04 s and 3.08 s.

## The fix

**A shard asks for one stalled member's repair at a time and reads every answer. An ask refused for a stale version
is asked again once the shard's map has moved past it, not after the retry** (`repair_stalled_copies` and
`handle_stall_repair_answered`, `shoal-core/src/server/shard/repair.rs`):

- **One ask in flight a shard** (`stall_repair_asking`). A pass asks only for the least due group, and asks nothing
  while an ask has no answer.
- **The answer is read.** A task waits for it, as a scheduled scrub's is read since
  [Resolved #195](scheduled-scrub-starved.md), and hands it to the shard's loop (`ServerMsg::StallRepairAnswered`).
- **No ask is written where it is sure to be refused** (`stall_repair_floor`). An answer says what version the
  cluster has reached: an applied ask the version its record moved it to, a stale refusal at least one past the
  version it was written against. The shard's next ask waits for its map to reach that version. So a shard's own
  asks never refuse each other: the next is written at the version the one before it moved to.
- **A `StaleVersion` refusal waits only for the map.** The group's retry is cleared, so it is asked again once the
  map is past the version it was refused at. That covers what a shard's own turn-taking cannot stop: asks from
  other shards and nodes, and a repair driver's progress commits.
- **Every other answer keeps the 30 s retry**, and a refusal or an error is logged where it went unread before.

The control state applies nothing differently, so no wire version moves.

## Alternatives rejected

- **Judging the stalled member's repair against no version** (`ANY_VERSION`), as a scheduled verify scrub has been
  since [Resolved #195](scheduled-scrub-starved.md). The proposer would ask once and land every time. But it changes
  what every control member applies, which takes a wire version of its own, and #195 kept `ANY_VERSION` to a
  `Repair` that installs nothing.
- **One `Repair` of the whole table** (`tablet: None`) where several due groups are of one table. It derives every
  group of the table, so it scrubs groups no member asked about. It does nothing for groups of different tables,
  which one lost archive quarantines together too.
- **Every due group asked at once, a stale refusal asked again.** It converges, but each pass appends a refusal to
  the control log for every group but one, over and over until the last group lands.

## Invariants to uphold

- **A shard has at most one stalled member's repair asked and unanswered.** Asking several at the map's one version
  refuses all but one.
- **Every ask's answer is read**, and a `StaleVersion` refusal is asked again at a newer version, never left to the
  retry. A background proposal whose refusal nobody reads is a feature that has silently stopped
  ([Resolved #195](scheduled-scrub-starved.md)).
- **An ask is never written below the version the shard's last answer named.** Its map has to reach that version
  first, or the control log takes a refusal it was sure of, once a tick.

## Still open

- **A lagging map asks late.** Each ask waits for the shard's map to reach the version the last answer named. A
  node whose map lags the control state by much asks that much later. It still asks well inside the retry, since a
  map is pushed on every commit.
- **The asks are taken in turn, not together.** A shard leading many quarantined groups asks for them one control
  round trip apart. Their repairs still run side by side, up to `cluster.repair.concurrent`.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `stalled_copies_of_two_groups_one_node_leads_are_repaired_together` | `shoal/tests/cluster_fixture.rs` | A shard asks for several stalled members' repairs at one version again, or a stale refusal waits out the retry: the second of two copies node zero's groups hold on node one is lifted 30 s after the first, past the row's 20 s |
| `an_unreadable_partition_stalls_one_copy_and_repairs_it` | `shoal/tests/cluster_fixture.rs` | One stalled member's ask no longer lands, or its answer is never read and no further ask goes |
| `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` | `shoal/tests/cluster_fixture.rs` | The asks for every group a lost archive quarantined, the case that found this, stop landing |

## Related

[Resolved #160](unreadable-partition-stalls-one-copy.md), the stalled member's repair the leader asks for with no
operator; [Resolved #363](lost-archive-repaired.md), whose lost archive quarantines every group a shard hosts at
once, and whose leader row found this; [Resolved #195](scheduled-scrub-starved.md), the scheduled scrub refused for
a stale version every time, and why a background proposal reads its answer; [F44](../../features/repair.md), the
scrub, the judge and the install.
