# 483. An upgrade's wait judged a restarted node by its own lag of none

`shoaladm upgrade`, `upgrade --rollback` and `reconfigure` ([F55](../../features/cluster-upgrade.md)) restart one node
at a time, and the revert after a node that did not come back restarts it again. Each waits in
`Deployment::restart_and_wait` until the node is back before it moves on. Item 483 was filed by
[Resolved #209, #379](bench-catch-up-on-the-victim.md)'s fix, which found the bench's catch-up asking the same
question of the wrong node.

## Symptom

The wait could take a node restarted behind for caught up, and restart the next node while this one was still
behind its groups. A cluster at a factor of three then has two copies of a group short of the commit at once. Under
steady writes the same wait could also time out after three minutes and revert a healthy node, which F55 named as a
limitation.

## Cause

`upgrade::caught_up` passed once the node itself reported every shard and group it had, none starting, writes
admitted, no snapshot installing and **`lag_max == 0`**. That last is the node's own committed-to-applied gap over
the groups it hosts (`NodeReplication::fold`, `shoal-core/src/server/replication/report.rs`), and it cannot say the
node caught up.

- **A copy's `committed` is what its leader last sent it.** It is openraft's `cluster_committed` (the `GroupReport`
  build in `shoal-core/src/server/shard/groups.rs`), which a follower takes from each append's `leader_commit`.
- **So a node restarted behind reads no lag** until each of its groups' leaders reaches it. A copy not yet sent an
  append is told of no commit past what it applied.
- **And under steady writes it is rarely zero.** A healthy follower applies a few entries after it is told of them,
  so a node caught up under load reads a gap of a few entries on most polls.

## Evidence

**Reproduced by a unit test against the unfixed tree.** The other members' copies of a group are at 60,000, and the
restarted node's copy has applied 10,000 of the 10,000 it was told were committed, so its own `lag_max` is 0. Written
against the old `caught_up(&model, back)` at `83a8c698`, run with `reef test -p shoaladm --lib a_node_with_no_lag`:

```text
running 1 test
test deploy::upgrade::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up ... FAILED

failures:

---- deploy::upgrade::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up stdout ----

thread 'deploy::upgrade::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up' (2148164) panicked at shoaladm/src/deploy/upgrade.rs:1587:9:
a node 50,000 entries behind the others was taken for caught up

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 198 filtered out; finished in 0.00s
```

That the report's `committed` is the leader's commit as last sent was established by reading the source, as the
cause says. I379's run found titan 31,000 to 44,000 entries behind just after its restart, though the lag it read
there was a survivor's, not titan's.

**On the lab** (2026-12-17), a three-node side cluster at a factor of three ran beside the user's `tmdb` under an
attached `rw50` load at 16 a bundle. Each round stopped titan for 25 to 29 s, then started it again with the side's
own `reconfigure --force titan`, which waits on it as an upgrade does. There were two rounds a side, alternating.
The record is `shoal-spike-scan/results/i483/`, and its logs are in `../shoal-benchmarks` at the same path. Seconds
are after titan's restart.

| Build | Round | Let titan go | Load ended | First judged behind |
| --- | --- | --- | --- | --- |
| `83a8c698`, before | 1 | 68.6 s | 76.1 s | (not judged) |
| `a1829703`, the fix | 1 | 72.0 s | 77.4 s | 59,609 |
| `83a8c698`, before | 2 | **97.2 s** | **82.2 s** | (not judged) |
| `a1829703`, the fix | 2 | 22.9 s | 74.3 s | 24,882 |

- **The fix held titan until it was judged at none, and let it go under load**, from 59,609 and 24,882 entries
  behind at its first judgment, about 2 s after the restart.
- **The build before did not move on while titan was behind.** What it showed is the cause's third point.
  - In round 2 the load ran at 7,000 to 22,000 inserts a second from 9 s after the restart to its end, and the old
    wait let titan go only 15.0 s after the load ended.
  - A load longer than the wait's three minutes would have timed it out and reverted a healthy node.
  - It prints which condition held it only on a timeout. Titan logged no snapshot install and had started its groups
    about 2 s after each restart, so it was most likely titan's own lag of a few entries a poll.
- **The early move on was not reproduced on the lab.** Every leader reached titan within its first poll, and its
  own gap stayed open while it applied its backlog. That a node not yet reached reads no lag stands on the source and
  the unit test above.
- A bare `reconfigure --force titan`, tried first, kept titan down about 4 s, and the fix's first judgment already
  read it at 0 behind. That is why each round stopped titan first.
- **Found on the way:** in every round the whole load stalled while titan caught up, each stall beginning within a
  second of a lead handed back to titan while it still applied its backlog. That was filed as
  item 494, ~~open~~ [resolved](handback-waits-for-apply.md) since 2026-12-28: a lead is handed back only to a copy
  that has applied within `BALANCE_LAG` of what it was told committed.

## The fix

**One judgment, shared.** `crate::cluster::catchup::Judge` (`shoaladm/src/cluster/catchup.rs`) is the bench's
catch-up loop taken out of `shoaladm/src/bench/events.rs`, so the bench and the upgrade judge a node that came back
the same way.

- `Judge::sample` reads every other member's `Replication`, keeping those that answer, then the node's own, and
  judges the node against the others' reads **of the poll before** (`behind`). It keeps this poll's reads for the
  next, so the first poll is never judged.
- `Judge::judge` is that step without the reads, which the tests drive.
- The admin read moved from `events.rs` to `crate::cluster::read`, so there is one copy.
- The bench's `catch_up` takes `Judge::sample`. What it samples and marks is unchanged.

**`behind` judges a node with no other member read** when every group it hosts lives on it alone, by its own commit.
It used to refuse any poll that read no other member first. A group with members elsewhere that no other member
reported is still unjudged, by the rule that was already there, so this changes only a node whose groups have no
copy elsewhere, as a one-node deployment's. That node would otherwise never be judged, and its upgrade would wait out
three minutes and revert it.

**`upgrade::caught_up(model, back, behind)`** keeps every condition it had but one: started (every shard and group
it had, none starting), writes admitted and no snapshot installing. **`lag_max == 0` is gone.** In its place the
node has to be judged at none behind the other members (`behind == Some(0)`), and an unjudged poll is never caught
up.

**`restart_and_wait`** (`shoaladm/src/deploy/upgrade.rs`):

- It parses the node's recorded id first, which the other members' reports name its copies' members by.
- Once every member is up again (`wait_for_members`), it dials every other recorded node as the admin, each for the
  three seconds the wait gives a node before its restart (`Deployment::others_as_admin`, `ops.rs`), keeping those
  that answer.
- Each second it takes `judge.sample`, then the node's own model, then `caught_up`.
- **It moves on after two polls in a row caught up** (`HELD_POLLS`), as the bench's `converged` does, so one poll
  that lands between a load's batches is not taken for the end. A `Hold` counter is reset by any poll unjudged,
  behind or unread.
- A timeout says `behind N` or `not judged` where it said `lag N`. Its closing step says how far the node was first
  judged behind and when it held: `back and caught up: first judged <N> behind, at none 2 polls in a row <S> s after
  its restart`.

## Alternatives rejected

- **A tolerance on the node's own lag.** It would end the revert under load, and leave the defect: a node not yet
  reached by its leaders reads no lag, and no tolerance tells it from one caught up.
- **The leader's matched index for each follower.** It is the exact figure, but no report carries it. Adding it moves
  a report every node sends and every build reads, for what the other copies' `committed` already bounds within a
  poll ([Resolved #209, #379](bench-catch-up-on-the-victim.md) rejected it for the same reason).
- **The others' reads of the same poll.** I379's first commit judged so, and on the lab a node caught up under load
  stayed 30 to 1,800 entries short of them for twenty seconds: two nodes' reads of one poll differ by up to a
  report tick of the load.
- **One poll at none.** Under a load, one poll can land between batches. Two in a row is what the bench's catch-up
  already holds a node to, at the cost of one more second a node.

## Invariants to uphold

- **The wait never reads a node's own `lag_max`**, nor any figure a copy is told by its leader alone.
- **The judgment is against the other members' reads of the poll before, and a poll (`POLL_INTERVAL`, 1 s) stays
  longer than a member's report tick** (`cluster.failure_detector.interval_ms`, 500 ms by default).
- **The bench and the upgrade judge through one `Judge`.** A change to what caught up means changes both.
- **An unjudged poll is never caught up**, and it resets the hold.
- **The other members are dialled only once `wait_for_members` has them all up**, so a member still electing is not
  left out for the whole wait.

## Still open

- **A dialled member that stops answering mid-wait is not re-dialled.** Its groups with no other copy answering then
  leave every poll unjudged, and the wait times out and reverts the node.
- **A sample is a lower bound.** When only some of a group's other copies answer, the largest commit among them may
  be under the leader's, and the node is judged against that
  ([Resolved #209, #379](bench-catch-up-on-the-victim.md#still-open)).
- **Caught up means within a poll of its groups**, a second of commits, not level with them.
- **Nothing ties the poll to a cluster's `failure_detector.interval_ms`.** One set past a second reads a caught-up
  node as behind under a load, and the wait would time out.
- The wait adds at least two polls a node: the first poll is never judged, and caught up has to hold twice.
- ~~**A node's catch-up under load is held back by its own leads**: the balancer hands a restarted member its leads
  once it has matched the log, before it has applied it, and the group's writes wait on it (item 494).~~ Since
  [Resolved #494](handback-waits-for-apply.md) the balancer hands a restarted member its leads only once its copies
  have applied within `BALANCE_LAG` of what they were told committed. The wait judged the node correctly through the
  stalls, and a round's catch-up ran 22.9 to 72.0 s on the lab, which was not measured again after the fix.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `deploy::upgrade::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up` | The reproduction: a node at no lag of its own, 50,000 behind the others, is taken for caught up |
| `deploy::upgrade::tests::caught_up_needs_no_lag_and_no_install` | A node judged behind, or not judged, is caught up; or a node's own lag of a few entries holds it back |
| `deploy::upgrade::tests::the_wait_moves_on_after_two_polls_in_a_row_at_none` | One poll at none ends the wait, or a miss between two does not start the count again |
| `cluster::catchup::tests::a_judge_reads_the_node_against_the_poll_before` | The first poll is judged, or a poll is judged against its own reads of the others |
| `cluster::catchup::tests::a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read` | A one-node deployment's upgrade is never judged, waits three minutes and reverts |
| `deploy::upgrade::tests::a_node_still_starting_its_shards_has_not_caught_up` | Item 137's conditions are dropped with the lag |

The wait's path itself, the dials and the polls, is covered by the lab run (`shoal-spike-scan/results/i483/`).

## Related

- [F55](../../features/cluster-upgrade.md): the upgrade, whose wait this corrects.
- [Resolved #209, #379](bench-catch-up-on-the-victim.md): the bench's catch-up, whose judgment this shares.
- [Resolved #137](upgrade-waits-for-groups.md): the wait's other conditions, a node's shards and groups started.
- [Runbook 7](../../operations/runbooks.md#7-rolling-upgrade): the procedure by hand.
- [Resolved #494](handback-waits-for-apply.md): found by the lab run, a restarted member handed its leads while it
  still applied.
