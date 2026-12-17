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
cause says, and on the lab by I379's run, which found titan 31,000 to 44,000 entries behind when its own lag read
none.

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

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `deploy::upgrade::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up` | The reproduction: a node at no lag of its own, 50,000 behind the others, is taken for caught up |
| `deploy::upgrade::tests::caught_up_needs_no_lag_and_no_install` | A node judged behind, or not judged, is caught up; or a node's own lag of a few entries holds it back |
| `deploy::upgrade::tests::the_wait_moves_on_after_two_polls_in_a_row_at_none` | One poll at none ends the wait, or a miss between two does not start the count again |
| `cluster::catchup::tests::a_judge_reads_the_node_against_the_poll_before` | The first poll is judged, or a poll is judged against its own reads of the others |
| `cluster::catchup::tests::a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read` | A one-node deployment's upgrade is never judged, waits three minutes and reverts |
| `deploy::upgrade::tests::a_node_still_starting_its_shards_has_not_caught_up` | Item 137's conditions are dropped with the lag |

The wait's path itself, the dials and the polls, is covered by the lab run.

## Related

- [F55](../../features/cluster-upgrade.md): the upgrade, whose wait this corrects.
- [Resolved #209, #379](bench-catch-up-on-the-victim.md): the bench's catch-up, whose judgment this shares.
- [Resolved #137](upgrade-waits-for-groups.md): the wait's other conditions, a node's shards and groups started.
- [Runbook 7](../../operations/runbooks.md#7-rolling-upgrade): the procedure by hand.
