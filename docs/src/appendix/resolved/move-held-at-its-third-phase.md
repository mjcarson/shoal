# 490. A row cut its move's quorum after the move had passed its third phase

## Symptom

`learner_never_counts_before_configuration_commit` (`shoal/tests/cluster_fixture.rs`) failed in three workspace runs at
six threads in `/optane/shoal-target`, and passed alone after each, three times in three (4.1 to 4.4 s):

- O200's (2026-12-12, at `77e4834c`) and item 471's (2026-12-12, at `9c73943a`), at its first assertion, *a write with
  the old quorum short by one was answered Ok(())*;
- O214's (2026-12-18, at `86e4f413`), at its later one, *a group was configured with the old quorum short by one*: one
  of the set's three groups `Activated` at configuration 4 with two entries, the next a learner from 10 ms after.

The row exists to show that a move's caught-up learner never counts toward the old quorum, so an `Ok` was an assertion of
what a write was answered, filed at once as an Outcome failure ([Tests That Fail Under Load](../flaky-tests.md#left-the-page)).

## Cause

**The row's, not the engine's.** The row read the move's record once and cut the old quorum after it, and the move does
not wait at the phase the row read:

- `wait_move_phase(.., 3, ..)` returned once **any** group of the move stood at rank 3 (`CatchingUp`) **or past it**. A
  set of the fixture's schema has three groups, one a table (`Row`, `Note` and `Entry`), and its leader's shard drives
  them one at a time, in an order that changes from run to run.
- A driver commits `CatchingUp` once its destination's match is known, returns from its catch-up as soon as the lag is
  within `catchup_lag` (0 here), commits `Reconfiguring` and asks openraft's `change_membership`, which commits the joint
  configuration and then the uniform one (`shard/migrate.rs`, `drive_group_inner`). Unloaded, a group spends 15 to 60 ms
  at `CatchingUp` and 130 to 180 ms at `Reconfiguring`. A row thread a few hundred milliseconds late under the
  workspace's load, between its read and its cut (a `MOVE_STATUS` over a fixture command, a 30 ms poll, a `SIGSTOP` and
  two link cuts), cut after the move had gone on.

Which assertion failed followed which group the shard drove first:

- **The write's group first:** its joint configuration committed before the cut, so the uniform one, `{0, 1, 3}`,
  committed with nodes zero and three, a quorum of the new configuration, and the write through node zero committed
  with them: **`Ok` was the right answer.**
- **Another table's group first:** that group, empty (two entries, its memberships), finished its whole move before the
  cut, as it should. The write's group stood `Planned` or `Learner` behind it and the write was refused as the row
  expects, but the row's later check took **the highest phase over every group of the move**, not the write's group's.

No learner counted toward a quorum. openraft counts the effective membership's voters, and a joint configuration appended
after the cut needs a majority of the old three as well, which the cut leaves short.

## Evidence

**Established by reproducing it** (2026-12-21, at `ead7b589`), then read in the driver's source above. The unfixed row
was given a 400 ms sleep between `wait_move_phase` and its cut, standing in for a late row thread, and printed the move's
record read just after the cut (`reef test -p shoal --test cluster_fixture -- --test-threads 6 --nocapture
learner_never_counts_before_configuration_commit`, six times). It failed six runs of six, both ways:

| Run | The write's group at the cut | The set's other groups | Failure |
| --- | --- | --- | --- |
| 1 | `Planned` | `Activated` (configuration 4, 2 entries), `Learner` | *a group was configured with the old quorum short by one* |
| 2 | `Activated` (configuration 8, 6 entries) | `Planned`, `Learner` | *a write with the old quorum short by one was answered Ok(())* |
| 3 | `Planned` | `Activated` (configuration 4, 2 entries), `CatchingUp` | *a group was configured …* |
| 4 | `Planned` | `Activated` (configuration 4, 2 entries), `CatchingUp` | *a group was configured …* |
| 5 | `Activated` (configuration 8, 6 entries) | `Learner`, `Planned` | *… was answered Ok(())* |
| 6 | `Planned` | `Learner`, `Activated` (configuration 4, 2 entries) | *a group was configured …* |

```text
I490 the write's group 6a70d8f846c1417e (7669868726262514046) record at the cut: {...,"groups":{
  "11039806205808798802":{"config":null,"phase":"Planned",...},
  "7669868726262514046":{"config":8,"phase":"Activated","stats":{"entries":6,"phase_ms":{"catching_up":59,
    "configured":57,"learner":173,"planned":0,"reconfiguring":181},...}},
  "7997308658306079798":{"config":null,"phase":"Learner",...}},...}
thread 'learner_never_counts_before_configuration_commit' panicked at shoal/tests/cluster_fixture.rs:16596:5:
a write with the old quorum short by one was answered Ok(())
```

The write's group holds the row's four notes, six entries with its memberships; O214's activated group held two at
configuration 4, as the empty groups do here, so it was another table's. With the fix, the same 400 ms between the hold
and the cut passed four runs of four (8.4 to 8.9 s).

Three workspace runs after the fix (2026-12-21, on its diff over `ead7b589`, in `/optane/shoal-target`, europa's tmdb
node stopped, `reef test --workspace --no-fail-fast -- --test-threads 6`), I490a to I490c in
[Tests That Fail Under Load](../flaky-tests.md#runs), counted 3,902 each, and the row and its three siblings passed in
all three. I490b passed every test; I490a and I490c failed one other row each,
`a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` ([item 501](../known-issues.md#501-a-leader-that-lost-an-archive-still-counts-a-copy-quarantined-just-after-the-map-lifts-its-quarantine-under-the-workspaces-load)), which
starts no move, so no driver's `commit`, where the hold waits, runs under it (`driving_moves` 0 in both its views).

## The fix

**A hold of a move's driver before it commits a phase**, the counterpart of the crash matrix's `crash_point`, which dies
just after one:

- **`shard::migrate::hold_point`** (`shoal-core/src/server/shard/migrate.rs`): a phase and a group, or any group, armed
  by name (`ShoalPool::move_hold_before`), and a count of the drivers waiting at it (`ShoalPool::move_hold`).
  `MoveContext::commit` waits at its top while the hold covers the phase it is about to commit for its group, looking
  every 10 ms; a driver is its own task, so its shard's loop goes on. Unarmed, a commit pays two atomic loads.
  `crash_point` and it name a phase through one `phase_named`.
- **The fixture verb** `MOVE_HOLD_BEFORE <phase> [group hex] | none | status`, and the rows' helpers
  `hold_move_before_configuration`, `wait_move_held`, `release_move_hold` and `group_phase_rank`.
- **The row** arms the hold on node zero for the write's group before it asks the move, and waits until that driver is
  held with its group's record at `CatchingUp`, failing at once with the record if the group passes it unheld. It cuts the
  quorum there, writes and reads as before, and checks that the write's group still stands at its third phase. Then it
  **lifts the hold with the quorum still short**: the driver commits `Reconfiguring` and proposes the joint
  configuration, and two seconds later, over ten times what a configuration took unheld, the write's group's record has
  not passed `Reconfiguring` and its committed voters on node zero are still nodes zero, one and two. Healed, the rest is
  as before. The check over every group of the move is gone.
- **Its three siblings**, which cut the same way to hold the destination a learner, hold the move the same way across
  their cut and lift the hold once healed: `a_learners_copy_refuses_a_scan_page`,
  `a_get_at_one_never_reads_a_learners_copy` and `a_scan_never_reads_a_learner`. None had failed yet; each would have met
  a voter where it meant a learner.

## Alternatives rejected

- **Waiting for exactly rank 3**: still one read before the cut, and the driver goes on while the row pauses a node.
- **Keeping the check over every group**: another table's group that finished before the cut was right to; what the row
  claims is about the group whose quorum the write needs.
- **Holding every group of the move**: a shard drives one group of a set at a time, so a held group ahead of the write's
  would keep the write's from ever reaching its hold.
- **Lifting the hold only once healed**: the row would no longer show a joint configuration proposed with the old quorum
  short failing to commit, half of what it is for.
- **A larger `catchup_lag` or a slower move**: it moves the window, and a loaded host still crosses it.

## Invariants to uphold

- **A row that changes the cluster around a move's phase holds the move there** (`MOVE_HOLD_BEFORE`,
  `hold_move_before_configuration`), never reads the phase once and acts after it.
- **A row's claim about a write is judged on the write's group** (`group_phase_rank`), never on the highest phase over a
  move's groups.
- **A row that arms a hold lifts it**, or the move it holds never finishes. The hold is the node's process-wide, as
  `crash_point` is, and a fixture's nodes are processes of their own.
- **`MoveContext::commit` waits for a hold before it proposes**, so a held phase is never committed; a driver that lost
  its lead while held proposes on release, is told so, and hands the group on as before.

## Still open

- `wait_move_phase` still returns at any phase at or past the one asked. Its other callers act beside a running move
  rather than cut its quorum at the phase they read: the crash matrix (`migration_resumes_after_each_phase_failure`),
  `a_move_asked_again_rebuilds_its_learner_from_nothing`, `move_preserves_write_after_zero_lag_report` and
  `retired_copy_never_serves_from_grace_files`, which waits for the move's publication.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `learner_never_counts_before_configuration_commit` (`cluster_fixture.rs`) | Does not build without the hold; back to its one read, a row thread 400 ms late between the read and the cut fails it six runs of six, the write answered `Ok` or another group counted configured |
| `a_learners_copy_refuses_a_scan_page` (`cluster_fixture.rs`) | Does not build without the hold; with one read, a late cut makes node three a voter, and the page it refuses is one it serves |
| `a_get_at_one_never_reads_a_learners_copy` (`cluster_fixture.rs`) | The same: the get is answered by a voter's copy, not refused as a learner's |
| `a_scan_never_reads_a_learner` (`cluster_fixture.rs`) | The same: node three answers pages as a voter |

## Related

- [F45](../../features/replica-migration.md), a move's phases and the crash matrix's `MOVE_CRASH_AT`.
- [Tests That Fail Under Load](../flaky-tests.md#left-the-page), where the row's three failures are kept.
- [Resolved #485](merge-quarantine-waited-by-its-count.md), another row that read a passing state once between two looks.
- [Resolved #393](learner-copy-get.md), the get row's own item.
