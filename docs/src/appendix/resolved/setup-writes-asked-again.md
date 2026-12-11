# 466. Three fixture rows' setup writes, refused `NotLeader` by a hop that never wrote them, are asked again

## Symptom

`snapshot_duplicates_and_resume_are_safe`, `snapshot_install_is_atomic_at_every_crash_point` and
`a_move_asked_again_rebuilds_its_learner_from_nothing` (`shoal/tests/cluster_fixture.rs`) failed before their first
check in most workspace runs at six threads in `/optane/shoal-target`, a write of their setup answered `NotLeader`:

```text
Error: NotReady("Server { query_id: Some(01a21c75-3249-74e0-84ca-4bebfd64ec5c), index: Some(0), code: NotLeader,
msg: \"the replication link went down before the request was written: IO(Os { code: 104, kind: ConnectionReset,
message: \\\"Connection reset by peer\\\" })\" }")
```

The runs printed four refusals of the kind, each `NotLeader`:

- *the replication link went down before the request was written: … Connection reset by peer*;
- *4d422d01-… has answered nothing on the replication lane for 1.004776902s; the write was not sent*;
- *group e55f0814f59533cd is led by f10d8c7c-…/0, not here*, and in `a_move_asked_again_rebuilds_its_learner_from_nothing`
  *a note in the batch was refused … group 2e938144bf75507f is led by 534d0b74-…/0, not here*;
- *group 47b79867b7777a2f is electing on 693dcb93-…/0; nobody leads it here yet*.

Item 466 was filed on 2026-11-27 at the snapshot rows' second failures, and took in the third row on 2026-11-29. By
I460's run (2026-12-10) the rows had failed in 20, 19 and 11 runs on [the flaky page](../flaky-tests.md#left-the-page),
each passing alone after, and `snapshot_duplicates_and_resume_are_safe` failed alone too, 2 of 5 runs on O167's tree
and more since. I464's and I465's runs passed all three.

## Cause

**Each refusal is the forward path's one hop refused before anything was appended, which a client asks again and
these rows' setup did not.**

A write sent to a node whose group is led elsewhere is proposed there, and openraft answers `ForwardToLeader`. The
node hops it once to the leader it names (`propose` in `shoal-core/src/server/shard/groups.rs`). Each refusal above
is that hop ending before the write reached any log:

| Refusal | Where | What it means |
| --- | --- | --- |
| *the replication link went down before the request was written* | `RpcFailure::NotSent`, `replication/network.rs` | the link to the leader closed before it wrote the frame ([Resolved #289](a-raced-hop-is-unknown-by-name.md)) |
| *… has answered nothing on the replication lane for …; the write was not sent* | the same | the leader's lane has been silent past a second, so the hop is not sent ([Resolved #143](silent-partition-hops.md)) |
| *group G is led by Y, not here* | the hop's target, `may_hop` false | the lead moved again before the hop landed, and a hop is never hopped again |
| *group G is electing on X; nobody leads it here yet* | the same | the hop landed in an election of a group that had voted before ([Resolved #103](returning-leader.md)) |

None of these appended anything, and each is `NotLeader`, which the client asks again under the same identity
(`retriable` and `exec_with` in `shoal-client/src/client.rs`, [F42](../../features/primary-failover.md)). The client
asks again only when its caller gives it a budget, `SendOptions::retry`, and these rows' setup writes gave none:

- **The snapshot rows' base writes** went through `send_one`, right after the cluster's start, while leads still
  settled: O167's failure alone, *led by …, not here*, before anything was killed.
- **`leave_behind_purge`**, which both snapshot rows call (the install row seven times), kills node two and then
  writes 100 notes and 100 rows through node zero. Its notes went through `write_note_eventually`, which asks again;
  its rows went through `send_one`. A row of a group node two led hopped to the dead node: *connection reset* if the
  link was open when it died, *answered nothing for a second* once the link had been silent that long, until the
  group elected again.
- **`a_move_asked_again_rebuilds_its_learner_from_nothing`** wrote its notes, before its move and again while the
  spare was cut off, through `write_notes_batch`, a stream, which never asks again. Its group is one node two leads,
  so every note hopped.

A loaded host lengthens every election and leaves a link longer between its peer's death and its close, which is why
the workspace's load showed it most.

## Evidence

**Established by reading the source and the runs' messages**: each refusal the runs quoted is one of the four
`NotLeader`s above, none of which appends anything, and every one is an answer the client's retry asks again.

**Reproduced on the unfixed tree** (`a36a4f5f`, 2026-12-11): the three rows together at six threads in
`/optane/shoal-target`, europa's tmdb node stopped, ten rounds of about 35 s each, with nothing else running. Six
rounds failed, seven failures in all, every one a setup write refused `NotLeader` by the hop, and
`a_move_asked_again_rebuilds_its_learner_from_nothing` passed all ten:

| Round | `snapshot_duplicates_and_resume_are_safe` | `snapshot_install_is_atomic_at_every_crash_point` |
| --- | --- | --- |
| 1 | ok | *the replication link went down before the request was written: … Connection reset by peer* |
| 4 | *the replication link went down …*, as round 1's | *the replication link went down …*, as round 1's |
| 6 | *the replication link went down …*, as round 1's | ok |
| 8 | ok | *group 3b59a979f9ccb59d is led by 83cf78ed-…/0, not here* |
| 9 | *the replication link went down before the request was written: … Connection reset by peer* | *bb5a9280-… has answered nothing on the replication lane for 1.54714132s; the write was not sent (the member last sent 1.547140528s ago, its node 1.547143825s ago)* |
| 2, 3, 5, 7, 10 | ok | ok |

So the rows fail on the Optane without the workspace's load, in more than half the rounds, which is more often than
the history's *passing alone after* suggested.

## The fix

**The rows' setup writes are sent as a client sends a write it means to land: asked again under one identity while
the answer says to, for 15 s** (`shoal/tests/cluster_fixture.rs`):

- `setup_send()`, the options every setup write is sent with: `SendOptions::new().retry(SETUP_RETRY_WINDOW)`, 15 s,
  the window `leave_behind_purge`'s notes already had.
- The snapshot rows' base writes and `leave_behind_purge`'s rows go through `send_one_with(…, &setup_send())`.
- `write_notes_batch_eventually` sends a bundle of notes through `exec_with` with the same options. A bundle asked
  again keeps its identity, so a note a group already applied answers its first result. The move row's two batches
  go through it.

`leave_behind_purge` is shared: `installing_tablet_never_serves_partial_state`,
`down_within_grace_moves_no_replicas`, `a_nodes_streams_share_one_budget_whichever_shard_sends`,
`a_write_through_an_installing_copy_is_answered_at_commit` and `an_installing_copy_is_refused_a_walk` leave a member
behind through it too, and their rows after its kill are asked again the same way. None of them is about what that
write is answered.

Every one of these clients is still pinned to node zero, so the rows still go through the forward path, and every
try hops to whoever leads then.

**Fixed, the same ten rounds passed every row** (34 to 38 s a round), where the unfixed tree failed six.
`say_retried` prints a setup write that landed only once asked again, on a row's output when it fails or with
`--nocapture`. Five rounds more with `--nocapture` all passed, and three of them
printed writes the unfixed rows would have failed on:

| Round | Printed | Row and write |
| --- | --- | --- |
| 2 | *row 21008 … landed at try 7* | `snapshot_install_is_atomic_at_every_crash_point`, its sixth round (`after_checkpoint`), a row written right after node two's kill |
| 4 | *a batch of 30 notes … landed at try 2* | `a_move_asked_again_rebuilds_its_learner_from_nothing`, a batch hopped to node two |
| 4 | *row 23000 … landed at try 7* | `snapshot_duplicates_and_resume_are_safe`, its second `leave_behind_purge`, the first row after the kill |
| 4 | *row 21008 … landed at try 7* | as in round 2 |
| 5 | *row 23000 … landed at try 7* | as in round 4 |

A row after the kill took seven tries, about 1.1 s of the client's backoff, which is the group led by the dead node
electing again. No base write was asked again in these rounds.

**Three workspace runs at six threads** in `/optane/shoal-target`, europa's tmdb node stopped, back to back (I466a to
I466c on [the flaky page](../flaky-tests.md#runs), 41 to 42 min each), passed all three rows every time. Each failed
only rows of other items: item 473's in all three, and in the third
[item 485](../known-issues.md#485-a-segment-merge-onto-a-corrupt-record-under-the-workspaces-load-does-not-quarantine-its-copy-within-30-s),
filed from it.

## Alternatives rejected

- **A hop that hops again** on the server. One hop is the bound that keeps a stale hint from bouncing a write
  around the cluster until its deadline, and a refusal hands the choice back to the client, which can wait and ask
  again ([Resolved #103](returning-leader.md)). The engine answered as it promises.
- **Routing the setup by topology** rather than pinning it to node zero. It would avoid most hops, but a map lags a
  moved lead as a hint does, and the snapshot rows write through a survivor on purpose.
- **Asking again in `write_notes_batch` itself.** It has eighteen callers. Two already ask again around it by hand,
  `node_transfer_budgets_bound_concurrent_sources` reading the refusal to diagnose a leaderless group, and the rest
  would silently wait out refusals their rows never met. A second helper changes these rows alone.
- **Lengthening the rows' write deadline.** None of these refusals waited for a deadline: each came at once.

## Invariants to uphold

- **A row's setup asks again what a client would ask again**, under one identity, as
  [Resolved #118, #292](fixture-setup-under-load.md) put it. A write a row needs to have landed is sent with
  `setup_send()`, or through a helper that asks again; `send_one` and `send` alone are for a write whose refusal is
  what the row is about.
- **A pinned client's write is one hop from its leader**, and a hop is refused `NotLeader` whenever the leader died,
  went silent or moved before it was written. A row that kills or cuts a leader and then writes through another
  node meets this every time the group was that leader's.

## Still open

- **The rows' reads** (`read_note` and `wait_note` after convergence) still fail on their first refusal. No run has
  shown one refused; `wait_note_routed` already asks again ([Resolved #292](fixture-setup-under-load.md)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `snapshot_duplicates_and_resume_are_safe` (`cluster_fixture`) | A base write, or a row written after node two's kill, refused `NotLeader` by a hop: most workspace runs, and alone now and then |
| `snapshot_install_is_atomic_at_every_crash_point` (`cluster_fixture`) | The same, over seven kills of node two |
| `a_move_asked_again_rebuilds_its_learner_from_nothing` (`cluster_fixture`) | A note of either batch refused `NotLeader` when node two's lead moves under load |

## Related

- [Resolved #118, #292, #295, #298](fixture-setup-under-load.md): the invariant these rows now keep, and
  `write_note_eventually`.
- [Resolved #289](a-raced-hop-is-unknown-by-name.md) and [Resolved #143](silent-partition-hops.md): the hop's
  refusals by name.
- [Resolved #103](returning-leader.md): a hop that lands in an election.
- [F42](../../features/primary-failover.md): the client's retry under one identity.
- [Tests That Fail Under Load](../flaky-tests.md#left-the-page): the three rows' history.
