# 478. A cluster member whose file required no authentication served every client everything

A node reads its `auth` section from its own file. A server that requires nothing asks no connection to authenticate,
so no connection to it has a principal, and a connection with no principal is held to no grant
([F12](../../features/authentication.md), [F77](../../features/authorization.md)). On a standalone node that is the
open server's contract. A cluster seeds its grants and its admins once, from the bootstrapping node's file, into its
committed policy, and every member holds a principal to them. Whether a member required authentication at all was
never part of that policy.

Filed while fixing [item 421](users-require-authentication.md) (2026-12-02), and fixed 2026-12-13.

## Symptom

A cluster started by hand, two members requiring authentication and holding `bob` to a read of `Row`. A third member
whose file required nothing, and since #421 named no users, asked to join. It was admitted. A client that proved
nothing, pinned to it, wrote a `Row` and read it back. The same member restarted from a cluster it had joined
requiring authentication started too, and served the same client the same way.

Every client that reached such a member reached every table:

- **It was coordinated unrestricted.** The member's shards had no principal for its connection, so `authorize`, a
  scan's judges and an object operation's check never ran.
- **Its peers trusted the coordinator.** A bundle forwarded to a tablet's leader is judged where it was received.
- **Its `grants` read answered the whole catalog.** `AdminKind::Grants` answers a caller with no principal every
  grant, as it does an admin, since on an open node nothing is authenticated.

Only an admin's mutations stayed refused, since `is_admin` asks for a principal the policy names.

shoaladm renders `required: true` into every node's file, so no deployed cluster met it.

## Cause

**A member was admitted and started on three judgements, none of them about authentication.**

- **The join door** (`handle_join`) judged the joiner's schema lineage against the cluster's, then its identity: a
  removed one, or a run the cluster had replaced.
- **A restart** (`ControlState::judge_start`) judged its wire version against the activated one, and its schema
  against the committed one.
- **Every apply** (`handle_applied`) judged the same two, and whether the member was removed or fenced.

The bootstrapper's `auth.required` went nowhere: `Cluster::policy` carried `cluster.admins`, and `with_grants` the
`auth.grants`, but nothing carried the requirement. So nothing a member could compare its own file with was committed.

## Evidence

**Established by reproducing it.** `a_member_requiring_no_authentication_is_refused_by_name`
(`shoal/tests/cluster_fixture.rs`) starts its third node as a joiner whose file requires nothing. On the tree before
the fix (`afaeefd5`) it was admitted, and the test's branch for an admitted joiner connected with no credentials,
wrote a `Row`, read it back and panicked with what it saw:

```text
running 1 test
test a_member_requiring_no_authentication_is_refused_by_name ... FAILED

---- a_member_requiring_no_authentication_is_refused_by_name stdout ----

thread 'a_member_requiring_no_authentication_is_refused_by_name' (611052) panicked at shoal/tests/cluster_fixture.rs:6078:9:
a joiner requiring no authentication joined a cluster that requires it, and a client with no credentials was served through it: Some("its write answered Ok(()) and its read found the row: true")

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 339 filtered out; finished in 41.53s
```

The two members that required authentication refused the same client at its handshake, which the test checks first.
The whole log is in `target/lab/i478/unfixed.log`.

**After the fix.** The first run refused the joiner, but its child reported only
`control plane failed: the control thread is not answering`, which is why `ControlHandle` names the thread's own
failure now (*The fix*). With that, the row passes. The backstop on every apply was run on its own too, by building
the fix with the join door's judgement discarded: the joiner was admitted, refused by name at its first apply and
stopped, serving nothing, and the row failed only where it asks that the cluster hold no record of it
(*the refused joiner is a member*, its record a learner's).

## The fix

**Whether the cluster requires authentication is committed at bootstrap, and a member whose file requires none is
refused by name where it does.**

- **The policy holds it.** `BootstrapPolicy::requires_auth` is the bootstrapper's `auth.required`, seeded by
  `with_authentication` beside `with_grants` (`shoal-core/src/server/conf/cluster.rs`). It is written only when true,
  so a policy that requires nothing serializes as it did.
- **Every member reports its own.** `MemberRecord::requires_auth` is `Some` of the run's `auth.required`, set at every
  start.
- **One judgement, three places.** `ControlState::judge_authentication` refuses a record that says `Some(false)` on a
  policy that requires authentication, with `ShoalError::AuthenticationNotRequired`:
  - **at the join door**, after the schema's judgement and before the joiner is a learner, so the cluster holds no
    record of it and the refusal is final (`retry: false`);
  - **at a restart**, from `judge_start`, against the node's own log, before the control plane reports ready and so
    before any shard binds;
  - **on every apply**, in `handle_applied`, for a joiner a leader of an older build admitted.

**A start that finds its control thread gone names why.** A joiner's control plane reports ready before it dials its
seeds, so its refused admission ends the thread while the pool's start is asking it for the map. The ask found the
thread's channel closed and said only *the control thread is not answering*, which is what the first run of the test
after the fix reported. `ControlHandle` now keeps what the thread said as it failed, and every ask that goes
unanswered, and `failure`, report that instead (`ControlHandle::unanswered`). The thread sends its failure before it
drops its requests, so the reason is always there to read.

The refusal names the node and the setting:

```text
the cluster refused this joiner: <node> requires no authentication (its auth.required is false) and this cluster
requires every member to: a member that requires none serves every client that reaches it every table, whatever the
grants name; set auth.required: true and name the cluster's users in auth.users
```

## Alternatives rejected

- **Refusing every member whose requirement differs from the cluster's, both ways.** The item's first direction. A
  member that requires authentication on a cluster that requires none serves less, never more. Refusing it would also
  leave a cluster bootstrapped open no way to move toward authentication short of a new bootstrap and a restore, since
  no admin can sign in to change its policy. Decided 2026-12-13.
- **Reading a policy that names `cluster.admins` as one that requires authentication**, for a cluster bootstrapped
  before the fix: the item's smaller direction. It would stop, at its next restart, any cluster started by hand with
  admins and open members, which ran before. Such a cluster is open by every other measure, so it is left as it is.
  Decided 2026-12-13.
- **A flag in the peer hello.** Every lane would judge it, but the hello is a fixed little-endian head, and the
  control plane already judges a member's record at each place a member enters.
- **Refusing in the state machine's apply of `Admit`.** Every replica would decide it, but a replica of a build
  before the rule would admit what one after refuses, and the logs would disagree.
- **Holding a connection with no principal to nothing on a cluster member.** Item 421's anonymous-grant direction,
  rejected there: it needs optional authentication first, and the node's own object lane and a peer's lane rely on
  having no principal to be unrestricted.

## Invariants to uphold

- **`requires_auth` is committed once, at bootstrap, and never changed.** Nothing but `Bootstrap` writes the policy
  whole. A later admin operation that changed it would have to judge every member's record first.
- **A record's `None` is never judged.** It is a build before the rule, which says nothing of what it requires. A
  record built by this one always says `Some`.
- **The join door judges before `add_learner`.** A refusal after it would leave a learner the cluster has to remove.
- **`judge_start` runs before the control plane reports ready**, so a refused restart never binds a client listener.

## Still open

- **A cluster bootstrapped before the fix holds nobody.** Its policy names no requirement, which reads as requiring
  nothing. It takes the rule up when bootstrapped again and restored. The lab's tmdb cluster is one, and meets nothing:
  shoaladm renders `required: true` into every node's file.
- **A build before the fix drops the field.** An older member reads the policy without `requires_auth`, so a control
  snapshot it builds carries none, and a newer member that installs it reads the cluster as open. Nothing writes the
  policy whole again, so the field comes back only at a new bootstrap. A cluster that mixes builds is a rolling
  upgrade's moment, and its newer members' own logs keep the field.
- **A joiner refused at the door has bound its client listener first.** Its shards start before it asks to join, so
  for the moment its join takes they answer. Their map has no placement, so every data query is answered
  `NotInitialized`, and its control state holds no grants to read. Nothing is served, and the node stops at the
  refusal.
- **A member requiring authentication on a cluster that requires none is admitted**, by choice: it refuses only
  clients that prove nothing, and serves no more than its peers.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal` `cluster_fixture::a_member_requiring_no_authentication_is_refused_by_name` | The joiner whose file requires nothing is admitted, and a client with no credentials writes and reads a `Row` through it; with the door alone reverted the joiner is a member's record before the apply stops it; restarted requiring nothing, it starts and serves the same client |
| `shoal-core` `control::types::tests::a_member_requiring_no_authentication_is_refused_where_the_cluster_requires_it` | A record requiring nothing passes `judge_start` and `judge_authentication` on a cluster that requires it; with it, the refusal stops naming the node and the setting, or a record requiring authentication, one that says nothing, or any record on an open cluster is refused, or a policy written before the field stops reading as open |

## Related

- [Resolved #421](users-require-authentication.md), a node naming users that required nothing, which filed this.
- [F12](../../features/authentication.md), authentication, whose open server selects nothing.
- [F77](../../features/authorization.md), authorization, whose grants and admins a bootstrap seeds the same way.
- [F39](../../features/membership.md), membership, whose join door this judges at.
- [F93](../../features/operations-and-the-real-cluster.md), whose committed schema a start is judged against the same
  way.
