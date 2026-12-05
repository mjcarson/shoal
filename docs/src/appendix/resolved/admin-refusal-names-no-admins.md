# 422. An admin refusal named the cluster's admins to the caller it refused

## Symptom

A principal that is not one of `cluster.admins`, asking a cluster for something only an admin may do, was refused
`Unauthorized` by a message that listed every admin:

```text
bob may not walk a table; cluster.admins names ["alice"]
```

So any authenticated user, and an unauthenticated connection on a node that let one ask, learned which principals hold
the whole cluster, the ones worth a guessed password or a stolen credential, by asking once. Nothing was changed or
read by the refused request itself.

The item was filed against the admin walk ([F87](../../features/tablet-walk.md)) alone. Reading its neighbours found the
same list in three more refusals, none filed, and all four are fixed here:

| Site | Refusal |
| --- | --- |
| `shoal-core/src/server/shard/walk.rs`, `admin_walk` | the walk, item 422 as filed |
| `shoal-core/src/server/shard.rs`, the admin request's mutation check | every admin mutation, at the shard the client reached |
| `shoal-core/src/server/shard.rs`, `ResolveStripe` | an operator's word on a stripe ([F93](../../features/operations-and-the-real-cluster.md)) |
| `shoal-core/src/server/control/plane.rs`, `not_admin` | the control plane's second wall, for a mutation and `ReloadTls` |

## Cause

Each check built its own refusal with `format!`, and each copied the first one's shape: who asked, what it may not do,
and `map.admins` (or the control state's policy) with `{:?}`. The list read as a helpful hint to an operator who had
connected as the wrong user, and nothing held a refusal to naming only its caller, as a grant refusal does
(`"{principal} may not {needed} {table}: it holds {held} on it"`, `Shard::authorize`). The control plane's
`not_admin` read the applied state's policy for nothing but the list.

## Evidence

**Reproduced** on the unfixed tree (`835f2608`) by three fixture rows, each given an assertion that bob's refusal names
`bob` and not `alice`, run together at `--test-threads 6`:

```text
running 3 tests
test a_walk_needs_an_admin ... FAILED
test admin_mutations_require_principal_and_operation_identity ... FAILED
test pool_admin_is_authorized_versioned_and_idempotent ... FAILED

---- a_walk_needs_an_admin stdout ----
thread 'a_walk_needs_an_admin' (123484) panicked at shoal/tests/cluster_fixture.rs:34312:5:
the refusal named an admin: AdminError { code: 60, msg: "bob may not walk a table; cluster.admins names [\"alice\"]" }

---- admin_mutations_require_principal_and_operation_identity stdout ----
thread 'admin_mutations_require_principal_and_operation_identity' (123485) panicked at shoal/tests/cluster_fixture.rs:5233:5:
the refusal named an admin: AdminError { code: 60, msg: "bob may not change the cluster; cluster.admins names [\"alice\"]" }

---- pool_admin_is_authorized_versioned_and_idempotent stdout ----
thread 'pool_admin_is_authorized_versioned_and_idempotent' (123486) panicked at shoal/tests/cluster_fixture.rs:36826:5:
the refusal named an admin: AdminError { code: 60, msg: "bob may not resolve a stripe; cluster.admins names [\"alice\"]" }

test result: FAILED. 0 passed; 3 failed; 0 ignored; 0 measured; 327 filtered out; finished in 13.14s
```

The control plane's refusal was **established by reading**: a client meets it only when the shard it reached let a
mutation through on a map that lags the committed policy, a window no fixture row holds open. Item 422 was found by
M25's security review of the node half (2026-11-15), filed as established by reading the source.

## The fix

**One refusal for every admin check.** [`authorize::not_an_admin`](code:shoal-core/src/server/authorize.rs::not_an_admin) (`shoal-core/src/server/authorize.rs`, the module
that holds who may do what) builds it:

```text
bob may not walk a table: it is not one of cluster.admins
an unauthenticated connection may not change the cluster: it is not one of cluster.admins
```

`Unauthorized`, as before, naming the principal or *an unauthenticated connection*, and the action. It takes no list,
so it cannot name one. Every site calls it: the walk's cluster branch (`walk a table`), the shard's mutation check and
both of the control plane's callers (`change the cluster`), and `ResolveStripe` (`resolve a stripe`). `not_admin` is
gone with the state lookup that only fed its list.

**What is left as it was.** A standalone node's walk refusal names no list, since such a node names no admins, and keeps
its own wording. The shard's WARN audit event for a refused mutation still names the principal ([F93](../../features/operations-and-the-real-cluster.md)):
the server's log is the operator's, and it never named the admins. The code a client acts on is the same
`Unauthorized`, so nothing that branches on it changes.

## Alternatives rejected

- **A refusal naming nobody**, a bare `Unauthorized`. The caller's own name is no secret to it, and an operator who
  connected as the wrong user learns which one from it; a grant refusal names its caller the same way.
- **The list kept for an authenticated non-admin**, hidden only from an unauthenticated connection. Any user is the
  attacker this item is about: one credential, guessed or leaked, would hand over the principals worth the next one.
- **Fixing the walk alone**, as filed. The three others leak the same list to the same caller, and four hand-built
  messages are how the first one's shape was copied.

## Invariants to uphold

- **An admin refusal names its caller alone**, never `cluster.admins`, as a grant refusal names only what its caller
  holds.
- **Every admin check refuses through [`not_an_admin`](code:shoal-core/src/server/authorize.rs::not_an_admin).** A new admin verb, or a new wall in front of one, calls it
  rather than building its own message.

## Still open

Nothing of this item. `ErrorCode::Unauthorized` itself still tells a caller that it reached something only an admin may
do, which is what it is for.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal` `cluster_fixture::a_walk_needs_an_admin` | bob's refused walk names `alice` |
| `shoal` `cluster_fixture::admin_mutations_require_principal_and_operation_identity` | bob's refused `Initialize` names `alice` |
| `shoal` `cluster_fixture::pool_admin_is_authorized_versioned_and_idempotent` | bob's refused `ResolveStripe` names `alice` |
| `shoal-core` [`authorize::tests::an_admin_refusal_names_who_asked_and_no_admin`](code:shoal-core/src/server/authorize.rs::tests::an_admin_refusal_names_who_asked_and_no_admin) | The helper is gone, or its refusal stops being `Unauthorized` or naming the principal, the action, or an unauthenticated connection as such; the only row that reaches the control plane's wording |

## Related

- [F77](../../features/authorization.md), authorization, whose grant refusal names only its caller, and whose
  invariants now say an admin refusal does too.
- [F87](../../features/tablet-walk.md), the walk, which only an admin may ask on a cluster.
- [F93](../../features/operations-and-the-real-cluster.md), the pool mutations and `ResolveStripe`, and the audit
  event a refused mutation writes.
- [Resolved #98](admin-refusal-kinds.md), an admin refusal's code once derived from its text.
