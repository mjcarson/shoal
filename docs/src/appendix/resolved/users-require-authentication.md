# 421. A node that named users but required no authentication held every connection to nothing

## Symptom

A node whose file named `auth.users` and left `auth.required` false started, and served every connection every table:
read, written and, since M24 on a standalone node and M25 on a cluster, scanned with no grant. That included a client
that authenticated as a user its grants held to one table. The file read as a node that grants by user, and the node
was open.

## Cause

Three rules, each right alone:

- **A server that requires nothing asks for nothing.** `CredentialStore::select` (`shoal-proto/src/shared/auth.rs`)
  answers `None` whenever `required` is false, whatever the client offered. So the `HelloAck` names no mechanism and every
  connection comes in with no principal, a client with credentials included
  ([F12](../../features/authentication.md), `credentials_against_an_open_server_are_ignored`).
- **A connection with no principal is held to no grant.** `Shard::restricted_access` (`shoal-core/src/server/shard.rs`)
  answers `None` for a shard no authenticated client is on and for a connection with no principal, and `authorize`, a scan's
  judges and an object operation's check all run only on a `Some` ([F77](../../features/authorization.md)).
- **The start read users without asking whether anyone could sign in as them.** `ShoalPool::start` checked the grants'
  names against the schema and nothing about `required`.

So the item as filed understated it: it said a connection that *skipped* authenticating was unrestricted, when on such a
node no connection could authenticate at all, and the users and every grant naming them were dead.

## Evidence

**Reproduced** on the unfixed tree (`0ac55847`) by `users_without_authentication_required_refuse_the_start`, whose
branch for a start that succeeds connects as `reader` with its credentials, writes and reads `Secret`, and panics with
what it saw:

```text
running 1 test
test users_without_authentication_required_refuse_the_start ... FAILED

---- users_without_authentication_required_refuse_the_start stdout ----

thread 'users_without_authentication_required_refuse_the_start' (1829498) panicked at shoal/tests/authorization.rs:367:13:
a node naming users without requiring authentication started, and `reader`, granted only a read of Ledger, wrote Secret: Ok(()), and read it back: Ok(Ok(true))
```

Found by M25's security review of the node half (2026-11-15), filed as established by reading the source.

## The fix

**Users named without `auth.required: true` refuse the start, by name.** `Auth::check_required`
(`shoal-core/src/server/conf.rs`) refuses a config whose `users` is not empty while `required` is false, naming every user
in order and the setting:

```text
auth.users names reader, service but auth.required is false: a server that requires no authentication authenticates
nobody, so no connection could sign in as them and every one would hold every table; set auth.required: true, or remove
auth.users
```

`ShoalPool::start` calls it first, before the grants' check, on every node: standalone, bootstrapping or joining, since a
node's users are always its own file's. It is the one place every config passes, read from a file or built.

**Grants alone are left as they were.** A server that requires nothing and names grants but no users still starts. Its
grants hold nobody, as [F77](../../features/authorization.md) says and `an_open_server_holds_nobody_to_its_grants` holds,
and a bootstrapping node's grants are the cluster's committed seed whatever it requires.

Nothing that ran before is refused by it: shoaladm renders `required: true` into every node's file, and every test that
names a user requires it. The configuration page's own sample was the refused configuration, and now requires
authentication.

## Alternatives rejected

- **An anonymous grant**: an unauthenticated connection on a node with users held to what a grant to nobody names, the
  item's first direction. It needs optional authentication first, `select` asking a client that offers credentials on a
  node that does not require them, which is a feature. And the node's own object lane and a peer's lane carry no principal
  either, relying on that to be unrestricted, so each would need exempting by name. The `principals.is_empty()` fast path
  would stop meaning an open node.
- **Grants refused beside no requirement too.** F77 keeps them on purpose, as an open node's no-op and a cluster's seed.
- **A warning at the start.** The node would still be open, and a warning is read after the data was.

## Invariants to uphold

- **A client's connection with no principal exists only on a node that names no users.** A node naming users requires
  authentication, and its handshake refuses a client that cannot do a mechanism it accepts.
- **`CredentialStore::select` answers `None` only where nothing is required.**
- **The node's own object lane and a peer's lane stay unrestricted by having no principal.** A change that holds a
  connection with no principal to anything has to exempt them first.

## Still open

- ~~**A cluster whose members' files disagree on `required`.** A member that requires nothing, and so names no users,
  starts and serves every client that reaches it everything, whatever the others require. Filed as item 478.~~
  Fixed as [Resolved #478](cluster-requires-authentication.md): the bootstrapper's requirement is committed, and a
  member whose file requires none is refused by name where the cluster requires it. A member that requires
  authentication on a cluster that requires none is still admitted, by choice.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal` `authorization::users_without_authentication_required_refuse_the_start` | The node starts, and `reader`, granted a read of `Ledger` alone, writes and reads `Secret` |
| `shoal-core` `conf::tests::users_without_required_are_refused` | Users without `required` pass the check; with it, the refusal stops naming every user in order and the setting, or users that are required, grants alone, or no auth section are refused |

## Related

- [F12](../../features/authentication.md), authentication, whose open server selects nothing.
- [F77](../../features/authorization.md), authorization, whose check skips a connection with no principal.
- [Resolved #401](anonymous-scan-share.md) and [#420](holders-swept-in-batches.md), a node that authenticates nobody's
  scans, counted by connection.
- [Resolved #478](cluster-requires-authentication.md), a cluster member that requires nothing, refused where the
  cluster requires authentication.
