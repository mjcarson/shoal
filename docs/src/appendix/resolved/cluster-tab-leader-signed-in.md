# 507. The cluster tab asked the leader for its figures as nobody

## Symptom

On a cluster that requires authentication, shoalctl's [cluster tab](../../operations/shoalctl.md#the-cluster-tab) drew one member's
figures and a dash for every other, unless the node it was connected to happened to lead the control group. A note under the
header said the leader could not be reached. Every cluster `shoaladm` deploys requires authentication.

## Cause

Only the control leader holds every member's figures ([F52](../../features/cluster-stats.md)). A follower answers its own, and
names the leader's client address. The tab dialed that address with `Shoal::new`, which has no credentials and no TLS, on the
ground that a read needs no principal. A read needs none, but a *connection* does: the node refuses it at the handshake, before
there is a request to judge.

The tab's own client was signed in, but it keeps no copy of its credentials that anything else could dial with.

## Evidence

**Reproduced** in the cluster fixture by the row below, on three nodes with `auth` required. The follower's client was given the
leader's address, and a client dialed there as the tab dialed it was refused:

```text
the leader answered a client with no credentials: Err(Handshake(Protocol(Refused { reason: NoCommonAuthMechanism })))
```

That is the tab's call and not the tab: that its note then showed was established by reading `leader_stats`. The fixture was
built on `jove` against openraft and base2histogram as published, without the forks' patches.

## The fix

A client that routes by the topology already keeps connections to each node it sends to
([F74](../../features/client-routing.md)), which prove and encrypt what its first ones did.
[`Shoal::admin_on`](code:shoal-client/src/client.rs::Shoal::admin_on) sends an admin request over them to one node, by its id.
[`routed_stats`](code:shoaladm/src/cluster/stats.rs::routed_stats) asks the node reached, then the leader it names. The cluster tab
and the [schema's sidebar](../../operations/shoalctl.md#what-each-table-and-bucket-holds) both read through it, and the tab no longer
opens a second client.

## Alternatives rejected

- **Handing the tab the admin's password to dial with**, as `shoaladm stats` does. `shoalctl::run` takes a client its caller built,
  so the UI never sees one, and it would have to keep a secret it has no other use for.
- **Forwarding the read to the leader on the server.** F52 decided a follower does not, and it would add work to a node for what
  the client can do alone.

## Invariants to uphold

- **Never dial a node for a client that is already connected.** A second client has to be told how the first signed in and what it
  trusts, and nothing says so when it was not. Ask through `admin_on`.
- **`admin_on` never asks another node instead.** A caller that names a node wants that node's own answer.
- **An admin read has no deadline, and is never dropped.** A dropped one leaves its id tracked and its channels out of the queue. The
  sidebar's reader says a read has gone unanswered and goes on waiting for it.

## Still open

- `admin_on` is refused before the cluster's placement is initialized, since a client keeps no routes until then, and on a client
  built with `Routing::Endpoints`. The tab then draws the reached node's figures and says why.
- `shoaladm stats` still dials the leader itself, as the admin, which works.

## Tests

| Test | Where | What fails if the fix is reverted |
| --- | --- | --- |
| `a_followers_client_reads_the_leaders_figures_signed_in` | `shoal/tests/cluster_fixture.rs` | A signed-in client of a follower cannot ask the leader; and a node that is no member, or a client pinned to its endpoint, is answered by another node |
| `the_leader_is_asked_when_the_node_reached_does_not_lead` | `shoalctl/tests/figures.rs` | `routed_stats` keeps the follower's own figures |

## Related

- [F52. Cluster stats](../../features/cluster-stats.md)
- [F74. A client that routes by the topology](../../features/client-routing.md)
- [Resolved #478](cluster-requires-authentication.md), which has every member of such a cluster require it
