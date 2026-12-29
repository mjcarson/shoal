# F151. The scans' wire version and the `scan` grant on a cluster

## Context

M24 answered a client's scan on a standalone node alone ([F144](scan-pages-on-the-wire.md)). A cluster node granted
no connection `CLIENT_CAP_SCANS`, refused every page by name, and committed no `scan` in a grant: its control leader
took the name out of every grant and revoke before it proposed one ([F140](scan-frames.md)), since a member built
before scans refuses a privilege's name it does not know and could not read the cluster's state. Every addition a
cluster's members must all read since [F48](rolling-compatibility.md) waits behind a wire version an operator
activates once every member speaks it, and [W4](../future-work/scans/cursor-and-pages.md#capability-and-activation)
named scans' the next free one, 18. This is the first step of
[M25](../future-work/scans/whats-left-todo.md#finishing-m25), which makes a cluster answer scans.

Planning it found [item 404](../appendix/resolved/seeded-scan-grants.md): the grants a bootstrap seeds were
committed with the cluster's first state as written, never through the grant path, so a node's file granting
`[read, scan]` committed `scan` below every activation.

## What it does

- **`SCAN_WIRE_VERSION` is 18, and so is `PROTOCOL_VERSION`.** No frame moved, so a build of 18 speaks 17 and a
  cluster on 17 rolls onto it; `shoaladm`'s bootstrap and the fixture activate the newest version as they always did.
- **A cluster node grants a connection scans once the version is activated** (`StreamSettings::answers_scans`,
  `server/shard.rs`). The node judges it once a connection, at its accept, from the activated version its map
  carries, and every grant of the connection's hello reads that one answer. Activation never goes back, so a
  connection granted scans is past it for its life, and one opened before it has none and is ended by a scan's frame,
  as any connection not granted them is. A standalone node grants them as it did.
- **A page on a cluster below the version is refused `WireVersion` by name** (`judge_scan`), naming the version and
  what the cluster has activated. Past it a page is still refused in this step: the copies, floors and barriers a
  cluster's page is held to are the next step's ([F152](../future-work/scans/whats-left-todo.md#finishing-m25)).
- **`scan` is grantable once the version is activated**, and only then. ~~The control leader holds `scan` out of a
  grant or a revoke below it, committing `all` as reading and writing, and refuses a grant of `scan` alone
  `WireVersion` by name;~~ Since [Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md) the control
  leader refuses a grant or a revoke naming `scan` below it `WireVersion` by name, whatever stands beside it, and
  commits nothing; `all` is still committed as reading and writing, since its `scan` is not named. From it every
  privilege is committed as asked, `all` as itself. Every replica judges a
  committed grant again the same way at apply (`change_grants`), from the activated version alone, so a grant naming
  `scan` is refused there below it whoever proposed it.
- **A bootstrap's seeded grants are held to the same rule** (`seeded_grants`, `server/control/plane.rs`): `scan` is
  taken out of every grant a node's `auth` section seeds before the bootstrap commits them, `all` committed as
  reading and writing and a grant of `scan` alone dropped, and each grant changed is warned of once by name.
  `shoaladm`'s bootstrap grants every one of them again, whole, once it has activated the newest version
  (`grant_seeded_scans`), so a deployment loses nothing its inventory asked for.
- **Every cluster node paces a scan's answers to its link's share** ([F147](scan-link-pace.md)): the node reads its
  links at its start whether or not it is a cluster's, so a resident scan cannot fill the link a node's leases and
  replication share.
- **A client retires a scan connection granted no scans**: a connection of its scans' own pool opened before its
  cluster activated the version is retired and another looked for, up to sixteen, so a scan of a cluster that has
  activated them since finds a fresh one; a scan that finds none ends `WireVersion` by name. A connection of the
  shared pool, which another query's answers may be owed on, is never retired.

## Design choices

**One answer a connection, at its accept.** A connection's caps are said once, in its hello's answer, and its
stall watch and its read relay each read them; judging the version three times could give a connection's halves two
answers across an activation. The activated version is read from the shard's map, which every query already judges
a wire by.

~~**Held out, not refused, below the version.** A grant of `[read, scan]` before the activation commits its read,
as F140 had it, and only a grant that would commit nothing is refused. An operator who grants a table before
activating loses nothing the cluster could hold, and is told what it held out.~~ The operator was never told: the
answer was `Applied`, and nothing logged it ([item 540](../appendix/resolved/grants-refused-below-their-wire.md)).

**Refused, never lowered, below the version** (since Resolved #540, decided with the user on 2026-12-29). A grant naming
`scan` below 18 is refused whole, naming the version it waits on, as Q63 refuses a request. `all` is the exception,
committed as reading and writing as it always was, since its `scan` comes from `all` and is not named.

**The seed held out at the proposer, the grant judged again at apply.** The bootstrap's policy is proposed by the
one node that bootstraps, before any member could be of another build; a grant is proposed by whichever node leads,
and judged at apply as the wire gates of [F85](devices-and-pools.md) to [F92](reclamation-and-device-lifecycle.md) are,
so a leader of another build cannot commit what a member cannot read.

**The deploy tool grants again, not the engine.** The engine never commits a grant nobody asked it to make, and an
activation that granted privileges would be a grant without a principal. `shoaladm` knows its inventory and asks.

## Alternatives rejected

- **Refusing a bootstrap whose file names `scan`.** Every deployment that grants a scan would have to bootstrap
  without it and grant it by hand.
- **Holding the seed's `scan` in committed state until the activation.** A new field in the control state, read by
  every member, for what one deploy tool's request does.
- **Granting scans at every connection's hello on a cluster and refusing each page below the version.** A connection
  of a member that cannot read the frames would be told it may send them.

## Limitations

- **A cluster still answers no page.** Past the version a page is refused by name until
  [F152](../future-work/scans/whats-left-todo.md#finishing-m25).
- **A seeded grant of `scan` on a cluster bootstrapped by hand is granted again only by its operator**, warned of once
  by name at the bootstrap.
- **A client retires at most sixteen connections a page's ask**, past a scan pool of the default eight; a pool set
  larger may need a second scan to find a fresh one.

## Invariants to uphold

- **No committed grant names `scan` before the scans' wire version is activated**: the grant path, the apply and the
  bootstrap's seed each hold it.
- **A connection's grant of scans is judged once, at its accept**, and read from that one answer by every part of it.
- **A cluster node grants scans only from its activated version**, never from its own build alone.
- **A client never retires a connection of the shared pool**, on which other queries' answers may be owed.

## Performance

Nothing on a query's path: a connection's accept reads its shard's map once more, and a grant's proposal and apply
compare one byte. A cluster node reads its links' speeds once at its start, as a standalone node did.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `scan_is_grantable_only_after_activation` (`cluster_fixture.rs`) | A cluster commits `scan` below its wire version, or a grant naming it beside `read` there commits the rest ([Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md)); `all` is not committed as reading and writing below it, nor as itself past it, or `scan` is never committed after it |
| `a_scan_grant_is_refused_at_apply_below_its_wire_version` (`shoal-core`'s `control::types`) | A replica applies a grant naming `scan` below the version |
| `a_bootstraps_seeded_grants_hold_no_scan_before_activation` (`cluster_fixture.rs`) | A bootstrap commits a seeded `scan` below the version ([Resolved #404](../appendix/resolved/seeded-scan-grants.md)) |
| `scan_held_out_of_a_catalog_names_every_grant_it_changed` (`shoal-proto`'s `shared::grants`) | The seed loses a privilege other than `scan`, or the deploy tool is not told what to grant again |

## Related

- [F140](scan-frames.md), the `scan` privilege and `all`, and [W10](../future-work/scans/api.md#grants), its design.
- [F48](rolling-compatibility.md), the wire versions and their activation.
- [F147](scan-link-pace.md), the link's share every node now paces a scan's answers to.
- [Resolved #404](../appendix/resolved/seeded-scan-grants.md), the bootstrap's seed.
