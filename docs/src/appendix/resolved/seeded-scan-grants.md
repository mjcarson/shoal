# 404. A bootstrap's seeded grants committed `scan` before the scans' wire version was activated

## Symptom

A cluster bootstrapped from a node whose `auth` section granted `scan`, `[read, scan]` on a table or `scan` on a bucket,
committed the name in its first state, below every activation. A member built before scans refuses a privilege's name
it does not know, so one joining such a cluster, or a voter of one, could not read the policy it was sent.

## Cause

A cluster commits no `scan` before its scans' wire version is activated ([F140](../../features/scan-frames.md)): the
control leader takes it out of every grant and revoke before proposing one. The grants a bootstrap seeds were never
proposed that way. The bootstrapping node built its policy with `BootstrapPolicy::with_grants(conf.auth.grants.clone())`
(`shoal-core/src/server/control/plane.rs`) and committed it whole in `ControlCommand::Bootstrap`. A seeded `all` was
unaffected: it is written `all`, which every build reads.

## Evidence

Filed by reading the source while [M25](../../future-work/scans/milestones.md#m25-scans-across-a-cluster) was planned
(2026-11-15). **Reproduced** by `a_bootstraps_seeded_grants_hold_no_scan_before_activation` (`cluster_fixture.rs`),
which bootstraps a node granting bob read and scan on `Note` and every privilege on `Row`, and carol scan alone on
`Note`, and reads the committed grants, on the tree with the seed as it was:

```text
thread 'a_bootstraps_seeded_grants_hold_no_scan_before_activation' (3310391) panicked at shoal/tests/cluster_fixture.rs:5665:5:
assertion `left == right` failed: {"bob":{"tables":{"Note":["read","scan"],"Row":["all"]}},"carol":{"tables":{"Note":["scan"]}}}
  left: Array [String("read"), String("scan")]
 right: Array [String("read")]
```

## The fix

The bootstrap's seed is held to what a grant is below the scans' wire version (`seeded_grants`): `scan` taken out of
every grant before the policy is committed, `all` committed as reading and writing, a grant of `scan` alone dropped,
and each grant changed warned of once by name (`Grants::held_out`, `shoal-proto/src/shared/grants.rs`, which returns
the catalog as committed and every grant it changed, whole). `shoaladm`'s bootstrap, once it has activated the newest
wire version, grants every grant of its inventory that named `scan` again as written (`grant_seeded_scans`), so a
deployment holds what it asked for ([F151](../../features/scan-wire-version.md)).

## Alternatives rejected

- **Refusing a bootstrap whose file names `scan`.** Every deployment that grants a scan would bootstrap without it and
  grant it by hand.
- **Keeping the held-out privileges in committed state until the activation merged them.** A new field every member
  reads for what one tool's request does, and an activation that grants privileges with no principal behind them.
- **Stripping the seed at apply.** The bootstrap is proposed by the one node that bootstraps, of the build that holds
  the fix; the apply of a grant judges `scan` again, which covers a proposer of another build.

## Invariants to uphold

- **No committed grant names `scan` before the scans' wire version is activated**, whichever path commits it: a grant,
  a revoke or a bootstrap's seed.
- **A held-out grant is named**, by a warning at the bootstrap, and given back whole by the deploy tool.

## Still open

A cluster bootstrapped by hand, not by `shoaladm`, has its seeded `scan` granted again only by its operator, told of
it by the warning. **The seed and a grant no longer match**: since
[Resolved #540](grants-refused-below-their-wire.md) a grant naming `scan` below its wire is refused whole, where the
seed still holds it out with a warning. That fix left the seed out of scope. ~~A `shoaladm` bootstrap whose activation failed loses them for good~~ since
[Resolved #419](scan-regrant-on-activate.md) `upgrade --activate` grants them again once the scans' wire is active.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_bootstraps_seeded_grants_hold_no_scan_before_activation` (`cluster_fixture.rs`) | The bootstrap commits a seeded `scan`, and a grant of `scan` alone, below the version |
| `scan_held_out_of_a_catalog_names_every_grant_it_changed` (`shoal-proto`'s `shared::grants`) | The seed loses a privilege other than `scan`, or the deploy tool is not told what to grant again |

## Related

- [F151](../../features/scan-wire-version.md), the scans' wire version and the grant path's rule.
- [F140](../../features/scan-frames.md), the `scan` privilege and why a cluster commits it only behind a version.
- [F77](../../features/authorization.md), how a bootstrap seeds a cluster's grants.
