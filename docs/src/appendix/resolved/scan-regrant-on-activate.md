# 419. A bootstrap's grants of `scan` were lost for good when its activation failed

## Symptom

`shoaladm`'s bootstrap commits an inventory's grants without `scan` and grants it again once it has activated the scans'
wire version ([Resolved #404](seeded-scan-grants.md)). It records the cluster initialized before either: an activation or
a grant that failed, as sixty seconds without an election makes one, left the inventory's `scan` grants missing, and
nothing made them later, `bootstrap` refusing a cluster already initialized and `upgrade --activate` granting nothing.

## Cause

The re-grant (`Deployment::grant_seeded_scans`, `shoaladm/src/deploy/ops.rs`) ran from the bootstrap alone.

## Evidence

Found by M25's security review of the node half (2026-11-15), **established by reading the source**. It fails closed: no
privilege is gained.

## The fix

**`upgrade --activate` makes the inventory's `scan` grants whole once the scans' wire version is active**, ~~after its
activation or whether or not there was one to make~~ for every wire crossed since they were last made, so a bootstrap
whose activation or grants failed part way is mended by it, and a cluster bootstrapped below 18 is granted at its
activation. ~~A grant of what is held changes nothing.~~ Making them on every activation undid a revoke made since, so
since [Resolved #530](seeded-grants-on-crossing.md) the cluster record keeps the wire they were last made at.

## Alternatives rejected

- **The cluster recorded initialized after the grants.** A bootstrap run again would initialize a cluster already
  initialized.

## Invariants to uphold

- **Every path that activates the scans' wire version grants the inventory's `scan` grants after it**, where they are
  owed (Resolved #530).

## Still open

Nothing.

## Tests

None of its own: a failed activation needs a cluster of hosts. The bootstrap's own grant is #404's row.

## Related

- [Resolved #404](seeded-scan-grants.md), the seeded grants held out.
- [Resolved #530](seeded-grants-on-crossing.md), which grants them only where they are owed.
