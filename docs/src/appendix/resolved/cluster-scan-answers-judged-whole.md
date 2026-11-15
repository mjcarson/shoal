# 415. A cluster's scan judged only the groups an answer named, and ended for one member's build

## Symptom

- **A page that asked no groups**, every tablet's group learned, **was taken whole whatever groups its answer named**: a
  node that read a group below the floor the page carried and left that group out of its answer had the page's rows
  handed out unjudged against the floor (P21).
- **One member on a build before the scans' wire version**, as one is part way through a rolling upgrade, refused a page
  `WireVersion`, which ended the whole scan though other copies could read its tablets.

## Cause

`ClusterState::judge` (`shoal-client/src/client/scans/cluster.rs`) looped over the answer's groups alone; and
`ClusterState::failed` routed a page's failure only by the codes a copy refuses for now, ending the scan on any other.

## Evidence

Found by M25's security review of the client half (2026-11-15), by reading. **Reproduced** by two tests on the driver's
state (`shoal-client`'s `scans::cluster`), on the tree before the fix:

```text
thread 'client::scans::cluster::tests::an_answer_leaving_out_a_group_it_read_is_dropped' (3522186) panicked at shoal-client/src/client/scans/cluster/tests.rs:937:5:
assertion `left == right` failed: an answer that named no group of a tablet it read was taken
  left: Take
 right: Dropped
thread 'client::scans::cluster::tests::a_member_on_an_older_wire_is_routed_around' (3522168) panicked at shoal-client/src/client/scans/cluster/tests.rs:961:10:
a member on an older wire ends no scan: Server { query_id: None, index: None, code: WireVersion, msg: "WireVersion" }
```

## The fix

- **A page that asked no groups names every group of the tablets it read, or it is dropped**, its tablets asked their
  groups again.
- **A member that answers `WireVersion` is routed around**, its tablets asked of another copy and the member asked nothing
  for a while, as one that answers nothing is; **a tablet every copy refuses so ends the scan by it at once**, since
  nothing will answer it, never at its patience.

## Alternatives rejected

- **`WireVersion` ending the scan at once**, as before. A rolling upgrade reaches members one at a time.

## Invariants to uphold

- **Every group a page read is judged against the floor held at its ask**, named or not.
- **A scan ends for a build only once every copy of a tablet is on one that cannot answer it.**

## Still open

A node that names a group's boundary falsely is believed, as for its rows ([Resolved #410](cluster-scan-groups.md)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_answer_leaving_out_a_group_it_read_is_dropped` (`scans::cluster`) | A page whose answer names no group of a tablet it read is taken |
| `a_member_on_an_older_wire_is_routed_around` (`scans::cluster`) | One member's build ends a scan other copies could read, or a scan no copy can answer goes on to its patience |

## Related

- [F153](../../features/cluster-scan-driver.md) and [#414](cluster-scan-held-to-its-cluster.md).
