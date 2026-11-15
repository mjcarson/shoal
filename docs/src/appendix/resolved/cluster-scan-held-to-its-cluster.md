# 414. A cluster's scan took a map of another cluster, and counted a member's copy as often as a frame named it

## Symptom

- **A client's scan of a cluster took any newer map its client was pushed**, whatever cluster it was of: a cluster made
  again on the same hosts and ports, as the lab makes them, or a seed that was another cluster's node, had the scan read
  another cluster's copies of a table of the same schema under this one's floors and hand out its rows, its checkpoint
  still naming the first.
- **A frame that named one member's copy of a set more than once** had the scan count it a copy each time, its lanes and
  its state growing with the frame rather than with the members.

## Cause

`ClusterState::refresh` (`shoal-client/src/client/scans/cluster.rs`) compared versions alone; the scan's cluster was
checked once, at its start ([F153](../../features/cluster-scan-driver.md)). `ClusterState::lane_tablet` took every
replica `RouteTable::copies` named.

## Evidence

Found by M25's security review of the client half (2026-11-15), by reading. **Reproduced** by two tests on the driver's
state (`shoal-client`'s `scans::cluster`), on the tree before the fix:

```text
test client::scans::cluster::tests::a_map_of_another_cluster_ends_the_scan_by_name ... FAILED
thread 'client::scans::cluster::tests::a_frame_naming_a_copy_twice_counts_it_once' (3522165) panicked at shoal-client/src/client/scans/cluster/tests.rs:910:5:
assertion `left == right` failed: a member's copy was counted twice: [Holder { member: 1, follows: false }, Holder { member: 1, follows: false }, Holder { member: 1, follows: false }, Holder { member: 2, follows: true }, Holder { member: 0, follows: true }]
```

## The fix

- **A newer map of another cluster ends the scan `WrongCluster` by name.**
- **A member holds one copy of a tablet**, however often a frame names it.

## Alternatives rejected

- **The map of another cluster ignored**, the scan going on with its old routes. Its client's connections reach the
  other cluster now; reading on would read it.

## Invariants to uphold

- **A scan reads one cluster's copies, the one its start found**, and ends by name when its client is pushed another's.
- **A tablet's copies are its members', one each.**

## Still open

A client's route table itself takes any newer frame whatever its cluster ([F74](../../features/client-routing.md)): a
get routed by it reads where the frame says. The scan now refuses to read on.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_map_of_another_cluster_ends_the_scan_by_name` (`scans::cluster`) | A scan reads on by another cluster's map |
| `a_frame_naming_a_copy_twice_counts_it_once` (`scans::cluster`) | A member's copy is dealt and held as often as a frame names it |

## Related

- [F153](../../features/cluster-scan-driver.md), the driver over a cluster, and [#415](cluster-scan-answers-judged-whole.md).
