# 409. A cluster scan's tablet refused by name was asked again without end, and one put back with no copy left was stranded

## Symptom

Three ways a client's scan of a cluster ([F153](../../features/cluster-scan-driver.md)) asked for a tablet again and
again and never ended:

- **A tablet refused `StaleTopology`**, a node behind the client's map for it, rested and was then dealt again with
  every copy counted free, so at the scan's tail to the same node, about once a second, for ever: no patience held it.
- **A tablet asked alone that its node refused `HostedElsewhere` again** was asked of that node alone at once again,
  with no wait and no patience, a tight loop against a node that kept answering so.
- **A page of refusals counted as progress**, so the scan's own patience never ended a scan whose every page was
  refused.

And a page's tablets put back once the map had left one of them no copy, every member down, were put in a lane no
stream could take from, not rested, so the scan ended *has tablets left that no stream of it can ask* once nothing else
was in flight, or, with item 408, spun.

## Cause

`ClusterState::refused` (`shoal-client/src/client/scans/cluster.rs`) rested a stale tablet directly, and `rest`
forgets which copies refused, so the next deal chose among them all; a tablet's patience was read only where no copy
could be asked. Its `HostedElsewhere` arm put the tablet back in the same member's lane whatever came before.
`Scan::settle_cluster` counted a refusal as moving the scan on. `put_back` built the tablet's lane entry from the map as
it stood and pushed it to the asking member's lane without asking whether that member still held a copy.

## Evidence

Found by a fresh reader's review of F153 (2026-11-15), by reading. **Reproduced** by three tests on the tree before the
fix (`shoal-client`'s `scans::cluster`):

```text
thread 'client::scans::cluster::tests::a_tablet_its_nodes_keep_refusing_ends_the_scan_by_its_patience' (3394197) panicked at shoal-client/src/client/scans/cluster/tests.rs:674:9:
a tablet refused for twenty seconds never ended its scan: None
thread 'client::scans::cluster::tests::a_tablet_hosted_elsewhere_twice_is_asked_of_another_copy' (3394195) panicked at shoal-client/src/client/scans/cluster/tests.rs:704:5:
assertion `left != right` failed: a node refusing a tablet alone was asked for it again
thread 'client::scans::cluster::tests::a_tablet_put_back_with_no_copy_left_rests' (3394198) panicked at shoal-client/src/client/scans/cluster/tests.rs:726:5:
a tablet with no copy left was put in a lane
```

## The fix

- **Every refusal of a tablet is held to the scan's patience**, counted from its first refusal since it was last
  answered, and past it ends the scan by that refusal's code.
- **A tablet refused `StaleTopology` is asked of another copy**, as any refusal is, and rests only once every copy has
  refused it; a newer map still deals a resting tablet again at once.
- **A tablet another executor hosts is asked of its node alone once**; refused so alone, it is asked of another copy.
- **A refusal is no progress**: a page that finished nothing and moved no cursor holds its stream off and counts against
  the scan's patience, its refusals sent where they go.
- **A tablet put back whose member the map no longer lets be asked for it is dealt again**, to another copy or to rest.

## Alternatives rejected

- **A stale tablet waiting for a newer map alone**, as F153 first had it. A node behind the client's map never brings
  one; another copy is a page away.
- **A refusal counted as progress up to a limit.** The tablet's patience is the limit already, and a refusal moves no
  row of the scan.

## Invariants to uphold

- **No tablet is refused for longer than the scan's patience without the scan ending by name.**
- **Every tablet in a lane has a copy on that lane's member**, so some stream may always take it.
- **A refusal moves the scan on no further.**

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_tablet_its_nodes_keep_refusing_ends_the_scan_by_its_patience` (`scans::cluster`) | A tablet refused stale again and again is asked for ever |
| `a_tablet_hosted_elsewhere_twice_is_asked_of_another_copy` (`scans::cluster`) | A node refusing a tablet asked alone is asked for it alone again at once |
| `a_tablet_put_back_with_no_copy_left_rests` (`scans::cluster`) | A tablet with no copy left is stranded in a lane |
| `a_stale_topology_asks_another_copy_and_a_newer_map_deals_it_again` (`scans::cluster`, F153's stale row restated) | A stale tablet waits for a map while another copy could be asked |

## Related

- [F153](../../features/cluster-scan-driver.md), the driver over a cluster.
- [Resolved #408](cluster-scan-spin.md), [#410](cluster-scan-groups.md) and [#411](cluster-scan-facts-and-streams.md),
  found by the same review.
