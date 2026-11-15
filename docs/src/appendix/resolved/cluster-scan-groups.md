# 410. A cluster scan's groups: a tablet's group never learned again, an answer's groups trusted past its page, and a tablet asked alone past its group's barrier

## Symptom

Three defects of how a client's scan of a cluster ([F153](../../features/cluster-scan-driver.md)) keeps its groups:

- **A tablet's group, once an answer named it, was never asked again**, so after a map that put the tablet in another
  group, as a member placed or taken out does, its pages carried their floors under the old group, which bound nothing
  in the new one, and were asked for no map that would name it; a page the new group's copy read below that group's
  floor was dropped and asked again at once, its next ask no better informed, and a session token's lineage was checked
  no more for it.
- **An answer could raise the floor of any group it named**, its page's or not: a node that named groups none of its
  page's tablets is in, up to 255 an answer, grew the scan's floors without bound and, under a high group id, could put
  a real group's floor out of the scan's token.
- **At `Quorum` a tablet asked alone**, another executor of its node hosting it, **took its group's barrier beside the
  page already taking it**, two barriers for one group.

## Cause

`ClusterState` (`shoal-client/src/client/scans/cluster.rs`) set a tablet's group from a map and cleared it nowhere;
`take` raised a floor for every group an answer named; and in `fill`'s fit the check for a tablet asked alone returned
before the check of its group's barrier.

## Evidence

Found by a fresh reader's review of F153 (2026-11-15), by reading. **Reproduced** by three tests on the tree before the
fix (`shoal-client`'s `scans::cluster`):

```text
thread 'client::scans::cluster::tests::a_tablets_group_is_learned_again_once_it_moves' (3394586) panicked at shoal-client/src/client/scans/cluster/tests.rs:770:5:
a tablet in another group was not asked its group
thread 'client::scans::cluster::tests::an_answer_raises_only_its_pages_groups_floors' (3394202) panicked at shoal-client/src/client/scans/cluster/tests.rs:803:5:
an answer raised the floor of a group its page did not read: [ScanFloor { group: 2989, boundary: 18446744073709551615 }, ScanFloor { group: 4386447733373751119, boundary: 10 }]
thread 'client::scans::cluster::tests::a_tablet_asked_alone_takes_no_second_barrier_of_its_group' (3394194) panicked at shoal-client/src/client/scans/cluster/tests.rs:845:9:
2 pages in flight took one group's barrier
```

The first test's own setup found that a move keeps its group's id, which is named by its rule's members: a tablet changes
group only when the placement does.

## The fix

- **A tablet's group is asked again** once a newer map gives it another group than the map it was learned under, once its
  node refuses it `StaleTopology`, and once a page of it is dropped; a dropped page's stream is held off before it asks
  the copy behind again.
- **An answer raises only the floors of its page's groups**: those its tablets are known or guessed to be in, the map it
  carried learned first. A caller's token's floor joins only for those too.
- **A tablet asked alone waits for its group's barrier** as every other does, the gate read before the lone tablet's.

## Alternatives rejected

- **A map asked on every page.** It costs every answer a byte a tablet to learn what changes only with the placement.
- **A floor for every group an answer names, capped.** A cap still lets a node displace real floors; a page's own
  groups are the only ones it read.

## Invariants to uphold

- **A floor is raised only for a group the page's tablets are in, as the scan knows or guesses it.**
- **A tablet's learned group is forgotten whenever the map, a stale refusal or a drop says it may be wrong.**
- **At `Quorum`, one page in flight takes a group's barrier**, a lone tablet's page included.

## Still open

A node is trusted for the boundaries it names for its page's groups, as for the rows it hands out: one that names a
group's boundary far past every copy's makes them refuse it, and the scan ends by patience.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_tablets_group_is_learned_again_once_it_moves` (`scans::cluster`) | A tablet in another group, or of a dropped page, is never asked its group |
| `an_answer_raises_only_its_pages_groups_floors` (`scans::cluster`) | An answer raises the floor of a group its page did not read |
| `a_tablet_asked_alone_takes_no_second_barrier_of_its_group` (`scans::cluster`) | A lone tablet's page takes a group's barrier beside another |

## Related

- [F153](../../features/cluster-scan-driver.md), the driver over a cluster.
- [Resolved #408](cluster-scan-spin.md), [#409](cluster-scan-refusals-end.md) and [#411](cluster-scan-facts-and-streams.md),
  found by the same review.
