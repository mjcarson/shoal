# 408. A cluster's scan spun its loop once a member had been suspended, or a stream's wait had passed unvisited

## Symptom

A client's scan of a cluster ([F153](../../features/cluster-scan-driver.md)) whose page to a member found no connection,
was not answered, or was refused `Unavailable` whole spun the core its scan was polled on for the rest of the scan:
two seconds after the member's suspension, every turn of the scan's loop woke at once, asked nothing new and woke at
once again, while its pages in flight ran. A stream held off after sheds and not looked at by an ask did the same once
its wait had passed. A scan whose tablets no stream could take spun for ever, instead of ending by name.

## Cause

A member's suspension (`ClusterState::suspend`, `shoal-client/src/client/scans/cluster.rs`) was never cleared, and a
stream's wait was cleared only for the streams an ask looked at; the scan's wake (`next_wake`) took the earliest of
them, so once one was past it was past for good, and `Scan::take_page` slept until it, which returned at once. The
check for a scan that could ask nothing, which needs nothing to wait for, never saw `None` again.

## Evidence

Found by a fresh reader's review of F153 (2026-11-15), by reading. **Reproduced** by
`a_scan_is_never_woken_at_a_time_already_past` (`shoal-client`'s `scans::cluster`): a page lost with its connection and
streams shed twice, then an ask five seconds later with no room for a page, on the tree before the fix:

```text
thread 'client::scans::cluster::tests::a_scan_is_never_woken_at_a_time_already_past' (3394190) panicked at shoal-client/src/client/scans/cluster/tests.rs:636:5:
the scan would be woken at Some(4.995995s), already past
```

## The fix

**What waited only until now waits no more**: every ask first clears each member's suspension and each stream's wait
that has passed, whatever it goes on to look at, so a scan is only ever woken by something still to come.

## Alternatives rejected

- **A wake that skips past instants.** It would leave the stale suspension and wait in place to be read wrongly
  elsewhere; clearing them makes the state say what it means.

## Invariants to uphold

- **Nothing a cluster's scan waits for is in the past once it has asked**: a suspension or a stream's wait is cleared
  the first ask after it ends.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_scan_is_never_woken_at_a_time_already_past` (`shoal-client`'s `scans::cluster`) | A passed suspension or stream wait wakes the scan at once for ever |

## Related

- [F153](../../features/cluster-scan-driver.md), the driver over a cluster.
- [Resolved #409](cluster-scan-refusals-end.md) to [#411](cluster-scan-facts-and-streams.md), found by the same review.
