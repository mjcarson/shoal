# 411. A cluster scan's page facts named the ask later than its floors were held, and its streams an executor were unbounded

## Symptom

- **A page's facts gave the instant its ask was first polled as when it was asked**, not when its floors were held. An
  older page's answer settled between them raised floors the page was not held to, and the facts showed the page asked
  after it: an oracle fed them, as M22's is, could find a page read below a floor it was never asked at.
- **A scan named any number of streams an executor** (`streams_per_shard`), and a scan of a cluster made that many a
  member's slot, each looked at on every ask: a thousand made six thousand streams on three nodes of two shards, though
  a connection holds eight pages.

## Cause

`Scan::launch_cluster` (`shoal-client/src/client/scans.rs`) timed a page inside its future, and `ClusterState::new`
(`scans/cluster.rs`) held `per_shard` to at least one and nothing more; the standalone path bounds its shares by its
tablets.

## Evidence

Found by a fresh reader's review of F153 (2026-11-15), by reading. **Reproduced** for the streams by
`a_pages_ask_is_timed_where_its_floors_are_held_and_its_streams_are_bounded` (`shoal-client`'s `scans::cluster`), whose
first assertion, of the ask's instant, could not be compiled before the fix gave an ask one:

```text
thread 'client::scans::cluster::tests::a_pages_ask_is_timed_where_its_floors_are_held_and_its_streams_are_bounded' (3394187) panicked at shoal-client/src/client/scans/cluster/tests.rs:862:5:
6000 streams
```

## The fix

- **A page is timed where its floors are held** (`ClusterAsk::asked`, set by the ask that holds them), and its facts
  carry that.
- **A scan makes at most eight streams an executor** (`MAX_STREAMS_PER_SHARD`, a connection's pages).

## Alternatives rejected

- **The page's floors snapshotted when its future is polled.** It would move the floors to the time instead of the time
  to the floors, and asks are made together on the scan's loop.

## Invariants to uphold

- **A page's facts name the instant its floors were held.**
- **No executor is given more of a scan's streams than a connection holds pages.**

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_pages_ask_is_timed_where_its_floors_are_held_and_its_streams_are_bounded` (`scans::cluster`) | A page's ask is timed apart from its floors, or a scan makes streams without bound |

## Related

- [F153](../../features/cluster-scan-driver.md), the driver over a cluster.
- [Resolved #408](cluster-scan-spin.md) to [#410](cluster-scan-groups.md), found by the same review.
