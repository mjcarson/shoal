# 484. An order index's figures never counted the pages its ranges read

## Symptom

An order index's figures declare the pages its ranges read from a device and the ones they found cached
(`OrderFigures::page_reads` and `page_hits`), and [F162's page](../../features/order-index-storage.md#what-it-does)
says `figures()` counts its page reads. They stayed at zero whatever an index read: nothing outside a range's own
`RangeRead` counted a page, and a node's `OrderStats` carried neither. So what an index's runs cost a read showed only
as a scan's device bytes (`ScanAnswer::from_archives`), never on the index, and no harness could tell an index page
read from the device from one found cached.

## Cause

`OrderIndex::page` (`shoal-core/src/server/tables/storage/fs/order_index/mod.rs`) counted each page it read or found
cached into the `RangeRead` it was handed, and into nothing else. The figures' two fields were declared beside the
others when [F162](../../features/order-index-storage.md) was built and never incremented, and `OrderIndex::stats`
left them out of `OrderStats`.

## Evidence

**Reproduced** on the tree before the fix by the test below, written first: two runs of a sensor's 2,000 days and
the same range read twice, its first read from the device and its second cached.

```text
thread 'server::tables::storage::fs::order_index::tests::an_indexs_range_reads_are_counted_in_its_figures' (1139728) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:559:9:
assertion `left == right` failed: the index's figures against its ranges'
  left: (0, 0)
 right: (6, 6)
```

Found by reading the order index for
[O193](../optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), whose harness reads what a
covering page costs an index of many runs.

## The fix

- `OrderIndex::page` counts each page into the index's figures beside its range's: a page found cached into
  `page_hits`, a page read from the device into `page_reads`.
- `OrderStats` carries them, and `runs_max` beside them, the most runs one index has held at once. Each is
  `#[serde(default)]`: the stats are JSON, so a node of a build before this answers zeros for all three. A node's
  fold sums the pages and takes the largest `runs_max`.

## Alternatives rejected

- **Counting at a range's end from its `RangeRead`.** A range that fails part way, a page given up by its waiter
  among them, would then count none of the pages it did read.

## Invariants to uphold

- **Every page `OrderIndex::page` hands out is counted once on the index**, as a read or as a hit, as it is on its
  range.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_indexs_range_reads_are_counted_in_its_figures` (`order_index/tests.rs`) | Two ranges that read 6 pages from the device and found 6 cached leave the index's figures at `(0, 0)` |

## Related

- [F162](../../features/order-index-storage.md), the index whose figures these are.
- [O193](../optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), whose harness
  (`shoal/tests/order_runs.rs`) reads them.
- [Resolved #449](scan-cost-taught-by-device-bytes.md), which charges an ordered page's index reads to its device.
