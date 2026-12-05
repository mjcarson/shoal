# 476. A client's scan handed out whole, or refused, a large partition under an overlay

## Symptom

A client's scan of a sorted table goes wrong at a partition archived past a page that has any rows written over it
since its last merge. Those rows lie resident over the archive, an overlay, until a merge folds them in and the loop
evicts the partition. The scan's page meets the partition in one of two ways:

- **Handed out in one page.** The whole partition goes out, far past the page's bytes. In pages of 128 KiB, a
  partition of 600 KiB with ten rows written past its end went out in one page of 647,160 bytes. It was never cut.
- **Refused for its size.** The scan is refused `ResponseTooLarge` once the archive passes half the node's scan
  budget, and so is every ask after it, until the overlay is merged and evicted. On a node with a scan budget of
  1 MiB, the same partition with four rows over it was refused needing 1,281,568 bytes.

[F142](../../features/split-partitions.md) says no partition is refused for its size.

## Cause

F142's page judges each partition before it reads it (`PendingWalk::judge`, `shoal-core/src/server/tables/walk.rs`;
`page_fit` since [O189](../optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)),
by what is known of it: an archived partition by its records' bytes, a resident one by its table's count. **A
planned overlay was judged by its `estimate` alone**, the count of its resident rows, so a few rows over a large
archive looked like a small partition:

- **It fit the page**, so it was handed out whole (`Split::Whole`).
- **Its encode steps then read the whole archive** under the rows (`encode_in_steps`, `chain_now` and `read`) and
  folded both into one partition, past the page by the archive.
- **Past half the budget, the draw could not fit.** The draw for that read and the fold's copies,
  `cover_ahead(read_need, parts + archive)`, needed about twice the archive. That is past the whole budget, so it
  was refused at once.

A page that had covered a key ended short there, and the next page started at the partition and was refused it by
its key. Nothing would change until a merge took the overlay in and the loop evicted the partition. A node with
memory to spare might keep the partition for good.

## Evidence

**Established by reproducing it.** Two rows of `shoal/tests/scan_pages.rs`, run against the unfixed tree (the test
file of this change in a worktree at 0dc758a5):

```text
small overlay: 2 pages, 0 cut, largest 647160, read 761856 of 761856
thread 'a_partition_under_a_small_overlay_is_cut_by_its_archive' panicked at shoal/tests/scan_pages.rs:1125:5:
600 KiB under an overlay in pages of 128 KiB was cut 0 times

thread 'a_partition_under_an_overlay_past_half_the_budget_is_served' panicked at shoal/tests/scan_pages.rs:256:14:
the page was read: WalkRefusal { code: ResponseTooLarge, msg: "partition 8f629f62287371ff needs a scan's page to
hold 1281568 bytes, past the whole scan budget of 1048576; raise resources.scan_memory", applied: None, shed: Some(Budget) }
```

A first run of the second row shed `Shedding` instead. That run's helper scanned the table in default pages of a
mebibyte before any overlay was written, and that scan found no room in a 1 MiB budget. The row and
`until_archived` scan in pages of 128 KiB since, so the refusal above is the overlay's.

## The fix

**A planned overlay is judged by its rows and its archive together**: `estimate` plus `chain_bytes` of the view's
chain, which is what its page reads and hands out. A large archive under a few rows is then too large for any page
and handed out part way, or ends a page that covered a key before it, as every partition that does not fit does.

Handed out part way, it takes [O172](../optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page)'s
path (`split_overlaid`): a window of its archive's records with the overlay's rows within it, never the whole
archive. The two are one change. Judged by its archive alone, the partition would have reached the old split path,
which still read the whole archive every page.

## Alternatives rejected

- **Count the overlay's archive into the planned capture's `estimate`** on the loop. The plan copies nothing and
  looks up no archive. The view's chain is at hand where the page judges, and it is the archive the page reads.
- **Judge the overlay by its archive alone.** Its own rows count too. An overlay of new rows past an archive that
  fits would hand both out past the page.

## Invariants to uphold

- **A partition is judged by everything its page will read and hand out of it**: an archived one by its records,
  a resident one by its rows, and an overlay by both. A capture's own count is only what lies in memory.
- **A partition too large for any page is handed out part way, never refused for its size**, whatever lies over
  it.

## Still open

- A partition **taken whole** under an overlay, one that fits its page, still reads its archive whole, as it should.
  Its page's `from_archives` does not count that read: the fold's archive read is not a read the page counts.
  A split one's window is counted since O172.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_partition_under_a_small_overlay_is_cut_by_its_archive` (`shoal/tests/scan_pages.rs`) | A partition of 600 KiB with ten rows over it goes out in one page of 647,160 bytes, never cut |
| `a_partition_under_an_overlay_past_half_the_budget_is_served` (same) | The same with four rows over it, on a 1 MiB scan budget, is refused `ResponseTooLarge` needing 1,281,568 bytes |

## Related

- [F142](../../features/split-partitions.md), whose judgement this is.
- [O172](../optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page),
  the window an overlaid partition is handed out by, built with it.
- [Item 370](scan-partition-past-its-budget.md), a partition past the whole budget refused by name, and
  [O163](../optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused),
  an overlay past the budget refused before its archive is read, which a driver's walk of one tablet still does.
