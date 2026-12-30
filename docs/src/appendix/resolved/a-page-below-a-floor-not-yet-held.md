# 563. A page of a scan was judged below a floor its scan did not hold yet

## Symptom

`a_scan_never_reads_below_its_groups_floor` failed about two runs in five on an idle host with *BelowFloor { boundary: 61, floor: 121 }*, and
`a_scan_survives_a_rebalance` about one in eight. The scan had done nothing wrong, and a page really read below its floor would have been
lost among the false ones.

## Cause

[The oracle](../../features/scan-oracle.md) takes a page's floor as the highest boundary of its group's pages the scan had before it asked. It
was given [`PageFacts::answered`](code:shoal-client/src/client/scans.rs::PageFacts) for when the scan had a page. Since
[Resolved #561](a-pages-answer-timed-when-read.md) that is when the answer came off its connection, where it had been when the scan took the
page in.

A scan raises its floors only as it takes a page in, and it asks its next pages before it takes in what came while nobody polled it. So an
answer could come, and another page be asked after it without its floor. The time between is microseconds for a reader that goes straight on,
and all of a reader's pause for one that stops.

## Evidence

**Reproduced**, on `jove` (2026-12-26), over three stub nodes whose every page is read at a higher boundary than the last, by a reader that
pauses after each page. Judged by `answered`, on the tree before the fix:

```text
thread 'a_page_carries_the_floors_its_scan_had_taken_in' (2439617) panicked at shoalctl/tests/route.rs:452:13:
assertion `left == right` failed: a page of group 3bf87205fcacccc3 was asked at another floor than its scan had taken in
  left: Some(8)
 right: Some(10)
```

The page carried floor 8, and an answer read at 10 had come. Judged by when each page was taken in, every page of the same scan carries exactly
the floor it should.

In the fixture, `a_scan_never_reads_below_its_groups_floor` had failed 10 runs of 25 at `820b1a7a`. In four histories kept from it the higher answer
came 43 to 125 microseconds before the page below it was asked, and in one of the rebalance's 106 ms, that test pausing between its pages. With the fix it passed 50 in a row, and
`a_scan_survives_a_rebalance`, whose cause was the same **by reading** alone, passed 30 in a row. That #561's commit is where the fixture's
failures began was not run.

## The fix

[`PageFacts`](code:shoal-client/src/client/scans.rs::PageFacts) has `settled` beside `answered`: when the scan took the page in, which is when its
boundaries became floors. The oracle's page ([`ScanPage`](code:shoal-model/src/scan.rs::ScanPage)) has `settled` in place of `answered`, and
judges a floor by it. What a scan asks, sends and drops is as it was.

## Alternatives rejected

- **Take in every page that has come before asking another.** It would make the oracle's old reading true, but it changes when every scan asks its
  pages, which wants the lab's before and after, for no fault in a scan. When a page is sent is
  [O256](../optimizations.md#o256-a-page-a-scan-asks-ahead-is-not-sent-while-its-reader-is-paused)'s.
- **Make `answered` when the page was taken in again.** That is #561, and a page's rate would hold its reader's pause.
- **Give the oracle the floors a page carried.** It would then take the scan's word for the floors it is there to check.

## Invariants to uphold

- **What judges a scan's floors goes by `settled`, and what times a page by `sent` and `answered`.**
- **`settled` is read before the page's floors are raised, under the one borrow of the scan that raises them**, so no page is asked between the
  two.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_page_carries_the_floors_its_scan_had_taken_in` (`shoalctl/tests/route.rs`) | A page's facts say it was asked after an answer whose floor it does not carry. It fails too if no answer came that way, so it cannot pass without the race |
| `scan_oracle_judges_a_floor_by_when_its_page_was_taken_in` (`shoal-model/src/scan.rs`) | A page asked before a higher one was taken in is refused, or one asked after it is accepted |
| `a_scan_never_reads_below_its_groups_floor` (`shoal/tests/cluster_fixture.rs`) | It fails about two runs in five |
| `a_scan_survives_a_rebalance` (`shoal/tests/cluster_fixture.rs`) | It fails about one run in eight |

## Related

- [Resolved #561](a-pages-answer-timed-when-read.md), which made `answered` when the answer came.
- [Resolved #411](cluster-scan-facts-and-streams.md), which made `asked` when a page's floors were held.
- [F122](../../features/scan-oracle.md), the oracle, and [F153](../../features/cluster-scan-driver.md), the scan it judges.
