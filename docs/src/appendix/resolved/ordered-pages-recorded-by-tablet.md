# 451. The bench recorded a client's pages with a time of nothing, and an ordered page under its first member

## Symptom

M27's exit's captures said every ordered page took 0.001 ms to hold, read, queue and pace, at every quantile, and
that europa answered all of them, in all twenty captures. Neither was a figure. The bench's ordered kind
([F168](../../features/bench-ordered-scans.md)) reads a placement value through a client's ordered scan
([F167](../../features/client-ordered-scan.md)), and the member shares and page times of its arms are what
[X38](../../future-work/scans/copies-two-ways.md)'s report and M27's exit read.

The times were wrong wider than the ordered kind. Every page a client's scan answered through the bench, F154's
scans through client pages and F161's listings, was given the same 0.001 ms of each. M25's exit's reports printed
`page held p99 ms 0.001 [0.001, 0.001] (n 8)` for every scan through client pages, which its record already called
no figure. F154's page said the capture's histograms of them "stay empty", which was not so.

## Cause

Two things, one in the window and one in the ordered arm.

**A page's times were recorded whether its answer carried them or not.** `ScanWindow::page` recorded each page's
hold, read, queue and pace at `max(1)`, the histograms' least. An admin walk's answer carries all four. A client's
scan answer carries none of them (its head has `on_shard_us` alone), so the bench built a client page's figures
from `PageFigures::default()`, and its zeros were recorded as 1 µs each, which a summary reads as 0.001 ms.

**An ordered arm recorded its takes as pages.** The arm takes 256 entries or rows at a time from the scan, and
recorded each take as one page under `ScanDriver::alone()`, the driver's first member, since a take has no one
member. A client's ordered scan is a scan of each tablet the value spreads over, merged by encoding. Each tablet's
scan had its pages' facts (`Scan::next_page_with_facts`: the node asked, when, the tablets read), but the merge read
it a row at a time through `Scan::next`, and the ordered stream handed out no fact of any page. So no page's member
reached the bench, and a cluster's capture named its first member for all of them.

## Evidence

**Reproduced before the fix** by two tests on the tree at `c5388771`, each against a cluster of one node in
process.

`a_clusters_ordered_scan_is_recorded_by_its_tablets_pages` (new) gives the driver two members. The first is a node
that answers nothing, and the second is the node itself, which leads every group:

```text
thread 'a_clusters_ordered_scan_is_recorded_by_its_tablets_pages' panicked at examples/bench_dataset/tests/stats.rs:463:9:
assertion `left == right` failed: rows false: a page was recorded under a member that did not answer it
  left: ["first"]
 right: ["one"]
```

`a_clusters_scan_is_read_through_client_pages` (F154's test, given item 451's assertion) scans a table of 1,000 rows
through client pages:

```text
thread 'a_clusters_scan_is_read_through_client_pages' panicked at examples/bench_dataset/tests/stats.rs:361:5:
assertion `left == right` failed: a client's page recorded a time it never measured: ScanSummary { pages: 64, ...
held: LatencySummary { count: 64, mean_ms: 0.001, p50_ms: 0.001, p90_ms: 0.001, p99_ms: 0.001, p999_ms: 0.001, max_ms: 0.001 }, ...
  left: [64, 64, 64, 64]
 right: [0, 0, 0, 0]
```

Each of its 64 pages was given a hold, a read, a queue and a pace of 1 µs.

## The fix

**A page records a time only where its answer carries one.** `PageFigures::times` is a `PageTimes`, and `None` for a
client's page. An admin walk's page fills it from its answer (`figures_of`). `ScanWindow::page` counts every page and
records its four times only when it has them. So a member that answered only client pages has histograms of nothing,
which a summary writes as a count of 0. A run's line prints a hold only where some page was timed. `m23-report.py`
prints none for an arm whose pages were not timed (`timed`), where it printed 0.001.

**The ordered stream keeps each tablet page's facts once asked.**
- `OrderedStream::keep_page_facts` turns keeping on, and `take_page_facts` hands out what was kept since the last
  take. Each is an `OrderedPageFacts`: one tablet's page's `PageFacts`, the entries or rows it handed out, and the
  bytes its body held.
- Each tablet's scan is now read a whole page at a time (`TabletStream::fill`, through `next_page_with_facts`), and
  the rest of the page is held behind the tablet's head. A tablet whose rest is held is unfinished in a checkpoint
  (`TabletStream::finished`).
- A fill keeps its pages' facts in its own tablet, since the tablets fill at once. The merge then moves them to the
  stream only if keeping is on, and clears them otherwise.

**The ordered arm records its tablets' pages** (`order_value_client`).
- It keeps facts from its scan's start. After each take, each page its tablets read is recorded under the member
  that answered it, by its node, and counted as a leading copy's where that member led most of the tablets it read.
  Its rows are counted as partitions, and it has no time.
- F154's scan of rows records its pages the same way. The two share the rule (`PageNames`), and they count what a
  scan asked again and what its copies refused the same way (`count_asked_again`).
- Each take's wait is one of the arm's `scan` operations, as before. `ScanEnd::pages` counts the tablets' pages.

## Alternatives rejected

- **Carrying a page's hold, read, queue and pace in its scan answer.** This is the user's choice of 2026-11-23 taken
  whole, but the answer's head has two reserved bytes, and a reader refuses an answer that sets one. Four times need a
  head of another length, under a capability or a wire version, for a figure the node's own scan figures already keep
  a member. [F154](../../features/bench-client-scans.md#alternatives-rejected) rejected it for the same reason. What
  the user chose, a page's real facts, is what a client's answer carries: its member and the tablets it read, so
  whether it led.
- **No page figures and no member for an ordered arm**, its waits in its `scan` operations alone (the item's other
  direction). An ordered read has real pages, each from one member, and X38's report reads an arm's members' shares.
  The user chose real page facts.
- **A take recorded as a page under the member that answered most of its entries.** A take merges parts of several
  tablets' pages, from as many members, so it is no page, and its member would be a guess.
- **The facts always kept.** A caller that never takes them, such as SHQL's text and shoalctl's paging, would hold one
  for every page for the whole scan.
- **A page with no time recorded as 0.** The histograms' least is 1 µs, and nothing was measured. A count of zero is
  what a summary already writes for "none".

## Invariants to uphold

- **A page's times are recorded only where its answer carries them** (`PageFigures::times`). Never give a page a
  time it did not report, and never build a walk's figures without them.
- **A client's page is recorded under the member its facts name.** It falls back to the driver's first member's name
  only for a page asked of the client's endpoints, a node alone.
- **An ordered arm's pages are its tablets' pages**, each recorded once, after the take it was read for. A take is an
  operation and never a page.
- **An ordered stream keeps its pages' facts only once asked, and only until they are taken.** A fill keeps them in
  its own tablet, since the tablets fill at once.
- **A tablet with any entry still held, its head or its page's rest, is unfinished** in a checkpoint, so a scan
  resumed from it reads what was not handed out.

## Still open

- **A client's page still says no time.** A page's hold and read on its node are read from that node's scan figures,
  which every capture keeps a member.
- **Captures taken before the fix give every client page a time of 1 µs.** These include M25's, M26's and M27's
  exits'. A report reading them sees a count, and `m23-report.py` prints those as it did. No figure of them is quoted
  as a measurement.
- **A client's page counts no resident or archived partition**, and no tablet taken from another member's lane
  ([F154's limitations](../../features/bench-client-scans.md#limitations)).
- ~~**A node counts no step of an ordered page of entries**
  ([item 450](ordered-index-steps-counted.md)), so
  the node's figures do not hold those pages' times either.~~ Since [Resolved #450](ordered-index-steps-counted.md)
  a node counts an ordered page of entries among its scan class's pages and each hold of its core by a step of its
  index among its steps.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_clusters_ordered_scan_is_recorded_by_its_tablets_pages` (`bench-dataset`'s `stats`) | A cluster's ordered read of entries or of whole rows records a page under the driver's first member, not as a leading copy's, with a time, other than every row once, or its takes not as operations |
| `a_clusters_scan_is_read_through_client_pages` (`bench-dataset`'s `stats`, item 451's assertion) | A scan through client pages gives a page a hold, a read, a queue or a pace |
| `a_page_with_no_times_is_given_none` (`shoal-loadgen`'s `window`) | A page with no times records any, a walk's beside it is not recorded, or a run's line prints a hold for untimed pages |
| `an_ordered_scan_keeps_each_tablets_pages_facts_once_asked` (`shoal`'s `ordered_scans`) | An ordered stream keeps no page's facts once asked or keeps them unasked, a page's facts name another tablet, or its pages miss an entry or a byte its scans counted |

## Related

- [F168](../../features/bench-ordered-scans.md), the bench's ordered kind, and [F167](../../features/client-ordered-scan.md),
  the scan it reads.
- [F154](../../features/bench-client-scans.md), the bench's scans through client pages, whose member rule the
  ordered arm now shares.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it, and
  [M25's exit](../../future-work/scans/m25-exit.md#limitations), whose reports printed the time of nothing.
- [Item 450](ordered-index-steps-counted.md), an
  ordered page of entries counted on no node, since resolved.
