# 561. A page of a scan said it was answered when its reader came for it

## Symptom

[`PageFacts::answered`](code:shoal-client/src/client/scans.rs::PageFacts) is documented as when a page's whole answer was in. A page that came while its scan's reader was
busy or sat still said it was answered when the reader next asked for one. The time from `asked` to `answered` held the
reader's pause, so a page a node answered at once could say it took a second.

## Cause

A scan asks pages ahead of its reader, and what it asks makes progress only while the scan is polled. The connection's reader
delivered the answer to a channel as it came, and the time was taken where the scan settled the page, which waits for the next
call of `next` or `next_page`.

## Evidence

**Found by reading the source** while planning a rate for shoalctl's scans, then **reproduced** before the fix, over a stub node
that answers each page at once and a reader that pauses 400 ms after each:

```text
thread 'a_page_answered_during_a_pause_says_when_it_came' (383282) panicked at shoalctl/tests/scan_pages.rs:160:5:
a page says it took 1.204186407s, its reader's pause of 400ms in it
```

## The fix

The connection's reader takes the time as the last of the answer comes, and it travels with the answer
([`ClientMsg`](code:shoal-client/src/client/messages.rs::ClientMsg)'s `Scan`). It costs one read of the clock a page.

An ordered scan's `stats()` left out `rows_read`, `hosted_elsewhere`, `cut`, `streams` and `longest_frame`, which were always
zero there. It has them now, the last as the longest of any of its tablets' scans.

## Alternatives rejected

- **Timing the wait in each caller.** A page fetched ahead takes its caller no time at all, so a rate of those would be as
  wrong the other way.
- **Asking pages on a task of their own**, so that they settle with nobody polling. It would read ahead of a reader that may
  never come back, which a scan does not do by design.

## Invariants to uphold

- **`answered` is taken where the answer arrives**, never where the scan takes it in. What a scan judges by the time it settles a
  page (its patience, a stream's wait) keeps a clock read of its own, which is the page's `settled` ([Resolved #563](a-page-below-a-floor-not-yet-held.md)).

## Still open

~~Nothing.~~ On a cluster `asked` is when the page's floors were held, which can be several of its reader's pauses before the page is
sent, so `answered - asked` still held them there. Found the same day, by hand on three nodes. `asked` stays as it is, since an
oracle reads its floors by it ([Resolved #411](cluster-scan-facts-and-streams.md)), and [`PageFacts`](code:shoal-client/src/client/scans.rs::PageFacts)
has `sent` beside it, which a rate is made of. Moving `answered` had also moved what the oracle took for a floor, which failed two of its rows over
scans that were right; it reads `settled` since [Resolved #563](a-page-below-a-floor-not-yet-held.md). That the page waits to be sent at all is
[O256](../optimizations.md#o256-a-page-a-scan-asks-ahead-is-not-sent-while-its-reader-is-paused).

A capture taken by a reader that never pauses reads the same as before, to within what the scan took to be polled.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_page_answered_during_a_pause_says_when_it_came` (`shoalctl/tests/scan_pages.rs`) | A page answered at once says it took its reader's pause |

## Related

- [F153](../../features/cluster-scan-driver.md), which built a page's facts.
- [Item 384](scan-patience-counts-its-own-wait.md), the same pause counted against a scan's patience.
