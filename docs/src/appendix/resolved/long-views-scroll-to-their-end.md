# 480. shoalctl's view past 65,535 lines scrolled back and never reached its end

## Symptom

A shoalctl tab whose results run past 65,535 lines cannot be read to its end. Each scan row is two lines, its own and
the separator under it, so a scan's view passes that at about 32,766 rows. A large `SELECT` passes it too.

- **A scan's view jumps back.** A reader at the end of 60,000 lines whose next page took the view to 70,000 moved back
  to line 4,444 at the next key down, not on to the new rows.
- **Its next page is asked for in the wrong place.** The view takes line 4,444 as its end, so it asks the scan for
  another page each time the reader moves down there, while the rows it already has go unseen.
- **Lines past 65,535 can never be drawn,** wherever the view is scrolled.

## Cause

Two parts of the tab counted its lines in 16 bits (`shoalctl/src/components/tab.rs`, `TabState::scroll`, and
`components/tab/content.rs`, `TabContent::render`):

- **The scroll's bound wrapped.** `scroll` counted the content's lines as `lines().count() as u16`. At 70,000 lines that
  is 4,464, so the furthest the view could scroll was 4,464 less the pane's height. The view was clamped back there, and
  being at that bound is what asks a running scan for its next page.
- **The renderer could not reach further.** `render` handed the whole content to a ratatui `Paragraph` and scrolled it
  by `Paragraph::scroll`, whose offsets are a `(u16, u16)`. So `Tab::scroll_y` was a `u16`, and no line past 65,535
  could be the first drawn.

## Evidence

**Reproduced** on the tree before the fix (3504e64e), by the test below, written first:

```text
thread 'a_view_past_65535_lines_scrolls_to_its_end' panicked at shoalctl/tests/scan_view.rs:107:9:
the view moved back from line 59980 to line 4444 of 70000
```

Found by reading shoalctl's scan view for
[O177](../optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)
(2026-12-03), and fixed beside it, as decided with the user. The run is in
`../shoal-benchmarks/shoal-spike-scan/results/o177/reproduced-before-o177.txt`.

## The fix

- **A tab's offset is a `usize`.** `Tab::scroll_y` counts lines in a `usize`, and `scroll` counts the content's lines
  and bounds the offset with no cast. A line wider than 16 bits counts as `u16::MAX` wide for the horizontal offset,
  which stays a `u16`.
- **The pane draws only the lines it shows.** `render` takes the content's lines from the offset, as many as fit inside
  its border, and hands those alone to the `Paragraph`, scrolled only sideways. Any line can then be the first drawn,
  and a frame no longer lays out every line of the content to draw a screen of them.
- **A scan's view stays far under the old limit anyway.** Since O177 it keeps its latest 10,000 rows
  (`SCAN_VIEW_ROWS`), about 20,000 lines, so a scan's tab never comes near 65,535 lines. The two fixes are
  independent: a `SELECT`'s answer is not capped, and it scrolls to its end by the first.
- **Since 2026-12-22 rows are no longer lines.** An answer's rows are
  [a grid of cells](../../operations/shoalctl.md#the-grid), which names each by its number in a `u64` and draws the
  window its cursor is in. The two parts above are now of a tab's text alone, such as a cluster tab's.

## Alternatives rejected

- **Saturating the count at `u16::MAX`.** The view would no longer jump back, but every line past 65,535 would still be
  out of reach.
- **The scan view's cap alone.** It ends the defect for scans and leaves a large `SELECT` where it was.

## Invariants to uphold

- **Nothing in a tab's vertical scroll is counted in 16 bits.** A line count, an offset or a bound in a `u16` brings
  the wrap back.
- **The pane hands ratatui only the lines it shows,** and never scrolls a `Paragraph` vertically. Ratatui's offset is
  16 bits.

## Still open

- ~~`scroll` still counts every line of the content, and measures each one's width, at every key, which is linear in the
  content. A scan's view is bounded by its cap; a `SELECT`'s answer is as long as it is.~~ A grid's scroll counts no
  rows. Text's still counts its lines at every key, and it is a cluster's frames or a message, never an answer's rows.
- A line of text wider than 65,535 columns cannot be scrolled to its end sideways.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_view_past_65535_lines_scrolls_to_its_end` (`shoalctl/tests/scan_view.rs`) | At the end of 60,000 lines, a page that takes the view to 70,000 sends it back to line 4,444 at the next key down, asking a page there. Since 2026-12-22 its 70,000 are a grid's rows, and text of 70,000 lines is scrolled to its last beside them |

## Related

- [O177](../optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page),
  whose scan view keeps its rows to a cap and draws each once, and whose reading found this.
- [F146](../../features/shql-scan.md), the scan shoalctl shows a page at a time.
