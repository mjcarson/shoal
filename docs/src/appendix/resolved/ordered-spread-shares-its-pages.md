# 442. A spread placement value's ordered scan held a page's default a tablet, thousands of them at once

## Symptom

A placement value of a table declared `spread = N` lies in up to N tablets, and a client's ordered scan of it reads a
scan a tablet, merged ([F167](../../features/client-ordered-scan.md)). Every tablet's scan asked its pages at the
caller's size or the node's default, a mebibyte, and holds a page in flight and one ready: **a value spread over 4,096
tablets could hold eight gibibytes in its client**, and ask 4,096 pages of a mebibyte of its nodes at once.

## Cause

F167's plan had a byte budget shared over a spread's streams set each page's size; the step was built without it,
every tablet's scan taking the page knobs as a scan of one tablet does.

## Evidence

**Found by reading the source**, by M27's security review (2026-11-22): `OrderedBuilder::start` copied `self.page` into
every tablet's builder whatever the count of tablets.

## The fix

A page of entries asks its tablet's share of 16 MiB (`ORDERED_PAGES_BYTES`), between 16 KiB (`ORDERED_PAGE_FLOOR`) and a
page's default (`ordered_page_bytes`, `shoal-client/src/client/scans/ordered.rs`): a value in sixteen tablets or fewer
asks the default, one in 4,096 asks 16 KiB a tablet, about 128 MiB held at most. A caller's own size is kept.

## Alternatives rejected

- **Fewer tablets read at once**: the merge hands nothing out while a tablet not finished holds no entry, so every
  tablet has to have its first page.
- **A smaller share for whole rows too**: a row may be larger than a share, and a page that fits no row of its tablet
  hands out nothing.

## Invariants to uphold

- **A spread's pages of entries together ask no more than `ORDERED_PAGES_BYTES` unless a caller names a size.**

## Still open

- **A page of whole rows keeps the node's default a tablet**, so an ordered scan of whole rows over a wide spread holds
  up to two pages of a mebibyte a tablet; a caller bounds it with `page`.
- **Each tablet's scan starts in turn**, so a wide spread's first entry waits for every start.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_spreads_tablets_share_their_pages` (`shoal-client/src/client/scans/ordered.rs`) | A wide spread's tablets each ask a page's default, or a caller's size or whole rows are cut |

## Related

- [F167](../../features/client-ordered-scan.md), the scan.
- [F148](../../features/scan-shares.md), what a node holds a principal's scans to.
