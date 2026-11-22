# 439. A client's ordered scan read a failed tablet as finished, dropped a page's entries with its error, read its tablets at levels of their own, and sent bounds no node takes

## Symptom

A client's ordered scan merges a scan a tablet of its placement value ([F167](../../features/client-ordered-scan.md)).
Four edges of it were wrong:

1. **A tablet whose scan failed read as finished.** The merge handed out the failure, and the stream went on: its next
   call found the failed tablet's scan ended, took it as finished, and merged the other tablets without the rest of
   its entries, which a caller that read on never saw.
2. **A page that met an error after it gathered entries dropped them.** `next_page` returned the error and nothing
   else, though the entries it had gathered were counted as handed out: a checkpoint taken after it passed entries the
   caller never got.
3. **Each tablet's scan resolved its read level alone**, and the checkpoint carried the level as asked, none unless
   named, so a resumed scan resolved it again. A table's policy changed between the tablets' starts, or between a
   checkpoint and its resume, read one scan's tablets at two levels.
4. **A bound past what an encoding holds was sent as it was**: an order value of a string longer than an entry may hold
   made bounds past `MAX_ORDER_BOUND`, which every node refuses `InvalidRequest`, so the scan failed.

## Cause

The merge was written for scans that end only by finishing, the page's gather for a stream that errs only at its
start, and the level and bounds for tables whose values fit an entry. A tablet's scan ends on an error as it ends on
its last page.

## Evidence

**Reproduced before the fix**, the fourth, found by M27's review (2026-11-22); the first three by reading the source.
`an_ordered_scans_long_bounds_are_cut_to_an_encodings_most` bounds a tenant's documents from a name of 3,000 bytes:

```text
thread 'an_ordered_scans_long_bounds_are_cut_to_an_encodings_most' panicked at shoal/tests/declared_order.rs:258:9:
assertion failed: lower.len() <= shoal::shared::order::MAX_ORDER_BOUND &&
```

## The fix

- **A tablet's failed scan ends the ordered scan** (`OrderedStream::next`): the error is handed out and every call after
  it is the end.
- **A page hands out what it gathered and the error after it**: the error is kept (`failed`) and handed out by the next
  call.
- **The level is resolved once**, by the first tablet's start from its table's policy unless named, held for every
  other tablet, and carried in the checkpoint.
- **Bounds are cut to `MAX_ORDER_BOUND`** (`OrderedScan::bounds`). A cut bound covers exactly the entries the whole one
  does, since no entry is longer than an encoding's most: an entry above a lower bound's cut is above the bound, and one
  below an upper bound is below its cut.

## Alternatives rejected

- **Refusing a long bound at the builder**: a caller naming a long order value means every entry from it, and the cut
  answers exactly that.
- **Resolving the level once before any tablet starts**: the policy is read from the routes a tablet's start loads, so
  the first start is where it is known.

## Invariants to uphold

- **An ordered scan ends on any tablet's error**, never reads a failed tablet as finished.
- **Nothing counted as handed out is dropped**: what a page gathered goes out before its error.
- **Every tablet of a scan, and its resume, reads at one level.**
- **No bound an ordered scan sends is past `MAX_ORDER_BOUND`.**

## Still open

No row drives a tablet's scan to fail part way, which the first two need: they were established by reading the source.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_scans_long_bounds_are_cut_to_an_encodings_most` (`shoal/tests/declared_order.rs`) | Bounds from a long name are sent past an encoding's most |
| `an_ordered_scan_resumes_from_its_checkpoint` (`shoal/tests/ordered_scans.rs`) | A resumed scan reads more or less than was left |

## Related

- [F167](../../features/client-ordered-scan.md), the stream.
- [Resolved #384](scan-patience-counts-its-own-wait.md), a scan's own patience, which a tablet's scan rides.
