# 438. An ordered page passed over removals without counting them as its work, and handed out a step read across a mark

## Symptom

An ordered page reads its tablet's order index a step at a time ([F166](../../features/ordered-pages.md)). Two things
went wrong with a step:

1. **Removals passed over were no work.** A range skips the removals newer than an entry, up to 1,024 a step
   (`REMOVALS_A_RANGE`), and the page counted only the entries it handed out and the index pages read off a device.
   A range of nothing but removals, a placement value deleted part way, **was read to its end whatever the page's work
   bound**, each step offering the core up only when it placed a chunk, which a step of removals never does: one page
   held its shard through every removal between its position and the next live entry.
2. **A step read across a mark.** A tablet marked for its entries to be made again ([F165](../../features/order-index-carried.md))
   was checked before each step's range read, which awaits; a mark set during the read let the step's entries out,
   entries its archives might no longer hold.

## Cause

The page's work was written for what it hands out, the way a scan's walk counts its rows, and a removal hands out
nothing. The mark's check was written once a step, before the only await in it.

## Evidence

**Reproduced before the fix**, the first, found by M27's review (2026-11-22); the second by reading the source.
`a_page_passing_over_removals_is_held_to_its_work` writes 3,000 days of a sensor, deletes all but the last ten, and
reads them at 4 KiB of work a page:

```text
thread 'a_page_passing_over_removals_is_held_to_its_work' panicked at shoal/tests/ordered_pages.rs:430:5:
1 pages, 0 ended at their work
```

One page passed over 2,990 removals and handed out the ten.

## The fix

- **Each removal passed over is 64 bytes of the page's work** (`ORDERED_REMOVAL_WORK`, `shard/scan.rs`), a short
  entry's, so a range of removals ends at the page's work with where it got to, as a range of entries does.
- **Every step offers its core up** (`Steps::offer`) when anything waits for it, whatever it handed out.
- **A step's entries are let go if its tablet was marked while its range read**: the mark is checked again once the
  range returns, and the page ends where the step before it left.

## Alternatives rejected

- **A removal's own bytes as its work**: the range keeps no removal's encoding, and keeping them grows every step's
  copies for a figure 64 bytes stands in for.
- **Fewer removals a step**: a step's count bounds a step, not a page; the page's work is what bounds a page.

## Invariants to uphold

- **Everything a step's range passed over is counted as the page's work.**
- **Every step of an ordered page offers its core up.**
- **No step's entries leave a page unless its tablet was unmarked when its range returned.**

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_page_passing_over_removals_is_held_to_its_work` (`shoal/tests/ordered_pages.rs`) | A page passes over 2,990 removals in one page whatever its work |

## Related

- [F166](../../features/ordered-pages.md), the page.
- [Resolved #382](dropped-rows-stepped.md), the same rule for a scan's rows a filter drops.
