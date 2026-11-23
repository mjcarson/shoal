# 444. An ordered page of whole rows its device held back never ended short

## Symptom

A scan's page that has waited a second for its device ends short at what it holds, well inside its answer's
deadline, and the next page goes on from there ([F128](../../features/device-time-pace.md), `PACED_BOUND`). An
ordered page of whole rows ([F166](../../features/ordered-pages.md)) **read on whatever its device held it back**:
on a ceiling of 32 KiB a second, a page of 24 rows of some 8 KiB each read every one of them, 202 KB from its
archives in 4.2 s, where a page of a table's scan ends after its first second's wait. Only its deadline, 5 s unless
its scan names one and checked between partitions, ended it, so a scan of whole rows on a disk's share handed out a
page every five seconds where a table's scan hands one out every second.

## Cause

An ordered page of whole rows walks each partition its index names as a walk of its own (O197, since applied: a step's
partitions are one walk now), and a walk ends short
only once **it** has waited its bound and covered a key (`paced_out`). A walk of one partition covers one key and is
done: no walk of one waits a second, and the page, which saw every walk's wait, summed none of them, nor its index's
reads' waits.

## Evidence

**Reproduced before the fix**, by a test written once M27's exit found item 443, whose disk's pace showed it.

`an_ordered_page_its_device_holds_back_ends_short` writes a sensor's 24 days of some 8 KiB each, starts again on a
ceiling of 32 KiB a second with every row evicted, and asks one page of all 24 under a deadline of 20 s. Without the
page's sum of its waits:

```text
thread 'an_ordered_page_its_device_holds_back_ends_short' panicked at shoal/tests/ordered_pages.rs:597:5:
24 rows in 4.173765741s: ScanAnswer { .. ended: Rows, .. partitions_read: 24, rows_read: 24, from_memory: 0, from_archives: 202048, on_shard_us: 4172804 }
```

## The fix

A scan page keeps the waits of its walks (`ScanRead::paced`, summed as each walk's page is taken), and an ordered
page ends short at the last encoding it covered once those and its index's reads' waits together reach `PACED_BOUND`
(`ordered_paced_out`), checked after each entry and before a step's entries (`read_ordered`, `shard/scan.rs`). Its
end is `Deadline`, the end F128's page names, and the next page reads on past its position.

## Alternatives rejected

- ~~**One walk for a step's partitions.** A walk reads a tablet's key range in hash order; the index's partitions are
  scattered over it, so a walk of the range reads what the page does not want.~~ Rejected as a walk of a range, and
  built since as a walk of the step's named keys in the index's order
  ([O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)), which reads only those
  keys. The page still sums its walks' waits, since a walk of a step can end short of the page's bound too.
- **A shorter page deadline for an ordered page.** It bounds a page's time whatever held it, where F128's bound
  measures what its device held back.

## Invariants to uphold

- **A page that reads a tablet by several walks sums their waits**, since none of them meets the bound alone.
- **An ordered page ends short only past an entry it covered**, so every page moves its scan on.

## Still open

- **A table's scan page over many tablets sums no waits across them** either: each tablet's walk ends short alone,
  and a page of many tablets each held back less than a second reads on to its deadline. Its deadline bounds it, and
  no lab run has shown it.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_page_its_device_holds_back_ends_short` (`shoal/tests/ordered_pages.rs`) | A page its device holds back reads every row it may, 24 of 24 in 4.2 s, and never ends short |
| `an_ordered_page_of_whole_rows_reads_them_in_order` (`ordered_pages.rs`) | Pages of whole rows read a range out of order or twice |

## Related

- [F166](../../features/ordered-pages.md), the ordered page.
- [F128](../../features/device-time-pace.md), the bound a paced page ends short at.
- [Resolved #443](ordered-index-paced-by-its-own-device.md), found with it.
