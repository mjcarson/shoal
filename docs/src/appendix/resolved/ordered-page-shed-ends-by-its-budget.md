# 454. An ordered page of whole rows whose chunk the budget shed ended `Deadline`, not `Budget`

## Symptom

An ordered page of whole rows ([F166](../../features/ordered-pages.md)) whose chunk of rows the scan budget shed
answered with the rows before the shed, as a page in rows does since
[Resolved #389](rows-page-shed-answers-what-it-covered.md), but said it ended `Deadline`, as though its device had
held it back. A scan's page in rows shed the same way says `Budget`. So a node's and a capture's figures counted the
shed among the pages that ran out of time, and a client was told its page was paced where it was shed.

## Cause

An ordered page walked each partition alone until
[O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone). A walk's `take` cuts a
shed body back to the last partition **its own call** held whole (`RowsBody::cut_to_whole`), and a walk of one
partition holds none. So the cut named no key. An ordered page's progress is its position, never a key it reached,
so `take` found nothing covered and refused the walk `Shedding`. `read_ordered` then mapped every walk refused after
the page covered an entry to `Deadline`, the end it gives a copy refused under it.

## Evidence

**Reproduced before the fix** by `an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row`, written for O197
and run on `92da10e2`, the tree before it. Sixty days of a sensor, each row some 8 KiB, the first page's second
chunk shed by `faults::shed_row_chunk`:

```text
thread 'an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row' panicked at shoal/tests/ordered_page_sheds.rs:254:5:
assertion `left == right` failed
  left: Deadline
 right: Budget
```

The rows the page handed out and the pages after it were right: every row once, in order.

## The fix

`read_ordered` (`shard/scan.rs`) ends a page whose walk was refused `Shedding` after it covered an entry by its
budget, and any other refusal there by `Deadline` as before. Since O197 a step's partitions are one walk, so a shed
inside it usually holds whole partitions. `take` keeps the cut's key (`PageTask::cut_through`), and the page covers
the entries up to that partition's (`cover_named`) and ends `Budget` there.

## Alternatives rejected

- **Setting the page's `reached` to the cut's key**, as a scan's page in rows does. An ordered page's progress is
  its tablet's first key and its position, never a key inside its tablet, and its answer is judged so
  ([F166](../../features/ordered-pages.md#what-it-does)).

## Invariants to uphold

- **A page shed at a chunk ends by its budget**, whether its body held a whole partition of the walk or not.
- **An ordered page's cut is the entry of the last partition its body holds whole**, never the entry before the walk
  and never a key, since its body is in the index's order (O197).

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row` (`ordered_page_sheds.rs`) | A shed page of whole rows ends `Deadline`, or hands out again the rows before its cut, resident or archived |

## Related

- [O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), whose test found it.
- [Resolved #389](rows-page-shed-answers-what-it-covered.md), a page in rows shed at a chunk answering what it
  covered.
- [F166](../../features/ordered-pages.md), the ordered page.
