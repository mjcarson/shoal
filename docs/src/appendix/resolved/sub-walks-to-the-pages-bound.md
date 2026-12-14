# 429. A tablet's walk that stopped at its own bound ended its scan page, as if its deadline had passed

## Symptom

A scan's page whose filter kept few rows read about a megabyte of a large tablet and ended. Its 4 MiB of work
went unread. Its answer said `ScanEnded::Deadline` though its five seconds had not passed. Nothing was lost or
handed out twice: the next page went on from where this one stopped. But a filtered scan of large tablets asked
about four times the pages its work bound allows. Every such page counted, in its node's figures and its
client's page facts, as a page that had run out of time.

A page answered as an aggregate's partial ([F156](../../features/shard-aggregates.md)) keeps nothing, so it
would have ended this way at every walk. That is how the item was found.

## Cause

A scan's page reads its tablets in order, each as one walk of that tablet (`read_tablet`,
`shoal-core/src/server/shard/scan.rs`). The walk is given two bounds:

- **`limit`**, the rows the page has left. The walk counts partitions against it, not rows.
- **`max_bytes`**, the fewer of the answer bytes and the work the page has left.

Before reading each partition, the walk also draws budget for it from what the page drew for the walk, and
ends short where the next draw does not fit.

A walk that stopped at any of these with more of its tablet to read left the tablet part way, and the page
ended there. The walk's page was not `full`: that is set only when the next partition does not fit, or when a
partition is cut (F142). So no bound of the scan page was met, and `run` labelled the page `Deadline`.

Without a filter this costs little. Each partition kept is a row handed out, so the page's rows or answer
bytes are met at about the same moment the walk's are. With a filter the walk reads at most the page's rows in
partitions, or its answer bytes in bytes, and the filter keeps a few of them. The page then ends with its
rows, its answer and its work all far from their bounds.

## Evidence

**Found by reading the source** while F156 was planned (2026-11-17), **and reproduced before the fix.**
`a_filtered_page_reads_its_tablet_to_its_work` in `shoal/tests/scan_rows.rs` writes 1,500 films of about
3 KiB, all in one tablet, and scans them with a filter that keeps a fortieth. On the tree before the fix
(34039903 and the test), each page of the tablet read 1,044,480 bytes and ended `Deadline`:

```text
thread 'a_filtered_page_reads_its_tablet_to_its_work' panicked at shoal/tests/scan_rows.rs:498:5:
a page ended as if its deadline had passed: [(Tablets, 0), (Deadline, 1044480), (Deadline, 1044480), (Deadline, 1044480), (Deadline, 1044480), (Tablets, 430080)]
```

The first page is the other executor's empty tablets. Each walk of 340 partitions of 3,072 bytes stopped
because its next partition's draw did not fit what the page drew for the walk. It never reached its byte bound.

## The fix

**A page reads a tablet on, a walk at a time.** `read_tablet` is now a loop over `walk_tablet`, one walk of
the tablet within what the page has left. When a walk could be read on from where it stopped, and no bound of
the page is met, the page walks the tablet again from that key.

**What "read on" means.** `WalkPage::can_read_on` is true when all of these hold:

- the walk stopped with more of its range to read;
- it is not `full`;
- it stopped inside no partition;
- its device did not hold it back past `PACED_BOUND`.

So a walk that stopped at its partitions, its bytes or its draw reads on. A later walk short of budget draws
again, and ends the page by its budget only if the budget has no room within its wait.

**The page's progress moves before each further walk.** `page.reached` is set to the key the last walk left
the tablet at. A later walk that is refused, or that finds its tablet moved into another group, ends the page
at that key. It never names a refusal of a tablet the page already read part of. A page refusing the tablet it
reached in would be refused by its client (Resolved #387), and asked again from its cursor, so the rows it had
handed out would be handed out twice.

**One rule sizes every draw of a page.** `ScanAsk::read_chunk` gives the fewer of the answer and the work the
page has left. It sizes the first draw, which the principal's share counts (F148), and each walk's draw. Since
[O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) it sizes every walk's bytes too
but a count's, which a page that counts its rows alone sizes by its work left (`ScanAsk::walk_bytes`), its draw still
`read_chunk`.

**The fault the reproduction needed.** `faults::refuse_walk_tablet_after` refuses a tablet's copy once some of
its checks have been let through, a bounded number of times. A walk's copy is checked at its admission and
again at its capture.

## Alternatives rejected

**Giving the walk the page's whole work as its byte bound.** That cures the filtered page but not the walk's
`limit`, which is the page's rows counted as partitions. It would also make one walk of a page in rows read up
to 4 MiB before any of it is encoded, where a walk now hands its partitions to the encoder after a megabyte at
most.

**Labelling the page by why its walk stopped, and ending it all the same.** This puts the right name on the
wrong behaviour. The page would still read a quarter of its work, which an aggregate's page, keeping nothing,
cannot afford.

**Reading on after a `full` walk.** A full walk's next partition does not fit what the page has left. Reading
it on would hand it out whole, passing the page's answer bound by a partition, which only a page's first
partition may do. An aggregate's page has no answer to pass, so since
[Resolved #479](aggregate-pages-read-on-to-their-work.md) it reads on after a full walk while its work has room.

## Invariants to uphold

- **A page refuses only a tablet it read none of.** Once a walk of a tablet is taken, a later walk's refusal
  ends the page at the key the last walk left it at, with no refusal named for that tablet.
- **The page's progress moves before every further walk of a tablet**, so whatever ends the page ends it after
  rows it has already handed out.
- **A page reads on only from a walk that stopped at a bound of its own and inside no partition.** It never
  reads on from a `full` walk, a cut, or a walk its device held back. ~~Never from a `full` walk.~~ Since
  [O188](../optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) a page whose rows are held to its spec on the loop reads on from a walk full of its bytes alone, unless
  its work was the bound that walk met (`can_read_on_held`): such a walk counts each row it dropped or projected as its
  whole row, so it can be full while the page's answer holds almost nothing. Never from a cut, or a walk its device
  held back. Since [Resolved #479](aggregate-pages-read-on-to-their-work.md) a page answered as an aggregate, which
  holds nothing of its answer bound, reads on from a full walk unless its work was the bound that walk met
  (`can_read_on_inside`), and from inside a partition its walk cut, the next walk going on from the cut's position;
  never from a walk its device held back. A page in rows cut inside a partition ends there, held or not, by the
  bound that sized its walk (item 493).
- **Every further walk moves the page past where it stood**, or the page ends: a walk that leaves the tablet
  where the last one did is never repeated. Since [Resolved #479](aggregate-pages-read-on-to-their-work.md) where
  it stood is a key and, inside a partition an aggregate's walk cut, a position at it: a walk that reached the same
  key at another position moved.
- **A page's first draw and each walk's draw are sized by `read_chunk`**, one rule, whatever a count's walk reads
  (O204).

## Still open

Nothing of this item. A walk's `limit` still counts partitions where its page counts rows. It no longer ends a
page, and a sorted partition's rows are bounded by the page's answer bytes as before.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_filtered_page_reads_its_tablet_to_its_work` (`shoal/tests/scan_rows.rs`) | Each page of a filtered scan of a large tablet ends `Deadline` after about a megabyte, and the tablet takes four pages where two hold its work |
| `a_later_walk_refused_ends_its_page_at_the_last_key_it_covered` (`shoal/tests/scan_rows.rs`) | A refusal met by a page's second walk of a tablet names the tablet the page reached into, and its client refuses the answer |

## Related

- [F141](../../features/scan-pages-over-tablets.md), whose page reads its tablets in order, and
  [F142](../../features/split-partitions.md), whose `full` walk still ends a page.
- [F143](../../features/scan-rows.md), whose filtered page this most changes.
- [Resolved #387](reached-never-in-a-refused-tablet.md), which refuses an answer that reached into a tablet it
  refused. A later walk's refusal must never produce one.
- [F156](../../features/shard-aggregates.md), whose pages keep nothing and so would have ended at every walk.
