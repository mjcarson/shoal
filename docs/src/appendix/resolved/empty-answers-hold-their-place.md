# 430. A scan's answer with no body gave its connection's place back before it was written

## Symptom

A connection may owe at most eight pages of scans, their answers written or not
([Resolved #380](unread-scan-answers-bounded.md)). A client that reads nothing has its ninth page shed, so it
holds no more than eight answers of the node's scan budget. That held only for answers with a body.

A page whose answer had no body gave its place back as soon as it was answered, before its frame was written. A
filtered page that kept no row is such a page. So is every page answered as an aggregate's partial
([F156](../../features/shard-aggregates.md)). A client that reads nothing behind one large answer could keep
asking such pages without limit, each one read and answered, and nothing was shed. Each answer is small. But each
page is a scan's read of up to 4 MiB, and the answers queued without bound on the connection's unbounded channel
until the stall bound ended it.

## Cause

What an answer holds until it is written is its `AnswerHolds`: its draws, its place among its connection's
owed pages (`OwedPage`), and its principal's count of what its unwritten answers hold. A body's range carries
them on every root it streams (`range_of`, `shoal-core/src/server/tables/walk/body.rs`). The last root written
or dropped lets them go.

An answer of no chunk has no root. So `range_of` built an empty range, and the `AnswerHolds` it was handed were
dropped as it returned, before the reply was queued for its writer.

## Evidence

**Found by reading the source**, in the review of F156's plan (2026-11-17), **and reproduced before the fix.**
`an_empty_answer_holds_its_place_until_it_is_written` in `shoal/tests/scan_frames.rs` sets a client with 4 KiB
buffers to read nothing. One page's 4 MiB answer is owed and unwritten. Behind it the client sends eight pages
whose filter keeps nothing, and expects the eighth shed. Against the tree before the fix, every page was
answered and none shed:

```text
thread 'an_empty_answer_holds_its_place_until_it_is_written' panicked at shoal/tests/scan_frames.rs:1056:13:
assertion `left == right` failed: ScanPageFigures { answered: 9, ended: [0, 1, 8, 0, 0, 0], in_rows: 9, ..., shed: 0, ... }
  left: (9, 0)
 right: (8, 1)
```

## The fix

**A range holds what an answer of no bytes holds.** `RangeParts` gained `held`, kept until the range is written
or dropped whatever its parts. Ranges appended to one another keep each other's (`RangeParts::hold`, `append`).

**An answer with no chunk now keeps its holds.** `range_of` puts its `AnswerHolds` in the range it returns
~~whenever it pushed no chunk~~ for every answer since
[O175](../optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part),
whose roots carry no owner of their own to hold them by. A page answered as an aggregate does the same in `scan_reply`.

**The holds now last until the frame is written.** A whole reply is held by its connection's writer until
`write_whole` returns, so the holds go when the frame is written or the reply is dropped: a cancel, a stall, or
an ended connection.

## Alternatives rejected

**A zero-length part on the range.** A range with a part is a stream, and its answer would open one with no
data frame: a frame no client reads.

**A field of its own on every `Reply`.** Every answer of the node carries a `Reply`, built in dozens of places.
Only an answer that holds something needs one, and every such answer already has a range.

## Invariants to uphold

- **An answer's place among its connection's pages is held until its frame is written or it is dropped,
  whatever it holds.** Nothing that answers a page lets its `AnswerHolds` go before then.
- **A range's held things live exactly as long as the range.** A writer that takes a range apart before it
  writes it must keep `held` until the write is done.

## Still open

Nothing of this item. A page refused by name (an error frame) holds no place once answered, as before; its frame
is a few dozen bytes.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_empty_answer_holds_its_place_until_it_is_written` (`shoal/tests/scan_frames.rs`) | A client that reads nothing has every page that kept no row answered, none shed |
| `an_aggregates_answer_holds_its_place_until_it_is_written` (`shoal/tests/scan_frames.rs`) | The same for pages answered as an aggregate's partial, which never have a body |

## Related

- [Resolved #380](unread-scan-answers-bounded.md), whose bound this makes hold for every answer.
- [F148](../../features/scan-shares.md), whose principal's count of unwritten answers the holds carry.
- [F156](../../features/shard-aggregates.md), whose answers never have a body, and whose review found it.
