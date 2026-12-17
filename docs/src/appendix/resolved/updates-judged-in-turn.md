# 482. Two standalone updates of one row are judged in turn: not a defect

## Symptom

None was seen. Item 482 was filed while fixing [item 378](update-row-bound.md) (2026-12-04), by reading the source,
and never reproduced. Since #378, a standalone node refuses an update that would grow its row past the node's row
bound. It judges the update on the row before logging it, then applies it once the log's commit returns. The filing
read the commit's await as a gap: two updates of one row both reaching that await, under the log's backpressure,
would each be judged against the row before either applied. Two updates of different fields, each within the bound
alone, could then together leave the row past it, refused `ResponseTooLarge` by every scan of its table.

[F164](../../features/order-index-at-apply.md) said the same of a declared table's order entries: a standalone
write's entry is put over whatever its partition holds after the commit, "since another write may land during the
log's await".

## Cause

**The filing read "the commit awaits" as "the table is let go".** An await there parks the shard's whole loop, which
holds the table exclusively through it, so nothing else can reach the row:

- **A shard's loop handles one message at a time.** It awaits each message to its end before it receives the next:
  `ServerMsg::Query` goes to `self.handle_query(..).await?` (`shoal-core/src/server/shard.rs`, the loop's `match`),
  then `execute_query`, then `self.tables.handle(meta, query).await`. Every one takes `&mut self`.
- **A shard owns its tables, and a table its partitions.** `Shard::tables` is the schema `D` itself, and a persistent
  table's `partitions` is a `ResidentPartitions` it owns (`shoal-core/src/server/tables/resident.rs`). Neither is
  behind an `Rc`, a `RefCell` or a raw pointer, and nothing on the shard drives table work concurrently: every
  `join_all` on a shard is on an object path, and those reach a table only by sending a message to the loop.
- **An update holds its row through the commit.** The unsorted `update` (`persistent/unsorted.rs`) takes
  `partition: &mut MaybeLoaded` from `partitions.get_mut`, judges the update on it, awaits
  `self.storage.commit(&intent)`, and writes through the same `partition` after. The sorted `update`
  (`persistent/sorted.rs`) holds `row`, a `&mut` into its partition, across the same await. The borrow checker
  refuses any other access to the partition between the judgment and the apply.
- **Backpressure parks the loop, not the update.** The commit awaits only in `prep_record` and `consume`, where the
  intent log's writer waits for its oldest write (`flush_oldest_write`). The executor's other tasks run meanwhile:
  the log's write tasks, the compactor and the shard's object tasks. None of them can reach a table's partitions. The
  next update of the row waits in the shard's channel until the first has applied, and is judged against the row the
  first left.

**The other window is closed the same way.** An update's answer waits for its log's sync, so its client can send
another while the first is unanswered. But `update` returns once the row is applied in memory, before its sync, so
a second update handled then is judged against the row as the first left it.

## Evidence

**Established by reading the source** (above), and by a test that passes on the tree as filed.

`updates_of_one_row_in_flight_together_are_judged_in_turn` (`shoal/tests/row_bound.rs`) sends updates together that
would grow a row past its bound if both were judged against the row before either. It was run before any line of the
engine or its comments changed (2026-12-17, `43905be0` with the test added). A standalone node at a frame of 1 MiB
holds four `Note`s and four `Line`s, both fields empty. Sixteen updates of 700 KiB go out at once, one growing each
row's `head` and one its `tail`. Each row took exactly one and refused the other `RowTooLarge`. Each holds the field
of the one it took. After a restart, a scan of its archive serves each row within the frame:

```text
     Running tests/row_bound.rs (target/debug/build/shoal/10b1a8b05c33e727/out/row_bound-10b1a8b05c33e727)
test updates_of_one_row_in_flight_together_are_judged_in_turn ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 6.26s
```

The test cannot force the commit's await to suspend, since no fault holds the log's writer, and it need not. The
order it pins is the borrow checker's to keep: a change that let a second update of the row in between would have
to stop holding the partition through the await. The [Invariants](#invariants-to-uphold) name that.

## The fix

**None in the engine.** What it changed:

- **The comments that made the claim** now say why it holds. In `PersistentUnsortedTable::insert` and `::update`,
  the entry is put over the partition as the write judged it, since nothing reaches the partition during the log's
  await. `put_row_over`'s docstring (`persistent/order.rs`) gives a replay as the reason it puts over the entry it
  finds: a replay's earlier writes may have replaced the partition.
- **F164's page** strikes "since another write may land during the log's await", and keeps the reason beside it.
- **#378's *Still open*** strikes the bullet that filed this item.
- **The test above** pins the order, with sixteen updates in flight together.

## Alternatives rejected

- **Counting each logged but unapplied update's growth against its partition until it applies**, the filing's first
  direction. There is never such an update when the next is judged, so the count would always be zero, and kept at
  a cost on every update.
- **Applying an update before its commit's await and undoing it if the commit fails**, the filing's second. It moves
  the apply ahead of the log for nothing: the order is already serial, and an undo is a path no test could reach
  except by failing a log.
- **A fault that holds the intent log's writer**, so a test could force the commit's await to suspend. It would add
  a check to every standalone commit to show what the borrow checker already guarantees.

## Invariants to uphold

- **A shard's loop finishes each message before it receives the next.** Handling a table's query concurrently with
  another, by spawning it or by driving several from the loop, would reopen this item and F164's entry put.
- **A standalone write holds its table, and its partition, from its judgment through its commit to its apply.** A
  table moved behind a shared `RefCell` could not keep it either: a borrow held across the commit's `.await` is
  already forbidden (*Invariants that break things*, `CLAUDE.md`).
- **The judgment is still made before the log**, so the intent log holds no refused update. That is #378's
  invariant, unchanged here.

## Still open

Nothing of this item's.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `updates_of_one_row_in_flight_together_are_judged_in_turn` (`shoal/tests/row_bound.rs`) | Nothing, as there is no engine change to revert. It fails if a shard ever judged a row's second update before applying its first: a row would take both updates, and its scan would be refused past the frame |

## Related

- [Resolved #378](update-row-bound.md), whose fix filed this, and whose judgment before the log this leaves as it was.
- [F164](../../features/order-index-at-apply.md), whose entry put on a standalone node made the same reading.
- [Resolved #13](eviction-log-underflow.md), another reading that a run characterised differently.
