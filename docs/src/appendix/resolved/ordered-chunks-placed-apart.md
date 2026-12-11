# 455. An ordered page of entries' index step that placed a chunk held its core past 100 µs

## Symptom

An ordered page of entries reads its tablet's order index a step at a time, 256 entries a step, and hands them out
into chunks of 64 KiB of entries ([F166](../../features/ordered-pages.md)). Since
[item 450](ordered-index-steps-counted.md) each hold of the page's core by a step is counted as an `indexes` step of
its node's scan class. Item 450's timing found that a step which filled a chunk ran to about 100 µs, and past it: in
reads of a sensor's 50,000 entries resident in the index's delta, 0 to 40 of a read's 200 or so steps passed 100 µs
on their own cpu, the longest 135 to 239 µs. W12's step clause, which M27's exit judges beside an ordered read of
entries, holds no scan step past 100 µs.

## Cause

**A step's work and its chunk's placement were one hold.** A step read its range of 256 entries, about 50 µs on
europa, and handed each into the chunk being gathered. The entry that brought the chunk to a step's bytes, about
1,425 entries of 46 bytes, had the chunk placed at once (`OrderedChunks::place`), before the step offered its core up:
its entries serialized as a `GetRows`, a group an entry, their owned bytes let go, and the root placed in the page's
body. Item 450's throwaway timer measured those placements at 47.8 µs on average and 117 µs at most, so a step that
placed one held its core for the two together. A page's last chunk was placed in the step that ended the page, by
item 450's own rule, so it added the same to that step.

Two smaller costs rode with it:

- **The root grew as it was written.** `rkyv::to_bytes` serializes into a buffer that starts empty and doubles as it
  fills, so a full chunk's root of 88,368 bytes was copied at every doubling on its way and its last buffer taken
  fresh, about 22 pages the placement faulted in.
- **A chunk was drawn twice.** Its draw from the scan budget was its entries' weights and a quarter more, short of its
  root once each entry's 16-byte group is counted, so `RowsBody::place` drew the rest inside the same step, a second
  draw that could wait.

## Evidence

**Reproduced first** by `a_chunks_placement_is_a_step_of_its_own` (`shoal/tests/ordered_steps.rs`, new), on the tree
at `69128bed` with only its fault hook added. It holds each range's read and each chunk's placement 20 ms on the
thread's own cpu (`faults::stretch_steps(StepKind::Index, ..)` and the new `faults::stretch_chunk_places`) and reads
sensor 2's 171 entries in pages of 17, so every page places its last chunk:

```text
running 1 test
test a_chunks_placement_is_a_step_of_its_own ... FAILED
failures:
---- a_chunks_placement_is_a_step_of_its_own stdout ----
thread 'a_chunks_placement_is_a_step_of_its_own' (2957634) panicked at shoal/tests/ordered_steps.rs:455:9:
pages of 17: a step held its cpu 40055328 ns, a range read and a placement together
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
failures:
    a_chunks_placement_is_a_step_of_its_own
```

40.06 ms is both stretches in one hold: a page's last chunk placed in the step that read its range.

**Measured** (2026-11-26) by item 450's timing, `what_an_index_step_costs` (release, europa, the node's shards on
cpus 12 to 15, the governor at powersave, the index on the Optane), each run three reads of a sensor's 50,000 days
in pages of 4,096 resident in the index's delta and three after a restart, from its runs:

| Read, 12 a side | Tree | Index steps a read | Mean step by the wall, µs | Past 100 µs on their own cpu, a read (all 12) | Longest by the wall, µs |
| --- | --- | ---: | ---: | ---: | ---: |
| Resident | before (`69128bed`) | 196 to 219 | 50.3 to 58.8 | 0 to 11 (41) | 142 to 199 |
| Resident | after | 331 to 335 | 32.4 to 34.9 | 0 to 1 (2) | 86 to 116 |
| After a restart | before | 196 to 586 | 15.0 to 49.9 | 0 to 5 (9) | 125 to 238 |
| After a restart | after | 331 to 774 | 13.0 to 33.7 | 0 to 1 (2) | 155 to 237 |

The two trees' release builds ran one after the other in the order before, after, after, before, twice: four runs a
side, about 7 s each, the load average 2.3 to 4.4 (the host's tmdb node on cpus 0 to 7 and an editor's checks). An
after read has more steps, since each chunk's placement and the rest of the range after it are steps of their own,
and its steps' wall summed is a little less than before's: about 11.2 ms a resident read against 11.8.

**What each long hold was.** A throwaway print, not kept, of every hold past 100 µs on its own cpu with what it looked
at, handed out and placed, and of every placement's own cpu, in more runs of the fixed tree:

- **A chunk placed alone at a step's bytes still passed 100 µs**, at first: in six runs, two placements of
  88,368-byte roots took 108 and 138 µs on their own cpu, with 21 and 28 minor faults. So, as planned, a chunk is now
  half a step's bytes (`CHUNK_BYTES`), about 713 entries and a root of 44,224 bytes.
- **At half, none did**: in eight runs, 3,552 placements took 21.1 µs on their own cpu on average, 38 µs at the 99th
  percentile and 60 µs at most.
- **The nine holds past 100 µs on their own cpu in those 48 reads** (101 to 134 µs) each read a range of 256 entries
  and handed all of them out, and placed nothing: a step's own work, filed as item 461 and since
  [resolved](ordered-entries-handed-out-in-place.md).

## The fix

**A chunk is placed in a step of its own, the core offered up before it** (`PageTask::read_ordered`,
`shoal-core/src/server/shard/scan.rs`).

- The entry that fills a chunk ends its step. The next step, after its checks (a marked tablet, a page given up, a
  bound met), places the chunk and does nothing else. The entries of the range after the one that filled it are
  handed out by the step after that, from where it stopped (`handing`), the range neither read nor paced nor counted
  again.
- A page of entries' last chunk leaves the step that ended the page: once the page's steps end, the core is offered
  up and the chunk is placed in a `StepPolls` future of its own, counted as an index step into the same figures,
  before they are absorbed and before the page's position is taken from what its body holds.
- A long hold's DEBUG event names the bytes of any chunk's root it serialized (`placed_bytes`, `StepTally::placed`),
  told by `OrderedChunks::place` as soon as the root is serialized, with nothing awaited between, so the hold named is
  the one that serialized it. No figure counts them, so an index step's `bytes` are still the entries it handed out.

**A chunk's root is serialized into a buffer reserved at its size** (`OrderedChunks::root_bytes`,
`tables/walk/ordered.rs`). Its size is reckoned from its entries' encodings and covers, padded once to the alignment
of an entry's archived shape, then each entry's shape and its group, then the root: `size_of` the archived types,
held by const asserts to follow one another with no padding between. `rkyv::api::high::to_bytes_in` writes into
`AlignedVec::with_capacity` of it, and the bytes are `to_bytes`'s.

**A chunk is drawn once**, at what it will hold in the body: its root, its head and its padding at most
(`held_bytes`, `tables/walk/rows.rs`, which `RowsBody::place` reads too).

**A chunk is half a step's bytes** (`CHUNK_BYTES`, 32 KiB of entries' weights), since a placement alone at a step's
bytes still passed 100 µs on its own cpu, much of it the faults of its fresh root.

## Alternatives rejected

- **A chunk a step.** Each step's entries, at most 256, made a chunk placed at its end: about 9 µs of serialization
  beside the step's 50, no state carried between steps, and no step of its own. A page would carry about 5.6 times
  the chunks, each a head, a draw and a client's validation, and every step would carry a placement.
- **The last chunk kept in the step that ends the page.** Item 450 placed it there so the hold that ended the page
  was timed whole. With the core offered up between them the two are two holds, and each is timed as its own step.
- **A chunk placed alone at a step's bytes**, as first built: two of its placements passed 100 µs on their own cpu.
  Halving it halves both its serialization and the pages it faults in.
- **Halving a step's entries**, which the item's fix direction raised. It would double the range reads, and the
  placements are below the bound without it. The steps that still pass are a step's own work, item 461's.
- ~~**Entries kept back to back in the chunk**, rather than an `OrderedEntry` of two owned vectors each, serialized from
  a borrowed shape that archives as `OrderedEntry` does. It would cut both the hand-out and the placement, but it needs
  an archived shape held to `OrderedEntry`'s bytes, and it changes the hand-out, not where the placement runs: item
  461's fix direction.~~ Not taken here, and since taken by [Resolved #461](ordered-entries-handed-out-in-place.md): a chunk's entries are kept back to
  back in buffers kept from chunk to chunk, its root archived from them by shapes held to an owned chunk's bytes.

## Invariants to uphold

- **No index step both reads a range and places a chunk.** A chunk filled by an entry is placed by the next step
  alone, and a page's last after an offer of the core. Moving a placement back into a step that reads, or placing the
  last chunk without the offer before it, makes one hold of the two again.
- **A range interrupted by a chunk is handed out from where it stopped, its read, its work, its pace and its keys
  counted once**, in the step that read it.
- **The checks come before a placement**: a step finds the tablet marked, the page given up or a bound met before it
  places the chunk an earlier step filled, and the page's last-chunk step places it then.
- **The last chunk is placed before the page's steps are absorbed and before its position is taken from what its
  body holds**, so its hold is counted and a shed chunk leaves the page where its body ends.
- **A chunk's root is reckoned from the archived types' sizes**, so a change to `OrderedEntry`, `RowGroup` or
  `GetRows` moves the reckoning with it. `a_chunks_root_is_never_grown` fails if the two part. A reckoning short of
  the root only grows its buffer; it is never a fault.
- **A chunk's bytes are counted in the hold that serialized it**: `place` tells its caller with nothing awaited
  between, since a count after an await can land in the next poll's hold.
- **A chunk is drawn by what it will hold in the body**, the one `held_bytes` both its draw and `RowsBody::place`
  read.

## Still open

- **A page whose chunk fills at its range's last entry and whose placement then meets the page's answer bytes**
  ends past the range's trailing removals, where before it ended at that entry. Both are positions the page covered.
- ~~**A step of 256 entries can still pass 100 µs on its own cpu**, at most once a read of about 330 holds on europa, its
  own work and the faults inside it (item 461).~~
  Resolved by [Resolved #461](ordered-entries-handed-out-in-place.md): a step's hand-out copies its entries back to back and asks the allocator for
  nothing, its own cpu about halved.
- ~~**No lab figure.** The Zen1 hosts are slower than europa;
  [M27's exit again](../../future-work/scans/m27-exit.md#before-m27-is-delivered) reads the index steps on the lab.~~
  **Read on the lab** by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps) (2026-11-28): on titan and hyperion 0.35% to 1.9% of
  an ordered read's index steps passed 100 µs on their own cpu, on europa under 0.015%
  ([item 468](../resolved/ordered-index-steps-by-their-cost.md)). ~~Which part of a step holds a Zen1 core is not known.~~ **Resolved** by [#468](ordered-index-steps-by-their-cost.md): the range read's merge, which searched every run's page for every entry it took.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_chunks_placement_is_a_step_of_its_own` (`shoal/tests/ordered_steps.rs`) | A chunk's placement and a range's read share a step: with each held 20 ms on its cpu, a step holds 40 ms, whether the chunk filled inside a step, at the page's rows bound or is the page's last; or a page of a chunk's entries is not one chunk, or a page's entries are not handed out once |
| `a_chunks_root_is_never_grown` (`shoal-core/src/server/tables/walk/ordered.rs`) | A chunk's root is grown past the buffer reserved for it, its size reckoned other than it serializes to, or its bytes differ from an owned chunk's, for one entry, an empty cover and every padding |
| `an_ordered_page_of_entries_is_counted_with_its_index_steps`, `an_index_steps_hold_is_timed_on_its_own_cpu` (`ordered_steps.rs`) | Item 450's figures: a page's steps, placements among them, are not counted as index steps |
| `an_ordered_entrys_bytes_are_pinned` (`shoal-proto/src/shared/ordered.rs`) | An entry's chunk archives to other bytes |
| `what_an_index_step_costs` (`ordered_steps.rs`, ignored) | A timing: what an index step holds its core for, resident and after a restart |

## Related

- [Item 450](ordered-index-steps-counted.md), whose figures and timing found it, and whose rule for the last chunk
  this changes.
- [F166](../../features/ordered-pages.md), the ordered page and its chunks, and [F143](../../features/scan-rows.md),
  whose rows body places them.
- [F130](../../features/loop-steps-by-kind.md), the step clock, and W12's step clause, which
  [M27's exit](../../future-work/scans/m27-exit.md) judges.
- [Resolved #461](ordered-entries-handed-out-in-place.md), the steps it left past the bound, found by its attribution, and the hand-out it left as it
  was.
