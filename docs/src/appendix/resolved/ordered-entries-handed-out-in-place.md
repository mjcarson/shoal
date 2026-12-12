# 461. An ordered page of entries' step of 256 entries held its core past 100 µs on its own cpu

## Symptom

An ordered page of entries reads its tablet's order index 256 entries a step and hands each out into the chunk being
gathered ([F166](../../features/ordered-pages.md)). Since [Resolved #455](ordered-chunks-placed-apart.md) no chunk is
placed in a step that reads a range, but a step that read a range and handed all 256 entries out still passed W12's
100 µs on its own cpu: nine holds in 48 reads of item 450's timing on europa, at 101 to 134 µs, placing nothing. W12's
step clause, which M27's exit judges beside an ordered read of entries, holds no scan step past 100 µs.

## Cause

**The hand-out made each entry anew.** For each of a step's 256 entries `read_ordered`:

- built an `OrderedEntry` of two owned vectors, its encoding and its cover, each copied out of the range read's
  buffers (`range.key(at).to_vec()`, `range.cover(at).to_vec()`);
- cloned its encoding again for the last entry gathered (`gathered`), and copied it a third time for the page's place
  (`covered`), each dropping the copy before it;
- pushed it into `OrderedChunks::entries`, a `Vec<OrderedEntry>` that a chunk's serialization took whole
  (`mem::take`), so every chunk grew it from empty to about 713 entries of 56 bytes, its last doublings fresh pages;
- and read the clock for the page's deadline (`ordered_bound`'s `Instant::now()`).

So a step asked the allocator about 1,030 times and freed about 770, read the clock 256 times, and every third step
or so regrew a 57 KiB vector. The range read itself reads into `RangeRead`'s buffers, which a page keeps from step to
step. A chunk's placement paid for the same shape again: its serialization walked 713 owned entries and its end freed
their 1,426 vectors.

## Evidence

**Reproduced first**, by `a_warmed_steps_hand_out_asks_the_allocator_for_nothing` (`shoal-core/src/server/shard/scan.rs`,
new), on the tree at `b37d9285` with only the hand-out moved out of `read_ordered` into a function of its own
(`hand_out`), unchanged, and a test constructor for `RangeRead`. It hands a range of 256 entries of a sensor's shape out
eight steps over, every chunk that fills serialized, then counts what four more steps' hand-outs allocate on the test
binary's counting allocator ([item 353](capture-allocations.md)):

```text
running 1 test
test server::shard::scan::tests::a_warmed_steps_hand_out_asks_the_allocator_for_nothing ... FAILED
failures:
---- server::shard::scan::tests::a_warmed_steps_hand_out_asks_the_allocator_for_nothing stdout ----
thread 'server::shard::scan::tests::a_warmed_steps_hand_out_asks_the_allocator_for_nothing' (3079978) panicked at shoal-core/src/server/shard/scan.rs:3758:13:
assertion `left == right` failed: a step's hand-out of 256 entries into a chunk of 622 allocated 1031 times
  left: 1031
 right: 0
```

1,031 is four allocations an entry and the seven doublings of the chunk's vector after a placement took it.

**Measured** (2026-11-26) by item 450's timing, `what_an_index_step_costs` (release, europa, `taskset -c 12-15`, which
placed its client alone, its two shards on cpus 16 and 1 beside the tmdb node's executors
([Resolved #472](timings-placed-off-pinned-cores.md); the figures stand as europa's), the
governor at powersave, the index on the Optane, locked memory unlimited, the host's tmdb node up), each run three reads
of a sensor's 50,000 days in pages of 4,096 resident in the index's delta and three after a restart. The two trees'
release builds ran in the order before, after, after, before, twice: four runs a side, 7 s each, the load average 2.6
to 5.1:

| Read, 12 a side | Tree | Index steps a read | Mean step by the wall, µs | Mean step on its own cpu, µs | Past 100 µs on their own cpu (all 12) | Longest by the wall, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Resident | before (`b37d9285`) | 331 to 333 | 31.9 to 34.2 | 31.4 to 33.6 | 0 | 79.8 to 97.2 |
| Resident | after | 331 to 332 | 16.4 to 20.0 | 15.9 to 18.4 | 0 | 84.8 to 138.8 |
| After a restart | before | 331 to 772 | 12.5 to 31.3 | 11.8 to 28.5 | 0 | 116.8 to 181.8 |
| After a restart | after | 331 to 754 | 7.8 to 22.7 | 6.8 to 18.5 | 0 | 105.8 to 336.4 |

The resident means are disjoint: a step's own cpu about halved. Neither tree passed 100 µs on its own cpu in these 48
reads. The longest holds by the wall that did are past it by the wall alone, switched out inside them: the timing's
own client threads share cpus 12 to 15 with the node's shards.

**What each hold was.** A throwaway print, not kept, of every index hold's own cpu and its hand-out's (the thread's
cpu clock read around the hand-out), the same eight runs in the same order again:

| Tree | Holds | Mean on its own cpu, µs | 99th, µs | 99.9th, µs | Longest, µs | Past 100 µs on their own cpu |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| before | 9,971 | 23.6 | 57.5 | 75.6 | 155.4 | 6 |
| after | 9,940 | 14.2 | 38.9 | 59.4 | 101.7 | 2 |

| A hold that read a range and handed out 256 entries | before (3,066) | after (3,071) |
| --- | ---: | ---: |
| The hold on its own cpu, mean, µs | 39.7 | 24.2 |
| Its hand-out, mean, µs | 19.7 | 3.2 |
| Its hand-out, 99th, µs | 31.2 | 7.7 |
| Its hand-out, longest, µs | 100.9 | 25.3 |
| The rest, its range read, mean, µs | 20.0 | 21.1 |
| A chunk's placement, mean and longest, µs (1,776 a side) | 21.2, 59.9 | 9.2, 35.4 |

- **The hand-out is a sixth of what it was**, and a chunk's placement less than half, its root serialized from the
  chunk's buffers with nothing to free after it.
- **The range read is unchanged**, about 20 µs. Before, four of the six holds past 100 µs were held mostly by their
  hand-out (57.5 to 100.9 µs of it); two were held by their range read (a hand-out of 16.0 and 17.1 µs), one with 35
  minor faults.
- **The two holds still past 100 µs** (100.1 and 101.7 µs) each spent 6 to 8 µs handing out, so the rest was its range
  read. Both fell in a run's first resident read, one with 32 minor faults and the other with none. Every later read
  of either kind held its core 59.1 µs at most, and a pool's first read after its restart 87.8 µs at most. They are
  filed as [item 462](ordered-range-copy-held-to-its-answer.md).

The lab's Zen1 hosts are slower than europa.

## The fix

**A chunk keeps its entries back to back** (`OrderedChunks`, `shoal-core/src/server/tables/walk/ordered.rs`), as the
index's range read keeps them: their encodings in one buffer and where each ends in another, their covers the same,
and their partitions' identities. `push(encoding, id, cover)` copies an entry's bytes from where the range holds them.
A chunk's serialization clears every buffer and takes none, so the next chunk fills what the last left.

**A chunk's root is archived from those buffers** by two shapes of its own: `EntryRef`, an entry's encoding and cover
borrowed beside its identity, whose archived form is `ArchivedOrderedEntry`, and `ChunkRef`, the chunk and its groups,
whose archived form is `ArchivedGetRows<OrderedEntry>`. Each writes its fields' bytes in the order rkyv's derive of
`OrderedEntry` and `GetRows` writes them (`ArchivedVec::serialize_from_slice` and `serialize_from_iter`) and resolves
them into the archived type's fields (`munge`), so its bytes are an owned chunk's; `a_chunks_root_is_never_grown`
compares them. The groups are a kept buffer too, filled at serialization. They are written by hand: rkyv's derive
with `as` and `with` puts the wrappers in its where-clauses, which stops the compiler from seeing their archived types.

**The page's place is taken once a step** (`hand_out`, `cover_to`, `shoal-core/src/server/shard/scan.rs`): the hand-out
moves `covered` to the last entry it handed out after its loop, into the buffer `covered` already holds, and `read_on`
does the same. `gathered` and `placed` are gone: a chunk keeps the last encoding of the chunk last serialized and makes
it the last its page's body holds once it is placed (`OrderedChunks::placed_last`), where a page whose later entries
were let go ends.

**No clock read an entry.** The per-entry check is the page's rows, answer bytes and work (`ordered_limit`); the
deadline is read by `ordered_bound` at every step's start, as it was, so a page ends at most a step later than it did.
Whether a second's wait for the devices ended the page is read once before the hand-out, since nothing in it moves it.

`OrderedEntry::weight_of` (`shoal-proto/src/shared/ordered.rs`) is an entry's weight from its two lengths, which
`weight` reads too, so a shard weighs an entry it never makes. No archived byte moved, and `ORDERED_LAYOUT_VERSION`
stays.

## Alternatives rejected

- **Halving a step's entries**, the item's other direction. It would halve the hand-out and the range read alike, at
  twice the range reads and steps a page. The hand-out alone was most of the excess, and its fix leaves a range step at
  24 µs on average; the range read's cold first read is [item 462](ordered-range-copy-held-to-its-answer.md)'s.
- **A bulk copy of a range's slices**, every entry from the start to the first bound met copied in one
  `extend_from_slice` a buffer. It needs each bound reckoned ahead of the copy, and a copy of 256 entries' bytes is not
  where the hand-out's time went: at 3.2 µs a step the loop is no longer worth it.
- **The clock read every few entries**, as an encode step's copy reads it every fourth row. A step's hand-out is now
  a few microseconds against a page's deadline of seconds, so a read at each step's start bounds it as well.
- **The entries kept as `OrderedEntry`s in a vector kept from chunk to chunk.** It would stop the regrowth but not the
  two allocations an entry, nor the 1,426 frees a placement made.
- **The shapes derived with `#[rkyv(as = ..)]` and `with` wrappers.** The derive's where-clauses name each wrapper's
  `ArchiveWith`, and a where-clause in scope keeps the compiler from normalizing its archived type to the target's
  field, so the derived `resolve` does not typecheck.

## Invariants to uphold

- **A step whose chunks have held as many entries before asks the allocator for nothing.** A chunk's buffers are
  cleared at its serialization and never taken, and the page's place is copied into the buffer it holds. Taking a
  buffer (`mem::take`), making an owned entry, or copying the place an entry brings the allocations back;
  `a_warmed_steps_hand_out_asks_the_allocator_for_nothing` fails.
- **A chunk's root is the bytes owned entries' would be.** `EntryRef` and `ChunkRef` keep an `OrderedEntry`'s and a
  `GetRows`'s fields, in their order, writing the out-of-line bytes in that order. A field added to `OrderedEntry` or
  `GetRows` must be added to its shape, or `a_chunks_root_is_never_grown` fails; and a change to those bytes moves
  `ORDERED_LAYOUT_VERSION` as before.
- **The page's place is taken before any range read overwrites the range**: once at the end of each hand-out, and by
  `read_on` before the next step reads. A place kept as an index into the range would name the next range's entry.
- **The last entry a page's body holds is the chunks'**, moved only once a chunk is placed, so a shed or failed chunk
  leaves the page where its body ends.
- **A page's deadline is read at every step's start**, so a step is the most a page outlives it by; a step that does
  more than hand out a range's entries reads it again.

## Still open

- ~~**A pool's first ordered range read can still pass 100 µs on its own cpu**, its range read's own work while the
  process is cold, twice in 24 reads on europa~~ Resolved since by
  [Resolved #462](ordered-range-copy-held-to-its-answer.md): the range read copied 1,280 entries of each delta map to
  answer 256, and now copies what it can answer.
- ~~**No lab figure.** The Zen1 hosts are slower than europa;
  [M27's exit again](../../future-work/scans/m27-exit.md#before-m27-is-delivered) reads the index steps on the lab.~~
  **Read on the lab** by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps) (2026-11-28): a step of 256 entries holds a Zen1
  core past 100 µs on its own cpu in 0.35% to 1.9% of an ordered read's index steps, europa's under 0.015%
  ([item 468](../resolved/ordered-index-steps-by-their-cost.md)). **Resolved** by [#468](ordered-index-steps-by-their-cost.md): the step's range read, not its hand-out, held the core, its merge searching every run's page for every entry it took, and a step now takes what 50 µs holds at what a key has cost.
- ~~**Each page's buffers start empty**: a page's `RangeRead` and `OrderedChunks` are its own, so each page's first steps
  grow them. A shard's thread could keep them from page to page, as a capture's are
  ([F136](../../features/capture-allocates-nothing.md)), which item 462 may want.~~ Since
  [Resolved #462](ordered-range-copy-held-to-its-answer.md) a shard's thread keeps them (`OrderedScratch`), so only a
  shard's first page grows them.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_warmed_steps_hand_out_asks_the_allocator_for_nothing` (`shoal-core/src/server/shard/scan.rs`) | A step's hand-out of 256 entries allocates: an owned entry made, a buffer taken at a chunk's serialization, or the page's place copied an entry (1,031 times before the fix) |
| `a_warmed_chunk_allocates_only_its_root` (`shoal-core/src/server/tables/walk/ordered.rs`) | A warmed chunk's entries allocate as they are gathered, or its serialization allocates more than its root |
| `a_chunks_root_is_never_grown` (`ordered.rs`) | A root archived from the chunk's buffers differs from an owned chunk's bytes, its size is reckoned short, or its buffer grows, for one entry, an empty cover, every padding, and a chunk whose buffers held other entries before |
| `an_ordered_entrys_bytes_are_pinned` (`shoal-proto/src/shared/ordered.rs`) | An entry's chunk archives to other bytes |
| `a_chunks_placement_is_a_step_of_its_own`, `an_ordered_page_of_entries_is_counted_with_its_index_steps` (`shoal/tests/ordered_steps.rs`) | A page's entries are not handed out once each, a chunk not one chunk, or a page's steps not counted |
| `an_ordered_page_hands_out_a_placement_values_entries_in_order`, `an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row` and the rest of `ordered_pages.rs`, `ordered_page_sheds.rs` | A page's entries out of order, its position not the last it covered, or a shed page past its body's end |
| `what_an_index_step_costs` (`ordered_steps.rs`, ignored) | A timing: what an index step holds its core for, resident and after a restart |

## Related

- [Resolved #455](ordered-chunks-placed-apart.md), whose attribution found it, and whose alternatives this takes up.
- [Item 450](ordered-index-steps-counted.md), whose figures and timing measure it.
- [F166](../../features/ordered-pages.md), the ordered page and its chunks.
- [F136](../../features/capture-allocates-nothing.md) and [item 353](capture-allocations.md), a capture's step held to
  no allocation the same way, and the counting allocator.
- [Resolved #462](ordered-range-copy-held-to-its-answer.md), the
  range read left past the bound on a cold first read, and the page's buffers kept by its shard.
