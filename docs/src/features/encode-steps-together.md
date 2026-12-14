# F137. Small partitions together in an encode step

A planned walk page encodes each resident partition in a step of its shard's loop: a message on the
loop's channel, a dispatch, a fresh lookup of the key and an answer. Since
[F124](scan-page-planned.md) every resident partition was a step of its own, however small. A page of a
thousand one-row partitions made a thousand round trips through its loop, where a capture made one
step. A scan's step also waits for the second inbox's idle time, and a driver's is taken in order with
whatever the loop has queued, so each round trip waited behind the loop's other work.

Now a partition's first step also asks for the small planned partitions after it. Each is looked up
fresh and taken whole, or left for a step of its own. Every bound a step had still holds: its bytes,
its rows, its copy's deadline.

## Context

[O145](../appendix/optimizations.md#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each)
was filed while [F129](drivers-on-the-rebuilt-walk.md) was built (2026-10-31), argued from the source.
M23's exit found the drivers' figures no worse, so it was not M23's, and it is one of the scans plan's
[After M23, optional](../future-work/scans/whats-left-todo.md#the-whole-plan) boxes, built with the
others on 2026-11-08. Its benchmark is X17's `Keyword` scan, whose resident overlays are written into
by a paced stream of inserts, and the drivers' figures beside the reference cell.

Two resolved items shape what a step may hold. [Item 350](../appendix/resolved/encode-copy-deadline.md)
bounds a step's copy at 25 µs of its loop and takes a partition whole and uncopied only within 64 rows,
since nothing can cut that path. [Item 372](../appendix/resolved/encode-cost-relearned.md) requires that
no table's learned cost a row can stop being taught. Both are kept, below.

## What it does

### The page's ask

- **A partition's first step asks for the planned partitions after it in the page's capture**
  (`PendingWalk::batch_keys`, `tables/walk.rs`), skipping shadows, while they are small:
  - their estimates, as their table counted them, together within a step's 64 KiB, each within it;
  - at most `ENCODE_KEYS` (64);
  - no more keys than the page may still hand out (its limit less what it handed out).

  A partition larger than a step is asked alone, as before, and taken in pieces.
- **A step that continues a partition asks for it alone**, from the last piece's cursor.
- **One step's bytes are drawn before it is asked**, and trued up once it answers against what all its
  answers hold, a shared partition's records included.
- **Answers past the first wait in key order** (`PendingWalk::encoded`) for the merge to reach their
  partitions. There each is handled as its own step's answer would have been: a whole or shared one
  handed out, an overlay folded over its archive as the map holds it then, one resident no longer read
  from its archive as the map holds it then. Since
  [O189](../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows),
  an answer that needs no fold (whole, shared, a shadow, or a row held to the page's filter) is taken
  as it stands (`held_capture`), with no step's future made for it; the rest go through
  `encode_in_steps` as before. The answers' deque is reserved for a step's answers at once.

### The shard's step

- **One table call a step** (`ShoalDatabase::encode_tablet`, generated beside `walk_tablet`, into each
  table's `encode_batch`), where a step used to build a whole page of one key and take it apart. Since
  [O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
  a step whose page carries its spec is dispatched by the spec's projection to `encode_batch_as::<P>`, which an
  unsorted table's steps hold each loaded row to. The
  answers go into a vector the page made with room for them, so the step allocates no container on
  its loop.
- **`encode_batch`** (`tables/walk.rs`) is the rule both table kinds keep:
  - **the first key is today's step**: whole if it fits an uncut step, shared if held as its archive's
    bytes, else its rows past the last piece's; a piece with rows to come ends the step;
  - **every key after it is taken whole or left**, never cut (`EncodeFit`): a loaded partition only if
    its bytes, by its table's count, fit what is left of 64 KiB and its rows fit what is left of the
    rows an uncut step may take, `min(rows_of, ENCODE_ROWS_WHOLE)`; a shared one only if its records
    fit the bytes left; a shadow, or a key resident no longer, always, at no cost;
  - ~~**no key starts once the copy's deadline has passed**~~ **no key starts once the copy's deadline
    has passed and three more rows were taken** (`ENCODE_COPY_TIME`, 25 µs from the step's start), whatever
    room is left: since [O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) the clock is read before a key only once four rows were taken since
    its last read, as a piece's copy reads it (`PIECE_CLOCK_ROWS`), each key counted as one row at least;
  - **the first key that does not fit ends the step**, marked `held_by_rows` if its rows were why.
- **The step is counted once**, its keys the keys it answered, so a node's figures still count every
  partition's key and rows once.
- **Every partition the step copies is written through one serializer for the step** (`StepSerializer`,
  [O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)): its thread's arena and one sharing map held for the whole step, and each partition
  written into a buffer reserved at its counted size, never grown from empty as `rkyv::to_bytes` grows one.
  Its bytes are `to_bytes`'s. Since
  [O202](../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) that buffer is room
  its thread kept from an earlier copy, of its size class (`StepCopy`), given back when the page is done with it.
- **A step teaches over every row it encoded** (`EncodeCosts::learn`), each key's lookup inside its cost
  a row. A step whose rows allowance ended it teaches however few rows it took.
- **A step that could not encode answers its first key as resident no longer**, so its archive is read
  as the map holds it, as a failed step of one key did. It never answers nothing, which the page would
  ask again for ever.

## Design choices

- **Later keys are taken whole or not at all.** A partition cut to fit the room left after small ones
  would be taken in pieces and folded where one step of its own takes it whole and uncopied. A
  partition the step cannot hold whole is the next step's first.
- **The bounds are the step's, not each key's.** Every bound item 347, item 350 and F126 put on a step
  is put on the step's sum: 64 KiB of bytes, the rows its table's cost allows, the 64 rows an uncut
  step may take, the copy's deadline. A step of several partitions holds its loop no longer than a step
  of one large one did.
- **The page bounds what it asks by estimates; the shard by what it finds.** The page cannot know a
  partition's rows, and its estimates may be stale by the step. The shard judges each key as it finds
  it, so a partition that grew since the plan is left, not cut.
- **Answers wait for the merge.** A partition is handed out where the merge reaches it in key order,
  between archived ones, so its answer is held until then. Its archive, if it needs one, is read as the
  map holds it after its step, as W5's third fact requires.
- **A batch's rows teach.** A batch the rows allowance ended is a step that took every row it was let
  take, item 372's case: a cost too high otherwise holds batches of small partitions to a few keys for
  the shard's life. Batches not held by rows still teach only from eight rows, so a few lookups never
  stand in for a row's cost.

## Alternatives rejected

- **A `walk_tablet` per key inside one step.** Each call builds a page of one key: a deque, an `Rc`, a
  cursor's clone, made and freed inside the step's clock, the allocator's events item 353 took out of a
  capture.
- **Only one-key steps teach.** A table whose first steps were slow would be held to a few keys a step
  and never taught again: item 372's defect, back for batches.
- **The page bounds the rows.** It cannot see them; only the shard can.
- **Encoding every planned partition of a page in its capture's step.** That is the capture F124
  replaced, a page's whole resident bytes copied in one step. Since [O205](../appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) a scan page's capture step does
  encode its small tablets' planned partitions, but only within this step's bound summed over the step, every
  partition whole or left, so a tablet of a row or two takes no encode step of its own.

## Limitations

- **A batch's cost a row includes each key's lookup**, so a table of small partitions learns a higher
  cost a row than its rows alone cost. That errs toward smaller steps.
- **An answer held for the merge is a page's until it is handed out.** A page that ends short, shed or
  paced out, throws away the answers it held, encoded for nothing; its draw held them meanwhile.
- **The page's estimates can be stale.** A partition that grew past what the plan saw ends a batch
  early, and is taken in a step of its own.
- **A partition is encoded earlier than the merge reaches it**, within the same page. Its value is still
  one it held during the page, from a fresh lookup at its step, which is what a scan sees of any
  partition.

## Invariants to uphold

- **A step takes no more than 64 KiB and a row of its partitions together**, no more rows than its
  table's cost allows, no more than 64 rows uncut, and ~~**starts no partition past its copy's deadline**~~
  **starts no partition once three rows were taken past its copy's deadline** ([O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)).
- **Every partition after a step's first is taken whole or left, never cut**, and a step that continues
  a partition, or leaves rows of one to come, takes nothing else.
- **Every key a step answers is a fresh lookup at that step**, answered in key order, the first always.
- **A held answer is handled as its own step's would be**, its archive read as the map holds it when
  the merge reaches it, never before its step.
- **A step its rows allowance ended teaches however few rows it took**, and one that encoded no row
  never teaches.

## Performance

**In process** (`cargo test`, europa, debug builds): 200 one-row partitions of a sorted table, resident,
at a row cost said to be a microsecond and a copy deadline of a second, are encoded in 7 steps, where
they took 200, about 29 a step, bound by a step's bytes at about 2.2 KB a partition as the table counts
it. Every partition's key and row are counted once, and the page hands out what a page captured whole
does. In a debug build the copy's 25 µs deadline holds a step to about six whole captures; a release
build takes several times that.

**On the lab** (2026-11-08, O145's A/B, four rounds a side, `shoal-spike-scan/results/o145/`), a full scan of
`Keyword` beside the cell on M23's side cluster took 0.72 encode steps a resident partition, 0.66 to 0.87,
where F136's build took 1.33, 1.20 to 1.39, the ranges disjoint: a step took 1.6 to 1.8 partitions and 21 to
27 rows. A `Keyword` partition is 11 to 18 rows on average, so a step reaches its rows allowance after one
or two, long before 64 keys or 64 KiB. Its encode wall a resident partition fell from 24.0 µs to 16.3, the
ranges overlapping, and the scan's rate, the node's cpu a partition and the cell's inserts and read tail
did not move past their noise. The drivers' rounds beside a device failed, a deep scrub and a drain
(`shoal-spike-scan/results/o145-drivers/`) were no worse. The tables are on
[O145](../appendix/optimizations.md#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each).

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_later_partition_is_taken_whole_or_left` | `shoal-core/src/server/tables/walk.rs` | A later partition is cut to fit, taken past 64 KiB together, a shared one's records not counted, or a key resident no longer ends the step |
| `a_step_its_rows_ended_says_so` | `shoal-core/src/server/tables/walk.rs` | A step its rows allowance ended does not say so, or one its bytes ended does |
| `a_partition_in_pieces_is_taken_alone` | `shoal-core/src/server/tables/walk.rs` | A step continuing a partition, or one whose first answer leaves rows to come, takes another partition |
| `no_later_partition_starts_three_rows_past_the_copys_deadline` (`no_later_partition_starts_past_the_copys_deadline` before O188) | `shoal-core/src/server/tables/walk.rs` | A partition starts once three rows were taken past the copy's deadline, or a run of shared partitions never reads the clock |
| `a_step_allocates_once_a_row` | `shoal-core/src/server/tables/walk.rs` | A step of loaded rows allocates more than once a row ([O188](../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)) |
| `a_batch_its_rows_ended_teaches_however_few_it_took` | `shoal-core/src/server/shard/walk.rs` | Item 372 for batches: a batch held by its rows teaches nothing, or a batch of no rows divides by zero |
| `small_planned_partitions_are_encoded_several_to_a_step` | `shoal/tests/scan_encodes.rs` | Small partitions take a step each, a key or a row is counted twice, or a page hands out otherwise than a page captured whole |
| `a_large_partition_among_small_ones_is_taken_alone_in_pieces` | `shoal/tests/scan_encodes.rs` | A large partition after small ones is cut into a step that took them, or is handed out otherwise |
| `every_walk_test_passes_on_the_rebuilt_engine` | `shoal/tests/tablet_walk.rs` | A driver's rewritten partitions take a step each again |
| `a_nodes_walk_pages_are_counted_by_class` | `shoal/tests/cluster_fixture.rs` | A node's figures count a batched step's keys or rows otherwise than once a partition |

## Related

[F124](scan-page-planned.md), which planned a page's resident partitions; [F126](encodes-in-steps.md),
whose bounds a step keeps; [F129](drivers-on-the-rebuilt-walk.md), whose drivers' pages take the same
steps; [F130](loop-steps-by-kind.md), which counts them; [F136](capture-allocates-nothing.md), built
beside it; [item 347](../appendix/resolved/encode-steps-by-rows.md),
[item 350](../appendix/resolved/encode-copy-deadline.md) and
[item 372](../appendix/resolved/encode-cost-relearned.md), whose rules it keeps.
[O174](../appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)
took a page's small tablets several to a capture step as this takes small partitions several to an encode
step, its bound this step's; [O205](../appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)
~~would take~~ took their encode steps into that capture, within this step's bound summed over the step.
