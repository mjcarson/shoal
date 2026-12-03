# O188's A/B/C: a resident partition's encode step on its loop

Written 2026-12-03. Nothing had yet run in release, and neither candidate was built.

## What is being tested

[O188](../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
was found by [X42](../../../docs/src/future-work/scans/scan-executors-priced.md). In process on europa, a resident
scan's loop steps, its captures and its encode steps together, cost 518 to 549 ns of their loops' own cpu a row. That
is about half of what the scan cost its shards' threads. The table held 200,000 rows of about a kibibyte, each its own
partition.

**The tree today (side A).** An encode step (`Shard::encode_step`) does three things for each planned key of one
tablet, up to 64 rows and 64 KiB:

1. **It looks the key up again.** The tablet's map is a std `HashMap<u64, MaybeLoaded>`, hashed by SipHash, and a
   loaded partition is boxed.
2. **It serializes the whole typed row** with `rkyv::to_bytes` (`UnsortedTable::walk_row`). The `AlignedVec` grows
   from empty by powers of two. A kibibyte row's title, then its body, then its root take three allocations, and the
   body is copied once more at the root's growth.
3. **It reads `Instant::now()`** for the copy's deadline (`walk.rs::encode_batch`), once a key after the first.

A filtered scan keeps one row in a hundred, and a projected one keeps each row's title alone. Both still have every
whole row serialized on the loop, since the page's task filters and projects it (W5).

**Side B, the same output made cheaper.** As the profile and the user's checkpoint leave it:

- each loaded row is serialized into a buffer reserved at its counted size, so it is allocated once and never copied
  again;
- the copy deadline's clock is read every fourth row, not every key, as a piece's copy reads it (item 350);
- if the allocator still dominates, one buffer a step for every whole row it takes.

**Side C, the filter and the projection on the loop.** Side B, and on an unsorted table's page in rows:

- a loaded row the scan's filter drops is answered as dropped: it hides its archive and hands nothing out, and it is
  still counted as read;
- a kept row of a projected page is answered as its projection, serialized at its size.

**The harness.** `what_an_encode_step_costs` (`shoal/tests/scan_cpu.rs`, ignored):

- **The tables.** One shard. Unsorted items of 64 B and of 1 KiB bodies, 200,000 of each, one a partition. Beside the
  kibibyte items, 200,000 sorted events of 1 KiB, a hundred a partition: O188's "table of many rows a partition".
- **The ways.** Every row is resident. Each table is scanned whole through the client:
  - the items in rows, filtered to one kind in a hundred, projected to the title, and summed;
  - the events in rows and filtered.
- **The figures.** Three runs a way, a JSON line a run. Each line has the captures and the encode steps apart: steps,
  own cpu, keys, rows and bytes. It also has an encode step's keys and its cpu a key, beside the pages' merges and
  tasks, the shard thread's cpu, the client's, and the wall time.

**What a debug run on side A showed** (3,000 rows a table). Every way handed out what it should, every row from
memory. An encode step took 1.4 keys of the items. A step takes the keys of one tablet, and a table has 4,096 tablets,
so 3,000 rows lie fewer than one a tablet. At 200,000 rows a tablet holds about 49, so a step holds up to 49 keys.
Each events' step took one key, as a partition of a hundred kibibyte rows is larger than a step's 64 KiB.

## The decision rules

The plan was approved by the user before any side ran. **The choice between B, C and neither is the user's,** made
on the figures. Each rule says only whether a side may be chosen:

1. **B is eligible** if both hold:
   - a resident scan in rows of kibibyte items costs less encode cpu a row than on side A, the ranges disjoint
     (`encode-cpu-rows-kib`);
   - no way is slower than side A beyond its ranges, by its shard's cpu a row, its client's cpu a row or its wall
     time.
2. **C is eligible** if both hold:
   - the filtered and projected scans of kibibyte items cost less encode cpu a row than on side B, the ranges
     disjoint (`encode-cpu-filtered-kib`, `encode-cpu-projected-kib`);
   - no way is slower than side A beyond its ranges, by the same three figures.

Titan's arms are reported, not judged: the cell's read p99 beside each resident arm, and the node's cpu a row.

## In process

**Where.** On europa, in release, each side built as one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`), as
decided for O175 to O177.

- The shard is on cpu 8 (`SHOAL_O188_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14.
- Storage is on the Optane, with the tmdb node stopped and reef.service never touched.
- Four rounds a side, in the order A B C C B A B C A A C B.
- A round's figure is the median of its three runs.

## Predictions

**Side A**, before the profile:

1. **The captures and the encodes split the loop's steps about 1 to 3.** A capture of a resident tablet names each
   partition by its estimate and copies nothing, about 100 to 150 ns a row. The encode steps of kibibyte items cost
   380 to 450 ns a row. The sum is near X42's 518 to 549.
2. **An encode step holds 45 to 49 keys** of either size of item: a tablet's rows, under 64 rows and 64 KiB.
3. **Kibibyte items: every way's encode cpu a row is within a tenth of the rows way's.** Every way serializes every
   whole row; a sum is no different.
4. **64 B items: the encode cpu a row is 50 to 70% of the kibibyte items'.** The lookup and its misses are the same,
   and the copy and the allocations are smaller.
5. **The events cost 250 to 500 ns a row in their encode steps.** Each step is one key, a piece of rows copied into a
   partition of their own and then serialized. The step's fixed costs are spread over its rows.
6. **The profile of a kibibyte item's encode step:**
   - the serialization and its copies, 25 to 40%;
   - the allocator, its allocations and its frees, 20 to 30%;
   - the lookup, its hash and its probe, 10 to 20%;
   - the deadline's clock, 3 to 6%;
   - the step's own clocks and counts, under 3%.

**Side B, against A:**

7. **Kibibyte items: encode cpu a row 15 to 30% lower in every way, disjoint.** Rule 1's first clause is expected to
   hold. The reservation saves two allocations, two frees and a copy of the body; the clock every fourth row saves
   three reads in four.
8. **64 B items: 5 to 15% lower,** possibly within the ranges. There is less to save in a small row.
9. **The events: within side A's ranges.** A piece's copy reads its clock every fourth row already. A piece is
   serialized from a partition the step built, which the reservation reaches if its size is known.
10. **The shard's cpu a row falls by about the encode's saving,** about 60 to 120 ns of kibibyte items' 1,100 to
    1,600. The merges, the tasks and the client are unchanged. Rule 1's second clause is expected to hold.

**Side C, against B:**

11. **Filtered kibibyte items: encode cpu a row 60 to 80% lower, disjoint.** Ninety-nine rows in a hundred are judged
    on the loop and never serialized. The lookup, the filter and the dropped answer remain.
12. **Projected kibibyte items: 40 to 60% lower, disjoint.** Each row's title is built and serialized, about 30 bytes
    rather than a kibibyte. The lookup and an allocation remain.
13. **The page's task costs less on both:** filtered, it reads 1% of the rows; projected, it validates small records.
    The shard's cpu a row of a filtered scan falls 30 to 50% against A.
14. **Rows, summed and the events: within side B's ranges.** C does not change them.
15. **Every run on every side hands out the same rows,** and the same pages for each way.
