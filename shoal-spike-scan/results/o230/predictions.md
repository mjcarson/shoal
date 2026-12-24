# O230's attribution: what empties the pages a paced scan's shards hand back

Written 2026-12-23, before any round of the run it predicts.

[O230](../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps)
was filed from [O202's run](../o202/README.md) on titan (2026-12-13). A resident scan in rows paced to 25% of the link
made its shards call `madvise(MADV_DONTNEED)` 26.1 [25.0, 28.3] times a second against 21.1 [9.0, 23.4] beside an
unpaced scan, and fault 2,354 times a second against 1,106. Its encode steps took none of it any more. That run's
node ran at mimalloc's own setting beside its purge delay.

## What has changed since O202's run

- **Every deployed node's allocator** has spent its purges from a 50 µs budget since 2026-12-19
  ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget),
  `MIMALLOC_PURGE_BUDGET=50`). It has also collected a thread's whole heap only every 1,000,000 slow allocations
  ([O194](../../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations),
  `MIMALLOC_GENERIC_COLLECT=1000000`), which every node took earlier. Both were decided with the user to run here
  (`ALLOC=node`), so this run's figures stand on their own and are not read against O202's.
- **The tree** is 7aa7b930, 132 commits after O202's record, among them O219's purge budget, O224's step budget, and
  O228's and O229's pieces.

## The run

M24's exit harness in its pace sweep (`m24-exit-lab.sh`, `PACE_ONLY=1`, `ALLOC=node`), two rounds, one build
(7aa7b930, znver1, `-C force-frame-pointers=yes`, mimalloc's C with `-fno-omit-frame-pointer`), the product's node
(`m24-node`, five shards, 6 GiB) on titan, a million resident tagged rows of about a kibibyte, and the reference cell
beside a scan of them in rows from europa:

- `none` and `p25`: unpaced and paced to 25%, traced by `o180-alloc.bt` and counted by `perf stat`;
- `nonef` and `p25f`: the same two, traced by `o230-frees.bt` (`freestrace=1`). Its probes cost every free
  across threads, every retired page and every page handed back a stack walk, so these arms' purge counts are
  not read.

`frees-report.py` sums the frees traces over each scan's window, by kind, block size and family of frames.
`m24-exit-report.py` writes the harness's own report and `arms.json`.

## Predictions

1. **The gap holds at the node's setting.** `p25`'s `MADV_DONTNEED` calls and faults a second lie above `none`'s
   medians. If they lie within or under `none`'s range, O230's criterion is met at the node's setting with nothing
   built: the run stops there, as decided.
2. **The roots' block size empties most.** Of what `p25f` hands back to its segments beyond `nonef`, the largest
   block size is the chunk roots' (81,920 B, a root of a step's 64 KiB and the row that ended it, in medium pages of
   512 KiB). If another block size empties more, the run stops and reports it before anything is built.
3. **The roots go back through retired pages, not through another thread's frees.** At the collection's ceiling, a
   page another thread's frees emptied is collected and used again by its own thread's next allocation of its size.
   So few such pages are handed back. The roots that empty pages are those the connection's shard read itself and
   freed after its paced write, retired by a free whose stack is the writer's drop of a range.
4. **Across threads the roots lead.** The bytes freed across threads beside `p25f` are led by the writer's drop of a
   range ([`RangeParts`](code:shoal-core/src/server/objects/range.rs::RangeParts), [`ChunkBytes`](code:shoal-proto/src/shared/protocol/peer/chunk.rs::ChunkBytes)), at about four in five of a scan's chunk roots, the shards but the
   connection's own.

## How each is read

- 1: `m24-exit-report.py`'s alloc table, `p25` against `none`, each the median of its two rounds with its range.
- 2 and 3: `frees-report.py`'s "emptied back to their segment" by block size and by family, `p25f` less `nonef`, and
  its heaviest stacks.
- 4: its "freed across threads" by family.

The gate (decided with the user): step 3 of O230's plan, the roots taken from and given back to their shard's room,
is built only if 1 and 2 hold, and the roots' frees come from the writer's drop of a range, by 3 or 4.


# O230's A/B: a chunk's root in room its shard's thread keeps

Written 2026-12-24, after the attribution above and before any round of the A/B.

## What the attribution found, against its predictions

Two rounds on titan at the node's allocator setting (`../../../../shoal-benchmarks/shoal-spike-scan/results/o230/attribution`;
the record is [README.md](README.md)):

1. **Held.** `p25`'s `MADV_DONTNEED` a second 35.6 [30.4, 40.8] against `none`'s 13.3 [3.6, 22.9], and its faults a
   second 2,374 [2,326, 2,422] against 1,000 [490, 1,511], both disjoint.
2. **Held, at another block size.** The roots' block size is mimalloc's 65,536 B bin, not 81,920: a root holds a
   step's 64 KiB at most. It was 19.2 [18.2, 20.2] of the 23.2 MiB a second `p25f` emptied back to its segments
   (83%). `nonef` empties more of every block size a second, since it moves the rows 3.6 times as fast, so "beyond
   `nonef`" was read as the share of what `p25f` empties.
3. **Wrong.** The 65,536 B blocks went back both ways: 25.3 MiB a second retired by their own thread's free (among
   them the connection's own shard's roots, 8.2, and the root's buffer grown by its serializer, 4.2) and 21.6 freed
   across threads.
4. **Held.** 22.4 of the 24.4 MiB a second freed across threads beside `p25f` was the writer's drop of a range
   (`drop_glue<RangeParts>` in `client_tx_relay`), at the roots' block size.

The gate opened, and step 3 was built: 535863a2, [`KeptRoot`](code:shoal-core/src/server/tables/walk/kept_roots.rs::KeptRoot) (`shoal-core/src/server/tables/walk/kept_roots.rs`).

**Side B moved to 44fa9d44 before any round.** The A/B's first quick pass (`target/lab/o230-ab/captures-quick-535863a2`)
found 535863a2's side still freeing the roots' block size across threads as side A did. One round of 535863a2
traced with frame pointers (`../shoal-benchmarks/shoal-spike-scan/results/o230/side-b-frees`) named why: a root was
reserved at its size in line, which counts only its rows' archived shapes, so a chunk of the lab's kibibyte rows
held out of line asked for a few kibibytes. rkyv grew it a doubling at a time to 64 KiB (75 MiB of pages retired a
second), and it went home filed under the step's class, which no root asked for again. A thread's room filled to
its bound and refused every root after it. 44fa9d44 reserves a root at what its rows hold, up to a step's bytes
([`Gathering::root_room`](code:shoal-core/src/server/tables/walk/rows.rs::Gathering::root_room)), and takes the smallest kept room that holds it. Its quick pass emptied none of that
block size. The predictions below were written for 535863a2 and stand for 44fa9d44 unchanged.

## The A/B

M24's exit harness in its pace sweep with sides (`AB_ORDER="A B"`, `PACE_ONLY=1`, `ALLOC=node`), four rounds, the order
of the sides rotated by round. Side A is b682c74d (the tree before O230's code), side B 44fa9d44. Each is built
with znver1 and one codegen unit, with no frame pointers. The arms are `none` and `p25` (traced by
`o180-alloc.bt`, counted by `perf stat`) and `p25f` (traced by `o230-frees.bt`, its block sizes read and its
stacks not), and the control, the cell alone.

## Predictions

1. **B's paced scan purges and faults no more than B's unpaced scan.** B's `p25` `MADV_DONTNEED` a second falls
   below 10, from A's 30 or more, its median within or under B's `none` range, and its faults a second to within
   B's `none` range. That is O230's criterion 1.
2. **The roots' block size stops emptying.** In `p25f`, side B's 65,536 B emptied back to its segments falls below
   2 MiB a second, from A's 18 or more, and its 65,536 B freed across threads below 2 MiB a second, from A's 19 or
   more. A root goes home through [`KeptRoot`](code:shoal-core/src/server/tables/walk/kept_roots.rs::KeptRoot)'s drop and frees nothing; what is left of that block size is a root a
   thread's room refused or one its serializer grew past a step.
3. **Nothing else moves.** No node evicts, and B's paced peak resident set is no more than A's and five shards' new
   kept room (4 MiB a shard, 20 MiB). The cell's read p99 beside the paced scan is not above A's. The scan's seconds
   stay within A's range, since its pace is the link's.

## How each is read

- 1 and 3: `lab-report.py` over the run's `arms.json`, its criteria 1 to 3.
- 2: `frees-report.py`'s tables by block size, side against side (`frees-report.py <captures> p25f none`).

## The run's result (2026-12-24)

Four rounds, 02:14 to 05:17 UTC, every scan whole, no cell operation failed, and both hosts identical to their
snapshots after (`../../../../shoal-benchmarks/shoal-spike-scan/results/o230/ab`; [ab-lab-report.md](ab-lab-report.md),
[ab-frees-report.md](ab-frees-report.md)):

1. **Held.** B's `p25` `MADV_DONTNEED` a second 6.2 [5.5, 8.1], from A's 35.2 [33.1, 37.0], under B's `none`
   12.6 [9.2, 13.8]. Its faults a second 189 [183, 198], from A's 2,301 [2,257, 2,403], under B's `none` 244 [213,
   275] rather than within it, as predicted. Criterion 1 is met.
2. **Held.** In `p25f` side B emptied none of the 65,536 B block size back to its segments, from A's 17.7 [17.4,
   18.3] MiB a second, and freed none of it across threads, from A's 24.6 [23.6, 25.0]. Everything B freed across
   threads came to 2.05 MiB a second, from A's 27.6.
3. **Held.** No node evicted. B's paced peak was 1,994 [1,987, 2,002] MiB against A's 1,992 [1,987, 1,998], and its
   median resident set 1,984 against 1,980. The cell's read p99 beside the paced scan was 926 [876, 1,325] µs against
   A's 1,014 [961, 1,343]. The scan took 33.3 s on both sides.

Not predicted: B's unpaced scan faults a third as often as A's (244 [213, 275] against 827 [515, 1,458], disjoint),
and its shards' system calls past 100 µs beside the paced scan fell from 10.85 a second to 0.05.
