# F162. The order index's storage

The storage of [W8](../future-work/scans/declared-order.md#the-order-index)'s order index, built as M27's first step
([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)). It holds a table's partitions on one
shard by their declared order's encoding:

- a delta in memory, kept at apply;
- runs on disk, committed by a compaction job and merged in the background.

It is `shoal-core/src/server/tables/storage/fs/order_index/`, and nothing calls it yet: the rest of M27 wires it to a
table's apply, its compactions and every path that moves a tablet's data.

## Context

[X21](../future-work/scans/declared-order-priced.md) priced W8's index on a spike and missed W12's declared-order line,
rule 1. Its index cost a saturated shard 2.7 to 3.8% of its inserts, and its commits held a shard past 100 µs of
its own cpu, up to 1.5 ms. The record named three things to redesign
([what it says](../future-work/scans/declared-order-priced.md#what-it-says-for-the-design)):

- **A merge parsed sixteen pages into owned entries in one poll**, a boxed key and a boxed cover each.
- **Each entry was rewritten 4.7 to 6.2 times in 40 s**, under the map's rule: a run merged into the one below it
  while it holds a quarter of it.
- **A delta entry was two allocations**, and a committed entry was removed again one at a time, about a
  microsecond each.

[Q40](../future-work/scans/contract.md#q40-how-a-declared-order-is-kept-2026-11-19) made the redesign M27's first
step, judged again on X21's legs before the rest of M27 is built. The user chose on 2026-11-20 to build it as the
product's code and judge it through a lab branch.

## What it does

`OrderIndex` holds one table's index on one shard, its files in the table's map directory:
`Shard-N.order-run-<id>` and `Shard-N.order-manifest`.

- **`put(key, id, cover, generation)` and `remove(key, generation)`** keep an entry in the delta map of its write's
  generation. They take any generation at any time, and refuse an encoding past 1,024 bytes or a cover past 255 by
  name (`OrderRefusal`).
- **`probe(key)`** looks an encoding up in memory alone: the maps newest first, then each run whose filter lets it
  through and whose page is cached. It answers `Live(id)`, `Removed`, `Absent` or `Unknown`, the last for a page it
  would have to read.
- **`range(lower, upper, limit, &mut RangeRead)`** reads the live entries between two encodings, in order, into
  buffers the caller keeps. It stops at its limit, or at its share of removals, saying where to ask again
  (`resume`).
- **`commit(Through)`** writes every map at or below a generation, or all of them, into a run. It returns only once
  the run and a manifest naming it are durable.
- **`merge_due()`** runs one merge the rule asks for, if any.
- **`figures()`** counts the index's commits, merges, rewrites, runs, open generations, delta bytes, page reads and
  yields. **`close()`** closes every file.

## Design choices

- **A delta map a generation, its entries inline.**
  - An `OrderKey` holds up to 30 bytes in place. An `OrderValue` holds an identity and up to 22 bytes of cover. A
    declared order's encoding is its tablet's two bytes and its placement and order fields, fourteen bytes for a
    `u64` placing and a `u32` ordering, so an entry fits in its leaf's own slots.
  - Maps are kept in order of generation and then of when they were made, and a read gives the newest precedence.
- **Each map is a B+ tree whose nodes are pooled** (`delta.rs`).
  - Its leaves hold up to 32 entries, linked in key order. Its internal nodes hold up to 32 children.
  - Every node's vectors come from the index's pool and go back to it when the map is drained, and so do the
    tree's own arenas.
  - **Once the pool holds a generation's nodes, an apply allocates nothing and a drain frees nothing.** The pool
    grows to the largest generation's map, in chunks that never move, up to 256 MiB of leaves.
  - A split moves at most one node's entries, whatever the map holds.
- **A commit seals, writes, saves, then installs.**
  - It waits for one under way and never skips.
  - It seals every map at or below its point, and takes any a failed commit left sealed. It writes them into one
    run, the newest map's entry of a key kept, a step at a time, with no borrow held across a write: each step seeks
    its maps again from the last key written.
  - It syncs the run and saves a manifest naming it. Only then does it install the run and take the maps, with
    nothing awaited between, so a read finds every entry in a map or a run throughout.
  - It gives the maps' leaves back to the pool four a step.
  - A failure removes the run's file and leaves the maps sealed and readable for the commit that retries it.
- **Slotted pages, checked once and walked in place.**
  - A page keeps its entries' offsets at its end. A page read from a device is checked whole once: its checksum,
    every offset and length held to the bytes it uses, the entries back to back from its head, and its keys strictly
    ascending.
  - After that it is read where it lies. A lookup binary-searches its offsets, and a merge walks it entry by entry.
  - **No entry is ever parsed into an owned value.**
- **A run is written once and never read back by its writer.**
  - Its data pages are followed by meta pages, each checksummed: its directory, every page's first key, and its
    filter. A trailer page holds every count.
  - The writer keeps the directory and the filter and hands them to the run it opens. Opening a run reads its meta
    pages 64 KiB at a time, every count held to the file's own pages by arithmetic that cannot overflow.
- **One blocked Bloom filter a run, at 12 bits a key**, F76's block layout over a gxhash of the encoding. A probe
  checks it before the run's directory, touching one cache line.
  - Its words are held in chunks of 16 KiB, each made in a step of its own with its pages written, so no insert
    takes a page fault.
  - A run being closed gives its filter's chunks back to the index's pool a chunk a step, up to 16 MiB of them.
    The next writer zeroes them where they lie, so a filter's chunks are seldom allocated.
- **Runs merge by tiering: four of a level into one of the next.**
  - A commit's run is level 0, and levels never fall from the newest run to the oldest.
  - An entry is rewritten once a level, about log4 of its commits: 3.0 times over 64 commits of one size, 5.7 over
    10,000.
  - An index holds at most three runs a level.
  - Removals are dropped only by a merge that makes the oldest run.
- **A merge walks its inputs where they lie.**
  - Each input is read 64 KiB at a time, the next block's read in flight on a task of its own while the last is
    walked.
  - An entry's bytes are copied only into the page being written.
- **Every step gives the shard up within 20 µs of the wall.**
  - A commit or merge reads its clock every 16 entries and at every page, and yields with `yield_task_queue_now`
    once its step has run its length.
  - The compactor's queue has a latency goal of 100 ms, so `yield_if_needed` would seldom give the shard's loop its
    turn.
  - A writer yields once more after making its filter, so the first page's entries never share a step with a
    chunk of it.
- **Install under one lock.** A commit and a merge compute the runs, save them durably, and install them under one
  lock, in that order. A merge finds its inputs again by id, since a commit beside it only adds the newest run.
- **A retired run is closed first and removed after.**
  - It waits in a list until no read holds it, and is reaped at every commit, merge and close: closed through the
    ring, then removed on glommio's blocking thread.
  - Removing a file nothing has open frees its extents there. A file unlinked while open frees them at its close,
    on the shard's thread: 96 µs of a shard's cpu for a run of 250,000 entries, measured.
- **Generations are never written to disk.** The standalone path numbers its intent logs from one at every start
  and a fold numbers them by position, so only the order in memory and the commit's point use them.

## Alternatives rejected

- **F76's paged index made generic over its key.** It is `u64` throughout: its page slots, its `PageView`, its
  directory, its filter, its cursors and its delta. Making it generic touches every archive map path. The order index
  reuses F76's block layout of its filter and its way of naming and listing runs, and nothing else.
- **A commit that skips while one is under way, as X21's spike's did.** The job that skipped reports done with its
  entries in memory alone, while its segment may be purged.
- **An iterator over a sealed map held across awaits.** It would pin the map's `Rc`, so the map could not be taken
  whole once its run is installed. A commit keeps a cursor into each sealed map from step to step instead, plain
  indices, since nothing changes a sealed map.
- **A `BTreeMap` for each delta map.** A commit's drain dropped a generation's tree, about 3,200 nodes for 35,000
  entries, and the allocator retired the pages they emptied and purged them in whatever call came next. On europa's
  in-process writes leg at 256 in flight, X21's harness's QUICK pass, a drain's step held its shard 67 to 226 µs
  of its own cpu, and 25 to 108 µs with the allocator's purging turned off.
- **A sorted vector of first keys over pooled leaves.** It was tried before the B+ tree. Every split inserted into
  the map's whole list of leaves, and the pool's one vector doubled in a drain's step. A put cost 230 ns on europa,
  where a `BTreeMap`'s cost 150, and a commit's first poll ran to 87 µs.
- **Leaves of 16 entries.** A 250,000-entry map then needed more leaves than the pool's first bound of 8,192, and
  its drain freed the rest: titan's commits ran to 144 µs.
- **A yield at every page, as the plan first had it.** A page is about 110 entries at 110 ns of cpu each on
  europa, so the yields would cost more than they save. A budget of the wall, read every 16 entries, holds a poll
  as short.
- **Filters partitioned a group of pages.** A probe would search a run's directory before it could rule the run
  out, at every apply.
- **A cap on the runs, the oldest absorbing the rest once they hold a quarter of it**, the plan's lazy leveling.
  Simulated over commits of one size: with levels growing as log4 of the commits, a fixed cap rewrites the oldest
  run again and again. That is 14 rewrites an entry over 1,000 commits and 161 over 10,000, where tiering rewrites
  one 3.7 and 5.7 times.
- **The map's own rule, merge while the newest holds a quarter of the next.** That is X21's 4.7 to 6.2 rewrites in
  40 s, and it grows as log1.25 of the commits.
- **A 16 KiB write buffer.** A full buffer is a direct write submitted in the poll that filled it, which cost that
  poll 34 to 42 µs of its own cpu on titan whether the buffer was 16 KiB or 64 KiB. The buffer is 128 KiB, so its
  writes are few.

## Limitations

- **Nothing calls it.** The apply hooks, the commit point in each compaction job, the folds' `Through::All`, and
  every path that moves a tablet's data are the rest of M27. So are the derive's encodings, the collision check
  and the ordered scan ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).
- **A read during a repair's install can see an older entry.** An install applies a group's log again under its
  frames' old generations. An entry it puts under an old generation takes precedence over a run that a later
  generation's entry was committed to, until the install's apply reaches that generation again. M27's install must
  clear the tablet's entries first.
- **The runs grow with the log of the commits.** That is three a level, 14 after 1,000 commits and 24 after 100,000.
  A covering page reads an index page from each run whose span covers its value, and each run's filter adds its
  false positives to a probe's unknowns
  ([O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).
- **A step's poll runs past its 20 µs.** Its longest in F162's own timing was 25 to 65 µs, and where the time past
  the budget goes is not yet found. A stall of the host's that lands on one makes more than 100 µs of it, which on the
  lab's europa it did 6 times in 126,635 polls
  ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it),
  before the rest of M27 wires the index).
- **A merge is unpaced.** It reads its inputs as fast as its device answers, as F76's merges do.
- **A close goes through the shard's ring.** It took 7 to 35 µs of a shard's cpu in one poll on europa and titan,
  inside every bound measured, but not off the shard.
- **The delta is charged, not bounded.** Its bytes are counted (`figures().delta_bytes`), and nothing holds a
  table's maps to a budget before its commits catch up.
- **The pools are memory kept.** An index keeps the nodes its largest generation's map needed, up to 256 MiB of
  leaves, and up to 16 MiB of filter chunks. Nothing gives them back to the allocator while the index is open, and
  `figures().pooled_leaves` and `pooled_chunks` count them.
- **A put costs a B+ tree's pointer chase.** On europa it costs about 220 ns by the wall, where a `BTreeMap`'s
  cost about 155. On titan it costs 374 to 385 ns, under the `BTreeMap`'s 415 to 425.

## Invariants to uphold

- **A commit's run is durable, and named by a durable manifest, before its maps are taken**, and nothing is awaited
  between the run's install and the maps' taking.
- **A commit never skips one under way**, and a failed one leaves its maps sealed and readable.
- **A put lands in its generation's open map, never a sealed one**, and a read gives the maps precedence by
  generation and then by when each was made, above every run, the newest run first.
- **No borrow of the delta is held across an await**: a commit's step seeks its maps again from its last key.
- **Every length or count read off disk is held to its page or its file by arithmetic that cannot overflow** before
  anything is sized by it, and a page is checked before anything is read of it.
- **A step of a commit, a merge, a drain or a close reads its clock at least every 16 entries and every page**, and
  nothing a step does at once is larger than a page, a 16 KiB chunk or a 128 KiB write.
- **A retired run is closed before its file is removed**, and removed only once no manifest names it.

## Performance

**What it costs, on one core, in process** (`the_longest_poll_of_a_merge_of_a_million_entries`, ignored, 2026-11-20).
The test commits four runs of 250,000 entries of X21's shape, a `u64` placing, a `u32` ordering and an 8-byte cover,
after a warm-up commit, and merges them into one. Each poll's own cpu is read by `CountedCpu`. Europa's figures are
its Optane's XFS. Titan's are its 970 EVO's XFS under the performance governor, in a unit with locked memory
unlimited as the lab's are, its node running.

| | europa (Zen 4) | titan (Zen1) |
| --- | ---: | ---: |
| a put, ns an entry by the wall | 217 to 225 | 374 to 385 |
| a commit, ns of cpu an entry | 42 to 44 | 107 to 111 |
| a merge, ns of cpu an entry rewritten | 115 to 118 | 312 to 319 |
| the longest poll of a commit, µs of its own cpu | 25 to 50 | 34 to 50 |
| the longest poll of a merge, µs of its own cpu | 35 to 47 | 52 to 65 |

X21's spike's apply cost 920 ns an entry on europa and 2,835 on titan, timed with two clock reads. Its commits'
longest polls were 0.5 to 1.5 ms.

These are the B+ tree's figures. The `BTreeMap` delta F162 was first committed with (b3b5c23c) measured a put at
149 to 164 ns and 415 to 425 ns, and a commit's longest poll at 27 to 41 and 43 to 62 µs. Its drain's long polls
showed only at 256 in flight on X21's harness.

Four causes of long polls were found and taken out while measuring this, each named under Design choices above:
- a fresh filter's pages faulted in by its first inserts, 110 µs in one poll;
- a merged-away run's extents freed at its close, 96 µs;
- a drained `BTreeMap`'s nodes freed whole, 67 to 226 µs in X21's harness;
- a pool's vector grown in a drain's step, and leaves past its bound freed, 72 to 144 µs.

Beside those were:
- an executor's first large commit, its first stream writer's buffers and its first filter's pages made in it, 111 to
  149 µs in one poll, once: the test commits a small run first, as a node's first commit comes long before
  anything is measured;
- a direct write's submission, 34 to 42 µs on titan whatever its size.

**Judged on X21's legs** (2026-11-20 and 2026-11-21): a lab branch never merged ran X21's four legs in process on
europa and titan against this index, beside the same table placed by its whole key. The record is
[M27's first step on the lab](../future-work/scans/m27-index-lab.md). In brief:

- **Against X21's spike**, under the same allocator settings, a commit's longest poll fell from 63 to 1,460 µs at
  the median to 26 to 112 on europa, and from 68 to 540 to 37 to 89 on titan. Its polls past 100 µs fell from up to
  958 a run to at most 2. On the arms that merged, an entry was rewritten 0.89 to 2.29 times against the spike's 3.36
  to 6.17, and the indexed side's job cpu a write was 0.74 to 0.93 of the spike's.
- **W12's line, rule 1**, judged in the third run with mimalloc's collection at its ceiling and its purge off on every
  side
  ([O194](../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations),
  [O195](../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)):
  - titan held every clause on every arm;
  - europa held the p99 and the saturation clause on the index's part, `on` against `off`;
  - the step clause held on every arm but europa's `insert100`, whose longest poll was 114 µs against its control
    task's 104 ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)).
- **An entry's apply**, timed in the harness, cost 1,077 ns on europa and 2,334 on titan, against the spike's 920 and
  2,835.
- **A covering ordered page** read 3.7 to 8.9 of the index's pages cold, against the spike's 2.5 to 3.1.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_range_is_its_live_entries_in_order_wherever_they_lie` | 30,000 puts and removals over generations, commits, merges and reopens stop agreeing with a model |
| `a_commit_takes_only_its_generations_in_any_order` | A commit takes a generation above its point, misses one below it, or two at once lose entries |
| `a_failed_commit_keeps_its_entries_for_its_retry` | A commit that fails leaves its entries unreadable, a file behind, or nothing for its retry |
| `a_run_no_manifest_names_is_removed_at_open` | A crash's run or temp manifest survives an open, or another shard's file is touched |
| `a_corrupt_run_is_refused_where_it_is_read` | A run whose trailer, directory or filter was changed is opened, or a changed data page is read |
| `an_inline_entry_allocates_nothing_beyond_its_trees_nodes` | A put or an overwrite allocates for an inline entry, or a generation's puts after a commit allocate past their tree's arenas |
| `a_map_agrees_with_a_btree_by_lookup_and_walk` (`delta.rs`) | A delta map's lookups or walks from a bound disagree with a `BTreeMap`'s, or it does not give every leaf back |
| `a_map_from_a_full_pool_allocates_nothing` (`delta.rs`) | A map built from a pool a map of its size filled allocates |
| `an_entry_at_its_bounds_round_trips_and_past_them_is_refused` | The longest key and cover do not round-trip, or one past them is kept |
| `a_range_stops_at_its_share_and_resumes` | A range passes over removals without bound, or a run's entries shadowed by the delta are answered |
| `a_commit_and_a_merge_give_the_shard_up_a_page_at_a_time` | A commit or a merge writes more than a page between polls at a step of zero |
| `a_range_answers_as_of_its_start_under_a_commit_and_a_merge` | A range sees a commit or a merge that completed under it, or a retired run is never let go |
| `the_longest_poll_of_a_merge_of_a_million_entries` (ignored) | A poll of a commit or a merge passes 100 µs of its own cpu |
| `many_commits_rewrite_an_entry_once_a_level` (`merge.rs`) | The rule rewrites an entry more than once a level, or holds more than three runs a level |
| `every_flipped_byte_of_a_page_is_refused`, `a_page_whose_checksum_passes_is_still_held_to_its_bounds` (`page.rs`) | A changed page is read, or a page that passes its checksum is read past its bounds |
| `a_page_reads_back_every_entry_where_it_lies`, `a_page_holds_an_entry_at_its_bounds` (`page.rs`) | A page loses an entry, or cannot hold one at its bounds |
| `a_manifest_reads_back_and_refuses_what_no_save_wrote` (`manifest.rs`) | A manifest naming a run twice or past its next id is read |
| `a_filter_has_no_false_negatives_across_its_chunks` (`filter.rs`) | A filter rules out a key it holds, or passes more than one in a hundred it does not |
| `a_key_orders_as_its_bytes_held_inline_or_not`, `an_entry_past_its_bounds_is_refused_by_name` (`key.rs`) | A key orders other than as its bytes, or a long one is held inline |

## Related

- [W8](../future-work/scans/declared-order.md#the-order-index), the design; [X21](../future-work/scans/declared-order-priced.md),
  the spike whose prices it answers.
- [F76](../features/paged-archive-map.md), the paged archive map whose filter it reuses, and whose trailer's
  overflow its review found ([Resolved #433](../appendix/resolved/run-trailer-overflow.md)).
- [M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order), whose first step it is.
