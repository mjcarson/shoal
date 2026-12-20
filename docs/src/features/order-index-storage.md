# F162. The order index's storage

The storage of [W8](../future-work/scans/declared-order.md#the-order-index)'s order index, built as M27's first step
([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)). It holds a table's partitions on one
shard by their declared order's encoding:

- a delta in memory, kept at apply;
- runs on disk, committed by a compaction job and merged in the background.

It is `shoal-core/src/server/tables/storage/fs/order_index/`, ~~and nothing calls it yet: the rest of M27 wires it to a
table's apply, its compactions and every path that moves a tablet's data~~ wired to a declared table's apply and
compactions since [F164](order-index-at-apply.md); every path that moves a tablet's data is the rest of M27.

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
  (`resume`). ~~Each delta map is copied up to its limit and its share of removals together~~ Since
  [Resolved #462](../appendix/resolved/ordered-range-copy-held-to-its-answer.md) each delta map is copied until it has
  given as many live entries as the range hands back or as many removals as it passes over, whichever comes first, and
  its run cursors are kept in the buffers too, so a warmed range read allocates nothing. ~~Each map is copied in turn
  and the copies sorted~~ Since [Resolved #486](../appendix/resolved/ordered-range-merged-over-its-maps.md) the maps are merged as they are copied, a
  heap of their cursors, the newest map's entry of each encoding taken, until the merged copy holds as many live entries
  as the range hands back or as many removals as it passes over: a range copies about what it answers however many
  open generations the delta holds, in key order, with nothing to sort. Each map's tree keeps a copy of its least and
  greatest encodings (`first_key`, `last_key`), so a range rules a map in or out and starts a map wholly above its
  lower bound with no search and no read of its leaves, and once one map is left its entries are copied straight on
  with no step of the heap.
- **`commit(Through)`** writes every map at or below a generation, or all of them, into a run. It returns only once
  the run and a manifest naming it are durable.
- **`merge_due()`** runs one merge the rule asks for, if any, of a stretch no merge under way holds. Since
  [Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md) `start_merges` starts every one the rule allows, each a task
  of its own, and `end_merges` waits for them.
- **`figures()`** counts the index's commits, merges, rewrites, runs, open generations, delta bytes, page reads and
  yields, and since Resolved #448 the merges under way and the commits that waited for room. Its page reads and
  hits were declared and never counted until [Resolved #484](../appendix/resolved/order-index-page-reads-counted.md),
  since which a node's `OrderStats` carries them and the most runs an index held. **`close()`** closes every file.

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
  - ~~The run is opened for reads once its writer closes it.~~ Since [O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it) the run is read through a
    duplicate of its writer's file taken at its creation (`DmaFile::dup`), so a finished run is never opened again:
    an open's checks of its file and its device cost a Zen1 host 24 to 32 µs of one poll. The writer's close syncs the
    file (`sync_on_close`), so no sync of its own copies its last buffer first.
- **One blocked Bloom filter a run, at 12 bits a key**, F76's block layout over a gxhash of the encoding. A probe
  checks it before the run's directory, touching one cache line.
  - Its words are held in chunks of 16 KiB, each made in a step of its own with its pages written, so no insert
    takes a page fault.
  - A run being closed gives its filter's chunks back to the index's pool a chunk a step, up to 16 MiB of them.
    The next writer zeroes them where they lie, so a filter's chunks are seldom allocated.
- **Runs merge by tiering: four of a level into one of the next.**
  - A commit's run is level 0, and levels never fall from the newest run to the oldest.
  - ~~The newest four runs merge when they are of one level.~~ **The lowest level that has four adjacent runs merges
    its oldest four** ([Resolved #447](../appendix/resolved/order-index-merges-strand-no-run.md)). Merges run beside
    commits since [F164](order-index-at-apply.md), so a commit that lands under a merge puts a run of level 0 newest,
    and the newest four were then never the four its install left.
  - An entry is rewritten once a level, about log4 of its commits: 3.0 times over 64 commits of one size, 5.7 over
    10,000.
  - An index holds ~~at most three runs a level~~ about three runs a level, beside the runs a merge of their level
    under way leaves behind it: merges of different levels run at once, one a level, since
    [Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md).
  - Removals are dropped only by a merge that makes the oldest run.
- **The oldest run takes in the stretch of four right above it**
  ([O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), lazy leveling).
  - Levels count merges, not entries, so by tiering alone an index gains a level each time its commits grow fourfold,
    even once its live entries stop growing: 24 runs at the most over 100,000 commits whatever the index holds.
  - So where the stretch the rule chooses lies right above the oldest run, no merge holds that run, the run is of a
    higher level, and the four hold at least a quarter of its entries (`ABSORB_RATIO`), the merge takes the oldest in
    too: five inputs, the oldest run's level kept, its removals dropped.
  - The oldest run still joins a stretch of its own level as tiering has it, so the first merges are tiering's.
  - An index whose live entries stop growing then stops gaining levels: with 300 commits' worth of live keys, at most
    13 runs over 100,000 commits for about the same rewrites, in `merge.rs`'s model. While its entries keep growing it
    holds about a run fewer, for 1.3 more rewrites an entry at 100,000 commits and 29 to 34% more over 64 to 1,000.
  - Each rewrite of the oldest run grows it by a quarter at least, which is what bounds its rewrites, and what the cap
    rejected below lacked.
- **A merge walks its inputs where they lie.**
  - Each input is read 64 KiB at a time, the next block's read in flight on a task of its own while the last is
    walked.
  - An entry's bytes are copied only into the page being written.
- **Every step holds its shard 20 µs of the wall at most** ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)).
  - ~~A commit or merge reads its clock every 16 entries and at every page, and yields with `yield_task_queue_now`
    once its step has run its length.~~ That let a step that had run 19 µs begin a unit more, and its polls ran 21 µs
    at the median and 27 at the 99th percentile on titan.
  - **A step plans each unit of its work before it begins it** (`merge::Budget`). The units are a run of 16 entries,
    a page's seal and copy into its stream, the page whose copy fills the stream's 128 KiB buffer, a merge's input
    entering its next page or taking its next block, a filter chunk made or given back, a meta page, and a drain's
    leaves. A unit whose kind's cost would carry the step past 20 µs waits for the next step, given up with
    `yield_task_queue_now`.
  - A unit that costs more than a step runs alone in a step of its own. Every turn always does: a run's close, an
    install, an input opened, and a retired run's close or removal.
  - **Each kind's cost is learned from the wall around its units** and kept on the index between its commits and
    merges (`StepCosts`). A higher sample is taken, but at most twice the cost and a quarter microsecond more. A lower
    one takes an eighth of the gap. No cost passes the step. The costs are seeded at about titan's 99th percentile, so
    a new index's first steps do not overrun before they have learned.
  - **One budget carries a commit's or a merge's every step**, through its drain, its reap and any discard. Before,
    each of those made a fresh budget, whose first unit ran in a poll already spent.
  - The compactor's queue has a latency goal of 100 ms, so `yield_if_needed` would seldom give the shard's loop its
    turn.
  - A writer's buffers are made in a step of their own after its filter, so the first page's entries never share a
    step with a chunk of it.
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
  one 3.7 and 5.7 times. What [O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)
  took is lazy leveling with a size ratio instead: the oldest takes in only the stretch right above it, and only
  once that stretch holds a quarter of it.
- **Leveling above level 2** (O193): levels 0 and 1 tiered, and one run a level above them, merged into as runs
  arrive. It holds fewer runs even while an index's entries keep growing, 13 at the most over 100,000 commits and 7.7
  on average against tiering's 24 and 12.0, but rewrites an entry about 1.9 times as often (16 against 8.6), which a
  merge's 115 to 330 ns an entry rewritten puts on every shard's cpu.
- **A log behind the delta** (O193), the archive map's way: each job appends and syncs its entries to a log of their
  own rather than writing a run, and a run is written only past a size cap. At 32 commits a run it holds 8.5 runs on
  average against 12.0 and rewrites less, but the delta keeps those commits' entries in memory, about 90 MB a table a
  shard at X21's commits of 35,000 entries, charged to the shard beside its rows; and it adds a durable file, its
  replay at an open below every generation, reconcile's generation 0 and a merge's own entries to order against.
- **The map's own rule, merge while the newest holds a quarter of the next.** That is X21's 4.7 to 6.2 rewrites in
  40 s, and it grows as log1.25 of the commits.
- **A 16 KiB write buffer.** A full buffer is a direct write submitted in the poll that filled it, ~~which cost that
  poll 34 to 42 µs of its own cpu on titan whether the buffer was 16 KiB or 64 KiB~~. [O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)'s diagnostic
  timed the page that fills it at 0.4 to 2 µs at the median on europa and titan, and 5 µs at the 99th percentile. The
  34 to 42 µs taken for it here were the whole poll's, and the poll held more than the write. The buffer is 128 KiB,
  so its writes are few.
- **A shorter step, or fewer entries between clock reads** ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)). A Zen1 host's units cost two to three
  times europa's, so any fixed margin either yields too often on europa or still overruns on titan. A step that plans
  its units by what each has cost on its own host holds both to 20 µs.
- **A step measured by its thread's own cpu.** Neither lab host's kernel accounts interrupt time apart, so a stall
  counts in a thread's cpu as it does in the wall. Reading a thread's cpu is also a system call, where the wall is a
  vDSO read.
- **A learned cost that takes a higher sample whole.** One sample a stall or a wait inflated would set its kind's cost
  to the step and hold every unit of the kind to a step of its own until it decayed. A rise of at most a doubling lets a
  real rise through in a few samples, and a stall's in a few dozen ordinary ones.

## Limitations

- ~~**Nothing calls it.** The apply hooks, the commit point in each compaction job, the folds' `Through::All`, and
  every path that moves a tablet's data are the rest of M27. So are the derive's encodings, the collision check
  and the ordered scan ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).~~ Wired by
  [F163](declared-order.md) (the encodings) and [F164](order-index-at-apply.md) (the apply, the commits, the collision
  check). ~~Every path that moves a tablet's data and~~ The ordered scan is the rest of M27; every path that moves a
  tablet's data carries it since [F165](order-index-carried.md).
- ~~**A read during a repair's install can see an older entry.** An install applies a group's log again under its
  frames' old generations. An entry it puts under an old generation takes precedence over a run that a later
  generation's entry was committed to, until the install's apply reaches that generation again. M27's install must
  clear the tablet's entries first.~~ Closed by [F165](order-index-carried.md): an install makes its tablets' entries
  what it installed, committed as the newest run, before its log is applied again.
- **The runs grow with the log of the commits** while an index's entries do. That is three a level, 14 after
  1,000 commits and 24 after 100,000. ~~Three a level~~ held only where every merge was taken as its commit landed,
  until [Resolved #447](../appendix/resolved/order-index-merges-strand-no-run.md): titan's index on M27's exit's SSD
  layout held 51 to 60 runs. Since [O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)
  the oldest run takes in the stretch above it, so an index whose live entries stop growing stops gaining runs; one
  whose entries keep growing, as a table of readings that only inserts does, holds about a run fewer than before.
  A covering page reads an index page from each run whose span covers its value, and each run's filter adds its
  false positives to a probe's unknowns
  ([O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).
- ~~**A step's poll runs past its 20 µs.** Its longest in F162's own timing was 25 to 65 µs, and where the time past
  the budget goes is not yet found. A stall of the host's that lands on one makes more than 100 µs of it, which on the
  lab's europa it did 6 times in 126,635 polls~~ ~~([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it),
  before the rest of M27 wires the index).~~ Bounded by [O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it): a step plans its units, and its polls hold
  20 µs at the median and 21 at the 99th percentile on both hosts.
- **A step still takes its host's stalls.** A poll a stall lands on holds the stall beside its own work, as the
  control task's stretch does. Neither lab host's kernel accounts interrupt time apart, so a thread's own cpu counts
  what lands on it. On europa's lab at 256 in flight, 22 of the index's 523,567 polls passed 100 µs, each a stall of
  about 100 µs inside a walk of entries, a page's write or a drain. Per second of their own cpu they came seven times
  as often as the control's, ~~so what holds them is tied to the index's work and not yet named~~ and they are
  europa's memory system's, memory-wide under that load: a control that reads memory meets them more often than the
  index does ([Resolved #434](../appendix/resolved/memory-wide-stalls.md)).
- **A unit's cost is learned by the wall**, so a sample a stall or a wait landed in raises its kind's cost, at most to
  twice, until a few dozen samples bring it back. Meanwhile that kind's units begin more steps of their own. A merge's
  input taking its next block waits for the read it asked ahead whenever that read has not come, so that kind's cost
  sits near the step, and a merge gives its shard up before most blocks.
- **More yields for the same work.** A step that ends before a unit it has no room for ends sooner: titan's commits
  and merge took 31% more polls in F162's timing, and 3 to 7% more cpu an entry.
- **A merge is unpaced.** It reads its inputs as fast as its device answers, as F76's merges do.
- ~~**One merge runs at a time.** A merge of a high level holds every smaller one, and runs of level 0 pile up behind it
  past the 256 a manifest names, after which every commit is refused
  (item 448).~~ **Merges too slow for their commits hold them.** Merges of different levels run at once since
  [Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md), and a commit at a full manifest waits for one rather
  than being refused, so where the merges cannot keep up the writes behind the commits wait.
- **A close goes through the shard's ring.** It took 7 to 35 µs of a shard's cpu in one poll on europa and titan,
  inside every bound measured, but not off the shard.
- **The delta is charged, not bounded.** Its bytes are counted (`figures().delta_bytes`), ~~and nothing holds a
  table's maps to a budget before its commits catch up~~ and since [F164](order-index-at-apply.md) charged to its
  shard's memory beside its rows (`charge_to`), which a node past its memory sees as what eviction cannot free. Nothing
  holds a table's maps to a budget of their own before its commits catch up.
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
- ~~**A step of a commit, a merge, a drain or a close reads its clock at least every 16 entries and every page**, and
  nothing a step does at once is larger than a page, a 16 KiB chunk or a 128 KiB write.~~ **Every unit of a step's work
  is begun through its budget** ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)). That is `make_room`, or `fits` under a borrow followed by
  `yield_for` once the borrow ends, with runs of entries counted by `entry`, so no unit begins where its kind's learned
  cost leaves the step no room. Nothing a unit does at once is larger than 16 entries, a page, a 16 KiB chunk or a
  128 KiB write.
- **One budget carries a commit's or a merge's every step**, its drain, its reap and any discard among them. A fresh
  budget made inside them would begin a unit in a poll already spent.
- **No learned cost passes the step, and none rises more than a doubling a sample**, or a stall's sample would hold
  a kind's every unit to a step of its own.
- **A run's read handle is its writer's duplicate**, closed by whoever holds the run last. An abandoned writer closes
  both its file and the duplicate before it removes the file.
- **A retired run is closed before its file is removed**, and removed only once no manifest names it.
- **The merge rule never assumes the newest run is where the last merge left off**, since merges run beside commits,
  and a merge takes four adjacent runs of one level whose older neighbour is of a higher one, so levels never fall
  ([Resolved #447](../appendix/resolved/order-index-merges-strand-no-run.md)).
- **One merge a level at once, a level any of whose runs a merge holds passed over whole**, each merge a task of its
  own and its stretch given back on every way out; and a commit makes room in its manifest before it seals anything
  ([Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md)).
- **The oldest run takes in only an unheld stretch of four right above it, of a lower level than its own, holding its
  share of it, and keeps its level**
  ([O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)), so levels never
  fall and no run of the oldest's level lies newer than such a stretch. A reservation holds all five of its inputs'
  ids, and a merge is known by its stretch's level, which a level at once and the tests' gate key on.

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

These are the B+ tree's figures. The `BTreeMap` delta F162 was first committed with (4e292163) measured a put at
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

**Its steps planned by their units** ([O196](../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it),
2026-11-21). The same test, with a control task beside the index: 20 µs of fixed arithmetic, polled in turn with it,
whose own cpu is what the host adds to a stretch that allocates nothing and does no I/O. Each side is the test at the
commit before O196 and at O196's, in release, run three times on europa (cpu 12, its Optane) and in the order before,
after, after, before, before, after on titan, its node stopped and its governor at performance. The figures are every
commit and merge poll's own cpu in µs, as ranges over the runs.

| | europa before | europa after | titan before | titan after |
| --- | ---: | ---: | ---: | ---: |
| a poll's median | 21.1 to 21.2 | 19.3 to 19.6 | 22.0 to 22.2 | 18.6 to 18.8 |
| a poll's 99th percentile | 23.2 to 23.6 | 20.8 to 21.0 | 26.6 to 27.2 | 21.3 to 21.6 |
| a poll's 99.9th percentile | 27.0 to 28.7 | 23.4 to 24.8 | 34.0 to 39.4 | 28.3 to 31.4 |
| polls past 25 µs a run | 23 to 38 | 4 to 9 | 1,015 to 1,485 | 61 to 74 |
| the longest poll | 31.9 to 55.0 | 34.3 to 45.8 | 60.5 to 65.2 | 51.1 to 65.7 |
| the control's 99th percentile | 23.3 to 23.7 | 23.4 to 23.7 | 20.1 to 24.5 | 23.0 to 25.6 |
| a commit's cpu an entry, ns | 49 to 57 | 50 to 56 | 111 to 117 | 113 to 124 |
| a merge's cpu an entry rewritten, ns | 117 to 148 | 134 to 149 | 310 to 325 | 331 to 338 |

Every range of a poll's median, 99th and 99.9th percentile and of the polls past 25 µs is disjoint, side against side,
on both hosts. The longest poll's are not: it is the host's stall, which the control's stretches meet too, at 52 to
62 µs on europa and 141 to 184 on titan. On titan the planned steps took 31% more polls for the same entries and about
5% more cpu an entry. On europa the cpu ranges overlap.

Where the time past the step went was found first, on a branch never merged that marked each unit's edges:

- **On europa the index's tail was its host's.** Its polls past 25 µs came at the control's rate, about one in a
  thousand, and past 30 µs both were about one in five thousand. The index's own part was a step's last unit, a
  microsecond at the median.
- **On titan it was the index's own.** A merge's polls had a median of 22.8 µs and 8.8% of them passed 25 µs, where
  the control's 1.3% did. A run of 16 merged entries costs 4 to 7 µs there, and a step that had run 19 µs began one.
- **A commit's longest polls on titan were one poll holding several turns.** These were the finished run's open (24 to
  32 µs: glommio's `statx`, `fstatfs` and sysfs reads), then the install, then the manifest's page, together 48 to
  62 µs. The duplicated read handle takes the open away, and the install begins a step of its own.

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
  - with O196's planned steps, in a fourth run of the writes and mixes legs, the step clause held on seven arms of
    eight, europa's `insert100` among them (110 µs against 115), and missed on europa's `insert256` (126 against 114).
    Titan's index polls passed 100 µs none of 119,196 times, and its longest commit poll a round fell from 91 µs at
    the median to 78. Europa's that passed it are its memory's stalls inside a unit, and against a control that reads memory the clause held, 122 µs against 144 ([Resolved #434](../appendix/resolved/memory-wide-stalls.md)). The index's part of a job's cpu at
    256 in flight was 422 ns on europa and 651 on titan, against 376 and 582 before
    ([O196 on the lab](../future-work/scans/m27-index-lab.md#o196-on-the-lab)).
- **An entry's apply**, timed in the harness, cost 1,077 ns on europa and 2,334 on titan, against the spike's 920 and
  2,835.
- **A covering ordered page** read 3.7 to 8.9 of the index's pages cold, against the spike's 2.5 to 3.1.

**The oldest run taking in the stretch above it**
([O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), 2026-12-08), in
process on europa: `what_an_index_of_many_commits_costs` (`shoal/tests/order_runs.rs`), a standalone node of two
shards whose intent logs rotate at 16 KiB, four million writes making about 13,500 commits an index, four rounds a
side, the rule held to tiering in the same binary. A covering page is each sampled sensor's first, read cold after a
restart. Medians:

| | `bounded` tiering | `bounded` lazy | `grow` tiering | `grow` lazy |
| --- | ---: | ---: | ---: | ---: |
| most runs an index held | 21 | 15 | 21.5 | 20.5 |
| runs an index, mean over the load | 10.6 | 8.0 | 10.9 | 10.1 |
| a covering page's index pages from the device | 6.7 | 2.6 | 7.0 | 5.7 |
| covering pages a second, one in flight | 654 | 4,729 | 587 | 788 |
| rewrites an entry | 5.32 | 6.65 | 5.87 | 6.93 |
| writes a second | 90,491 | 91,414 | 54,626 | 56,810 |

`bounded` writes random days of a fixed set, so its live entries stop growing; `grow` writes a new day every write.
Every pair of ranges but the most runs on `grow` and the writes a second is disjoint. The record is
[O193's](../../../shoal-spike-scan/results/o193/README.md).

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
| `a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer` (Resolved #462) | A range of 256 copies more of a map than it can answer, its removals' share beside its live entries (1,280 before the fix) |
| `a_range_over_a_newer_maps_removals_answers_the_whole_range` (Resolved #462) | A map's copy stopped at its live entries loses an entry a newer map's removals shadow, or a range stops without moving on |
| `a_warmed_range_read_allocates_nothing` (Resolved #462, #486) | A range over two maps and a run into warmed buffers allocates: its run cursors or its maps' heap made anew each range |
| `a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer` ([Resolved #486](../appendix/resolved/ordered-range-merged-over-its-maps.md)) | A range of 256 or 16 over 270 maps of a load's days, or 64 of interleaved days, copies more than its limit (27,000 over the 270 before the fix) |
| `a_range_over_many_maps_answers_the_newest_of_each_key` (Resolved #486) | A range over 90 open maps and three runs answers other than the model at any limit, or a snapshot does |
| `a_maps_bounds_are_its_least_and_greatest_held_in_place_or_not` (`delta.rs`, Resolved #486) | A map's kept least or greatest, or the one read from its leaves for a key too long to keep, is not the model's after an insert, or a drained or pooled map holds one |
| `an_indexs_range_reads_are_counted_in_its_figures` ([Resolved #484](../appendix/resolved/order-index-page-reads-counted.md)) | A range's page reads and hits are counted on its `RangeRead` alone, the index's figures left at zero |
| `a_commit_and_a_merge_give_the_shard_up_a_page_at_a_time` | A commit or a merge writes more than a page between polls at a step of zero |
| `a_unit_its_step_has_no_room_for_waits_for_the_next` (O196) | A unit begins where its cost leaves its step no room: with every unit costing a whole millisecond's step, 19 polls held a commit's 361 units with the old check |
| `an_index_learns_its_units_costs_within_its_step` (O196) | A kind of unit a commit or a merge does is never learned, or is learned past the step |
| `a_units_cost_rises_at_most_a_doubling_and_falls_an_eighth_of_the_gap`, `a_unit_fits_only_what_is_left_of_its_step` (`merge.rs`, O196) | A cost takes a stall's sample whole, passes the step, or is learned while held; or a unit begins past its step's room, or a turn shares a step |
| `a_range_answers_as_of_its_start_under_a_commit_and_a_merge` | A range sees a commit or a merge that completed under it, or a retired run is never let go |
| `the_longest_poll_of_a_merge_of_a_million_entries` (ignored) | A poll of a commit or a merge passes 100 µs of its own cpu, its median passes the step by half a microsecond, or its 99th percentile passes a control task's polled beside it (O196) |
| `many_commits_rewrite_an_entry_once_a_level` (`merge.rs`) | At a ratio of zero, tiering alone: the rule rewrites an entry more than once a level, or holds more than three runs a level |
| `commits_landing_during_a_merge_strand_no_run` (`merge.rs`, Resolved #447) | With each merge landing a commit late, the runs pass three a level and their levels fall: 2,503 after 10,000 commits under the old rule; held for both rules, the oldest taking in a stretch or not (O193) |
| `a_commit_during_a_merge_strands_no_run` (Resolved #447) | A commit under a merge leaves four runs of level 1 never merged: five runs at rest where two are due. It and the two tests of Resolved #448's row below hold their index to tiering alone (`set_absorb_ratio(0)`, a test's own), since their shapes are tiering's (O193) |
| `one_merge_a_level_holds_the_runs_down` (`merge.rs`, [Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md)) | `plan` takes no held runs; or merges a level at once hold more than 32 runs at a merge speed of 16 to 140 commits' entries a commit's time, a level falls, or a commit waiting at a full manifest lets the runs past it; for both rules (O193), whose slow merges pass a manifest's runs by 20,000 commits where tiering's do by 5,000 |
| `a_bounded_index_holds_its_runs_by_its_oldest` (`merge.rs`, [O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)) | With 300 commits' worth of live keys, the oldest run taking nothing in holds 24 runs over 100,000 commits, not 13 or fewer; or the rule takes a stretch in past its share, below a held oldest run, not right above it, or at a ratio of zero |
| `a_stretch_above_the_oldest_run_is_taken_into_it` (O193) | Four runs of level 0 holding 1,200 entries above an oldest of 2,000 merge into a run of level 1 beside it, not into it; its removals are kept; or the shape is lost at a reopen |
| `a_merge_into_the_oldest_under_a_commit_strands_nothing` (O193) | A commit landing while a stretch is taken into the oldest run strands a run, a level falls, or an entry is answered otherwise than the model says |
| `a_commit_under_a_large_merge_is_merged_with_its_level`, `merges_of_two_levels_run_at_once_on_tasks_of_their_own` (Resolved #448) | Four runs of level 0 beside a merge of level 1 under way are never merged until it ends, or the merges' tasks never run two levels at once and ending them does not wait |
| `a_commit_past_a_full_manifest_waits_for_a_merge`, `a_commit_with_nothing_to_merge_goes_on_past_its_hold`, `a_merge_dropped_or_failed_gives_its_stretch_back` (Resolved #448) | The 257th commit is refused; or a commit waits for a merge that never comes; or a merge's stretch stays held after it is dropped or fails |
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
- [O193](../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), the oldest run taking
  in the stretch above it, and [Resolved #484](../appendix/resolved/order-index-page-reads-counted.md), its page reads
  counted.
