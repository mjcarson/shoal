# O195: a shard's bursts of returns to the kernel, swept in process

## What was measured

[O195](../../../docs/src/appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)
is M27's first step's finding: mimalloc v2 hands what a shard freed back to the kernel in bursts. Each burst is a run
of `madvise(MADV_DONTNEED)` calls back to back inside whatever poll the purge comes due in. On X21's driver each shard
had 24 to 55 bursts past 100 µs in 42 s, the longest 1.3 to 3.7 ms. A deployed node runs the purge at 100 ms
(item 353). M27's lab runs had it off (`-1`), which a deployed node is held not to run (Resolved #149): its budget is
judged on its resident set every 250 ms.

Planned with the user on 2026-12-10:

- **The sweep.** It runs in process on europa, each side a setting of mimalloc's that needs no fork:
  - v2's settings by environment;
  - mimalloc v3 (the crate's `v3` feature).
- **The gate**, the user's choice: no burst past 500 µs in any round, and the bursts past 100 µs at most a quarter of
  today's, at the medians.
- **A stop after the sweep**, for the user to choose the lever before anything goes into the units or onto the lab's
  cell.

What reading mimalloc v2's source (`libmimalloc-sys` 0.1.44, mimalloc 2.2.4, `segment.c`) suggested, before any run:

- **A segment's pending purge recedes under churn.** While it waits, every free into the segment adds
  `purge_extend_delay` (1 ms) to its expiry, and a reuse of a pending range resets the expiry to 100 ms. So a
  segment freed into more than once a millisecond comes due only when it goes quiet, and then returns its whole mask
  at once. `MIMALLOC_PURGE_EXTEND_DELAY=0` stops the receding.
- **v2 has no call that purges alone.** `mi_collect` walks the whole heap (O194's 600 µs), so a purge the node
  schedules between its polls needs a fork. The user left a fork out of this sweep.

## How it was run

- **The harness** is [`what_a_merge_holds`](../../../shoal/tests/merge_holds.rs), X21's writes leg in the product's
  tree:
  - a cluster of one in the test's process, four shards kept off cores 12 to 15, the client on cpus 12 to 15;
  - new 1 KiB partitions, 256 in flight, through a 10 s warmup and a 30 s window, on the Optane, at a node's 6 GiB.

  For O195 each run's line also carries its window on the monotonic clock, the process's resident set (read each
  second), its minor faults and its cpu an insert, and its `MIMALLOC_*` settings.
- **One run a process**, since mimalloc reads its options at its start. Each run is started stopped, so the trace
  is on its threads before it runs a line.
- **Two binaries** were built at `dca98e51` with the harness's change, on `/optane/shoal-target`: v2 as every node
  links it (sha256 `a6e5b11f…`), and `--features mimalloc/v3` (`716f9e1c…`). Each run's output shows the version it
  linked, v2.2.4 or v3.1.5, and every option it took. [The report](inproc-report.md) checks both against the side,
  and every run matched.
- **The sides.** Every side runs `MIMALLOC_GENERIC_COLLECT=1000000`, as deployed since O194.

  | Side | mimalloc | Its settings |
  | --- | --- | --- |
  | `d100` | v2 | `PURGE_DELAY=100`, every deployed node's |
  | `off` | v2 | `PURGE_DELAY=-1`, nothing returned: the floor |
  | `x0` | v2 | 100, and `PURGE_EXTEND_DELAY=0` |
  | `d50`, `d25`, `d10` | v2 | shorter delays |
  | `free` | v2 | 100, and `PURGE_DECOMMITS=0`: returned by `MADV_FREE` |
  | `nothp` | v2 | 100, and `ALLOW_LARGE_OS_PAGES=0`: no arena madvised for huge pages |
  | `v3` | v3 | its defaults, a purge delay of 1000 ms |
  | `v3d100` | v3 | `PURGE_DELAY=100` |

- **The rounds.** Four, the order of the sides moving on by one a round, a 20 s rest between runs. The sweep ran on
  2026-12-10 from 02:18 to 03:02 UTC.
- **The trace.** [`o195-bursts.bt`](../o195-bursts.bt) ran on cpus 11 and 27, counting the node's threads on every cpu
  but the client's:
  - a *return* is a `madvise` of `MADV_DONTNEED` or `MADV_FREE`, or a `munmap`;
  - a *burst* is a thread's returns each begun within 20 µs of the last one's end, which is how M27 counted them;
  - each burst past 50 µs is printed with its span, its calls, its bytes and its cpu, and every other `madvise` past
    50 µs on its own;
  - each second, the bursts, the returns and their bytes, the TLB shootdowns those cpus took and sent, and the
    node's faults.

  [`inproc-report.py`](inproc-report.py) cuts each trace to its run's window.
- **The host.** europa's tmdb node, the maintenance timers and the governor were held for each pass and put back
  after (`summary.txt`). `reef.service` was untouched.
- **The script** is [`inproc.sh`](inproc.sh). The raw runs are in
  `../shoal-benchmarks/shoal-spike-scan/results/o195/inproc/`: `runs/` is the sweep; `quick/`, `probe/` and
  `probe-bursts/` are the checks before it.

**The measure changed before the sweep.** The quick pass and a first probe traced single calls (`o180-alloc.bt`).
They found a single call rarely past 100 µs: 11 calls in `d100`'s window, the longest 244 µs. M27's bursts were runs
of calls, 31 of them in one poll of 1,359 µs. They also found an arena's `MADV_HUGEPAGE` counted as a return. So the
sweep traced bursts, and [the predictions](predictions.md) say so in an addendum written before it.

## What the sweep shows

Medians and ranges over four runs a side, a 30 s window each. [Every figure](inproc-report.md):

| Side | Bursts past 100 µs a run | Over `d100`'s | Past 500 µs | Longest burst, µs | Returns a second | Faults a second | TLB shootdowns taken a second | Resident at the end, MiB | Inserts a second |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `d100` | 231 [203, 250] | 1.00 | 19 [9, 30] | 1,601 [1,038, 2,474] | 269 | 16,513 | 1,765 | 6,697 [6,216, 6,926] | 118,039 |
| `off` | 0 | 0 | 0 | 0 | 0 | 2,326 | 355 | 6,609 [6,264, 7,114] | 114,727 |
| `x0` | 289 [262, 299] | 1.25 | 25 [16, 27] | 1,334 [1,158, 1,937] | 350 | 17,596 | 1,692 | 6,596 [6,461, 6,785] | 116,102 |
| `d50` | 378 [352, 400] | 1.63 | 42 [21, 51] | 1,954 [1,039, 2,444] | 495 | 24,505 | 2,384 | 6,739 [6,320, 6,885] | 119,567 |
| `d25` | 541 [486, 550] | 2.34 | 82 [45, 104] | 1,692 [872, 1,936] | 758 | 29,696 | 2,473 | 6,779 [6,426, 6,932] | 121,194 |
| `d10` | 751 [691, 784] | 3.25 | 150 [121, 174] | 1,874 [1,151, 2,292] | 1,165 | 42,072 | 3,372 | 6,517 [6,502, 6,743] | 116,697 |
| `free` | 796 [747, 828] | 3.45 | 152 [138, 165] | 5,280 [4,205, 5,759] | 259 | 1,157 | 3,536 | 6,736 [6,650, 6,952] | 118,256 |
| `nothp` | 296 [264, 310] | 1.28 | 59 [42, 64] | 1,833 [1,670, 2,283] | 307 | 50,001 | 670 | 6,322 [6,117, 6,880] | 116,166 |
| `v3` | 44 [41, 52] | 0.19 | 37 [33, 43] | 15,548 [14,502, 16,698] | 850 | 58,520 | 1,160 | 6,645 [6,502, 6,673] | 118,756 |
| `v3d100` | 168 [108, 212] | 0.73 | 89 [55, 110] | 12,153 [10,582, 13,442] | 1,011 | 58,438 | 2,043 | 6,090 [5,925, 6,248] | 110,427 |

**No setting but `off` meets the gate.** By side:

- **`d100` bursts as M27's driver did.** It has 231 bursts past 100 µs a run over four shards (about 58 a shard in
  30 s, against M27's 24 to 55 in 42 s), and the longest is past 1 ms in every round. Every shard holds them. Its
  longest burst is 57 to 97 returns and 26 to 45 MiB, about a segment's worth (v2's segments are 32 MiB), where its
  longest single return is 148 to 327 µs.
- **`x0` does not shorten the bursts.** Without the receding, its returns come 30% more often (350 a second against
  269), but its bursts are as long (1.3 ms at the median) and a quarter more pass 100 µs. Under this load a burst is
  what was freed together, not what piled up while the purge receded. A poll that frees across segments whose purge
  is due returns from each of them back to back, and a segment's pages emptied together come due together, whatever
  the delay.
- **Shorter delays make more bursts of the same length.** At 50, 25 and 10 ms the bursts past 100 µs rise 1.6 to 3.2
  times, the longest stays at 1.7 to 2.0 ms, and the faults and TLB shootdowns rise with them (to 42,000 faults and
  3,400 shootdowns a second at 10 ms). That is item 353's reason for 100 ms, seen again.
- **`MADV_FREE` is the worst of v2's.** On these hosts' huge-page arenas each `MADV_FREE` is slower, not faster: a
  run's longest single call was 538 to 940 µs, and its bursts 4.2 to 5.8 ms, though there are as many returns. It
  does spare the refaults: 1,157 faults a second against 16,513, since a page lazily freed is used again without a
  fault.
- **Without huge pages the bursts are no shorter.** `nothp` has about as many bursts past 100 µs as `d100` (1.28
  times) and three times as many past 500 µs. A run's longest single call is longer (640 µs at the median), and its
  faults triple, since every page is a small one.
- **v3 returns rarely, and in very long bursts.** At its 1 s default it has 44 bursts past 100 µs, under a quarter of
  `d100`'s. But 37 of them pass 500 µs, and the longest are 1,537 to 1,760 returns, 149 to 191 MiB and 14.5 to
  16.7 ms. That is an arena's expired ranges returned in one page free, as its source reads. At 100 ms it returns
  more often and still past 10 ms. Either fails the gate's first half by a factor of thirty.
- **`off` held no more memory under this load.** It ended its window at 6,609 MiB against `d100`'s 6,697, the ranges
  overlapping. Every side ends near or past the 6 GiB budget, where the node's eviction holds it, and memory the
  allocator keeps is used again for new rows. `off` took a seventh of `d100`'s faults and a fifth of its TLB
  shootdowns. What this load does not show is a node after a peak it does not reach again, whose freed memory would
  stay resident and be judged as held.
- **The rest moves little.** Every side's inserts a second and insert p99 are within the others' ranges. Each side's
  cpu an insert is 46.8 to 50.1 µs, against `d100`'s 47.7.

**Merge polls of tens of milliseconds, the kernel's, on huge pages.** The longest merge poll of a run was 45 to
151 ms of its own cpu in 16 of the 20 runs at 100, 50, 25 and 10 ms and on `x0`, and 35 and 42 ms in 2 of `off`'s 4.
Almost all of it was the kernel's: in those 16 runs the long polls' system time was 0.2 to 1.1 s a run against 22 to
118 ms of their user time, with 530 to 9,290 minor faults inside them, most in a merge's `read`, which decodes a
segment's frames into fresh memory. On the sides that keep a refault of a huge page off the polls, none came:

| Side | Longest merge poll, each run, ms |
| --- | --- |
| `d100` | 1.6, 77.5, 70.1, 45.2 |
| `x0` | 1.5, 90.0, 71.9, 60.7 |
| `off` | 1.6, 3.8, 42.0, 34.8 |
| `nothp` | 3.7, 3.8, 3.5, 3.5 |
| `free` | 2.7, 2.0, 3.4, 2.5 |
| `v3` | 9.1, 7.7, 6.5, 3.5 |

The sides without huge pages had no merge poll past 3.8 ms, and those that free lazily none past 3.4 ms. europa
runs THP `madvise` with `defrag` at `madvise`, under which a fault in a `MADV_HUGEPAGE` range may compact memory
synchronously, but that this is the cause is not established. In `d100`'s third round, the same run as a 70 ms
merge poll, an arena's reservation, a `madvise(MADV_HUGEPAGE)` of 1 GiB, took 66.9 ms on shard cpu 2. No other
`madvise` but a return passed 307 µs in the 40 runs. That reservation takes the process's mmap lock to write, so it
likely waited behind the same fault. Each run here starts its heap cold, so it faults in far more fresh memory than a
deployed node does after its start. This is filed as
[O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds),
beside O157's choice to keep huge pages. The shorter merge polls, a few milliseconds on every side, are O192's
(O214 and O215 follow them).

## Which frees make the bursts (2026-12-10, after the sweep)

Asked at the stop, the user chose to trace the frees before choosing a lever. Both traces ran `d100` twice on a
build with frame pointers (`-Cforce-frame-pointers=yes`, mimalloc's C with `-fno-omit-frame-pointer`, target
`/optane/shoal-target-fp`, sha256 `8dc0e86c…`), by the same script (`TRACE=`, `BUILDS=v2`). The window's 5 s blocks
were kept, and the process's exit left out.

**Where a burst lands is not what made it.** [`o195-burst-callers.bt`](../o195-burst-callers.bt) summed each
return's time by its user stack ([the report](callers-report.md)). mimalloc returns a segment's due ranges inside
whatever allocation or free next touches the segment. So the stacks of the returns inside long bursts are the
shard's ordinary work, none above a quarter of the long bursts' return time:

- an intent deserialized in an apply, 23%;
- the resident partitions' hash map rehashing as it grows, 16%;
- a partition's `into_records`, 8%;
- then openraft's waits, a vector's growth, an intent's serialization, `build_intent`, a merge job's drop and the
  WAL's slot B-tree.

**What empties the pages is the shard's whole churn.** [`o195-page-frees.bt`](../o195-page-frees.bt) probed
`_mi_segment_page_free`, where a page empties back to its segment and its purge is scheduled, and weighed each page
by its slices of 64 KiB ([the report](frees-report.md)). Over the two windows the four shards emptied 35.5 GiB in
281,948 pages, about ten times what the purge returned (75 MiB a second), since most of it is used again within the
delay. By the code whose free emptied the page, by bytes:

| Family | Its frames | Share of bytes emptied |
| --- | --- | ---: |
| Merges | `FileSystemCompactor::write_partition`, `apply_intents`, `load_partitions_for_…`, a `MergeCursor` dropped | about 29% |
| The apply path's intents | an intent deserialized, serialized and built (`build_intent`) | about 22% |
| The shard's loop | `Shard::start`'s own frames, its frees inlined and unnamed | 12% |
| Eviction | `Shard::mark_evictable_step` | 10% |
| The WAL | its writer, and its slots' B-tree | about 8% |
| The paged index | `PagedIndex::commit` | 4% |
| The resident partitions' map | `HashMap::insert` growing its table | 3.5% |

No few structures dropped whole make the bursts: the largest family, the merges, is under a third of what empties.
Keeping memory in use, as F136 did for a capture's collections, would take a change in each of half a dozen places
and still leave the rest. What returns it in bursts is the allocator's purge of whatever a segment emptied.

## The purge off at a node's memory (2026-12-10, after the user chose it for the lab)

Asked again, the user chose to take the purge off onto the lab's cell. Before that, the harness was given what a
cluster of one in a test lacks:

- **A node memory** for its resident set to be judged against: `MERGE_HOLD_NODE_MEMORY`, through
  [`faults::override_node_memory`](code:shoal-core/src/server/faults.rs::override_node_memory).
- **The node's eviction figures** across the window, from each shard's `Evictions` read verb.

The sweep's node had no node memory, so it evicted nothing on any side. The two runs a side with the figures alone
(`evictions/`) confirmed it: no eviction pass on either side, at 6.3 to 6.5 GiB.

At a node memory of 4 GiB, under the 6.3 to 6.5 GiB a run reaches, two runs a side (`pressed/`):

| Figure | `d100` | `off` |
| --- | ---: | ---: |
| eviction passes a run | 11.5 [9, 14] | 171.5 [171, 172] |
| partitions evicted for memory a run | 2,912,907 [2,294,594, 3,531,220] | 4,956,671 [4,923,081, 4,990,261] |
| checks past the node's floor a run | 0 | 151.5 [151, 152] |
| resident at the window's end, MiB | 4,041 [3,942, 4,140] | 4,166 [4,164, 4,168] |
| bursts past 100 µs a run | 326 [312, 340] | 0 |
| minor faults a second | 16,157 | 30 |
| inserts a second | 120,098 | 122,764 |
| insert p99.9, ms | 11.29 | 14.58 |
| longest merge poll by its cpu, µs | 2,773 [2,120, 3,426] | 1,212 [1,141, 1,283] |

**With the purge off, a node past its memory evicts at every check and sits past its floor.** What an eviction frees
is never returned, so the resident set never falls. Each shard evicts at every check, 250 ms apart: 171.5 passes a
run against 11.5, and 1.70 times the partitions. Within a few seconds every check finds the node past its floor,
holding its evictable rows to their reserve. The inserts do not show it, since nothing here reads: a node that keeps
nothing cached would serve its reads from its disks. O195's sixth criterion allows 5% more evictions under pressure.
So the purge off fails it in process by 70%, and the lab's 1350 MiB leg was not run.

**O218's long merge polls were absent at 4 GiB on both sides**, `d100` included (2.1 to 3.4 ms). The heap is capped
there and fresh memory is no longer faulted in as it grows, which fits O218's suspicion of faults on huge pages.

## The predictions

[Written before any run](predictions.md), with an addendum before the sweep for the change of measure.

Held:

- **1.** `d100` bursts as M27's did: 231 bursts past 100 µs a run, and the longest is past 1 ms in every round.
- **2.** `off` returns nothing.
- **3, in part.** `x0` returns more often (350 a second against 269), and holds no more (6,596 MiB).
- **4, in part.** The shorter delays take more calls, shootdowns and faults, and `d50` and `d25` miss the gate.
- **6, in part.** `nothp` holds less at the median (6,322 MiB), the ranges overlapping.
- **7.** v3 at 1 s returns more at once (15.5 ms, 189 MiB), and `v3d100` falls between.
- **8, in part.** Every side's cpu an insert is within 10% of `d100`'s.
- **9.** Bursts carry the hold: `d100`'s longest burst is 1.6 ms against a longest single return of 259 µs.

Missed:

- **2, in part.** `off`'s resident set was not the highest: every side ends at the budget.
- **3.** `x0` does not meet the gate: 1.25 times the bursts, the longest 1.9 ms.
- **4, in part.** The longest bursts do not shorten with the delay.
- **5.** `MADV_FREE` lengthens every return. Its resident set is near `off`'s, but so is every side's, so that judges
  nothing.
- **6, in part.** `nothp`'s returns are longer.
- **8, in part.** `v3d100`'s inserts were 6.4% under `d100`'s at the median, the ranges overlapping.

## What it does not show

- **The lab's Zen1 shards**, where item 353 found each purge's TLB shootdown costs more. No lab run was made.
- **The cell beside it**, and a node's memory after a peak it does not reach again.
- **A warm heap.** Each run is a process of its own, so its heap starts cold and grows to the budget inside the run,
  faulting in far more fresh memory than a deployed node does after its start.
- ~~**Which frees make the bursts.** The trace names no caller. A burst of about a segment, freed together, suggests a
  structure dropped whole: a merge job's buffers, a run's directory, or eviction's partitions.~~ Traced after the
  sweep: the shard's whole churn, above.

## What was decided

**Closed as measured and not taken** (2026-12-10, the user's choice). No setting of mimalloc's bounds a burst, and the
purge off, the only one that met the gate, evicts at every check past a node's memory. The purge stays at 100 ms
in every unit. The purge budget is filed as
[O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget), and the long merge polls
on huge pages as O218. No lab leg was run, so O195's criteria past the first are unmet.

| Criterion | Reading | Met |
| --- | --- | --- |
| 1. The sweep recorded, every side's bursts, returns, faults, shootdowns, resident set, inserts and merge polls | this record, [the report](inproc-report.md) | yes |
| 2. The lever taken holds every burst under 500 µs, and those past 100 µs at most a quarter of 100 ms's | no setting but the purge off met it, and the purge off was not taken | no |
| 3. Every deployed node runs the lever, held by a test | no lever was taken | no |
| 4. to 7. The lab's cell at 6 GiB and 1350 MiB, and the Zen1 shards' bursts beside it | not run: no lever was taken (`m23-lab.sh` has `ALLOCTRACE=1` for whoever runs them) | no |

The options as they stood at each stop, in order:

- **Record O195 as measured and not taken.** No v2 setting and no v3 bounds a burst.
- **A purge a thread spends from a budget**, in a fork of `libmimalloc-sys` beside the repo through
  `[patch.crates-io]`, as the glommio, openraft and base2histogram forks are. A cap on one segment's purge would not
  bound a poll's burst: a poll that frees across segments purges each one it touches. So the fork would hold what is
  due beyond a budget for a later free or allocation, or for a purge the node schedules between its polls.
- ~~**The frees themselves.** If the bursts come from a few structures dropped whole, keeping their memory in use, as
  F136 did for a capture's collections, would spread or avoid the returns without the allocator's help. A trace of the
  callers of a long burst's first return finds them. That needs a build with frame pointers
  (`profile-shards-with-frame-pointers`).~~ Traced, at the user's choice: what empties is the shard's whole churn, the
  merges under a third of it, so no few structures can be kept in use instead.
- ~~**`off` beside the cell.** In process it held no more memory at the budget. Whether a deployed node may run it is
  the cell's question at 6 GiB and under pressure, and a node's after a peak.~~ Chosen, then measured in process at
  a node memory first: past its memory it evicts at every check and sits past its floor, 1.70 times the partitions.
