# O215: a merge's polls past 1 ms at a node's allocator setting, measured and attributed

[O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard) asked what is left of a merge's polls past 1 ms of their own cpu once a merge runs at the allocator
setting every deployed node runs, measured against [O192](../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s, and what holds what is left. Its premise, a
step seeing its goal's timer late, was already struck by [O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s runs: every long poll was one item past
the goal on the thread's own clock. This record runs O192's two sides again at the node's setting and joins each long
poll to what the kernel and the allocator did inside it.

Everything ran on europa (Ryzen 9 7945HX, kernel 7.0.0-48, THP `madvise` with `defrag` at `madvise`, no
`CONFIG_IRQ_TIME_ACCOUNTING`, so interrupt time lands on a thread's clock) on 2026-12-19 at `d244f07a`, in process:
`shoal/tests/merge_holds.rs`'s `what_a_merge_holds`, a cluster of one of four shards, new 1 KiB partitions, a 10 s
warmup and a 30 s window, the client on cpus 12 to 15, mimalloc at a node's setting (`MIMALLOC_GENERIC_COLLECT=1000000`,
`MIMALLOC_PURGE_DELAY=100`, `MIMALLOC_PURGE_BUDGET=50`), the governor at `performance`, `shoal-tmdb` and its timers
held by [`inproc.sh`](inproc.sh). The host's swap was 6.1 of 8 GiB used throughout. The predictions,
[predictions.md](predictions.md), were committed before any round (`a1871abc`).

## The criterion is met

[ab-report.md](ab-report.md): `SIDES=on,held DEPTHS=32,256 ROUNDS=8 NAME=ab sh shoal-spike-scan/results/o215/inproc.sh`,
32 runs, the sides alternating, `held` the tree before O192 (`faults::hold_merge_yields`). Medians and ranges a run:

| Figure | 32: held | 32: on | 256: held | 256: on |
| --- | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 232 [222, 249] | 1.5 [0, 138] | 647.5 [582, 724] | **34 [18, 436]** |
| merge polls past 10 ms | 45 [44, 47] | 0 [0, 18] | 99 [93, 106] | 2 [1, 121] |
| longest merge poll, µs | 19,179 [16,602, 37,459] | 2,434 [622, 41,052] | 95,287 [23,125, 149,029] | 52,456 [44,847, 94,601] |
| settle polls past 1 ms | 104.5 [95, 114] | 0 [0, 0] | 306.5 [253, 352] | 0.5 [0, 6] |
| inserts a second | 51,360 [50,058, 52,876] | 53,235 [51,072, 54,109] | 111,129 [104,456, 118,450] | 115,704 [101,038, 118,334] |
| insert p99, ms | 2.531 [2.371, 2.718] | 2.367 [2.257, 2.604] | 12.74 [12.27, 13.87] | 7.938 [7.468, 9.27] |
| insert p99.9, ms | 12.27 [11.59, 18.56] | 5.921 [5.635, 6.799] | 40.62 [37.98, 45.08] | 12.22 [11.69, 40.83] |
| a merge job, ms | 132.7 [129.6, 137.7] | 164.9 [162.4, 182.7] | 199.2 [192.2, 206.4] | 293.9 [283.4, 334.9] |

**O215's criterion**, a merge's polls past 1 ms at 256 in flight under a tenth of O192's `on` (679, so 67.9), **is
met**: 34 at the median, 0.050 of O192's figure and 0.053 of this session's `held`, the ranges apart. Its range
reaches 436 in round 2 at 256, and 280 in round 1, the long polls of both mostly the read phase's system time (1.8 s
and 3.4 s of it against 81 and 130 ms of their user time); rounds 3 to 8 at 256 were 18 to 42.

O192's own criteria 2 and 3, read at this setting: a merge's polls past 1 ms are 0.0065 of `held`'s at 32 and 0.053
at 256, so its hundredth is met at 32 alone, and its longest poll is past its 1 ms at both depths, 2.4 and 52 ms at
the median, each the kernel's (below).

## What holds what is left

[trace-report.md](trace-report.md): `TRACE=1 SIDES=on DEPTHS=256 ROUNDS=8 NAME=traced`, the binary started stopped and
[`o215-polls.bt`](../o215-polls.bt) put on every cpu but the client's before it went on. The harness kept each merge
poll past 1 ms of its own cpu whole (`faults::merge_long_polls`: its end on the monotonic clock, its thread, its phases,
its longest item's steps, its user and system time), and [`trace-report.py`](trace-report.py) joined each to the
trace's interval for that poll, which opens at the poll's thread clock read just after its `getrusage` and closes at
the next. All 278 joined, and no interval past 1 ms of cpu inside a run's window was left unjoined.

| What held it | Round 1, the session's first | Rounds 2 to 8 | Inside them |
| --- | ---: | ---: | --- |
| huge-page faults | 155 | 58, in rounds 2 to 5 | round 1: 1.42 of their 1.43 s of cpu, 79% of it direct compaction and 19% direct reclaim; rounds 2 to 5: 0.80 s, 89% of the faults' time compaction |
| mimalloc's collection | 6 | 30 | 0.9 to 1.4 ms of collection each, in read, write and repoint |
| the merge's own work | 2 | 27 | one apply item a shard a run, 1.0 to 2.5 ms of its own: a map's doubling (below) |
| interrupts and softirqs | 0 | 0 | 2.1% and 1.0% of the polls' cpu |

- **Huge-page faults with direct compaction ([O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds))** are most of them, and every poll past 10 ms: the
  longest, 137 ms of a settle poll, held one huge-page fault, 136 ms of it in `try_to_compact_pages`. They came while
  the host compacted: its compaction stalls were 2,408 in round 1, 61 to 465 in rounds 2 to 5 and none from round 6,
  and from round 6 no long poll was the kernel's. The A/B, its `on` runs between `held`'s, kept the read phase's
  system-heavy polls in every round (9 to 31 a run in rounds 3 to 8, untraced).
- **mimalloc's collection** at the node's ceiling ([O194](../../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)) still takes 0.9 to 1.4 ms, and so lands in 4.5
  polls a run, each one it took just past 1 ms (1.0 to 1.65 ms of cpu).
- **The merge's own work** is one stretch, a rehash of the compactor's map of a job's partitions.
- **None is a step that ran on.** Each poll is one item made long by what ran inside it, a fault's compaction, a
  collection or a rehash, which no step between items can split: what is left cannot end within the goal and an item
  by stepping. [O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget)'s budget left them no purge to speak of (`madvise` and `munmap` 0.8 ms of 879 ms in
  rounds 2 to 8).

## The apply stretch: a map's doubling

In the A/B every `on` run at 256 had exactly four apply polls past 1 ms, and every one of the traced run's 29
own-work polls was apply's, one a shard a run, one item between two of apply's steps (`compactor.rs:1905` to itself),
mostly user time. Two more runs of one round of `on` at 256 named it:

- **`rehash`** ([rehash-report.md](rehash-report.md)): [`o215-rehash.bt`](../o215-rehash.bt), a uprobe on every
  `reserve_rehash` of the binary, read by [`rehash-report.py`](rehash-report.py). Each of the run's four apply polls
  past 1 ms (1,406 to 5,305 µs of cpu) held a rehash that returned 9 or 10 µs before the poll ended, on its thread, of
  1,222, 1,292, 1,498 and 5,181 µs. The probe prints its end's low 32 bits of µs (bpftrace's `%d`), which the report
  joins modulo 2^32.
- **`applyperf`**: `perf record -F 4999 -k CLOCK_MONOTONIC -p <pid>` across the run, and each apply poll's samples
  taken by its thread and interval (`perf script --tid <tid> --time <end - wall>,<end>`, kept as
  `applyperf.samples`): `HashMap<u64, UnsortedPartition<Reading>>::insert`, `reserve_rehash`, SipHash's `write` and
  `hash_one`, and the kernel's `kernel_init_pages` for the new table's pages.

The map is `FileSystemCompactor::loaded`, made with room for 1,000 partitions (`fs.rs:404`). A job inserts every
partition it applies into it, so the map doubles as a job outgrows it and keeps what it grew to: the doubling that
passes 1 ms is the largest, once a shard a run in a harness whose every run starts its node. Both tools name the
rehash `RawTable<(u64, HashSet<MergeDbTableNames>)>::reserve_rehash`: the linker folded it with `loaded`'s identical
code, a 56-byte entry hashed by its `u64` key with std's `RandomState`, and the only map of that layout, a shard's
`compacting`, holds a few segments. The merge's `changes` grows the same way in the read phase, 628 µs at the most.
Filed as [O238](../../../docs/src/appendix/optimizations.md#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item).

## Found beside it: a shard's maps doubling in one poll

The same probe named the run's longest stalls, outside the merge. On the shards' threads the eviction list
(`memory::EvictionList`'s `LruCache`, keyed by table and partition) rehashed in one call 10.7 to 12.6 ms at one doubling
and 27.8 to 135.7 ms at the next, near the run's end, and a tablet's resident map (`MaybeLoaded` partitions by key)
13.7 to 61.6 ms at its last ones: 19 and 10 rehashes past 1 ms in the run. The run's longest insert was 146.8 ms, a
135.7 ms rehash in the window, and in the A/B the inserts' longest at 256 was 59.9 to 148.4 ms on `on` and 71.6 to
170.2 ms on `held`, which these likely are (joined in this one run only). [O109](../../../docs/src/appendix/optimizations.md#o109-a-tablets-resident-map-starts-empty-and-grows-by-doubling) priced what a map's
doubling costs a load's rate; this is what it costs one poll. Filed as [O239](../../../docs/src/appendix/optimizations.md#o239-a-shards-eviction-list-and-resident-maps-grow-by-doubling-in-one-poll).

## The predictions

1. **Held.** `on` at 256 was 34 at the median, in the 15 to 45 predicted, under 67.9.
2. **Held.** `held` was 647.5 at 256 and 232 at 32; `on` over `held` 0.053 and 0.006, the ranges apart at 256.
3. **Held at the median**, 1.5 at 32; the session's first run reached 138.
4. **Held, narrowly.** Inserts a second 1.041 of `held`'s at 256; a merge job 1.476 at 256 and 1.243 at 32.
5. **Held for the session's first run, though it was not alone.** `on` at 32 in round 1, the session's first run,
   had 138 against 0 to 6 in the others, slow in read, load and write; but at 256 round 2 (436) was slower than round 1
   (280). In the traced session round 1 had 163 against 7 to 33.
6. **Half held.** 58 of rounds 2 to 8's 115 polls (50.4%) were the kernel's; but 12 of the 27 own-work polls ran past
   1.5 ms of cpu, up to 10.2 ms with 2.5 ms of their own: the rehash.
7. **Held.** Interrupts and softirqs were 1.0% of the polls' cpu in rounds 2 to 8 and 2.1% in round 1.
8. **Held.** 155 of round 1's 163 were huge-page faults, compaction 78% of their cpu.
9. **Failed, narrowly.** 36 polls named for a collection over eight runs, 4.5 a run, but 6, 6 and 7 in three of them.
   The process collected 58 to 66 times a run, 15 or 16 a shard, not twenty.
10. **Failed, the other way.** The traced run's rounds 2 to 8 had 14 [7, 33] against the A/B's 32 [18, 436] for its
    own: fewer, not more, since its runs followed one another at one depth with no `held` run between, and from round
    6 its host had stopped compacting. The probes cost its inserts a second 0.89 of the A/B's `on` (103,479 against
    115,704).

## Files

Here: [predictions.md](predictions.md), [inproc.sh](inproc.sh), [trace-report.py](trace-report.py),
[rehash-report.py](rehash-report.py), [ab-report.md](ab-report.md), [trace-report.md](trace-report.md),
[rehash-report.md](rehash-report.md), and beside them [`o215-polls.bt`](../o215-polls.bt) and
[`o215-rehash.bt`](../o215-rehash.bt). In `../shoal-benchmarks/shoal-spike-scan/results/o215/inproc/`: `ab.jsonl`,
`traced.jsonl` and `traced.trace`, `rehash.jsonl` and `rehash.out`, `applyperf.jsonl` and `applyperf.samples`, the
quick passes, each run's build log and `summary.txt`.
