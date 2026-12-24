# O230: what a paced scan's pages free, attributed and kept in use

## What was measured

[O230](../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps) was filed from [O202's run](../o202/README.md) on titan.
After O202, a resident scan in rows paced to 25% of the link still made its shards call `madvise(MADV_DONTNEED)` and
fault about twice as often as beside an unpaced scan. Its encode steps took none of it any more, so something a paced
page frees outside them lay empty past mimalloc's 100 ms purge delay.

This record holds three runs on titan, every one with the node at the deployed allocator setting (`ALLOC=node`:
`MIMALLOC_PURGE_BUDGET=50` and `MIMALLOC_GENERIC_COLLECT=1000000` beside `MIMALLOC_PURGE_DELAY=100`), as decided
with the user:

1. **The attribution**: one build with frame pointers, every free that empties a page traced by its stack.
2. **Side B traced**: the first build of the fix, one round, after the A/B's quick pass showed it had not worked.
3. **The A/B**: four rounds, the tree before O230's code against the fix.

[The predictions](predictions.md) were written before each run's first round, with their decision rules. The raw
captures, `arms.json`, the allocator's traces and the frees traces are in
`../shoal-benchmarks/shoal-spike-scan/results/o230/` (`attribution`, `side-b-frees`, `ab`). The reports this
record quotes are copied beside it: [attribution-report.md](attribution-report.md) and
[attribution-frees-report.md](attribution-frees-report.md), [side-b-frees-report.md](side-b-frees-report.md), and
[ab-lab-report.md](ab-lab-report.md) and [ab-frees-report.md](ab-frees-report.md).

## How

M24's exit harness in its pace sweep (`m24-exit-lab.sh`, `PACE_ONLY=1`, `ALLOC=node`), the settings in
`target/lab/o230/env.sh`, `target/lab/o230-fpb/env.sh` and `target/lab/o230-ab/env.sh`:

- **The node.** `m24-node`, the product's standalone node on mimalloc (the fork at `../libmimalloc-sys`, linked
  beside each worktree since 7aa7b930), on titan (Zen1, five shards, 6 GiB).
- **The arms.** Each is a node made fresh and loaded with a million tagged rows of about a kibibyte, every one
  resident, and the reference cell beside a scan of them in rows from europa over the lab's gigabit:
  - unpaced (`none`) and paced to 25% (`p25`), each traced by `o180-alloc.bt` and counted by `perf stat`;
  - the same two traced by `o230-frees.bt` (`nonef`, `p25f`, `freestrace=1`), whose purge counts are not read,
    since its probes cost every free across threads a stack walk.
- **`o230-frees.bt`** (new) counts, on the shards' cpus, three ways a page empties, each by its stack and by the
  block size of its page: a page retired by its own thread's free (`_mi_page_retire`), a block freed by another
  thread (`mi_free_block_mt`), and a page handed back to its segment, which schedules its purge
  (`_mi_segment_page_free`). O195's `o195-page-frees.bt` probed only the last, whose stack is the collector's, not
  the free that emptied the page. `frees-report.py` sums the 5 s blocks wholly inside each scan.
- **What held.** Every scan in every run handed out every row once, and no cell operation failed. Both hosts were
  held and put back, identical to their snapshots, after each run.

## The attribution (2026-12-23, two rounds)

One build at 7aa7b930, `-C force-frame-pointers=yes` and mimalloc's C with `-fno-omit-frame-pointer`; 23:48 to
00:49 UTC. A `cargo check` rust-analyzer started on europa overlapped the first round's `none` arm's warm-up and the
first 10 s of its window before the scan, and was stopped; it touched no scan's window.

| Two rounds, `[least, greatest]` | Unpaced (`none`) | Paced at 25% (`p25`) |
| --- | ---: | ---: |
| `MADV_DONTNEED` a second on the shards | 13.3 [3.6, 22.9] | **35.6 [30.4, 40.8]** |
| Faults a second on the shards | 1,000 [490, 1,511] | **2,374 [2,326, 2,422]** |
| System calls past 100 µs a second | 3.8 [0.3, 7.3] | 10.9 [9.8, 12.0] |
| The node's resident set, peak, MiB | 1,989 [1,987, 1,992] | 1,995 [1,994, 1,996] |
| The cell's read p99, µs | 1,419 [1,199, 1,638] | 956 [922, 989] |
| The scan's seconds | 10.5 [9.2, 11.9] | 33.2 [33.1, 33.3] |

What the paced scan's shards emptied, MiB a second beside it (`p25f`, two rounds):

| | Every block size | 65,536 B |
| --- | ---: | ---: |
| Retired by their own thread's free | 37.3 [35.5, 39.1] | 25.3 [24.9, 25.8] |
| Freed across threads | 24.4 [22.1, 26.7] | 21.6 [19.4, 23.7] |
| Emptied back to their segment | 23.2 [22.3, 24.0] | **19.2 [18.2, 20.2]** |

- **The gap held at the node's setting**, wider than O202's: both figures disjoint.
- **The roots' block size was 83% of what the paced scan's shards emptied.** mimalloc's 65,536 B bin holds a
  chunk's root of a step's bytes at most, in medium pages of eight.
- **Across threads the roots led**: 22.4 of the 24.4 MiB a second freed across threads was the connection's shard
  dropping a written answer's range (`drop_glue<RangeParts>` in `client_tx_relay`), at that block size.
- **The roots went back both ways**, not through retired pages alone as predicted: the connection's own shard's
  roots dropped by the same range (8.2 MiB a second retired) and a root grown by its serializer (4.2), beside the
  21.6 freed across threads.

The unpaced scan frees more of every block size a second, since it moves the rows 3.6 times as fast (149.8 MiB a
second retired, though its scan of about 10 s held a whole 5 s block of the trace in one round only); its shards use a
page again before it waits out the purge's delay. So the gate, decided with the user, opened on the roots, and the
fix was built: 535863a2, `KeptRoot` (`shoal-core/src/server/tables/walk/kept_roots.rs`).

## Side B traced (2026-12-24, one round)

The A/B's first quick pass (`target/lab/o230-ab/captures-quick-535863a2`) found 535863a2's side freeing the roots'
block size across threads as side A did (29.1 MiB a second against 30.8), and retiring 58 MiB a second of 32 KiB
pages, new. One round of 535863a2 with frame pointers (`side-b-frees`, 01:31 UTC) named both:

- **75 MiB a second of pages retired inside the root's serializer** (`AlignedVec::do_reserve` under
  `KeptRoot::write`): rkyv growing a root's buffer a doubling at a time. A root was reserved at its size in line
  (`Gathering::inline_bytes`), which counts only its rows' archived shapes, so a chunk of the lab's kibibyte rows
  held out of line asked for a few kibibytes and grew to 64 KiB.
- **19.3 MiB a second freed across threads inside `KeptRoot`'s drop**: a thread's room refusing roots. A root
  grown to 64 KiB went home filed under the step's class, which no root asked for again, so a thread's room filled
  to its 4 MiB and refused every root after.

44fa9d44 reserves a root at what its rows hold where they lie, up to a step's bytes (`Gathering::root_room`), and
takes the smallest kept room that holds it (`KeptCopies::take_at_least`). A cold thread's first root of such rows
now allocates once, where it allocated eight times
(`a_chunk_of_rows_held_out_of_line_is_written_into_kept_room_and_never_grown`). Side A grew its roots the same way:
O177's reservation held only for rows held in line. Its quick pass (`captures-quick-44fa9d44`) emptied none of the
roots' block size.

## The A/B (2026-12-24, four rounds)

Side A is b682c74d, the tree before O230's code, and side B is 44fa9d44. Both were built with znver1 and one codegen
unit, without frame pointers, and run four rounds with the sides' order rotated by round, 02:14 to 05:17 UTC. The
reports are [ab-lab-report.md](ab-lab-report.md) and [ab-frees-report.md](ab-frees-report.md), and the predictions
[are marked](predictions.md#the-runs-result-2026-12-24).

| Four rounds, `[least, greatest]` | A unpaced | B unpaced | A paced at 25% | B paced at 25% |
| --- | ---: | ---: | ---: | ---: |
| `MADV_DONTNEED` a second on the shards | 17.9 [11.4, 35.9] | 12.6 [9.2, 13.8] | 35.2 [33.1, 37.0] | **6.2 [5.5, 8.1]** |
| Faults a second on the shards | 827 [515, 1,458] | **244 [213, 275]** | 2,301 [2,257, 2,403] | **189 [183, 198]** |
| System calls past 100 µs a second | 4.81 [0.86, 8.78] | 0.28 [0.00, 1.38] | 10.85 [10.28, 11.52] | **0.05 [0.03, 0.12]** |
| Encode steps past 100 µs on their own cpu, a 10,000 | 84.3 [73.6, 159.4] | 100.3 [71.4, 127.0] | 12.9 [10.1, 19.7] | 15.2 [5.0, 16.7] |
| Every encode step's own cpu a row, µs | 0.776 [0.753, 0.870] | 0.787 [0.748, 0.849] | 0.625 [0.616, 0.638] | **0.607 [0.596, 0.616]** |
| The node's resident set, peak, MiB | 1,987 [1,982, 2,017] | 1,989 [1,978, 1,991] | 1,992 [1,987, 1,998] | 1,994 [1,987, 2,002] |
| The cell's read p99, µs | 1,612 [1,155, 3,755] | 1,380 [1,137, 1,630] | 1,014 [961, 1,343] | 926 [876, 1,325] |
| The scan's seconds | 10.4 [9.0, 11.4] | 10.2 [9.4, 10.9] | 33.3 [33.3, 33.3] | 33.3 [33.2, 33.3] |

Bold is disjoint from the same arm's other side. The control, the cell alone, read at p99 in 482 [480, 504] µs with a
resident set of 2,017 [2,010, 2,020] MiB. No node evicted in any arm, and the purge and faults before each scan did
not move (`MADV_DONTNEED` 2.4 against 3.3 a second paced, faults 109 against 108).

What the paced scan's shards emptied, MiB a second (`p25f`, four rounds a side):

| | A, every block size | B, every block size | A, 65,536 B | B, 65,536 B |
| --- | ---: | ---: | ---: | ---: |
| Retired by their own thread's free | 34.7 [33.3, 39.5] | 10.0 [7.9, 11.8] | 24.8 [24.5, 25.3] | none |
| Freed across threads | 27.6 [27.0, 28.1] | 2.05 [2.03, 2.08] | 24.6 [23.6, 25.0] | none |
| Emptied back to their segment | 20.3 [20.2, 23.3] | 2.8 [1.2, 4.9] | 17.7 [17.4, 18.3] | none |

- **A paced scan's shards now purge and fault less than beside an unpaced scan:** 6.2 calls a second against 12.6, and
  189 faults against 244. Before O230 they made 2.8 times the unpaced scan's calls. O230's criterion is met.
- **The roots' block size is gone from every column.** A root goes back to its thread's room through `KeptRoot`'s
  drop and frees nothing; what B's paced shards still empty is the same few block sizes A's empty beside the roots
  (3,072, 1,024, 12,288 and 14,336 B, under 3 MiB a second each).
- **The unpaced scan gained too.** Its shards fault a third as often (244 against 827, disjoint), though their purge
  overlaps A's. An unpaced page's roots are freed across threads as well; they lay empty for less time.
- **Nothing it keeps was seen to cost.** The kept room is up to 4 MiB a shard (20 MiB on titan), and B's resident set
  stayed within A's ranges, its peak 2 MiB higher. The cell's read p99 did not rise, and a paced encode step's cpu a row
  fell by 3%, disjoint.

## Against O230's criterion

"A paced resident scan's shards call `madvise(MADV_DONTNEED)` and fault at most as often beside it as beside an
unpaced scan, on titan, by o180-alloc.bt": **met**, by `lab-report.py`'s criterion 1: 6.2 [5.5, 8.1] calls a second
against 12.6 [9.2, 13.8], and 189 [183, 198] faults a second against 244 [213, 275].

## What is left

- A page in partitions lays its heads into buffers of its own, and an ordered page's and a listing's roots are wrapped
  unkept, so each is still freed where its connection's shard drops it: filed as
  [O247](../../../docs/src/appendix/optimizations.md#o247-a-scans-pages-in-partitions-ordered-pages-and-listings-still-free-their-buffers-on-the-connections-shard),
  not traced.
- A root's range still boxes its owner (`Bytes::from_owner`), one small allocation a root, as before.
- A root is drawn from the scan budget by its length (`held_bytes`), not by the room it sits in, before O230 and after.
