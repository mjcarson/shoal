# O168's run (2026-11-29)

A scan's page of one archived sorted partition with a fragment over its base, walked whole as a scan of its tablet,
beside one with no fragment. A fragment lies over every record of its base, so the page folds the partition into pieces
of its own. Before O168 the fold held every record until its last piece was made, and its page drew the read and a copy
of the whole. On O168 it lets each record of the base go once it has read past it, giving its room back, so its page
draws its read and one record's room (`fold_room`). The record is
[O168](../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made).
The logs and the full table are under `../shoal-benchmarks/shoal-spike-scan/results/o168/` (`r<n>-<side>.txt`,
`report.md`, which `report.py` prints). All of it ran on europa, the governor at powersave as the host was, storage on
the Optane's XFS, europa's tmdb node and reef running as they were.

| Log | What ran |
| --- | --- |
| `r1-before.txt` to `r8-before.txt` | `scan_edges`' `what_a_fragmented_partition_draws` in release (`run.sh`, then `START=5 run.sh`), the sides in the order before, after, after, before twice. `before` is the test binary built at 284159ba in a worktree beside the repo, this tree's `scan_edges.rs` copied in; `after` is O168's. Each was built into `/optane/shoal-target` after `cargo clean -p shoal-core -p shoal` there, and copied out, since both build the same artifact path. Each case is a node of its own, one shard (cores 0 to 7 excluded, so cpu 8) and a scan budget of 256 MiB, the test's own threads under `taskset -c 12-14`, the system allocator. Each writes one partition of kibibyte rows alone in its tablet, a start archiving it, then, for a fragment, sixteen of its rows spread over its keys rewritten and a start whose merge writes them as a fragment, then a start reading it from its archive. Five pages of it are walked whole, each timed with its pace's wait and its merge's own cpu (F157's `merge_cpu_ns`), and the node's scan budget's peak, which no other page shares, read after them. Then X19's E2 case: 17 MiB with a fragment on a node of four shards at their default budget of 32 MiB, served or refused |

Medians of four rounds a side, each round's figure the median of its five pages; every peak repeated to the byte:

| Partition | Peak / bytes before | Peak / bytes after | Page before (ms) | Page after (ms) | Merge cpu before (ms) | Merge cpu after (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 MiB, a fragment over it | 2.006 | 1.245 | 22.0 [21.7, 22.1] | 22.0 [21.5, 22.1] | 1.54 [1.51, 1.72] | 1.58 [1.57, 1.61] |
| 4 MiB, no fragment | 1.001 | 1.001 | 23.1 | 23.1 | 0.26 | 0.26 |
| 16 MiB, a fragment over it | 2.001 | 1.061 | 166.8 [166.3, 167.2] | 166.1 [165.4, 167.0] | 7.05 [6.96, 7.91] | 6.79 [6.65, 6.94] |
| 16 MiB, no fragment | 1.001 | 1.001 | 166.9 | 167.0 | 1.01 | 1.00 |
| 64 MiB, a fragment over it | 1.999 | 1.015 | 666.6 [664.0, 667.9] | 668.4 [667.3, 670.8] | 41.0 [39.2, 46.5] | 21.8 [20.7, 36.0] |
| 64 MiB, no fragment | 1.000 | 1.001 | 668.8 [667.5, 670.3] | 667.9 [665.9, 670.3] | 4.98 | 4.93 |

- **The draw.** A partition with a fragment over its base drew twice its bytes and now draws its bytes and one record's
  room: 8,784,528 bytes for 4,378,136 against 5,452,280, and 140,030,184 for 70,050,360 against 71,091,704 or so. The
  extra is the largest record of the base (1 MiB at the default bound), the fragment and a step's slack, drawn ahead
  with the reads. One with no fragment is handed out where its reads put it and is unchanged.
- **E2.** 17 MiB with a fragment on four shards at 32 MiB was refused `ResponseTooLarge` at once in all four before
  rounds, needing 37,222,312 bytes. It is served in all four after rounds, peaking at 19,675,128, its page 95 to 97 ms.
- **The time.** A page's time is its pace's, the default ceiling of 100 MiB/s, and did not move: the ranges overlap at
  every size. The merge's own cpu halved at 64 MiB and is about the same below it. A first run of the same code,
  before the measurement read the merge's cpu and the pace's wait, found the 64 MiB pages 664.4 to 665.6 ms before and
  669.6 to 670.6 after, disjoint over four rounds a side; this run did not repeat it.
