# O202's A/B: an encode step's copies from room its shard keeps

## What was measured

[O202](../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) writes
every copy an encode step makes into room its shard's thread keeps ([`StepCopy`](code:shoal-core/src/server/tables/walk/serializer.rs::StepCopy)). The copy's buffer is given back,
emptied, when its page is done with it.
[O180's runs](../../../docs/src/future-work/scans/link-pace.md#the-encode-steps-long-tail-o180) had found that a
scan paced to its link freed its copies and then waited past mimalloc's 100 ms purge delay. The freed memory was
returned to the kernel inside a later step and faulted back as it was used again.

- **Side A** is `a91797d6`, the tree before.
- **Side B** is `5465c402`, O202's commit.

[The predictions](predictions.md) were written before any round, with their decision rules. The raw captures,
`arms.json` and the allocator's and the cpus' traces are in `../shoal-benchmarks/shoal-spike-scan/results/o202/`.

## How

M24's exit harness with sides (`m24-exit-lab.sh`, `PACE_ONLY=1`, `AB_ORDER="A B"`), the settings in
`target/lab/o202-ab/env.sh`:

- **The node.** `m24-node`, the product's standalone node on mimalloc, on titan (Zen1, five shards, 6 GiB). Each
  side was built with znver1 at its commit in a worktree of its own (`target/lab/o202-ab/wt-{a,b}`).
- **The arms.** Each is a node made fresh and loaded with a million tagged rows of about a kibibyte, every one
  resident, and the reference cell beside a scan of them in rows from europa over the lab's gigabit:
  - unpaced (`none`);
  - at the default share, 25% (`p25`);
  - at 25% with the allocator never purging (`nopurge`, a diagnostic).

  Each was traced by `o180-alloc.bt` and counted by `perf stat` on the shards' cpus. The sampler read the node's
  resident set each second (`# rss`, new for this run).
- **Rounds.** Four, 06:24 to 09:43 UTC on 2026-12-13. In each, every arm on each side, the sides' order rotated by
  round and the arms' reversed, then the control, the cell alone, once on side A. A quick pass of every arm ran
  first, apart (`target/lab/o202-ab-quick`).
- **What held.** Every scan handed out every row once, 24 of 24, and no cell operation failed. Both hosts were held
  and put back, identical to their snapshots.
- **The tables.** `lab-report.py` set the sides beside each other ([the tables](lab-report.md)), and
  `m24-exit-report.py` wrote the harness's own report ([report.md](report.md)). A side's figure is the median of its
  rounds, `[least, greatest]`.

## What it found

| Paced at 25%, four rounds | A | B | B/A |
| --- | ---: | ---: | ---: |
| Encode steps past 100 µs on their own cpu, a 10,000 | 144.2 [137.1, 177.2] | 13.8 [11.0, 15.4] | 0.096, disjoint |
| Of them faulted, a 10,000 | 8.8 [7.0, 12.1] | 0.0 [0.0, 0.4] | disjoint |
| Every encode step's own cpu a row, µs | 0.788 [0.786, 0.830] | 0.589 [0.584, 0.602] | 0.747, disjoint |
| `MADV_DONTNEED` a second on the shards | 58.5 [51.8, 65.5] | 26.1 [25.0, 28.3] | 0.446, disjoint |
| Faults a second on the shards | 3,590 [3,377, 3,897] | 2,354 [2,312, 2,457] | 0.656, disjoint |
| The node's resident set, peak, MiB | 2,005 [1,985, 2,017] | 1,989 [1,984, 1,993] | 0.992 |
| The cell's read p99, µs | 1,176 [1,111, 1,293] | 1,090 [985, 1,427] | 0.926 |

| Beside it | A | B |
| --- | ---: | ---: |
| Unpaced: encode steps past 100 µs a 10,000 | 108.4 [90.8, 172.2] | 90.1 [52.2, 101.5] |
| Unpaced: cost a row, µs | 0.796 [0.756, 0.906] | 0.741 [0.709, 0.764] |
| Unpaced: `MADV_DONTNEED` a second | 14.5 [10.2, 23.7] | 21.1 [9.0, 23.4] |
| Unpaced: faults a second | 767 [371, 986] | 1,106 [864, 1,514] |
| Never purging: encode steps past 100 µs a 10,000 | 53.1 [49.0, 60.5] | 10.7 [6.0, 14.7] |
| Never purging: cost a row, µs | 0.553 [0.540, 0.563] | 0.514 [0.506, 0.514] |

- **A paced scan's encode steps no longer meet the purge.**
  - Their long steps fell to a tenth, below even side A's arm that never purged, and none of them faulted.
  - Every row cost a quarter less of its step's cpu, 0.036 µs above side A's arm that never purged.
- **The kept room also took the allocator's own slow paths out of the steps.** Never purging, side B's long steps
  were a fifth of side A's: a warmed step allocates no copy, so it never waits on mimalloc's page and segment work.
- **The shards still purge, about half as often.**
  - B's paced shards called `MADV_DONTNEED` 26.1 times a second, against its unpaced scan's 21.1 [9.0, 23.4], and
    faulted twice as often as beside it.
  - So something its pages free outside its encode steps still lies empty past the delay. Candidates are the rows
    path's chunks, made fresh for each page and freed on the connection's shard after the paced write. Nothing
    traced them.
  - Filed as [O230](../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps),
    applied on 2026-12-24 ([its record](../o230/README.md)): a page in rows' chunk roots, now kept by their shard's
    thread, after which a paced scan's shards purge and fault less than beside an unpaced one.
- **The room kept is small.**
  - No node evicted or checked its floor over any scan.
  - Every resident set stayed near 2 GiB of its 6, B's no higher than A's.
- **The cell saw nothing move.** Its read p99 and its operations overlapped between the sides beside every scan.
- **Not disjoint, but higher.** Side B's unpaced scan called `madvise` and faulted a little more often, and made more
  system calls past 100 µs (7.12 a second against 3.29).
- **Side A purged more than O180's tree did:** 58.5 calls a second, not 16.1, on a build thirteen days later. Why
  was not followed.

## Against O202's criteria

1. A paced resident scan's shards call `madvise(MADV_DONTNEED)` and fault at most as often beside it as beside an
   unpaced scan: **unmet**. B's paced scan's 26.1 and 2,354 a second lie above its unpaced scan's 21.1 [9.0, 23.4]
   and 1,106 [864, 1,514], though they are 0.446 and 0.656 times side A's.
2. A paced resident scan's long encode steps fall by the purge's share, and every step's own cpu a row falls toward
   the purge-off arm's: **met** (`encode-cpu-per-row`). Its long steps fell by 130.4 a 10,000, where the purge's
   share was 91.1, and its cost a row fell from 0.788 µs to 0.589, against the purge-off arm's 0.553. O180's
   0.77 µs was that tree's, before O188.
3. A node's resident set beside the cell stays within its budget with the kept room, and no row is evicted for it:
   **met**.
