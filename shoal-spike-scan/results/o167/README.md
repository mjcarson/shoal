# O167's run (2026-11-29)

A cluster of one's merges of one-line updates to a sorted partition of 64 MiB in pieces, one after another, beside a
resident get on the same shard. An update is a write an F61 fragment cannot carry, so every merge reads the partition
and writes it again. Rewritten whole, as every build before O167 merged it, a merge reads, folds, applies and writes
all 85 records. In pieces it reads the records its search needs and rewrites only the piece the update lands in,
keeping the other 84 where they lie. Both sides are one build: `faults::rewrite_pieces_whole` forces the whole path
for an arm. The record is
[O167](../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole).
The log is `../shoal-benchmarks/shoal-spike-scan/results/o167/run.txt`. All of it ran on europa, the governor at
powersave as the host was, storage on the Optane's XFS, europa's tmdb node and reef running as they were.

| Log | What ran |
| --- | --- |
| `run.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=merge`: an arm a side in the order whole, pieces, pieces, whole (`PAGE_HOLD_MERGE_SIDES`). Each arm is a fresh cluster of one at wire 24, its shard on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), its control thread on cpu 9 and the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms, no archive pass and every batch merged (`fragment_max_chain: 0`). Each arm writes a partition of 64 MiB at the 1 MiB bound and a cell of 50 lines and merges them. It times the cell's gets 3 s alone, then 8 s beside merges one after another: each is an update of the partition's middle line or its last, in turn, its segment sealed and handed off, and the merge waited for by the process's merge counter (`faults::merge_counts`), which also gives what each merge wrote, kept and rewrote |

| Arm | Merges in 8 s, median | A merge: written, pieces kept, rewritten | Cell alone: p99, max, past 1 ms in 3 s | Cell beside: p99, max | Beside: past 1 ms, past 5 ms |
| --- | --- | --- | --- | --- | --- |
| rewritten whole, round 1 | 45, 181 ms | 69,022 KiB, 0, 85 | 36 µs, 247 µs, 0 | 136 µs, 82,303 µs | 44, 44 |
| in pieces, round 2 | 1,475, 4 ms | 503 KiB, 84, 1 | 35 µs, 2,431 µs, 1 | 504 µs, 1,053 µs | 5, 0 |
| in pieces, round 3 | 1,472, 4 ms | 503 KiB, 84, 1 | 37 µs, 685 µs, 0 | 505 µs, 1,122 µs | 3, 0 |
| rewritten whole, round 4 | 46, 177 ms | 69,022 KiB, 0, 85 | 37 µs, 2,263 µs, 1 | 137 µs, 81,975 µs | 45, 45 |

The partition was 85 records at the 1 MiB bound.

- **Rewritten whole.** Each merge wrote all 69,022 KiB of the partition again and held the shard for its fold in one
  poll of the compactor. Every merge made one get wait past 5 ms, 82.3 and 82.0 ms the longest, and the shard was on
  its cpu for 3.5 s of the 3.5 s its slow gets spanned.
- **In pieces.** Each merge wrote 503 KiB, the updated piece alone. That is the middle piece or the last, which is
  smaller, in turn, so 137 times fewer bytes. Each took 4 ms against 181 and 177, so 32 times as many merges ran in the
  window. None made a get wait past 5 ms. The slowest waited 1.05 and 1.12 ms, the shard on its cpu for most of each,
  one piece's decode, apply and serialize in a poll.
- **The p99.** The cell's p99 beside the merges rose from 136 and 137 µs to 504 and 505, since 1,475 and 1,472 merges
  each put their segment's hand-off, their piece's work and their sync on the shard in the 8 s, against 45 and 46.
