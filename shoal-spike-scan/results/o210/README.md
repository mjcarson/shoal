# O210's A/B in process

A sorted partition a write starts where the archive map rules its key out starts whole (`SortedPartition::whole`),
against every new partition starting over the disk (`check_disk`), on O188's harness, 2026-12-15. **Applied**, both of
[O210](../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive)'s
performance criteria holding. Its rule was its node's two performance criteria, written before the code:
a scan of the resident sorted events in rows issues at most 1% of side A's archive reads, and takes at most half
side A's seconds, the ranges disjoint.

- [`inproc.sh`](inproc.sh): the run. Side A built at abcf1b45 in the worktree `../shoal-o210-a`, side B at 1acb8836
  in the repo, each `cargo test --release -p shoal --test scan_cpu --no-run` as one codegen unit into a target dir of
  its own under `target/lab/o210`, one after the other. Four rounds a side, A B B A A B B A, each a whole run of
  `what_an_encode_step_costs` on mimalloc, the data on the Optane wiped before each, the shard on cpu 8 under
  `powersave`, the client on cpus 12 to 14, europa's tmdb node stopped for the run and started again after
  (reef.service never touched).
- [`inproc-report.py`](inproc-report.py) and [`inproc-report.md`](inproc-report.md): each way's sides beside each
  other, a round's figure the median of its three runs, and the criteria judged.
- The runs and the summary (each binary's sha256, the host's state) are in
  `../shoal-benchmarks/shoal-spike-scan/results/o210/inproc`.

Median [least, greatest] over four rounds a side:

| The events, a kibibyte each | Side A | Side B | B/A |
| --- | ---: | ---: | ---: |
| Archive reads, a scan in rows | 1,946 [1,946, 1,946] | 7 [7, 7] | 0.004 |
| A scan in rows, s | 1.880 [1.785, 1.885] | 0.167 [0.165, 0.168] | 0.089, disjoint |
| Filtered to one kind in a hundred, s | 1.854 [1.755, 1.869] | 0.099 [0.099, 0.101] | 0.053, disjoint |
| The shard's cpu over a scan in rows, ms | 293 [287, 299] | 152 [150, 153] | 0.518, disjoint |
| The client's cpu over a scan in rows, ms | 67.9 [67.2, 68.8] | 44.4 [44.0, 44.9] | 0.654, disjoint |

The items' ways, which O210 does not touch, overlapped side against side on every figure, every one of them read
from memory with no archive read. The seven reads left are partitions whose first insert met a false positive of the
map's run filters (the harness's map commits a run every 256 entries, at ten bits a key): such an insert is parked
on a read, released as one a read was tried for, and starts its partition over the disk as before.

## Evidence before the fix

The tests written first, run on the tree before the fix (abcf1b45 and the tests alone):

```text
---- fresh_sorted_partitions_walk_from_memory_once_merged stdout ----
assertion `left == right` failed: the groups as (from memory, from an archive, archive reads)
  left: (100, 0, 100)
 right: (100, 0, 0)

---- a_partition_written_fresh_is_never_looked_up stdout ----
assertion `left == right` failed: a partition that started whole asked storage about itself
  left: 2
 right: 0
```

Every one of the walk's hundred merged groups was handed out from memory after a read of its archive, and each of the
two partitions written and never flushed asked storage once.
