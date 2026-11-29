# Item 375's runs (2026-11-29)

What a scan's page of one archived 64 MiB partition holds its shard for, seen as the tail of a resident get on
the same shard. The record is [Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md).
Every log is in `../shoal-benchmarks/shoal-spike-scan/results/i375/`, at the name below. All of it ran on europa,
one shard in release, the governor at powersave as the host was, storage on the Optane's XFS.

| Log | What ran |
| --- | --- |
| `repro-1f37048f.txt` | F133's timing as it stood, `bounded_records::the_longest_hold_a_scan_page_makes_on_its_shard` at `1f37048f`, 64 MiB, under `taskset -c 8-14` |
| `repro-1f37048f-unpinned.txt` | The same with no `taskset` |
| `r1-system-xfs-pinned.txt` | `page_holds` on the system allocator, both paths, records of 1 MiB and 256 KiB, the shard's thread sampled |
| `r2-system-xfs-pinned.txt` | The same at 1 MiB, other processes' threads swept too |
| `c-<allocator>-<placement>-r<round>.txt` | The control: the shard on cpu 16, its default (`default`), against cpu 8 (`core8`, `PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), alternating, two rounds of each allocator, the client under `taskset -c 9-14` |
| `t-mimalloc-default-r<round>.txt` | Three runs on cpu 16 under `PAGE_HOLD_TRACE`, a bpftrace of the shard's thread naming the thread that held its cpu at each wait past 0.3 ms |

`taskset` did not place the shard in any of them: glommio pins it where its node's conf says, cpu 16 first on
europa ([item 472](../../../docs/src/appendix/known-issues.md#472-a-taskset-on-an-in-process-timing-places-none-of-its-nodes-shards)).
The runs before `r2` printed no cpu, and ran on cpu 16 too.
