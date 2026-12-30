# 557. A process's peak memory could be read below what it holds

## Symptom

A capture of `shoaladm bench` could record a store process whose peak resident memory was under its resident memory, which no
process has. It showed as a test: `processes_match_by_argv0`, which holds that the peak is no less, failed in about one run in
eight of `shoaladm`'s unit tests at full parallelism.

## Cause

The script the bench runs on each host ([`devices_script`](code:shoaladm/src/bench/devices.rs::devices_script)) read `VmRSS` and
`VmHWM` with a `sed` each, so `/proc/<pid>/status` was opened twice. The process runs on between the two, and where it gave memory
back in that time the second read could find a peak under the resident memory of the first. The kernel does mark the peak as memory
is freed; why its mark can be short of what was read a moment before was not looked into.

One read never shows it. The kernel works both lines out together, and writes a peak no less than the resident memory beside it
(`task_mem` in its `fs/proc/task_mmu.c`).

## Evidence

**Reproduced**, on `jove`, a 7.0 kernel.

- As it was filed (2026-12-22): 27 of 218 runs of `shoaladm`'s unit tests at full parallelism failed, and none of 17 at one
  thread. The five read each found the test's own process, its peak 544 to 3,716 KiB short, such as
  `rss_kib: 42436, hwm_kib: 38720`.
- The two reads as the cause (2026-12-25): a process that maps, touches and frees 24 MiB in a loop was read 1,000 times each way.
  Its peak was short 18 times by two `sed`s and never by one.
- The row that holds the script to one read, on the tree before the fix:

```text
thread 'bench::devices::tests::a_processs_memory_is_read_once' panicked at shoaladm/src/bench/devices.rs:856:9:
assertion `left == right` failed: sh -c 'place=0; for root in ; do ...
  left: 2
 right: 1
```

After the fix, 200 runs of the same tests at full parallelism, all 211 of them each time, had no failure (2026-12-25, on `jove`).

## The fix

One `sed` prints both figures from one read of the file. It takes them by their place, the peak first, which is the order the kernel
writes them in. The line the script prints keeps its fields and their order, so `parse_snapshot` and every saved capture are read as
they were. A process gone by then still reads as zero in both.

## Alternatives rejected

- **Raising the peak to the resident memory where it is less**, in `parse_snapshot`. It hides the two reads and records a peak
  nothing measured.
- **Loosening the test's assertion.** The assertion was right, and the script was not.

## Invariants to uphold

- **Figures of one process that are held against each other come from one read of its file.** A second read is of a later moment.
- **The `sed` prints the peak before the resident memory.** A figure added to it moves the places the `printf` after it takes.

## Still open

- A capture taken before the fix may hold a peak that is low, and nothing in it says so. Where the peak is under the resident
  memory it is certain; where it is not, it can't be told.
- The kernel's mark can itself be a little under the most a process ever held, as the short reads above show. One read makes the
  peak no less than the memory beside it, and no more exact than the kernel's.
- A process's cpu ticks come from another file, `/proc/<pid>/stat`, read just before. Nothing holds them against its memory.

## Tests

| Test | Where | What fails if the fix is reverted |
| --- | --- | --- |
| `a_processs_memory_is_read_once` | `shoaladm/src/bench/devices.rs` | The script opens a process's status twice; it fails every time |
| `processes_match_by_argv0` | `shoaladm/src/bench/devices.rs` | The test's own process has a peak under its resident memory, in about one run in eight; and, whatever the reads, if the two figures change places |

## Related

- [F94. The bench drives another store's S3 endpoints](../../features/bench-object-endpoints.md), which reads each store process's memory
- [F71. Device counters and node memory in a bench capture](../../features/bench-device-memory.md), whose script this is
- [Tests that fail under load](../flaky-tests.md#left-the-page)
