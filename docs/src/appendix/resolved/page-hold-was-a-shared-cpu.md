# 375. A get beside a 64 MiB partition's pages waited for its cpu behind another process, not for the pages

## Symptom

F133's timing (`bounded_records::the_longest_hold_a_scan_page_makes_on_its_shard`) ran on europa, one shard
in release, with the governor at powersave. It got a resident partition one get after another, for 3 s
alone and then for 8 s beside back-to-back scan pages of one archived partition of 64 MiB in bounded
records. About one get a page took longer than a millisecond, at most 2.0 to 2.7 ms. 3 s alone made none:

| 64 MiB partition | Pages in 8 s | Gets past 1 ms | Gets past 5 ms | Longest get |
| --- | --- | --- | --- | --- |
| Records of at most 1 MiB | 12 | 11 | 0 | 2.0 ms |
| Records of at most 256 KiB | 12 | 15 | 0 | 1.2 ms |

A quarter of the bound made it no shorter. Keeping every page's bytes until the gets ended changed
nothing, and [F134](../../features/walked-records-uncopied.md#performance) ended the page's copies and
halved its fresh memory with no change either. So it was filed against the page: something per page,
proportional to its 64 MiB, with the page's reads into fresh buffers the first suspect.

## Cause

**It was never the page's work.** Each get past a millisecond was the shard's thread woken and waiting
for its cpu, which a thread of another process held. Europa runs a Shoal node of its own and the
Claude Code CLI that drove the run, and the test's shard shared its cpu with both.

- **A node of one shard on europa runs it on cpu 16.** `Resources::cpus` leaves out cpu 0 and takes one
  thread a physical core, core 0's first, so the first shard of a node with no `exclude_cores` is cpu 0's
  sibling. A `taskset` on the test does not move it: glommio pins each executor to the cpu its node chose,
  whatever mask the process started under ([Resolved #472](timings-placed-off-pinned-cores.md)).
- **Cpu 16 is not the test's alone.** Europa's own tmdb node pins its object executor there. Its control
  thread is on cpu 0, the same physical core. Unpinned work lands there too: the CLI's threads (`claude`,
  `JITWorker`, `mi-scavenger`) are free to run anywhere.
- **A shard that sleeps and wakes often loses its cpu at the wake.** Beside pages on cpu 16 the shard's
  thread gave its cpu up about 18,400 times a page, once a wait for a read. Each wake that found another
  thread on its cpu waited behind it for up to a scheduler slice, about 3 ms. Beside the pages the shard
  had many more chances to find its cpu taken than alone, which is why the windows alone were clean
  before.

The pages' own work never held the shard near a millisecond. Their loop steps were at most 14 µs, the
longest poll of their merges, wave readers or tasks at most 221 µs, and the shard took no page fault
during a slow get.

## Evidence

**Established by measuring it** (2026-11-29), on europa at `1f37048f` and the change after it. Every
figure is in `../shoal-benchmarks/shoal-spike-scan/results/i375/`.

**On today's tree the tail was mostly gone, before anything changed.** F133's timing as it stood, storage
on the Optane's XFS (`/optane/shoal-target/tmp`):

| 64 MiB partition | Under `taskset -c 8-14`: past 1 ms in 8 s, longest | No `taskset`: past 1 ms in 8 s, longest |
| --- | --- | --- |
| Records of at most 1 MiB | 0, 339 µs | 0, 337 µs |
| Records of at most 256 KiB | 0, 410 µs | 1, 1,830 µs |
| One whole record, before F133 | 50, 18.8 ms | 64, 19.6 ms |

**The attribution.** `page_holds::what_a_large_partitions_page_holds_its_shard_for` (ignored, new) runs the
same arms, through the admin walk and through a client's scan pages, on the system allocator or on
mimalloc at a purge delay of 100 ms as the units run it. It does three things:

- **It samples the shard's thread every tenth of a millisecond** from another cpu: its `schedstat` (time
  on its cpu, time runnable and waiting) and its `stat` (faults). It reads every other thread of every
  process every quarter second.
- **Under `PAGE_HOLD_TRACE` it runs `sudo -n bpftrace`** with probes naming the shard's thread alone. Each
  time the shard waited past 0.3 ms to have its cpu back, it records the thread that ran just before.
- **Each get past a millisecond is set beside what the shard was doing over it.**

The first runs, with the shard on cpu 16:

| Arm (64 MiB, records of 1 MiB) | Gets past 1 ms | Their time: shard on its cpu, waiting for it, asleep | Minor faults |
| --- | --- | --- | --- |
| Admin walk, alone | 2 | 350, 4,247, 50 µs | 0 |
| Client's scan, beside | 3 | 427, 8,526, 83 µs | 0 |
| Admin walk at 256 KiB, beside | 2 | 224, 2,869, 121 µs | 0 |

No other thread of the test's process ran on the shard's cpu over any of them. The tracer named who did,
in three runs:

| Get | Shard waiting for its cpu | Woken behind |
| --- | --- | --- |
| 3,748 µs, alone | 3,665 µs | `JITWorker`, a thread of the Claude Code CLI |
| 2,944 µs, beside a walk | 2,875 µs | `claude`, the CLI's main thread |
| 2,845 µs, beside a walk | 2,777 µs | `JITWorker` |
| 1,967 µs, beside a client's scan | 1,903 µs | `claude` |
| 1,640 µs, beside a client's scan | 1,467 µs | `mi-scavenger`, the CLI's allocator |

One get of 1,733 µs had the shard asleep for 1,315 µs of it. The get had not reached the shard, so the
client's side was what delayed it.

**The control: the shard on a core nothing else uses.** `PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7` puts it
on cpu 8, with its sibling idle. The two placements ran alternating, two rounds of each allocator, the
client under `taskset -c 9-14`. Gets past 1 ms in 3 s alone, then in 8 s beside, each arm's two rounds:

| Allocator | Path | Shard on cpu 16 | Shard on cpu 8 |
| --- | --- | --- | --- |
| system | admin walk | 0 then 1; 0 then 3 | 0 then 0; 0 then 0 |
| system | client's scan | 0 then 6; 0 then 1 | 0 then 0; 0 then 0 |
| mimalloc | admin walk | 1 then 8; 1 then 0 | 0 then 0; 0 then 0 |
| mimalloc | client's scan | 0 then 0; 0 then 0 | 0 then 0; 0 then 0 |

On cpu 8 the longest get in eight windows beside was 780 µs. A resident get's p99 beside a client's
scan was 52 to 57 µs against 44 to 45 µs alone, within W7's `max(1.10 × alone, alone + 0.1 ms)`.

The allocator made no difference: mimalloc on cpu 16 had the tail, and neither allocator had it on cpu 8.
Beside a walk's pages on cpu 8 the shard gave its cpu up 1,040 to 1,370 times a page, against 18,300 to
18,600 on cpu 16.

## The fix

None to the engine: the tail was the host's. The timing changed:

- **It moved to a binary of its own, `shoal/tests/page_holds.rs`**, whose allocator a run names
  (`SHOAL_PAGE_HOLD_ALLOCATOR`). The binary's `GlobalAlloc` chooses once, at its first allocation.
- **It places its shard** (`PAGE_HOLD_EXCLUDE_CORES`) and says where it ran.
- **It attributes every slow get** as above.

`bounded_records.rs` keeps a pointer to it.

Beside it, a page's polls off its loop are counted. A page's merge, its wave readers and a scan page's
task run on their shard's thread in its scan or medium queue, and no figure saw how long one poll of them
held the shard. `poll_timed` always read both ends of the wall. It now says the wall too, so
`PolledCpu` and `CountedCpu` hand out a `PollHolds` (`step_clock.rs`), each poll counted for a
comparison and no clock. Each class's `WalkClassFigures::polls` counts, by part (`merges`, `readers`,
`tasks`), the polls past 100 µs, 1 ms and 10 ms by the wall and the longest. They are summed into
`NodeStats.scans` as their own cpu is. That figure is what found item 471.

## Alternatives rejected

- **Fault in a read's buffer in steps before its read**, the fix the item's suspect pointed at. The shard
  took no fault during any slow get. A walk page's minor faults were at most about 480 a page on either
  allocator, and under one a page in most runs.
- **Run the timing under mimalloc alone.** The deployed allocator is the one that matters, but the item
  was filed from the system allocator's runs. The binary takes either, so both were read.
- **Read only `/proc` for the holder.** Its quarter-second sweeps named no thread for most slow gets: a
  thread that visits a cpu for 3 ms and moves on is gone from it at both sweeps. Only the scheduler's own
  events named them, and those probes name the shard's thread alone.
- **Stop europa's tmdb node and the CLI for the timing.** That would hide the cause rather than show it,
  and the CLI drives the run.

## Invariants to uphold

- **A timing on europa places its shards on cores nothing else pins**, by `exclude_cores`, and says where
  they ran. `taskset` places only the test's own threads. Since [Resolved #472](timings-placed-off-pinned-cores.md)
  every in-process timing does so through `utils::place_timing` and `utils::report_placement`. Core 0's sibling, cpu 16, is where a
  one-shard node lands, beside europa's tmdb object executor and whatever the scheduler puts there.
- **A get past a millisecond is attributed before it is filed against the engine**: the shard on its cpu,
  waiting for it or asleep. Only time on its cpu is the shard's own.
- **`poll_timed` reads the wall before the thread's cpu at the start and after it at the end**, so a
  poll's cpu lies inside its wall, and its callers count both from one reading. Since
  [O212](../optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice) a page's part reads no thread clock unless a test asks, and its cpu is its wall, which
  lies inside it too.

## Still open

- **A page's merge polls pass 100 µs about forty times a 64 MiB walk page**, at most 221 µs. A client's
  scan page's merge and task each pass it about once a page (item 471). Attributed since (2026-12-12): each
  walk page's is one 1 MiB record's look, each client page's its cut and its look in one poll, and a get in
  flight waits for nearly all of one, its fixes filed as O223, O224 and O225. All three are applied (2026-12-22);
  what is left is O244's chunk on both hosts and, on a Zen1 host, O245's page cut, a few polls a run.
- ~~**`taskset` does not place a node's shards** (item 472). The single-shard timings this repository
  quotes as run under `taskset -c 12-15` ran their shards on cpus 16 and 1 to 3 on europa.~~ Resolved
  ([Resolved #472](timings-placed-off-pinned-cores.md)): every in-process timing places its shards off every
  pinned core and its client's, and says where they ran. The figures quoted before stand as europa's.

## Tests

| Test | What breaks if the change is reverted |
| --- | --- |
| `scan_encodes::a_pages_long_polls_off_its_loop_are_counted` | A page's merge poll and its reader's held 300 µs on their own cpu, or 2 ms off it, are counted past 100 µs in their part with the longest. A driver's are counted in its own class, and none as a capture |
| `stats::tests::a_pages_long_polls_are_counted_by_the_wall` (`shoal-proto`) | A future's polls are counted past each bound by the wall with the longest, apart from their cpu, and summed by part across shards; figures from a build before them read as none |
| `step_clock::tests::a_futures_own_cpu_leaves_out_its_waits_and_other_tasks` (`shoal-core`) | Both polls of a timed future past 1 ms are counted, its longest its own and never its 20 ms wait |
| `page_holds::what_a_large_partitions_page_holds_its_shard_for` (ignored) | The timing above |

## Related

- [Item 373](whole-record-holds.md), the hold F133 cured, which filed this as its remainder.
- [F133](../../features/bounded-records.md) and [F134](../../features/walked-records-uncopied.md), whose
  timing this was.
- [F157](../../features/scan-cpu-by-part.md), the cpu of a page's parts the new figure counts beside.
- [W7's budget](../../future-work/scans/isolation.md#the-budget), the step clause a page's polls are now
  read against.
