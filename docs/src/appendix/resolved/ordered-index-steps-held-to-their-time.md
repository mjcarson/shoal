# 487. An ordered read's index steps on a Zen1 host still passed 100 µs on their own cpu a few times in a hundred thousand

## Symptom

An ordered page of entries reads its tablet's order index a step at a time, each hold of its core timed as an index
step since [item 450](ordered-index-steps-counted.md), and W12 bounds a step at 100 µs on its own cpu. After
[Resolved #468](ordered-index-steps-by-their-cost.md) sized each step by what a key had cost and
[Resolved #486](ordered-range-merged-over-its-maps.md) merged a range's copy of the delta over its maps, a few steps
still passed it on the lab's Zen1 hosts:

- **M27's exit side cluster** at `43f82639` (2026-12-11, four rounds) counted 162 of 2,354,694 index steps on titan and
  hyperion past 100 µs on their own cpu, 1 to 18 a capture, more beside the cell's read (10 to 18) than alone (1 or 2).
  Some counted no key (78 to 492 µs); the longest looked at 160 keys in 242 µs with no fault and no switch.
- **In process** (`what_an_index_step_costs`, titan, #486's A/B), one whole step of 90 to 160 keys in 5 of 8 later
  resident reads at 16 KiB logs, and holds that counted no key (113 and 123 µs) at 256 KiB logs. Europa's had none.

The captures keep each step's keys and cpu, not its parts, so what such a step spent its time on was not known.

## Cause

**Four things, three of them the step's own.** Each long hold was attributed by its parts (*Evidence*):

1. **A range's merge ran past its step's time.** A step's limit is the entries 50 µs (`INDEX_STEP_TIME`) holds at the
   mean a key has cost its index (#468), but `finish_range` read no clock: a step whose keys cost more than the mean, a
   few cache misses or a run's page more, ran on to its limit. On titan in process a hold's merge ran 78 to 107 µs,
   some holds counting no key since they were the middle holds of a step that resumed after a page read, and on the side
   cluster 78 to 263 µs.
2. **A page read off a device asked the allocator for its copy.** `OrderRun::read_page` copied each page out of the
   device's buffer into a new `Rc<[u8]>` of 4,112 bytes, and the cache freed the page it let go of. On mimalloc a Zen1
   shard's allocator returned memory to the kernel inside that hold: a `madvise` of 42 to 341 µs on the shard's own
   thread, or a fresh page's fault of about 220 µs. Every such hold logged the 4,112-byte allocation first.
3. **A chunk's serialize was half a step's bytes.** [Resolved #455](ordered-chunks-placed-apart.md) placed each chunk in
   a step of its own and halved it, but a half step's 43 KiB root still serialized in 57 to 125 µs on hyperion with no
   fault, and in 94 to 145 µs with its 13 or 14 pages faulted in after a restart in process.
4. **Softirqs on the shard's cpu.** The lab kernels count interrupt time as the thread's own cpu, and titan and hyperion
   take their network's softirqs on every cpu: a net-rx, net-tx or timer softirq of 20 to 150 µs inside a step of 50 to
   80 µs passed 100 µs. That is not the step's work, and is [item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu).

## Evidence

**Reproduced first**, by the tests run against the tree before the fix (`4ecc9346`) with only the tests and the test
hooks added (`faults::stretch_index_keys`, a count of the buffers a page read made):

```text
test server::tables::storage::fs::order_index::tests::a_page_read_into_a_full_cache_makes_no_buffer ... FAILED
assertion `left == right` failed: 728 buffers made for 728 pages read into a full cache
  left: 728
 right: 0

test an_index_steps_range_stops_at_its_time ... FAILED
22 steps for 3000 keys
```

Every page read into a full cache made a buffer, and with each key held 20 µs a step took its 256 keys, about 5 ms.

**Attributed on the lab** with the lab branch `i487-lab` (never merged; `shoal-spike-scan/results/i487/`). It
printed each index hold past 100 µs on its own cpu (`I487HOLD`) with its wall time split into parts (`begin_range`,
`finish_range`'s fills and its merge, the hand-out, a chunk's draw, serialize and body, the pace), its counts (maps,
copies, runs, page reads and hits) and every allocator call inside it by kind and size, and a sum of every hold a read
as its baseline (`I487SUM`). `i487-kernel.bt` recorded every syscall, hardirq and softirq on each host past 3 µs in
process and 20 µs on the side cluster, which `holds.py` joined to each hold by its thread and cpu:

- **In process**, `what_an_index_step_costs` on titan, two rounds of the system allocator and mimalloc at 256 KiB and
  16 KiB logs: 13 holds past 100 µs. 7 were the merge (78 to 107 µs of it, steps of 132 to 172 keys at 101 to 133 µs,
  `begin_range` 20 to 22 µs of it at about 230 maps), 3 a page read's allocation (`madvise` 143 to 219 µs, all on
  mimalloc), 1 a page read's fresh-page fault (220 µs, one minor fault, nothing traced), and 2 a chunk's serialize after
  a restart (94 and 145 µs, 13 and 14 faults). Interrupts were a few µs of any. Europa's one long hold, in one round, was
  a page read's `madvise` (116 µs).
- **On M27's side cluster**, one quick round of `m27-exit-lab.sh` at `cd9b1726` (`i487-lab` at `4ecc9346`, with
  `MIMALLOC_PURGE_BUDGET=50`): 26 holds on titan and 47 on hyperion. A page read's allocation held 15 (12 on
  hyperion, `madvise` 42 to 341 µs), and about four more as own fills with 3 to 5 faults; the merge 8; a chunk's
  serialize 57 to 125 µs, no fault, about six on hyperion; the hand-out and the step's rest 3. Softirqs pushed 28 past
  100 µs whose own time was under it, and 4 more counted as a `clock_gettime` the step's clock makes of its thread's
  cpu, which a softirq lengthened.

## The fix

1. **A range is held to a time** (`RangeRead::hold_to`). Every range an ordered page reads stops once it has held its
   thread `INDEX_STEP_TIME` and taken its fewest keys (`INDEX_STEP_LEAST`), reading the clock every sixteenth key
   (`TIMED_EVERY`), through `stop_at`, the path a full answer resumes by. Its time counts from the range's start, its
   copy of the delta within it, and again from each read of a page off a device, which gave the thread up. A step's
   limit is still what #468's cost a key holds; the time catches the steps whose keys cost more than the mean.
2. **A page read into a full cache writes over the buffer of the page the cache lets go of** (`OrderIndex::page`,
   `written_over`), when the cache holds that buffer's only reference, so the read asks the allocator for no page and
   gives it none back. `OrderRun::read_page` hands back the checked read in the device's buffer, copied out on its
   executor.
3. **A chunk is a quarter of a step's bytes** (`CHUNK_BYTES`), its root about 22 KiB, half what it serialized and
   faulted in.

**Measured before and after** in process (2026-12-20 and 21): `what_an_index_step_costs` at `4ecc9346` against the fix
(`8919b4d0`), each built in a worktree beside the repo for znver1 with one codegen unit, four rounds ABBA through
`host.sh` with glibc's allocator at the node's own intent log, 256 KiB and 16 KiB, each host's tmdb node, timers and
governor held. The reports are `shoal-spike-scan/results/i487/ab-titan.md` and `ab-europa.md`, the records
`../shoal-benchmarks/shoal-spike-scan/results/i487/ab/`:

| Host | Steps past 100 µs on their own cpu: before | after | Of them, counting no key: before | after | Cost a key at one map, first resident read, ns: before | after | Steps a read at one map: before | after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| titan | 19 of 39,042 | 8 of 51,061 | 14 | 7 | 148 [148, 167] | 163 [154, 166] | 332 | 478 |
| europa | 2 of 30,857 | 2 of 42,602 | 0 | 2 | 70.0 [70.0, 73.0] | 75.5 [74.0, 77.0] | 331 | 477 |

On titan the whole steps of 104 to 206 keys in later resident reads at 16 KiB logs, 4 before, are gone. What is left
counted no key, 6 of the 8 in reads after a restart at the node's own log (106 to 173 µs), as 11 of the 19 before did.
A read at one map takes about two fifths more steps, since a chunk of a quarter of a step ends its step sooner, and so
5 to 10% more of its own cpu: a key costs 3 to 8% more on europa and in titan's first reads after a restart, the sides'
ranges apart, and within each other's ranges elsewhere ([O241](../optimizations.md#o241-a-read-of-entries-takes-two-fifths-more-index-steps-since-its-chunks-are-a-quarter-of-a-step)).

**The item's criterion is not met.** M27's exit side cluster at the fix (`m27-exit-lab.sh`, four rounds, 2026-12-21
00:11 to 03:05 UTC, every host identical to its snapshot after; `side4` in the records) counted 170 of 2,984,621 index
steps on titan and hyperion past 100 µs on their own cpu, 64 on titan and 106 on hyperion, where 162 of 2,354,694 were
at `43f82639`: a fifth fewer a step, as many in all. Alone 0 to 3 a capture (7 in all), after a restart 2 to 18 (46),
beside the cell 0 to 34 (115), of whole rows 2. Europa counted 7 of 692,816.

**Attributed again at the fix**, with the lab branch rebased onto it (`i487-lab-fix`, never merged) in one quick round
with the same trace (2026-12-21, 03:10 to 03:39 UTC; `side-fix-quick`): 41 holds past 100 µs on their own cpu on titan,
170 on hyperion and 2 on europa. Softirqs held 93 (12 on titan, 81 on hyperion) and 8 more through the step clock's own
`clock_gettime`, about half, [item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu)'s. The rest was the engine's own, [item 499](../known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster): a page read into a cache not
yet full after a restart, with its new 4,112-byte page and 1 to 5 faults, 25 (19 own fills of 110 to 214 µs, 6 on
titan held by a `madvise` inside); a merge at 0.45 to 10 µs a key, 38, 14 of them resumed after a page read; a fill
that read no page, 19 (74 to 114 µs); a chunk's serialize of its 21,664-byte root, 10; the pace 10, the hand-out 4, the
step's rest 4, the begin and a `read` one each. The trace records no softirq under 20 µs, so a merge or fill held by
several shorter ones counts as its own.

## Alternatives rejected

- **A shorter step time, or a lower step limit.** #468's cost a key sizes a step by the mean; the long steps are the
  variance about it, which a lower time cuts no better and every step pays for.
- **A cost learned for a chunk's serialize, as a key's is.** A quarter step bounds it on every host with nothing to
  learn, and a chunk's overhead is a head and a draw.
- **A slab of page buffers beside the cache.** The cache's own least recent page is that slab, with no second structure
  to size or keep.
- **mimalloc's purge off** (`MIMALLOC_PURGE_DELAY=-1`): a node's budget is judged on its resident memory, and the
  invariant is that it is never `-1`.
- **Steering the softirqs off the shard cpus** (irqbalance, IRQ affinity, RPS): a host's change, the user's to make;
  [item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu).

## Invariants to uphold

- **A range held to a time stops only at a key it took, past its fewest**, through `stop_at`, so a read always moves on
  and resumes from just above the last key it covered.
- **A snapshot's read is never held to a time** (`OrderIndex::read_snapshot`): a scrub's check reads its range whole.
  `begin_range` clears a range's time, and only `range` sets it.
- **A range's time counts again after a read of a page off a device**, which gave its thread up; a cached page does not.
- **A cached page's buffer is written over only when the cache holds its only reference** (`Rc::get_mut`): a cursor
  holding the page keeps it whole.
- `RangeRead::reset` drops its time with its places, so a scratch kept for another page holds no page's time.

## Still open

- [Item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu):
  softirqs on a Zen1 shard's cpu still hold a step past 100 µs on its own cpu, about half of what M27's side cluster
  still holds past it at the fix.
- [Item 499](../known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster): the rest of what it still holds is the engine's own: a page read into a cache not yet full, merges
  and fills at many times a key's mean cost, a chunk's serialize, the pace. **The item's criterion is not met.**
- [O241](../optimizations.md#o241-a-read-of-entries-takes-two-fifths-more-index-steps-since-its-chunks-are-a-quarter-of-a-step): a read of entries at one map takes about two fifths more steps since its chunks are a quarter of a
  step, 5 to 10% more of its own cpu.
- A glommio read's own allocations (its source, about 520 bytes, and 64 more) are still asked for and freed inside a
  page read's hold.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_index_steps_range_stops_at_its_time` (`shoal/tests/ordered_steps.rs`) | Each key held 20 µs and a key said to cost a nanosecond: every step takes its 256 keys, 22 steps for 3,000, where it must take one for every 32 at least and none more than 32 |
| `a_range_held_to_its_time_stops_past_its_fewest_keys_and_resumes` (`order_index::tests`) | A range held to no time does not stop at its sixteenth key, or asked again from where it stopped does not answer every live entry once and in order, or a snapshot is cut short |
| `a_page_read_into_a_full_cache_makes_no_buffer` (`order_index::tests`) | 728 buffers made for 728 pages read into a full cache |
| `a_full_chunks_root_is_a_quarter_of_a_steps` (`tables::walk::ordered`) | A full chunk of M27's entries serializes into about 43 KiB, past 24 KiB |

`an_index_steps_entries_follow_what_a_key_has_cost` holds its range to a second where a key is said to cost a
nanosecond, so a debug build's keys never stop a step of 256 for its time, and `a_warmed_chunk_allocates_only_its_root`
counts a quarter step's chunk.

## Related

- [Resolved #468](ordered-index-steps-by-their-cost.md): a step sized by what a key has cost, which this leaves as a
  step's limit.
- [Resolved #486](ordered-range-merged-over-its-maps.md): the delta's copy merged over its maps.
- [Resolved #455](ordered-chunks-placed-apart.md): a chunk placed in a step of its own, at half a step then.
- [Resolved #353](capture-allocations.md): a capture's allocator calls held its step.
- [F166](../../features/ordered-pages.md): ordered pages.
