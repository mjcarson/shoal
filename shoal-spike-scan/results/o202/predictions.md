# O202's A/B: an encode step's copies from room its shard keeps

Written 2026-12-13, before any round.

[O202](../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) was filed
from [O180's runs](../../../docs/src/future-work/scans/link-pace.md#the-encode-steps-long-tail-o180) (2026-11-30).
Beside the reference cell, a resident scan paced to a quarter of titan's gigabit freed its encode steps' copies, then
waited on its link past mimalloc's 100 ms purge delay. Its shards called `madvise(MADV_DONTNEED)` 16.1 times a second
against 1.8 beside an unpaced scan, and faulted 1,494 times a second against 557. With the allocator never purging,
every encode step's rows cost 0.77 µs of its own cpu against 0.93, and the faulted long steps went from 2.7 a 10,000
to 0.3.

O202 writes every copy into room its shard's thread keeps (`StepCopy`), given back when its page is done with it. A
scan in rows, which the paced arm is, drops a tablet walk's copies on its shard as soon as its rows are written into
the page's chunks, so its next page's copies are written into the room its last page used.

## What has changed since O180's run

[O188](../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
(applied 2026-12-04) writes every copy into a buffer reserved at its counted size, where `rkyv::to_bytes` grew one
from empty two or three times. On titan's paced arm in rows its encode steps cost 763 [736, 784] ns of their own cpu
a row read, against 972 before it. So O180's 0.93 µs against 0.77 is not today's tree, and both sides run the
purge-off arm again. O188 made fewer allocations a row, but each row's copy is still one buffer allocated and freed,
so the memory a paced scan's pages leave empty is about what it was.

## The run

M24's exit harness in its pace sweep with sides (`m24-exit-lab.sh`, `PACE_ONLY=1`, `AB_ORDER="A B"`), four rounds,
the product's node (`m24-node`, mimalloc) on titan, each side built with znver1 at its commit in a worktree of its own
(`target/lab/o202-ab/wt-{a,b}`):

- **Side A** is `a91797d6`, the tree before O202.
- **Side B** is O202's commit.

Each side runs three arms, each a node made fresh and loaded with a million tagged rows of about a kibibyte, every
one resident, the reference cell beside a scan of them in rows from europa:

- `none`: unpaced (`link_share: null`);
- `p25`: at the default share, 25%;
- `nopurge`: at 25% with the allocator never purging (`MIMALLOC_PURGE_DELAY=-1`), a diagnostic only.

Then the control, the cell alone, once a round on side A. The sides' order rotates by round, and the arms' reverses.
Every scan arm runs `o180-alloc.bt` on titan (each second the node's threads' `madvise`, `munmap` and `mmap` calls on
the shards' cpus, the TLB shootdowns those cpus took, and the node's faults there) and `perf stat` on the shards'
cpus, as O180's did. The sampler reads the node's resident set each second (`# rss`, new for this run).
[lab-report.py](lab-report.py) sets the sides beside each other from the run's `arms.json`.

## Predictions

1. **Side A is O180's, at O188's cost.**
   - Its `p25` calls `MADV_DONTNEED` 10 to 20 times a second on the shards' cpus, its `none` under 4, its `nopurge`
     none.
   - Its `p25` faults at least twice as often a second as its `none`.
   - Every `p25` encode step's own cpu a row is 0.70 to 0.82 µs, and `nopurge`'s at least 0.08 µs less, disjoint.
2. **B's paced scan's encode steps never meet the purge.**
   - B's `p25` encode steps faulted a 10,000 fall to `nopurge`'s, under 0.6.
   - Their own cpu a row falls below A's `p25`, disjoint, to within 0.03 µs of A's `nopurge`.
3. **B's paced long steps land among A's purge-off arm's.** Its encode steps past 100 µs on their own cpu a 10,000
   have a median within A's `nopurge` range. O180's own `p25` and `nopurge` overlapped on this figure, so a fall by
   the purge's share, about 5 a 10,000, is judged by where it lands, not as a disjoint fall.
4. **B's shards purge less, but not as little as beside an unpaced scan.**
   - B's `p25` `MADV_DONTNEED` a second falls to between a quarter and two thirds of A's `p25`.
   - B's `p25` faults a second fall too, but stay above B's `none`.
   - The rows path's chunks are not kept. A scan in rows writes each page's rows into chunks made fresh, which a
     connection's writer frees on its own shard after the paced write, about as many bytes as the copies. Their room
     lies empty between pages as the copies' did.
   - So criterion 1, at most as often as beside an unpaced scan, is predicted **unmet**.
5. **Nothing else moves.**
   - B's `none` and `nopurge` are A's within their ranges: an unpaced scan reused its memory already, and a kept
     buffer costs about what mimalloc's free list does.
   - The cell's read p99 and its operations beside each scan overlap between the sides.
6. **The room kept is small and never evicts.**
   - No arm's node makes an eviction pass or a floor check over its scan.
   - Every node's resident set stays far under its 6 GiB.
   - B's `p25` peak is within A's and 20 MiB (five shards at 4 MiB each).

## The decision rules

- **Criterion 1** is met if B's `p25` `MADV_DONTNEED` a second and faults a second each have a median within or
  under B's `none` range.
- **Criterion 2** is met if B's `p25` cost a row is disjoint below A's `p25`, and its long steps' median is within
  A's `nopurge` range (predictions 2 and 3). `encode-cpu-per-row` is recorded as B's `p25` against A's `p25` and A's
  `nopurge`.
- **Criterion 3** is met if no arm's node evicts or checks its floor over the scan, every resident set's peak is
  under 6 GiB, and B's `p25` peak is within A's and 20 MiB.

## What would change the plan

- **4 right, B still purging well above `none`**: the copies were half of what a paced page leaves empty, as
  predicted. The rows path's chunks are filed as an optimization of their own, found on the way, for the user to
  place. They cross threads, so their room is a connection shard's, not the copies' thread's.
- **2 wrong, B's cost a row not below A's**: either the purge did not land in the steps' copies, or the room costs
  what the purge saved. A trace of what empties the pages a purge returns (`o195-page-frees.bt`, on a build with
  frame pointers) would say which before anything more is built.
- **5 wrong, B's `none` slower than A's**: taking and giving back a copy's room costs more than mimalloc's free list.
  The bounds or the classes are looked at again before O202 is kept.
- **6 wrong, an eviction or a resident set past A's and 20 MiB**: the kept room is larger than its bound says, which
  would be a defect.
