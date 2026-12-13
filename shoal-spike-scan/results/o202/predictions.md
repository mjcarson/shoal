# O202's A/B: an encode step's copies from room its shard keeps

Written 2026-12-13, before any round.

[O202](../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) was filed
from [O180's runs](../../../docs/src/future-work/scans/link-pace.md#the-encode-steps-long-tail-o180) (2026-11-30).
Beside the reference cell, a resident scan paced to a quarter of titan's gigabit freed its encode steps' copies, then
waited on its link past mimalloc's 100 ms purge delay. Its shards called `madvise(MADV_DONTNEED)` 16.1 times a second
against 1.8 beside an unpaced scan, and faulted 1,494 times a second against 557. With the allocator never purging,
every encode step's rows cost 0.77 µs of its own cpu against 0.93, and the faulted long steps went from 2.7 a 10,000
to 0.3.

O202 writes every copy into room its shard's thread keeps ([`StepCopy`](code:shoal-core/src/server/tables/walk/serializer.rs::StepCopy)), given back when its page is done with it. A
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

## The run's result (2026-12-13)

Four rounds, 06:24 to 09:43 UTC, 28 arms: side A at `a91797d6`, side B at `5465c402`. Every scan handed out every
row once, no cell operation failed, and both hosts matched their snapshots after. The tables are
[lab-report.md](lab-report.md), and the harness's own report is [report.md](report.md).

1. **Held but for the purge's rate, wrong in number.**
   - A's `p25` called `MADV_DONTNEED` 58.5 [51.8, 65.5] times a second, not 10 to 20. That is 3.6 times O180's 16.1
     on a build thirteen days later, and why was not followed. Its `none` called it 14.5 [10.2, 23.7] times, not
     under 4, and its `nopurge` never.
   - Its `p25` faulted 3,590 [3,377, 3,897] times a second, 4.7 times its `none`'s 767 [371, 986].
   - Every `p25` encode step's own cpu a row was 0.788 [0.786, 0.830] µs, and `nopurge`'s 0.553 [0.540, 0.563],
     0.235 less, disjoint.
2. **Held, the second half at its edge.**
   - B's `p25` encode steps faulted 0.0 [0.0, 0.4] a 10,000.
   - Their own cpu a row was 0.589 [0.584, 0.602] µs, 0.747 times A's `p25`, disjoint, and 0.036 µs above A's
     `nopurge`, just past the 0.03 predicted.
3. **Held, and past it.** B's `p25` encode steps past 100 µs on their own cpu were 13.8 [11.0, 15.4] a 10,000.
   - That is not within A's `nopurge` range, 53.1 [49.0, 60.5], but below it: 0.096 times A's `p25`, 144.2
     [137.1, 177.2], disjoint.
   - It took 130.4 off them, where the purge's share, A's `p25` less its `nopurge`, was 91.1.
4. **Held.**
   - B's `p25` called `MADV_DONTNEED` 26.1 [25.0, 28.3] times a second, 0.446 times A's, disjoint.
   - It faulted 2,354 [2,312, 2,457] times a second, 0.656 times A's, disjoint, against B's `none`'s 1,106
     [864, 1,514].
   - Criterion 1 is **unmet**, as predicted: B's paced shards still purge above its unpaced scan's range, and fault
     twice as often.
5. **Held for `none`, wrong for `nopurge`.**
   - B's `none` overlaps A's on every figure.
   - B's `nopurge` is cheaper than A's, both disjoint, below:
     - its encode steps past 100 µs, 10.7 [6.0, 14.7] against 53.1;
     - its cost a row, 0.514 [0.506, 0.514] against 0.553.
   - The cell's read p99 and its operations overlap between the sides beside every scan.
6. **Held.**
   - No arm's node made an eviction pass or a floor check over its scan.
   - Every resident set stayed near 2 GiB, against a node memory of 6 GiB.
   - B's `p25` peak was 1,989 [1,984, 1,993] MiB against A's 2,005 [1,985, 2,017].

**Not predicted.**

- **The kept room took the allocator's own slow paths out of the steps, not only its purge.** With the allocator
  never purging, side A's paced encode steps still passed 100 µs on their own cpu 53.1 times a 10,000 and side B's
  10.7. Side B's encode steps allocate no copy once warmed, so none of them waits on mimalloc's page and segment
  work, purge or not, as a capture's step since [F136](../../../docs/src/features/capture-allocates-nothing.md)
  does not.
- **B's unpaced scan called `madvise` and faulted a little more, and made more system calls past 100 µs**: 21.1,
  1,106 and 7.12 a second, against A's 14.5, 767 and 3.29. None of the three is disjoint.

## So

O202's criteria 2 and 3 are met, and criterion 1 is unmet, as its prediction said. A paced scan's encode steps no
longer meet the purge: its long steps fell to a tenth and its cost a row by a quarter. Its shards still purge and
fault what its pages free outside its steps, about half as often as before. That remainder is filed as
[O230](../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps),
its source not yet traced.
