# O215's predictions

Written 2026-12-19, before any round of [`inproc.sh`](inproc.sh), at the commit that adds this file.
[O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)
is measured again at a node's allocator setting (mimalloc's collection at 1,000,000, its purge 100 ms after a free
from a budget of 50 µs), O192's sides in one binary: `held` (a merge's steps held, the tree as before O192) and `on`.

**The A/B** (`SIDES=on,held DEPTHS=32,256 ROUNDS=8 NAME=ab`, untraced):

1. **The criterion is met.** `on`'s merge polls past 1 ms of their own cpu at 256 in flight are 15 to 45 a run at
   the median, under a tenth of O192's `on`, 679 (67.9). O214's last run at this setting gave 28 [21, 1,103].
2. **`held` is still O192's held.** Its merge polls past 1 ms are 600 to 1,000 a run at 256 and 150 to 300 at 32:
   an unstepped merge's polls are its own work of tens of milliseconds, which the allocator's setting barely moves.
   `on` over `held` is under 0.1 at both depths, the ranges apart at 256.
3. **At 32, `on` leaves 0 to 10 a run.**
4. **Nothing is paid that O192 did not pay.** Inserts a second at 256 within 5% of `held`'s; a merge job's wall at
   most 1.5 times `held`'s, as O192 found (1.41 and 1.17).
5. **The session's first run is slow in every phase**, as O214's `budget` and `ceiling` first runs were: its
   merge polls past 1 ms are several times the median of its side's others.

**The attribution** (`TRACE=1 SIDES=on DEPTHS=256 ROUNDS=8 NAME=traced`, each poll past 1 ms joined to what the
kernel did inside it):

6. **What is left is mostly the kernel's.** Of `on`'s merge polls past 1 ms in rounds 2 to 8, more than half would
   have ended within 1 ms without their faults, huge-page faults, `madvise` and other system calls, interrupts and
   softirqs; no poll whose own work in user space passes 1 ms holds for more than 1.5 ms.
7. **Interrupts are not it.** Hardirq and softirq time together are under a tenth of those polls' cpu, though the
   kernel charges them to the thread.
8. **The first run is huge pages.** Round 1's polls past 1 ms are mostly held by huge-page faults, with direct
   compaction inside them ([O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)'s
   stall), over half of their cpu.
9. **Collections hold few.** At the ceiling a shard collects some twenty times a run; at most 5 merge polls a run are
   named for a collection.
10. **The probes cost little.** The traced run's merge polls past 1 ms in rounds 2 to 8 are within twice the A/B's
    `on` at 256.
