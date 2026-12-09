# O194's predictions

Written 2026-12-09, before any lab run of the change, from O194's in-process figures
([its entry](../../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations))
and a reading of mimalloc v2's slow path (`libmimalloc-sys` 0.1.44, `c_src/mimalloc/v2/src/page.c`).

## What is run

- **The change:** every unit `shoaladm` renders sets `MIMALLOC_GENERIC_COLLECT=1000000`, mimalloc's ceiling, beside
  item 353's `MIMALLOC_PURGE_DELAY=100`.
- **The A/B:** the lab's reference cell alone (`../m23-lab.sh`, `CELL_ONLY=1`, `CELL_ARMS=rw50,insert100`), eight
  side-rounds, A B B A A B B A.
  - Both sides are one build at the change's commit.
  - Side A takes mimalloc's default back through the lab's drop-in (`AB_A_ENV="MIMALLOC_GENERIC_COLLECT=10000"`).
  - Side B is the unit as deployed.
- **Two legs:** the first at the cell's 6 GiB a node, the second (the pressured leg) at a node memory under the cell's
  peak, so every node evicts during the arms.

## What the reading says

- **What a collection does:**
  - A collection (`mi_heap_collect`, `MI_NORMAL`) frees the thread's delayed frees.
  - It collects every page's thread-free list, the blocks other threads freed.
  - It frees pages that are empty.
- **What happens without one:**
  - A page the thread empties by its own frees is freed as it empties, whatever the setting.
  - A page holding blocks another thread freed is collected when the thread next allocates in that page's size
    class (`_mi_page_free_collect` on the queue's search).
  - Otherwise it waits for the next collection.
- **Where cross-thread frees come from in a node:** a message's buffer handed between shards over kanal, a reply's
  buffer freed on the connection's side, and the WAL and object threads' buffers.
- **What a rarer collection can hold:** each size class's queue is searched at every slow allocation in that class,
  so the pages a rarer collection leaves behind are those of size classes the shard stops allocating in.
- **What the purge does not touch:** returning freed pages to the kernel (`purge_delay`, 100 ms) is set apart.

## Predictions, side B against side A

1. **`env.txt` shows the setting each side ran:** every node of side A at `MIMALLOC_GENERIC_COLLECT=10000`, from the
   drop-in over the unit's, and every node of side B at `1000000`, from the unit. Both show
   `MIMALLOC_PURGE_DELAY=100`.
2. **Resident sets at 6 GiB within 3%:**
   - Each host's VmRSS loaded and at rest is within 3% of side A's at the medians, the ranges overlapping or B's a
     shade higher.
   - The cell writes and reads the same rows and sizes throughout an arm, so its size classes stay in use, and every
     page a collection would free is found again by an allocation within milliseconds.
   - At ready, before any row, the two are the same.
3. **No eviction begun by memory at 6 GiB on either side:** the cell peaks near 2.1 GiB a node, under a third of
   the budget.
4. **The rate and p99 unchanged at 6 GiB:**
   - Inserts a second and the insert and get p99 are within 2% at the medians, the ranges overlapping.
   - The cell at the lab's in-flight counts is bound by the 970 EVOs' syncs, not by a shard's cpu. The in-process 5%
     was a saturated shard's.
5. **The insert p99.9 the same or lower on the Zen1 hosts:**
   - A collection on a Zen1 shard should run two to three times europa's 600 µs, so 1.2 to 2 ms, about thirty a
     second a shard. That lands in a write's tail now and then.
   - The cell's p99.9 at 6 GiB is dominated by the WAL's sync tail, so the drop may not show, and if it does, by
     well under the third O192 removed.
6. **Under pressure, evictions within 5%:**
   - On the pressured leg the partitions each host evicts for its memory are within 5% of side A's at the medians,
     the ranges overlapping.
   - A node at its budget evicts by its resident set. A page of cross-thread frees held until the next allocation of
     its class is a few pages, not megabytes. An eviction frees its rows on the shard that owns them, the thread's own
     frees, which the setting does not touch.
7. **Under pressure, the resident sets sit at the budget on both sides**, the same within 2%: eviction holds them
   there.
