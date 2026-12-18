# O219's lab predictions

Written 2026-12-18, before any lab run, from O219's in-process figures ([the record](README.md)) and from O194's cell
legs ([its record](../o194/README.md)), which ran the same cell at the same two memories nine days before.

## What is run

- **The setting:** a 50 µs budget at the default share of 25% (`MIMALLOC_PURGE_BUDGET=50`), against today's unit,
  mimalloc's own purge 100 ms after a free (`MIMALLOC_PURGE_DELAY=100`). Both sides keep O194's
  `MIMALLOC_GENERIC_COLLECT=1000000`.
- **The A/B:** the lab's reference cell alone (`../m23-lab.sh`, `CELL_ONLY=1`, `CELL_ARMS=rw50,insert100`), eight
  side-rounds a leg, A B B A A B B A. Each side-round bootstraps M23's side cluster fresh on europa, titan and hyperion,
  preloads the cell's first 100,000 rows, and runs each arm warmed 100 s and measured 120 s.
  - Both sides are one build, at the commit that holds these predictions, with the fork at `996af4d`.
  - **Side A is today's unit, as deployed.**
  - **Side B takes the budget through the lab's drop-in** (`AB_B_ENV="MIMALLOC_PURGE_BUDGET=50"`). No unit sets
    the budget until the cell agrees.
- **Every node traced** (`ALLOCTRACE=1`, O195's `o195-bursts.bt`, pinned to cpu 7 on each host) through the cell's
  arms. The trace records every burst of returns to the kernel past 50 µs, and each second's returns, TLB shootdowns
  and faults. `lab-alloc-report.py` reads it over each arm's measured window. Both sides are traced alike.
- **Two legs:**
  - at the cell's 6 GiB a node, begun minutes after a quick pass, so the 970 EVOs start in their loaded state (the
    drift O194's first leg met);
  - at 1350 MiB a node, O194's pressed leg, where every node evicts through both arms.

## What the in-process run says, and what differs here

- **In process** (europa, four shards, 115k inserts a second, 256 in flight), the budget took the bursts past 100 µs
  a 30 s run from 235 to 2.5, and none passed 500 µs.
  - What it costs is more, smaller returns: 1.26 to 1.55 times the calls, and up to 1.33 times the TLB shootdowns
    under pressure.
  - At 4 GiB, evictions read 1.058 times 100 ms's, the ranges wholly overlapping.
- **The cell writes far less.** About 1,700 to 1,800 inserts a second reach the whole cluster once the drives are
  loaded, against 115k in process. A node's merges, and the frees that come due 100 ms after them, are rarer by
  about as much.
- **A Zen1 shard pays more for each return.** Item 353 found its TLB shootdowns cost more, and a run of returns holds
  it longer. The budget sizes its pieces by what a unit's return has cost the thread, so a slower host returns
  smaller pieces in the same 50 µs.
- **The budget renews far faster than the cell frees.** At a quarter of a thread's time, a thread may spend 250 ms a
  second returning memory. So it binds only where a merge or an eviction frees tens of MiB at once, as it did in
  process.

## Predictions, side B against side A

1. **`env.txt` shows the setting each side ran:**
   - every node of side B shows `MIMALLOC_PURGE_BUDGET=50`, from the drop-in;
   - no node of side A shows `MIMALLOC_PURGE_BUDGET`;
   - both show `MIMALLOC_PURGE_DELAY=100` and `MIMALLOC_GENERIC_COLLECT=1000000`, from the unit.
2. **Side A's nodes make bursts on every host.**
   - Some pass 100 µs every side-round on each host, fewer a second than in process.
   - The longest on titan and hyperion pass 1 ms, as a Zen1 shard's returns cost more.
3. **The burst criterion is met on every host, both legs.** Side B's bursts past 100 µs over a side-round's measured
   arms are at most a quarter of side A's at the medians. Every burst of side B's past 500 µs, if any, is a single
   return.
   - **The risk** is a host whose side A makes few bursts at 6 GiB, where a quarter is a burst or two. One slow
     single return there could fail it. If side A's median on a host is under 8, the record says so beside the figure.
4. **Side B makes more returns, and smaller ones.**
   - Its returns a second are 1.1 to 1.6 times side A's.
   - Its TLB shootdowns sent are the same or higher, up to 1.5 times.
   - Its MiB returned a second is the same or lower: memory freed and taken again within an episode's wait is never
     returned.
   - Its page faults are the same or lower.
5. **At 6 GiB the resident sets are within 3%.** Each host's VmRSS, loaded and at rest, is within 3% of side A's at
   the medians, the ranges overlapping. What each node holds beyond its rows and indexes (O194's
   `overhead-report.py`) is within 3% too. In process at 6 GiB and sixty times the writes it held 1.019 times.
6. **No node evicts for its memory at 6 GiB** on either side. The cell peaks near 2.1 GiB a node, under a third of the
   budget.
7. **What a client sees does not move:**
   - On both legs, inserts a second and the insert and get p99 are within 2% at the medians, the ranges overlapping.
     The cell in the drives' loaded state is bound by their flushes, about 3 ms each (Resolved #351).
   - The get p99.9 at 6 GiB is the same or lower on side B, not told apart. A get of a resident row behind a burst on
     its shard waits out the burst, but the cell's bursts are too rare to move its p99.9 far.
8. **Under pressure, evictions within 5% on each host.**
   - The partitions each host evicts for its memory over both arms are within 5% of side A's at the medians, the
     ranges overlapping.
   - If one side reads higher it is B, by less than in process's 1.058.
   - An eviction frees its rows on the shard that owns them. That shard keeps allocating, so it pays its owed returns
     within the 250 ms before the next memory check reads its resident set.
9. **Under pressure the resident sets sit at the budget on both sides**, the same within 2%: eviction holds them
   there.
10. **europa checks its floor in insert100 on both sides**, as it did in O194's pressed leg (about 5,250 checks an
    arm), and titan and hyperion check theirs on neither. O194 found it is the budget's: europa leads every group,
    runs six shards and holds the most of what its engine does not count.

## What it does not show

- **A shard's polls.** Neither leg times a poll. A burst is a run of returns on one thread, and the poll it lands in
  is held at least that long. O195's and O219's in-process figures are the poll's measure.
- **A load heavier in frees.** The cell's rows are one size and its writes one shape. A node with far more writes, or
  with a scan's buffers, frees more at once. That is where the in-process figures were taken.
