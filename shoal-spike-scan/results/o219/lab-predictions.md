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

## The second cell: a return priced per call and per unit

Written 2026-12-18 at 23:50 UTC, before any round of the second cell, after the fork's `51a7662` and its in-process
runs ([the record](README.md#priced-per-call-and-per-unit-the-forks-51a7662-the-users-choice)).

**What is run.** The same cell, legs and tracing as the first. One build both sides, at the commit that holds these
predictions, the fork at `51a7662`. Side A is today's unit, and side B takes `MIMALLOC_PURGE_BUDGET=50` through the
drop-in. A quick pass first, so the 6 GiB leg starts on loaded drives, then the leg at 1350 MiB right after.

**What differs from the first cell.** Only the piece's price:

- A thread on titan or hyperion learns its call's part near 20 to 25 µs and its unit's near 1 µs.
- A 50 µs episode there is then one call of about 25 to 30 units, up to a huge page's boundary, where the first cell
  made two calls of about 100 KiB.
- In process, on europa, the new price made 0.74 of the old price's returns at the same bursts. Its resident set was
  0.94 of the old price's, and under pressure it evicted 0.984 of `d100`'s.

### Predictions, side B against side A

1. **`env.txt`** shows the budget on every node of side B and on none of side A, as in the first cell.
2. **Side A is the first cell's**, within its ranges on each host: Zen1 bursts past 100 µs near 240 a side-round at
   6 GiB, the longest past 1 ms.
3. **The burst criterion is met on every host, both legs**, side B's bursts past 100 µs at most a quarter of side A's.
   - On titan and hyperion the ratio is at most the first cell's (0.132 and 0.158 at 6 GiB, 0.186 and 0.240 under
     pressure): fewer calls each meet fewer of a Zen1 host's slow single returns.
   - Every burst of side B's past 500 µs is a single return.
4. **Side B's returns are side A's in count, and larger than the first cell's B.** On every host:
   - returns a second 0.8 to 1.3 times side A's, where the first cell's B read 1.75 to 4.7 on titan and hyperion;
   - TLB shootdowns sent at most 1.2 times side A's;
   - on titan and hyperion, a return's mean size at least 400 KiB, where the first cell's B made 104 KiB;
   - MiB returned a second 0.75 to 1.1 times side A's, where the first cell's B made 0.51 to 0.63.
5. **At 6 GiB, resident within 3% on every host**, loaded and at rest, so criterion 6's 5% is met. What each node
   holds beyond its rows and indexes in insert100 is within 5%, where the first cell read 1.27 on the Zen1 hosts.
6. **No node evicts for its memory at 6 GiB**, on either side.
7. **What a client sees does not move:** inserts a second within 2%, and the insert and get p99 within criterion 8's
   bound on both legs.
8. **At 1350 MiB, each host's evictions over both arms are within 5% of side A's**, so criterion 9's evictions are met.
   The first cell read 1.12 to 1.25.
9. **At 1350 MiB the resident sets are within 2%**, eviction holding both at the budget.
10. **Floor checks in insert100 at 1350 MiB.** europa checks its floor on both sides, about 5,250 a side-round, as
    before. On titan and hyperion, side B's checks are within side A's range: none where side A makes none.

### What would say the price is not enough

- **If prediction 5 or 8 misses on titan or hyperion while 4's mean size holds:** what side B holds is no longer the
  piece's size. It is the episode's rest, or owed purges left on a thread that stops freeing. The record then says so,
  and the budget stays out of the units.
- **If 4's mean size misses on Zen1**, the price did not split there, and the fit's `call_ns` and `unit_ns` are the
  next thing to read, from a node built to print them.

## Reading the price: side B alone, traced (2026-12-19)

Written 2026-12-19 at 03:20 UTC, before any round, after [the second cell](README.md#on-the-labs-second-cell-2026-12-19-the-fork-priced-per-call-and-per-unit)
did not agree, at the user's choice to read the price before choosing a fix.

**What is run.** The second cell's node, unchanged (`63329833`, node `8930c0b0…`, the fork at `51a7662`). It calls the
fork's exported `mi_purge_piece_units` out of line, so a uprobe reads the price at every piece with no rebuild.
[`o219-price.bt`](../o219-price.bt) runs beside O195's tracer on every node (`PRICETRACE=1`):

- the price each piece was sized by;
- what the piece bought, against what its run's rest could have given it;
- each episode;
- each return's time by its length.

Side B alone (`AB_ORDER="B B"`): a quick pass, two side-rounds at 6 GiB, then two at 1350 MiB.
[`lab-price-report.py`](lab-price-report.py) reads it.

**Checked in process first** (europa, one `b50` run of 30 s, `../shoal-benchmarks/.../o219/price-check/`):

- The call's part read 15 to 25 µs, and no piece was trapped.
- 6% of the pieces were cut short of their run.
- Half of the runs' rests were one unit, so europa's pieces end where their runs end.

### Predictions

1. **On titan and hyperion the price is trapped.**
   - Each thread's call part, read every 10 s, is at or past 45 µs in at least a quarter of the readings, with the p50
     past 35 µs.
   - At least a quarter of the pieces priced from a whole budget pay for no unit past the call.
   - At least a quarter of the pieces are cut short of their run, and a piece's mean units are at most two thirds of
     its run's rest.
2. **On europa it is not:** the call part's p50 is 15 to 25 µs, under 5% of whole budgets are trapped, and under 10%
   of the pieces are cut.
3. **A Zen1 return of one unit takes 25 µs or more at the mean**, and one of 32 units no more than twice that, so the
   call is most of a return's cost there.
4. **Side B's own figures are the second cell's**, within its ranges: the bursts past 100 µs over both arms, the
   returns a second and a return's mean size on each host. The tracer adds a few microseconds to each return and
   moves nothing else.

### What each reading would mean

- **Prediction 1 holds:** the price is what keeps a Zen1 host's pieces small. A whole budget that always returns one
  whole piece, up to 2 MiB or its run's end, would remove it. That is the fix the user was offered first.
- **Prediction 1 misses, with a piece's units near its run's rest:** the price is not the cause. A Zen1 host's runs
  are short when the budget reaches them, and the budget returns the due mask before its ranges join, or splits them
  at its episodes. No price fixes that, and the levers are the episode's timing or the budget's size.

## The third cell: a whole run a whole budget

Written 2026-12-19 at 04:20 UTC, before any round of the third cell, after the fork's `5a8e0a6` and its check in process
([the record](README.md#a-whole-run-a-whole-budget-the-forks-5a8e0a6-the-users-choice)).

**What is run.** The second cell again: the same cell, legs, rounds and tracing (`ALLOCTRACE=1`, no price tracer). One
build both sides, at the commit that holds these predictions, with the fork at `5a8e0a6`. Side A is today's unit, and
side B takes `MIMALLOC_PURGE_BUDGET=50` through the drop-in. A quick pass comes first, so the 6 GiB leg starts on
loaded drives, then the leg at 1350 MiB right after.

**What differs from the second cell.** Only the piece:

- A piece is its run's whole rest up to the next huge page, never cut short. A whole budget always pays for one; past it
  the price decides only whether what is left pays for the next whole one.
- On titan and hyperion an episode is then one return of its run's whole rest. Without the probes, a Zen1 return took
  29 µs at the mean, so what is left of 50 µs seldom pays for a second.
- [The price read](README.md#reading-the-price-2026-12-19-the-users-choice) saw runs' rests of 7.7 to 8.2 units at the
  mean on the Zen1 hosts, where a piece got 1.6. In process, on europa, every piece now ends where its run ends.
- In process, returns of 10 to 24 units took 30 to 63 µs on europa, more than one unit's 15 µs or a whole huge page's
  11 µs. A run that splits a huge page costs something, so some single Zen1 returns may be longer.

### Predictions, side B against side A

1. **`env.txt`** shows the budget on every node of side B and on none of side A.
2. **Side A is the second cell's**, within its ranges on each host. Unset, the fork's purge is mimalloc's own, which this
   change does not touch.
3. **Side B's returns are larger and fewer.** On titan and hyperion at 6 GiB:
   - a return's mean size is at least 350 KiB, where the second cell's B made 246 KiB;
   - returns a second are 0.6 to 1.2 times side A's, where the second cell's B read 1.12 to 1.70;
   - MiB returned a second is 0.85 to 1.1 times side A's, where the second cell's B made 0.56 to 0.69.
4. **At 6 GiB, resident is within 5% of side A's on every host**, loaded and at rest, so criterion 6 is met. europa is
   within 3%. What each Zen1 node holds beyond its rows and indexes in insert100 is within 10%, where the second cell
   read 1.27 to 1.28.
5. **No node evicts for its memory at 6 GiB**, on either side.
6. **At 1350 MiB, each host's evictions over both arms are within 5% of side A's**, so criterion 9's evictions are met.
   The second cell read 1.05 to 1.23.
7. **Floor checks in insert100 at 1350 MiB:** on titan and hyperion, side B's are within side A's range. The second
   cell's B made about 1,500 where side A made 0 to 85.
8. **Bursts.**
   - On europa, side B's bursts past 100 µs are at most a quarter of side A's on both legs, as in both cells.
   - On titan and hyperion they are 0.15 to 0.45 of side A's, about the second cell's 0.30 to 0.39. Fewer returns meet
     fewer slow ones, and longer returns pass 100 µs more often, so the quarter of criterion 10 may miss there.
   - No burst of side B's past 500 µs is more than one return, and side B's longest burst is under 1 ms at the median on
     every host.
9. **What a client sees does not move:** inserts a second within 2%, and the insert and get p99 within criterion 8's
   bound on both legs.

### What would say a whole run is not enough

- **If prediction 4 or 6 misses on titan or hyperion while prediction 3 holds:** what side B holds is no longer the
  piece. It is the episodes' pace, or owed purges left on a thread that stops freeing. The record then says so, the
  budget stays out of the units, and the next lever is a shard paying what it owes between its own work.
- **If prediction 3's MiB a second misses on Zen1 while its mean size holds,** the episodes are too few: an episode
  starts only on a whole budget, and the lever is the budget's size or its share.
- **If prediction 8's bursts pass half of side A's on Zen1,** a whole run costs too much there. The record then says
  which lengths, from `o195-bursts.bt`'s single returns.

## The fourth cell: returned before evicting

Written 2026-12-19 at 07:45 UTC, before any round of the fourth cell, after the fork's `0d219d5` and the node's
`memory::return_owed`, since replaced by the payment in steps ([the record](README.md#returned-before-evicting-the-forks-0d219d5-the-users-choice)).

**What is run.** The third cell again: one build both sides, at the commit that holds these predictions, with the fork at
`0d219d5`. Side A is today's unit, and side B takes `MIMALLOC_PURGE_BUDGET=50`. The captures now keep each member's
`owed_returns` and `owed_bytes`.

**What differs from the third cell.** Only a node past its memory: its shards return what they owe before they evict. At
6 GiB no node is past its memory, so nothing differs there.

### Predictions, side B against side A

1. **`env.txt`** shows the budget on side B alone.
2. **Side A is the third cell's**, within its ranges on each host.
3. **At 6 GiB, side B is the third cell's B**, within its ranges: resident 1.04 to 1.06 of side A's, the same bursts, and
   no owed return on any node, since none is past its memory.
4. **At 1350 MiB, side B's nodes return what they owe** at some checks on every host (`owed_returns` above 0), and side
   A's never do.
5. **At 1350 MiB, each host's evictions over both arms are within 5% of side A's**, so criterion 9's evictions are met.
   The third cell read 1.074, 1.187 and 1.177. In process, little was owed at a check (3.4 MB at 2 of 14), so this is the
   prediction most likely to miss.
6. **Floor checks in insert100 at 1350 MiB:** on titan and hyperion side B's are within side A's range. The third cell's
   hyperion made 256.5 where side A made none.
7. **Bursts at 1350 MiB.** A whole payment is a run of returns, as side A's purge is, so side B may now make a few bursts
   past 500 µs of more than one call, never more than side A's. Side B's longest burst stays under side A's on every
   host.
8. **What a client sees does not move:** inserts a second within 2%, and the insert and get p99 within criterion 8's
   bound on both legs.

### What would say returning first is not enough

- **If prediction 4 holds and 5 misses,** what side B holds under pressure is not what its shards owe at a check. The
  record then says how much was returned against how much more side B evicted, and the budget stays out of the units.
- **If prediction 4 misses on titan and hyperion,** their shards owe nothing at a check, and the memory side B holds is
  elsewhere: ranges a thread uses again before their return, which no payment reaches.

## The fifth cell: paid in steps

Written 2026-12-19 at 15:45 UTC, before any round of the fifth cell, after the fork's `178cf74` and the node's
payment ([the record](README.md#paid-in-steps-the-forks-178cf74-the-users-choice)).

**What is run.** The fourth cell again: one build both sides, at the commit that holds these predictions, with the fork at
`178cf74`. Side A is today's unit, and side B takes `MIMALLOC_PURGE_BUDGET=50`. The captures now keep each member's
`owed_pieces` and `owed_deferrals` beside `owed_returns` and `owed_bytes`.

**What differs from the fourth cell.** Only a node past its memory. Its shards pay what they owe a piece a poll, a piece
one return of at most 2 MiB with a pause of three times its time after it, where the fourth cell paid it whole in one
poll. The check that begins a payment puts its eviction off to the next check, never two running. At 6 GiB no node is
past its memory, so nothing differs there.

### Predictions, side B against side A

1. **`env.txt`** shows the budget on side B alone.
2. **Side A is the fourth cell's**, within its ranges on each host.
3. **At 6 GiB, side B is the fourth cell's B**: no payment and no deferral on any node, resident 1.02 to 1.06 of side
   A's, and the same bursts (on the Zen1 hosts more past 100 µs than side A's, none past 500 µs).
4. **At 1350 MiB, side B's nodes pay what they owe** at some checks on every host, each payment in pieces: `owed_pieces`
   at least four times `owed_returns` at the medians, and `owed_deferrals` above 0 and at most `owed_returns`. Side A's
   never pay.
5. **At 1350 MiB, evictions over both arms are no more than the fourth cell's**: within 5% of side A's on europa and
   hyperion, and 1.00 to 1.08 on titan. A deferred check meets a node its payment brought under, or evicts 250 ms late.
6. **Floor checks in insert100 at 1350 MiB:** on titan and hyperion side B's are within side A's range at the medians.
7. **Bursts at 1350 MiB.** Side B's bursts past 500 µs a side-round are at most a third of side A's on every host, and
   its longest burst is under side A's on every host, at most 0.4 of it at the medians: a piece is one return, as the
   third cell's pieces were (164 to 494.5 µs at its longest). Bursts past 100 µs: 0.1 to 0.4 of side A's on europa and
   0.6 to 1.1 on the Zen1 hosts, more than the fourth cell's since each piece is a burst of its own.
8. **What a client sees does not move:** inserts a second within 2%, and the insert and get p99 within criterion 8's
   bound on both legs.

### What would say paying in steps is not enough

- **If prediction 7 misses** (side B's longest burst at or past side A's, or more than a third of its bursts past
  500 µs), a piece or the pause is not what bounds a poll: the record then reads the pieces' sizes against the bursts.
- **If prediction 5 misses by more than the fourth cell's ranges,** putting the eviction off a check costs more than the
  whole payment saved, and the record weighs the two cells' evictions.
- **If both hold,** O219 has met every criterion but titan's evictions and the bursts past 100 µs on the Zen1 hosts,
  and what to take is the user's to choose.
