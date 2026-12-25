# X43: predictions, written before the runs (2026-12-24)

X43 prices W43's latency levels on the lab before any of them is built
([the spike](../../../docs/src/future-work/scans/spikes.md#x43-latency-levels-priced),
[the design](../../../docs/src/future-work/scans/latency-levels.md)). Its *What would change the design* is fixed:

- **A device:** if no hold and depth keeps the foreground p99 within W7's budget beside a Bulk scan on a kind of
  device, while a Bulk scan alone reads at least ¾ of its unpaced rate there, that kind of device keeps today's pace.
- **The latency ring:** if routing a Critical read to the latency ring improves a Critical get's p99 by less than
  20 µs, the ring change (`m40-latency-ring`) is dropped.
- **A link:** if a link's gate cannot hold a Standard connection's p99 beside a Bulk stream when two members answer
  one client, the link keeps F147's share.

The user decided on 2026-12-24 that legs 2 and 3 run as standalone programs, legs 1 and 4 on the engine's lab branch,
and leg 1 on europa only. Every program is the lab branch's (`x43-spike` in `target/lab/x43/wt`, glommio's
`x43-spike` beside it), never merged.

**W7's budget, as each leg reads it:** a p99 beside the load within `max(1.10 × alone, alone + 0.1 ms)` of the same
round's arm alone, at the median over rounds. The lab's rule for a difference holds throughout: a difference is a
result only where the two sides' rounds are disjoint.

## The runs

| Leg | What runs | Where | Rounds |
| --- | --- | --- | --- |
| 1, the cpu | `page_holds`'s `levels` path: Critical gets at 200 a second, open loop, alone, beside Standard gets at saturation, beside a Bulk scan's pages, beside both; Critical's reads on the main ring and on the latency ring, and a control of the same gets sent with no level | europa, in process, timings on cpu 8, storage on the Optane | Four, A B B A |
| 2, a device | `x43-device`: Standard 4 KiB reads at random offsets, Poisson spaced; on an SSD a WAL of 600 16 KiB syncs a second beside every Standard stream; Bulk reads in M23's size mix walking a file of their own, unpaced, at today's pace (F119's ceiling and trickle, F128's 75 ms a second at the learned cost) or under the gate | titan's and hyperion's 970 EVOs and disks, then europa's Optane and disk, one device a host at a time | Two, in opposite orders |
| 3, a link | `x43-link`: a Standard connection to titan (64-byte requests, 1 KiB answers, 2,000 a second, open loop) beside a Bulk stream from titan, then from titan and hyperion both, every member answering europa | titan, hyperion and europa on the lab's gigabit | Four, in alternating orders |
| 4, the whole | `m23-lab.sh` with `BIGCELL_ONLY=1`, `AB_ORDER="A C B B C A A C B B C A"`: the reference cell beside a whole scan of `Big`, the cell alone and `Big` alone | M23's side cluster `m23` | Twelve side-rounds |

Leg 2's grid: Standard at 100, 1,000 and 10,000 a second on an SSD, and at 10, 40 and 100 on a disk, which serves
150 to 200 random reads a second, so the spike's rates are scaled to it; the gate at holds of 0.5, 1, 2, 5, 10 and
20 ms and depths of 1, 2, 4, 8 and 16; each rate alone, beside today's pace and beside Bulk unpaced; Bulk alone
unpaced, at today's pace and under the gate. The disks run without a WAL, since every lab layout keeps the WAL on an
SSD, and add Bulk at `ioprio` idle under their `mq-deadline`. A pass after round 1 switches each NVMe to
`mq-deadline` and runs the chosen cells with Bulk at idle.

Leg 4's sides:

| Side | The node |
| --- | --- |
| A | The product at `b1b871d6`, today's pace |
| B | The lab branch with `SHOAL_SPIKE_GATE` at the 970 EVO's hold and depth from leg 2, a WAL's writes and syncs, merge writes and order-index writes counted as Standard I/O beside a get's partition reads |
| C | A with the pace lifted, which gives the unpaced rate the ¾ clause is read against |

## Guides, never sides

- **A device's time a MiB** ([X18](../../../docs/src/future-work/scans/table-reads-paced.md)): a 970 EVO 2.3 ms,
  europa's Optane 0.65 ms, a disk about 125 ms on the cell's random reads. F128's 75 ms a second is then about
  33 MiB a second of a 970 EVO and 115 of the Optane. X18 also found the read tail followed how many scan reads
  waited ahead of a foreground read, not their bytes, and that no pace tried held the cell's read p99 on the SSDs
  (1.14 times at 32 MiB a second).
- **A 970 EVO's change of flush**: its syncs go from 0.8 ms to 2.8 after about a minute of them (item 351). Each SSD
  round opens with its WAL alone for 100 s, so every arm finds the drive past it.
- **The WAL's rate**: X44's side A took 500 to 675 flushes a second on each Zen1 970 EVO under the cell
  ([devices](../x44/devices-report.md)). Leg 2 runs 600.
- **A link** ([the confirmation](../../../docs/src/future-work/scans/link-pace.md#the-read-part-beside-its-twin)):
  a bulk flow out of titan paced at a quarter of its gigabit, with no Shoal in it, raised the cell's read p99
  2.35 times [1.83, 2.77]; a quick pass with titan's root qdisc `fq` left a ping's p99 at 0.68 ms beside the scan.
- **Leg 4**: X44's side A, 2026-11-27, on the same cluster ([Big](../x44/big-report-AB.md)), from before
  item 449's fix, so its own side A is what B and C are read against.

| Figure | Guide, median [range] |
| --- | --- |
| Whole scan of `Big` beside the cell | 65.1 s [49.6, 86.5] |
| The cell's read p99 beside the scan | 3.06 ms [2.78, 3.49] |
| The cell's insert p99 beside the scan | 21.2 ms [18.4, 24.1] |
| `Big` alone, partitions a second | 65,360 [64,260, 66,210] |
| `Big` alone, X44's side C (the WAL on a null device) | 92,740 [91,960, 92,950] |

**The smoke.** Before these were written, `x43-device` ran once on europa's Optane to check the harness: 1 GiB
files, 3 s arms, Standard at 1,000 a second beside a WAL at 500. Standard alone took 48 µs at p99; beside today's
pace 81 µs and Bulk 102 MiB a second; beside Bulk unpaced 149 µs and 2.2 GiB a second; under a 0.5 ms hold at
depth 4, Bulk at idle, 128 µs and 581 MiB a second, the gate contended 49% of the time. It is not a guide: its
files were a sixteenth of the run's, and it ran once. It informed predictions 2 and 4.

*Noted after leg 2's quick pass, before any full round (2026-12-24).* The quick pass ran every arm once for a second
on titan's and hyperion's 970 EVOs and disks. Two things changed how the leg is run; no prediction is changed:
- **A 970 EVO's WAL runs back to back.** A 16 KiB write and its `fdatasync` took about 3.3 ms at the median and
  6.2 ms at p99, so the WAL's one writer reached about 300 syncs a second, not the 600 asked, and the drive was
  flushing throughout. Every Standard read waited behind its flushes, about 1.5 ms at the median even at 100 a
  second alone, and the gate was contended the whole of every arm. X44's 500 to 675 flushes a second were two
  shards' WALs, each as busy. The run keeps one writer at 600 a second, which is a drive that never stops flushing.
- **Standard with no WAL.** So the gate is priced where it can open, each SSD round adds Standard at 1,000 a second
  with no WAL beside it: alone, beside today's pace, beside Bulk unpaced, and under the gate at every hold and
  depths of 1, 4 and 16. A round runs the WAL's arms straight after its warm-up, the order reversed and the two parts
  swapped every second round.

*Noted while legs 1 and 4 were built, before either ran (2026-12-24).* How the lab branch does what the runs table
says, where that differs from the plan; no prediction is changed:
- **Leg 1's Critical get is named twice.** The client marks its bundle's frame with a flag (bit 9), and the shard's
  relay hands a marked bundle to a Critical inbox the loop takes from before its own. The node is told which table's
  partition reads are Critical (`SHOAL_SPIKE_CRITICAL_TABLE`, the archived `Cold`), and a read of it is spawned into
  a Critical task queue (shares 2,000, latency 50 µs), the loader that spawns it running there too.
  `SHOAL_SPIKE_CRITICAL_RING=latency` sends that queue's disk requests to the latency ring. The control sends the same
  gets unmarked to a node told no Critical table. The harness is a test binary of its own, `shoal/tests/levels.rs`,
  not a path of `page_holds`, so its tables stay out of that test's schema.
- **Leg 4's gate counts the node's Standard I/O, not a device's.** Its count is kept in glommio's reactor: every file
  read, write and sync a node submits from any queue but its shards' scan queue, until it completes, and when the
  last ended. So a WAL's writes and syncs, merges, order-index writes, a driver's pages and a get's reads all shut the
  gate, on any of the node's devices. On a Zen1 member the WAL and the archives share `/xfs`, so the count is the
  device's; on europa's, every root is on the Optane. While shut the gate takes F128's share but neither F119's
  ceiling nor its trickle; while open it takes none of the three.

*Noted after leg 2's first full run, which is not quoted (2026-12-25).* The first run (2026-12-24, 22:07 to 00:15,
every SSD round and the disks' first) found a fault of `x43-device`'s, not of the pace: it took a paced read's
share time whole, so once the learned cost made a read's time pass the share's burst of 7.5 ms, that read was never
let on and Bulk stalled for the rest of its arm. Beside the WAL a 970 EVO taught about 126 ps a byte, past the burst
for a 64 KiB read, and titan's disk 449 ps a byte alone, so Bulk read nothing at today's pace there. It also took
the ceiling's and the trickle's bytes before the share and kept them when the share refused. `ScanRead::take` takes
a read a chunk at a time, each chunk no more than every bucket holds, its share first and given back on a refusal;
`x43-device` now does the same (`73a24ef8`), and the whole leg runs again on it. The first run's lines are kept in
`device/first-run/`. Its rows the fault never reached, the Optane's and the 970 EVOs' with no WAL, agreed across
its two rounds; no prediction is changed.

*Noted after leg 4's quick pass, before its full rounds (2026-12-25).* M23's harness writes into `Keyword` at 200
inserts a second beside every arm of a `Big` round, `Big`'s scan alone among them, so prediction 17's "nothing
written" was not so. A copy of each insert on each of three members kept titan's 970 EVO at about 740 writes a
second through that arm, one every 1.4 ms, inside a 5 ms hold, and the gate stayed shut: in the quick pass's one
round a side B read `Big` alone at 100,789 partitions a second, A at 102,135 and C at 314,398. The full rounds run
with the paced stream off (`PACED_RATE=0`, a setting `m23-lab.sh` takes since), so `Big` alone is alone, as
prediction 17 has it; the quick pass's figures with the stream on are quoted as found. No prediction is changed.

## Predictions

### Leg 2, a device

1. **Today's pace holds the budget on the Optane and not on the 970 EVOs.**
   - On the Optane, Standard beside today's pace stays within `alone + 0.1 ms` at every rate.
   - On a 970 EVO it does not at 1,000 a second, on either host.

   *Why:* the pace bounds a scan's bytes a second, never how many of its reads wait ahead of a foreground read (X18),
   and up to sixteen of them may. A 970 EVO's read is a tenth of a millisecond or more, so even a few ahead push a
   tail read past 0.1 ms; an Optane read is about 10 µs.
2. **Bulk unpaced breaks the budget on the 970 EVOs and the disks at every rate.** On the Optane it stays within
   `alone + 0.1 ms` at 100 and 1,000 a second and breaks it at 10,000.

   *Why:* sixteen reads deep, a 970 EVO serves a Standard read behind several Bulk reads of up to 64 KiB, and a disk
   behind a seek to the Bulk file and back. The Optane's whole queue drains in under 100 µs, until 10,000 a second
   keep it busy enough that queues stack.
3. **The gate opens as the arithmetic says.** At every SSD cell, the share of the arm the gate is contended lies
   within `[−0.05, +0.15]` of `1 − exp(−(rate + 600) × hold)`, and on the disks of `1 − exp(−rate × hold)`.

   *Why:* with Poisson Standard reads and a steady WAL, the gate is open only in a gap longer than the hold; the
   I/O's own time in flight adds a little.
4. **On a 970 EVO, the cells that hold the budget beside a steady stream are those that are almost never open.**
   - At 1,000 a second, a cell holds the budget only at a hold of 2 ms or more and a depth of 4 or less.
   - Where a cell holds it, Bulk beside the stream reads under 1.5 times what it reads beside the same stream at
     today's pace.
   - On the Optane every cell of depth 4 or less holds it at 100 and 1,000 a second, and the shortest hold reads
     the most.

   *Why:* a Standard read that arrives while the gate is open meets up to sixteen Bulk reads. Once more than 1% of
   them do, the p99 is theirs, and with 1,600 I/Os a second that takes `exp(−1,600 × hold) < 0.01`, a hold past
   2.9 ms. By then the gate is open under 1% of the time, so Bulk reads about its floor. The Optane drains sixteen
   reads inside the 0.1 ms the budget allows, so an open gate costs it little.
5. **Depth, not hold, sets the tail once the gate is shut.** At holds of 5 ms or more on a 970 EVO, Standard's p99
   rises with depth, and depth 1 is within 1.10 times its alone at 100 and 1,000 a second.

   *Why:* X18's finding, that the tail follows how many scan reads wait ahead.
6. **No cell holds the budget on a disk at 10 or 40 a second**, so the disks keep today's pace by the clause.
   Today's pace does not hold it there either.

   *Why:* at 40 a second and a 20 ms hold the gate is open `exp(−0.8)`, 45% of the time, and a Standard read that
   finds Bulk on the disk waits for a seek and a Bulk read, several ms against a 1.10 times budget. Under today's
   pace, F128's 75 ms a second of the disk's time is Bulk's, so about one Standard read in thirteen finds one.
7. **`ioprio` idle does little.**
   - On the disks under `mq-deadline`, Bulk at idle beside unpaced or paced reads leaves Standard's p99 between
     0.7 and 1.0 times what best effort gives.
   - On an NVMe switched to `mq-deadline`, the chosen cells at idle are within 10% of the same cells under `none`.

   *Why:* `mq-deadline` orders what it holds by class, but a Bulk read already dispatched sits in the drive's own
   queue, where no priority reaches, and sixteen fit in a disk's NCQ and an NVMe queue alike.
8. **Bulk alone under the gate reads at least 0.95 times its unpaced rate on every device.** At today's pace it reads
   25 to 45 MiB a second on a 970 EVO and 90 to 130 on the Optane.

   *Why:* with nothing else on the device the gate never shuts. Today's pace is F128's share at the learned cost,
   about 33 MiB a second of a 970 EVO and 115 of the Optane, under F119's ceiling of 256.

### Leg 1, the cpu

9. **Alone, the ring makes no difference.** A Critical get's p99 on the latency ring is within 20 µs of the main
   ring's.

   *Why:* an idle executor waits in the kernel on every ring at once, and a completion on either wakes it.
10. **Beside Standard gets at saturation, the latency ring cuts a Critical get's p99 by more than 20 µs**, so the ring
    change stays.

    *Why:* a completion on the main ring is seen only when the executor next polls its rings, at the end of the
    running queue's slice. That slice is bounded by the shortest latency among the queues with work: the loop's
    500 µs while the inbox is full. A latency ring completion ends the slice at the next yield check.
11. **A Critical get's own queue beats the control.** Beside Standard gets at saturation, the Critical get's p99 on
    either ring is under half the control's.

    *Why:* the control waits in the inbox behind the saturating messages; a Critical message is taken first.
12. **Standard gets barely notice.** Their rate with Critical gets at 200 a second beside them is within 5% of it
    without, on either ring.

### Leg 3, a link

13. **One member: the share and the gate cost Standard about as the twin did.**
    - Beside Bulk unpaced, Standard's p99 rises past 5 times alone.
    - Beside F147's share it rises 1.5 to 3 times, about the twin's 2.35.
    - Under the gate at every hold it is within 1.2 times the share's, since at 2,000 answers a second a hold of
      1 ms or more is almost never open.
14. **One member: `fq`'s bands hold Standard better than the share does**, with Bulk unpaced near the line rate:
    Standard's p99 under `fq` is below the share's, and Bulk reads past 800 Mbit a second against the share's 250.

    *Why:* titan's own NIC is the only queue, and `fq` puts Standard's priority 6 in its first band and a flow of
    its own, so its packets pass Bulk's at the qdisc; what remains is the NIC's ring.
15. **Two members: only the share holds Standard's p99.**
    - Under the share, Standard's p99 with two members is within 1.3 times one member's.
    - Beside Bulk unpaced, under the gate at every hold, and under `fq`, it rises past 3 times the share's.

    *Why:* the queue is now the switch's port to europa. Two unpaced senders offer twice the gigabit and fill the
    switch's buffer. hyperion's gate never sees a Standard answer, since titan sends them all, so hyperion's Bulk
    stays unpaced; `fq` orders only what leaves each sender. Two shares are half the link, and leave the switch no
    queue. **By the clause, the link keeps F147's share.**
16. **Retransmissions follow the switch.** The two members' unpaced, gated and `fq` arms retransmit at least ten
    times what the share's do.

### Leg 4, the whole

17. **`Big` alone reads at the unpaced rate under the gate.** B's partitions a second are at least 0.9 times C's
    and disjointly above A's. **The ¾ clause is met.**

    *Why:* with nothing written, no Standard I/O is in flight on any device, so the gate never shuts, and C's rate is
    the walk's own.
18. **Beside the cell, the gate is shut nearly always.**
    - B's whole scan of `Big` beside the cell takes 0.9 to 1.3 times A's.
    - B's cell read p99 beside the scan is below A's, disjointly.
    - B's cell insert p99 overlaps A's.

    *Why:* the cell's syncs and reads keep every device's Standard I/O within the hold of the next, so B reads at its
    floor, F128's share as A does, but at leg 2's depth in place of sixteen, which is what X18 found the read tail
    follows. The inserts wait on syncs neither side touches.
19. **C is the cost of no pace.** C's cell read p99 beside the scan is past A's, disjointly, and its whole scan is
    under 0.8 times A's.

## What would surprise

- **A hold that both holds the budget and reads well on a 970 EVO beside 1,000 a second.** It would mean an open
  gate costs a Standard read less than a 970 EVO's queue suggests, and the gate's gain is larger than prediction 4
  allows.
- **The latency ring making no difference beside saturation.** It would mean a shard's queues already poll the main
  ring often enough, and `m40-latency-ring` is dropped.
- **The gate holding Standard with two members**, which would need the switch's buffer to stay empty under two
  unpaced senders.
- **`ioprio` idle halving a disk's Standard tail**, which would mean the disk's queue is shallower than its NCQ
  depth says.
- **B's whole scan beside the cell faster than A's**, which would mean the gate opens between the cell's I/Os
  often enough to matter.
