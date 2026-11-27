# X44: predictions, written before the run (2026-11-27)

X44 prices two of W42's host-level levers on the rebuilt walk ([the spike](../../../docs/src/future-work/scans/spikes.md#x44-polled-nvme-queues-and-the-wal-apart-priced)):
polled NVMe queues on a host, and a node's WAL on a device apart from its archives. The scans plan placed both
after M23 ([milestones](../../../docs/src/future-work/scans/milestones.md#beside-the-gates)), and the user decided
on 2026-11-27 how each is run.

**The run.** One build, three sides, on M23's side cluster `m23`. europa is on its Optane at `lead_weight: 2`, and
titan and hyperion are on their 970 EVOs.
- `BIGCELL_ONLY=1`: each side-round is a Big round, then a cell round.
  - The Big round is the cell beside a whole scan of `Big`, the cell alone and `Big` alone.
  - The cell round is the cell alone at `rw50` and `insert100`, warmed 100 s.
- The order is `A C B B C A A C B B C A`.
- It is read by `ab-report.py big`, `cell-ab-report.py` and `x44-report.py`, each with `--pair`.

The sides:

| Side | The hosts |
| --- | --- |
| A | As they are, interrupt-driven queues only. Every host is booted, or its Optane bound, once for the run before any round |
| B | `nvme.poll_queues=4` on every drive the archives are on. The Zen1 hosts are booted with it on the kernel's command line, every boot pinned to the kernel they ran. europa's Optane is unbound and bound again. Glommio's poll ring then takes every DMA read and write of the archives, maps and order index |
| C | The Zen1 hosts' `latency` root on a memory-backed null_blk with XFS, mounted with discard. That root holds the WAL, the control log and the archive maps. Their archives stay on `/xfs`. A device apart whose flushes cost nothing: an upper bound on a second SSD, near a drive with power-loss protection. europa's WAL stays on the Optane, which writes through |

**Guides, never sides:**
- **The Big rounds** are M25's exit, `followers`, 2026-11-16 ([copies](../m25-exit/copies/big/report.md), side A,
  four rounds).
- **The cell alone** is O147's `own` side, 2026-11-10 ([cell](../o147/cell-report-AB.md), four rounds).

| Figure | Guide, median [range] |
| --- | --- |
| Whole scan of `Big` beside the cell | 108 s [106, 124] |
| The cell's read p99 beside the scan | 3.45 ms [3.32, 4.16] |
| The cell's insert p99 beside the scan | 33.5 ms [33.0, 35.3] |
| The cell's inserts a second beside the scan | 1,684 [1,626, 1,692] |
| `Big` alone, partitions a second | 53,600 [52,400, 55,800] |
| Node cpu a 1,000 partitions, `Big` alone | 100 ms [95, 103] |
| The cell alone, `insert100` inserts a second | 1,788 [1,781, 1,817] |
| The cell alone, `insert100` insert p99 | 31.9 ms [31.3, 32.1] |
| The cell alone, `rw50` read p99 | 0.73 ms [0.68, 0.76] |

*Noted after the quick passes, before any full round (2026-11-27).* Three things changed how the run is done; no
prediction is changed:
- **The kernel.** The rounds run on 7.0.0-44 on titan and hyperion, every side. On 7.0.0-34 a polled read through
  `/xfs`'s device-mapper volume oopsed hyperion's kernel (item 465), and the user chose the newer kernel.
- **europa's Optane under B** keeps 27 interrupt-driven queues beside its 4 polled, of 31.
- **Prediction 1 on a short pass.** In the third pass's polled Big capture, a tenth of `Big` and short arms, the Zen1
  controllers took 0.62 to 0.65 interrupts a request and europa's 0.80, against 0.92 and 0.95 on side A, not under
  half: the WAL's writes and flushes keep theirs. It stands as written, to be read on the rounds.

*Noted after round 2 stopped, before the rounds again (2026-11-27).* The first rounds ran a closed loop's cell.
- **Why it stopped.** On side C the cell ran 7,760 inserts a second against side A's 3,495. That ran through its
  feed's million rows inside one arm, and the harness stopped the run there.
- **What changed.** With the user, every side's cell is now offered one load on a schedule
  ([F170](../../../docs/src/features/bench-offered-rate.md)), `rw50` at 5,800 operations a second and `insert100` at
  2,500. Round 1 measured the first: side A held 6,900 beside the scan, which is about 85% of it.
- **What that does to the predictions.** A cell's operations a second are now the offered rate on every side, so 7's
  and 9's rises in inserts a second cannot happen. Their latencies stand as written, the insert p99 of 7 and 9
  included.

## Predictions

### B against A: polled queues

1. **The poll ring takes the archives' reads.**
   - Over the `Big` round's captures, the archive drive's controller takes under half an interrupt per completed
     request on B, on every host.
   - On A it takes about one.

   *Why:* a polled read completes with no interrupt, while a flush and the buffered WAL's writes keep theirs.
2. **A scan's own rate moves little.**
   - `Big` alone reads 1.0 to 1.2 times A's partitions a second, and the ranges may overlap.
   - The whole scan beside the cell takes 0.85 to 1.0 times A's.

   *Why:* the pace binds, at 75 ms of each device's time a second. Since O149 the runs read about 37 partitions a
   device read, so a Zen1 device serves only a couple of thousand scan reads a second. Polling saves a read only the
   interrupt and the executor's wake around it, a few to some tens of µs against a 970 EVO read's ~100 µs, so the
   device time a byte that the pace learns falls by a tenth at most. The Optane's reads are a tenth as long, so
   europa gains most of whatever there is.
3. **The shards spend more cpu on a scan.** Node cpu a 1,000 partitions of `Big` alone rises on B, disjointly, by at
   least 1.3 times.

   *Why:* an executor with poll-ring I/O in flight never parks (`uring.rs`'s `PollRing::can_sleep`). A scan keeps
   sixteen reads in flight a device, so its shards spin wherever they would have slept.
4. **The cell is unchanged.** Its figures beside the scan and alone overlap A's, if every drive keeps as many
   interrupt-driven queues as before; the run stops if one does not.

   *Why:* the cell's reads are resident (0.73 ms at p99 alone), and beside a scan it waits on its device's queue
   behind flushes, which polling does not touch. Its inserts wait on synced flushes, which are never polled.

### C against A: the WAL apart

5. **The flushes leave the scan's drive.** During the cell's arms, each Zen1 970 EVO takes under a tenth of A's
   flushes a second, and the null device takes them instead.

   *Why:* a buffered WAL's `fdatasync` flushes the device its filesystem is on.
6. **The scan beside the cell gets most of the way to its own time.** The whole scan of `Big` beside the cell takes
   0.6 to 0.8 times A's, which is between `Big` alone's time and A's.

   *Why:* W42's factor A. A Zen1 page read 2.3 times longer beside the cell than alone, its device serving the
   cell's flushes. With those gone, it still serves the cell's archive reads and its merges' writes, and the cell
   inserts faster.
7. **The cell beside the scan reads faster and inserts much faster.**
   - Its read p99 falls disjointly, under 2.5 ms.
   - Its insert p99 falls under 15 ms, and its inserts a second rise past 1.3 times.

   *Why:* the gets' archive reads no longer queue behind flushes. An insert's commit waits on two copies' syncs, and
   a Zen1 copy's sync now costs the null device nothing. That part is the null device's doing, not what a second
   970 EVO would give.
8. **`Big` alone is unchanged.** Its partitions a second overlap A's.

   *Why:* nothing writes while it runs, so neither side's scan device has flushes to serve. The maps it reads on the
   null device are a small part of its reads.
9. **The cell alone inserts much faster, as 7 does, and reads as before.**
   - `insert100`'s insert p99 falls under 15 ms.
   - `rw50`'s read p99 overlaps A's.

   *Why:* the same syncs, and reads that are resident either way.
