# X24 predictions

Written 2026-12-31, before the first run, the QUICK pass included, and committed with the lab
script that runs it (`x24-lab.sh`). Each figure is a range reasoned from figures already on
record, never a result; `x24-report.md` sets each beside what was measured. The design is
[X24](../../docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways) on the
filesystem plan's spike page, and its triggers are restated where each prediction meets one.

The legs, as `x24-lab.sh` runs them:

- **lab**: the writer on europa, three holders over 1 GbE (europa's on the Optane, titan's and
  hyperion's on the 970 EVO), and the object store's three nodes on the same filesystems.
- **loop**: the writer and three holders on europa's loopback, every holder on the Optane, and
  the object store's three nodes there too.
- **fwd**: the writer on titan (1 GbE), the holders hyperion (the via holder, 970 EVO) and two on
  europa's Optane; write-through only, fanned out against forwarded through hyperion, 4 KiB to
  1 MiB.

A lane write is answered at its slowest holder, so on the lab leg every lane figure is a 970 EVO's.

## The figures they rest on

| Figure | Value | Where |
| --- | --- | --- |
| X8's third stage at 4 KiB, depth 1: a holder's journalled stage over 1 GbE, the slowest of three | 2.71 ms [1.93–2.93] | `shoal-spike-small/results/x8-report.md` |
| X8's staged read at 4 KiB, depth 1: one round trip to the slowest of three holders | 0.49 ms | the same |
| X8's row path at 4 KiB, depth 32: a group committed journal on the 970 EVO | 3,105 a second | the same |
| A journalled 4 KiB write | 2.0 ms rested, 6.1 ms loaded on the 970 EVO; 81 µs on the Optane | X6, `docs/src/object-storage/small-writes.md` |
| A flush on the 970 EVO | 0.9 ms rested, about 3 ms after synced writes | W17's *Durability* |
| The object store's 4 KiB write in place into a 1 MiB object, one in flight | p50 12.8 ms in its commit (`small_writes: 64KiB`), 10.3 ms staged (`small_writes: 0`) | F86, O108 |
| The same, eight in flight | 201 a second in its commit, 263 staged | the same |

## lab: the 970 EVO behind 1 GbE

**Depth 1, 4 KiB.**

- **Lane write-through: 2.5 to 3.5 ms at p50.** A write-through write is a stage: the journal's
  record and its sync, then the answer, at the slowest of three. X8's third stage is that, 2.7 ms;
  X6's journalled write puts its floor at 2.0 ms rested.
- **The object store: 9.5 to 13.5 ms at p50**, staged the faster arm by about a fifth, as F86 had
  it (10.3 against 12.8).
- **Their ratio: 3 to 4.5 times**, the faster object arm against write-through. **Predicted to
  pass** the trigger that sends the lane's case back to the user under 2.
- **Lane write-back: 0.3 to 0.6 ms at p50**, one round trip to the slowest holder and a journal
  write that is not waited for; X8's staged read, a round trip and a read from memory, was 0.49 ms.
- **Write-back with a flush every 32:** its writes as write-back's, and its flush 1 to 3.5 ms (a
  970 EVO's flush after synced writes, at three holders, the slowest), so about 0.05 to 0.1 ms a
  write of flush on top of write-back's.

**Depth 32, 4 KiB.**

- **Lane write-through: 1,500 to 3,500 writes a second**, its journal group committed as X8's row
  path was (3,105 a second), **at least four times the object store's**. The object store: 200 to
  400 a second at either setting, since F86 had 201 and 263 at eight in flight and its commits on a
  table shard bound it, not its depth.
- **Lane write-back: past write-through by twice or more**, until its applies hold it: a write
  leaves the ring only once applied and synced, so at depth 32 with no flush the ring may fill and
  count waits (`ring_waits`), which the report sets apart rather than quotes.

**Device bytes a byte, a copy.**

- **The lane: 3 to 4.** The journal writes a record block and the write's block, then the apply
  writes the unit and its entry block, each 4 KiB, with the shared syncs' filesystem log on top.
- **The object store: well above 10.** A 4 KiB write commits whole 64 KiB units through the row's
  log on every member in its commit, and its fold is a second commit; staged, it writes a unit's
  stage and its apply.

## loop: the Optane on loopback

- **Lane write-through: 150 to 250 µs at p50**, X6's 81 µs journalled write and a loopback round
  trip under kTLS at the slowest of three.
- **Lane write-back: 60 to 150 µs at p50, more than 10% under write-through**, so write-back is
  **predicted to be worth offering** even on the Optane, where the trigger drops it within 10%.
  At depth 32 the gap narrows, since a group commit's sync is shared by every write it covers.
- **The object store: 1.5 to 4 ms at p50**, its raft round, its two strong reads and its
  coordinator's work on a table shard costing what the device no longer does, so the ratio to
  write-through is larger here than on the lab leg.

## fwd: forwarding against fanning out on 1 GbE

A fan puts three copies on titan's link; a forward puts one there and two on hyperion's, which a
copy waits for after the via holder has read the whole write.

- **Depth 1, judged by p50: forwarding never wins below 1 MiB.** Both ways put about three copies'
  time on a 1 GbE link in series (titan's three, or titan's one and hyperion's two), and forwarding
  adds a hop and a holder's read of the whole write before it sends.
- **Depth 32, judged by writes a second: forwarding wins from 16 to 64 KiB.** A fan is bound by
  titan's link from where three copies fill it, about 37 MiB a second of writes, and a forward by
  hyperion's two copies, about 56 MiB a second. Below that the 970 EVO's journal on hyperion binds
  both alike, and forwarding's extra hop loses a little.
- **So the hybrid is predicted to stay**, with its threshold at depth and none at depth 1; if
  forwarding never wins below a stripe at either depth, the hybrid is dropped.
