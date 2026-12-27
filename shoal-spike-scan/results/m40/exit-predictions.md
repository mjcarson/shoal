# M40's exit: predictions, written before the runs (2026-12-27)

M40's exit ([milestones.md](../../../docs/src/future-work/scans/milestones.md#m40-latency-levels-a-request-names),
W43's [acceptance rows](../../../docs/src/future-work/scans/latency-levels.md#acceptance-tests)) measures the
levels whole on what was built, at `4a52dd19` (`m40-review`) and the harness commit after it. Decided with the
user on 2026-12-27: all four rows run now; the Critical row in process on europa, where it is expected to miss and
is recorded as measured, O253 put to the user after; the cell's rows on sides B and C in eight side-rounds; the
rebuild and scrub on the exit's build alone.

**W7's budget, as X43 read it:** a p99 beside the load within `max(1.10 × alone, alone + 0.1 ms)` of the same arm's
p99 before the load, at the median over rounds. The lab's rule holds throughout: a difference between sides is a
result only where their rounds are disjoint.

## The runs

| Row | What runs | Where | Rounds |
| --- | --- | --- | --- |
| 1, 2 | `m23-lab.sh` `BIGCELL_ONLY=1`, `PACED_RATE=0`: a side-round's Big capture (the cell alone, Big alone, Keyword alone, the cell beside a whole scan of Big) then its cell round | M23's side cluster `m23`: europa, titan, hyperion; tmdb held | Eight, B C C B B C C B |
| 3 | `levels_timing` (F174's method): Critical gets at 200 a second, open loop, alone, beside Standard gets at saturation, beside a Bulk scan's pages, beside both; a control of the same gets at no level | europa in process, one shard on cpu 8, the client on 12 to 14, the Optane | Four, A B B A |
| 4 | `m23-lab.sh` `DRIVERS_ONLY=1 DRIVERS_SIDES=after`: `get100` of 1 MiB objects at two in flight and at saturation, beside no event, a device failed and a deep scrub, each on a cluster of its own | the tmdb inventory's copy, two SSD pool devices a host, the corpus [exit-objects](exit-objects/Posters.yaml) | Two |

| Side | The nodes |
| --- | --- |
| B | The exit's build at its defaults: `levels.bulk` a 5 ms hold, depth 16, 75 ms of a device's time a second, a quarter of each link |
| C | The same build with Bulk's pace lifted: `device_time: 1s`, `link_share: null`, a disk's ceiling and trickle 64 GiB |

Row 4's saturation is found by its quick pass before the counted rounds: `get100` at 16, 64 and 256 in flight beside
no event, the least within 5% of the best rate. It is written below before the counted rounds start.

## Guides, never sides

- **X43's leg 4** (2026-12-25, the same cluster and harness, the gate on a lab branch;
  [B](../x43/whole-w7-B.md), [C](../x43/whole-w7-C.md), [the gate](../x43/whole-gate.md)): B's cell read p99 during
  a whole scan of Big 1.07 [0.993, 1.12] of before, its insert p99 1.04 [0.99, 1.13]; Big alone 952,900 partitions a
  second [938,700, 960,200], 0.995 of C's 957,600; the whole scan beside the cell 26.65 s on B and 3.89 s on C,
  whose cell read p99 rose 1.22 [1.14, 1.35]. The gate stayed open for 0.986 to 1.000 of Big alone's takes and was
  shut for 0.90 to 0.95 of europa's and 0.62 to 0.80 of the Zen1 members' beside the cell.
- **F181's timing** (2026-12-27, [latency-ring-report](latency-ring-report.md)): a Critical get's p99 248 µs
  [246, 251] alone, 619 [594, 646] beside Standard at saturation and 861 [843, 863] beside both; F174's before it,
  [levels-report](levels-report.md).
- **X12** ([recovery and scrub rates](../../../docs/src/future-work/object-storage/recovery-scrub-rates.md)): a
  rebuild paced by idle time read a 970 EVO at 385 MiB/s alone. F128's 75 ms of a device's time a second is about
  33 MiB a second of a 970 EVO at X18's 2.3 ms a MiB.

## Predictions

| Row | Figure | Prediction | Its rule |
| --- | --- | --- | --- |
| 1 | B: the cell's read p99 during a whole scan of Big over before, median over rounds | 1.07, within 1.00 to 1.10 | **Met** at most 1.10 (the alone + 0.1 ms arm of the budget is lower at a 3.4 ms p99) |
| 1 | B: the cell's insert p99 during over before | 1.04 | Within the same budget |
| 1 | C: the cell's read p99 during over before | 1.2, past the budget | None: shows the gate does the work |
| 1 | B: the whole scan of Big beside the cell | 20 to 30 s, held to its floor | None |
| 2 | B: Big alone, partitions a second, over C's | 0.95 or more | **Met** at 0.75 or more |
| 2 | B: the gate's open share of Big alone's Bulk takes (F180's `gate_open` over open and shut) | 0.98 or more on every member | None |
| 2 | B: the gate's shut share beside the cell | 0.85 or more on europa, 0.6 or more on the Zen1 members | None |
| 3 | A Critical get's p99 beside Standard at saturation, median over runs | 600 to 650 µs | **Unmet**: its budget is 348 µs on a 248 µs alone |
| 3 | A Critical get's p99 alone | 240 to 260 µs | None |
| 3 | Standard's rate beside Critical gets, of the control's | 0.96 to 1.00 | None |
| 4 | A device failed under `get100` at saturation: its moves settle within the 1,200 s timeout | Settles, in 60 to 300 s | **Met** if every round's settles |
| 4 | A deep scrub under `get100` at saturation: its pass ends within the timeout | Ends | **Met** if every round's ends |
| 4 | Bulk's `gate_shut` takes on the pool devices during each event at saturation | More than its open ones | Shows the floor is what carried it |
| 4 | Each event's duration at saturation over its duration at two in flight | 2 to 8 times | None |

**What would be a defect:** an event that never settles under saturation while the light arm's does (Bulk starved),
a Standard get's p99 at saturation that rises with the event past W7's budget (the floor taking too much), or a
whole scan alone at Bulk below three quarters of C's (the gate not opening). Each is filed in `known-issues.md`
before M40 is called delivered.

## Row 4's saturation (written after its quick pass, before the counted rounds)

_Not yet run._
