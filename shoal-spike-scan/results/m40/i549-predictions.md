# Item 549's cause: predictions, written before the runs (2026-12-27)

[Item 549](../../../docs/src/appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times),
found by [M40's exit](../../../docs/src/future-work/scans/m40-exit.md#row-4-a-rebuild-and-a-scrub-at-saturation): with a
pool device failed, the gets beside its moves fell from 242 a second to 130 at 2 in flight, their p99 from 21.3 ms to
86.9, while a deep scrub of the same pool cost them nothing. Two causes fit the exit's figures: the rebuild's I/Os at
an open gate, or the failed device's own gets. Decided with the user on 2026-12-27, before M40 is delivered: the
cause is isolated, its fix after (`i549-cause`).

**The rule**, the lab's: a difference between sides is a result only where their rounds are disjoint.

## The runs

`m23-lab.sh` `DRIVERS_ONLY=1` on the tmdb inventory's copy with `bulk` left out (item 548), the exit's build
(`target/lab/m40-exit/wt-m23`, the product at `4a52dd19`) as three sides told apart by `DRIVERS_LEVELS`, the
exit's corpus ([exit-objects](exit-objects/Posters.yaml)): `get100` of 1 MiB objects at 2 in flight, a pool device
failed 34.8 s into the arm, a cluster of its own an arm, four rounds, the sides' order reversed in even rounds.

| Side | `levels.bulk` | What it tests |
| --- | --- | --- |
| base | the defaults: a 5 ms hold, depth 16, 75 ms of a device's time a second | The exit's row 4 at 2 in flight again |
| hold | `hold: 50ms` | A gate that stays shut between gets about 10 to 20 ms apart on a member, so the rebuild runs at its floor where the exit's titan ran it unpaced |
| depth | `depth: 4` (O155's floor) | The gate as at the defaults, with a quarter of the Bulk reads in flight ahead of a Standard read that arrives at an open gate |

## Guides, never sides

- **The exit's row 4 at 2 in flight** ([exit-drivers](exit-drivers.md), two rounds): gets 242 a second before and 130
  during, p99 21.3 ms before and 86.9 [76.5, 97.3] during; the moves settled in 75.6 s [75.1, 76.1]; Bulk's gate
  open for 0.98 of titan's 8,220 takes, 0.43 of hyperion's 3,230 and 0.16 of europa's 11,000.
- **M23's exit** ([its drivers](../../../docs/src/future-work/scans/m23-exit.md#the-drivers-1)), before M40, when every
  Bulk object I/O was held to F128's share: a failure under `rw50` at 2 in flight, get p99 32.5 ms during against
  29.0 with no event.

## Predictions

| Figure | Prediction | Its rule |
| --- | --- | --- |
| base: gets during over before, median over rounds | 0.45 to 0.65 | None: the exit again |
| base: get p99 during over before | 3 to 5 | None |
| hold: titan's Bulk gate shut share during the failure | 0.7 or more (0.016 at base) | **Below 0.5 the side did not run as meant**, and says nothing of the gate |
| hold: gets during over before | 0.8 or more, disjoint from base | **The open gate is the cause** if disjoint from base, with its p99 ratio disjoint too |
| hold: get p99 during over before | 2 or less | As above |
| hold: the moves settled after | 100 to 300 s, at the floor | Within the 1,200 s timeout |
| depth: gets during over before | 0.6 to 0.8, disjoint from base | Disjoint from base: Bulk's queue ahead of a Standard read at an open gate is the mechanism |
| depth: the moves settled after | 75 to 150 s | Within the timeout |

**Which cause it is:**

- **The open gate**, if hold is disjoint from base on both the rate and the p99 ratio, titan shut for 0.5 or more of
  its takes. What I expect: M23's exit, with every Bulk I/O at its floor, cost its gets a tenth, and the exit's scrub,
  reads alone at the same open gate, cost them nothing, so the rebuild's writes and syncs at an open 970 EVO are the
  likeliest. If hold recovers only part of the way (disjoint, under 0.8), the open gate is part of it and the rest is
  the failed device's own gets.
- **The failed device's own gets**, if neither hold nor depth is disjoint from base, with titan shut for 0.5 or more
  of its takes on hold.

## Addendum, after the quick passes and before the counted rounds (2026-12-27)

Two quick passes, one round a side ([the first](../../../../shoal-benchmarks/shoal-spike-scan/results/m40-i549/quick)
base, hold and depth; the second shut and ceiling), each read by `exit-drivers.py`:

| Side | Gets during over before | p99 during over before | titan's gate shut | The moves settled after |
| --- | --- | --- | --- | --- |
| base | 0.61 (137 of 227) | 2.66 (63.9 of 24.0 ms) | 0.013 | 89 s |
| hold, `hold: 50ms` | 0.59 | 2.98 | 0.023 | 101 s |
| depth, `depth: 4` | 0.55 | 2.65 | 0.013 | 87 s |
| shut, `hold: 1s` | 0.86 (229 of 267) | 1.41 (29.6 of 21.0 ms) | 1.00 | unfinished at 1,200 s |
| ceiling, `recovery_ceiling: 16MiB` | 0.85 (198 of 234) | 1.37 (33.4 of 24.3 ms) | 0.12 | 294 s |

**The hold side did not run as meant.** At a 50 ms hold titan's gate stayed open for 0.977 of its Bulk takes, as at
the defaults, so by the rule above it says nothing of the gate. A failed device's copies move by host, so titan's
failed pool device's copies are rewritten to titan's other pool device (5.45 GiB written to `/xfs2`), which takes
too few Standard I/Os of its own to be shut by a short hold, while it shares titan's one 970 EVO with the tables' and
the other volume's I/O. **Depth** moved nothing, as titan's Bulk I/Os are the rebuild's writes and `depth` bounds
Bulk reads. Both are dropped.

**The counted rounds run three sides**, four rounds, `--event-timeout 400` so a shut side's floor is cut at 400 s
rather than 1,200 (its gets are measured over the event's window either way):

| Side | Settings | What it tests |
| --- | --- | --- |
| base | the defaults | As before |
| shut | `levels.bulk.hold: 1s`, the longest a node takes | Every member's gate shut, the rebuild at its floor |
| ceiling | `recovery_ceiling: 16MiB` on every solid state pool device | The rebuild's bytes bounded with titan's gate open as at the defaults |

| Figure | Prediction | Its rule |
| --- | --- | --- |
| base: gets during over before | 0.5 to 0.7 | None |
| base: get p99 during over before | 2.3 to 4.5 | None |
| shut: titan's gate shut share | 0.9 or more | Below 0.5 the side did not run as meant |
| shut: gets during over before, p99 during over before | 0.8 to 0.95; 1.2 to 1.7 | Disjoint from base on both |
| shut: the moves | unfinished at 400 s | None |
| ceiling: titan's gate shut share | under 0.3 | None |
| ceiling: gets during over before, p99 during over before | 0.8 to 0.95; 1.2 to 1.7 | Disjoint from base on both |
| ceiling: the moves settled after | 250 to 350 s | Within 400 s |

**Which cause it is:** if shut and ceiling are each disjoint from base on both figures, **the cause is the rebuild's
own I/O at its unpaced rate**, not the failed device's own gets, which no pace of the rebuild would move; the gate
shut or the bytes bounded each buys most of it back. What is left above 1 beside a slowed rebuild, about 0.85 and 1.4
in the quick passes, is the failed device's own gets and the slowed rebuild together, not told apart. If neither is
disjoint from base, the failed device's own gets are the cause.
