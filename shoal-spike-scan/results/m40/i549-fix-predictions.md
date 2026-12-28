# Item 549's fix, a device's gate kept by its drive: predictions, written before the runs (2026-12-28)

[Item 549](../../../docs/src/appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times):
with a pool device failed, the gets beside its moves fell to 0.57 of their rate and 2.79 times their p99 at 2 in flight.
[i549-cause](i549-drivers.md) isolated the cause as the rebuild's own I/O at its unpaced rate: titan's failed pool
device's copies move to its other pool volume, `/xfs2`, whose gate was its own volume's and stayed open (shut for
0.014 of its takes) though `/xfs2` shares titan's one 970 EVO with the tables. The fix
([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md)) keys every pace by the drive under a
volume, so titan's `/`, `/xfs` and `/xfs2` share one gate, as do hyperion's. Decided with the user on 2026-12-28:
if W7's budget is missed, the drive gate ships, the miss is recorded with the remainder as the rebuild's floor, and
item 549 is narrowed to it.

**The rule**, the lab's: a difference between sides is a result only where their rounds are disjoint.

## The runs

`m23-lab.sh` `DRIVERS_ONLY=1` on the tmdb inventory's copy with `bulk` left out (`DRIVERS_NO_BULK`, as i549-cause),
the exit's corpus ([exit-objects](exit-objects/Posters.yaml)), every side at the product's defaults: `get100` of 1 MiB
objects at 2 and at 16 in flight, a pool device failed about 35 s into each arm, a cluster of its own an arm, the
sides' order reversed in even rounds. A quick pass first (a round, `--event-timeout 1200`), then four rounds at a
timeout taken from it.

| Side | Build | What it is |
| --- | --- | --- |
| before | the fix's parent, `338166ef` | A pace a volume, as i549-cause's base (whose build was M40's exit's, the product at `4a52dd19`) |
| after | the fix | A pace a drive |

## Guides, never sides

- **i549-cause at 2 in flight** ([i549-drivers](i549-drivers.md), four rounds): base 0.573 [0.515, 0.594] of the rate
  and 2.79 [2.59, 3.01] times the p99, titan shut for 0.014 of its takes, the moves settled in 91 s; shut (every gate,
  `hold: 1s`) 0.832 and 1.50, unfinished at 400 s; ceiling (`recovery_ceiling: 16MiB`) 0.803 and 1.57, settled in
  302 s.
- **M40's exit at 16 in flight** ([exit-drivers](exit-drivers.md), two rounds): gets 413 a second before and 355
  during (0.86), p99 159 ms before and 224 [185, 263] during (1.41); the moves settled in 126 s.

## Predictions

| Figure | Prediction | Its rule |
| --- | --- | --- |
| before, 2 in flight: gets during over before; p99 during over before | 0.5 to 0.7; 2.3 to 4.5 | None: i549-cause's base again |
| before, 16 in flight: the same | 0.8 to 0.95; 1.2 to 1.7 | None: the exit's row 4 again |
| before: titan's Bulk gate shut share during the failure | under 0.1 at both | None |
| after: titan's Bulk gate shut share during the failure | 0.5 or more at 2 in flight, more at 16 | **Under 0.5 the side did not run as meant**, and says nothing of the fix |
| after: hyperion's Bulk gate shut share | above before's at both | None |
| after: europa's Bulk gate shut share | as before's, within its range | None: europa's second pool device is a loop device on the Optane, its own drive either way |
| after, 2 in flight: gets during over before | between i549-cause's base and shut: 0.6 to 0.85, disjoint from before | Disjoint from before: the drive's gate buys part of the cost back |
| after, 2 in flight: p99 during over before | 1.4 to 2.5, disjoint from before | As above |
| after, 16 in flight: gets during over before; p99 during over before | 0.85 to 1.0; 1.1 to 1.5 | None |
| after: the moves settled after | 100 to 400 s at 2 in flight | Within the timeout |
| **W7** | **missed at 2 in flight** | **W7 is held iff after's p99 during is within `max(1.10 x, +0.1 ms)` of its p99 before at both 2 and 16 in flight**, each round's own pair, judged on the median over rounds with its range |

What I expect: the drive's gate shuts titan's `/xfs2` while the gets read from `/` and `/xfs`, so after's rebuild runs
mostly at its floor and the gets recover toward i549-cause's shut side, which still left the p99 at 1.5 times. So W7 is
very likely missed at 2 in flight. If after lands with shut (0.83, 1.5), what is left is the rebuild at its floor and
the failed device's own gets, item 549's remainder; if it lands with base, the gate did not shut and the side did not
run as meant, whatever its shut share says.
