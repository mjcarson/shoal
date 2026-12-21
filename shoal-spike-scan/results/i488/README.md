# Item 488: a device's scan cost set too high, held by reads all taken for wakes

[Resolved #488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md). The records are in
`../shoal-benchmarks/shoal-spike-scan/results/i488/`.

## The scripts

- `costs.py`: each device's learned cost a byte at twelve points through every round's rows capture of
  `m27-exit-lab.sh`, with its busy time, its idle and trickled bytes, its takes' waits, and the reads its pace took for
  wakes and those of them that taught (`ScanFigures::wake_reads`, `wake_reads_taught`, since `8018a9cb` and
  `28aff692`); `--windows N` cuts each capture into N windows of wakes against the scan's archive reads.
- `m27-exit-report.py` (beside, in `results/`) prints each member's wakes and those taught a second since this item.

## Before: M27's exit again, #468 and #487

`costs.py` over `m27-exit-again`, `i468/side` and `i487/side4`: before `e7a35dc1` every round's rows read relearned
titan and hyperion from about 200 ns a byte to 22 to 40 within its first minute; at `43f82639` and `8919b4d0` the cost
held flat for minutes at a time (hyperion 202 four points running, titan 87 eight), and the rows read made 116 to 410
rows a second.

## Established: the wake-read figure alone, one quick round

`m27-exit-lab.sh` at `8018a9cb` (`LAB=target/lab/i488/quick`, `BUILD=target/lab/i488/before`, `OUT=…/i488/quick`,
`QUICK=1`, 2026-12-21 04:50 to 05:19 UTC), read by `costs.py --windows 12`:
[`quick-windows.md`](quick-windows.md). Wherever a device's cost stood high nearly every read it placed was taken for a
wake (hyperion 92.9 of 96.2 a second at 146 ns, 132.8 of 139.1 at 118), and at its low cost almost none (3.3 of 393.5
at 42 ns). Every host was verified identical to its snapshot after the round.

## The criterion: four rounds at the fix

`m27-exit-lab.sh` at `28aff692` (`LAB=target/lab/i488/side4`, `BUILD=target/lab/i488/after`, `OUT=…/i488/side4`,
2026-12-21 05:20 to 08:15 UTC), every host verified identical to its snapshot after:
[`side-report.md`](side-report.md) (`m27-exit-report.py … --again --before …/m27-exit-again/captures`) and
[`costs.md`](costs.md) (`costs.py` over M27's exit again, I487's side cluster and this run, its rows and entries reads,
and this run's rows reads in twelve windows).

- **Whole rows beside the cell, 807 a second [672, 841]**, where I487's run read 260 [116, 336] and M27's exit again
  891 [733, 1,060]: the criterion met by the median, round 1 under its low end.
- **Every round relearned** titan's and hyperion's cost from 151 to 300 ns a byte to 23 to 35 within its first window,
  their scans busy 30 to 46 ms a second; 36 to 51% of the reads taken for wakes taught (item 500).
- **Entries beside the cell** 14,300 [13,700, 15,900] where I487's run read 16,600 [12,200, 18,200], overlapping; its
  wakes 1 to 3 a second, its cost its own.
