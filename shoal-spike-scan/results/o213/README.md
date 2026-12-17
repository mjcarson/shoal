# O213's A/B on the lab

A cluster scan's tablets dealt to lanes in runs of a slot's tablets (side B, `2ca8b347`), against tablets dealt one at
a time (side A, `05ae8ed3`), 2026-12-17. **Taken**, every clause of the rule holding. The record, its figures and the
predictions judged are
[`docs/src/future-work/scans/deal-in-runs.md`](../../../docs/src/future-work/scans/deal-in-runs.md).

- [`predictions.md`](predictions.md): the rule and the predictions, committed before any round (`9a6c71d7`).
- [`lab-report.md`](lab-report.md): `o213-report.py` over the Inline leg's four rounds, side against side.
- [`cluster-report.md`](cluster-report.md): `ab-report.py big` over the Big leg's eight rounds, every figure round by
  round and side against side.
- [`pace.md`](pace.md): `ab-report.py pace`, each device's busy ms a second and a MiB, KiB a read, by round.
- The captures, samples and each round's side are in `../shoal-benchmarks/shoal-spike-scan/results/o213`:
  `lab` and `lab-quick` for the Inline leg, `cluster` and `cluster-quick` for the Big leg.

## How it ran

Both sides were built once for `znver1` with one codegen unit, as the whole of `shoal-spike-scan`, in worktrees at
`target/lab/o213/wt-a` and `wt-b`. Both legs ran those programs. The change is the client's, so every capture was
driven by its own side's admin program. Each leg had a `QUICK=1` pass first, under its own LAB.

1. **Inline alone** (`o213-lab.sh`, M26's cluster, 16:23 to 17:03 UTC): four rounds ABBA. Each round loaded
   Inline's 262,144 objects of 16 KiB, restarted, then listed Inline whole for 120 s on each side.
2. **Big beside the cell** (`m23-lab.sh`, `BIG_ONLY=1 AB_SIDES=1`, 17:12 to 19:08 UTC): eight rounds,
   A B B A A B B A, each a fresh `m23` cluster preloaded and restarted, then Big's capture.

The records read on below come from `../o209/readon.py` (`python3 -I ../o209/readon.py
../shoal-benchmarks/shoal-spike-scan/results/o213/cluster/m23`). It reads each Zen1 node's own `scan.read_on`,
`scan.kept`, `scan.reads` and `scan.map_reads` over each arm, first sample to last, with the two members summed. The
figures are a 1,000 partitions, by side:

| Arm | Side | Data reads | Map reads | Records read on | Kept | Read on and dropped |
| --- | --- | --- | --- | --- | --- | --- |
| Big alone | A | 36.70 [36.40, 36.94] | 1.518 [1.506, 1.530] | 141.0 [137.1, 150.4] | 141.0 [137.1, 150.4] | 0.014 [0.012, 0.017] |
| Big alone | B | 32.09 [30.86, 32.64] | 1.085 [1.082, 1.153] | 264.7 [247.5, 287.4] | 264.7 [247.7, 287.4] | 0.031 [0.028, 0.033] |
| Keyword alone | A | 186.9 [182.4, 190.0] | 0.261 [0.232, 0.282] | 251.7 [240.5, 266.0] | 200.6 [194.5, 214.5] | 51.1 [46.0, 51.6] |
| Keyword alone | B | 151.0 [147.1, 201.6] | 0.234 [0.213, 0.238] | 516.3 [492.9, 546.6] | 368.2 [340.0, 386.4] | 152.4 [144.0, 160.1] |

After both legs every host was identical to its snapshot, its tmdb node running again and its governor back on
`schedutil`. reef's unit never stopped.
