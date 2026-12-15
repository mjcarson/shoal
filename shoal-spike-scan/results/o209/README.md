# O209's A/B on the lab's cluster

A cluster stream's batch taken nearest in key order within its lane, against its lane's front, on M23's Big rounds,
2026-12-15. **Taken**, every clause of the rule holding. The record, its figures and the predictions judged are
[`docs/src/future-work/scans/batch-near-in-key.md`](../../../docs/src/future-work/scans/batch-near-in-key.md).

- [`predictions.md`](predictions.md): the rule and the predictions, committed before any round (386f6565).
- [`cluster-report.md`](cluster-report.md): `ab-report.py big` over the eight rounds, every figure round by round and
  side against side.
- [`pace.md`](pace.md): `ab-report.py pace`, each device's busy ms a second and a MiB, KiB a read, by round.
- The captures, samples and each round's side are in `../shoal-benchmarks/shoal-spike-scan/results/o209/cluster`.

The records read on and the data reads a thousand partitions come from [`readon.py`](readon.py) (`python3 -I readon.py ../shoal-benchmarks/shoal-spike-scan/results/o209/cluster/m23`), each Zen1 node's own `scan.read_on`,
`scan.kept`, `scan.reads` and `scan.map_reads` over Big alone's arm, first sample to last, the two members summed, by
round:

| Arm | Side | Data reads | Map reads | Records read on | Kept | Read on and dropped |
| --- | --- | --- | --- | --- | --- | --- |
| Big alone | A | 40.67 [40.53, 40.69] | 2.094 [2.076, 2.111] | 27.63 [26.43, 29.71] | 27.52 [26.27, 29.60] | 0.131 [0.022, 0.199] |
| Big alone | B | 37.13 [36.94, 37.42] | 1.505 [1.501, 1.532] | 131.62 [123.60, 137.31] | 131.61 [123.59, 137.23] | 0.015 [0.010, 0.017] |
| Keyword alone | A | 258.4 [228.1, 307.4] | 0.197 [0.190, 0.214] | 62.9 [57.5, 64.9] | 53.0 [47.9, 54.5] | 9.9 [9.5, 10.4] |
| Keyword alone | B | 193.9 [169.4, 196.2] | 0.279 [0.276, 0.286] | 257.1 [240.4, 260.2] | 205.4 [193.9, 207.9] | 51.5 [46.5, 52.5] |

Every host was identical to its snapshot after, its tmdb node running again; reef's unit never stopped.
