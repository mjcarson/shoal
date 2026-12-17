# O213 on the lab: Inline listed alone

Written by `python3 -I shoal-spike-scan/results/o213/o213-report.py ../shoal-benchmarks/shoal-spike-scan/results/o213/lab/captures`,
from `o213-lab.sh`'s four rounds, ABBA, on 2026-12-17 from 16:23 to 17:03 UTC: side A `05ae8ed3`, side B `2ca8b347`, each
capture driven by its own side's admin program. Every host was identical to its snapshot after.


| Figure | Side A | Side B | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| Zen1 hosts' archived entries a read | 6.89 [6.79, 6.96] | 9.61 [9.3, 9.98] | 1.395 | yes |
| Zen1 hosts' device bytes an entry | 927 [859, 970] | 750 [668, 751] | 0.810 | yes |
| Zen1 hosts' kept share of the archived | 0.567 [0.56, 0.571] | 0.695 [0.683, 0.707] | 1.225 | yes |
| Zen1 hosts' map bytes an entry | 146 [141, 148] | 97.6 [93.6, 106] | 0.670 | yes |
| Zen1 hosts' record bytes an archived entry | 814 [732, 837] | 670 [597, 684] | 0.823 | yes |
| entries a second | 62,965 [62,763, 63,252] | 77,982 [76,459, 80,271] | 1.238 | yes |
| europa's archived entries a read | 5.5 [5.43, 5.56] | 6.51 [6.36, 6.61] | 1.185 | yes |
| europa's device bytes an entry | 686 [680, 715] | 654 [625, 686] | 0.953 | no |
| europa's kept share of the archived | 0.349 [0.341, 0.356] | 0.455 [0.439, 0.462] | 1.305 | yes |
| europa's map bytes an entry | 130 [130, 133] | 117 [112, 122] | 0.896 | yes |
| europa's record bytes an archived entry | 604 [585, 617] | 568 [556, 606] | 0.940 | no |
| whole listings | 28 [28, 28] | 35 [34, 36] | 1.250 | yes |
