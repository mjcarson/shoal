Rounds: A 4, B 4

| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | idle | seconds | 0.0027 [0.0027, 0.0028] | 0.0024 [0.0024, 0.0025] | 0.897 | yes |
| resident | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| resident | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | idle | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| resident | idle | encode steps | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | tablets taken ahead | - | 240 [240, 240] | - | - |
| resident | idle | taken ahead and read | - | 240 [240, 240] | - | - |
| resident | idle | taken ahead and let go | - | 0 [0, 0] | - | - |
| resident | busy | seconds | 5.1233 [5.1224, 5.1235] | 2.7214 [2.7212, 2.7216] | 0.531 | yes |
| resident | busy | pages | 2 [2, 2] | 1 [1, 1] | 0.500 | yes |
| resident | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | busy | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| resident | busy | encode steps | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | tablets taken ahead | - | 240 [240, 240] | - | - |
| resident | busy | taken ahead and read | - | 240 [240, 240] | - | - |
| resident | busy | taken ahead and let go | - | 0 [0, 0] | - | - |
| resident | busy | foreground gets a second | 86617 [86414, 86986] | 86738 [86497, 87053] | 1.001 | no |
| resident | busy | foreground p50, µs | 46.4 [46.1, 46.6] | 46.3 [46.1, 46.4] | 0.997 | no |
| resident | busy | foreground p99, µs | 62.9 [62.6, 63.1] | 63.0 [62.8, 63.1] | 1.001 | no |
| archived | idle | seconds | 0.0535 [0.0533, 0.0545] | 0.0539 [0.0521, 0.0554] | 1.006 | no |
| archived | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | idle | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| archived | idle | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | archive reads | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | idle | tablets taken ahead | - | 240 [240, 240] | - | - |
| archived | idle | taken ahead and read | - | 240 [240, 240] | - | - |
| archived | idle | taken ahead and let go | - | 0 [0, 0] | - | - |
| archived | busy | seconds | 2.5624 [2.5623, 2.5625] | 0.1601 [0.1600, 0.1601] | 0.062 | yes |
| archived | busy | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | busy | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| archived | busy | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | archive reads | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | busy | tablets taken ahead | - | 240 [240, 240] | - | - |
| archived | busy | taken ahead and read | - | 240 [240, 240] | - | - |
| archived | busy | taken ahead and let go | - | 0 [0, 0] | - | - |
| archived | busy | foreground gets a second | 86481 [86227, 86618] | 83846 [83773, 83910] | 0.970 | yes |
| archived | busy | foreground p50, µs | 46.3 [46.3, 46.6] | 46.3 [46.2, 46.4] | 0.999 | no |
| archived | busy | foreground p99, µs | 63.6 [63.4, 63.8] | 89.3 [80.0, 89.6] | 1.405 | yes |
