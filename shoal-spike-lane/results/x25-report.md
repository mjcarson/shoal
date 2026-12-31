# X25 report

144 timed cells and 48 listings; every figure is the median of the rounds with the lowest and the highest in brackets. One holder a geometry on each device, over loopback under mutual kTLS, each filled whole before the rounds. Hosts, devices and builds are in x25-facts.txt; the predictions, written first, are x25-predictions.md.

## evo: the 970 EVO on titan

### Writes: write-through, 4 KiB

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | writes a second | written a byte, the holder's | written a byte, the data device | read at apply a byte | apply-bound rounds | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 1147 [1147–1148] | 4057 [4053–4078] | 4463 [4440–4477] | 827.1 [824.8–827.8] | 4.00 [4.00–4.00] | 4.09 [4.08–4.10] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 1 | 2037 [2032–2042] | 5040 [5030–5042] | 7967 [7881–7995] | 474.0 [473.2–475.4] | 4.00 [4.00–4.00] | 4.04 [4.03–4.04] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 1 | 1149 [1149–1150] | 4088 [4071–4096] | 4473 [4469–4489] | 823.7 [820.9–825.3] | 4.00 [4.00–4.00] | 4.02 [4.02–4.03] | 0 [0–0] | 0 | 4 of 4 |
| 1m4k | 32 | 5491 [5480–5493] | 15151 [14295–15688] | 23036 [19628–25248] | 5352 [5333–5366] | 4.00 [4.00–4.00] | 4.01 [4.01–4.01] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 32 | 8176 [8159–8200] | 13853 [13828–13976] | 17039 [16720–17121] | 3810 [3799–3829] | 4.00 [4.00–4.00] | 4.00 [4.00–4.01] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 32 | 5507 [5505–5513] | 14471 [12050–14787] | 20120 [18465–21103] | 5339 [5304–5347] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |

### Writes: write-back, no flush, 4 KiB

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | writes a second | written a byte, the holder's | written a byte, the data device | read at apply a byte | apply-bound rounds | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 905.5 [904.2–910.3] | 1353 [1286–1411] | 4205 [4190–4231] | 1382 [1380–1383] | 4.00 [4.00–4.00] | 4.06 [4.04–4.06] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 1 | 170.0 [167.9–172.0] | 1682 [1680–1691] | 4383 [4268–4407] | 2426 [2405–2435] | 4.00 [4.00–4.00] | 4.01 [4.00–4.01] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 1 | 908.5 [904.7–929.3] | 1801 [1493–2808] | 4188 [4178–4231] | 1375 [1364–1378] | 4.00 [4.00–4.00] | 4.01 [4.01–4.02] | 0 [0–0] | 0 | 4 of 4 |
| 1m4k | 32 | 3481 [3471–3531] | 13398 [13312–13812] | 15159 [14770–15450] | 7177 [7176–7179] | 4.00 [4.00–4.00] | 4.01 [4.00–4.01] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 32 | 4909 [4878–4948] | 13963 [13894–14320] | 16052 [15909–16622] | 4851 [4846–4859] | 3.99 [3.99–3.99] | 3.99 [3.99–4.00] | 15.99 [15.99–15.99] | 0 | 4 of 4 |
| 4m4k | 32 | 3534 [3514–3545] | 11309 [10953–11370] | 14418 [14311–14533] | 7101 [7099–7114] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |

### Reads: 4 KiB, uniformly random over the filled volume

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | reads a second | read a byte, the holder's | read a byte, the data device | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 176.4 [176.1–176.6] | 210.2 [209.4–215.0] | 240.4 [235.0–427.5] | 5496 [5471–5507] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 4m64k | 1 | 356.9 [356.4–357.4] | 437.5 [436.7–438.3] | 471.0 [466.4–482.8] | 2776 [2770–2779] | 16.00 [16.00–16.00] | 16.00 [16.00–16.00] | 4 of 4 |
| 4m4k | 1 | 176.1 [176.1–176.6] | 209.4 [209.4–214.5] | 235.3 [229.9–428.0] | 5504 [5479–5509] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 1m4k | 32 | 1079 [1070–1080] | 1250 [1241–1251] | 1517 [1492–1550] | 29570 [29533–29806] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 4m64k | 32 | 2301 [2300–2302] | 2903 [2894–2914] | 3415 [3262–3629] | 13792 [13786–13797] | 16.00 [16.00–16.00] | 16.00 [16.00–16.00] | 4 of 4 |
| 4m4k | 32 | 1079 [1073–1082] | 1251 [1244–1258] | 1573 [1454–1663] | 29559 [29448–29717] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |

### Against 1m4k

Depth 1 is judged by p50, depth 32 by the rate; a cost is the median's, above zero where the geometry is slower than 1m4k, and counts as a difference only where the rounds' ranges are disjoint.

| Cell | Depth | 1m4k | 4m64k | 4m64k's cost | 4m4k | 4m4k's cost |
| --- | --- | --- | --- | --- | --- | --- |
| write-through | 1 | 1147 [1147–1148] | 2037 [2032–2042] | +77.6% (costlier, ranges disjoint) | 1149 [1149–1150] | +0.2% (costlier, ranges disjoint) |
| write-through | 32 | 5352 [5333–5366] | 3810 [3799–3829] | +28.8% (costlier, ranges disjoint) | 5339 [5304–5347] | +0.2% (ranges overlap) |
| write-back, no flush | 1 | 905.5 [904.2–910.3] | 170.0 [167.9–172.0] | -81.2% (cheaper, ranges disjoint) | 908.5 [904.7–929.3] | +0.3% (ranges overlap) |
| write-back, no flush | 32 | 7177 [7176–7179] | 4851 [4846–4859] | +32.4% (costlier, ranges disjoint) | 7101 [7099–7114] | +1.1% (costlier, ranges disjoint) |
| read | 1 | 176.4 [176.1–176.6] | 356.9 [356.4–357.4] | +102.3% (costlier, ranges disjoint) | 176.1 [176.1–176.6] | -0.1% (ranges overlap) |
| read | 32 | 29570 [29533–29806] | 13792 [13786–13797] | +53.4% (costlier, ranges disjoint) | 29559 [29448–29717] | +0.0% (ranges overlap) |

### Listings, cold

| Geometry | Depth | µs a stripe | s a TiB | bytes read a stripe | stripes | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 212.0 [211.4–217.5] | 222.3 [221.7–228.0] | 12288 | 8192 | 4 of 4 |
| 4m64k | 1 | 255.2 [255.1–255.8] | 66.90 [66.86–67.05] | 24576 | 2048 | 4 of 4 |
| 4m4k | 1 | 273.3 [272.4–299.7] | 71.66 [71.41–78.57] | 32768 | 2048 | 4 of 4 |
| 1m4k | 32 | 40.89 [40.57–40.96] | 42.87 [42.54–42.95] | 12288 | 8192 | 4 of 4 |
| 4m64k | 32 | 53.68 [53.11–57.89] | 14.07 [13.92–15.17] | 24576 | 2048 | 4 of 4 |
| 4m4k | 32 | 59.26 [57.18–68.93] | 15.53 [14.99–18.07] | 32768 | 2048 | 4 of 4 |

**The fills**, each volume written whole in order before the rounds, timed from the first write to the last apply:

| Geometry | fill MB/s | a TiB copied at it, s | a tenth of that, s | the data device's bytes written a byte |
| --- | --- | --- | --- | --- |
| 1m4k | 60.76 | 18097 | 1810 | 3.05 |
| 4m64k | 114.4 | 9608 | 960.8 | 3.02 |
| 4m4k | 117.9 | 9329 | 932.9 | 3.03 |

## optane: the Optane 900P on europa

### Writes: write-through, 4 KiB

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | writes a second | written a byte, the holder's | written a byte, the data device | read at apply a byte | apply-bound rounds | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 79.36 [79.36–79.36] | 106.5 [106.0–107.0] | 118.3 [117.8–118.8] | 12635 [12623–12645] | 4.00 [4.00–4.00] | 4.00 [4.00–4.01] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 1 | 104.2 [103.4–105.0] | 157.7 [156.7–158.2] | 172.3 [172.0–173.1] | 9496 [9460–9538] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 1 | 81.92 [81.41–81.92] | 106.8 [106.5–107.0] | 119.8 [119.3–120.3] | 12290 [12223–12359] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |
| 1m4k | 32 | 926.5 [923.6–927.2] | 1239 [1224–1247] | 1369 [1353–1381] | 34916 [34838–35032] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 32 | 1515 [1513–1524] | 2546 [2396–2775] | 3112 [3060–3140] | 21682 [21577–21719] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 32 | 952.3 [947.7–958.5] | 1303 [1292–1320] | 1428 [1414–1442] | 33854 [33591–34042] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |

### Writes: write-back, no flush, 4 KiB

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | writes a second | written a byte, the holder's | written a byte, the data device | read at apply a byte | apply-bound rounds | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 67.33 [66.56–69.12] | 94.97 [94.72–95.74] | 110.6 [110.6–111.1] | 14488 [14442–14519] | 4.00 [4.00–4.00] | 4.00 [4.00–4.01] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 1 | 83.45 [83.45–83.45] | 136.7 [136.7–136.7] | 152.6 [152.1–155.6] | 10968 [10952–10975] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 1 | 70.66 [70.14–71.17] | 95.23 [94.72–95.23] | 110.8 [110.6–111.6] | 14121 [13980–14202] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |
| 1m4k | 32 | 888.3 [886.8–923.1] | 1546 [1530–1561] | 1795 [1785–1824] | 35672 [34818–35715] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |
| 4m64k | 32 | 1367 [1366–1372] | 2928 [2912–2931] | 3970 [3955–3992] | 20109 [20083–20150] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 16.00 [16.00–16.00] | 0 | 4 of 4 |
| 4m4k | 32 | 928.8 [926.7–948.7] | 1611 [1609–1622] | 1909 [1906–1918] | 34360 [33866–34415] | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 0 [0–0] | 0 | 4 of 4 |

### Reads: 4 KiB, uniformly random over the filled volume

| Geometry | Depth | p50 µs | p99 µs | p99.9 µs | reads a second | read a byte, the holder's | read a byte, the data device | rounds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 50.69 [50.69–50.69] | 68.09 [67.58–68.61] | 87.04 [86.53–87.55] | 18940 [18908–18958] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 4m64k | 1 | 77.82 [77.82–77.82] | 98.30 [98.30–98.30] | 111.6 [111.1–111.6] | 12520 [12504–12549] | 16.00 [16.00–16.00] | 16.00 [16.00–16.00] | 4 of 4 |
| 4m4k | 1 | 50.69 [50.69–50.69] | 67.58 [67.58–68.09] | 86.78 [86.53–87.55] | 18992 [18923–19040] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 1m4k | 32 | 551.7 [549.4–554.0] | 619.8 [615.9–622.1] | 662.8 [656.4–676.4] | 57947 [57681–58183] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |
| 4m64k | 32 | 781.8 [781.8–782.3] | 823.3 [822.8–823.8] | 841.0 [840.7–842.2] | 40809 [40804–40816] | 16.00 [16.00–16.00] | 16.00 [16.00–16.00] | 4 of 4 |
| 4m4k | 32 | 545.8 [543.7–547.3] | 606.0 [602.6–608.8] | 646.7 [641.5–650.8] | 58625 [58493–58848] | 1.00 [1.00–1.00] | 1.00 [1.00–1.00] | 4 of 4 |

### Against 1m4k

Depth 1 is judged by p50, depth 32 by the rate; a cost is the median's, above zero where the geometry is slower than 1m4k, and counts as a difference only where the rounds' ranges are disjoint.

| Cell | Depth | 1m4k | 4m64k | 4m64k's cost | 4m4k | 4m4k's cost |
| --- | --- | --- | --- | --- | --- | --- |
| write-through | 1 | 79.36 [79.36–79.36] | 104.2 [103.4–105.0] | +31.3% (costlier, ranges disjoint) | 81.92 [81.41–81.92] | +3.2% (costlier, ranges disjoint) |
| write-through | 32 | 34916 [34838–35032] | 21682 [21577–21719] | +37.9% (costlier, ranges disjoint) | 33854 [33591–34042] | +3.0% (costlier, ranges disjoint) |
| write-back, no flush | 1 | 67.33 [66.56–69.12] | 83.45 [83.45–83.45] | +24.0% (costlier, ranges disjoint) | 70.66 [70.14–71.17] | +4.9% (costlier, ranges disjoint) |
| write-back, no flush | 32 | 35672 [34818–35715] | 20109 [20083–20150] | +43.6% (costlier, ranges disjoint) | 34360 [33866–34415] | +3.7% (costlier, ranges disjoint) |
| read | 1 | 50.69 [50.69–50.69] | 77.82 [77.82–77.82] | +53.5% (costlier, ranges disjoint) | 50.69 [50.69–50.69] | +0.0% (ranges overlap) |
| read | 32 | 57947 [57681–58183] | 40809 [40804–40816] | +29.6% (costlier, ranges disjoint) | 58625 [58493–58848] | -1.2% (cheaper, ranges disjoint) |

### Listings, cold

| Geometry | Depth | µs a stripe | s a TiB | bytes read a stripe | stripes | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1 | 65.46 [65.39–65.54] | 68.64 [68.57–68.73] | 12288 | 8192 | 4 of 4 |
| 4m64k | 1 | 71.83 [71.12–73.00] | 18.83 [18.64–19.14] | 24576 | 2048 | 4 of 4 |
| 4m4k | 1 | 75.84 [75.18–77.20] | 19.88 [19.71–20.24] | 32768 | 2048 | 4 of 4 |
| 1m4k | 32 | 17.28 [17.11–17.45] | 18.12 [17.94–18.29] | 12288 | 8192 | 4 of 4 |
| 4m64k | 32 | 19.68 [19.31–20.07] | 5.16 [5.06–5.26] | 24576 | 2048 | 4 of 4 |
| 4m4k | 32 | 21.22 [21.12–21.36] | 5.56 [5.54–5.60] | 32768 | 2048 | 4 of 4 |

**The fills**, each volume written whole in order before the rounds, timed from the first write to the last apply:

| Geometry | fill MB/s | a TiB copied at it, s | a tenth of that, s | the data device's bytes written a byte |
| --- | --- | --- | --- | --- |
| 1m4k | 533.5 | 2061 | 206.1 | 3.06 |
| 4m64k | 603.2 | 1823 | 182.3 | 3.02 |
| 4m4k | 612.6 | 1795 | 179.5 | 3.03 |

## Headers a TiB

Files and header bytes are the formats'; allocated is the filesystem's own count (st_blocks) over the chunks a listing found, set beside a chunk's length.

| Geometry | files a TiB | header bytes a TiB | beside the data | entries if held in memory | a chunk's length | allocated a chunk, evo | allocated a chunk, optane |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1m4k | 1048576 | 12.00 GiB | 1.17% | 6.00 GiB | 1060864 | 1060864 | 1060864 |
| 4m64k | 262144 | 6.00 GiB | 0.59% | 4.12 GiB | 4218880 | 4218880 | 4218880 |
| 4m4k | 262144 | 8.00 GiB | 0.78% | 6.00 GiB | 4227072 | 4227072 | 4227072 |

## Verdicts

1. **Does 4m64k cost a 4 KiB write no more than 10%?** Judged on write-through, the default, against 1m4k: the 970 EVO, depth 1: +77.6% (costlier, ranges disjoint); the 970 EVO, depth 32: +28.8% (costlier, ranges disjoint); the Optane 900P, depth 1: +31.3% (costlier, ranges disjoint); the Optane 900P, depth 32: +37.9% (costlier, ranges disjoint). **No: past 10% somewhere, or unmeasured.**
2. **Does 4m64k cost a 4 KiB read nothing?** Nothing is no difference the rounds' ranges can tell: the 970 EVO, depth 1: +102.3% (costlier, ranges disjoint); the 970 EVO, depth 32: +53.4% (costlier, ranges disjoint); the Optane 900P, depth 1: +53.5% (costlier, ranges disjoint); the Optane 900P, depth 32: +29.6% (costlier, ranges disjoint). **No.**
3. **The first trigger**, 64 KiB units with a label a block costing a write no more than 10% and a read nothing, is **not met: 1 MiB stripes of 4 KiB units stay preferred**.
4. **Are 1 MiB stripes' listings too slow?** By the rule written before the run: the 970 EVO: 1m4k lists a TiB in 42.87 [42.54–42.95] s at depth 32, against a budget of 1810 s (a tenth of a TiB copied at its fill's 60.76 MB/s); 4m64k 14.07 [13.92–15.17] s, 4m4k 15.53 [14.99–18.07] s; the Optane 900P: 1m4k lists a TiB in 18.12 [17.94–18.29] s at depth 32, against a budget of 206.1 s (a tenth of a TiB copied at its fill's 533.5 MB/s); 4m64k 5.16 [5.06–5.26] s, 4m4k 5.56 [5.54–5.60] s. **Not met: 1 MiB stripes' listings are not what bounds a rebuild or a light scrub.**

## Predictions against what was measured

| Prediction | Predicted | Measured | |
| --- | --- | --- | --- |
| evo: write-through p50 µs at depth 1, 1m4k | 1800 to 2100 | 1147 | under |
| optane: write-through p50 µs at depth 1, 1m4k | 70.00 to 100.0 | 79.36 | inside |
| evo: write-through p50 µs at depth 1, 4m64k | 1800 to 2100 | 2037 | inside |
| optane: write-through p50 µs at depth 1, 4m64k | 70.00 to 100.0 | 104.2 | over |
| evo: write-through p50 µs at depth 1, 4m4k | 1800 to 2100 | 1149 | under |
| optane: write-through p50 µs at depth 1, 4m4k | 70.00 to 100.0 | 81.92 | inside |
| evo: write-through a second at depth 32, 1m4k | 4500 to 8000 | 5352 | inside |
| optane: write-through a second at depth 32, 1m4k | 25000 to 45000 | 34916 | inside |
| evo: write-through a second at depth 32, 4m4k | 4500 to 8000 | 5339 | inside |
| optane: write-through a second at depth 32, 4m4k | 25000 to 45000 | 33854 | inside |
| evo: 4m64k's write-through cost at depth 32, % | 5.00 to 20.00 | 28.80 | over |
| optane: 4m64k's write-through cost at depth 32, % | -10.00 to 10.00 | 37.90 | over |
| optane: write-back p50 µs at depth 1, 1m4k | 40.00 to 90.00 | 67.33 | inside |
| evo: write-back p50 µs at depth 1, 1m4k | 60.00 to 150.0 | 905.5 | over |
| evo: 4m64k's write-back cost at depth 32, % | 10.00 to 40.00 | 32.41 | inside |
| optane: 4m64k's write-back cost at depth 32, % | -10.00 to 10.00 | 43.63 | over |
| evo: written a byte at depth 1, 1m4k | 3.95 to 4.05 | 4.00 | inside |
| evo: written a byte at depth 32, 1m4k | 3.80 to 4.00 | 4.00 | inside |
| evo: read at apply a byte written, 4m64k | 15.00 to 16.00 | 16.00 | inside |
| optane: written a byte at depth 1, 1m4k | 3.95 to 4.05 | 4.00 | inside |
| optane: written a byte at depth 32, 1m4k | 3.80 to 4.00 | 4.00 | inside |
| optane: read at apply a byte written, 4m64k | 15.00 to 16.00 | 16.00 | inside |
| optane: read p50 µs at depth 1, 1m4k | 45.00 to 80.00 | 50.69 | inside |
| evo: read p50 µs at depth 1, 1m4k | 100.0 to 200.0 | 176.4 | inside |
| optane: 4m64k's read cost at depth 1, % | 25.00 to 50.00 | 53.54 | over |
| evo: 4m64k's read cost at depth 1, % | 40.00 to 100.0 | 102.3 | over |
| evo: reads a second at depth 32, 1m4k | 30000 to 70000 | 29570 | under |
| evo: 4m64k's read cost at depth 32, % | 10.00 to 40.00 | 53.36 | over |
| evo: read a byte read, 4m64k | 15.50 to 16.50 | 16.00 | inside |
| optane: reads a second at depth 32, 1m4k | 30000 to 70000 | 57947 | inside |
| optane: 4m64k's read cost at depth 32, % | 10.00 to 40.00 | 29.58 | inside |
| optane: read a byte read, 4m64k | 15.50 to 16.50 | 16.00 | inside |
| optane: listing µs a stripe at depth 1, 1m4k | 25.00 to 40.00 | 65.46 | over |
| optane: listing µs a stripe at depth 32, 1m4k | 5.00 to 10.00 | 17.28 | over |
| evo: listing µs a stripe at depth 1, 1m4k | 90.00 to 140.0 | 212.0 | over |
| evo: listing µs a stripe at depth 32, 1m4k | 10.00 to 25.00 | 40.89 | over |
| optane: listing s a TiB at depth 1, 1m4k | 26.00 to 42.00 | 68.64 | over |
| optane: listing s a TiB at depth 1, 4m64k | 7.00 to 11.00 | 18.83 | over |
| optane: listing s a TiB at depth 32, 1m4k | 5.00 to 10.00 | 18.12 | over |
| optane: listing s a TiB at depth 32, 4m64k | 1.50 to 3.00 | 5.16 | over |
| evo: listing s a TiB at depth 1, 1m4k | 95.00 to 150.0 | 222.3 | over |
| evo: listing s a TiB at depth 1, 4m64k | 25.00 to 40.00 | 66.90 | over |
| evo: listing s a TiB at depth 32, 1m4k | 10.00 to 26.00 | 42.87 | over |
| evo: listing s a TiB at depth 32, 4m64k | 3.00 to 7.00 | 14.07 | over |
| evo: the 1m4k fill, GB/s | 0.500 to 1.20 | 0.061 | under |

## Cells set apart or marked

None: every cell took every write and read, read back as written, and waited on no ring.

