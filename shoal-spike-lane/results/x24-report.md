# X24 report

192 cells over 4 rounds (an object store run gives a cell at each depth); every figure is the median of the rounds with the lowest and the highest in brackets, set-apart cells left out. Hosts, devices and builds are in x24-facts.txt; the predictions, written first, are x24-predictions.md.

## lab: the 970 EVO behind 1 GbE, the writer on europa

### Depth 1: a 4 KiB write

| Arm | p50 µs | p99 µs | p99.9 µs | writes a second | flush p50 µs | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 12607 [11903–14575] | 30799 [19615–43263] | 65567 [24911–171519] | 72.72 [56.27–81.53] | - | 4 of 4 |
| object store, small_writes 0 (staged) | 10879 [10183–19071] | 24255 [17759–33151] | 33735 [22159–48959] | 81.25 [52.03–95.40] | - | 4 of 4 |
| lane write-through | 1928 [1922–1932] | 5093 [5018–5095] | 7928 [7827–7959] | 489.0 [486.8–490.9] | - | 4 of 4 |
| lane write-back, a flush every 32 | 1040 [1037–1053] | 4009 [3987–4041] | 4309 [4293–4325] | 870.2 [867.5–873.8] | 1122 [1106–1139] | 4 of 4 |
| lane write-back, no flush | 1041 [1036–1050] | 3981 [3979–3985] | 4315 [4276–4329] | 883.3 [881.2–883.9] | - | 4 of 4 |

### Depth 32: a 4 KiB write

| Arm | p50 µs | p99 µs | p99.9 µs | writes a second | flush p50 µs | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 42127 [41535–63135] | 242239 [232063–291071] | 439679 [402943–486399] | 574.2 [435.4–587.0] | - | 4 of 4 |
| object store, small_writes 0 (staged) | 54783 [53183–71231] | 173695 [170751–204287] | 269695 [268543–304127] | 523.7 [452.4–547.4] | - | 4 of 4 |
| lane write-through | 5970 [5886–6017] | 12841 [12288–13615] | 16867 [15876–17138] | 5100 [5031–5202] | - | 4 of 4 |
| lane write-back, a flush every 32 | 4048 [4037–4053] | 8161 [8077–8331] | 11321 [11174–11690] | 7527 [7505–7566] | 7283 [7262–7348] | 4 of 4 |
| lane write-back, no flush | 3304 [3273–3318] | 7913 [7823–7983] | 11235 [11059–11805] | 8763 [8743–8787] | - | 4 of 4 |

### Device and link bytes a byte written

Device bytes are what the data devices under the holders or the nodes wrote, over every copy of every byte written (a copy each holder or node keeps); the holders' own count is their journal's and chunks' bytes over what they journalled; the link is what europa sent a byte written: br0 as the writer reads it, its port enp4s0 as the bench reads it (europa's node sends its copies on there too), or loopback's lo on the loop leg.

| Arm | Depth | device bytes a byte, a copy | the holders' own count | host link tx a byte |
| --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 1 | 56.98 [56.76–57.33] | - | 42.88 [36.10–57.84] |
| object store, small_writes 64KiB | 32 | 56.71 [56.58–56.89] | - | 38.07 [37.21–39.88] |
| object store, small_writes 0 (staged) | 1 | 38.23 [38.22–38.35] | - | 15.91 [13.70–20.27] |
| object store, small_writes 0 (staged) | 32 | 37.13 [37.11–37.15] | - | 15.62 [13.69–19.64] |
| lane write-through | 1 | 4.01 [4.00–4.02] | 4.00 [4.00–4.00] | 2.09 [2.08–2.10] |
| lane write-through | 32 | 3.93 [3.93–3.93] | 3.93 [3.93–3.93] | 2.08 [2.08–2.08] |
| lane write-back, a flush every 32 | 1 | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 2.09 [2.08–2.09] |
| lane write-back, a flush every 32 | 32 | 3.86 [3.86–3.86] | 3.86 [3.86–3.86] | 2.08 [2.08–2.08] |
| lane write-back, no flush | 1 | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 2.08 [2.08–2.09] |
| lane write-back, no flush | 32 | 3.82 [3.82–3.82] | 3.82 [3.82–3.82] | 2.08 [2.08–2.08] |

## loop: the Optane on europa's loopback

### Depth 1: a 4 KiB write

| Arm | p50 µs | p99 µs | p99.9 µs | writes a second | flush p50 µs | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 1470 [1462–1544] | 2086 [1967–3005] | 9507 [7815–10351] | 670.8 [630.5–674.6] | - | 4 of 4 |
| object store, small_writes 0 (staged) | 1248 [1244–1252] | 1429 [1413–1434] | 2505 [2189–2777] | 803.2 [801.5–805.9] | - | 4 of 4 |
| lane write-through | 94.72 [94.72–95.74] | 117.5 [115.7–124.9] | 135.4 [132.6–138.8] | 10468 [10392–10480] | - | 4 of 4 |
| lane write-back, a flush every 32 | 82.43 [81.92–82.94] | 110.8 [108.0–112.1] | 127.5 [126.0–133.1] | 11758 [11706–11817] | 58.37 [57.85–58.88] | 4 of 4 |
| lane write-back, no flush | 81.92 [81.92–82.94] | 108.3 [107.0–109.6] | 128.8 [126.5–130.6] | 12045 [11960–12071] | - | 4 of 4 |

### Depth 32: a 4 KiB write

| Arm | p50 µs | p99 µs | p99.9 µs | writes a second | flush p50 µs | rounds |
| --- | --- | --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 14571 [14567–14615] | 53279 [52511–53343] | 83199 [81855–84287] | 1961 [1957–1963] | - | 4 of 4 |
| object store, small_writes 0 (staged) | 12055 [12023–12079] | 31807 [31631–31951] | 40079 [39359–42079] | 2527 [2516–2531] | - | 4 of 4 |
| lane write-through | 884.7 [881.2–887.3] | 1080 [1074–1093] | 1165 [1158–1196] | 36133 [36028–36268] | - | 4 of 4 |
| lane write-back, a flush every 32 | 830.2 [827.9–836.6] | 1079 [1069–1091] | 1205 [1186–1234] | 37488 [37224–37627] | 756.5 [743.9–761.9] | 4 of 4 |
| lane write-back, no flush | 838.1 [836.1–839.2] | 1093 [1090–1106] | 1226 [1224–1257] | 38186 [38165–38326] | - | 4 of 4 |

### Device and link bytes a byte written

Device bytes are what the data devices under the holders or the nodes wrote, over every copy of every byte written (a copy each holder or node keeps); the holders' own count is their journal's and chunks' bytes over what they journalled; the link is what europa sent a byte written: br0 as the writer reads it, its port enp4s0 as the bench reads it (europa's node sends its copies on there too), or loopback's lo on the loop leg.

| Arm | Depth | device bytes a byte, a copy | the holders' own count | host link tx a byte |
| --- | --- | --- | --- | --- |
| object store, small_writes 64KiB | 1 | 57.68 [57.52–57.82] | - | 78.51 [78.35–78.80] |
| object store, small_writes 64KiB | 32 | 55.15 [55.08–55.16] | - | 82.32 [82.10–82.60] |
| object store, small_writes 0 (staged) | 1 | 37.98 [37.94–38.01] | - | 34.72 [34.71–34.72] |
| object store, small_writes 0 (staged) | 32 | 36.41 [36.41–36.42] | - | 35.50 [35.49–35.50] |
| lane write-through | 1 | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 3.18 [3.18–3.18] |
| lane write-through | 32 | 3.92 [3.92–3.92] | 3.92 [3.92–3.92] | 3.18 [3.18–3.18] |
| lane write-back, a flush every 32 | 1 | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 3.18 [3.18–3.18] |
| lane write-back, a flush every 32 | 32 | 3.88 [3.88–3.88] | 3.88 [3.88–3.88] | 3.18 [3.18–3.18] |
| lane write-back, no flush | 1 | 4.00 [4.00–4.00] | 4.00 [4.00–4.00] | 3.18 [3.18–3.25] |
| lane write-back, no flush | 32 | 3.88 [3.88–3.88] | 3.88 [3.88–3.88] | 3.18 [3.18–3.18] |

## fwd: forwarding through hyperion against fanning out from titan, 1 GbE, write-through

### Depth 1: judged by p50

| Size | fan p50 µs | forward p50 µs | fan writes/s | forward writes/s | fan link tx a byte | forward link tx a byte | via's forward bytes a byte | forward beats fan |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 KiB | 1919 [1901–1925] | 1926 [1924–1927] | 502.4 [501.4–504.7] | 488.0 [470.3–498.9] | 3.21 [3.21–3.21] | 1.09 [1.09–1.09] | 2.04 [2.04–2.04] | no |
| 16 KiB | 2084 [2081–2086] | 2089 [2078–2093] | 451.2 [450.5–451.3] | 450.2 [449.4–451.4] | 3.18 [3.18–3.18] | 1.06 [1.06–1.06] | 2.01 [2.01–2.01] | no |
| 64 KiB | 2172 [2163–2173] | 2213 [2210–2214] | 431.4 [430.8–432.1] | 423.2 [422.8–423.8] | 3.15 [3.15–3.15] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | no |
| 128 KiB | 3619 [3617–3621] | 3964 [3961–3965] | 266.6 [265.9–267.1] | 245.3 [245.3–245.4] | 3.15 [3.15–3.15] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | no |
| 256 KiB | 7066 [7066–7066] | 7322 [7320–7324] | 138.7 [138.5–139.4] | 135.0 [135.0–135.1] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | no |
| 512 KiB | 13980 [13959–13992] | 14164 [14156–14164] | 69.59 [69.18–69.90] | 68.92 [68.92–68.94] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | no |
| 1 MiB | 27804 [27787–27820] | 28418 [28295–28541] | 35.06 [35.01–35.28] | 34.35 [34.33–34.36] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | no |

### Depth 32: judged by writes a second

| Size | fan p50 µs | forward p50 µs | fan writes/s | forward writes/s | fan link tx a byte | forward link tx a byte | via's forward bytes a byte | forward beats fan |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 KiB | 5960 [5923–5992] | 6623 [6615–6640] | 5225 [4942–5264] | 4708 [4663–4712] | 3.22 [3.22–3.22] | 1.09 [1.09–1.09] | 2.04 [2.04–2.04] | no |
| 16 KiB | 15778 [15671–15942] | 14160 [13844–14238] | 2170 [2153–2190] | 2474 [2467–2531] | 3.17 [3.17–3.17] | 1.06 [1.06–1.06] | 2.01 [2.01–2.01] | yes |
| 64 KiB | 53133 [50004–53182] | 33948 [31785–36274] | 595.7 [595.2–596.1] | 876.9 [860.6–886.6] | 3.15 [3.15–3.15] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | yes |
| 128 KiB | 103154 [98304–104989] | 73712 [64815–83952] | 298.5 [298.3–298.7] | 428.0 [419.7–435.4] | 3.15 [3.15–3.15] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | yes |
| 256 KiB | 209519 [209453–214958] | 131891 [114098–159646] | 149.4 [149.4–149.6] | 221.5 [219.8–223.0] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | yes |
| 512 KiB | 416809 [401605–426508] | 276824 [269484–282853] | 75.11 [74.30–75.29] | 111.9 [111.7–112.3] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | yes |
| 1 MiB | 842007 [757596–855638] | 562561 [546308–567280] | 37.68 [37.37–38.17] | 55.85 [55.56–56.17] | 3.14 [3.14–3.14] | 1.05 [1.05–1.05] | 2.00 [2.00–2.00] | yes |

## Verdicts

1. **Write-through against the object store, depth 1, the 970 EVO (lab):** the faster object arm is object store, small_writes 0 (staged) at p50 10879 [10183–19071] µs, against write-through's 1928 [1922–1932] µs: **5.64x** (5.27 to 9.92 over the rounds' ranges), the intervals disjoint. The trigger is under 2x: **not met, the lane's case stands**.
2. **Write-back against write-through on the Optane (loop):** at depth 1 write-back's p50 µs is 81.92 [81.92–82.94] against write-through's 94.72 [94.72–95.74], 13.51% better, past 10%; at depth 32 write-back's writes a second is 38186 [38165–38326] against write-through's 36133 [36028–36268], 5.68% better, within 10%. The trigger is within 10%: **not met, write-back stays a named setting**.
3. **Forwarding against fanning out on 1 GbE (fwd):** forwarding wins, its interval disjoint at that size and every larger one, at depth 1 never; at depth 32 from 16 KiB. The trigger is never below a stripe: **not met, the hybrid keeps its threshold**.

## Cells set apart

None: every cell took every write, read back as written, and waited on no ring.

