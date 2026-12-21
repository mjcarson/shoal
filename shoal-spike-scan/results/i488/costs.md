# I488: each device's learned cost a byte through M27's side cluster's reads beside the cell

Written by `costs.py` (2026-12-21) over three runs of `m27-exit-lab.sh`, four rounds each: M27's exit again (before
Resolved #467's wake rule, `e7a35dc1`), I487's side cluster at `8919b4d0` (the engine of item 488's before), and
I488's at the fix (`28aff692`). *read a second* is the ordered read's rows (or entries) a second during the cell; each
member's cost is in nanoseconds a byte at twelve points from the read's request to the capture's end; *wakes* and
*taught* are the reads its pace took for wakes and those whose wake answered awake, a second (`-` before the figures
existed).

## The read of whole rows beside the cell

```text
== ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures
  m27-r1-rows.json: read a second 1060
    over 1201 s of figures from the read's request
    titan     cost ns [156, 22, 71, 26, 34, 23, 30, 23, 26, 27, 38, 30]
              busy 47.9 ms/s, idle 1643 KB/s, trickled 25 KB/s, takes waited 710 s, wakes -/s, taught -/s
    hyperion  cost ns [219, 28, 27, 27, 26, 27, 26, 30, 35, 24, 36, 29]
              busy 28.2 ms/s, idle 961 KB/s, trickled 3 KB/s, takes waited 420 s, wakes -/s, taught -/s
    europa    cost ns [7, 7, 1, 1, 2, 1, 1, 1, 1, 1, 1, 2]
              busy 2.5 ms/s, idle 1780 KB/s, trickled 0 KB/s, takes waited 15 s, wakes -/s, taught -/s
  m27-r2-rows.json: read a second 733
    over 1201 s of figures from the read's request
    titan     cost ns [262, 65, 29, 34, 27, 35, 28, 50, 27, 26, 24, 34]
              busy 48.9 ms/s, idle 1537 KB/s, trickled 20 KB/s, takes waited 734 s, wakes -/s, taught -/s
    hyperion  cost ns [221, 26, 26, 34, 40, 27, 24, 43, 23, 25, 32, 22]
              busy 28.1 ms/s, idle 954 KB/s, trickled 4 KB/s, takes waited 415 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1]
              busy 0.8 ms/s, idle 537 KB/s, trickled 0 KB/s, takes waited 1 s, wakes -/s, taught -/s
  m27-r3-rows.json: read a second 923
    over 1200 s of figures from the read's request
    titan     cost ns [265, 38, 34, 24, 25, 25, 29, 42, 47, 23, 26, 28]
              busy 34.1 ms/s, idle 1119 KB/s, trickled 17 KB/s, takes waited 503 s, wakes -/s, taught -/s
    hyperion  cost ns [147, 22, 39, 28, 27, 36, 102, 43, 26, 26, 24, 36]
              busy 43.1 ms/s, idle 1370 KB/s, trickled 5 KB/s, takes waited 628 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
              busy 1.9 ms/s, idle 1354 KB/s, trickled 0 KB/s, takes waited 9 s, wakes -/s, taught -/s
  m27-r4-rows.json: read a second 860
    over 1201 s of figures from the read's request
    titan     cost ns [174, 29, 27, 28, 31, 69, 26, 31, 32, 28, 26, 34]
              busy 49.6 ms/s, idle 1639 KB/s, trickled 20 KB/s, takes waited 741 s, wakes -/s, taught -/s
    hyperion  cost ns [174, 32, 24, 26, 23, 29, 29, 40, 25, 25, 26, 25]
              busy 27.4 ms/s, idle 1006 KB/s, trickled 4 KB/s, takes waited 404 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 1, 2, 1, 2, 1, 1, 1, 1]
              busy 1.3 ms/s, idle 907 KB/s, trickled 0 KB/s, takes waited 3 s, wakes -/s, taught -/s
== ../shoal-benchmarks/shoal-spike-scan/results/i487/side4/captures
  m27-r1-rows.json: read a second 248
    over 1201 s of figures from the read's request
    titan     cost ns [265, 226, 221, 216, 184, 180, 163, 202, 179, 181, 173, 163]
              busy 23.0 ms/s, idle 344 KB/s, trickled 2 KB/s, takes waited 1040 s, wakes -/s, taught -/s
    hyperion  cost ns [84, 10, 12, 23, 23, 22, 25, 25, 24, 24, 24, 24]
              busy 9.4 ms/s, idle 430 KB/s, trickled 0 KB/s, takes waited 150 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1]
              busy 0.4 ms/s, idle 259 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r2-rows.json: read a second 336
    over 1201 s of figures from the read's request
    titan     cost ns [211, 202, 162, 144, 107, 105, 131, 111, 136, 114, 119, 127]
              busy 15.2 ms/s, idle 410 KB/s, trickled 4 KB/s, takes waited 800 s, wakes -/s, taught -/s
    hyperion  cost ns [196, 165, 144, 109, 24, 29, 31, 31, 40, 29, 30, 40]
              busy 17.1 ms/s, idle 575 KB/s, trickled 2 KB/s, takes waited 385 s, wakes -/s, taught -/s
    europa    cost ns [7, 7, 7, 7, 7, 1, 1, 1, 1, 1, 1, 1]
              busy 0.6 ms/s, idle 409 KB/s, trickled 0 KB/s, takes waited 2 s, wakes -/s, taught -/s
  m27-r3-rows.json: read a second 116
    over 1200 s of figures from the read's request
    titan     cost ns [162, 166, 151, 123, 87, 87, 87, 87, 87, 87, 87, 91]
              busy 4.4 ms/s, idle 120 KB/s, trickled 1 KB/s, takes waited 240 s, wakes -/s, taught -/s
    hyperion  cost ns [320, 288, 257, 257, 201, 212, 186, 171, 178, 170, 162, 209]
              busy 21.0 ms/s, idle 307 KB/s, trickled 1 KB/s, takes waited 962 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
              busy 0.1 ms/s, idle 57 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r4-rows.json: read a second 272
    over 1201 s of figures from the read's request
    titan     cost ns [219, 200, 172, 117, 117, 114, 104, 101, 114, 118, 107, 107]
              busy 8.1 ms/s, idle 224 KB/s, trickled 2 KB/s, takes waited 431 s, wakes -/s, taught -/s
    hyperion  cost ns [198, 220, 162, 147, 111, 116, 130, 164, 167, 162, 149, 119]
              busy 16.4 ms/s, idle 338 KB/s, trickled 2 KB/s, takes waited 756 s, wakes -/s, taught -/s
    europa    cost ns [7, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1]
              busy 0.8 ms/s, idle 566 KB/s, trickled 0 KB/s, takes waited 8 s, wakes -/s, taught -/s
== ../shoal-benchmarks/shoal-spike-scan/results/i488/side4/captures
  m27-r1-rows.json: read a second 672
    over 1201 s of figures from the read's request
    titan     cost ns [176, 24, 29, 28, 38, 31, 38, 28, 42, 39, 25, 37]
              busy 29.9 ms/s, idle 912 KB/s, trickled 14 KB/s, takes waited 443 s, wakes 8.6/s, taught 3.6/s
    hyperion  cost ns [260, 27, 27, 24, 23, 24, 27, 26, 42, 84, 107, 36]
              busy 43.8 ms/s, idle 1296 KB/s, trickled 6 KB/s, takes waited 703 s, wakes 33.5/s, taught 17.1/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
              busy 0.8 ms/s, idle 588 KB/s, trickled 0 KB/s, takes waited 1 s, wakes 1.3/s, taught 0.0/s
  m27-r2-rows.json: read a second 807
    over 1201 s of figures from the read's request
    titan     cost ns [244, 23, 27, 36, 47, 26, 40, 27, 27, 33, 24, 41]
              busy 39.5 ms/s, idle 1205 KB/s, trickled 17 KB/s, takes waited 595 s, wakes 11.7/s, taught 5.7/s
    hyperion  cost ns [278, 23, 31, 23, 26, 25, 23, 23, 24, 33, 28, 24]
              busy 36.4 ms/s, idle 1302 KB/s, trickled 4 KB/s, takes waited 550 s, wakes 5.3/s, taught 2.1/s
    europa    cost ns [7, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1]
              busy 1.1 ms/s, idle 828 KB/s, trickled 0 KB/s, takes waited 2 s, wakes 1.7/s, taught 0.0/s
  m27-r3-rows.json: read a second 807
    over 1201 s of figures from the read's request
    titan     cost ns [272, 27, 33, 25, 26, 34, 27, 29, 28, 39, 26, 42]
              busy 45.6 ms/s, idle 1435 KB/s, trickled 18 KB/s, takes waited 687 s, wakes 11.3/s, taught 5.0/s
    hyperion  cost ns [151, 24, 29, 24, 23, 23, 23, 26, 26, 34, 29, 24]
              busy 31.2 ms/s, idle 1116 KB/s, trickled 4 KB/s, takes waited 458 s, wakes 7.3/s, taught 2.6/s
    europa    cost ns [8, 8, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1]
              busy 1.1 ms/s, idle 781 KB/s, trickled 0 KB/s, takes waited 3 s, wakes 1.6/s, taught 0.0/s
  m27-r4-rows.json: read a second 841
    over 1201 s of figures from the read's request
    titan     cost ns [300, 35, 31, 23, 29, 32, 31, 12, 33, 30, 37, 12]
              busy 39.2 ms/s, idle 1394 KB/s, trickled 12 KB/s, takes waited 593 s, wakes 9.0/s, taught 3.7/s
    hyperion  cost ns [202, 25, 31, 24, 27, 26, 24, 12, 26, 32, 26, 13]
              busy 36.9 ms/s, idle 1461 KB/s, trickled 4 KB/s, takes waited 553 s, wakes 6.9/s, taught 2.6/s
    europa    cost ns [7, 7, 7, 1, 1, 1, 1, 1, 1, 1, 1, 1]
              busy 0.8 ms/s, idle 625 KB/s, trickled 0 KB/s, takes waited 3 s, wakes 1.1/s, taught 0.0/s
```

## The read of entries beside the cell

Its reads are its index's map reads, so its wakes are few (1 to 3 a second at the fix) and its cost stays its own.

```text
== ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures
  m27-r1-entries.json: read a second 18641
    over 232 s of figures from the read's request
    titan     cost ns [137, 147, 153, 172, 166, 150, 161, 200, 170, 170, 171, 156]
              busy 48.0 ms/s, idle 274 KB/s, trickled 21 KB/s, takes waited 104 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 250, 306, 252, 229, 220, 223, 230, 231, 192, 195, 219]
              busy 46.4 ms/s, idle 191 KB/s, trickled 14 KB/s, takes waited 106 s, wakes -/s, taught -/s
    europa    cost ns [7, 7, 7, 8, 7, 7, 7, 7, 7, 7, 7, 7]
              busy 1.6 ms/s, idle 217 KB/s, trickled 1 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r2-entries.json: read a second 16448
    over 262 s of figures from the read's request
    titan     cost ns [133, 209, 279, 203, 233, 210, 194, 209, 215, 223, 224, 262]
              busy 51.1 ms/s, idle 201 KB/s, trickled 20 KB/s, takes waited 119 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 192, 190, 212, 201, 217, 223, 204, 194, 217, 202, 221]
              busy 52.1 ms/s, idle 238 KB/s, trickled 13 KB/s, takes waited 120 s, wakes -/s, taught -/s
    europa    cost ns [0, 8, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7]
              busy 1.2 ms/s, idle 166 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r3-entries.json: read a second 18725
    over 230 s of figures from the read's request
    titan     cost ns [135, 214, 174, 202, 267, 219, 196, 196, 238, 223, 325, 265]
              busy 60.2 ms/s, idle 242 KB/s, trickled 26 KB/s, takes waited 133 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 142, 159, 173, 170, 146, 161, 155, 154, 153, 151, 147]
              busy 39.1 ms/s, idle 236 KB/s, trickled 12 KB/s, takes waited 73 s, wakes -/s, taught -/s
    europa    cost ns [7, 7, 7, 7, 8, 7, 7, 7, 7, 7, 7, 7]
              busy 1.5 ms/s, idle 203 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r4-entries.json: read a second 17924
    over 240 s of figures from the read's request
    titan     cost ns [158, 218, 210, 259, 244, 228, 222, 223, 188, 182, 208, 174]
              busy 57.8 ms/s, idle 247 KB/s, trickled 25 KB/s, takes waited 140 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 169, 148, 151, 170, 163, 166, 152, 162, 149, 177, 174]
              busy 42.7 ms/s, idle 254 KB/s, trickled 12 KB/s, takes waited 79 s, wakes -/s, taught -/s
    europa    cost ns [0, 7, 7, 8, 7, 7, 8, 7, 7, 7, 7, 7]
              busy 1.2 ms/s, idle 161 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
== ../shoal-benchmarks/shoal-spike-scan/results/i487/side4/captures
  m27-r1-entries.json: read a second 18001
    over 240 s of figures from the read's request
    hyperion  cost ns [62, 88, 84, 82, 84, 75, 70, 73, 84, 78, 81, 84]
              busy 20.9 ms/s, idle 253 KB/s, trickled 5 KB/s, takes waited 22 s, wakes -/s, taught -/s
    europa    cost ns [0, 7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 7]
              busy 1.3 ms/s, idle 173 KB/s, trickled 1 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r2-entries.json: read a second 15142
    over 284 s of figures from the read's request
    titan     cost ns [126, 239, 246, 254, 266, 281, 296, 291, 238, 241, 253, 211]
              busy 49.8 ms/s, idle 180 KB/s, trickled 17 KB/s, takes waited 147 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 109, 199, 206, 192, 189, 195, 187, 209, 191, 198, 196]
              busy 44.3 ms/s, idle 215 KB/s, trickled 11 KB/s, takes waited 117 s, wakes -/s, taught -/s
    europa    cost ns [7, 7, 7, 6, 6, 7, 7, 6, 6, 6, 6, 7]
              busy 1.1 ms/s, idle 158 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r3-entries.json: read a second 12193
    over 351 s of figures from the read's request
    titan     cost ns [0, 155, 154, 195, 170, 195, 184, 163, 170, 160, 163, 162]
              busy 31.0 ms/s, idle 165 KB/s, trickled 12 KB/s, takes waited 62 s, wakes -/s, taught -/s
    hyperion  cost ns [299, 309, 311, 313, 296, 269, 319, 322, 321, 296, 324, 320]
              busy 66.8 ms/s, idle 200 KB/s, trickled 16 KB/s, takes waited 268 s, wakes -/s, taught -/s
    europa    cost ns [0, 6, 6, 6, 6, 6, 6, 7, 6, 6, 6, 7]
              busy 0.6 ms/s, idle 85 KB/s, trickled 0 KB/s, takes waited 0 s, wakes -/s, taught -/s
  m27-r4-entries.json: read a second 18236
    over 236 s of figures from the read's request
    titan     cost ns [108, 115, 196, 186, 183, 189, 187, 177, 161, 211, 219, 219]
              busy 38.6 ms/s, idle 191 KB/s, trickled 15 KB/s, takes waited 59 s, wakes -/s, taught -/s
    hyperion  cost ns [0, 221, 260, 240, 215, 206, 215, 227, 215, 193, 180, 198]
              busy 60.5 ms/s, idle 262 KB/s, trickled 16 KB/s, takes waited 157 s, wakes -/s, taught -/s
    europa    cost ns [6, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7]
              busy 1.4 ms/s, idle 207 KB/s, trickled 1 KB/s, takes waited 0 s, wakes -/s, taught -/s
== ../shoal-benchmarks/shoal-spike-scan/results/i488/side4/captures
  m27-r1-entries.json: read a second 15948
    over 270 s of figures from the read's request
    titan     cost ns [113, 209, 193, 179, 204, 178, 198, 176, 170, 185, 202, 176]
              busy 39.1 ms/s, idle 191 KB/s, trickled 14 KB/s, takes waited 73 s, wakes 2.0/s, taught 1.4/s
    hyperion  cost ns [0, 185, 209, 212, 223, 223, 288, 246, 243, 253, 282, 260]
              busy 62.6 ms/s, idle 242 KB/s, trickled 16 KB/s, takes waited 174 s, wakes 1.2/s, taught 0.8/s
    europa    cost ns [6, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7]
              busy 1.1 ms/s, idle 152 KB/s, trickled 1 KB/s, takes waited 0 s, wakes 2.9/s, taught 2.6/s
  m27-r2-entries.json: read a second 14266
    over 300 s of figures from the read's request
    hyperion  cost ns [0, 202, 281, 255, 235, 274, 291, 259, 228, 241, 255, 278]
              busy 62.7 ms/s, idle 226 KB/s, trickled 16 KB/s, takes waited 185 s, wakes 1.7/s, taught 1.3/s
    europa    cost ns [0, 7, 6, 6, 6, 7, 7, 7, 7, 7, 7, 7]
              busy 1.0 ms/s, idle 143 KB/s, trickled 1 KB/s, takes waited 0 s, wakes 2.6/s, taught 2.3/s
  m27-r3-entries.json: read a second 14315
    over 300 s of figures from the read's request
    titan     cost ns [0, 253, 289, 275, 258, 270, 283, 304, 274, 283, 299, 272]
              busy 63.1 ms/s, idle 208 KB/s, trickled 22 KB/s, takes waited 197 s, wakes 1.3/s, taught 1.0/s
    hyperion  cost ns [121, 178, 166, 164, 218, 205, 214, 211, 188, 190, 157, 151]
              busy 38.5 ms/s, idle 187 KB/s, trickled 10 KB/s, takes waited 81 s, wakes 2.3/s, taught 1.6/s
    europa    cost ns [7, 7, 7, 7, 7, 6, 6, 7, 7, 7, 8, 8]
              busy 0.9 ms/s, idle 126 KB/s, trickled 0 KB/s, takes waited 0 s, wakes 2.2/s, taught 2.0/s
  m27-r4-entries.json: read a second 13707
    over 312 s of figures from the read's request
    titan     cost ns [0, 216, 275, 270, 310, 303, 258, 291, 241, 306, 277, 300]
              busy 59.3 ms/s, idle 191 KB/s, trickled 21 KB/s, takes waited 186 s, wakes 1.3/s, taught 0.9/s
    hyperion  cost ns [108, 202, 211, 190, 172, 162, 155, 171, 183, 211, 207, 202]
              busy 43.0 ms/s, idle 214 KB/s, trickled 10 KB/s, takes waited 106 s, wakes 2.1/s, taught 1.5/s
    europa    cost ns [0, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7]
              busy 0.7 ms/s, idle 101 KB/s, trickled 0 KB/s, takes waited 0 s, wakes 2.1/s, taught 1.8/s
```

## The fix's four rounds of whole rows, in twelve windows

`costs.py --windows 12`:

```text
== ../shoal-benchmarks/shoal-spike-scan/results/i488/side4/captures
  m27-r1-rows.json
    titan
      from     0 s: cost    26 ns, wakes   22.8/s, taught   13.1/s, reads  125.9/s, busy  17.1 ms/s
      from   100 s: cost    33 ns, wakes    7.0/s, taught    1.5/s, reads  363.8/s, busy  47.3 ms/s
      from   200 s: cost    34 ns, wakes    2.8/s, taught    0.2/s, reads  312.1/s, busy  38.9 ms/s
      from   300 s: cost    34 ns, wakes   11.1/s, taught    5.1/s, reads  275.2/s, busy  41.6 ms/s
      from   400 s: cost    32 ns, wakes    2.9/s, taught    0.2/s, reads  229.9/s, busy  35.5 ms/s
      from   500 s: cost    27 ns, wakes    1.6/s, taught    0.0/s, reads   80.2/s, busy  11.7 ms/s
      from   601 s: cost    40 ns, wakes   26.6/s, taught   12.7/s, reads  197.9/s, busy  36.5 ms/s
      from   701 s: cost    41 ns, wakes   17.1/s, taught    8.5/s, reads  287.4/s, busy  44.4 ms/s
      from   801 s: cost    33 ns, wakes    5.5/s, taught    1.0/s, reads  293.0/s, busy  40.3 ms/s
      from   901 s: cost    31 ns, wakes    3.7/s, taught    0.5/s, reads  177.9/s, busy  25.5 ms/s
      from  1001 s: cost    31 ns, wakes    0.8/s, taught    0.0/s, reads   72.6/s, busy   8.2 ms/s
      from  1101 s: cost    37 ns, wakes    1.6/s, taught    0.5/s, reads   85.9/s, busy  12.2 ms/s
    hyperion
      from     0 s: cost    27 ns, wakes   33.7/s, taught   19.9/s, reads  250.2/s, busy  39.4 ms/s
      from   100 s: cost    33 ns, wakes    7.0/s, taught    1.8/s, reads  239.2/s, busy  33.4 ms/s
      from   200 s: cost    27 ns, wakes    2.5/s, taught    0.0/s, reads  344.6/s, busy  40.5 ms/s
      from   300 s: cost    30 ns, wakes    3.0/s, taught    0.2/s, reads  320.9/s, busy  38.1 ms/s
      from   400 s: cost    33 ns, wakes   20.0/s, taught    6.4/s, reads  302.5/s, busy  41.5 ms/s
      from   500 s: cost    27 ns, wakes    7.4/s, taught    2.1/s, reads  531.0/s, busy  64.2 ms/s
      from   601 s: cost    32 ns, wakes    4.7/s, taught    0.3/s, reads  348.5/s, busy  41.9 ms/s
      from   701 s: cost    34 ns, wakes    4.1/s, taught    1.3/s, reads  283.2/s, busy  33.6 ms/s
      from   801 s: cost    34 ns, wakes    2.8/s, taught    0.2/s, reads  296.1/s, busy  38.7 ms/s
      from   901 s: cost    74 ns, wakes   75.4/s, taught   39.4/s, reads  212.9/s, busy  46.9 ms/s
      from  1001 s: cost    89 ns, wakes  134.7/s, taught   75.4/s, reads  137.0/s, busy  55.2 ms/s
      from  1101 s: cost    36 ns, wakes  106.3/s, taught   58.2/s, reads  180.0/s, busy  52.1 ms/s
    europa
      from     0 s: cost     1 ns, wakes    1.6/s, taught    0.0/s, reads  122.3/s, busy   0.7 ms/s
      from   100 s: cost     1 ns, wakes    2.0/s, taught    0.0/s, reads  186.0/s, busy   1.1 ms/s
      from   200 s: cost     1 ns, wakes    0.3/s, taught    0.0/s, reads   37.7/s, busy   0.2 ms/s
      from   300 s: cost     1 ns, wakes    2.5/s, taught    0.0/s, reads  202.1/s, busy   1.2 ms/s
      from   400 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads   70.4/s, busy   0.4 ms/s
      from   500 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads  103.5/s, busy   0.6 ms/s
      from   601 s: cost     1 ns, wakes    3.0/s, taught    0.0/s, reads  359.1/s, busy   2.0 ms/s
      from   701 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   801 s: cost     2 ns, wakes    0.0/s, taught    0.0/s, reads   37.5/s, busy   0.3 ms/s
      from   901 s: cost     1 ns, wakes    2.5/s, taught    0.0/s, reads  319.0/s, busy   1.9 ms/s
      from  1001 s: cost     1 ns, wakes    0.7/s, taught    0.0/s, reads   65.8/s, busy   0.4 ms/s
      from  1101 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads   88.8/s, busy   0.5 ms/s
  m27-r2-rows.json
    titan
      from     0 s: cost    27 ns, wakes   24.4/s, taught   16.9/s, reads  115.4/s, busy  19.0 ms/s
      from   100 s: cost    29 ns, wakes    3.1/s, taught    0.2/s, reads  251.2/s, busy  35.6 ms/s
      from   200 s: cost    29 ns, wakes   18.5/s, taught    7.6/s, reads  323.7/s, busy  45.7 ms/s
      from   300 s: cost    37 ns, wakes    2.3/s, taught    0.3/s, reads  347.3/s, busy  44.5 ms/s
      from   400 s: cost    43 ns, wakes   29.2/s, taught   14.3/s, reads  350.1/s, busy  57.7 ms/s
      from   500 s: cost    34 ns, wakes   13.2/s, taught    5.9/s, reads  185.4/s, busy  29.2 ms/s
      from   601 s: cost    46 ns, wakes   20.9/s, taught   11.1/s, reads  282.8/s, busy  44.4 ms/s
      from   701 s: cost    29 ns, wakes    0.0/s, taught    0.0/s, reads  430.5/s, busy  53.8 ms/s
      from   801 s: cost    27 ns, wakes   11.9/s, taught    5.0/s, reads  153.5/s, busy  22.9 ms/s
      from   901 s: cost    29 ns, wakes    3.1/s, taught    0.7/s, reads   80.3/s, busy  13.2 ms/s
      from  1001 s: cost    30 ns, wakes    5.2/s, taught    1.6/s, reads  326.4/s, busy  43.5 ms/s
      from  1101 s: cost    41 ns, wakes    9.1/s, taught    4.5/s, reads  452.1/s, busy  64.2 ms/s
    hyperion
      from     0 s: cost    27 ns, wakes   30.6/s, taught   18.5/s, reads  233.1/s, busy  35.5 ms/s
      from   100 s: cost    29 ns, wakes    5.9/s, taught    0.8/s, reads  342.8/s, busy  46.3 ms/s
      from   200 s: cost    27 ns, wakes    1.6/s, taught    0.1/s, reads  269.1/s, busy  32.3 ms/s
      from   300 s: cost    25 ns, wakes    2.0/s, taught    0.0/s, reads  304.1/s, busy  34.9 ms/s
      from   400 s: cost    26 ns, wakes    5.0/s, taught    1.3/s, reads  132.8/s, busy  18.1 ms/s
      from   500 s: cost    25 ns, wakes    9.6/s, taught    3.5/s, reads  432.7/s, busy  49.6 ms/s
      from   601 s: cost    23 ns, wakes    1.6/s, taught    0.2/s, reads  285.3/s, busy  32.0 ms/s
      from   701 s: cost    25 ns, wakes    0.3/s, taught    0.2/s, reads  167.8/s, busy  20.8 ms/s
      from   801 s: cost    42 ns, wakes    2.3/s, taught    0.4/s, reads  455.4/s, busy  55.4 ms/s
      from   901 s: cost    32 ns, wakes    0.7/s, taught    0.0/s, reads  531.3/s, busy  63.4 ms/s
      from  1001 s: cost    29 ns, wakes    2.7/s, taught    0.0/s, reads  275.2/s, busy  35.7 ms/s
      from  1101 s: cost    24 ns, wakes    1.0/s, taught    0.0/s, reads  102.6/s, busy  12.4 ms/s
    europa
      from     0 s: cost     1 ns, wakes    1.6/s, taught    0.0/s, reads  122.3/s, busy   0.7 ms/s
      from   100 s: cost     1 ns, wakes    3.0/s, taught    0.0/s, reads  397.8/s, busy   2.4 ms/s
      from   200 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads   98.4/s, busy   0.6 ms/s
      from   300 s: cost     1 ns, wakes    1.2/s, taught    0.0/s, reads  112.9/s, busy   0.7 ms/s
      from   400 s: cost     1 ns, wakes    3.1/s, taught    0.0/s, reads  367.6/s, busy   2.2 ms/s
      from   500 s: cost     1 ns, wakes    1.3/s, taught    0.0/s, reads  127.0/s, busy   0.7 ms/s
      from   601 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   701 s: cost     1 ns, wakes    0.7/s, taught    0.0/s, reads   55.9/s, busy   0.4 ms/s
      from   801 s: cost     2 ns, wakes    3.6/s, taught    0.0/s, reads  408.9/s, busy   2.5 ms/s
      from   901 s: cost     1 ns, wakes    1.8/s, taught    0.0/s, reads  147.9/s, busy   0.8 ms/s
      from  1001 s: cost     2 ns, wakes    0.7/s, taught    0.0/s, reads   56.6/s, busy   0.4 ms/s
      from  1101 s: cost     1 ns, wakes    2.8/s, taught    0.0/s, reads  341.6/s, busy   2.0 ms/s
  m27-r3-rows.json
    titan
      from     0 s: cost    25 ns, wakes   28.2/s, taught   17.6/s, reads  215.4/s, busy  30.3 ms/s
      from   100 s: cost    43 ns, wakes    3.9/s, taught    0.7/s, reads  252.3/s, busy  32.0 ms/s
      from   200 s: cost    38 ns, wakes   11.5/s, taught    2.9/s, reads  249.4/s, busy  35.2 ms/s
      from   300 s: cost    32 ns, wakes    2.8/s, taught    0.4/s, reads  315.2/s, busy  41.0 ms/s
      from   400 s: cost    27 ns, wakes   14.0/s, taught    5.1/s, reads  340.6/s, busy  46.2 ms/s
      from   500 s: cost    33 ns, wakes   13.5/s, taught    6.9/s, reads  366.0/s, busy  52.5 ms/s
      from   601 s: cost    33 ns, wakes   18.9/s, taught   10.1/s, reads  472.4/s, busy  66.0 ms/s
      from   701 s: cost    34 ns, wakes    1.7/s, taught    0.0/s, reads  369.8/s, busy  51.3 ms/s
      from   801 s: cost    29 ns, wakes    9.8/s, taught    2.7/s, reads  216.2/s, busy  31.1 ms/s
      from   901 s: cost    36 ns, wakes    6.0/s, taught    2.4/s, reads  294.7/s, busy  43.2 ms/s
      from  1001 s: cost    25 ns, wakes    8.7/s, taught    2.9/s, reads  396.0/s, busy  54.9 ms/s
      from  1101 s: cost    42 ns, wakes   16.7/s, taught    9.0/s, reads  441.9/s, busy  63.1 ms/s
    hyperion
      from     0 s: cost    25 ns, wakes   22.4/s, taught   12.3/s, reads  216.9/s, busy  27.2 ms/s
      from   100 s: cost    52 ns, wakes   11.4/s, taught    3.6/s, reads  414.2/s, busy  50.0 ms/s
      from   200 s: cost    34 ns, wakes    3.5/s, taught    0.2/s, reads  345.3/s, busy  43.2 ms/s
      from   300 s: cost    26 ns, wakes    3.3/s, taught    0.4/s, reads  329.2/s, busy  38.0 ms/s
      from   400 s: cost    23 ns, wakes   20.4/s, taught    8.1/s, reads  195.2/s, busy  30.5 ms/s
      from   500 s: cost    26 ns, wakes    2.5/s, taught    0.0/s, reads  242.0/s, busy  26.1 ms/s
      from   601 s: cost    23 ns, wakes    1.0/s, taught    0.0/s, reads   84.0/s, busy   8.8 ms/s
      from   701 s: cost    25 ns, wakes    1.8/s, taught    0.0/s, reads  224.2/s, busy  27.0 ms/s
      from   801 s: cost    26 ns, wakes    3.5/s, taught    0.0/s, reads  411.1/s, busy  48.8 ms/s
      from   901 s: cost    33 ns, wakes    3.1/s, taught    0.0/s, reads  293.6/s, busy  36.3 ms/s
      from  1001 s: cost    29 ns, wakes   13.4/s, taught    5.8/s, reads  140.7/s, busy  24.3 ms/s
      from  1101 s: cost    24 ns, wakes    1.7/s, taught    0.2/s, reads  119.6/s, busy  14.3 ms/s
    europa
      from     0 s: cost     8 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   100 s: cost     2 ns, wakes    1.7/s, taught    0.0/s, reads  163.5/s, busy   1.0 ms/s
      from   200 s: cost     1 ns, wakes    2.6/s, taught    0.0/s, reads  200.3/s, busy   1.3 ms/s
      from   300 s: cost     1 ns, wakes    2.5/s, taught    0.0/s, reads  210.9/s, busy   1.2 ms/s
      from   400 s: cost     1 ns, wakes    2.6/s, taught    0.0/s, reads  493.3/s, busy   2.9 ms/s
      from   500 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   601 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads   75.0/s, busy   0.5 ms/s
      from   701 s: cost     1 ns, wakes    2.2/s, taught    0.0/s, reads  199.7/s, busy   1.2 ms/s
      from   801 s: cost     1 ns, wakes    2.0/s, taught    0.0/s, reads  185.9/s, busy   1.1 ms/s
      from   901 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    9.4/s, busy   0.1 ms/s
      from  1001 s: cost     1 ns, wakes    2.5/s, taught    0.0/s, reads  275.5/s, busy   1.7 ms/s
      from  1101 s: cost     1 ns, wakes    2.5/s, taught    0.0/s, reads  300.8/s, busy   1.7 ms/s
  m27-r4-rows.json
    titan
      from     0 s: cost    30 ns, wakes   30.0/s, taught   18.0/s, reads  303.1/s, busy  43.0 ms/s
      from    98 s: cost    25 ns, wakes    4.7/s, taught    1.7/s, reads  273.8/s, busy  35.5 ms/s
      from   196 s: cost    34 ns, wakes   17.3/s, taught    7.9/s, reads  383.1/s, busy  52.0 ms/s
      from   294 s: cost    23 ns, wakes    2.7/s, taught    0.5/s, reads  334.0/s, busy  45.2 ms/s
      from   392 s: cost    29 ns, wakes    8.4/s, taught    3.8/s, reads  359.1/s, busy  50.9 ms/s
      from   490 s: cost    65 ns, wakes    1.8/s, taught    0.3/s, reads   70.9/s, busy  11.5 ms/s
      from   589 s: cost    37 ns, wakes    5.0/s, taught    1.4/s, reads  153.3/s, busy  22.8 ms/s
      from   687 s: cost    15 ns, wakes   14.4/s, taught    5.4/s, reads  458.7/s, busy  36.3 ms/s
      from   788 s: cost    24 ns, wakes    2.9/s, taught    0.0/s, reads  505.9/s, busy  47.1 ms/s
      from   886 s: cost    30 ns, wakes    2.7/s, taught    0.2/s, reads  180.4/s, busy  25.2 ms/s
      from   984 s: cost    33 ns, wakes   15.2/s, taught    5.5/s, reads  307.9/s, busy  44.3 ms/s
      from  1082 s: cost    34 ns, wakes    3.5/s, taught    0.7/s, reads  425.0/s, busy  58.6 ms/s
    hyperion
      from     0 s: cost    25 ns, wakes   21.4/s, taught   12.6/s, reads   97.6/s, busy  12.0 ms/s
      from    98 s: cost    25 ns, wakes    3.8/s, taught    0.2/s, reads  359.2/s, busy  43.2 ms/s
      from   196 s: cost    32 ns, wakes    1.2/s, taught    0.0/s, reads  195.1/s, busy  24.7 ms/s
      from   294 s: cost    25 ns, wakes    2.3/s, taught    0.0/s, reads  291.4/s, busy  32.9 ms/s
      from   392 s: cost    26 ns, wakes    3.7/s, taught    0.9/s, reads  241.9/s, busy  28.2 ms/s
      from   490 s: cost    84 ns, wakes   12.1/s, taught    5.6/s, reads  543.5/s, busy  69.1 ms/s
      from   589 s: cost    40 ns, wakes   12.6/s, taught    5.5/s, reads  458.0/s, busy  52.2 ms/s
      from   687 s: cost    21 ns, wakes    4.8/s, taught    0.2/s, reads  458.2/s, busy  39.7 ms/s
      from   788 s: cost    26 ns, wakes    5.1/s, taught    1.6/s, reads  416.0/s, busy  32.6 ms/s
      from   886 s: cost    32 ns, wakes   12.1/s, taught    4.4/s, reads  419.4/s, busy  53.6 ms/s
      from   984 s: cost    30 ns, wakes    2.7/s, taught    0.2/s, reads  278.2/s, busy  34.1 ms/s
      from  1082 s: cost    30 ns, wakes    2.0/s, taught    0.0/s, reads  160.4/s, busy  20.1 ms/s
    europa
      from     0 s: cost     7 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from    98 s: cost     7 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   196 s: cost     1 ns, wakes    2.2/s, taught    0.0/s, reads  333.7/s, busy   2.0 ms/s
      from   294 s: cost     1 ns, wakes    3.3/s, taught    0.0/s, reads  329.4/s, busy   1.9 ms/s
      from   392 s: cost     1 ns, wakes    1.0/s, taught    0.0/s, reads  122.2/s, busy   0.7 ms/s
      from   490 s: cost     1 ns, wakes    1.7/s, taught    0.0/s, reads  156.2/s, busy   1.0 ms/s
      from   589 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   687 s: cost     2 ns, wakes    2.0/s, taught    0.0/s, reads  307.9/s, busy   2.0 ms/s
      from   788 s: cost     1 ns, wakes    3.7/s, taught    0.0/s, reads  467.0/s, busy   2.8 ms/s
      from   886 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from   984 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
      from  1082 s: cost     1 ns, wakes    0.0/s, taught    0.0/s, reads    0.0/s, busy   0.0 ms/s
```
