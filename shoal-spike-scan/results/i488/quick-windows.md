# I488's quick round at the wake-read figure alone (`8018a9cb`), its rows capture in twelve windows

Written by `costs.py --windows 12 ../shoal-benchmarks/shoal-spike-scan/results/i488/quick/captures` (2026-12-21, one
`QUICK=1` round of `m27-exit-lab.sh`, 04:50 to 05:19 UTC). *wakes* are the reads each device's pace took for ones that
may be waking it, *reads* the scan's archive reads (`scan.reads`), each a second over its window.

```text
== ../shoal-benchmarks/shoal-spike-scan/results/i488/quick/captures
  m27-r1-rows.json
    titan
      from     0 s: cost   192 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from    98 s: cost   192 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from   196 s: cost    81 ns, wakes   70.2/s, taught -/s, reads   81.7/s, busy  12.7 ms/s
      from   294 s: cost    23 ns, wakes   21.9/s, taught -/s, reads  203.6/s, busy  23.0 ms/s
      from   392 s: cost    27 ns, wakes    2.7/s, taught -/s, reads  222.2/s, busy  28.4 ms/s
      from   490 s: cost    25 ns, wakes    2.2/s, taught -/s, reads  281.2/s, busy  30.9 ms/s
      from   589 s: cost    26 ns, wakes    0.4/s, taught -/s, reads   33.3/s, busy   4.6 ms/s
      from   687 s: cost    26 ns, wakes    0.4/s, taught -/s, reads   43.1/s, busy   4.7 ms/s
      from   785 s: cost    25 ns, wakes    0.8/s, taught -/s, reads   49.5/s, busy   5.4 ms/s
      from   883 s: cost    31 ns, wakes    0.7/s, taught -/s, reads   57.1/s, busy   8.3 ms/s
      from   981 s: cost    27 ns, wakes    1.2/s, taught -/s, reads   93.0/s, busy  10.8 ms/s
      from  1079 s: cost    25 ns, wakes    1.0/s, taught -/s, reads   98.8/s, busy  10.8 ms/s
    hyperion
      from     0 s: cost   146 ns, wakes   92.9/s, taught -/s, reads   96.2/s, busy  12.9 ms/s
      from    98 s: cost    65 ns, wakes  134.1/s, taught -/s, reads  147.2/s, busy  19.9 ms/s
      from   196 s: cost    21 ns, wakes    8.3/s, taught -/s, reads  245.0/s, busy  29.0 ms/s
      from   294 s: cost    42 ns, wakes    3.3/s, taught -/s, reads  393.5/s, busy  50.4 ms/s
      from   392 s: cost    40 ns, wakes    2.8/s, taught -/s, reads  397.5/s, busy  51.9 ms/s
      from   490 s: cost    25 ns, wakes   34.6/s, taught -/s, reads  319.9/s, busy  39.4 ms/s
      from   589 s: cost   119 ns, wakes   71.1/s, taught -/s, reads  350.6/s, busy  49.7 ms/s
      from   687 s: cost   116 ns, wakes  125.1/s, taught -/s, reads  135.7/s, busy  21.2 ms/s
      from   785 s: cost   118 ns, wakes  132.8/s, taught -/s, reads  139.1/s, busy  18.8 ms/s
      from   883 s: cost   157 ns, wakes  116.0/s, taught -/s, reads  125.4/s, busy  25.1 ms/s
      from   981 s: cost   167 ns, wakes   91.8/s, taught -/s, reads   93.9/s, busy  16.1 ms/s
      from  1079 s: cost   158 ns, wakes   92.5/s, taught -/s, reads   93.6/s, busy  16.4 ms/s
    europa
      from     0 s: cost     1 ns, wakes    0.8/s, taught -/s, reads   96.2/s, busy   0.6 ms/s
      from    98 s: cost     1 ns, wakes    1.3/s, taught -/s, reads  143.7/s, busy   0.8 ms/s
      from   196 s: cost     1 ns, wakes    1.8/s, taught -/s, reads  149.7/s, busy   0.9 ms/s
      from   294 s: cost     1 ns, wakes    2.5/s, taught -/s, reads  194.1/s, busy   1.1 ms/s
      from   392 s: cost     1 ns, wakes    2.8/s, taught -/s, reads  209.1/s, busy   1.3 ms/s
      from   490 s: cost     1 ns, wakes    2.4/s, taught -/s, reads  204.7/s, busy   1.2 ms/s
      from   589 s: cost     1 ns, wakes    1.3/s, taught -/s, reads   88.9/s, busy   0.5 ms/s
      from   687 s: cost     1 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from   785 s: cost     1 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from   883 s: cost     1 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from   981 s: cost     1 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
      from  1079 s: cost     1 ns, wakes    0.0/s, taught -/s, reads    0.0/s, busy   0.0 ms/s
```
