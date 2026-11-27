### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 2903 | 2.775 | 18.35 | 49.6 | 0.5474 | 0.2231 | 0.2294 | 0.1332 | 0 | 15.67 | 15.88 | 2900 | 3.079 | 18.7 | 6.562e+04 | 64.63 | 0.4879 | 0.2534 | 0.2587 | 0.131 | 0 | 23.15 | 89.01 | 8.734 | 0 | 1.574 | 5 | 4.958 | 4 | 9.785 | 10.71 |
| 2 | C | 2896 | 3.477 | 6.835 | 36.2 | 0.4836 | 0.2551 | 0.2613 | 0.105 | 0 | 2.349 | 3.585 | 2900 | 2.517 | 3.615 | 9.196e+04 | 90.58 | 0.4511 | 0.2713 | 0.2776 | 0.1062 | 0 | 22.67 | 65.5 | 7.021 | 2.7 | 1.26 | 5 | 11.16 | 9 | 9.744 | 10.67 |
| 3 | B | 2903 | 2.779 | 18.16 | 49 | 0.5365 | 0.2327 | 0.2307 | 0.115 | 0 | 14.66 | 15.3 | 2900 | 2.877 | 17.87 | 6.517e+04 | 64.2 | 0.4741 | 0.2635 | 0.2624 | 0.1265 | 0 | 23.07 | 93.13 | 4.712 | 0 | 1.002 | 3 | 7.832 | 6 | 11.86 | 12.8 |
| 4 | B | 2903 | 2.687 | 18.19 | 49.4 | 0.5338 | 0.2368 | 0.2295 | 0.1589 | 0 | 15.34 | 15.65 | 2900 | 2.759 | 17.76 | 6.602e+04 | 65.02 | 0.4882 | 0.2569 | 0.2549 | 0.1705 | 0 | 23.04 | 91.56 | 11.04 | 1.578 | 1.666 | 5 | 5.161 | 4 | 10.71 | 11.63 |
| 5 | C | 2896 | 3.077 | 5.791 | 35.2 | 0.5023 | 0.2502 | 0.2475 | 0.1032 | 0 | 2.504 | 3.305 | 2900 | 2.395 | 3.407 | 9.287e+04 | 91.47 | 0.4613 | 0.2656 | 0.2731 | 0.09458 | 0 | 22.5 | 64.38 | 5.359 | 1.608 | 0.5676 | 2 | 8.973 | 6 | 10.77 | 11.67 |
| 6 | A | 2903 | 2.799 | 18.57 | 49.9 | 0.538 | 0.2318 | 0.2302 | 0.1067 | 0 | 14.46 | 15.06 | 2900 | 2.923 | 18.06 | 6.51e+04 | 64.12 | 0.4768 | 0.2626 | 0.2606 | 0.1158 | 0 | 23.23 | 89.61 | 11.78 | 4.713 | 1.19 | 4 | 4.63 | 4 | 11.89 | 12.78 |
| 7 | A | 2898 | 3.311 | 24.06 | 80.2 | 0.5597 | 0.2038 | 0.2365 | 0.1494 | 0 | 18.22 | 19.18 | 2900 | 4.007 | 21.97 | 6.621e+04 | 65.22 | 0.4976 | 0.2482 | 0.2542 | 0.1547 | 0 | 22.95 | 87.64 | 7.299 | 0 | 0.9328 | 3 | 7.462 | 6 | 13.37 | 14.3 |
| 8 | C | 2896 | 2.885 | 4.627 | 35.8 | 0.4858 | 0.2566 | 0.2576 | 0.1348 | 0 | 3.195 | 4.235 | 2900 | 2.371 | 3.321 | 9.261e+04 | 91.22 | 0.461 | 0.2664 | 0.2726 | 0.1164 | 0 | 22.51 | 64.56 | 8.599 | 2.687 | 1.311 | 5 | 5.431 | 4 | 10.66 | 11.49 |
| 9 | B | 2897 | 3.549 | 24.45 | 82.1 | 0.5622 | 0.1994 | 0.2384 | 0.1296 | 0 | 19.52 | 20.5 | 2900 | 4.339 | 22.98 | 6.548e+04 | 64.5 | 0.4672 | 0.2674 | 0.2654 | 0.1129 | 0 | 23.19 | 91.54 | 7.75 | 0 | 1.557 | 5 | 5.266 | 4 | 10.81 | 11.71 |
| 10 | B | 2899 | 3.375 | 23.76 | 85.8 | 0.5684 | 0.1976 | 0.234 | 0.1513 | 0 | 19.66 | 20.12 | 2900 | 4.559 | 23.68 | 6.36e+04 | 62.65 | 0.4619 | 0.271 | 0.2671 | 0.1265 | 0 | 23.22 | 94.3 | 4.674 | 0.7791 | 0.6226 | 2 | 10.41 | 8 | 9.488 | 10.38 |
| 11 | C | 2896 | 3.305 | 4.879 | 36.5 | 0.478 | 0.263 | 0.259 | 0.109 | 0 | 2.612 | 3.499 | 2900 | 2.349 | 3.223 | 9.295e+04 | 91.55 | 0.4508 | 0.2747 | 0.2745 | 0.0949 | 0 | 22.85 | 63.95 | 3.687 | 1.58 | 1.434 | 6 | 2.444 | 2 | 11.51 | 12.38 |
| 12 | A | 2898 | 3.489 | 23.9 | 86.5 | 0.5698 | 0.1974 | 0.2328 | 0.1671 | 0 | 20.16 | 20.38 | 2900 | 4.327 | 22.86 | 6.426e+04 | 63.29 | 0.4731 | 0.2678 | 0.2591 | 0.1421 | 0 | 23.25 | 90.5 | 5.507 | 0 | 0.608 | 2 | 1.295 | 1 | 13.32 | 14.23 |

### Side B against side C

| Figure | B, median [range] | C, median [range] | C/B | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 2901 [2897, 2903] | 2896 [2896, 2896] | 0.998 | yes |
| cell read p99 ms | 3.077 [2.687, 3.549] | 3.191 [2.885, 3.477] | 1.037 | no |
| cell insert p99 ms | 20.98 [18.16, 24.45] | 5.335 [4.627, 6.835] | 0.254 | yes |
| whole scan beside the cell s | 65.75 [49, 85.8] | 36 [35.2, 36.5] | 0.548 | yes |
| europa share of pages, beside the cell | 0.5493 [0.5338, 0.5684] | 0.4847 [0.478, 0.5023] | 0.882 | yes |
| hyperion share of pages, beside the cell | 0.2161 [0.1976, 0.2368] | 0.2558 [0.2502, 0.263] | 1.184 | yes |
| titan share of pages, beside the cell | 0.2324 [0.2295, 0.2384] | 0.2583 [0.2475, 0.2613] | 1.112 | yes |
| pages a leader's copy answered, beside the cell | 0.1405 [0.115, 0.1589] | 0.107 [0.1032, 0.1348] | 0.762 | no |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 17.43 [14.66, 19.66] | 2.558 [2.349, 3.195] | 0.147 | yes |
| paced insert p99 ms, median second during | 17.88 [15.3, 20.5] | 3.542 [3.305, 4.235] | 0.198 | yes |
| cell alone inserts/s | 2900 [2900, 2900] | 2900 [2900, 2900] | 1.000 | yes |
| cell alone read p99 ms | 3.608 [2.759, 4.559] | 2.383 [2.349, 2.517] | 0.660 | yes |
| cell alone insert p99 ms | 20.42 [17.76, 23.68] | 3.364 [3.223, 3.615] | 0.165 | yes |
| Big alone partitions/s | 6.533e+04 [6.36e+04, 6.602e+04] | 9.274e+04 [9.196e+04, 9.295e+04] | 1.420 | yes |
| Big alone MiB/s | 64.35 [62.65, 65.02] | 91.34 [90.58, 91.55] | 1.420 | yes |
| europa share of pages, Big alone | 0.4706 [0.4619, 0.4882] | 0.456 [0.4508, 0.4613] | 0.969 | yes |
| hyperion share of pages, Big alone | 0.2654 [0.2569, 0.271] | 0.2688 [0.2656, 0.2747] | 1.013 | no |
| titan share of pages, Big alone | 0.2639 [0.2549, 0.2671] | 0.2738 [0.2726, 0.2776] | 1.037 | yes |
| pages a leader's copy answered, Big alone | 0.1265 [0.1129, 0.1705] | 0.1005 [0.09458, 0.1164] | 0.795 | no |
| tablets taken from another lane, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 partitions a device read, Big alone | 23.13 [23.04, 23.22] | 22.59 [22.5, 22.85] | 0.976 | yes |
| node cpu ms a 1,000 partitions, Big alone | 92.35 [91.54, 94.3] | 64.47 [63.95, 65.5] | 0.698 | yes |
| Zen1 long captures a 10,000 | 6.231 [4.674, 11.04] | 6.19 [3.687, 8.599] | 0.993 | no |
| Zen1 view-held captures a 10,000 | 0.3895 [0, 1.578] | 2.147 [1.58, 2.7] | 5.513 | yes |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 1.279 [0.6226, 1.666] | 1.286 [0.5676, 1.434] | 1.005 | no |
| steps past 100 us by the wall alone, Big alone | 4 [2, 5] | 5 [2, 6] | 1.250 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 6.549 [5.161, 10.41] | 7.202 [2.444, 11.16] | 1.100 | no |
| steps past 100 us by the wall alone, cell beside Big | 5 [4, 8] | 5 [2, 9] | 1.000 | no |
| restart returned s | 10.76 [9.488, 11.86] | 10.71 [9.744, 11.51] | 0.996 | no |
| restart to every member up s | 11.67 [10.38, 12.8] | 11.58 [10.67, 12.38] | 0.992 | no |
