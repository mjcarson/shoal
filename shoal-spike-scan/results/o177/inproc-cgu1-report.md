Rounds: A 4, B 4

## The client's cpu a row

| Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| 64 B | rows, default page | 108.8 [107.5, 109.5] | 109.1 [108.3, 110.0] | 1.002 | no |
| 64 B | rows, max page | 104.6 [101.7, 105.9] | 104.0 [101.6, 105.9] | 0.994 | no |
| 64 B | partitions, default page | 186.5 [186.1, 187.1] | 127.6 [126.6, 128.6] | 0.684 | yes |
| 64 B | partitions, max page | 187.1 [184.3, 189.2] | 127.2 [125.4, 130.0] | 0.680 | yes |
| 1000 B | rows, default page | 264.1 [262.1, 269.2] | 252.7 [249.5, 257.3] | 0.957 | yes |
| 1000 B | rows, max page | 293.1 [291.0, 302.1] | 288.6 [286.1, 290.7] | 0.985 | yes |
| 1000 B | partitions, default page | 371.5 [369.3, 375.0] | 279.4 [273.6, 284.6] | 0.752 | yes |
| 1000 B | partitions, max page | 448.5 [435.6, 464.1] | 336.3 [335.7, 338.4] | 0.750 | yes |

## The shard's cpu a row

| Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| 64 B | rows, default page | 1125.0 [1113.5, 1131.6] | 1101.7 [1094.1, 1111.5] | 0.979 | yes |
| 64 B | rows, max page | 1043.6 [1039.6, 1059.6] | 1028.4 [1012.7, 1031.2] | 0.985 | yes |
| 64 B | partitions, default page | 1203.2 [1201.2, 1214.5] | 1189.1 [1180.0, 1203.1] | 0.988 | no |
| 64 B | partitions, max page | 1125.0 [1115.7, 1143.9] | 1103.8 [1088.2, 1118.2] | 0.981 | no |
| 1000 B | rows, default page | 1583.8 [1569.1, 1592.6] | 1543.4 [1528.2, 1553.4] | 0.974 | yes |
| 1000 B | rows, max page | 1520.8 [1514.4, 1538.3] | 1478.0 [1474.5, 1484.9] | 0.972 | yes |
| 1000 B | partitions, default page | 1585.0 [1570.5, 1591.3] | 1552.9 [1538.1, 1563.6] | 0.980 | yes |
| 1000 B | partitions, max page | 1696.1 [1623.8, 1700.7] | 1545.9 [1535.9, 1554.2] | 0.911 | yes |

## Wall time, seconds a run

| Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| 64 B | rows, default page | 0.2412 [0.2391, 0.2427] | 0.2368 [0.2355, 0.2387] | 0.982 | yes |
| 64 B | rows, max page | 0.2274 [0.2262, 0.2309] | 0.2236 [0.2210, 0.2250] | 0.983 | yes |
| 64 B | partitions, default page | 0.2666 [0.2665, 0.2685] | 0.2517 [0.2502, 0.2540] | 0.944 | yes |
| 64 B | partitions, max page | 0.2550 [0.2530, 0.2582] | 0.2389 [0.2359, 0.2411] | 0.937 | yes |
| 1000 B | rows, default page | 0.3425 [0.3396, 0.3443] | 0.3331 [0.3296, 0.3349] | 0.973 | yes |
| 1000 B | rows, max page | 0.3357 [0.3353, 0.3391] | 0.3267 [0.3258, 0.3277] | 0.973 | yes |
| 1000 B | partitions, default page | 0.3585 [0.3559, 0.3599] | 0.3330 [0.3304, 0.3346] | 0.929 | yes |
| 1000 B | partitions, max page | 0.3911 [0.3820, 0.3927] | 0.3416 [0.3394, 0.3433] | 0.874 | yes |

## Every figure

| Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| 64 B | rows, default page | client's cpu, ns a row | 108.8 [107.5, 109.5] | 109.1 [108.3, 110.0] | 1.002 | no |
| 64 B | rows, default page | shard's cpu, ns a row | 1125.0 [1113.5, 1131.6] | 1101.7 [1094.1, 1111.5] | 0.979 | yes |
| 64 B | rows, default page | seconds | 0.2412 [0.2391, 0.2427] | 0.2368 [0.2355, 0.2387] | 0.982 | yes |
| 64 B | rows, default page | loop steps, ns a row | 367.6 [359.7, 374.9] | 366.2 [360.2, 374.1] | 0.996 | no |
| 64 B | rows, default page | merges and readers, ns a row | 418.3 [413.6, 420.1] | 397.5 [396.3, 401.1] | 0.950 | yes |
| 64 B | rows, default page | tasks, ns a row | 113.5 [112.2, 115.8] | 113.0 [110.4, 118.3] | 0.996 | no |
| 64 B | rows, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| 64 B | rows, default page | MB answered | 24.720 [24.720, 24.720] | 24.720 [24.720, 24.720] | 1.000 | no |
| 64 B | rows, max page | client's cpu, ns a row | 104.6 [101.7, 105.9] | 104.0 [101.6, 105.9] | 0.994 | no |
| 64 B | rows, max page | shard's cpu, ns a row | 1043.6 [1039.6, 1059.6] | 1028.4 [1012.7, 1031.2] | 0.985 | yes |
| 64 B | rows, max page | seconds | 0.2274 [0.2262, 0.2309] | 0.2236 [0.2210, 0.2250] | 0.983 | yes |
| 64 B | rows, max page | loop steps, ns a row | 373.1 [363.3, 376.5] | 368.7 [363.7, 372.6] | 0.988 | no |
| 64 B | rows, max page | merges and readers, ns a row | 410.7 [408.7, 415.4] | 392.8 [389.5, 398.2] | 0.956 | yes |
| 64 B | rows, max page | tasks, ns a row | 107.8 [105.6, 110.5] | 108.3 [105.9, 113.1] | 1.005 | no |
| 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| 64 B | rows, max page | MB answered | 24.710 [24.710, 24.710] | 24.710 [24.710, 24.710] | 1.000 | no |
| 64 B | partitions, default page | client's cpu, ns a row | 186.5 [186.1, 187.1] | 127.6 [126.6, 128.6] | 0.684 | yes |
| 64 B | partitions, default page | shard's cpu, ns a row | 1203.2 [1201.2, 1214.5] | 1189.1 [1180.0, 1203.1] | 0.988 | no |
| 64 B | partitions, default page | seconds | 0.2666 [0.2665, 0.2685] | 0.2517 [0.2502, 0.2540] | 0.944 | yes |
| 64 B | partitions, default page | loop steps, ns a row | 390.0 [386.5, 394.8] | 387.3 [381.3, 397.2] | 0.993 | no |
| 64 B | partitions, default page | merges and readers, ns a row | 419.9 [418.1, 421.5] | 407.5 [404.9, 411.1] | 0.970 | yes |
| 64 B | partitions, default page | tasks, ns a row | 36.6 [36.2, 36.7] | 36.2 [35.6, 36.7] | 0.991 | no |
| 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| 64 B | partitions, default page | MB answered | 35.184 [35.184, 35.184] | 35.184 [35.184, 35.184] | 1.000 | no |
| 64 B | partitions, max page | client's cpu, ns a row | 187.1 [184.3, 189.2] | 127.2 [125.4, 130.0] | 0.680 | yes |
| 64 B | partitions, max page | shard's cpu, ns a row | 1125.0 [1115.7, 1143.9] | 1103.8 [1088.2, 1118.2] | 0.981 | no |
| 64 B | partitions, max page | seconds | 0.2550 [0.2530, 0.2582] | 0.2389 [0.2359, 0.2411] | 0.937 | yes |
| 64 B | partitions, max page | loop steps, ns a row | 392.3 [388.3, 401.7] | 384.9 [379.3, 393.4] | 0.981 | no |
| 64 B | partitions, max page | merges and readers, ns a row | 413.7 [411.1, 418.7] | 398.6 [392.2, 408.6] | 0.964 | yes |
| 64 B | partitions, max page | tasks, ns a row | 30.7 [29.5, 31.4] | 29.3 [29.0, 30.7] | 0.955 | no |
| 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| 64 B | partitions, max page | MB answered | 35.184 [35.184, 35.184] | 35.184 [35.184, 35.184] | 1.000 | no |
| 1000 B | rows, default page | client's cpu, ns a row | 264.1 [262.1, 269.2] | 252.7 [249.5, 257.3] | 0.957 | yes |
| 1000 B | rows, default page | shard's cpu, ns a row | 1583.8 [1569.1, 1592.6] | 1543.4 [1528.2, 1553.4] | 0.974 | yes |
| 1000 B | rows, default page | seconds | 0.3425 [0.3396, 0.3443] | 0.3331 [0.3296, 0.3349] | 0.973 | yes |
| 1000 B | rows, default page | loop steps, ns a row | 554.2 [551.9, 570.7] | 549.8 [543.1, 551.7] | 0.992 | yes |
| 1000 B | rows, default page | merges and readers, ns a row | 455.7 [455.2, 458.5] | 433.7 [430.2, 436.4] | 0.952 | yes |
| 1000 B | rows, default page | tasks, ns a row | 179.9 [176.3, 181.8] | 171.9 [169.0, 174.8] | 0.955 | yes |
| 1000 B | rows, default page | pages | 203 [203, 203] | 203 [203, 203] | 1.000 | no |
| 1000 B | rows, default page | MB answered | 211.933 [211.933, 211.933] | 211.933 [211.933, 211.933] | 1.000 | no |
| 1000 B | rows, max page | client's cpu, ns a row | 293.1 [291.0, 302.1] | 288.6 [286.1, 290.7] | 0.985 | yes |
| 1000 B | rows, max page | shard's cpu, ns a row | 1520.8 [1514.4, 1538.3] | 1478.0 [1474.5, 1484.9] | 0.972 | yes |
| 1000 B | rows, max page | seconds | 0.3357 [0.3353, 0.3391] | 0.3267 [0.3258, 0.3277] | 0.973 | yes |
| 1000 B | rows, max page | loop steps, ns a row | 568.6 [565.9, 579.4] | 554.8 [547.8, 556.8] | 0.976 | yes |
| 1000 B | rows, max page | merges and readers, ns a row | 452.7 [449.8, 454.7] | 429.9 [427.8, 436.6] | 0.949 | yes |
| 1000 B | rows, max page | tasks, ns a row | 175.7 [173.6, 178.5] | 171.5 [164.0, 173.6] | 0.976 | yes |
| 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| 1000 B | rows, max page | MB answered | 211.919 [211.919, 211.919] | 211.919 [211.919, 211.919] | 1.000 | no |
| 1000 B | partitions, default page | client's cpu, ns a row | 371.5 [369.3, 375.0] | 279.4 [273.6, 284.6] | 0.752 | yes |
| 1000 B | partitions, default page | shard's cpu, ns a row | 1585.0 [1570.5, 1591.3] | 1552.9 [1538.1, 1563.6] | 0.980 | yes |
| 1000 B | partitions, default page | seconds | 0.3585 [0.3559, 0.3599] | 0.3330 [0.3304, 0.3346] | 0.929 | yes |
| 1000 B | partitions, default page | loop steps, ns a row | 562.7 [552.8, 567.7] | 555.1 [553.4, 556.4] | 0.986 | no |
| 1000 B | partitions, default page | merges and readers, ns a row | 465.4 [463.7, 469.9] | 446.7 [441.1, 457.3] | 0.960 | yes |
| 1000 B | partitions, default page | tasks, ns a row | 34.6 [34.3, 35.0] | 34.3 [33.8, 34.5] | 0.990 | no |
| 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| 1000 B | partitions, default page | MB answered | 220.784 [220.784, 220.784] | 220.784 [220.784, 220.784] | 1.000 | no |
| 1000 B | partitions, max page | client's cpu, ns a row | 448.5 [435.6, 464.1] | 336.3 [335.7, 338.4] | 0.750 | yes |
| 1000 B | partitions, max page | shard's cpu, ns a row | 1696.1 [1623.8, 1700.7] | 1545.9 [1535.9, 1554.2] | 0.911 | yes |
| 1000 B | partitions, max page | seconds | 0.3911 [0.3820, 0.3927] | 0.3416 [0.3394, 0.3433] | 0.874 | yes |
| 1000 B | partitions, max page | loop steps, ns a row | 655.7 [634.7, 661.4] | 598.0 [592.9, 602.8] | 0.912 | yes |
| 1000 B | partitions, max page | merges and readers, ns a row | 473.2 [461.7, 482.2] | 447.2 [443.8, 449.9] | 0.945 | yes |
| 1000 B | partitions, max page | tasks, ns a row | 35.8 [35.6, 36.1] | 33.6 [33.4, 33.7] | 0.938 | yes |
| 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| 1000 B | partitions, max page | MB answered | 220.784 [220.784, 220.784] | 220.784 [220.784, 220.784] | 1.000 | no |
