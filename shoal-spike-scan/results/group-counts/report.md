# First set, 2026-12-25 17:40 to 18:09 UTC

## f175

Rounds: A 6, B 6. Seconds, median [range].

| State | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| resident | rows | 0.3435 [0.3410, 0.3550] | 0.3225 [0.3150, 0.3470] | 0.939 | no |
| resident | count | 0.2335 [0.2300, 0.2360] | 0.2365 [0.2350, 0.2390] | 1.013 | no |
| resident | sum of two fields | 0.2480 [0.2400, 0.2550] | 0.2495 [0.2380, 0.2530] | 1.006 | no |
| resident | count of a filter | 0.2465 [0.2360, 0.2630] | 0.2475 [0.2360, 0.2540] | 1.004 | no |
| resident | sorted rows | 0.1630 [0.1600, 0.1690] | 0.1625 [0.1540, 0.1700] | 0.997 | no |
| resident | sorted count | 0.0420 [0.0380, 0.0430] | 0.0385 [0.0380, 0.0410] | 0.917 | no |
| resident | sorted gets | 1.0245 [1.0060, 1.0820] | 1.0170 [1.0130, 1.0570] | 0.993 | no |
| archived | rows | 3.5875 [3.5580, 3.6200] | 3.5860 [3.5560, 3.6230] | 1.000 | no |
| archived | count | 0.3355 [0.3300, 0.3400] | 0.3330 [0.3170, 0.3390] | 0.993 | no |
| archived | sum of two fields | 2.1155 [2.0920, 2.1460] | 2.1425 [2.1180, 2.1890] | 1.013 | no |
| archived | count of a filter | 2.1085 [2.0950, 2.1220] | 2.1230 [2.1080, 2.1580] | 1.007 | no |
| archived | sorted rows | 2.8575 [2.8410, 2.8750] | 2.8585 [2.8400, 2.8840] | 1.000 | no |
| archived | sorted count | 0.0370 [0.0350, 0.0430] | 0.0425 [0.0380, 0.0470] | 1.149 | no |
| archived | sorted gets | 2.6430 [2.6150, 2.7340] | 2.6540 [2.6080, 2.7210] | 1.004 | no |

Side B's ways beside its own plain count and sum of the same table, medians.

| State | Way | Seconds | Of the count | Of the sum | Pages | Answer bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | rows | 0.3225 | 1.36 | 1.29 | 201 | 73031424 |
| resident | count | 0.2365 | 1.00 | 0.95 | 20 | 0 |
| resident | sum of two fields | 0.2495 | 1.05 | 1.00 | 18 | 0 |
| resident | count of a filter | 0.2475 | 1.05 | 0.99 | 18 | 0 |
| resident | sorted rows | 0.1625 | 4.22 | - | 101 | 104471984 |
| resident | sorted count | 0.0385 | 1.00 | - | 28 | 0 |
| resident | sorted gets | 1.0170 | 26.42 | - | 0 | 0 |
| archived | rows | 3.5860 | 10.77 | 1.67 | 201 | 73031424 |
| archived | count | 0.3330 | 1.00 | 0.16 | 18 | 0 |
| archived | sum of two fields | 2.1425 | 6.43 | 1.00 | 18 | 0 |
| archived | count of a filter | 2.1230 | 6.38 | 0.99 | 18 | 0 |
| archived | sorted rows | 2.8585 | 67.26 | - | 101 | 104471984 |
| archived | sorted count | 0.0425 | 1.00 | - | 26 | 0 |
| archived | sorted gets | 2.6540 | 62.45 | - | 0 | 0 |

## f178

Rounds: A 6, B 6. Seconds, median [range].

| State | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| resident | count | 0.1447 [0.1434, 0.1540] | 0.1478 [0.1438, 0.1501] | 1.022 | no |
| resident | sum | 0.2278 [0.2176, 0.2341] | 0.2319 [0.2208, 0.2345] | 1.018 | no |
| resident | by few integers | 0.2366 [0.2282, 0.2537] | 0.2440 [0.2326, 0.2503] | 1.031 | no |
| resident | by few strings | 0.2380 [0.2314, 0.2523] | 0.2460 [0.2358, 0.2509] | 1.033 | no |
| resident | by many uuids | 0.3710 [0.3648, 0.3761] | 0.3776 [0.3725, 0.3837] | 1.018 | no |
| resident | distinct uuids | 0.3215 [0.3206, 0.3258] | 0.3337 [0.3272, 0.3498] | 1.038 | yes |
| resident | distinct uuids, estimated | 0.2452 [0.2361, 0.2578] | 0.2561 [0.2405, 0.2615] | 1.045 | no |
| resident | sorted count | 0.0335 [0.0330, 0.0338] | 0.0339 [0.0329, 0.0359] | 1.015 | no |
| resident | sorted by few strings | 0.1022 [0.0935, 0.1042] | 0.1048 [0.1044, 0.1052] | 1.026 | yes |
| archived | count | 0.2962 [0.2672, 0.3106] | 0.3087 [0.2798, 0.3122] | 1.042 | no |
| archived | sum | 1.5958 [1.5659, 1.6048] | 1.5999 [1.5817, 1.6180] | 1.003 | no |
| archived | by few integers | 2.5887 [2.5362, 2.6346] | 2.6239 [2.5910, 2.6603] | 1.014 | no |
| archived | by few strings | 2.6053 [2.5361, 2.6222] | 2.6416 [2.6038, 2.6669] | 1.014 | no |
| archived | by many uuids | 3.6150 [3.5169, 3.6615] | 3.6509 [3.5959, 3.6922] | 1.010 | no |
| archived | distinct uuids | 3.6436 [3.5855, 3.6907] | 3.6810 [3.6318, 3.6939] | 1.010 | no |
| archived | distinct uuids, estimated | 2.9384 [2.8703, 2.9799] | 2.9534 [2.9245, 2.9611] | 1.005 | no |
| archived | sorted count | 0.0558 [0.0547, 0.0562] | 0.0554 [0.0548, 0.0557] | 0.994 | no |
| archived | sorted by few strings | 0.2904 [0.2881, 0.2914] | 0.2889 [0.2865, 0.2902] | 0.995 | no |
| resident | by integers and strings | - | 0.2685 [0.2538, 0.2737] | - | - |
| archived | by integers and strings | - | 2.9362 [2.9154, 2.9723] | - | - |

Side B's ways beside its own plain count and sum of the same table, medians.

| State | Way | Seconds | Of the count | Of the sum | Pages | Answer bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | count | 0.1478 | 1.00 | 0.64 | 12 | 0 |
| resident | sum | 0.2319 | 1.57 | 1.00 | 10 | 0 |
| resident | by few integers | 0.2440 | 1.65 | 1.05 | 10 | 3680 |
| resident | by few strings | 0.2460 | 1.66 | 1.06 | 10 | 3680 |
| resident | by many uuids | 0.3776 | 2.55 | 1.63 | 24 | 12545920 |
| resident | distinct uuids | 0.3337 | 2.26 | 1.44 | 10 | 6077920 |
| resident | distinct uuids, estimated | 0.2561 | 1.73 | 1.10 | 10 | 165120 |
| resident | sorted count | 0.0339 | 1.00 | - | 6 | 0 |
| resident | sorted by few strings | 0.1048 | 3.09 | - | 4 | 1216 |
| archived | count | 0.3087 | 1.00 | 0.19 | 10 | 0 |
| archived | sum | 1.5999 | 5.18 | 1.00 | 10 | 0 |
| archived | by few integers | 2.6239 | 8.50 | 1.64 | 10 | 3680 |
| archived | by few strings | 2.6416 | 8.56 | 1.65 | 10 | 3680 |
| archived | by many uuids | 3.6509 | 11.83 | 2.28 | 24 | 12545920 |
| archived | distinct uuids | 3.6810 | 11.92 | 2.30 | 10 | 6077920 |
| archived | distinct uuids, estimated | 2.9534 | 9.57 | 1.85 | 10 | 165120 |
| archived | sorted count | 0.0554 | 1.00 | - | 4 | 0 |
| archived | sorted by few strings | 0.2889 | 5.21 | - | 4 | 1216 |
| resident | by integers and strings | 0.2685 | 1.82 | 1.16 | 10 | 32480 |
| archived | by integers and strings | 2.9362 | 9.51 | 1.84 | 10 | 32480 |

# The F194 pair again, 18:10 to 18:26 UTC

## f178

Rounds: A 6, B 6. Seconds, median [range].

| State | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| resident | count | 0.1457 [0.1420, 0.1497] | 0.1484 [0.1434, 0.1504] | 1.019 | no |
| resident | sum | 0.2245 [0.2176, 0.2342] | 0.2327 [0.2177, 0.2355] | 1.036 | no |
| resident | by few integers | 0.2365 [0.2312, 0.2483] | 0.2463 [0.2321, 0.2521] | 1.041 | no |
| resident | by few strings | 0.2390 [0.2334, 0.2506] | 0.2469 [0.2340, 0.2523] | 1.033 | no |
| resident | by many uuids | 0.3705 [0.3668, 0.3728] | 0.3751 [0.3712, 0.3848] | 1.012 | no |
| resident | distinct uuids | 0.3220 [0.3149, 0.3264] | 0.3407 [0.3312, 0.3483] | 1.058 | yes |
| resident | distinct uuids, estimated | 0.2418 [0.2370, 0.2478] | 0.2496 [0.2388, 0.2577] | 1.032 | no |
| resident | sorted count | 0.0335 [0.0327, 0.0343] | 0.0340 [0.0334, 0.0344] | 1.015 | no |
| resident | sorted by few strings | 0.1022 [0.0962, 0.1032] | 0.1052 [0.1050, 0.1072] | 1.030 | yes |
| archived | count | 0.3058 [0.3045, 0.3139] | 0.3060 [0.3032, 0.3181] | 1.001 | no |
| archived | sum | 1.6065 [1.6000, 1.6374] | 1.6016 [1.5861, 1.6253] | 0.997 | no |
| archived | by few integers | 2.6326 [2.5964, 2.6890] | 2.6139 [2.5931, 2.6420] | 0.993 | no |
| archived | by few strings | 2.6400 [2.5952, 2.6963] | 2.6143 [2.5924, 2.6505] | 0.990 | no |
| archived | by many uuids | 3.6511 [3.5997, 3.6861] | 3.6253 [3.6075, 3.6716] | 0.993 | no |
| archived | distinct uuids | 3.6748 [3.6373, 3.7378] | 3.6696 [3.5956, 3.6950] | 0.999 | no |
| archived | distinct uuids, estimated | 2.9683 [2.9516, 3.0307] | 2.9534 [2.9236, 2.9907] | 0.995 | no |
| archived | sorted count | 0.0555 [0.0543, 0.0565] | 0.0557 [0.0555, 0.0559] | 1.004 | no |
| archived | sorted by few strings | 0.2905 [0.2871, 0.2917] | 0.2872 [0.2863, 0.2908] | 0.988 | no |
| resident | by integers and strings | - | 0.2623 [0.2510, 0.2689] | - | - |
| archived | by integers and strings | - | 2.9469 [2.9166, 2.9714] | - | - |

Side B's ways beside its own plain count and sum of the same table, medians.

| State | Way | Seconds | Of the count | Of the sum | Pages | Answer bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | count | 0.1484 | 1.00 | 0.64 | 12 | 0 |
| resident | sum | 0.2327 | 1.57 | 1.00 | 10 | 0 |
| resident | by few integers | 0.2463 | 1.66 | 1.06 | 10 | 3680 |
| resident | by few strings | 0.2469 | 1.66 | 1.06 | 10 | 3680 |
| resident | by many uuids | 0.3751 | 2.53 | 1.61 | 24 | 12545920 |
| resident | distinct uuids | 0.3407 | 2.30 | 1.46 | 10 | 6077920 |
| resident | distinct uuids, estimated | 0.2496 | 1.68 | 1.07 | 10 | 165120 |
| resident | sorted count | 0.0340 | 1.00 | - | 6 | 0 |
| resident | sorted by few strings | 0.1052 | 3.09 | - | 4 | 1216 |
| archived | count | 0.3060 | 1.00 | 0.19 | 10 | 0 |
| archived | sum | 1.6016 | 5.23 | 1.00 | 10 | 0 |
| archived | by few integers | 2.6139 | 8.54 | 1.63 | 10 | 3680 |
| archived | by few strings | 2.6143 | 8.54 | 1.63 | 10 | 3680 |
| archived | by many uuids | 3.6253 | 11.85 | 2.26 | 24 | 12545920 |
| archived | distinct uuids | 3.6696 | 11.99 | 2.29 | 10 | 6077920 |
| archived | distinct uuids, estimated | 2.9534 | 9.65 | 1.84 | 10 | 165120 |
| archived | sorted count | 0.0557 | 1.00 | - | 4 | 0 |
| archived | sorted by few strings | 0.2872 | 5.16 | - | 4 | 1216 |
| resident | by integers and strings | 0.2623 | 1.77 | 1.13 | 10 | 32480 |
| archived | by integers and strings | 2.9469 | 9.63 | 1.84 | 10 | 32480 |

# The F191 pair again, 18:27 to 18:39 UTC

## f175

Rounds: A 6, B 6. Seconds, median [range].

| State | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| resident | rows | 0.3420 [0.3390, 0.3470] | 0.3290 [0.3120, 0.3570] | 0.962 | no |
| resident | count | 0.2355 [0.2310, 0.2390] | 0.2420 [0.2310, 0.2450] | 1.028 | no |
| resident | sum of two fields | 0.2475 [0.2450, 0.2750] | 0.2475 [0.2400, 0.2520] | 1.000 | no |
| resident | count of a filter | 0.2485 [0.2410, 0.2520] | 0.2465 [0.2400, 0.2550] | 0.992 | no |
| resident | sorted rows | 0.1635 [0.1550, 0.1660] | 0.1645 [0.1590, 0.1700] | 1.006 | no |
| resident | sorted count | 0.0380 [0.0380, 0.0430] | 0.0410 [0.0390, 0.0430] | 1.079 | no |
| resident | sorted gets | 1.0080 [0.9890, 1.0140] | 1.0200 [1.0120, 1.0270] | 1.012 | no |
| archived | rows | 3.5920 [3.5770, 3.6280] | 3.6070 [3.5650, 3.6190] | 1.004 | no |
| archived | count | 0.3360 [0.3320, 0.3390] | 0.3350 [0.3280, 0.3380] | 0.997 | no |
| archived | sum of two fields | 2.1200 [2.1090, 2.1490] | 2.1310 [2.1050, 2.1610] | 1.005 | no |
| archived | count of a filter | 2.1155 [2.1030, 2.1250] | 2.1150 [2.1070, 2.1370] | 1.000 | no |
| archived | sorted rows | 2.8755 [2.8510, 2.9030] | 2.8810 [2.8120, 2.8960] | 1.002 | no |
| archived | sorted count | 0.0430 [0.0380, 0.0450] | 0.0420 [0.0360, 0.0460] | 0.977 | no |
| archived | sorted gets | 2.6585 [2.6160, 2.7430] | 2.6510 [2.6430, 2.6730] | 0.997 | no |

Side B's ways beside its own plain count and sum of the same table, medians.

| State | Way | Seconds | Of the count | Of the sum | Pages | Answer bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | rows | 0.3290 | 1.36 | 1.33 | 201 | 73031424 |
| resident | count | 0.2420 | 1.00 | 0.98 | 20 | 0 |
| resident | sum of two fields | 0.2475 | 1.02 | 1.00 | 18 | 0 |
| resident | count of a filter | 0.2465 | 1.02 | 1.00 | 18 | 0 |
| resident | sorted rows | 0.1645 | 4.01 | - | 101 | 104471984 |
| resident | sorted count | 0.0410 | 1.00 | - | 28 | 0 |
| resident | sorted gets | 1.0200 | 24.88 | - | 0 | 0 |
| archived | rows | 3.6070 | 10.77 | 1.69 | 201 | 73031424 |
| archived | count | 0.3350 | 1.00 | 0.16 | 18 | 0 |
| archived | sum of two fields | 2.1310 | 6.36 | 1.00 | 18 | 0 |
| archived | count of a filter | 2.1150 | 6.31 | 0.99 | 18 | 0 |
| archived | sorted rows | 2.8810 | 68.60 | - | 101 | 104471984 |
| archived | sorted count | 0.0420 | 1.00 | - | 26 | 0 |
| archived | sorted gets | 2.6510 | 63.12 | - | 0 | 0 |
