# I468: M27's exit side cluster at `43f82639`, its index steps

Four rounds on the side cluster `m27`, 2026-12-11 19:47 to 22:38 UTC, built by `m27-exit-lab.sh` at `43f82639` with
the dataset of M27's exit. Written by `python3 -I steps.py <captures> [--summary]` from
`../shoal-benchmarks/shoal-spike-scan/results/i468/side/captures`; the before is the same over
`m27-exit-again/captures` (2026-11-28, `ScanSupport` as it stood then). A capture's figures are each arm's last
server sample less its first, a member's own; a member with no step in a capture read none of it.

## Steps past 100 µs on their own cpu, by capture and member

### At `43f82639`

| Capture | europa: steps, past 100 us on cpu | titan: steps, past 100 us on cpu | hyperion: steps, past 100 us on cpu |
| --- | --- | --- | --- |
| m27-r1-alone | 84,405, 1 | 133,114, 1 | 106,991, 2 |
| m27-r1-entries | 22,676, 1 | 51,615, 10 | 0, 0 |
| m27-r1-fresh | 84,812, 1 | 126,264, 4 | 140,748, 12 |
| m27-r1-rows | 2,775, 0 | 5,033, 0 | 1,824, 0 |
| m27-r2-alone | 62,400, 0 | 126,336, 1 | 128,746, 1 |
| m27-r2-entries | 0, 0 | 48,345, 12 | 0, 0 |
| m27-r2-fresh | 3,494, 0 | 139,844, 9 | 124,351, 12 |
| m27-r2-rows | 4,453, 0 | 5,495, 2 | 6,309, 0 |
| m27-r3-alone | 65,705, 0 | 105,534, 2 | 142,701, 2 |
| m27-r3-entries | 15,598, 3 | 0, 0 | 53,406, 18 |
| m27-r3-fresh | 60,593, 0 | 129,830, 11 | 128,556, 13 |
| m27-r3-rows | 3,372, 0 | 3,141, 1 | 5,484, 0 |
| m27-r4-alone | 67,429, 0 | 117,946, 1 | 144,579, 1 |
| m27-r4-entries | 18,545, 2 | 43,518, 13 | 54,340, 15 |
| m27-r4-fresh | 73,965, 1 | 119,056, 16 | 148,824, 2 |
| m27-r4-rows | 9,904, 0 | 6,831, 0 | 5,933, 1 |

### Before (M27's exit again)

| Capture | europa: steps, past 100 us on cpu | titan: steps, past 100 us on cpu | hyperion: steps, past 100 us on cpu |
| --- | --- | --- | --- |
| m27-r1-alone | 98,544, 11 | 123,651, 1,357 | 111,326, 1,339 |
| m27-r1-entries | 21,153, 3 | 43,125, 646 | 30,110, 135 |
| m27-r1-fresh | 4,347, 0 | 124,249, 818 | 105,263, 861 |
| m27-r1-rows | 21,918, 0 | 21,313, 14 | 12,501, 0 |
| m27-r2-alone | 58,948, 2 | 121,366, 1,079 | 102,628, 673 |
| m27-r2-entries | 18,314, 1 | 35,940, 227 | 41,502, 164 |
| m27-r2-fresh | 64,818, 1 | 112,632, 429 | 114,245, 744 |
| m27-r2-rows | 6,508, 0 | 20,139, 1 | 12,398, 2 |
| m27-r3-alone | 66,131, 3 | 99,534, 1,052 | 127,981, 918 |
| m27-r3-entries | 19,759, 3 | 39,147, 729 | 33,729, 175 |
| m27-r3-fresh | 65,892, 2 | 100,559, 753 | 122,090, 419 |
| m27-r3-rows | 16,625, 0 | 14,508, 17 | 17,391, 2 |
| m27-r4-alone | 51,410, 8 | 117,416, 1,038 | 109,069, 961 |
| m27-r4-entries | 16,214, 0 | 43,036, 482 | 37,153, 219 |
| m27-r4-fresh | 54,048, 1 | 113,170, 696 | 118,349, 1,039 |
| m27-r4-rows | 11,105, 0 | 21,287, 5 | 13,048, 1 |

On titan and hyperion together, 162 of 2,354,694 index steps (0.0069%) passed 100 µs on their own cpu, where 16,995
of 2,259,855 (0.75%) had. Of a read of entries, a capture and member, 1 to 18 (median 9) where 135 to 1,357 (median
736.5) had; of whole rows, 0 to 2 where 0 to 17 had.

## Every arm at `43f82639`

Arm 0 of `alone` and `fresh` reads entries, arm 1 whole rows; `entries` and `rows` captures' arm 1 is the cell beside
an ordered read. *Their keys* and *their cpu* are the long steps' means; *longest* is the member's longest since its
start, so it carries over from capture to capture until a restart.

| Capture | Arm | Host | Steps | Mean on cpu, us | Keys a step | ns a key | Past 100 us on cpu | by the wall | Their keys | Their cpu, us | Longest on cpu, us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| m27-r1-alone | 0 | europa | 79,583 | 6.5 | 62.9 | 104 | 1 | 1 | 0.0 | 388.2 | 1550 |
| m27-r1-alone | 0 | titan | 119,825 | 15.1 | 48.2 | 312 | 1 | 1 | 0.0 | 103.2 | 876 |
| m27-r1-alone | 0 | hyperion | 98,090 | 15.7 | 50.5 | 310 | 2 | 2 | 86.0 | 112.4 | 1740 |
| m27-r1-alone | 1 | europa | 4,822 | 2.6 | 23.8 | 109 | 0 | 0 | 0.0 | 0.0 | 1550 |
| m27-r1-alone | 1 | titan | 13,289 | 12.2 | 22.9 | 533 | 0 | 0 | 0.0 | 0.0 | 876 |
| m27-r1-alone | 1 | hyperion | 8,901 | 14.1 | 23.2 | 608 | 0 | 0 | 0.0 | 0.0 | 1740 |
| m27-r1-entries | 1 | europa | 22,676 | 6.1 | 59.2 | 104 | 1 | 1 | 0.0 | 1550.0 | 1550 |
| m27-r1-entries | 1 | titan | 51,615 | 15.6 | 28.3 | 552 | 10 | 25 | 72.5 | 111.0 | 876 |
| m27-r1-fresh | 0 | europa | 80,125 | 6.4 | 63.5 | 102 | 1 | 2 | 128.0 | 68.4 | 125 |
| m27-r1-fresh | 0 | titan | 119,503 | 15.4 | 50.9 | 302 | 4 | 5 | 35.2 | 169.7 | 231 |
| m27-r1-fresh | 0 | hyperion | 133,070 | 15.5 | 49.6 | 312 | 12 | 12 | 88.9 | 154.8 | 328 |
| m27-r1-fresh | 1 | europa | 4,687 | 2.5 | 24.6 | 101 | 0 | 0 | 0.0 | 0.0 | 125 |
| m27-r1-fresh | 1 | titan | 6,761 | 15.0 | 24.2 | 618 | 0 | 0 | 0.0 | 0.0 | 231 |
| m27-r1-fresh | 1 | hyperion | 7,678 | 13.2 | 23.5 | 562 | 0 | 0 | 0.0 | 0.0 | 328 |
| m27-r1-rows | 0 | europa | 2,775 | 2.7 | 23.6 | 116 | 0 | 0 | 0.0 | 0.0 | 1550 |
| m27-r1-rows | 0 | titan | 5,033 | 18.2 | 19.8 | 920 | 0 | 1 | 0.0 | 37.0 | 876 |
| m27-r1-rows | 0 | hyperion | 1,824 | 15.0 | 20.1 | 747 | 0 | 0 | 0.0 | 0.0 | 1740 |
| m27-r2-alone | 0 | europa | 57,079 | 6.8 | 64.4 | 105 | 0 | 0 | 0.0 | 0.0 | 888 |
| m27-r2-alone | 0 | titan | 117,197 | 15.5 | 48.8 | 319 | 1 | 2 | 69.5 | 77.7 | 2949 |
| m27-r2-alone | 0 | hyperion | 120,954 | 15.5 | 48.1 | 322 | 1 | 1 | 0.0 | 492.0 | 1650 |
| m27-r2-alone | 1 | europa | 5,321 | 2.6 | 24.2 | 106 | 0 | 0 | 0.0 | 0.0 | 888 |
| m27-r2-alone | 1 | titan | 9,139 | 16.0 | 22.6 | 707 | 0 | 0 | 0.0 | 0.0 | 2949 |
| m27-r2-alone | 1 | hyperion | 7,792 | 12.6 | 23.0 | 549 | 0 | 0 | 0.0 | 0.0 | 1650 |
| m27-r2-entries | 1 | titan | 48,345 | 16.9 | 31.4 | 538 | 12 | 37 | 42.6 | 152.8 | 2949 |
| m27-r2-fresh | 0 | titan | 128,035 | 15.3 | 47.4 | 322 | 9 | 10 | 94.5 | 140.2 | 254 |
| m27-r2-fresh | 0 | hyperion | 118,504 | 15.5 | 49.6 | 312 | 12 | 14 | 89.6 | 132.6 | 226 |
| m27-r2-fresh | 1 | europa | 3,494 | 2.5 | 23.4 | 106 | 0 | 0 | 0.0 | 0.0 | 76 |
| m27-r2-fresh | 1 | titan | 11,809 | 13.8 | 22.6 | 608 | 0 | 0 | 0.0 | 0.0 | 254 |
| m27-r2-fresh | 1 | hyperion | 5,847 | 13.2 | 22.7 | 582 | 0 | 0 | 0.0 | 0.0 | 226 |
| m27-r2-rows | 0 | europa | 4,453 | 2.9 | 23.4 | 124 | 0 | 0 | 0.0 | 0.0 | 888 |
| m27-r2-rows | 0 | titan | 5,495 | 18.8 | 21.8 | 859 | 2 | 3 | 21.3 | 85.9 | 2949 |
| m27-r2-rows | 0 | hyperion | 6,309 | 16.4 | 19.8 | 826 | 0 | 0 | 0.0 | 0.0 | 1650 |
| m27-r3-alone | 0 | europa | 61,121 | 6.6 | 64.0 | 104 | 0 | 0 | 0.0 | 0.0 | 664 |
| m27-r3-alone | 0 | titan | 97,175 | 15.7 | 50.3 | 312 | 2 | 2 | 0.0 | 147.7 | 982 |
| m27-r3-alone | 0 | hyperion | 132,793 | 14.9 | 47.4 | 314 | 2 | 5 | 80.8 | 80.0 | 29 |
| m27-r3-alone | 1 | europa | 4,584 | 2.7 | 24.5 | 110 | 0 | 0 | 0.0 | 0.0 | 664 |
| m27-r3-alone | 1 | titan | 8,359 | 14.2 | 25.6 | 557 | 0 | 0 | 0.0 | 0.0 | 982 |
| m27-r3-alone | 1 | hyperion | 9,908 | 13.5 | 23.8 | 569 | 0 | 0 | 0.0 | 0.0 | 29 |
| m27-r3-entries | 1 | europa | 15,598 | 6.1 | 59.2 | 103 | 3 | 3 | 170.7 | 584.2 | 664 |
| m27-r3-entries | 1 | hyperion | 53,406 | 16.5 | 30.5 | 542 | 18 | 37 | 39.6 | 94.5 | 529 |
| m27-r3-fresh | 0 | europa | 55,758 | 6.6 | 64.3 | 103 | 0 | 0 | 0.0 | 0.0 | 70 |
| m27-r3-fresh | 0 | titan | 120,638 | 15.4 | 49.2 | 313 | 11 | 13 | 57.4 | 131.8 | 242 |
| m27-r3-fresh | 0 | hyperion | 119,960 | 15.1 | 48.6 | 311 | 13 | 16 | 35.5 | 168.6 | 316 |
| m27-r3-fresh | 1 | europa | 4,835 | 2.5 | 23.7 | 104 | 0 | 0 | 0.0 | 0.0 | 70 |
| m27-r3-fresh | 1 | titan | 9,192 | 13.7 | 23.3 | 589 | 0 | 0 | 0.0 | 0.0 | 242 |
| m27-r3-fresh | 1 | hyperion | 8,596 | 13.7 | 23.2 | 593 | 0 | 0 | 0.0 | 0.0 | 316 |
| m27-r3-rows | 0 | europa | 3,372 | 2.9 | 23.7 | 123 | 0 | 0 | 0.0 | 0.0 | 664 |
| m27-r3-rows | 0 | titan | 3,141 | 21.0 | 20.9 | 1004 | 1 | 4 | 24.0 | 53.4 | 982 |
| m27-r3-rows | 0 | hyperion | 5,484 | 16.3 | 19.5 | 835 | 0 | 1 | 0.0 | 64.1 | 529 |
| m27-r4-alone | 0 | europa | 58,723 | 6.6 | 63.3 | 105 | 0 | 0 | 0.0 | 0.0 | 609 |
| m27-r4-alone | 0 | titan | 106,644 | 15.7 | 50.6 | 309 | 1 | 1 | 170.0 | 112.0 | 2709 |
| m27-r4-alone | 0 | hyperion | 134,774 | 15.1 | 48.7 | 310 | 1 | 1 | 0.0 | 477.4 | 2023 |
| m27-r4-alone | 1 | europa | 8,706 | 2.6 | 23.6 | 109 | 0 | 0 | 0.0 | 0.0 | 609 |
| m27-r4-alone | 1 | titan | 11,302 | 12.7 | 22.8 | 559 | 0 | 0 | 0.0 | 0.0 | 2709 |
| m27-r4-alone | 1 | hyperion | 9,805 | 12.5 | 22.4 | 560 | 0 | 0 | 0.0 | 0.0 | 2023 |
| m27-r4-entries | 1 | europa | 18,545 | 6.1 | 59.2 | 103 | 2 | 2 | 128.0 | 450.8 | 609 |
| m27-r4-entries | 1 | titan | 43,518 | 16.3 | 32.8 | 498 | 13 | 24 | 82.1 | 242.3 | 2709 |
| m27-r4-entries | 1 | hyperion | 54,340 | 16.1 | 29.7 | 544 | 15 | 48 | 57.7 | 165.6 | 2023 |
| m27-r4-fresh | 0 | europa | 66,524 | 6.6 | 64.6 | 103 | 1 | 1 | 0.0 | 259.2 | 259 |
| m27-r4-fresh | 0 | titan | 111,222 | 15.7 | 52.6 | 299 | 16 | 17 | 87.8 | 148.0 | 233 |
| m27-r4-fresh | 0 | hyperion | 137,241 | 14.9 | 48.6 | 307 | 2 | 2 | 200.0 | 142.6 | 161 |
| m27-r4-fresh | 1 | europa | 7,441 | 2.6 | 24.2 | 108 | 0 | 0 | 0.0 | 0.0 | 259 |
| m27-r4-fresh | 1 | titan | 7,834 | 14.3 | 23.7 | 603 | 0 | 0 | 0.0 | 0.0 | 233 |
| m27-r4-fresh | 1 | hyperion | 11,583 | 12.6 | 23.0 | 548 | 0 | 0 | 0.0 | 0.0 | 161 |
| m27-r4-rows | 0 | europa | 9,904 | 2.9 | 23.2 | 127 | 0 | 0 | 0.0 | 0.0 | 609 |
| m27-r4-rows | 0 | titan | 6,831 | 15.7 | 21.7 | 726 | 0 | 0 | 0.0 | 0.0 | 2709 |
| m27-r4-rows | 0 | hyperion | 5,933 | 14.8 | 19.4 | 762 | 1 | 3 | 32.0 | 62.6 | 2023 |
