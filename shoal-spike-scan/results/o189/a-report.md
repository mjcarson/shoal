
### On mimalloc

#### resident: each part's own cpu, ns a row

| Items | Rows | Way | Merges | Readers | Merges and readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 373 | 0 | 373 | 62 | 297 | 859 | 100 | 6 | 0.174 |
| 64 B | 200,000 | filtered, one kind in a hundred | 362 | 0 | 362 | 37 | 156 | 681 | 100 | 7 | 0.139 |
| 64 B | 200,000 | projected to its title | 379 | 0 | 379 | 66 | 216 | 870 | 150 | 62 | 0.182 |
| 64 B | 200,000 | rows | 379 | 0 | 379 | 86 | 306 | 992 | 100 | 89 | 0.211 |
| 1000 B | 50,000 | a sum of every row's kind | 535 | 0 | 535 | 148 | 469 | 1,630 | 200 | 51 | 0.083 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 524 | 0 | 524 | 105 | 170 | 1,277 | 200 | 81 | 0.066 |
| 1000 B | 50,000 | projected to its title | 540 | 0 | 540 | 142 | 241 | 1,486 | 200 | 103 | 0.077 |
| 1000 B | 50,000 | rows | 548 | 0 | 548 | 230 | 462 | 1,942 | 400 | 334 | 0.104 |
| 1000 B | 200,000 | a sum of every row's kind | 406 | 0 | 406 | 83 | 389 | 1,037 | 100 | 32 | 0.213 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 396 | 0 | 396 | 40 | 170 | 764 | 50 | 40 | 0.159 |
| 1000 B | 200,000 | projected to its title | 409 | 0 | 409 | 66 | 197 | 904 | 100 | 67 | 0.188 |
| 1000 B | 200,000 | rows | 418 | 0 | 418 | 144 | 411 | 1,348 | 300 | 263 | 0.292 |

#### resident: polls

| Items | Rows | Way | Walks | Rows a walk | Merge polls a walk | Its cpu a poll, ns | Reader polls a walk | Its cpu a poll, ns | Shard runs a walk | Map reads | Map pages cached | Archive reads a walk | Validated bytes a row |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 4,103 | 48.7 | 2.03 | 8,941 | 0.00 | 0 | 0.02 | 67 | 5,095 | 0.00 | 136 |
| 64 B | 200,000 | filtered, one kind in a hundred | 4,103 | 48.7 | 2.03 | 8,677 | 0.00 | 0 | 0.02 | 67 | 5,096 | 0.00 | 1 |
| 64 B | 200,000 | projected to its title | 4,296 | 46.6 | 2.03 | 8,702 | 0.00 | 0 | 0.06 | 67 | 5,287 | 0.00 | 32 |
| 64 B | 200,000 | rows | 4,296 | 46.6 | 2.03 | 8,687 | 0.00 | 0 | 0.06 | 67 | 5,287 | 0.00 | 136 |
| 1000 B | 50,000 | a sum of every row's kind | 4,107 | 12.2 | 2.00 | 3,247 | 0.00 | 0 | 0.01 | 20 | 8,507 | 0.00 | 1,072 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 4,108 | 12.2 | 2.00 | 3,184 | 0.00 | 0 | 0.01 | 20 | 8,509 | 0.00 | 11 |
| 1000 B | 50,000 | projected to its title | 4,145 | 12.1 | 2.00 | 3,251 | 0.00 | 0 | 0.02 | 20 | 8,581 | 0.00 | 32 |
| 1000 B | 50,000 | rows | 4,159 | 12.0 | 2.00 | 3,286 | 0.00 | 0 | 0.02 | 20 | 8,612 | 0.00 | 1,072 |
| 1000 B | 200,000 | a sum of every row's kind | 4,147 | 48.2 | 2.08 | 9,422 | 0.00 | 0 | 0.03 | 83 | 9,528 | 0.00 | 1,072 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 4,148 | 48.2 | 2.07 | 9,214 | 0.00 | 0 | 0.03 | 83 | 9,531 | 0.00 | 11 |
| 1000 B | 200,000 | projected to its title | 4,296 | 46.6 | 2.06 | 9,240 | 0.00 | 0 | 0.07 | 83 | 9,824 | 0.00 | 32 |
| 1000 B | 200,000 | rows | 4,399 | 45.5 | 2.07 | 9,191 | 0.00 | 0 | 0.07 | 83 | 10,032 | 0.00 | 1,072 |

#### archived: each part's own cpu, ns a row

| Items | Rows | Way | Merges | Readers | Merges and readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 564 | 148 | 712 | 54 | 9 | 1,823 | 850 | 6 | 2.035 |
| 64 B | 200,000 | filtered, one kind in a hundred | 567 | 149 | 716 | 62 | 9 | 1,840 | 750 | 9 | 2.039 |
| 64 B | 200,000 | projected to its title | 577 | 159 | 735 | 96 | 11 | 2,023 | 750 | 132 | 2.133 |
| 64 B | 200,000 | rows | 576 | 158 | 734 | 89 | 11 | 2,028 | 800 | 183 | 2.140 |
| 1000 B | 50,000 | a sum of every row's kind | 924 | 608 | 1,533 | 154 | 37 | 6,187 | 3,000 | 32 | 2.256 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 925 | 611 | 1,535 | 175 | 36 | 6,206 | 2,800 | 38 | 2.254 |
| 1000 B | 50,000 | projected to its title | 940 | 619 | 1,560 | 230 | 38 | 6,403 | 3,000 | 169 | 2.277 |
| 1000 B | 50,000 | rows | 957 | 639 | 1,597 | 374 | 37 | 6,760 | 3,200 | 436 | 2.301 |
| 1000 B | 200,000 | a sum of every row's kind | 839 | 656 | 1,495 | 99 | 11 | 4,570 | 2,400 | 29 | 7.695 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 841 | 673 | 1,514 | 112 | 12 | 4,629 | 2,250 | 33 | 7.767 |
| 1000 B | 200,000 | projected to its title | 850 | 671 | 1,521 | 154 | 13 | 4,772 | 2,250 | 135 | 7.801 |
| 1000 B | 200,000 | rows | 858 | 686 | 1,544 | 192 | 13 | 5,012 | 2,650 | 403 | 7.899 |

#### archived: polls

| Items | Rows | Way | Walks | Rows a walk | Merge polls a walk | Its cpu a poll, ns | Reader polls a walk | Its cpu a poll, ns | Shard runs a walk | Map reads | Map pages cached | Archive reads a walk | Validated bytes a row |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 4,102 | 48.8 | 2.04 | 13,451 | 4.00 | 1,803 | 1.44 | 87 | 5,394 | 4.00 | 136 |
| 64 B | 200,000 | filtered, one kind in a hundred | 4,102 | 48.8 | 2.04 | 13,532 | 4.00 | 1,811 | 1.44 | 87 | 5,394 | 4.00 | 136 |
| 64 B | 200,000 | projected to its title | 4,291 | 46.6 | 2.04 | 13,173 | 3.99 | 1,850 | 1.45 | 87 | 5,589 | 3.98 | 136 |
| 64 B | 200,000 | rows | 4,291 | 46.6 | 2.04 | 13,150 | 3.99 | 1,849 | 1.42 | 87 | 5,589 | 3.98 | 136 |
| 1000 B | 50,000 | a sum of every row's kind | 4,107 | 12.2 | 2.05 | 5,503 | 4.03 | 1,836 | 1.61 | 24 | 8,565 | 5.10 | 1,072 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 4,107 | 12.2 | 2.05 | 5,504 | 4.03 | 1,843 | 1.62 | 24 | 8,565 | 5.10 | 1,072 |
| 1000 B | 50,000 | projected to its title | 4,142 | 12.1 | 2.04 | 5,556 | 4.03 | 1,857 | 1.62 | 24 | 8,636 | 5.08 | 1,072 |
| 1000 B | 50,000 | rows | 4,146 | 12.1 | 2.04 | 5,661 | 4.03 | 1,916 | 1.61 | 24 | 8,643 | 5.07 | 1,072 |
| 1000 B | 200,000 | a sum of every row's kind | 4,147 | 48.2 | 3.99 | 10,143 | 7.74 | 4,089 | 2.66 | 94 | 13,788 | 19.43 | 1,072 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 4,147 | 48.2 | 3.98 | 10,194 | 7.73 | 4,199 | 2.65 | 94 | 13,788 | 19.43 | 1,072 |
| 1000 B | 200,000 | projected to its title | 4,291 | 46.6 | 3.90 | 10,158 | 7.55 | 4,146 | 2.61 | 94 | 14,221 | 19.03 | 1,072 |
| 1000 B | 200,000 | rows | 4,299 | 46.5 | 3.89 | 10,263 | 7.58 | 4,210 | 2.60 | 94 | 14,249 | 18.99 | 1,072 |

#### The merge's cpu as a cost a walk and a cost a partition (kibibyte items, two densities)

| State | Way | Walk, ns | Partition, ns | A walk's share at 200,000 rows |
| --- | --- | ---: | ---: | ---: |
| resident | a sum of every row's kind | 2,105 | 362 | 11% |
| resident | filtered, one kind in a hundred | 2,096 | 352 | 11% |
| resident | projected to its title | 2,126 | 364 | 11% |
| resident | rows | 2,123 | 371 | 11% |
| archived | a sum of every row's kind | 615 | 1,482 | 1% |
| archived | filtered, one kind in a hundred | 347 | 1,507 | 0% |
| archived | projected to its title | 628 | 1,508 | 1% |
| archived | rows | 852 | 1,526 | 1% |

### On system

#### resident: each part's own cpu, ns a row

| Items | Rows | Way | Merges | Readers | Merges and readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 381 | 0 | 381 | 78 | 299 | 886 | 50 | 5 | 0.179 |
| 64 B | 200,000 | filtered, one kind in a hundred | 368 | 0 | 368 | 40 | 171 | 708 | 100 | 7 | 0.144 |
| 64 B | 200,000 | projected to its title | 394 | 0 | 394 | 87 | 261 | 956 | 200 | 73 | 0.202 |
| 64 B | 200,000 | rows | 396 | 0 | 396 | 109 | 304 | 1,035 | 150 | 114 | 0.225 |
| 1000 B | 50,000 | a sum of every row's kind | 543 | 0 | 543 | 167 | 484 | 1,668 | 200 | 58 | 0.085 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 532 | 0 | 532 | 116 | 204 | 1,331 | 200 | 73 | 0.068 |
| 1000 B | 50,000 | projected to its title | 554 | 0 | 554 | 169 | 263 | 1,548 | 200 | 111 | 0.080 |
| 1000 B | 50,000 | rows | 560 | 0 | 560 | 268 | 455 | 1,996 | 400 | 317 | 0.107 |
| 1000 B | 200,000 | a sum of every row's kind | 420 | 0 | 420 | 105 | 401 | 1,088 | 150 | 30 | 0.223 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 391 | 0 | 391 | 48 | 183 | 783 | 100 | 39 | 0.162 |
| 1000 B | 200,000 | projected to its title | 420 | 0 | 420 | 90 | 262 | 1,009 | 150 | 83 | 0.212 |
| 1000 B | 200,000 | rows | 429 | 0 | 429 | 173 | 409 | 1,399 | 250 | 255 | 0.304 |

#### resident: polls

| Items | Rows | Way | Walks | Rows a walk | Merge polls a walk | Its cpu a poll, ns | Reader polls a walk | Its cpu a poll, ns | Shard runs a walk | Map reads | Map pages cached | Archive reads a walk | Validated bytes a row |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 4,103 | 48.7 | 2.03 | 9,135 | 0.00 | 0 | 0.02 | 67 | 5,095 | 0.00 | 136 |
| 64 B | 200,000 | filtered, one kind in a hundred | 4,103 | 48.7 | 2.03 | 8,828 | 0.00 | 0 | 0.02 | 67 | 5,095 | 0.00 | 1 |
| 64 B | 200,000 | projected to its title | 4,296 | 46.6 | 2.03 | 9,042 | 0.00 | 0 | 0.06 | 67 | 5,287 | 0.00 | 32 |
| 64 B | 200,000 | rows | 4,296 | 46.6 | 2.03 | 9,082 | 0.00 | 0 | 0.06 | 67 | 5,287 | 0.00 | 136 |
| 1000 B | 50,000 | a sum of every row's kind | 4,107 | 12.2 | 2.00 | 3,297 | 0.00 | 0 | 0.01 | 20 | 8,508 | 0.00 | 1,072 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 4,108 | 12.2 | 2.00 | 3,227 | 0.00 | 0 | 0.01 | 20 | 8,509 | 0.00 | 11 |
| 1000 B | 50,000 | projected to its title | 4,145 | 12.1 | 2.00 | 3,333 | 0.00 | 0 | 0.02 | 20 | 8,581 | 0.00 | 32 |
| 1000 B | 50,000 | rows | 4,159 | 12.0 | 2.00 | 3,359 | 0.00 | 0 | 0.02 | 20 | 8,611 | 0.00 | 1,072 |
| 1000 B | 200,000 | a sum of every row's kind | 4,147 | 48.2 | 2.07 | 9,782 | 0.00 | 0 | 0.03 | 83 | 5,381 | 0.00 | 1,072 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 4,148 | 48.2 | 2.07 | 9,108 | 0.00 | 0 | 0.03 | 83 | 5,382 | 0.00 | 11 |
| 1000 B | 200,000 | projected to its title | 4,296 | 46.6 | 2.06 | 9,478 | 0.00 | 0 | 0.07 | 83 | 5,529 | 0.00 | 32 |
| 1000 B | 200,000 | rows | 4,399 | 45.5 | 2.06 | 9,450 | 0.00 | 0 | 0.07 | 83 | 5,633 | 0.00 | 1,072 |

#### archived: each part's own cpu, ns a row

| Items | Rows | Way | Merges | Readers | Merges and readers | Tasks | Loop steps | Shard thread | Its kernel | Client | Seconds |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 584 | 154 | 738 | 65 | 9 | 1,854 | 750 | 5 | 2.039 |
| 64 B | 200,000 | filtered, one kind in a hundred | 588 | 156 | 744 | 73 | 9 | 1,871 | 750 | 8 | 2.044 |
| 64 B | 200,000 | projected to its title | 601 | 167 | 768 | 121 | 12 | 2,081 | 600 | 156 | 2.151 |
| 64 B | 200,000 | rows | 605 | 168 | 774 | 105 | 12 | 2,076 | 700 | 219 | 2.203 |
| 1000 B | 50,000 | a sum of every row's kind | 957 | 647 | 1,605 | 162 | 39 | 6,247 | 2,800 | 34 | 2.272 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 971 | 655 | 1,626 | 185 | 40 | 6,304 | 2,600 | 37 | 2.271 |
| 1000 B | 50,000 | projected to its title | 993 | 674 | 1,668 | 264 | 41 | 6,544 | 2,600 | 167 | 2.301 |
| 1000 B | 50,000 | rows | 988 | 663 | 1,651 | 299 | 40 | 6,730 | 3,200 | 383 | 2.316 |
| 1000 B | 200,000 | a sum of every row's kind | 875 | 710 | 1,584 | 108 | 12 | 4,690 | 2,250 | 29 | 7.860 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 885 | 713 | 1,598 | 123 | 12 | 4,734 | 2,400 | 33 | 7.867 |
| 1000 B | 200,000 | projected to its title | 886 | 721 | 1,607 | 185 | 14 | 4,906 | 2,350 | 159 | 7.968 |
| 1000 B | 200,000 | rows | 889 | 730 | 1,619 | 205 | 13 | 5,114 | 2,600 | 379 | 7.996 |

#### archived: polls

| Items | Rows | Way | Walks | Rows a walk | Merge polls a walk | Its cpu a poll, ns | Reader polls a walk | Its cpu a poll, ns | Shard runs a walk | Map reads | Map pages cached | Archive reads a walk | Validated bytes a row |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 200,000 | a sum of every row's kind | 4,102 | 48.8 | 2.04 | 13,938 | 4.00 | 1,882 | 1.44 | 87 | 5,394 | 4.00 | 136 |
| 64 B | 200,000 | filtered, one kind in a hundred | 4,102 | 48.8 | 2.04 | 14,029 | 4.00 | 1,905 | 1.46 | 87 | 5,394 | 4.00 | 136 |
| 64 B | 200,000 | projected to its title | 4,291 | 46.6 | 2.04 | 13,731 | 3.99 | 1,950 | 1.47 | 87 | 5,589 | 3.98 | 136 |
| 64 B | 200,000 | rows | 4,291 | 46.6 | 2.04 | 13,817 | 3.98 | 1,971 | 1.44 | 87 | 5,589 | 3.98 | 136 |
| 1000 B | 50,000 | a sum of every row's kind | 4,107 | 12.2 | 2.04 | 5,716 | 4.03 | 1,956 | 1.65 | 24 | 8,566 | 5.10 | 1,072 |
| 1000 B | 50,000 | filtered, one kind in a hundred | 4,107 | 12.2 | 2.03 | 5,812 | 4.02 | 1,981 | 1.66 | 24 | 8,566 | 5.10 | 1,072 |
| 1000 B | 50,000 | projected to its title | 4,142 | 12.1 | 2.04 | 5,887 | 4.02 | 2,025 | 1.65 | 24 | 8,636 | 5.08 | 1,072 |
| 1000 B | 50,000 | rows | 4,146 | 12.1 | 2.04 | 5,843 | 4.03 | 1,987 | 1.62 | 24 | 8,643 | 5.08 | 1,072 |
| 1000 B | 200,000 | a sum of every row's kind | 4,147 | 48.2 | 3.96 | 10,652 | 7.70 | 4,445 | 2.67 | 91 | 9,644 | 19.43 | 1,072 |
| 1000 B | 200,000 | filtered, one kind in a hundred | 4,147 | 48.2 | 3.95 | 10,800 | 7.70 | 4,469 | 2.66 | 91 | 9,644 | 19.43 | 1,072 |
| 1000 B | 200,000 | projected to its title | 4,291 | 46.6 | 3.89 | 10,625 | 7.53 | 4,464 | 2.62 | 91 | 9,936 | 19.03 | 1,072 |
| 1000 B | 200,000 | rows | 4,299 | 46.5 | 3.87 | 10,674 | 7.56 | 4,492 | 2.61 | 91 | 9,955 | 18.99 | 1,072 |

#### The merge's cpu as a cost a walk and a cost a partition (kibibyte items, two densities)

| State | Way | Walk, ns | Partition, ns | A walk's share at 200,000 rows |
| --- | --- | ---: | ---: | ---: |
| resident | a sum of every row's kind | 2,000 | 379 | 10% |
| resident | filtered, one kind in a hundred | 2,288 | 344 | 12% |
| resident | projected to its title | 2,176 | 373 | 11% |
| resident | rows | 2,140 | 382 | 11% |
| archived | a sum of every row's kind | 330 | 1,578 | 0% |
| archived | filtered, one kind in a hundred | 448 | 1,589 | 1% |
| archived | projected to its title | 980 | 1,586 | 1% |
| archived | rows | 516 | 1,608 | 1% |
