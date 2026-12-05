
## On mimalloc


### Merges and wave readers, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 762 [751, 767] | 643 [629, 658] | 586 [571, 598] | 0.844 (disjoint) | 0.769 (disjoint) | 0.912 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 762 [754, 782] | 643 [629, 653] | 582 [566, 609] | 0.843 (disjoint) | 0.764 (disjoint) | 0.906 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 778 [772, 792] | 668 [644, 695] | 612 [609, 642] | 0.858 (disjoint) | 0.786 (disjoint) | 0.917 (disjoint) |
| archived | 64 B | 200,000 | rows | 767 [764, 795] | 675 [649, 693] | 608 [602, 620] | 0.879 (disjoint) | 0.792 (disjoint) | 0.901 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,681 [1,626, 1,741] | 1,574 [1,557, 1,616] | 1,546 [1,469, 1,569] | 0.936 (disjoint) | 0.920 (disjoint) | 0.982 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,675 [1,588, 1,750] | 1,600 [1,511, 1,622] | 1,555 [1,474, 1,572] | 0.955 | 0.928 (disjoint) | 0.972 |
| archived | 1000 B | 50,000 | projected to its title | 1,697 [1,669, 1,731] | 1,589 [1,544, 1,619] | 1,574 [1,537, 1,608] | 0.937 (disjoint) | 0.927 (disjoint) | 0.990 |
| archived | 1000 B | 50,000 | rows | 1,679 [1,640, 1,794] | 1,617 [1,602, 1,637] | 1,584 [1,514, 1,629] | 0.963 (disjoint) | 0.943 (disjoint) | 0.980 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1,663 [1,620, 1,707] | 1,452 [1,448, 1,486] | 1,435 [1,423, 1,466] | 0.873 (disjoint) | 0.863 (disjoint) | 0.988 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1,700 [1,627, 1,724] | 1,475 [1,464, 1,515] | 1,432 [1,408, 1,482] | 0.867 (disjoint) | 0.843 (disjoint) | 0.971 |
| archived | 1000 B | 200,000 | projected to its title | 1,690 [1,636, 1,705] | 1,473 [1,452, 1,494] | 1,431 [1,371, 1,488] | 0.871 (disjoint) | 0.847 (disjoint) | 0.972 |
| archived | 1000 B | 200,000 | rows | 1,711 [1,655, 1,752] | 1,508 [1,472, 1,531] | 1,475 [1,450, 1,492] | 0.881 (disjoint) | 0.862 (disjoint) | 0.978 |
| resident | 64 B | 200,000 | a sum of every row's kind | 383 [377, 385] | 286 [284, 301] | 257 [253, 260] | 0.745 (disjoint) | 0.669 (disjoint) | 0.898 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 366 [360, 367] | 280 [278, 298] | 257 [253, 261] | 0.765 (disjoint) | 0.703 (disjoint) | 0.920 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 389 [385, 390] | 294 [293, 312] | 271 [267, 274] | 0.756 (disjoint) | 0.697 (disjoint) | 0.922 (disjoint) |
| resident | 64 B | 200,000 | rows | 390 [387, 390] | 290 [289, 308] | 264 [258, 268] | 0.746 (disjoint) | 0.677 (disjoint) | 0.908 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 535 [529, 549] | 444 [437, 452] | 416 [416, 422] | 0.830 (disjoint) | 0.778 (disjoint) | 0.937 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 514 [504, 527] | 441 [436, 454] | 413 [409, 416] | 0.858 (disjoint) | 0.804 (disjoint) | 0.937 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 535 [528, 549] | 452 [444, 461] | 426 [425, 428] | 0.844 (disjoint) | 0.795 (disjoint) | 0.943 (disjoint) |
| resident | 1000 B | 50,000 | rows | 545 [536, 561] | 452 [445, 465] | 425 [422, 430] | 0.830 (disjoint) | 0.781 (disjoint) | 0.941 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 422 [415, 426] | 322 [321, 324] | 284 [283, 292] | 0.763 (disjoint) | 0.672 (disjoint) | 0.882 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 404 [401, 408] | 320 [315, 322] | 284 [282, 289] | 0.790 (disjoint) | 0.703 (disjoint) | 0.890 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 428 [422, 431] | 327 [321, 330] | 299 [295, 302] | 0.764 (disjoint) | 0.698 (disjoint) | 0.914 (disjoint) |
| resident | 1000 B | 200,000 | rows | 437 [434, 438] | 331 [324, 333] | 295 [290, 305] | 0.757 (disjoint) | 0.674 (disjoint) | 0.890 (disjoint) |

### Merges alone, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 605 [596, 610] | 485 [475, 499] | 427 [419, 437] | 0.802 (disjoint) | 0.707 (disjoint) | 0.881 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 605 [598, 621] | 484 [476, 495] | 426 [415, 441] | 0.800 (disjoint) | 0.703 (disjoint) | 0.879 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 613 [608, 624] | 500 [481, 522] | 444 [441, 462] | 0.815 (disjoint) | 0.725 (disjoint) | 0.890 (disjoint) |
| archived | 64 B | 200,000 | rows | 605 [601, 627] | 504 [486, 524] | 441 [439, 448] | 0.833 (disjoint) | 0.729 (disjoint) | 0.875 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,040 [1,005, 1,087] | 926 [905, 945] | 883 [825, 900] | 0.890 (disjoint) | 0.848 (disjoint) | 0.954 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,043 [967, 1,086] | 938 [876, 958] | 884 [841, 900] | 0.900 (disjoint) | 0.848 (disjoint) | 0.943 |
| archived | 1000 B | 50,000 | projected to its title | 1,045 [1,040, 1,068] | 931 [898, 950] | 898 [879, 923] | 0.891 (disjoint) | 0.860 (disjoint) | 0.965 |
| archived | 1000 B | 50,000 | rows | 1,045 [1,006, 1,123] | 948 [942, 972] | 908 [870, 941] | 0.907 (disjoint) | 0.870 (disjoint) | 0.959 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 955 [934, 990] | 766 [757, 780] | 730 [719, 743] | 0.802 (disjoint) | 0.764 (disjoint) | 0.953 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 974 [927, 990] | 773 [756, 788] | 726 [704, 748] | 0.794 (disjoint) | 0.745 (disjoint) | 0.938 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 969 [937, 985] | 768 [762, 794] | 725 [687, 750] | 0.792 (disjoint) | 0.748 (disjoint) | 0.944 (disjoint) |
| archived | 1000 B | 200,000 | rows | 979 [945, 1,015] | 788 [771, 800] | 742 [732, 758] | 0.805 (disjoint) | 0.758 (disjoint) | 0.942 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 383 [377, 385] | 286 [284, 301] | 257 [253, 260] | 0.745 (disjoint) | 0.669 (disjoint) | 0.898 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 366 [360, 367] | 280 [278, 298] | 257 [253, 261] | 0.765 (disjoint) | 0.703 (disjoint) | 0.920 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 389 [385, 390] | 294 [293, 312] | 271 [267, 274] | 0.756 (disjoint) | 0.697 (disjoint) | 0.922 (disjoint) |
| resident | 64 B | 200,000 | rows | 390 [387, 390] | 290 [289, 308] | 264 [258, 268] | 0.746 (disjoint) | 0.677 (disjoint) | 0.908 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 535 [529, 549] | 444 [437, 452] | 416 [416, 422] | 0.830 (disjoint) | 0.778 (disjoint) | 0.937 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 514 [504, 527] | 441 [436, 454] | 413 [409, 416] | 0.858 (disjoint) | 0.804 (disjoint) | 0.937 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 535 [528, 549] | 452 [444, 461] | 426 [425, 428] | 0.844 (disjoint) | 0.795 (disjoint) | 0.943 (disjoint) |
| resident | 1000 B | 50,000 | rows | 545 [536, 561] | 452 [445, 465] | 425 [422, 430] | 0.830 (disjoint) | 0.781 (disjoint) | 0.941 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 422 [415, 426] | 322 [321, 324] | 284 [283, 292] | 0.763 (disjoint) | 0.672 (disjoint) | 0.882 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 404 [401, 408] | 320 [315, 322] | 284 [282, 289] | 0.790 (disjoint) | 0.703 (disjoint) | 0.890 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 428 [422, 431] | 327 [321, 330] | 299 [295, 302] | 0.764 (disjoint) | 0.698 (disjoint) | 0.914 (disjoint) |
| resident | 1000 B | 200,000 | rows | 437 [434, 438] | 331 [324, 333] | 295 [290, 305] | 0.757 (disjoint) | 0.674 (disjoint) | 0.890 (disjoint) |

### Wave readers, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 157 [154, 158] | 157 [154, 160] | 157 [152, 164] | 1.000 | 1.002 | 1.002 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 157 [156, 161] | 158 [153, 159] | 157 [151, 168] | 1.006 | 0.996 | 0.990 |
| archived | 64 B | 200,000 | projected to its title | 166 [164, 168] | 168 [163, 173] | 169 [166, 180] | 1.016 | 1.020 | 1.004 |
| archived | 64 B | 200,000 | rows | 163 [162, 169] | 170 [163, 171] | 167 [163, 172] | 1.041 | 1.026 | 0.985 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 642 [612, 659] | 651 [647, 668] | 662 [644, 669] | 1.014 | 1.032 | 1.018 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 633 [621, 663] | 661 [635, 667] | 668 [633, 671] | 1.045 | 1.057 | 1.011 |
| archived | 1000 B | 50,000 | projected to its title | 652 [629, 663] | 658 [647, 670] | 675 [659, 685] | 1.009 | 1.036 | 1.026 |
| archived | 1000 B | 50,000 | rows | 636 [631, 671] | 665 [660, 673] | 676 [644, 688] | 1.046 | 1.063 | 1.016 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 701 [687, 729] | 692 [680, 706] | 705 [704, 723] | 0.987 | 1.006 | 1.020 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 725 [700, 735] | 707 [697, 727] | 708 [704, 734] | 0.975 | 0.976 | 1.001 |
| archived | 1000 B | 200,000 | projected to its title | 720 [699, 725] | 704 [688, 713] | 707 [686, 734] | 0.977 | 0.981 | 1.004 |
| archived | 1000 B | 200,000 | rows | 732 [710, 739] | 719 [701, 733] | 733 [718, 735] | 0.982 | 1.001 | 1.019 |
| resident | 64 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |

### The shard's cpu, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 1,912 [1,903, 1,921] | 1,782 [1,765, 1,801] | 1,721 [1,698, 1,757] | 0.932 (disjoint) | 0.900 (disjoint) | 0.966 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 1,925 [1,913, 1,959] | 1,798 [1,771, 1,800] | 1,733 [1,697, 1,775] | 0.934 (disjoint) | 0.900 (disjoint) | 0.964 |
| archived | 64 B | 200,000 | projected to its title | 2,126 [2,111, 2,157] | 2,013 [1,950, 2,062] | 1,960 [1,942, 2,019] | 0.947 (disjoint) | 0.922 (disjoint) | 0.974 |
| archived | 64 B | 200,000 | rows | 2,095 [2,091, 2,156] | 2,031 [1,969, 2,038] | 1,953 [1,923, 1,962] | 0.970 (disjoint) | 0.932 (disjoint) | 0.961 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 6,494 [6,301, 6,621] | 6,361 [6,347, 6,481] | 6,389 [6,200, 6,435] | 0.980 | 0.984 | 1.004 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 6,476 [6,334, 6,683] | 6,453 [6,277, 6,499] | 6,430 [6,270, 6,473] | 0.996 | 0.993 | 0.997 |
| archived | 1000 B | 50,000 | projected to its title | 6,792 [6,619, 6,852] | 6,650 [6,513, 6,775] | 6,702 [6,594, 6,795] | 0.979 | 0.987 | 1.008 |
| archived | 1000 B | 50,000 | rows | 7,054 [6,949, 7,363] | 7,122 [7,078, 7,152] | 7,023 [6,870, 7,219] | 1.010 | 0.996 | 0.986 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 4,928 [4,852, 5,031] | 4,649 [4,641, 4,717] | 4,713 [4,690, 4,776] | 0.943 (disjoint) | 0.956 (disjoint) | 1.014 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 5,045 [4,926, 5,087] | 4,711 [4,693, 4,823] | 4,722 [4,670, 4,822] | 0.934 (disjoint) | 0.936 (disjoint) | 1.002 |
| archived | 1000 B | 200,000 | projected to its title | 5,214 [5,116, 5,262] | 4,900 [4,846, 4,953] | 4,892 [4,732, 5,059] | 0.940 (disjoint) | 0.938 (disjoint) | 0.998 |
| archived | 1000 B | 200,000 | rows | 5,541 [5,388, 5,654] | 5,217 [5,114, 5,326] | 5,280 [5,193, 5,346] | 0.941 (disjoint) | 0.953 (disjoint) | 1.012 |
| resident | 64 B | 200,000 | a sum of every row's kind | 919 [885, 928] | 808 [800, 824] | 781 [756, 795] | 0.879 (disjoint) | 0.850 (disjoint) | 0.966 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 721 [703, 731] | 623 [617, 653] | 608 [591, 621] | 0.865 (disjoint) | 0.843 (disjoint) | 0.975 |
| resident | 64 B | 200,000 | projected to its title | 956 [926, 959] | 848 [831, 867] | 820 [770, 847] | 0.886 (disjoint) | 0.858 (disjoint) | 0.968 |
| resident | 64 B | 200,000 | rows | 1,049 [1,041, 1,065] | 932 [923, 961] | 916 [888, 931] | 0.889 (disjoint) | 0.874 (disjoint) | 0.983 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 1,699 [1,680, 1,721] | 1,570 [1,546, 1,618] | 1,579 [1,564, 1,596] | 0.924 (disjoint) | 0.930 (disjoint) | 1.006 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 1,361 [1,335, 1,386] | 1,270 [1,238, 1,302] | 1,256 [1,244, 1,263] | 0.932 (disjoint) | 0.923 (disjoint) | 0.989 |
| resident | 1000 B | 50,000 | projected to its title | 1,590 [1,567, 1,618] | 1,486 [1,452, 1,539] | 1,480 [1,468, 1,537] | 0.935 (disjoint) | 0.931 (disjoint) | 0.996 |
| resident | 1000 B | 50,000 | rows | 2,003 [1,967, 2,039] | 1,873 [1,818, 1,939] | 1,872 [1,842, 1,921] | 0.935 (disjoint) | 0.935 (disjoint) | 0.999 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 1,122 [1,081, 1,152] | 1,017 [979, 1,033] | 959 [932, 1,005] | 0.906 (disjoint) | 0.855 (disjoint) | 0.943 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 807 [793, 815] | 713 [702, 739] | 673 [660, 698] | 0.883 (disjoint) | 0.833 (disjoint) | 0.944 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 1,015 [979, 1,034] | 902 [899, 930] | 884 [854, 902] | 0.889 (disjoint) | 0.871 (disjoint) | 0.980 |
| resident | 1000 B | 200,000 | rows | 1,456 [1,419, 1,483] | 1,318 [1,302, 1,374] | 1,270 [1,237, 1,352] | 0.905 (disjoint) | 0.872 (disjoint) | 0.963 |

### The client's cpu, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 8.17 [8.10, 8.27] | 8.26 [7.76, 8.44] | 8.09 [7.90, 8.33] | 1.011 | 0.991 | 0.980 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 10.77 [10.30, 11.33] | 10.32 [9.79, 10.64] | 9.82 [9.80, 10.18] | 0.958 | 0.912 (disjoint) | 0.952 |
| archived | 64 B | 200,000 | projected to its title | 152 [151, 157] | 148 [140, 155] | 147 [144, 157] | 0.970 | 0.968 | 0.998 |
| archived | 64 B | 200,000 | rows | 206 [202, 217] | 209 [199, 215] | 205 [198, 208] | 1.013 | 0.996 | 0.983 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 55.64 [50.58, 59.09] | 55.72 [54.91, 56.07] | 55.78 [49.15, 62.63] | 1.001 | 1.003 | 1.001 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 59.95 [53.66, 69.08] | 63.04 [60.85, 68.60] | 62.90 [55.89, 63.89] | 1.052 | 1.049 | 0.998 |
| archived | 1000 B | 50,000 | projected to its title | 230 [196, 237] | 240 [211, 245] | 232 [227, 239] | 1.046 | 1.009 | 0.965 |
| archived | 1000 B | 50,000 | rows | 541 [473, 582] | 584 [557, 599] | 573 [554, 630] | 1.079 | 1.060 | 0.982 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 49.11 [46.83, 50.98] | 48.35 [46.62, 49.37] | 49.78 [47.31, 50.35] | 0.985 | 1.014 | 1.030 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 55.82 [52.89, 58.37] | 54.45 [51.19, 57.76] | 55.67 [54.87, 57.17] | 0.976 | 0.997 | 1.022 |
| archived | 1000 B | 200,000 | projected to its title | 203 [187, 216] | 192 [184, 203] | 194 [164, 208] | 0.950 | 0.959 | 1.010 |
| archived | 1000 B | 200,000 | rows | 500 [484, 541] | 487 [471, 565] | 511 [503, 524] | 0.974 | 1.023 | 1.050 |
| resident | 64 B | 200,000 | a sum of every row's kind | 6.77 [5.98, 7.58] | 6.62 [6.35, 7.16] | 6.48 [5.07, 7.05] | 0.978 | 0.958 | 0.979 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 8.79 [8.34, 9.57] | 8.03 [7.41, 9.71] | 8.62 [7.70, 8.88] | 0.913 | 0.981 | 1.074 |
| resident | 64 B | 200,000 | projected to its title | 61.50 [61.09, 62.31] | 61.08 [60.67, 61.97] | 60.69 [59.53, 61.26] | 0.993 | 0.987 | 0.994 |
| resident | 64 B | 200,000 | rows | 94.96 [94.16, 95.29] | 91.26 [89.88, 93.34] | 92.44 [90.23, 93.61] | 0.961 (disjoint) | 0.973 (disjoint) | 1.013 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 55.73 [53.33, 64.32] | 56.94 [52.23, 64.45] | 58.66 [53.27, 65.91] | 1.022 | 1.053 | 1.030 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 67.00 [63.81, 70.41] | 64.89 [58.12, 68.00] | 67.99 [63.55, 73.52] | 0.968 | 1.015 | 1.048 |
| resident | 1000 B | 50,000 | projected to its title | 106 [94.99, 111] | 101 [92.95, 101] | 101 [92.73, 109] | 0.947 | 0.952 | 1.005 |
| resident | 1000 B | 50,000 | rows | 383 [373, 392] | 378 [361, 397] | 390 [366, 405] | 0.986 | 1.017 | 1.031 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 34.55 [34.21, 36.45] | 34.63 [33.82, 37.34] | 33.24 [32.30, 37.19] | 1.002 | 0.962 | 0.960 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 39.29 [37.36, 41.01] | 38.66 [32.52, 40.19] | 36.52 [32.22, 39.17] | 0.984 | 0.930 | 0.945 |
| resident | 1000 B | 200,000 | projected to its title | 68.67 [67.87, 69.75] | 68.42 [66.16, 68.89] | 67.24 [66.19, 69.54] | 0.996 | 0.979 | 0.983 |
| resident | 1000 B | 200,000 | rows | 282 [272, 287] | 268 [255, 276] | 268 [260, 277] | 0.951 | 0.951 | 1.000 |

### Tasks, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 59.81 [58.24, 61.76] | 58.98 [57.72, 59.40] | 59.53 [58.09, 60.52] | 0.986 | 0.995 | 1.009 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 67.14 [66.02, 69.78] | 66.53 [65.47, 67.42] | 67.03 [60.91, 68.65] | 0.991 | 0.998 | 1.007 |
| archived | 64 B | 200,000 | projected to its title | 114 [111, 124] | 118 [103, 123] | 117 [110, 128] | 1.036 | 1.030 | 0.994 |
| archived | 64 B | 200,000 | rows | 95.51 [93.35, 99.54] | 99.29 [94.38, 101] | 98.29 [92.85, 99.16] | 1.040 | 1.029 | 0.990 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 174 [164, 186] | 177 [172, 182] | 179 [177, 183] | 1.018 | 1.025 | 1.007 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 200 [184, 212] | 202 [199, 209] | 207 [193, 212] | 1.015 | 1.038 | 1.023 |
| archived | 1000 B | 50,000 | projected to its title | 302 [274, 303] | 300 [273, 320] | 324 [294, 337] | 0.992 | 1.072 | 1.081 |
| archived | 1000 B | 50,000 | rows | 447 [396, 478] | 496 [452, 509] | 444 [392, 505] | 1.109 | 0.993 | 0.896 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 107 [104, 110] | 103 [102, 104] | 108 [107, 108] | 0.966 | 1.008 | 1.044 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 126 [120, 128] | 119 [116, 123] | 124 [120, 126] | 0.943 | 0.985 | 1.045 |
| archived | 1000 B | 200,000 | projected to its title | 212 [184, 228] | 205 [190, 212] | 195 [181, 235] | 0.965 | 0.920 | 0.954 |
| archived | 1000 B | 200,000 | rows | 292 [251, 310] | 254 [238, 276] | 283 [263, 292] | 0.871 | 0.969 | 1.112 |
| resident | 64 B | 200,000 | a sum of every row's kind | 63.42 [62.51, 64.45] | 62.70 [62.21, 63.00] | 62.75 [62.04, 63.31] | 0.989 | 0.989 | 1.001 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 37.71 [37.29, 37.86] | 37.34 [37.03, 37.53] | 36.95 [36.26, 37.25] | 0.990 | 0.980 (disjoint) | 0.990 |
| resident | 64 B | 200,000 | projected to its title | 68.03 [67.34, 68.52] | 66.63 [65.69, 67.40] | 65.64 [64.77, 66.14] | 0.979 | 0.965 (disjoint) | 0.985 |
| resident | 64 B | 200,000 | rows | 89.22 [88.84, 90.03] | 87.45 [86.72, 88.29] | 87.08 [85.65, 89.05] | 0.980 (disjoint) | 0.976 | 0.996 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 150 [146, 151] | 143 [142, 146] | 146 [143, 150] | 0.948 (disjoint) | 0.972 | 1.025 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 108 [106, 113] | 107 [105, 110] | 107 [105, 109] | 0.994 | 0.987 | 0.993 |
| resident | 1000 B | 50,000 | projected to its title | 145 [142, 145] | 145 [142, 149] | 144 [142, 145] | 1.003 | 0.993 | 0.990 |
| resident | 1000 B | 50,000 | rows | 241 [233, 243] | 232 [222, 241] | 241 [229, 243] | 0.962 | 0.997 | 1.036 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 83.61 [82.70, 84.47] | 83.73 [82.75, 84.40] | 83.34 [82.86, 83.49] | 1.001 | 0.997 | 0.995 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 41.43 [39.94, 42.97] | 42.01 [40.42, 44.89] | 40.56 [39.46, 41.59] | 1.014 | 0.979 | 0.966 |
| resident | 1000 B | 200,000 | projected to its title | 69.97 [67.62, 70.68] | 69.72 [68.73, 74.10] | 67.59 [66.99, 69.73] | 0.996 | 0.966 | 0.970 |
| resident | 1000 B | 200,000 | rows | 149 [144, 154] | 150 [147, 158] | 148 [145, 161] | 1.008 | 0.989 | 0.981 |

### Loop steps, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 9.95 [9.94, 10.00] | 9.99 [9.75, 10.29] | 9.82 [9.38, 10.68] | 1.003 | 0.986 | 0.983 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 10.07 [9.92, 10.33] | 10.07 [9.69, 10.21] | 9.89 [9.38, 10.58] | 1.000 | 0.982 | 0.982 |
| archived | 64 B | 200,000 | projected to its title | 12.48 [12.31, 12.68] | 12.56 [12.15, 13.02] | 12.68 [12.38, 13.32] | 1.007 | 1.016 | 1.009 |
| archived | 64 B | 200,000 | rows | 12.06 [11.82, 12.71] | 12.83 [12.17, 12.93] | 12.43 [11.99, 12.91] | 1.064 | 1.031 | 0.969 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 40.21 [37.00, 42.85] | 42.28 [41.02, 43.64] | 42.58 [38.91, 44.04] | 1.051 | 1.059 | 1.007 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 39.65 [37.49, 42.31] | 43.24 [39.36, 44.39] | 42.04 [38.53, 44.14] | 1.091 | 1.060 | 0.972 |
| archived | 1000 B | 50,000 | projected to its title | 42.29 [39.46, 42.45] | 43.04 [41.41, 46.54] | 44.02 [42.37, 45.35] | 1.018 | 1.041 | 1.023 |
| archived | 1000 B | 50,000 | rows | 39.94 [38.89, 43.92] | 43.26 [42.45, 44.31] | 43.41 [40.07, 44.96] | 1.083 | 1.087 | 1.003 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 14.89 [14.55, 16.04] | 14.52 [14.25, 15.30] | 15.70 [14.89, 15.92] | 0.975 | 1.054 | 1.081 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 15.66 [14.73, 16.65] | 14.27 [13.87, 15.82] | 15.26 [14.62, 16.47] | 0.911 | 0.975 | 1.070 |
| archived | 1000 B | 200,000 | projected to its title | 17.13 [16.02, 17.84] | 16.28 [15.88, 16.88] | 16.69 [14.97, 17.71] | 0.951 | 0.975 | 1.025 |
| archived | 1000 B | 200,000 | rows | 16.71 [16.10, 18.27] | 15.81 [15.43, 17.07] | 17.27 [16.01, 18.38] | 0.946 | 1.033 | 1.092 |
| resident | 64 B | 200,000 | a sum of every row's kind | 340 [315, 346] | 328 [321, 331] | 331 [312, 338] | 0.964 | 0.974 | 1.010 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 184 [174, 193] | 176 [172, 184] | 181 [174, 188] | 0.958 | 0.985 | 1.028 |
| resident | 64 B | 200,000 | projected to its title | 282 [258, 284] | 270 [261, 282] | 271 [228, 292] | 0.960 | 0.961 | 1.002 |
| resident | 64 B | 200,000 | rows | 341 [333, 350] | 329 [324, 337] | 336 [323, 342] | 0.964 | 0.987 | 1.023 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 523 [521, 535] | 502 [486, 532] | 528 [516, 544] | 0.959 | 1.009 | 1.053 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 251 [246, 266] | 240 [211, 262] | 251 [244, 256] | 0.955 | 0.999 | 1.045 |
| resident | 1000 B | 50,000 | projected to its title | 337 [329, 355] | 330 [289, 365] | 349 [337, 376] | 0.980 | 1.038 | 1.060 |
| resident | 1000 B | 50,000 | rows | 490 [485, 497] | 479 [456, 505] | 494 [473, 512] | 0.976 | 1.007 | 1.032 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 446 [414, 468] | 442 [406, 451] | 425 [401, 457] | 0.992 | 0.953 | 0.960 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 195 [184, 198] | 188 [183, 201] | 185 [180, 199] | 0.968 | 0.952 | 0.984 |
| resident | 1000 B | 200,000 | projected to its title | 280 [246, 293] | 274 [266, 284] | 283 [258, 294] | 0.981 | 1.012 | 1.031 |
| resident | 1000 B | 200,000 | rows | 474 [453, 488] | 449 [441, 479] | 440 [428, 486] | 0.948 | 0.930 | 0.981 |

### Merge polls a walk

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 1.000 (disjoint) | 1.000 | 1.000 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 64 B | 200,000 | projected to its title | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 64 B | 200,000 | rows | 2.05 [2.04, 2.05] | 2.05 [2.05, 2.05] | 2.05 [2.04, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 2.06 [2.06, 2.07] | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 0.999 | 0.999 | 1.000 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 2.06 [2.06, 2.07] | 2.06 [2.06, 2.07] | 2.06 [2.06, 2.06] | 0.999 | 0.998 | 0.999 |
| archived | 1000 B | 50,000 | projected to its title | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 0.998 | 0.997 | 0.999 |
| archived | 1000 B | 50,000 | rows | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 2.06 [2.05, 2.06] | 0.999 | 0.999 | 1.000 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 3.98 [3.96, 4.00] | 4.03 [4.01, 4.04] | 4.00 [3.98, 4.01] | 1.012 (disjoint) | 1.004 | 0.993 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 3.97 [3.96, 3.99] | 4.02 [4.00, 4.03] | 4.00 [3.98, 4.01] | 1.012 (disjoint) | 1.008 | 0.996 |
| archived | 1000 B | 200,000 | projected to its title | 3.90 [3.89, 3.91] | 3.95 [3.94, 3.95] | 3.94 [3.92, 3.96] | 1.012 (disjoint) | 1.009 (disjoint) | 0.997 |
| archived | 1000 B | 200,000 | rows | 3.89 [3.88, 3.90] | 3.93 [3.91, 3.94] | 3.91 [3.91, 3.92] | 1.010 (disjoint) | 1.004 (disjoint) | 0.995 |
| resident | 64 B | 200,000 | a sum of every row's kind | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | projected to its title | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | rows | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 2.01 [2.01, 2.01] | 2.01 [2.00, 2.01] | 2.01 [2.01, 2.01] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | projected to its title | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | rows | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.01] | 2.00 [2.00, 2.01] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 2.09 [2.08, 2.09] | 2.08 [2.08, 2.09] | 2.08 [2.08, 2.09] | 0.997 | 0.996 | 0.999 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 2.07 [2.07, 2.07] | 2.07 [2.07, 2.07] | 2.07 [2.07, 2.07] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | projected to its title | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | rows | 2.08 [2.07, 2.09] | 2.07 [2.07, 2.08] | 2.07 [2.07, 2.08] | 0.996 | 0.996 | 1.000 |

### Wall time, ms

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 2,075 [2,066, 2,080] | 2,063 [2,047, 2,071] | 2,057 [2,037, 2,093] | 0.994 | 0.991 | 0.997 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 2,083 [2,077, 2,094] | 2,063 [2,053, 2,072] | 2,060 [2,030, 2,103] | 0.990 (disjoint) | 0.989 | 0.999 |
| archived | 64 B | 200,000 | projected to its title | 2,176 [2,160, 2,183] | 2,170 [2,142, 2,191] | 2,180 [2,163, 2,215] | 0.997 | 1.002 | 1.004 |
| archived | 64 B | 200,000 | rows | 2,164 [2,163, 2,198] | 2,184 [2,164, 2,202] | 2,179 [2,150, 2,184] | 1.009 | 1.007 | 0.998 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 2,295 [2,247, 2,322] | 2,290 [2,287, 2,325] | 2,309 [2,278, 2,311] | 0.998 | 1.006 | 1.008 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 2,279 [2,268, 2,324] | 2,307 [2,268, 2,315] | 2,311 [2,274, 2,324] | 1.012 | 1.014 | 1.002 |
| archived | 1000 B | 50,000 | projected to its title | 2,323 [2,281, 2,331] | 2,315 [2,297, 2,334] | 2,337 [2,320, 2,346] | 0.996 | 1.006 | 1.009 |
| archived | 1000 B | 50,000 | rows | 2,306 [2,302, 2,350] | 2,331 [2,326, 2,336] | 2,345 [2,303, 2,358] | 1.011 | 1.017 | 1.006 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 8,006 [7,912, 8,156] | 7,761 [7,724, 7,811] | 7,903 [7,877, 7,976] | 0.969 (disjoint) | 0.987 | 1.018 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 8,147 [8,009, 8,195] | 7,838 [7,821, 7,958] | 7,887 [7,856, 7,987] | 0.962 (disjoint) | 0.968 (disjoint) | 1.006 |
| archived | 1000 B | 200,000 | projected to its title | 8,155 [8,059, 8,174] | 7,877 [7,799, 7,903] | 7,925 [7,782, 8,063] | 0.966 (disjoint) | 0.972 | 1.006 |
| archived | 1000 B | 200,000 | rows | 8,223 [8,107, 8,304] | 7,981 [7,882, 8,048] | 8,063 [7,989, 8,122] | 0.971 (disjoint) | 0.981 | 1.010 |
| resident | 64 B | 200,000 | a sum of every row's kind | 186 [179, 188] | 164 [162, 167] | 159 [153, 162] | 0.881 (disjoint) | 0.852 (disjoint) | 0.967 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 147 [143, 149] | 127 [126, 133] | 124 [121, 127] | 0.867 (disjoint) | 0.845 (disjoint) | 0.975 |
| resident | 64 B | 200,000 | projected to its title | 199 [193, 200] | 178 [174, 181] | 172 [162, 178] | 0.890 (disjoint) | 0.862 (disjoint) | 0.968 |
| resident | 64 B | 200,000 | rows | 223 [221, 226] | 199 [197, 205] | 196 [190, 199] | 0.893 (disjoint) | 0.881 (disjoint) | 0.986 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 86.35 [85.51, 87.42] | 79.91 [78.67, 82.41] | 80.39 [79.58, 81.26] | 0.925 (disjoint) | 0.931 (disjoint) | 1.006 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 70.04 [68.32, 72.21] | 65.16 [63.42, 66.84] | 64.33 [63.88, 65.72] | 0.930 (disjoint) | 0.918 (disjoint) | 0.987 |
| resident | 1000 B | 50,000 | projected to its title | 82.35 [80.53, 84.09] | 76.72 [74.74, 79.50] | 76.72 [75.75, 79.47] | 0.932 (disjoint) | 0.932 (disjoint) | 1.000 |
| resident | 1000 B | 50,000 | rows | 109 [108, 111] | 104 [100, 108] | 104 [101, 106] | 0.948 (disjoint) | 0.953 (disjoint) | 1.005 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 230 [222, 236] | 209 [201, 212] | 197 [192, 206] | 0.908 (disjoint) | 0.857 (disjoint) | 0.944 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 167 [164, 169] | 148 [145, 154] | 139 [137, 143] | 0.886 (disjoint) | 0.834 (disjoint) | 0.941 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 210 [203, 214] | 188 [187, 194] | 184 [178, 188] | 0.893 (disjoint) | 0.875 (disjoint) | 0.981 |
| resident | 1000 B | 200,000 | rows | 315 [309, 322] | 287 [281, 297] | 276 [270, 294] | 0.912 (disjoint) | 0.877 (disjoint) | 0.962 |

### The decision rules on mimalloc

- Side B, rule 1 (merge-cpu-rows-kib): 331 against A's 437, lower, disjoint
- Side B, rule 1 (merge-cpu-archived-kib): 1,508 against A's 1,711, lower, disjoint
- Side B, rule 2 (nothing slower than A beyond its ranges): holds
- Side C, rule 1 (merge-cpu-rows-kib): 295 against A's 437, lower, disjoint
- Side C, rule 1 (merge-cpu-archived-kib): 1,475 against A's 1,711, lower, disjoint
- Side C, rule 2 (nothing slower than A beyond its ranges): holds

## On system


### Merges and wave readers, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 762 [754, 780] | 642 [639, 647] | 593 [580, 596] | 0.843 (disjoint) | 0.778 (disjoint) | 0.923 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 774 [758, 777] | 647 [637, 657] | 598 [587, 609] | 0.837 (disjoint) | 0.772 (disjoint) | 0.923 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 804 [792, 820] | 683 [670, 686] | 628 [621, 639] | 0.850 (disjoint) | 0.781 (disjoint) | 0.918 (disjoint) |
| archived | 64 B | 200,000 | rows | 810 [799, 825] | 672 [669, 693] | 628 [624, 640] | 0.830 (disjoint) | 0.775 (disjoint) | 0.934 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,693 [1,625, 1,707] | 1,546 [1,512, 1,579] | 1,501 [1,495, 1,533] | 0.913 (disjoint) | 0.886 (disjoint) | 0.971 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,717 [1,689, 1,749] | 1,561 [1,539, 1,598] | 1,532 [1,521, 1,567] | 0.909 (disjoint) | 0.892 (disjoint) | 0.981 |
| archived | 1000 B | 50,000 | projected to its title | 1,758 [1,694, 1,778] | 1,613 [1,585, 1,651] | 1,558 [1,530, 1,595] | 0.918 (disjoint) | 0.886 (disjoint) | 0.966 |
| archived | 1000 B | 50,000 | rows | 1,760 [1,735, 1,803] | 1,609 [1,584, 1,642] | 1,594 [1,575, 1,613] | 0.914 (disjoint) | 0.906 (disjoint) | 0.991 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1,703 [1,669, 1,750] | 1,535 [1,516, 1,553] | 1,471 [1,446, 1,483] | 0.901 (disjoint) | 0.863 (disjoint) | 0.958 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1,722 [1,687, 1,757] | 1,544 [1,514, 1,568] | 1,477 [1,450, 1,519] | 0.897 (disjoint) | 0.858 (disjoint) | 0.956 |
| archived | 1000 B | 200,000 | projected to its title | 1,715 [1,686, 1,773] | 1,545 [1,520, 1,593] | 1,513 [1,475, 1,517] | 0.901 (disjoint) | 0.882 (disjoint) | 0.979 (disjoint) |
| archived | 1000 B | 200,000 | rows | 1,721 [1,692, 1,787] | 1,576 [1,564, 1,597] | 1,504 [1,462, 1,544] | 0.915 (disjoint) | 0.874 (disjoint) | 0.954 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 401 [398, 453] | 287 [286, 289] | 256 [255, 260] | 0.715 (disjoint) | 0.639 (disjoint) | 0.893 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 373 [372, 375] | 284 [283, 290] | 258 [257, 260] | 0.762 (disjoint) | 0.692 (disjoint) | 0.907 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 411 [401, 412] | 296 [294, 303] | 272 [269, 274] | 0.721 (disjoint) | 0.662 (disjoint) | 0.918 (disjoint) |
| resident | 64 B | 200,000 | rows | 414 [411, 418] | 297 [293, 299] | 268 [263, 270] | 0.719 (disjoint) | 0.647 (disjoint) | 0.900 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 560 [554, 564] | 449 [446, 452] | 416 [406, 420] | 0.802 (disjoint) | 0.743 (disjoint) | 0.926 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 542 [539, 544] | 443 [442, 449] | 414 [403, 423] | 0.817 (disjoint) | 0.764 (disjoint) | 0.935 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 567 [564, 575] | 457 [452, 461] | 427 [420, 435] | 0.806 (disjoint) | 0.753 (disjoint) | 0.934 (disjoint) |
| resident | 1000 B | 50,000 | rows | 573 [569, 575] | 456 [455, 460] | 425 [418, 434] | 0.795 (disjoint) | 0.742 (disjoint) | 0.933 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 436 [430, 441] | 323 [318, 326] | 283 [278, 291] | 0.741 (disjoint) | 0.650 (disjoint) | 0.878 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 407 [398, 410] | 323 [315, 327] | 285 [284, 287] | 0.794 (disjoint) | 0.701 (disjoint) | 0.883 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 439 [430, 445] | 330 [324, 334] | 297 [288, 297] | 0.752 (disjoint) | 0.675 (disjoint) | 0.899 (disjoint) |
| resident | 1000 B | 200,000 | rows | 447 [446, 449] | 330 [325, 334] | 295 [294, 298] | 0.738 (disjoint) | 0.660 (disjoint) | 0.894 (disjoint) |

### Merges alone, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 600 [594, 611] | 481 [476, 484] | 428 [421, 433] | 0.801 (disjoint) | 0.712 (disjoint) | 0.890 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 609 [597, 611] | 483 [474, 491] | 431 [424, 439] | 0.794 (disjoint) | 0.708 (disjoint) | 0.892 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 626 [617, 636] | 504 [493, 507] | 451 [445, 456] | 0.806 (disjoint) | 0.720 (disjoint) | 0.894 (disjoint) |
| archived | 64 B | 200,000 | rows | 631 [623, 641] | 498 [495, 515] | 450 [448, 460] | 0.790 (disjoint) | 0.714 (disjoint) | 0.903 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,011 [973, 1,021] | 879 [855, 894] | 837 [826, 851] | 0.869 (disjoint) | 0.828 (disjoint) | 0.953 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,023 [1,009, 1,045] | 888 [879, 909] | 852 [843, 870] | 0.868 (disjoint) | 0.833 (disjoint) | 0.960 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 1,053 [1,020, 1,065] | 923 [907, 944] | 870 [852, 891] | 0.876 (disjoint) | 0.826 (disjoint) | 0.943 (disjoint) |
| archived | 1000 B | 50,000 | rows | 1,055 [1,039, 1,082] | 921 [905, 936] | 884 [874, 899] | 0.873 (disjoint) | 0.838 (disjoint) | 0.960 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 952 [932, 974] | 784 [776, 798] | 724 [713, 736] | 0.824 (disjoint) | 0.761 (disjoint) | 0.923 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 960 [940, 983] | 784 [773, 796] | 723 [714, 740] | 0.817 (disjoint) | 0.754 (disjoint) | 0.923 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 957 [937, 987] | 789 [776, 813] | 740 [724, 743] | 0.825 (disjoint) | 0.774 (disjoint) | 0.938 (disjoint) |
| archived | 1000 B | 200,000 | rows | 959 [942, 998] | 806 [798, 813] | 743 [723, 758] | 0.840 (disjoint) | 0.774 (disjoint) | 0.922 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 401 [398, 453] | 287 [286, 289] | 256 [255, 260] | 0.715 (disjoint) | 0.639 (disjoint) | 0.893 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 373 [372, 375] | 284 [283, 290] | 258 [257, 260] | 0.762 (disjoint) | 0.692 (disjoint) | 0.907 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 411 [401, 412] | 296 [294, 303] | 272 [269, 274] | 0.721 (disjoint) | 0.662 (disjoint) | 0.918 (disjoint) |
| resident | 64 B | 200,000 | rows | 414 [411, 418] | 297 [293, 299] | 268 [263, 270] | 0.719 (disjoint) | 0.647 (disjoint) | 0.900 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 560 [554, 564] | 449 [446, 452] | 416 [406, 420] | 0.802 (disjoint) | 0.743 (disjoint) | 0.926 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 542 [539, 544] | 443 [442, 449] | 414 [403, 423] | 0.817 (disjoint) | 0.764 (disjoint) | 0.935 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 567 [564, 575] | 457 [452, 461] | 427 [420, 435] | 0.806 (disjoint) | 0.753 (disjoint) | 0.934 (disjoint) |
| resident | 1000 B | 50,000 | rows | 573 [569, 575] | 456 [455, 460] | 425 [418, 434] | 0.795 (disjoint) | 0.742 (disjoint) | 0.933 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 436 [430, 441] | 323 [318, 326] | 283 [278, 291] | 0.741 (disjoint) | 0.650 (disjoint) | 0.878 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 407 [398, 410] | 323 [315, 327] | 285 [284, 287] | 0.794 (disjoint) | 0.701 (disjoint) | 0.883 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 439 [430, 445] | 330 [324, 334] | 297 [288, 297] | 0.752 (disjoint) | 0.675 (disjoint) | 0.899 (disjoint) |
| resident | 1000 B | 200,000 | rows | 447 [446, 449] | 330 [325, 334] | 295 [294, 298] | 0.738 (disjoint) | 0.660 (disjoint) | 0.894 (disjoint) |

### Wave readers, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 162 [160, 169] | 163 [161, 163] | 164 [159, 166] | 1.003 | 1.010 | 1.007 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 165 [161, 167] | 164 [161, 167] | 166 [163, 170] | 0.998 | 1.010 | 1.013 |
| archived | 64 B | 200,000 | projected to its title | 178 [175, 184] | 178 [177, 181] | 178 [175, 182] | 1.001 | 0.996 | 0.995 |
| archived | 64 B | 200,000 | rows | 179 [176, 183] | 174 [173, 178] | 178 [177, 180] | 0.974 | 0.992 | 1.019 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 682 [652, 685] | 667 [659, 684] | 667 [663, 682] | 0.979 | 0.978 | 0.999 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 688 [681, 696] | 673 [661, 690] | 682 [674, 696] | 0.978 | 0.991 | 1.013 |
| archived | 1000 B | 50,000 | projected to its title | 705 [674, 713] | 690 [678, 707] | 689 [677, 706] | 0.979 | 0.977 | 0.998 |
| archived | 1000 B | 50,000 | rows | 706 [697, 720] | 689 [679, 706] | 710 [701, 714] | 0.975 | 1.005 | 1.031 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 752 [738, 778] | 748 [738, 762] | 745 [733, 753] | 0.995 | 0.990 | 0.995 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 763 [748, 774] | 758 [739, 775] | 754 [735, 776] | 0.993 | 0.989 | 0.996 |
| archived | 1000 B | 200,000 | projected to its title | 759 [749, 786] | 758 [742, 779] | 768 [751, 775] | 0.999 | 1.012 | 1.013 |
| archived | 1000 B | 200,000 | rows | 761 [751, 789] | 771 [767, 784] | 761 [739, 785] | 1.013 | 1.000 | 0.987 |
| resident | 64 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 64 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 50,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |
| resident | 1000 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.000 | 0.000 | 0.000 |

### The shard's cpu, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 1,904 [1,886, 1,938] | 1,766 [1,752, 1,791] | 1,734 [1,714, 1,735] | 0.927 (disjoint) | 0.911 (disjoint) | 0.982 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 1,938 [1,902, 1,942] | 1,792 [1,768, 1,818] | 1,758 [1,737, 1,770] | 0.925 (disjoint) | 0.907 (disjoint) | 0.981 |
| archived | 64 B | 200,000 | projected to its title | 2,177 [2,145, 2,211] | 2,039 [1,992, 2,058] | 1,983 [1,975, 2,014] | 0.937 (disjoint) | 0.911 (disjoint) | 0.973 |
| archived | 64 B | 200,000 | rows | 2,179 [2,142, 2,205] | 1,985 [1,984, 2,057] | 1,977 [1,955, 2,006] | 0.911 (disjoint) | 0.907 (disjoint) | 0.996 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 6,502 [6,340, 6,546] | 6,294 [6,153, 6,359] | 6,245 [6,236, 6,346] | 0.968 | 0.961 | 0.992 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 6,578 [6,551, 6,587] | 6,338 [6,271, 6,445] | 6,350 [6,316, 6,428] | 0.963 (disjoint) | 0.965 (disjoint) | 1.002 |
| archived | 1000 B | 50,000 | projected to its title | 6,883 [6,681, 6,909] | 6,639 [6,565, 6,741] | 6,584 [6,510, 6,722] | 0.965 | 0.957 | 0.992 |
| archived | 1000 B | 50,000 | rows | 7,191 [7,159, 7,286] | 6,883 [6,775, 7,033] | 7,003 [6,912, 7,062] | 0.957 (disjoint) | 0.974 (disjoint) | 1.017 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 4,999 [4,900, 5,078] | 4,792 [4,741, 4,839] | 4,715 [4,678, 4,751] | 0.959 (disjoint) | 0.943 (disjoint) | 0.984 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 5,050 [4,981, 5,120] | 4,822 [4,743, 4,896] | 4,758 [4,697, 4,853] | 0.955 (disjoint) | 0.942 (disjoint) | 0.987 |
| archived | 1000 B | 200,000 | projected to its title | 5,197 [5,143, 5,355] | 5,001 [4,917, 5,124] | 5,026 [4,941, 5,039] | 0.962 (disjoint) | 0.967 (disjoint) | 1.005 |
| archived | 1000 B | 200,000 | rows | 5,457 [5,378, 5,679] | 5,321 [5,290, 5,421] | 5,216 [5,135, 5,375] | 0.975 | 0.956 (disjoint) | 0.980 |
| resident | 64 B | 200,000 | a sum of every row's kind | 951 [927, 1,017] | 826 [820, 843] | 799 [782, 813] | 0.868 (disjoint) | 0.840 (disjoint) | 0.967 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 738 [731, 742] | 640 [635, 656] | 621 [614, 623] | 0.867 (disjoint) | 0.841 (disjoint) | 0.970 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 1,047 [1,005, 1,053] | 911 [907, 932] | 892 [884, 907] | 0.870 (disjoint) | 0.852 (disjoint) | 0.979 |
| resident | 64 B | 200,000 | rows | 1,115 [1,103, 1,125] | 980 [967, 992] | 960 [933, 961] | 0.879 (disjoint) | 0.861 (disjoint) | 0.979 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 1,753 [1,741, 1,762] | 1,635 [1,621, 1,644] | 1,592 [1,568, 1,598] | 0.932 (disjoint) | 0.908 (disjoint) | 0.974 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 1,418 [1,408, 1,421] | 1,321 [1,313, 1,333] | 1,280 [1,263, 1,294] | 0.932 (disjoint) | 0.903 (disjoint) | 0.969 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 1,716 [1,711, 1,730] | 1,608 [1,595, 1,616] | 1,567 [1,550, 1,596] | 0.937 (disjoint) | 0.914 (disjoint) | 0.975 |
| resident | 1000 B | 50,000 | rows | 2,067 [2,059, 2,082] | 1,964 [1,961, 1,989] | 1,918 [1,914, 1,934] | 0.950 (disjoint) | 0.928 (disjoint) | 0.977 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 1,158 [1,128, 1,173] | 1,036 [1,004, 1,054] | 967 [946, 1,015] | 0.895 (disjoint) | 0.835 (disjoint) | 0.933 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 823 [790, 829] | 727 [710, 741] | 687 [675, 706] | 0.883 (disjoint) | 0.835 (disjoint) | 0.946 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 1,084 [1,031, 1,091] | 971 [940, 982] | 917 [873, 937] | 0.896 (disjoint) | 0.846 (disjoint) | 0.945 (disjoint) |
| resident | 1000 B | 200,000 | rows | 1,483 [1,463, 1,501] | 1,320 [1,291, 1,357] | 1,315 [1,258, 1,324] | 0.890 (disjoint) | 0.887 (disjoint) | 0.996 |

### The client's cpu, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 7.74 [7.31, 8.49] | 8.01 [7.46, 8.25] | 7.84 [7.36, 8.61] | 1.036 | 1.013 | 0.979 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 9.87 [9.43, 10.04] | 10.00 [9.72, 10.94] | 10.50 [9.89, 10.68] | 1.013 | 1.064 | 1.051 |
| archived | 64 B | 200,000 | projected to its title | 180 [173, 184] | 179 [165, 185] | 180 [170, 186] | 0.992 | 1.001 | 1.009 |
| archived | 64 B | 200,000 | rows | 243 [227, 243] | 229 [227, 246] | 239 [233, 244] | 0.944 | 0.985 | 1.043 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 55.98 [50.95, 56.98] | 54.06 [45.03, 56.39] | 52.91 [51.94, 56.59] | 0.966 | 0.945 | 0.979 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 63.09 [62.70, 64.73] | 59.37 [57.49, 62.76] | 61.25 [60.68, 62.71] | 0.941 | 0.971 | 1.032 |
| archived | 1000 B | 50,000 | projected to its title | 263 [223, 268] | 249 [225, 261] | 240 [221, 266] | 0.948 | 0.914 | 0.964 |
| archived | 1000 B | 50,000 | rows | 579 [576, 586] | 539 [517, 594] | 571 [548, 583] | 0.931 | 0.986 | 1.059 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 48.10 [45.32, 49.46] | 47.99 [47.19, 51.10] | 48.00 [45.95, 48.28] | 0.998 | 0.998 | 1.000 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 55.26 [54.26, 57.03] | 53.67 [52.60, 56.89] | 53.05 [52.60, 56.92] | 0.971 | 0.960 | 0.988 |
| archived | 1000 B | 200,000 | projected to its title | 221 [214, 243] | 214 [200, 246] | 226 [215, 230] | 0.970 | 1.022 | 1.054 |
| archived | 1000 B | 200,000 | rows | 507 [494, 553] | 514 [511, 551] | 506 [486, 555] | 1.013 | 0.997 | 0.985 |
| resident | 64 B | 200,000 | a sum of every row's kind | 6.45 [5.43, 7.11] | 6.12 [5.36, 6.67] | 6.61 [6.43, 7.12] | 0.949 | 1.025 | 1.079 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 9.14 [8.77, 9.59] | 8.12 [7.66, 8.79] | 8.83 [8.15, 9.46] | 0.889 | 0.966 | 1.087 |
| resident | 64 B | 200,000 | projected to its title | 75.74 [74.74, 77.99] | 74.75 [74.33, 75.68] | 75.04 [74.60, 75.17] | 0.987 | 0.991 | 1.004 |
| resident | 64 B | 200,000 | rows | 118 [117, 118] | 115 [114, 116] | 115 [113, 116] | 0.978 (disjoint) | 0.979 (disjoint) | 1.001 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 56.25 [55.77, 61.07] | 58.84 [58.43, 63.52] | 56.38 [53.02, 65.07] | 1.046 | 1.002 | 0.958 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 64.10 [61.29, 68.03] | 67.25 [64.28, 68.84] | 66.21 [63.25, 73.90] | 1.049 | 1.033 | 0.985 |
| resident | 1000 B | 50,000 | projected to its title | 131 [121, 134] | 125 [121, 129] | 121 [119, 126] | 0.960 | 0.929 | 0.968 |
| resident | 1000 B | 50,000 | rows | 353 [346, 372] | 343 [323, 366] | 356 [350, 367] | 0.972 | 1.008 | 1.037 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 34.26 [33.38, 34.93] | 35.06 [33.24, 35.34] | 33.70 [32.90, 35.16] | 1.023 | 0.984 | 0.961 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 38.80 [35.43, 41.69] | 39.47 [37.50, 40.94] | 38.33 [35.55, 39.63] | 1.017 | 0.988 | 0.971 |
| resident | 1000 B | 200,000 | projected to its title | 83.89 [80.92, 86.26] | 82.27 [80.59, 84.66] | 80.76 [79.56, 81.82] | 0.981 | 0.963 | 0.982 |
| resident | 1000 B | 200,000 | rows | 270 [264, 273] | 255 [247, 267] | 258 [244, 267] | 0.944 | 0.955 | 1.011 |

### Tasks, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 63.77 [61.77, 65.58] | 56.04 [55.48, 57.52] | 55.83 [54.34, 56.22] | 0.879 (disjoint) | 0.875 (disjoint) | 0.996 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 76.04 [74.16, 76.47] | 67.29 [64.90, 68.47] | 67.53 [65.76, 68.41] | 0.885 (disjoint) | 0.888 (disjoint) | 1.004 |
| archived | 64 B | 200,000 | projected to its title | 129 [125, 132] | 121 [117, 123] | 120 [117, 125] | 0.938 (disjoint) | 0.927 | 0.989 |
| archived | 64 B | 200,000 | rows | 111 [109, 112] | 101 [97.69, 104] | 102 [99.40, 103] | 0.913 (disjoint) | 0.920 (disjoint) | 1.008 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 168 [166, 172] | 162 [154, 169] | 159 [155, 166] | 0.964 | 0.941 | 0.976 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 201 [198, 204] | 192 [185, 199] | 193 [182, 199] | 0.955 | 0.958 | 1.002 |
| archived | 1000 B | 50,000 | projected to its title | 285 [274, 289] | 274 [265, 277] | 275 [263, 283] | 0.963 | 0.966 | 1.003 |
| archived | 1000 B | 50,000 | rows | 381 [370, 384] | 352 [332, 370] | 367 [364, 377] | 0.924 | 0.962 | 1.041 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 114 [112, 116] | 102 [97.56, 104] | 101 [99.25, 103] | 0.889 (disjoint) | 0.880 (disjoint) | 0.990 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 133 [131, 134] | 117 [112, 121] | 116 [112, 118] | 0.879 (disjoint) | 0.872 (disjoint) | 0.992 |
| archived | 1000 B | 200,000 | projected to its title | 203 [200, 215] | 193 [186, 196] | 192 [185, 194] | 0.947 (disjoint) | 0.946 (disjoint) | 0.999 |
| archived | 1000 B | 200,000 | rows | 256 [247, 281] | 248 [238, 262] | 240 [224, 264] | 0.967 | 0.936 | 0.968 |
| resident | 64 B | 200,000 | a sum of every row's kind | 79.11 [77.64, 79.55] | 70.87 [69.83, 71.32] | 70.52 [69.53, 71.22] | 0.896 (disjoint) | 0.891 (disjoint) | 0.995 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 41.50 [41.07, 43.07] | 41.17 [41.04, 41.56] | 40.96 [40.47, 41.63] | 0.992 | 0.987 | 0.995 |
| resident | 64 B | 200,000 | projected to its title | 90.64 [88.42, 91.34] | 81.74 [81.36, 82.18] | 81.04 [80.14, 82.25] | 0.902 (disjoint) | 0.894 (disjoint) | 0.991 |
| resident | 64 B | 200,000 | rows | 114 [113, 115] | 105 [104, 105] | 104 [104, 105] | 0.917 (disjoint) | 0.915 (disjoint) | 0.998 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 167 [162, 168] | 160 [156, 160] | 160 [159, 163] | 0.959 (disjoint) | 0.957 | 0.998 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 119 [118, 120] | 118 [117, 119] | 115 [114, 119] | 0.994 | 0.971 | 0.977 |
| resident | 1000 B | 50,000 | projected to its title | 171 [169, 173] | 168 [164, 169] | 164 [162, 168] | 0.985 (disjoint) | 0.963 (disjoint) | 0.977 |
| resident | 1000 B | 50,000 | rows | 272 [270, 276] | 271 [265, 275] | 268 [267, 269] | 0.999 | 0.987 (disjoint) | 0.988 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 97.18 [95.76, 97.40] | 92.76 [90.77, 97.11] | 89.72 [88.84, 94.14] | 0.955 | 0.923 (disjoint) | 0.967 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 43.41 [42.57, 43.88] | 43.90 [43.62, 44.06] | 42.55 [42.26, 43.59] | 1.011 | 0.980 | 0.969 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 89.62 [87.45, 90.94] | 83.50 [81.69, 83.98] | 81.09 [79.97, 81.58] | 0.932 (disjoint) | 0.905 (disjoint) | 0.971 (disjoint) |
| resident | 1000 B | 200,000 | rows | 170 [164, 173] | 158 [155, 164] | 159 [154, 163] | 0.933 (disjoint) | 0.939 (disjoint) | 1.007 |

### Loop steps, ns a row

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 9.93 [9.36, 10.44] | 9.82 [9.21, 10.61] | 10.26 [10.14, 10.78] | 0.989 | 1.034 | 1.045 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 10.02 [9.28, 10.35] | 10.13 [9.42, 10.82] | 10.44 [9.84, 10.97] | 1.011 | 1.041 | 1.030 |
| archived | 64 B | 200,000 | projected to its title | 12.99 [12.66, 13.44] | 12.79 [12.22, 13.47] | 13.05 [12.46, 13.53] | 0.985 | 1.005 | 1.021 |
| archived | 64 B | 200,000 | rows | 12.96 [12.10, 13.31] | 12.07 [11.82, 13.20] | 13.14 [12.45, 13.36] | 0.931 | 1.013 | 1.088 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 43.01 [38.57, 43.65] | 41.05 [36.72, 42.97] | 41.36 [40.05, 44.08] | 0.954 | 0.962 | 1.008 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 43.45 [43.12, 44.00] | 40.77 [38.25, 44.57] | 42.53 [41.16, 44.82] | 0.938 | 0.979 | 1.043 |
| archived | 1000 B | 50,000 | projected to its title | 45.01 [40.44, 46.20] | 43.64 [41.78, 46.41] | 43.23 [41.28, 47.05] | 0.970 | 0.960 | 0.991 |
| archived | 1000 B | 50,000 | rows | 45.38 [45.00, 45.65] | 42.37 [40.14, 45.78] | 46.10 [43.67, 46.64] | 0.934 | 1.016 | 1.088 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 15.91 [14.69, 16.41] | 15.07 [14.49, 16.73] | 15.39 [14.10, 16.48] | 0.948 | 0.968 | 1.021 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 15.79 [14.76, 16.55] | 14.88 [13.76, 16.81] | 15.23 [14.33, 16.96] | 0.942 | 0.964 | 1.024 |
| archived | 1000 B | 200,000 | projected to its title | 16.94 [16.55, 18.29] | 16.20 [15.64, 18.82] | 17.86 [17.05, 18.08] | 0.956 | 1.054 | 1.103 |
| archived | 1000 B | 200,000 | rows | 16.60 [15.76, 18.47] | 16.87 [16.54, 18.31] | 17.01 [15.97, 18.90] | 1.016 | 1.025 | 1.008 |
| resident | 64 B | 200,000 | a sum of every row's kind | 338 [321, 350] | 335 [330, 347] | 338 [323, 347] | 0.991 | 0.999 | 1.008 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 188 [184, 189] | 182 [180, 188] | 186 [182, 190] | 0.971 | 0.989 | 1.019 |
| resident | 64 B | 200,000 | projected to its title | 322 [298, 327] | 314 [312, 325] | 320 [311, 328] | 0.975 | 0.994 | 1.019 |
| resident | 64 B | 200,000 | rows | 350 [343, 356] | 345 [337, 353] | 350 [336, 353] | 0.985 | 1.001 | 1.016 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 536 [529, 541] | 528 [520, 532] | 524 [514, 532] | 0.986 | 0.978 | 0.991 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 264 [260, 266] | 265 [259, 271] | 259 [257, 266] | 1.001 | 0.982 | 0.981 |
| resident | 1000 B | 50,000 | projected to its title | 403 [397, 406] | 407 [390, 414] | 401 [393, 412] | 1.011 | 0.994 | 0.983 |
| resident | 1000 B | 50,000 | rows | 485 [482, 501] | 495 [487, 514] | 486 [477, 491] | 1.021 | 1.002 | 0.982 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 448 [429, 459] | 445 [425, 456] | 419 [413, 451] | 0.993 | 0.935 | 0.941 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 203 [188, 207] | 193 [188, 204] | 193 [186, 199] | 0.951 | 0.952 | 1.001 |
| resident | 1000 B | 200,000 | projected to its title | 311 [278, 313] | 314 [295, 320] | 299 [271, 315] | 1.009 | 0.959 | 0.951 |
| resident | 1000 B | 200,000 | rows | 460 [449, 468] | 435 [414, 459] | 452 [417, 458] | 0.944 | 0.983 | 1.041 |

### Merge polls a walk

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 64 B | 200,000 | projected to its title | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 64 B | 200,000 | rows | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 2.05 [2.04, 2.05] | 1.000 | 1.000 | 1.000 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.07] | 2.06 [2.06, 2.07] | 1.001 | 1.001 | 0.999 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.07] | 2.06 [2.06, 2.07] | 1.001 | 1.001 | 1.000 |
| archived | 1000 B | 50,000 | projected to its title | 2.06 [2.06, 2.06] | 2.06 [2.05, 2.06] | 2.06 [2.06, 2.06] | 1.000 | 1.000 | 1.000 |
| archived | 1000 B | 50,000 | rows | 2.06 [2.06, 2.06] | 2.06 [2.05, 2.06] | 2.06 [2.05, 2.06] | 1.000 | 1.000 | 1.000 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 3.98 [3.95, 3.98] | 3.99 [3.98, 4.01] | 4.00 [3.99, 4.01] | 1.003 | 1.006 (disjoint) | 1.003 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 3.97 [3.94, 3.98] | 3.98 [3.97, 4.00] | 3.99 [3.97, 4.00] | 1.003 | 1.005 | 1.002 |
| archived | 1000 B | 200,000 | projected to its title | 3.90 [3.87, 3.91] | 3.91 [3.90, 3.94] | 3.92 [3.91, 3.92] | 1.002 | 1.003 | 1.001 |
| archived | 1000 B | 200,000 | rows | 3.90 [3.87, 3.90] | 3.90 [3.89, 3.92] | 3.91 [3.89, 3.92] | 1.001 | 1.003 | 1.002 |
| resident | 64 B | 200,000 | a sum of every row's kind | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | projected to its title | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 64 B | 200,000 | rows | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 2.03 [2.03, 2.03] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.01] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | projected to its title | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 50,000 | rows | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 2.00 [2.00, 2.00] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 2.08 [2.07, 2.08] | 2.08 [2.07, 2.08] | 2.07 [2.07, 2.08] | 0.999 | 0.996 | 0.998 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 2.07 [2.07, 2.07] | 2.07 [2.07, 2.07] | 2.07 [2.07, 2.07] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | projected to its title | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 2.06 [2.06, 2.06] | 1.000 | 1.000 | 1.000 |
| resident | 1000 B | 200,000 | rows | 2.07 [2.07, 2.07] | 2.07 [2.06, 2.07] | 2.07 [2.06, 2.07] | 0.998 | 0.999 | 1.001 |

### Wall time, ms

| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 2,061 [2,049, 2,104] | 2,058 [2,033, 2,087] | 2,074 [2,065, 2,077] | 0.999 | 1.006 | 1.008 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 2,079 [2,041, 2,088] | 2,073 [2,040, 2,096] | 2,082 [2,067, 2,096] | 0.997 | 1.001 | 1.004 |
| archived | 64 B | 200,000 | projected to its title | 2,201 [2,179, 2,234] | 2,196 [2,163, 2,216] | 2,196 [2,178, 2,212] | 0.998 | 0.998 | 1.000 |
| archived | 64 B | 200,000 | rows | 2,212 [2,189, 2,243] | 2,175 [2,166, 2,227] | 2,208 [2,193, 2,219] | 0.983 | 0.998 | 1.015 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 2,319 [2,279, 2,336] | 2,298 [2,265, 2,314] | 2,294 [2,290, 2,323] | 0.991 | 0.989 | 0.998 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 2,325 [2,323, 2,327] | 2,300 [2,277, 2,326] | 2,309 [2,300, 2,333] | 0.989 | 0.993 | 1.004 |
| archived | 1000 B | 50,000 | projected to its title | 2,355 [2,302, 2,364] | 2,328 [2,316, 2,350] | 2,326 [2,303, 2,363] | 0.989 | 0.988 | 0.999 |
| archived | 1000 B | 50,000 | rows | 2,366 [2,362, 2,387] | 2,335 [2,314, 2,365] | 2,364 [2,342, 2,382] | 0.987 | 0.999 | 1.013 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 8,125 [8,024, 8,250] | 7,983 [7,920, 8,065] | 7,951 [7,907, 7,985] | 0.983 | 0.979 (disjoint) | 0.996 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 8,147 [8,064, 8,245] | 7,988 [7,889, 8,109] | 7,963 [7,904, 8,089] | 0.980 | 0.977 | 0.997 |
| archived | 1000 B | 200,000 | projected to its title | 8,155 [8,095, 8,346] | 8,040 [7,948, 8,173] | 8,099 [8,041, 8,140] | 0.986 | 0.993 | 1.007 |
| archived | 1000 B | 200,000 | rows | 8,187 [8,119, 8,410] | 8,133 [8,092, 8,230] | 8,068 [8,010, 8,227] | 0.993 | 0.986 | 0.992 |
| resident | 64 B | 200,000 | a sum of every row's kind | 193 [187, 206] | 168 [166, 171] | 162 [159, 165] | 0.870 (disjoint) | 0.842 (disjoint) | 0.968 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 150 [149, 151] | 130 [129, 134] | 127 [125, 127] | 0.869 (disjoint) | 0.843 (disjoint) | 0.971 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 220 [212, 222] | 193 [192, 197] | 189 [187, 192] | 0.875 (disjoint) | 0.859 (disjoint) | 0.982 |
| resident | 64 B | 200,000 | rows | 241 [238, 243] | 214 [211, 216] | 210 [204, 210] | 0.887 (disjoint) | 0.870 (disjoint) | 0.981 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 89.04 [88.45, 89.47] | 83.16 [82.43, 83.66] | 81.03 [79.75, 81.27] | 0.934 (disjoint) | 0.910 (disjoint) | 0.974 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 72.31 [71.83, 72.53] | 67.52 [67.06, 68.29] | 65.48 [64.53, 66.15] | 0.934 (disjoint) | 0.906 (disjoint) | 0.970 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 89.09 [88.92, 89.76] | 83.43 [82.74, 83.85] | 81.53 [80.51, 82.85] | 0.936 (disjoint) | 0.915 (disjoint) | 0.977 |
| resident | 1000 B | 50,000 | rows | 112 [111, 113] | 106 [105, 108] | 104 [103, 105] | 0.948 (disjoint) | 0.928 (disjoint) | 0.979 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 237 [231, 240] | 213 [206, 216] | 199 [195, 209] | 0.898 (disjoint) | 0.838 (disjoint) | 0.934 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 170 [164, 171] | 151 [148, 154] | 143 [140, 147] | 0.885 (disjoint) | 0.839 (disjoint) | 0.948 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 227 [216, 229] | 204 [198, 207] | 194 [185, 197] | 0.899 (disjoint) | 0.851 (disjoint) | 0.947 (disjoint) |
| resident | 1000 B | 200,000 | rows | 322 [319, 327] | 288 [281, 297] | 287 [275, 289] | 0.894 (disjoint) | 0.892 (disjoint) | 0.998 |

### The decision rules on system

- Side B, rule 1 (merge-cpu-rows-kib): 330 against A's 447, lower, disjoint
- Side B, rule 1 (merge-cpu-archived-kib): 1,576 against A's 1,721, lower, disjoint
- Side B, rule 2 (nothing slower than A beyond its ranges): holds
- Side C, rule 1 (merge-cpu-rows-kib): 295 against A's 447, lower, disjoint
- Side C, rule 1 (merge-cpu-archived-kib): 1,504 against A's 1,721, lower, disjoint
- Side C, rule 2 (nothing slower than A beyond its ranges): holds
