# O212's profiles: the thread clock's share

Written by `clock-share.py` from what O189's `perf-groups.py` read of each side's profile (`perf.sh`, one whole run of `what_a_merge_costs` a side, `../shoal-benchmarks/shoal-spike-scan/results/o212/profile`). The clock syscall's kernel cycles are split by whose they were: a page part's polls (F157, under "other" and "reader") and a loop step's (F130, under "encode" and "capture"); the user side is the merge's and the readers' "clock" groups.

| Table and state | Side | Shard, G | Clock syscall, pages' polls (other, reader), M | Clock syscall, F130's steps (encode, capture), M | Clock, user, M | Clock in all, share of the shard |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| archived, items of 64 B, 200,000 rows | A | 14.70 | 446 | 16 | 53 | 3.5% |
| archived, items of 64 B, 200,000 rows | B | 13.27 | 0 | 22 | 15 | 0.3% |
| resident, items of 64 B, 200,000 rows | A | 9.40 | 363 | 172 | 0 | 5.7% |
| resident, items of 64 B, 200,000 rows | B | 8.51 | 0 | 176 | 0 | 2.1% |
| archived, items of 1000 B, 50,000 rows | A | 7.14 | 388 | 17 | 54 | 6.4% |
| archived, items of 1000 B, 50,000 rows | B | 6.26 | 0 | 11 | 13 | 0.4% |
| resident, items of 1000 B, 50,000 rows | A | 4.40 | 339 | 113 | 0 | 10.3% |
| resident, items of 1000 B, 50,000 rows | B | 3.61 | 0 | 99 | 0 | 2.7% |
| archived, items of 1000 B, 200,000 rows | A | 25.38 | 668 | 0 | 159 | 3.3% |
| archived, items of 1000 B, 200,000 rows | B | 24.03 | 0 | 0 | 65 | 0.3% |
| resident, items of 1000 B, 200,000 rows | A | 11.48 | 382 | 160 | 0 | 4.7% |
| resident, items of 1000 B, 200,000 rows | B | 10.51 | 0 | 205 | 10 | 2.1% |
