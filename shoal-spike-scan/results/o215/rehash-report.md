# O215's rehashes: rehash

`SIDES=on DEPTHS=256 ROUNDS=1 NAME=rehash sh shoal-spike-scan/results/o215/inproc.sh` at `d244f07a`, with
`o215-rehash.bt` on the harness's binary, read by `python3 -I shoal-spike-scan/results/o215/rehash-report.py <inproc> rehash`.
The data is `../shoal-benchmarks/shoal-spike-scan/results/o215/inproc/rehash.out` and `rehash.jsonl`.

156 rehashes past 200 µs over 1 run(s).

| Table | Past 200 µs | Past 1 ms | Longest, µs |
| --- | ---: | ---: | ---: |
| a shard's eviction list (EvictionList's LruCache) | 24 | 19 | 135,692 |
| a tablet's resident map (MaybeLoaded partitions) | 114 | 10 | 61,644 |
| u64 to a set of tables: a merge's loaded partitions, folded (see the README) | 11 | 4 | 5,181 |
| openraft's entries | 2 | 1 | 3,261 |
| a merge's changes (intents by partition) | 5 | 0 | 628 |

## Merge polls past 1 ms that held a rehash

| Round | Phases | Steps | cpu, µs | wall, µs | Rehash | Its µs | Ended before the poll, µs |
| ---: | --- | --- | ---: | ---: | --- | ---: | ---: |
| 1 | apply | compactor.rs:1905 to compactor.rs:1905 | 1,915 | 1,924 | u64 to a set of tables: a merge's loaded partitions, folded (see the README) | 1,498 | 9 |
| 1 | apply | compactor.rs:1905 to compactor.rs:1905 | 1,406 | 1,407 | u64 to a set of tables: a merge's loaded partitions, folded (see the README) | 1,222 | 9 |
| 1 | apply | compactor.rs:1905 to compactor.rs:1905 | 1,484 | 1,485 | u64 to a set of tables: a merge's loaded partitions, folded (see the README) | 1,292 | 10 |
| 1 | apply | compactor.rs:1905 to compactor.rs:1905 | 5,305 | 5,307 | u64 to a set of tables: a merge's loaded partitions, folded (see the README) | 5,181 | 10 |

4 of 117 kept polls held a rehash past 200 µs.

## The runs' inserts

- round 1: longest insert 146.8 ms, p99.9 40.49 ms, 107,237 a second