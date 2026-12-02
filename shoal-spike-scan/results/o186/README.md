# O186's before and after: an aggregate's walk past `WALK_MAX_LIMIT` partitions

[O186](../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)
asked whether an aggregate's walk should run past the 10,000 partitions a walk hands a page. As decided with the
user, the question was measured first and then decided.

- **Side A** is the commit before (`495a8963`, the harness and its correctness test).
- **Side B** is the candidate on the lab branch `lab/o186-candidate` (`92619404`), never merged. An aggregate's
  walk asks up to 65,536 partitions (`AGGREGATE_WALK_LIMIT`). Its capture still takes at most 10,000 resident keys
  (`CAPTURE_KEYS_MAX`), its page ending at the last of them, so only archived partitions run on past the limit.

[The predictions](predictions.md) were written before either side ran in release. The raw runs and the script that
took them are in `../shoal-benchmarks/shoal-spike-scan/results/o186/inproc/`.

**The decision rule, set with the user before either side ran:** the candidate is applied only if an aggregate of
small partitions is faster than side A, the ranges disjoint, with no more captures past 100 µs. Otherwise O186 is
recorded as measured and not taken.

## In process

[The figures](inproc-report.md) come from `inproc-report.py` over `inproc/`, through
`what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored).

- **The data.** 400,000 ticks, an unsorted row of a `u64` key and a `u32`, packed into tablets 0 to 3, about
  100,000 a tablet. They are read resident, then archived after a restart at `memory = 1` once eviction has let
  every tick go.
- **The ways.** A scan handing every tick out (the control), a count alone and a sum of every tick. Each way's
  figure is the median of three runs.
- **The host.** Europa, release, two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client
  on 12 to 14 and storage on the Optane. The cpus were on their `powersave` governor, as for O185's runs. The tmdb
  node was stopped and `reef.service` left alone on cpu 15.
- **The rounds.** Four a side, in the order A B B A B A A B, the data directory wiped before each.

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| archived count | seconds | 0.1335 [0.132, 0.135] | 0.1235 [0.121, 0.126] | 0.925 | yes |
| archived count | walks a run | 43 | 16 | 0.372 | yes |
| archived count | walks ended at their limit, a run | 37 | 0 | - | yes |
| archived count | pages a run | 4 | 14 | 3.5 | yes |
| archived count | map reads a run | 200 | 182 | 0.910 | yes |
| archived sum | seconds | 0.4895 [0.469, 0.495] | 0.4485 [0.441, 0.456] | 0.916 | yes |
| archived sum | walks and pages a run | 43 and 4 | 16 and 14 | | yes |
| resident count | seconds | 0.1365 [0.136, 0.156] | 0.137 [0.135, 0.138] | 1.004 | no |
| resident count | captures past 100 µs, a run | 42 of 43 | 42 of 43 | 1.000 | no |
| resident count | capture cpu each, µs | 1,224 [1,211, 1,240] | 1,222 [1,213, 1,254] | 0.999 | no |
| resident sum | seconds | 0.223 [0.223, 0.225] | 0.2235 [0.222, 0.224] | 1.002 | no |
| resident rows | seconds | 0.225 [0.221, 0.226] | 0.203 [0.180, 0.225] | 0.902 | no |
| archived rows | seconds | 0.6365 [0.633, 0.641] | 0.636 [0.635, 0.640] | 0.999 | no |

Every walk, page and capture count above was the same in every round of its side.

**By the rule, the candidate was applied** (`perf(scans): O186 ...`, its code the lab branch's, `git diff
lab/o186-candidate -- shoal-core` empty). The user chose so with the finding below in hand.

## What side B's walks did, and item 479

Side B's walks were not the walks the predictions expected:

- **Its archived walks ended at their bytes.** About 25,000 ticks a walk, at about 42 bytes a counted entry, met the 1
  MiB each walk of an aggregate's page is sized by ([O204](../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
  Side A's met their 10,000 partitions first, at about 420 KB.
- **A walk at its bytes is `full`.** A scan page's walk may cut a partition (F142), and a partition that does not fit
  what it has left ends it `full`. The node counts that walk as short, since it stopped before the partition that
  would have met its bytes: 12 of side B's 16 walks a run.
- **A full walk ends its page, `AnswerBytes`,** with three quarters of the page's 4 MiB of work left. So side B's
  pages rose from 4 a run, each about one tablet, to 14.

That is not side B's alone. Any aggregate's page over a tablet whose partitions pass 1 MiB in its range ends at 1 MiB
on the tree before O186 too, a tablet of 365-byte sales after about 2,870 of them, read from the source. It is filed
as [item 479](../../../docs/src/appendix/known-issues.md#479-an-aggregates-page-over-a-tablet-past-its-answer-bound-ends-there-as-if-its-answer-were-full),
which O204's sizing would end.

Side B was faster all the same: 27 fewer walks a run outweighed 10 more pages. That is about 0.37 ms of the run for
each walk saved, net of the pages, derived from the medians rather than measured apart. Its map reads fell from 200 a
run to 182, each walk's view planning its map again.

## The predictions, held or missed

1. **Held in its direction, missed in its figures: the archived count took fewer walks a page**, 1.14 against 10.75,
   where 4 or 5 against 8 or 9 were expected. **Missed: its pages did not stay as many**, 14 against 4 (item 479).
2. **Missed: the archived count's time moved disjointly**, 0.925 times, where it was expected to overlap. So was the
   expectation that the rule would leave O186 not taken.
3. **Held for its walks, missed for its time: the archived sum** took the count's walks and pages, and 0.916 times
   side A's time, disjoint, where its records' reads were expected to hide the walks.
4. **Held: the resident ways took as many walks as side A's**, 37 of 43 ended at their bound of partitions, their time
   within range and their captures past 100 µs as many, 42 a run.
5. **Held: the rows control was unchanged in both states.**
6. **Held: every total was every tick**, as the benchmark asserts.

No lab leg: `Big`'s tablets hold about 730 partitions, so no walk of it meets the limit.
