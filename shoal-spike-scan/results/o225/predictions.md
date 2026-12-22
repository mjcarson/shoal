# O225's predictions, written before any run

[O225](../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)
asks whether a sorted partition's 1 MiB record's look, its validation and its count of live rows in one call, holds a
Zen1 shard past 100 µs. On europa a look is about 58 µs, and O224's 40 µs poll budget ends a walk page's merge poll at
its first look, so none passed 100 µs there ([O224's record](../o224/README.md)). A Zen1 look has not been measured.
Since this commit a look's validation is a part of its own in a long poll's parts (`validate`, inside `look`), so its
share of a look can be read.

Committed with the part's split, before any run on titan. The user decided (2026-12-22): measure first, and if a look
passes 100 µs, bring the figures back to choose a fix, rather than pick one now.

## The run

`page_holds` in process on titan (Zen1), from one release binary built for znver1 at this commit, by
[host.sh](host.sh): the shard on core 2 (`PAGE_HOLD_EXCLUDE_CORES=0,1`, cpu 4), the harness under `taskset -c 6,7`,
storage on `/xfs`, mimalloc at a purge delay of 100 ms as O224's in-process runs, titan's tmdb node, maintenance
timers and governor held (`performance`) and put back. The walk path only, one archived 64 MiB partition, its pages
back to back for 8 s beside a resident cell's gets on the same shard, at record bounds of 1 MiB and 256 KiB and at
the poll budget's default (40 µs) and the timer alone (`0`), four runs, the bounds' and budgets' order reversed on
even runs.

## Predictions

1. **A Zen1 look of a 1 MiB record takes 105 to 145 µs**, 1.8 to 2.5 times europa's 58 µs: validation is a pass
   over every byte, compute bound, where item 468's memory-bound binary search was 3 to 4 times europa's. So at 40 µs
   every look is a merge poll of its own past 100 µs, about one per record read: about 85 a page.
2. **At the timer alone the long merge polls are about as many as at 40 µs**, each one look, since a look alone
   passes the timer; a poll of two looks is rare.
3. **Validation is 80% or more of a look** by the parts' means (`validate` against `look`), the count of 750 or so
   live rows the rest.
4. **At 256 KiB a look is a quarter as long, 26 to 36 µs**: at 40 µs no merge poll held most by look or validate
   passes 100 µs, and at the timer alone a long poll holds three or four looks.
5. **The pages beside the gets are as many at both budgets** for a bound, and a 256 KiB page costs its shard's cpu
   no more than 10% more than a 1 MiB page.

## The rule, decided before the runs

Criterion 1 of O225 (*on a Zen1 host, in page_holds' walk path no merge poll held most by look passes 100 µs*) is
judged at 1 MiB and 40 µs on merge polls held most by `look` or `validate`, the two parts of a look since this
commit. It is **met** only if none of the four runs has such a poll past 100 µs; then O225 closes with no change to
what a node does. Otherwise it is **unmet**, and the figures (a look's length at each bound, validation's share, the
long polls at each bound and budget) go to the user to choose between skipping validation of a checksum-verified
record on the scan path and a 256 KiB default bound, or leaving O225 open.

## The fix's runs, predicted before them

Titan's runs above met no prediction's lower bound: a 1 MiB look took 221 µs, 201 of it validation (0.9 of a look),
so every record a walk page read was a merge poll past 100 µs at either budget, 2,436 a run, and criterion 1 is
**unmet** ([README](README.md)). The user chose (2026-12-22) to skip rkyv's validation of a record whose read verified
its checksum, on the walk's path only: a get, a cut, a format 1 archive's record and bytes a fold or an encode step
made validate as before, with no switch to turn it back on. An archive pass also holds a format 1 record to its type
before writing it under a checksum, so a checksum a walk trusts always covers bytes the engine serialized or
validated. Committed with the fix, before any of its runs.

**The runs.** Titan, as above, by [host.sh](host.sh) with `BINS=before,after`. `before` is the binary of the runs
above (fc1fb7fc, sha256 `f10ec112`) and `after` is the fix's, built the same way (znver1, one codegen unit).
Both binaries run every round, their order reversed on even rounds, at a 1 MiB bound, at 40 µs and the timer alone,
on the walk and client paths (`PATHS=walk,client`), for four rounds. Then europa, as O224's in-process runs: the shard
on cpu 8, the harness under `taskset -c 9-14`, storage on `/optane`, two native builds at the same two commits,
alternated over four rounds.

1. **On titan's walk at 1 MiB and 40 µs no merge poll held most by `look` or `validate` passes 100 µs in any of
   the four after runs** (criterion 1, `walk-long-polls` 0, against 2,436 before). `validate` does not appear among
   the long polls' parts.
2. **A look apart from validation is 15 to 25 µs on titan** (19 to 20 before), so at the timer alone a merge poll
   holds four or five looks and some still pass 100 µs, each held most by `look`. That is the timer's own length,
   not O225's: the default budget is 40 µs.
3. **A page costs its shard's cpu 5 to 9% less**, 85 records × 201 µs being 17 ms of 239 ms, and the pages beside the
   gets go from 29 to 30 or 31 in 8 s.
4. **Every get's p99 beside the pages at 40 µs falls from 488 µs to 150 to 250 µs**, near the 174 µs measured at
   256 KiB and 40 µs, where long polls were rare.
5. **On the client path no task or merge poll held most by `look` or `validate` passes 100 µs after**; before, one
   a record read. The long polls left are [O244](../../../docs/src/appendix/optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)'s
   chunk, one or two a run.
6. **On europa no walk merge poll held most by `look` or `validate` passes 100 µs at either budget after**. The
   smoke run above had 504 at the timer alone before, with a mean of 124 µs, 111 of it validation.

**The rule.** Criterion 1 is judged on titan's four after runs at 1 MiB and 40 µs, on the walk path: **met** only if
none has a merge poll held most by `look` or `validate` past 100 µs. The before runs are the baseline, and the
predictions are judged in the README whatever they find.
