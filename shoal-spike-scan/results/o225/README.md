# O225: a Zen1 record's look, measured

[O225](../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)
asked whether an archived 1 MiB record's look, its validation and its count of live rows in one call, holds a Zen1
shard past 100 µs. On europa a look is about 58 µs and O224's 40 µs poll budget ends a walk page's merge poll after one
([O224's record](../o224/README.md)); a Zen1 look had not been measured. At `fc1fb7fc` a look's validation is a part
of its own in a long poll's parts (`validate`, inside `look`), so its share of a look can be read. The predictions and
the rule were committed with it, before any run ([predictions.md](predictions.md)).

## In process: page_holds on titan

[host.sh](host.sh) on titan (2026-12-22, 19:25 to 19:34 UTC): one release binary of `shoal/tests/page_holds.rs` built
for znver1 with one codegen unit at `fc1fb7fc` (sha256 `f10ec1126b5f2fe8…`); the shard on cpu 4 alone
(`PAGE_HOLD_EXCLUDE_CORES=0,1`, core 2), the harness under `taskset -c 6,7`, storage on `/xfs`, mimalloc at a purge
delay of 100 ms as O224's in-process runs; titan's tmdb node, maintenance timers and governor held (`performance`) and
put back, as `host-changes.txt` records. The walk path only: one archived 64 MiB partition, its pages back to back for
8 s beside a resident cell's gets on the same shard, at record bounds of 1 MiB (85 records) and 256 KiB (337) and at
the poll budget's default (40 µs) and the timer alone, four runs, the bounds' and budgets' order reversed on even runs.
Every output is in `../shoal-benchmarks/shoal-spike-scan/results/o225/titan/`; [page-holds.md](page-holds.md) is
`report.py`'s table of them.

| titan, median [range] of four runs | 1 MiB, 40 µs | 1 MiB, timer alone | 256 KiB, 40 µs | 256 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Merge polls past 100 µs a run | 2,436 [1,428, 2,436] | 2,436 [1,428, 2,436] | 1.5 [0, 2] | 4,186 [4,176, 4,190] |
| Those held most by a look (`look` or `validate`) | 2,436 [1,428, 2,436] | 2,436 [1,428, 2,436] | 1 [0, 1] | 4,184 [4,175, 4,186] |
| Longest merge poll | 292 [287, 300] µs | 322 [290, 716] µs | 120 [98, 145] µs | 189 [161, 213] µs |
| Long merge polls' mean by the wall | 221 [221, 224] µs | 222 [222, 224] µs | 123 [101, 124] µs | 114 [113, 115] µs |
| Their mean `validate` | 201 [201, 204] µs | 202 [202, 203] µs | 49 [30, 87] µs | 103 [102, 104] µs |
| Their mean `look` apart from it, the count | 19 [19, 20] µs | 20 [19, 20] µs | 13 [5, 20] µs | 11 [11, 11] µs |
| Long merge polls with a get across their end | 2,352 [1,344, 2,352] | 2,352 [1,344, 2,352] | 1 [0, 2] | 4,019 [4,007, 4,022] |
| Every get beside the pages, p99 | 488 [168, 493] µs | 488 [180, 491] µs | 174 [173, 174] µs | 282 [279, 283] µs |
| Gets alone, p99 | 126 [125, 134] µs | 125 [122, 127] µs | 126 [122, 133] µs | 130 [122, 133] µs |
| Pages beside the gets in 8 s | 29 [17, 29] | 29 [17, 29] | 25 | 25 |
| A page's cost on its shard's cpu | 239.8 [238.7, 403.9] ms | 239.2 [238.9, 403.9] ms | 281.3 [280.6, 283.1] ms | 280.0 [278.8, 280.5] ms |

**On europa** (a smoke run of the same commit, the shard on cpu 8, the timer alone, 3 s): 504 long walk merge polls,
each two 1 MiB looks, 124 µs at the mean by the wall, `validate` 111 and the count 13
(`../shoal-benchmarks/shoal-spike-scan/results/o225/europa-smoke/`). At 40 µs none passed 100 µs, the longest 86 µs.

**What it shows.**

- **A Zen1 look of a 1 MiB record takes about 221 µs, 3.8 times europa's 58.** Every record a page reads is a merge
  poll of its own past 100 µs at either budget, 84 a page of 85 records, and 2,352 of 2,436 a run had a get in flight
  across their end. The budget cannot end a look, so O224's 40 µs changes nothing here.
- **Validation is nine tenths of a look on both hosts**: 201 of 221 µs on titan, 111 of 124 µs (two looks) on europa.
  The count of a record's live rows is about 20 µs on titan. A look without its validation would be about the count.
- **A 256 KiB bound gives a look of about 57 µs on titan**, a long poll at the timer alone being two looks (114 µs).
  At 40 µs a run still had none to two merge polls past 100 µs, at 101 to 145 µs: one held by a look's validation in
  three of the four runs, and one by a merge's heads with a look after them in two. A page costs its shard 17% more
  cpu (281 against 239 ms) and 14% fewer pages fit in the window, from four times the records.
- **Two arms of the eight at 1 MiB ran at 1.7 times the cpu a page** (404 against 239 ms), the second arm of run 1 and
  the last of run 4, with 1.8 times the voluntary switches and 1.8 times the kernel ticks a page; their looks were the
  same length and their long polls fewer only because fewer pages ran. Not attributed, and nothing here rests on it.

## The predictions judged

| # | Prediction | Held? |
| --- | --- | --- |
| 1 | A Zen1 1 MiB look takes 105 to 145 µs, one long poll a record at 40 µs | **No** for the length: 221 µs, 3.8 times europa's. **Yes** for one long poll a record |
| 2 | At the timer alone the long merge polls are about as many as at 40 µs | **Yes**: 2,436 at both |
| 3 | Validation is 80% or more of a look | **Yes**: 90%, 201 of 221 µs |
| 4 | At 256 KiB a look takes 26 to 36 µs, and at 40 µs no look-held poll passes 100 µs | **No**: 57 µs, and one look-held poll past 100 µs in three runs of four |
| 5 | Pages as many at both budgets; a 256 KiB page costs no more than 10% more cpu | **Yes** for the first, **no** for the second: 17% more |

## The decision

By the rule written before the runs, criterion 1 (*on a Zen1 host, in page_holds' walk path no merge poll held most by
look passes 100 µs*) is **unmet**: 2,436 a run at 1 MiB and 40 µs. The figures went to the user, who chose (2026-12-22)
to skip the rkyv validation of a record its reader verified by checksum on the scan path, so a look is its count,
over a 256 KiB bound (a look of 57 µs that still passed 100 µs, at 17% more cpu a page), a check in steps by hand, or
leaving O225 open. The fix's own before and after on titan is recorded below once built.

## Files

- [predictions.md](predictions.md): written before the runs, with the rule.
- [host.sh](host.sh): the run on a lab host, holding its tmdb node, timers and governor.
- [report.py](report.py): `page_holds`' outputs a bound and budget, median and range
  (`python3 -I shoal-spike-scan/results/o225/report.py <dir>`); [page-holds.md](page-holds.md) is its report of titan's.
- The outputs: `../shoal-benchmarks/shoal-spike-scan/results/o225/` (`titan/`, `europa-smoke/`).
