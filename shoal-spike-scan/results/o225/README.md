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
leaving O225 open.
The fix's own before and after are below.

## The fix, before and after

`4f3ef30f`: a record that the archive map's shared reads verified against its format 2 checksum is made
`RecordBytes::verified`, and its first look keeps it as its type with no validation. Gets, cuts, format 1 records and
bytes a fold or an encode step made validate as before. An archive pass holds a format 1 record to its type before it
writes it under a checksum ([`decodes_as`](code:shoal-core/src/server/tables/storage/fs/compactor.rs::decodes_as)). The predictions were committed with it, before any run
([predictions.md](predictions.md#the-fixs-runs-predicted-before-them)).

**titan** ([host.sh](host.sh) with `BINS=before,after`, 2026-12-22, 20:32 to 20:50 UTC). `before` is the binary of
the runs above (`fc1fb7fc`, sha256 `f10ec112…`) and `after` is `4f3ef30f`'s (`caa3f4c0…`), both built for znver1 with
one codegen unit. Both run every round, their order reversed on even rounds. The partition is 64 MiB in records of
1 MiB, on the walk and client paths, at 40 µs and the timer alone, for four rounds, set up as above. Every run exited 0,
and tmdb, the timers and the governor were put back. [page-holds-fix.md](page-holds-fix.md) is the full table.

| titan, median [range] of four runs | Walk, before | Walk, after | Client, before | Client, after |
| --- | --- | --- | --- | --- |
| **At 40 µs**: merge polls past 100 µs held most by a look (`walk-long-polls`) | 2,436 [2,436, 2,436] | **0 [0, 0]** | 376 [168, 588] | **0 [0, 0]** |
| Merge polls past 100 µs, any part | 2,436 [2,436, 2,437] | 0 [0, 0] | 378 [168, 590] | 1.5 [1, 5], `fit` 1 to 4 |
| Longest merge poll | 315 µs [298, 367] | 90 µs [85, 91] | 312 µs [250, 387] | 113 µs [101, 173] |
| Task polls past 100 µs | 0 | 0 | 1 [0, 1], `chunk` | 1 [1, 1], `chunk` |
| A page's cost on its shard's cpu | 239.7 ms [239.1, 239.9] | 229.8 ms [221.9, 231.4] | 42.9 ms [24.8, 85.6] | 26.5 ms [24.6, 28.6] |
| Pages beside the gets in 8 s | 29 [29, 29] | 30 [30, 31] | 194 [86, 301] | 280 [258, 301] |
| Every get beside, p99 | 491 µs [486, 492] | **163 µs [161, 165]** | 145 µs [104, 192] | 167 µs [149, 187] |
| Gets alone, p99 | 126 µs | 128 µs | 128 µs | 123 µs |
| **Timer alone**: merge polls past 100 µs | 2,436, `validate` | 1,295 [750, 1,298], `look` | 588 [504, 589], `validate` | 274 [252, 296], `fit` |
| Their mean, and its look apart from validation | 222 µs, 20 µs | 108 µs, 108 µs | 196 µs, 10 µs | 130 µs, 0 |
| A page's cost on its shard's cpu | 239.7 ms [239.3, 240.1] | 223.5 ms [221.4, 381.2] | 24.7 ms [24.6, 28.6] | 26.6 ms [24.6, 28.5] |
| Every get beside, p99 | 490 µs [488, 492] | 171 µs [154, 178] | 244 µs [243, 244] | 232 µs [229, 237] |

**europa** ([europa.sh](europa.sh), 2026-12-22, 20:41 to 20:52 UTC), set up as O224's in-process runs. The shard
ran on cpu 8 alone, with the harness under `taskset -c 9-14`, storage on the Optane and mimalloc at 100 ms. The
governor stayed at powersave and europa's tmdb node kept running on its own cpus. Nothing on the host was changed.
The two binaries are native builds at the same two commits (`d12da419…` and `72801ffa…`), alternated the same way.
Every run exited 0. [page-holds-fix-europa.md](page-holds-fix-europa.md) is the full table.

| europa, median [range] of four runs | Walk, before | Walk, after | Client, before | Client, after |
| --- | --- | --- | --- | --- |
| **At 40 µs**: merge polls past 100 µs held most by a look | 1.5 [1, 5], `validate` | 0 [0, 1], `look` | 0 [0, 1] | 0 [0, 0] |
| Longest merge poll | 116 µs [106, 185] | 98 µs [94, 103] | 90 µs [87, 103] | 60 µs [56, 60] |
| Task polls past 100 µs | 0 | 0 | 0.5 [0, 1], `chunk` | 0.5 [0, 1], `chunk` |
| A page's cost on its shard's cpu | 256.3 ms [255.7, 256.7] | 256.5 ms [255.5, 256.6] | 10.6 ms [10.1, 10.7] | 10.6 ms [10.6, 10.7] |
| Every get beside, p99 | 51 µs [50, 53] | 47 µs [46, 47] | 96 µs [95, 96] | 76 µs [76, 76] |
| **Timer alone**: merge polls past 100 µs | 1,297 [1,293, 1,299], `validate` | 720 [696, 744], `look` | 735 [714, 756], `validate` | 0 [0, 0] |
| Task polls past 100 µs, each `chunk` | 0 | 0 | 20 [9, 30] | 82 [36, 104] |
| Every get beside, p99 | 47 µs [46, 49] | 45 µs [44, 45] | 69 µs [68, 69] | 66 µs [61, 68] |

**What the runs show.**

- **Criterion 1 is met.** On titan's walk at 1 MiB and 40 µs, none of the four after runs has a merge poll past
  100 µs at all, against 2,436 a run before. The longest merge poll went from 315 µs to 90 µs, and `validate` is gone
  from every long poll's parts on both hosts and both paths. A get beside the walk's pages waited less: its p99 fell
  from 491 µs to 163 µs, with disjoint ranges, against 126 µs for gets alone.
- **A Zen1 walk page costs its shard 4.1% less cpu at 40 µs and 6.7% less at the timer alone**, disjoint at 40 µs.
  That is about the 17 ms of validation a page did (85 records × 201 µs of 239 ms is 7.1%). On europa a walk page's
  cpu did not move (256.3 against 256.5 ms, the ranges overlapping), though validation was about 100 µs a long poll's
  look. Why europa's page saved nothing is not established. One possibility is that validation was a europa look's
  first pass over the record's bytes, so the count after it now pays those cache misses, where on Zen1 validation is
  compute bound.
- **At the timer alone a merge poll still passes 100 µs on the walk**, now held by several looks' counts together:
  1,295 a run on titan with a mean of 108 µs, and 720 on europa with a mean of 115 µs. That is the timer's length, not
  a look's. A look is now about 20 µs on titan, and the 40 µs default ends a poll after it.
- **On the client path the look's long polls are gone at both budgets.** Titan's merge polls past 100 µs at 40 µs went
  from 378 a run to 1.5. What is left is a page's cut (`fit`) alone, 101 to 173 µs, 1 to 4 a run, with 0 to 2 a run
  before as well. On europa `fit` never passes 100 µs. This is filed as
  [O245](../../../docs/src/appendix/optimizations.md#o245-a-zen1-client-pages-cut-alone-holds-its-merge-past-100-µs-a-few-times-a-run).
  The one task poll a run held by `chunk` is O244's, on both sides and both hosts.
- **On europa's client path at the timer alone, more task polls pass 100 µs**: 82 a run [36, 104] after, against
  20 [9, 30] before, disjoint, each a chunk's serialize (O244). At 40 µs it is 0.5 a run on both sides, and titan's
  rose nowhere (818 to 782 at the timer alone). It is not attributed. One reading is that validation had warmed the
  record's lines before the chunk's copy read them. It is added to O244, whose criterion it touches.
- **One titan run of each side used about 1.7 times a page's cpu** (after, walk at the timer alone, 381 ms; before,
  client at 40 µs, 85.6 ms), as two of part 1's arms did. The other figures of those runs moved with it. Not
  attributed.

**The predictions judged.**

1. **Met.** On titan at 1 MiB and 40 µs, no merge poll held most by `look` or `validate` passed 100 µs in any of the
   four after runs; none passed it at all. `validate` appears in no long poll's parts.
2. **Met as far as it can be read.** At the timer alone titan's long merge polls are held by `look` alone, 1,295 a
   run with a mean of 108 µs: four or five looks' counts at the 19 to 20 µs part 1 measured. A single look's length
   is not printed.
3. **Met at the timer alone, short at 40 µs.** A page cost 6.7% less at the timer alone, inside the 5 to 9% predicted,
   and 4.1% less at 40 µs, below it, the ranges disjoint. Pages beside the gets went from 29 to 30 and 31, as
   predicted.
4. **Met.** Every get's p99 beside the walk's pages at 40 µs fell from 491 µs to 163 µs, inside 150 to 250 µs.
5. **Met for looks, short of the rest.** On the client path no task or merge poll held most by `look` or `validate`
   passed 100 µs after, against 376 a run before at 40 µs. But O244's chunk was not all that was left: titan's page
   cut (`fit`) held 1 to 4 merge polls a run past 100 µs, as it held 0 to 2 before (O245).
6. **Unmet.** On europa at 40 µs one after run of four had one merge poll held most by `look`, of 103 µs, and at the
   timer alone 720 a run remain, each several looks' counts together. The prediction overlooked that a poll the
   timer alone ends holds many looks, as prediction 2 said for titan.

**The rule, applied.** Criterion 1 is judged on titan's four after runs at 1 MiB and 40 µs, on the walk path. It is
**met**: none has a merge poll held most by `look` or `validate` past 100 µs. O225 is done.

## Files

- [predictions.md](predictions.md): written before the runs, with the rule.
- [host.sh](host.sh): the run on a lab host, holding its tmdb node, timers and governor, of one binary or several
  (`BINS`).
- [report.py](report.py): `page_holds`' outputs a bound and budget, median and range
  (`python3 -I shoal-spike-scan/results/o225/report.py <dir>`); [page-holds.md](page-holds.md) is its report of titan's.
- [europa.sh](europa.sh): the fix's before and after on europa, changing nothing on the host.
- [page-holds-fix.md](page-holds-fix.md) and [page-holds-fix-europa.md](page-holds-fix-europa.md): `report.py`'s
  tables of the fix's runs.
- The outputs: `../shoal-benchmarks/shoal-spike-scan/results/o225/` (`titan/`, `europa-smoke/`, `titan-fix/`,
  `europa-fix/`).
