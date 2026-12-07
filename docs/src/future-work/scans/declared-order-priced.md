# X21. Declared order, priced

**Reported 2026-11-19** (run 2026-11-19). This is the record of spike [X21](spikes.md#x21-declared-order-priced): what
[W8](declared-order.md)'s order index costs a write at apply and at compaction, what an ordered page reads covering
and not on an SSD and on a disk, and how placement values drawn with skew fall over 4096 tablets with and without a
spread. [Q40](contract.md#questions-to-answer), how a declared order is kept, waits on it before M27.

**The verdict: rule 1 missed, rules 2 and 3 met, and Q40 settled on them with the user the same day**
([the record](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)).

- **Writes, missed.** On europa an indexed table's insert p99 at depth 32 was 1.114 of `Placed`'s, past its bound of
  1.10; at depth 256 its inserts a second were 0.918 of `Placed`'s on europa and 0.967 on titan, the ranges disjoint;
  and its commits held a shard past 100 µs of its own cpu, up to 1.5 ms, where `Placed` takes no such step. The index's
  own part is 2.7 to 3.8% of a saturated shard's inserts, on against off: an entry costs its apply about a microsecond
  on europa and three on titan, and its merges, which rewrote it three to six times in 40 s, more than that. The rest is
  the placement's, a table placed by fewer values filling its shards less evenly. On the side cluster, under
  replication, nothing a client sees moved. **So the index is redesigned as M27's first step and judged again.**
- **Pages, met.** A non-covering page of 100 archived partitions on a disk reads 299 to 429 partitions a second, a seek
  each, however its reads are planned, and about 30 at a scan's share of its device; a covering page reads its entries
  from 2.5 to 3 index pages. **So an ordered scan answers from its index by default.**
- **Skew, met.** At Zipf 1.1 over 100,000 placement values the hottest group carries 3.10 times the mean on the lab's
  18 groups and 162 times on 50 nodes of 24 shards at spread one; H at or under 2 takes a spread of 4 on the lab, 32 at
  12 × 6 and 1,024 at 50 × 24, and writes in their order's order gain nothing from any. **So a declaration that names
  no spread is refused.**

Found on the way: [O192](../../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll),
a segment's merge holding its shard's thread for milliseconds a poll with no index anywhere, 16 to 33 ms in process
and 42 to 138 ms on the side cluster's Zen1 hosts, the longest hold any leg measured. ✅ Applied 2026-12-07: a merge
runs in a queue of its own at a 500 µs goal and steps between items, its longest poll in process 1.2 ms at 32 in
flight and 2.8 at 256.

## The question

W8 keeps a declared order in an index in each tablet: a delta in memory changed by the same apply as its row, runs on
disk keyed by bytes, flushed with the archive map when a segment's merge commits it. Nothing had priced it. The spike
page asked three things, each with a result that would change the design, and the rules that decide them were
written into `shoal-spike-scan/results/x21/predictions.md` before any run, with sixteen predictions:

1. **Writes**, which set [W12](performance.md#the-budgets)'s declared-order line. A declared-order table with its index
   (`Ordered`, index on) against the same table placed by its whole key (`Placed`): its insert and get p99 at depth 32
   within `max(1.10 × Placed, Placed + 0.1 ms)` at the median, the ranges overlapping; **and** its inserts a second at
   depth 256 within 10% of `Placed`'s, the ranges overlapping, with no loop step past 100 µs that `Placed` does not
   have. Either clause missed: the index's delta or its runs are redesigned before M27. The saturation clause was added
   with the user on 2026-11-19, once a review of the plan found that the p99 at depth 32 is the WAL's fsync, which an
   index costing a microsecond an apply cannot move.
2. **Pages.** "Slow on disks": a non-covering ordered page of 100 archived partitions, its archives on a disk and laid
   out day-major, reads under 1,000 partitions a second, unpaced, one page in flight. Met: covering is the default for
   an order's fields.
3. **Skew.** "A group past its commit rate at spread one": the hottest group's write load more than twice the mean's,
   `H > 2`, where the same table placed by its whole key holds every group at half its rate, judged at Zipf 1.1 over
   100,000 placement values on the lab's 18 groups and on 50 nodes of 24 shards. Met: a default spread, or a refusal
   of a declaration without one, follows, and the smallest spread with `H ≤ 2` is named for each shape.

## How it is run

**The simulation** is `shoal-spike order` (`shoal-spike/src/order/`), pure and seeded as [X2](../../object-storage/placement-simulation.md)'s
was: placement values weighted uniformly or by Zipf at 0.9, 1.1 and 1.3, 1,000 to 1,000,000 of them, each value's writes
split evenly over its spread's buckets (the expectation, not a sample), a bucket's tablet the top twelve bits of a hash
of the value and the bucket, as W8 has it (`hashed`), or the value's tablet and every `4096 / spread`-th after it
(`spaced`), or, for writes in time order, the one bucket a value's current encoding hashes to (`time-ordered`). The
tablets are dealt to nodes, shards and groups by the product's own `owner_of`, a group a primary node and its shard,
led by its primary at equal weights, its copies the next nodes round. Eight seeds of which values are hot; the lab's
three nodes of six shards (18 groups), 12 of 6 (72) and 50 of 24 (1,200). Thirty-five seconds on europa's 32 threads,
the same bytes on seven threads (`shoal-spike/results/x21-spread.md`).

**The spike build** is branch `x21-spike` (never merged, its last commit 89520b9d), its worktree
`target/lab/x21/wt-spike`:

- the derive's `place` and `cover`: a placing partition field's hash names the tablet and the whole key's hash the low
  52 bits of the identity, so a client and a server compute one `u64` from one derived function; `spike_order` writes
  a row's encoding, its tablet's two bytes then its placement and order fields in W8's `OrderedKey` encodings (held to
  their values' order by a property test), and its covered fields' bytes;
- an order index a table a shard (`fs/order.rs`): a `BTreeMap` delta changed at the cluster's apply (insert, update,
  delete), each entry tagged with the generation of the WAL segment its write is in; runs of 4 KiB pages keyed by
  bytes, each page with its checksum and every length bounded before it is read, a footer directory and a filter, a
  manifest, and the map's merge rule (a run merged into the one below while it holds a quarter of its entries);
  committed at the end of every segment's merge (`settle_map`) from the delta's entries at or below the segment's
  generation, staged 128 entries a step and forgotten 32 a step, each page written and each step taken yielding the
  task queue, so no run holds a write its archives do not;
- a probe (`SHOAL_SPIKE_ORDER=probe`): each insert's encoding looked up in memory alone first, the delta, each run's
  filter and the cached pages, counting what would have needed a page read;
- every poll of an index commit and of each compaction job timed by its own cpu (`Polled`,
  `CLOCK_THREAD_CPUTIME_ID`), so what holds a shard's thread is counted apart from what waits;
- an ordered page asked in process (`ShoalPool::ask_ordered_page`), read on the scan queue of the shard hosting its
  tablet: covering, from the index alone; `each`, every partition read from its archive one read each; or `planned`,
  the partitions' records looked up together and read as a scan's wave reads them, by archive and offset, joined
  across gaps of 4 KiB into spans of up to 1 MiB; sixteen reads in flight, unpaced, nothing made resident.

**In process**, on europa (four shards, the Optane and its WD6001 disk, the client on cpus 12–15) and titan (two
shards, its 970 EVO and its WD140 disk, the client on cpus 6–7): a cluster of one in the driver's own process, every
write through a tablet group's apply and every merge a segment's, the allocator's purge delay a deployed node's
(`MIMALLOC_PURGE_DELAY=100`), the tmdb node, timers and governor held and put back. Rows of the reference cell's
width, a sensor's reading for a day with a kibibyte of payload, in two tables: `Placed`, partitioned by its whole
key, and `Ordered`, placed by its sensor, ordered by its day, its reading covered.

- *writes*: four sides, `Placed`, and `Ordered` with its index off, on, and probed, rotated by round: inserts of new
  partitions 32 in flight (`insert100`) and 256 (`insert256`), eight rounds; gets of a resident preload beside new
  inserts (`rw50`) and updates of its covered reading (`update100`), four rounds; and the index's work timed an entry
  on insert100, four rounds; every arm a 10 s warmup and a 30 s window, short of the 970 EVO's change of flush;
- *pages*: both tables loaded day-major (a day of every sensor, then the next: a sensor's days in many merges) or
  sensor-major, 20,000 sensors of 128 days (8,000 where both roots are on the disk), the WAL in segments of 2 MiB so a
  day-major merge holds a fraction of a day; a check that 50 sensors' whole ranges are their days in order, covers
  right, and a tenth of one sensor's days gone once deleted; then pages of 100 days of a sensor, covering and not, one
  and sixteen pages in flight, each arm its own sensors, archived after two restarts; and the same days named as keys
  in one get of each table; with both roots on the SSD, the archives on the disk under an SSD's latency root, and
  both roots on the disk; four rounds.

**On the cluster**: a side cluster `x21` of the lab's three hosts at M23's cores, built for znver1 from the same
commit, bootstrapped fresh for each side-round under its index's switch (a drop-in on every node's unit), eight
side-rounds ABBA: both tables preloaded with 200,000 rows each from a dataset of 20,000 sensors of 64 days, then each
table's `insert100` and `rw50` through `shoaladm bench`, warmed 100 s past the change of flush and measured 30 s.

## The figures

### Placement values over tablets (rule 3)

From `shoal-spike/results/x21-spread.md`: H, the hottest group's share of a table's writes over the mean group's,
the median of eight seeds and the worst in brackets.

| Values, skew | lab 3 × 6, 18 groups | 12 × 6, 72 groups | 50 × 24, 1,200 groups |
| --- | ---: | ---: | ---: |
| 100,000 uniform | 1.02 [1.04] | 1.07 [1.09] | 1.55 [1.61] |
| 100,000 Zipf 0.9 (hottest value 4.5%) | 1.70 [1.93] | 4.10 [4.50] | 54.6 [55.0] |
| 100,000 Zipf 1.1 (13.5%) | **3.10** [3.72] | 10.3 [11.3] | **162** [162] |
| 100,000 Zipf 1.3 (26.1%) | 5.14 [6.16] | 19.2 [20.5] | 314 [314] |
| 1,000 uniform | 1.26 [1.37] | 1.58 [2.02] | 6.00 [8.40] |

At Zipf 1.1 over 100,000 values, H by spread, W8's hashed buckets beside the floor `G · p / N` no placement of the
hottest value's buckets beats:

| Spread | 1 | 4 | 16 | 64 | 256 | 1,024 | 4,096 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| lab, hashed | 3.10 | 1.88 | 1.39 | 1.18 | 1.08 | 1.04 | 1.02 |
| lab, time-ordered writes | 3.10 | 3.38 | 2.98 | 3.11 | 3.06 | 3.21 | 3.08 |
| 50 × 24, hashed | 162 | 41.8 | 12.4 | 5.96 | 2.90 | 1.87 | 1.46 |
| 50 × 24, the floor | 162 | 40.4 | 10.1 | 2.53 | 0.63 | 0.16 | 0.04 |

- **Rule 3 is met on both shapes it is judged on**: a group is past its commit rate at spread one, the lab's hottest
  group at 3.10 times the mean and 50 × 24's at 162. The smallest hashed spread holding H at or under 2 is 4 on the
  lab (16 for the worst seed) and 1,024 on 50 × 24 (2,048 for the worst), past W8's sketch of spreads to 64.
- **A spread past the groups has nothing left to give**: on 50 × 24 at 64 buckets the hottest value's share of a
  bucket is still 2.5 groups' worth, and by 1,024 the uneven count of tablets a group holds (four or three of 4,096
  over 1,200) is most of what is left: uniform values alone hold H at 1.55 at spread one and 1.18 at every spread from
  1,024, which is the same table placed by its whole key's own floor on that shape.
- **Writes in time order gain nothing from any spread.** A value's current writes share one encoding, so one bucket:
  H stays at spread one's, 2.96 to 3.38 on the lab whatever the spread. W8's spread spreads a value's partitions, and
  only a write load spread over those partitions follows them.
- **Buckets at a fixed stride alias with the tablet-to-group rule** (`spaced`): a stride of `4096 / N` tablets meets
  `owner_of`'s `t % nodes` and `(t / nodes) % shards` in cycles, so a value's buckets land on a fraction of the groups.
  On 12 × 6 at Zipf 1.1 the median seed reaches H 2 at 32 buckets and the worst only at 1,024. Hashed buckets do not
  alias.
- **A leader carries less imbalance than a group, and a member at three copies less still**: on the lab H for leaders
  is 1.26 and members 1.00, since a node leads six groups and holds every copy; on 50 × 24, 7.25 and 3.09.

### An entry's cost at apply and at its merge

From `shoal-spike-scan/results/x21/report.md`, medians over the rounds with the range in brackets. At apply, an
`insert100` arm of its own with each entry's index work timed on its thread's cpu clock, two reads of it an entry, so
the figure holds those reads too and is an upper bound; the probe's lookups in memory are timed with it. At a merge,
the wall of the index's commits and the cpu of the compaction jobs that hold them, beside the same jobs without the
index.

| | europa (Zen 4, the Optane) | titan (Zen1, its 970 EVO) |
| --- | ---: | ---: |
| apply, ns an entry | 920 [904, 926] | 2,835 [2,829, 2,852] |
| apply with the probe, ns an entry | 1,118 [1,103, 1,129] | 3,283 [3,267, 3,304] |
| run bytes an entry | 35.7 | 35.7 |
| a commit's entries, insert100 | 35,100 | 35,400 |
| a commit's wall, insert100, ms | 10.1, the longest 14.1 [12.6, 21.0] | 33.7, the longest 34.9 [32.0, 39.2] |
| a job's cpu a write, insert100, ns: index off, on | 1,965, 2,844 (+879) | 2,106, 2,632 (+526) |
| a job's cpu a write, insert256, ns: index off, on | 2,427, 3,601 (+1,174) | 4,344, 6,939 (+2,595) |
| run bytes merged over run bytes written, insert100 and insert256 | 4.74 and 6.17 | none and 3.36 |
| the delta's peak, insert256, four and two shards | 12.3 MiB | 6.5 MiB |
| commit polls past 100 µs of their own cpu a run, insert100 and insert256 | 39 and 442 | 0 and 958 |
| the longest commit poll's own cpu, insert100 and insert256, µs | 547 and 1,460 | 68 and 540 |

- **An entry costs its apply about a microsecond on europa and three on titan**, its encoding, a boxed key and a boxed
  cover allocated and a `BTreeMap` insert, with the clock's two reads; the probe adds 0.2 and 0.45 µs.
- **An entry costs its merges more than its apply**: a job's cpu grows by 0.5 to 2.6 µs a write with the index, a
  quarter to three fifths of what the job spent before it, since every run is rewritten into the run below it
  while it holds a quarter of that one's entries: an entry written once as 36 bytes is merged again three to six
  times over an arm of 40 s, by the merge rule F76's map takes too.
- **A commit holds its shard past 100 µs where the jobs around it do not hold it already**: a merge parses sixteen of
  a run's pages in one go and allocates each entry's key as it goes (`read_pages`, `merge`), and every poll that does
  so runs to a millisecond and a half. Placed's jobs have their own longer polls, O192, which the commits sit inside.
- **Nothing was read from disk for the index on any writes arm**: its new entries are never looked up, and its runs'
  pages were read only by its own merges.

### Writes beside and without the index (rule 1)

Inserts a second and latencies in microseconds; `off` is `Ordered` with its index off, which tells the index's own
part (on against off) from the placement's (off against `Placed`).

| europa, eight rounds | Placed | Ordered, off | Ordered, on | on against Placed | on against off |
| --- | ---: | ---: | ---: | --- | --- |
| insert100 p99 | 2,120 [1,907, 2,275] | 2,298 [2,030, 2,398] | 2,361 [2,292, 2,468] | 1.114, past its bound of 2,332, disjoint | 1.028, overlapping |
| insert256 inserts a second | 119,573 [112,424, 127,561] | 112,784 [106,689, 117,783] | 109,733 [104,959, 110,629] | 0.918, disjoint | 0.973, overlapping |

| titan, eight rounds | Placed | Ordered, off | Ordered, on | on against Placed | on against off |
| --- | ---: | ---: | ---: | --- | --- |
| insert100 p99 | 16,843 [16,720, 16,990] | 16,781 [16,687, 16,859] | 16,835 [16,703, 16,892] | 1.000, overlapping | 1.003, overlapping |
| insert256 inserts a second | 20,181 [19,848, 20,356] | 20,295 [20,015, 20,561] | 19,522 [19,066, 19,667] | 0.967, disjoint | 0.962, disjoint |

- **Rule 1 is missed on both hosts.** On europa the p99 at depth 32 is past its bound and the rate at depth 256 is
  8.2% under `Placed`'s with the ranges disjoint; on titan the p99 holds and the rate is 3.3% under, the ranges
  disjoint; and on both a commit's polls run past 100 µs of their own cpu in every round of `insert256` (europa's in
  every round of `insert100` too), which `Placed` has no step of.
- **The index's own part is 2.7 to 3.8% of a saturated shard's inserts**, on against off, the ranges overlapping on
  europa and disjoint on titan. The rest of europa's gap is the placement's: `Ordered` without its index is 0.943 of
  `Placed` at depth 256 and 1.084 of its p99 at depth 32, its ranges overlapping both, since 50,000 sensors placed by
  their own hash fill four shards' tablets less evenly than 1.6 million whole keys.
- **The p99 at depth 32 is the WAL's, as predicted**: on titan at 3,300 inserts a second every side's p99 is the
  970 EVO's flush, 16.8 ms, within 0.4% of every other.
- **The tail past the p99 is the merges' own, O192's**, with or without the index: europa's insert p99.9 at depth 32
  is 12.0 ms on `Placed`, 13.0 off and 12.8 on, its longest insert 33.7, 32.5 and 32.8 ms.

### Updates and gets

| | europa Placed | europa on | on against off | titan Placed | titan on | on against off |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| rw50 insert p99 | 2,018 [1,787, 2,082] | 2,353 [2,292, 2,490] | 1.013, overlapping | 17,097 [16,892, 17,203] | 17,457 [17,154, 18,858] | 1.008, overlapping |
| rw50 get p99 | 563 [509, 588] | 615 [587, 639] | 1.013, overlapping | 520 [516, 544] | 580 [575, 682] | 1.131, disjoint |
| update100 p99 | 949 [931, 975] | 1,014 [1,007, 1,033] | 1.044, overlapping | 13,930 [13,746, 13,959] | 13,881 [13,795, 13,918] | 0.994, overlapping |
| update100 entries rewritten a write | | 1.00 | | | 1.00 | |
| update100 disk bytes written a write | 1,906 | 1,868 | | 1,033 | 1,117 | |

- **Every update of a covered field rewrote its entry** (1.82 million of 1.82 million on europa), and a write that
  found its partition resident and live skipped the index (28 a run). An entry is 36 bytes of run against a row's
  1,906 bytes of disk written a write, and its rewrites are lost in the rounds' noise.
- **The mixed arms carry the placement's skew of 1,000 sensors**: `rw50`'s gets and inserts and `update100`'s updates go
  round 1,000 placement values, so 1,000 tablets of four shards' 4,096. On europa `Ordered` without its index is already
  1.151 of `Placed`'s `rw50` insert p99 and 1.079 of its get p99, both disjoint; titan's get p99 alone moves with the
  index, 1.131 of off and disjoint, at 580 µs against a bound of 620.

### Ordered pages (rule 2)

Pages of 100 days of a sensor, its partitions archived after two restarts unless resident, partitions a second at one
and sixteen pages in flight; `each` reads a partition a read, `planned` as a scan's wave does, and `keys` names the
same days in one get of `Ordered` or of `Placed`. The page's p50 at one in flight in microseconds.

| europa | covering | each @1 | each @16 | planned @1 | planned @16 | keys, Ordered @1 | keys, Placed @1 | each p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-major, both on the Optane | 949,531 | 141,377 | 393,425 | 150,518 | 434,322 | 96,275 | 171,005 | 676 |
| day-major, archives on the disk | 915,769 | **390** | 407 | **387** | 412 | 413 | 318 | 259,260 |
| day-major, both on the disk | 2,707,668 | **364** | 380 | **390** | 415 | 377 | 268 | 269,156 |
| sensor-major, archives on the disk | 1,031,298 | 4,850 | 4,590 | 6,990 | 15,973 | 4,636 | 716 | 19,431 |

| titan | covering | each @1 | each @16 | planned @1 | planned @16 | keys, Ordered @1 | keys, Placed @1 | each p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-major, both on the 970 EVO | 178,623 | 38,221 | 141,769 | 39,420 | 153,285 | 30,550 | 47,499 | 2,599 |
| day-major, archives on the disk | 183,853 | **429** | 408 | **418** | 420 | 406 | 378 | 232,456 |
| day-major, both on the disk | 89,936 | **299** | 340 | **349** | 409 | 324 | 318 | 357,171 |
| sensor-major, archives on the disk | 211,387 | 2,833 | 4,115 | 7,906 | 18,786 | 2,780 | 1,292 | 34,849 |

- **Rule 2 is met on both hosts**: a non-covering page of 100 archived partitions on a disk, day-major, one page in
  flight, reads 299 to 429 partitions a second, a disk's seek a partition (2.3 to 3.3 ms of the device's time each),
  a third of the line of 1,000 or less. Sixteen pages in flight read no more: one disk arm serves them in turn. A
  covering page reads 90,000 to 2.7 million entries a second from the same index on the same disk.
- **Planned reads buy little day-major and much sensor-major.** Day-major a sensor's days lie in a hundred merges, one
  partition a device read whichever way (1.05 reads a partition planned, 1.17 each, an index read among them); planned
  pages read 10% more on the Optane at sixteen in flight and nothing more on a disk. Sensor-major they lie together, a
  read covering about fifty partitions (0.02 reads a partition), and planned pages read 3.5 times what `each` does at
  sixteen in flight on europa's disk and 4.6 times on titan's.
- **A covering page costs its index's pages**, 2.5 to 3.1 of them a page of 100 entries, read cold for every new
  sensor: on the Optane a page takes 105 µs, on the 970 EVO 550 µs. Resident, an index page is cached and a page takes
  36 to 104 µs on europa.
- **The same days named as keys** are no faster than an ordered page on a disk (268 to 413 a second) and on an SSD are
  slower on `Ordered`, whose one shard reads them (0.68 and 0.80 of `each` at one in flight), faster on `Placed` at
  one in flight (1.21 and 1.24) and slower at sixteen (0.68 and 0.43): a get reads its partitions by the map, 1.6 to 1.9
  device reads a partition against an ordered page's 1.0 to 1.2.
- **At the product's pace a non-covering page on a disk reads about 30 partitions a second**: a scan's share of 75 ms
  of a device's busy time a second over 2.3 to 3.3 ms a partition.

### On the side cluster

Eight side-rounds, four with the index off and four on, ABBA twice; each table's arm alone after both were preloaded,
32 in flight through `shoaladm bench`; inserts a second and latencies in milliseconds. `Placed`'s columns are the same
cluster's table placed by its whole key, beside `Ordered` in every side-round.

| | Placed, index off | Placed, index on | Ordered, off | Ordered, on | Ordered on against off |
| --- | ---: | ---: | ---: | ---: | --- |
| insert100 inserts a second | 1,751 [1,740, 1,789] | 1,756 [1,742, 1,766] | 1,766 [1,752, 1,790] | 1,762 [1,747, 1,787] | 0.998 |
| insert100 p99 | 31.89 [31.54, 32.62] | 32.02 [31.82, 32.43] | 31.83 [31.14, 32.35] | 31.26 [31.20, 31.52] | 0.982, overlapping |
| rw50 insert p99 | 31.55 [31.21, 32.45] | 31.62 [31.38, 31.84] | 31.74 [31.58, 31.89] | 31.33 [30.64, 31.89] | 0.987, overlapping |
| rw50 get p99 | 0.74 [0.69, 0.78] | 0.73 [0.69, 0.77] | 0.73 [0.69, 0.75] | 0.72 [0.70, 0.77] | 0.978, overlapping |

- **Under replication the index moves nothing a client sees.** Every side is within 1.1% of every other on its rate
  and 2.4% on its p99. Rule 1's p99 clause, as written, holds on `rw50`'s inserts and gets and misses on `insert100`'s
  only because `Ordered`'s range lies wholly *below* `Placed`'s, 31.26 [31.20, 31.52] against 32.02 [31.82, 32.43]:
  nothing in it is the index's cost. The bench's 32 in flight hold each table at about 1,750 inserts a second, latency
  bound, so the cluster prices no saturated rate; the saturation clause is the in-process leg's.
- **The commits' polls hold the Zen1 hosts' shards past 100 µs here too**: 517 to 774 commit polls a side-round on
  titan and hyperion, the longest 0.43 to 1.8 ms of its own cpu; on europa 2 to 4, the longest 124 to 201 µs. Each node
  committed 558,000 to 575,000 entries a side-round in 25 to 30 commits, its delta's peak 13.2 to 16.2 MiB.
- **O192 is the cluster's longest hold, both tables alike, index on or off**: each table's compaction jobs held a Zen1
  shard's thread 42 to 138 ms of its own cpu in one poll, 6,000 to 8,100 polls past 100 µs a node a side-round;
  europa's 17 to 31 ms in 2,500 to 3,500. A commit's longest poll is a hundredth of a job's.

## Against the predictions

| # | Prediction | Outcome |
| ---: | --- | --- |
| 1 | Rule 3 met at spread one: H about 3.3 on 18 groups, about 160 on 1,200 | **Held**: 3.10 and 162 |
| 2 | Uniform values under 1.1 at 100,000 on 18 and 72 groups, under 1.3 at 1,000 on 18, near 6 at 1,000 on 1,200 | **Held**: 1.02, 1.07, 1.26 and 6.00 |
| 3 | The smallest spread with H ≤ 2: 4 to 8 on the lab, 32 to 64 at 12 × 6, 256 to 512 at 50 × 24; spaced buckets about half as many | **Missed in part**: 4 and 32 held, 50 × 24 needs 1,024; spaced buckets alias and need more, not fewer |
| 4 | Leader load worse than group load on the lab, member load flat | **Missed in part**: leaders 1.26 against groups' 3.10; members 1.00 held |
| 5 | Writes in time order gain nothing from spread | **Held**: 2.96 to 3.38 on the lab at every spread |
| 6 | An entry costs its apply 0.3 to 1.5 µs on Zen1, a quarter of that on europa | **Missed**: 2.8 µs on titan and 0.92 on europa, the clock's reads in both |
| 7 | Rule 1's p99 clause holds on every host | **Missed** on europa (2,361 µs past 2,332, disjoint, the placement most of it); held on titan |
| 8 | Rule 1's saturation clause holds, the index costing 2 to 5% of inserts a second | **Missed** as written (0.918 and 0.967 of `Placed`, disjoint); the index's own part 2.7 and 3.8% |
| 9 | A commit 1 to 5 ms for 36,000 entries, under 5% of its job; no merge step past 100 µs if it yields | **Missed**: 10 and 34 ms, 25 to 60% of the job's cpu; merges past 100 µs in every saturated round |
| 10 | An overwrite of a covered field rewrites its entry, about 40 bytes; a blind upsert over a partition not resident | **Held**: every update, 36 bytes; the upsert by reading the build, no such insert measured |
| 11 | The probe finds a new key absent in the filters about 99 in 100; an overwrite of an archived key needs a page it does not hold | **Held in part**: 98.5 and 99.4 in 100; the overwrite's probe not measured |
| 12 | A covering page of 100 entries 20 to 100 µs resident and on an SSD, one or two index reads cold, past 100,000 entries a second | **Held in part**: europa 36 to 107 µs; titan 550 µs; 2.5 to 3.1 index pages; 168,000 to 2.7 million entries a second |
| 13 | Non-covering at sixteen reads in flight: 30,000 to 80,000 a second on the Optane, 10,000 to 30,000 on a 970 EVO; on a disk day-major 100 to 400, rule 2 met | **Held on the disks** (299 to 429, met); **missed on the SSDs**, which read 393,000 and 142,000 |
| 14 | Planned reads under 1.5 partitions a device read day-major, ten or more sensor-major | **Held**: 0.95 and about 50 |
| 15 | Keys as a get about an ordered page's rate on `Ordered` on an SSD, faster on `Placed`; both as slow on a disk | **Held in part**: as slow on a disk; on an SSD `Ordered`'s keys 0.68 to 0.80 of a page, `Placed`'s faster only at one in flight |
| 16 | On the side cluster the index moves no p99 past rule 1 and no saturated rate past 10% | **Held in part**: no p99 moved (on 0.978 to 0.987 of off, overlapping; `insert100`'s range wholly below `Placed`'s, which misses the overlap as written); no saturated rate measured, the bench latency bound at 1,750 a second; the Zen1 hosts' commits past 100 µs 517 to 774 polls a side-round |

## What it says for the design

- **The index's delta and runs are redesigned before the rest of M27, by rule 1**: as its first step, judged again by
  rule 1 on X21's legs, as decided with the user. What the figures put first: a merge of runs
  that walks its pages' bytes in place and yields between them, never parsing sixteen pages into owned entries in one
  poll, which is what ran a commit's polls to 1.5 ms; fewer rewrites of an entry, since its merges cost a write more
  than its apply does (a run merged into the next while it holds a quarter of it rewrote every entry three to six
  times in 40 s); and a delta whose entries are not two allocations each and whose removal from a cold tree, about a
  microsecond, is not taken 32 a step. The index's own share of a saturated shard, 2.7 to 3.8%, is what such a
  redesign starts from. **Redesigned and judged again on 2026-11-21** as [F162](../../features/order-index-storage.md)
  ([M27's first step on the lab](m27-index-lab.md)).
- **Placement by fewer values has a cost of its own, before any index.** `Ordered` without its index is 0.943 of
  `Placed`'s inserts a second on europa with 50,000 sensors, and with 1,000 sensors 1.151 of its insert p99 and 1.079 of
  its get p99, disjoint. That is rule 3's question at a small scale, and no index design changes it.
- **Covering is the default for an order's fields, by rule 2**, which the user settled as an ordered scan answering
  from its index, its order's and its covered fields, unless it asks for whole rows. A non-covering page on a disk is a seek a partition
  however its reads are planned, 300 to 430 partitions a second unpaced and about 30 at a scan's share of its device;
  a covering page reads its 100 entries from 2.5 to 3 index pages. A planned read pays where a value's partitions lie
  together, as a table loaded a value at a time keeps them, and a declared order does nothing to keep them so.
- **A spread is sized by its cluster and its load, never by one constant, by rule 3**, so a declaration names its own
  and one that names none is refused, as the user settled it; a spread of one is a choice it may name. Zipf 1.1 needs 4 buckets a value
  on the lab, 32 on 12 × 6 and 1,024 on 50 × 24; each bucket is a tablet an ordered page of the value reads, so the
  spread that flattens a large cluster's writes makes every page of a value a thousand tablets' merge. And a load
  written in its order's order, a time series' current day, gains nothing from any spread: its writes share one
  encoding and so one bucket.
- **An ordered page by keys is no substitute.** The same days named in one get of either table read their partitions
  by the map, 1.6 to 1.9 device reads a partition against an ordered page's 1.0 to 1.2, and on a disk as slowly.

## Found on the way

- **[O192](../../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)**: a
  segment's merge holds its shard's thread for milliseconds a poll, with no index anywhere. Half of a `Placed` job's
  polls ran past 100 µs of their own cpu on europa (7,834 of 15,377 at 32 in flight), the longest 16 ms at 32 in flight
  and 26 at 256, and titan's 32 ms: `write_partition` sorts a job's partitions and writes them back to back through a
  stream writer whose writes complete at once while its buffers have room, so its loop yields only when a buffer
  waits. It is what [O16](../../appendix/optimizations.md#o16-compaction-shares-the-shards-executor) argued, measured,
  and the tail past every write's p99 here. ✅ Applied 2026-12-07: the loop it names was one of several, and its
  queue's 100 ms goal made no yield real; a merge now runs in a queue of its own at 500 µs and steps between items
  in every loop, and in process its inserts' p99.9 fell to half at 32 in flight and a third at 256.
- **The spike's own**, fixed on its branch before the measured rounds: its switches' seeding read the mode through
  the call that seeds it, inside its own `Once`, so every shard of a deployed node waited forever (029c13ef); its first
  commit staged the whole delta in a vector it dropped at once and its merges read a page a read (89520b9d); and a
  removal from the delta's cold tree took about a microsecond, so 128 a step held a shard past 100 µs (2f0b6f40).

## Limitations

- **A spike's index, not M27's.** Its delta is a `BTreeMap` of boxed keys and boxed covers, its merges parse a run's
  pages into owned entries sixteen pages a read, and its filter and page cache are its own; M27's would be built to
  the product's rules. Its prices are an upper bound on what W8's design costs only where the product would do the
  same work more cheaply, and the record says which part each figure is.
- **One row shape and one order**: a kibibyte row, a `u64` sensor placing and a `u32` day ordering, a covered `f64`. An
  encoding of strings, a wider cover or a row of many fields costs its apply and its runs more; none was measured.
- **New partitions, and updates of a thousand resident ones.** The writes leg inserts partitions nobody wrote before
  and updates partitions it preloaded; an insert over an archived partition, which W8's collision check would park on
  a load to probe, was priced only by the probe's count of the pages it would have read.
- **A thousand placement values in the mixed arms.** `rw50`'s gets and `update100`'s updates go round the preload's
  1,000 sensors, which a declared order places on 1,000 tablets and so unevenly over four shards; that unevenness is
  the placement's, not the index's, and the record sets `Ordered` with its index off beside both.
- **A cluster of one in process** for every leg but the cluster's: no replication, the driver in the node's process.
  The side cluster prices the index under replication on inserts and the mixture alone, at 32 in flight and so
  latency bound, never saturated, and no pages.
- **No crash, install, move, rehome, restore or scrub carries the index.** W8 requires each to; the spike rebuilds
  nothing and was never killed. Its commit by generation is what makes a crash between a run and its archives safe,
  and it was tested only by the restarts of the pages leg.
- **The simulation's load is an expectation**: each value's writes split evenly over its buckets, the hottest values
  drawn by seed. A real load is lumpier, and a group's rate is X10's figure at depth 32, context and never a capacity.

## Related

- [X21 on the spikes page](spikes.md#x21-declared-order-priced), and [Q40](contract.md#questions-to-answer).
- [W8](declared-order.md), the design it prices; [W6](distribution.md#ordered-scans-and-spread) for spread;
  [W2](ordering.md) for why an order is declared; [W12](performance.md#the-budgets) for the line it sets.
- [X2](../../object-storage/placement-simulation.md), whose simulation this one's follows, and
  [F76](../../features/paged-archive-map.md), the paged index whose runs the spike's copy.
- [M27](milestones.md#m27-ordered-scans-by-declared-order), which waits on Q40.
- [Declared order, priced](whats-left-todo.md#declared-order-priced), the plan.
