# 486. A range over many open generations copied every map's share of the delta

## Symptom

An ordered page of entries reads its tablet's order index a step at a time (`OrderIndex::range`), each hold of its core
timed as an index step since [item 450](ordered-index-steps-counted.md). Item 468's timing,
`what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`), found a resident index's first steps holding a core for
hundreds of microseconds, each time right after its load
([Resolved #468](ordered-index-steps-by-their-cost.md#evidence)):

- **A few maps on titan.** At 256 KiB intent logs the index held 6 to 9 open generations as its first read began, and
  170 holds of that read passed W12's 100 µs on their own cpu with no key counted: each a range's first hold, which
  copied 1,644 entries of 6.4 maps on average (2,304 of 9 at most) in 223 µs (306 to 416 µs at 9), then waited for a
  run's page off the device. Europa's same read had none past 100 µs.
- **Hundreds of maps on both hosts.** At 16 KiB logs the index held 223 to 276 open generations, and a range of 256
  copied 16,000 to 23,500 entries, 1.1 to 1.3 ms on europa and 2.9 to 3.9 ms on titan.

[Resolved #468](ordered-index-steps-by-their-cost.md) then sized a step by what a key had cost, the copy among it, so
the first read at 256 KiB logs passed 100 µs on titan once at most. But at hundreds of maps a step learned its fewest
entries, 16, and still copied sixteen of every map, about 4,300 entries at 270: on titan 2,842 of about 3,300 steps a
read passed 100 µs, each shorter than before, and a read cost 1.4 times the cpu on titan and 2.1 on europa.

## Cause

**A range copied each map's share, then sorted the copies.** A range's first step (`begin_range`,
`shoal-core/src/server/tables/storage/fs/order_index/mod.rs`) copies the delta's share of the range before it awaits
anything, so an apply, a commit or a merge under it changes nothing it reads. It copied each map in turn, from the
lower bound, until that map had given as many live entries as the range hands back or as many removals as it passes
over ([Resolved #462](ordered-range-copy-held-to-its-answer.md)), then sorted every map's copy together by key and map
and dropped the older maps' entries of each key.

**A map's share was bounded by what the range could answer of that map, not of the delta.** A load writes a sensor's
days in order, so each generation's map holds the next stretch of them, and a range from the first day took each map's
first 256 entries (or the whole of a smaller one) though it could answer only the lowest map's. A step's copy was its
maps times its limit, and its sort about `n log n` comparisons of copied keys found by their offsets. On titan a copy of
one map, already in key order, took 12.7 µs, and each map past it about 39 µs more (*Evidence*): the sort of copies
from several maps, not the copying.

**Open generations pile up when an index's compactions trail its intent logs.** A generation's map goes to a run only
once its compaction job commits; a standalone node writing as fast as it can, its logs rotating every 16 KiB, left 223
to 276 open. How many a real node's index holds under a write load is not established: X21's titan pages leg peaked
at 18.

## Evidence

**Reproduced first**, by a test run against the tree before the fix (`a69ca656`) with only the tests added:

```text
running 3 tests
test server::tables::storage::fs::order_index::tests::a_warmed_range_read_allocates_nothing ... ok
test server::tables::storage::fs::order_index::tests::a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer ... FAILED
test server::tables::storage::fs::order_index::tests::a_range_over_many_maps_answers_the_newest_of_each_key ... ok

---- server::tables::storage::fs::order_index::tests::a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer stdout ----

thread 'server::tables::storage::fs::order_index::tests::a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer' (3958279) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:530:17:
a range of 256 over 270 maps copied 27000 of their entries
```

A range of 256 over 270 maps of a hundred days each copied every one of them. The other two are the fix's guards, and
pass on both trees: `a_range_over_many_maps_answers_the_newest_of_each_key` holds a range over 90 open maps and three
runs to the model at every limit and in a snapshot, and `a_warmed_range_read_allocates_nothing` now merges two maps.

**Established on the lab by item 468's records** (`../shoal-benchmarks/shoal-spike-scan/results/i468/holds3`, the lab
branch `i468-lab`, never merged), which printed every index hold past 100 µs with its range's maps, its copy and its
first step's time on the thread's cpu clock (`begin_ns`). At 256 KiB logs on titan each long hold with no key counted was a range's first, its `begin_range` most of the hold
(361,907 of 395,420 ns, 415,627 of 429,263). The first step's time of those holds by the maps it copied from, a range of
256 (the holds of one map passed 100 µs in their merge):

| Maps | Holds past 100 µs | Entries copied | `begin_range` on its own cpu, µs: mean [lo, hi] |
| ---: | ---: | ---: | --- |
| 1 | 220 | 256 | 12.7 [12.2, 22.0] |
| 2 | 5 | 512 | 79.4 [71.2, 84.3] |
| 3 | 5 | 768 | 118.5 [105.7, 131.4] |
| 5 | 9 | 1,280 | 184.4 [173.5, 200.4] |
| 7 | 51 | 1,792 | 237.1 [229.7, 263.5] |
| 9 | 17 | 2,304 | 324.6 [305.2, 415.6] |

A second map multiplied a copy's time by six, for twice the entries: one map's copy is already in key order, and the
sort of several maps' interleaved copies is where the time went.

**Checked on titan while it was built** (2026-12-20, `what_an_index_step_costs` built for znver1 from the tree as it
stood, one round and then two, through `shoal-spike-scan/results/i486/host.sh`, titan's tmdb node, timers and governor
held; records in `../shoal-benchmarks/shoal-spike-scan/results/i486/wip*`). Each resident read of a sensor's 50,000
days at 16 KiB logs, and of the reads after a restart, which find no delta:

| Tree | Open maps at the load | Cost a key on their own cpu, ns | Steps a read | Steps past 100 µs on their own cpu, a read |
| --- | ---: | ---: | ---: | ---: |
| the merge alone, each map searched (`wip`) | 232 | 1,639 to 2,897 | 1,772 to 2,876 | 13 to 55 |
| and each map's bounds read from its leaves (`wip2`) | 234, 236 | 507 to 820 | 621 to 1,064 | 2 to 6 |
| and kept in the tree (`wip3`, the fix) | 233, 235 | 351 to 604 | 489 to 863 | 0 to 1 |
| the fix, after a restart, no delta | 1 | 394 to 489 | 478 to 1,109 | 0 to 1 |

At 256 KiB logs, 3 to 7 open maps, the first resident read had 0 steps past 100 µs on the merge alone, 0 and 1 with
the bounds read from the leaves, and 0 and 0 with them kept. A search of every map cost about 190 ns a map a step, and
reading its bounds from its leaves about 50; with them kept a key costs what it costs with no delta.

**Measured before and after** (2026-12-20): `what_an_index_step_costs` at `a69ca656` against the fix, each built in a
worktree beside the repo for znver1 with one codegen unit, four rounds ABBA through `host.sh`, each host's tmdb node,
timers and governor held. The reports are `shoal-spike-scan/results/i486/ab-report.md` and `ab2-report.md`, the
records `../shoal-benchmarks/shoal-spike-scan/results/i486/ab*`. The first A/B (`ab`, titan, the fix as first
committed, `975a0d90`) found a key at one map, the default logs, 6 to 7% dearer (159 to 171 ns, the sides' ranges
apart): the heap's step after every entry, which the lone map's path took out. The fix with it (`ab2`), median over
the rounds with their range:

| Host, logs, open maps | Read | Cost a key on its own cpu, ns: before | after | Steps a read: before | after | Steps past 100 µs on their own cpu: before | after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| titan, 16 KiB, 217 to 236 | resident, first | 25,181 [24,678, 26,136] | 562 [551, 622] | 3,449 | 828 | 2,844 [2,830, 2,856] | 0 |
| titan, 16 KiB, 217 to 236 | resident, later | 22,567 [20,571, 24,005] | 472 [389, 565] | 3,314 | 580 | 2,834 [2,821, 2,851] | 1 [0, 1] |
| titan, 256 KiB, 3 to 8 | resident, first | 777 [593, 954] | 388 [345, 408] | 1,402 | 972 | 1 | 0.5 [0, 1] |
| titan, default, 1 | resident, first | 161 [160, 165] | 151 [147, 155] | 336 | 332 | 0 | 0 |
| europa, 16 KiB, 268 to 274 | resident, first | 9,648 [9,476, 9,720] | 127 [124, 131] | 3,251 | 444 | 2,190 [2,145, 2,197] | 0 |
| europa, 16 KiB, 268 to 274 | resident, later | 8,548 [7,984, 9,198] | 120 [118, 124] | 3,214 | 339 | 2,120 [2,077, 2,176] | 0 |
| europa, default, 1 | resident, first | 74.0 [73.0, 84.0] | 71.5 [69.0, 74.0] | 331 | 332 | 0 | 0 |

The reads after a restart, which find no delta's share, moved with how many runs each side's load left, not with the
change. **The item's criterion is not met**: on titan, 5 of the 8 later resident reads at 217 to 236 maps held one step
past 100 µs on its own cpu, each a whole step of 90 to 160 keys, and two first resident reads at 256 KiB logs (4 and 5
maps) held one that counted no key, 113 and 123 µs. Reads with no delta hold both kinds too (the default logs' reads
after a restart, 0 to 4 a read on both sides): item 487's, not the copy's.

## The fix

**The maps are merged as they are copied** (`begin_range`, `MapHead`, `sift_down`, `advance_first`, `horizon_at_last`,
`shoal-core/src/server/tables/storage/fs/order_index/mod.rs`).

- Each map whose share of the range is not empty has a head in a heap least first: by encoding, and of one encoding the
  newer map's first. A map wholly at or above the lower bound starts at its first entry, and only a map the lower bound
  falls inside is searched for it.
- The first head's entry is copied, and every head at that encoding moves past it, the older maps' entries of it
  shadowed by the one copied. While one map keeps holding the least encodings, as a load's maps do, a step past an
  entry costs two comparisons.
- The copy stops once it holds as many live entries as the range hands back or as many removals as it passes over,
  counted on the merged entries: `finish_range` answers every live entry of the delta and counts every removal, since
  the delta is newer than every run, so the range can take no more of it whatever its maps.
- A copy that stops with a head still below the upper bound bounds the range at the last encoding it copied, as a map
  stopped short did: every map's entries at or below it were taken or passed over.
- The copies come out in key order, one a key, so nothing is sorted or deduplicated, and a copied entry no longer
  carries its map's rank.
- **Once one head is left its map's entries are copied straight on**, from its cursor to the range's end or what the
  range can use, with no step of the heap: a range over one map, or the tail of one over many once the other maps
  end, costs a key what one map's copy did before. With the heap's step after every entry a key at one map cost titan
  6 to 7% more than before; with the lone map's path 6% less (*Evidence*).
- The heap's buffer is the range's (`RangeRead::heads`), emptied as the copy ends and kept from range to range, so a
  warmed range read still asks the allocator for nothing.
- A snapshot, which bounds neither, copies its whole range the same way.

**Each map keeps a copy of its least and greatest encodings** (`DeltaTree::first_key`, `last_key`, its `least` and
`greatest`, `shoal-core/src/server/tables/storage/fs/order_index/delta.rs`), so a range rules a map in or out, and
orders a head still at its map's first entry, by reading the delta's maps alone, never their leaves.
- An insert that lands first in the first leaf takes the least, and one that lands last in the last leaf the greatest:
  two comparisons of positions, and a copy of the key, which a load's puts make every time.
- An encoding past the thirty bytes a key holds in place is not copied, and is read from the map's leaves instead
  (`OrderKey::inline`), so no insert allocates for it.
- A map being drained holds none, and a tree taken again from the pool starts with none.

Without them the merge alone left a step a search of every map: on titan at 232 open maps a key cost 2,668 ns and a
read 13 to 55 steps past 100 µs, about 190 ns a map a step; with the bounds read from the leaves, about 50 ns a map a
step remained, each map's first encoding three dependent loads away (*Evidence*).

No archived byte, frame or figure moved.

## Alternatives rejected

- **Each map's copy stopped at the least encoding another stopped short at**, the item's second direction. Its bound
  depends on the order the maps are copied in: newest first, a load's maps each copy their share before the oldest
  lowers the bound, and maps whose days interleave copy their share whatever the order. And it still sorts.
- **The merge by a look at every map's head an entry.** At hundreds of maps a key would cost every map a comparison,
  about what the copy did. A heap costs a key its depth at most, and two comparisons while one map holds the least
  encodings.
- **A copy made lazily, as `finish_range`'s merge reaches its end**, set aside by
  [Resolved #462](ordered-range-copy-held-to-its-answer.md#alternatives-rejected) for the same reason: a copy made
  after an await sees an apply or a commit under it.
- **Each map's bounds read from its leaves**, the first leaf's first entry and the last leaf's last, with no copy kept.
  A map is then three dependent loads away from its first encoding, and at 234 maps on titan they cost about 50 ns a
  map a step, a key 507 to 820 ns and a read 2 to 6 steps past 100 µs (*Evidence*).
- **Each map's bounds kept by `keep`, beside the map**, compared with every put. The tree knows from a put's position
  whether it is a new first or last, with no comparison of keys.
- **Fewer open generations**, by committing maps sooner. Whether an index's compactions trail its writes is the
  compactor's and the load's, and a range must be bounded whatever it meets.

## Invariants to uphold

- **The copy holds the newest map's entry of each encoding, in key order, one a key.** `finish_range` merges it with
  the runs as one sorted list, newer than all of them. A heap that put an older map's head first of an encoding would
  answer an entry a newer map overwrote or removed; `a_range_over_many_maps_answers_the_newest_of_each_key` fails.
- **The copy stops at what the range can use, counted on its merged entries**, `limit` live or `max_removed`
  removals: no more, or the copy grows with the maps again (`a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer`);
  never fewer than the range answers, or it stops early for nothing.
- **A lone head copies to the stops the heap does**: the range's end, `limit` live entries or `max_removed`
  removals, bounding the range at its last encoding when it stops with more of the range left. Every range over one
  map takes it, so the one-map tests below fail if it does not.
- **A copy that stops with more of the range in a map bounds the range at its last encoding.** Past it a run's entry
  could be one an uncopied map entry shadows; `a_range_stops_at_its_share_and_resumes` and
  `a_range_over_a_newer_maps_removals_answers_the_whole_range` fail without it.
- **A range passes over one removal at least** (`max_removed` is held to one), so a copy that stops has copied the
  encoding it bounds the range by.
- **A map's kept least and greatest are its first and last encodings, or none.** An insert that lands first in the
  first leaf or last in the last leaf replaces them, an encoding too long to hold in place leaves none and is read from
  the leaves, and a drained or pooled tree holds none: a stale bound would rule a map out of a range it holds part of,
  or order its head wrong. `a_maps_bounds_are_its_least_and_greatest_held_in_place_or_not` fails.
- **Nothing is awaited between the first seek and the copy's last entry.** A head is a position in a map that an apply
  moves.
- **The heap's buffer holds only positions**, and is emptied as the copy ends: `a_warmed_range_read_allocates_nothing`
  fails if it is made anew.

## Still open

- **A step reads every open map's kept bounds**, a few bytes a map in the delta's own vector, and searches the one or
  few the lower bound falls inside.
- **The item's criterion is not met** (*Evidence*): titan's later resident reads at 217 to 236 open maps hold one step
  past 100 µs on their own cpu in 5 reads of 8, whole steps of 90 to 160 keys, and a first read after a load of 4 or 5
  maps sometimes one that counted no key. Neither is the delta's copy, and reads with no delta hold them too: they are
  [item 487](../known-issues.md#487-an-ordered-reads-index-steps-on-a-zen1-host-still-pass-100-µs-on-their-own-cpu-a-few-times-in-a-hundred-thousand)'s,
  whose evidence now says so.
- **How many open generations a node's index holds under a real write load** is still not established.
- **An ordered read's index steps on the Zen1 hosts that pass 100 µs on their own cpu on M27's exit side cluster**,
  whose declared table took no write while it was read, are not this item's
  ([item 487](../known-issues.md#487-an-ordered-reads-index-steps-on-a-zen1-host-still-pass-100-µs-on-their-own-cpu-a-few-times-in-a-hundred-thousand)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer` (`shoal-core/src/server/tables/storage/fs/order_index/tests.rs`) | A range of 256 or of 16 over 270 maps of a load's days, or over 64 maps of interleaved days, copies more than its limit (27,000 entries over the 270 before the fix), answers other days, or a whole read misses one |
| `a_range_over_many_maps_answers_the_newest_of_each_key` (`order_index/tests.rs`) | A range over 90 open maps and three runs, of random puts, removals and days overwritten in every map, answers other than the model at a limit of 1, 10, 256 or 4,096, or in a snapshot |
| `a_warmed_range_read_allocates_nothing` (`order_index/tests.rs`) | A warmed range over a run and two maps allocates: the heap's buffer made anew |
| `a_maps_bounds_are_its_least_and_greatest_held_in_place_or_not` (`order_index/delta.rs`) | A map's least or greatest after an insert, kept in place or read from its leaves for a key of up to sixty bytes, is not the model's, or a drained or pooled map holds one |
| `a_map_agrees_with_a_btree_by_lookup_and_walk` (`order_index/delta.rs`) | A map of three levels holds another least or greatest than the model's |
| `a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer`, `a_range_over_a_newer_maps_removals_answers_the_whole_range`, `a_range_stops_at_its_share_and_resumes`, `a_range_is_its_live_entries_in_order_wherever_they_lie`, `a_snapshot_reads_its_entries_as_they_stood` (`order_index/tests.rs`) | A range or a snapshot over the merged copy answers other entries than the model's, or stops without moving on; those over one map, by the lone map's path, copying past what the range can use or bounding it elsewhere than its last copied encoding |
| `ordered_pages.rs`, `ordered_page_sheds.rs`, `ordered_scans.rs`, `ordered_steps.rs`, `ordered_index.rs` (`shoal/tests/`) | An ordered page's entries out of order or other than its rows' |
| `what_an_index_step_costs` (`ordered_steps.rs`, ignored) | A timing: an index step's holds over an index of as many runs and open maps as `SHOAL_ORDERED_LOG` makes |

## Related

- [Resolved #468](ordered-index-steps-by-their-cost.md), whose attribution found it and whose learned step size it
  leaves as it was, and [Resolved #462](ordered-range-copy-held-to-its-answer.md), which held each map's copy to what
  the range could answer of it and set aside a merge in place of the sort.
- [Item 487](../known-issues.md#487-an-ordered-reads-index-steps-on-a-zen1-host-still-pass-100-µs-on-their-own-cpu-a-few-times-in-a-hundred-thousand),
  the steps past 100 µs on the side cluster, filed beside it.
- [F162](../../features/order-index-storage.md), the index, its delta and its range read, and
  [F166](../../features/ordered-pages.md), the ordered page.
