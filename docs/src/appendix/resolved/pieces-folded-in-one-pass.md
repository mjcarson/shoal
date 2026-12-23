# 474. A merge folded a partition's pieces one at a time, walking the whole partition at each

## Symptom

[O164](../optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)'s before
and after on europa (2026-11-29) never finished its first after arm at 1 GiB. A partition of about 2.5 million
400-byte lines was written in chunks of 5,000 through a client, its record bound 1 MiB, and each sealed intent
log's merge rewrote the partition. On the build before O164, the arm of the same partition finished in ten and a
half minutes. On O164's, the shard's thread ran at 100% of its cpu for over forty minutes after the last write.
In that time its active archive grew to 67 GB, with no map intent logged after the writes ended.

## Cause

Since [F133](../../features/bounded-records.md) a sorted partition past `max_record_bytes` is archived as a base
and the pieces its rows continue in. A merge that rewrites such a partition reads every record and folds them over
the base (`FileSystemCompactor`'s load, `compactor.rs`), and so does `fold_chain`, the map's `FoldFn` for a get's
load, a snapshot cut, a scrub, an export and an archive pass of a chain with fragments (a get's load of a base in pieces
under fragments ~~through it~~ decodes and folds them a record a step in its loader since
[O228](../optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)). Both took the pieces as
F61's fragments, which F133 made sound: a piece holds only rows after the record before it, and no tombstone. But
they folded them **one at a time**, through `IntentReadSupport::fold`. A sorted partition's
`SortedPartition::fold_fragment` ends every fold with a `retain` over every row and a `recount`, which runs
`deep_size_of` over every row.

So folding `k` pieces of `r` rows each walked the partition `k` times, about `k²·r/2` rows. At F133's 128 records
that was 64 walks of a large partition's merge. O164 cuts it into up to 945, about 470 walks. A 1 GiB partition's
merge then outlasted the segments sealed behind it, each of which rewrote the gibibyte again.

`SortedPartition::join` had the same shape for a get of a partition in pieces. It appended each piece's tree to the
partition's with `BTreeMap::append`, which rebuilds the whole tree from both at every call. So a join of `k` pieces
moved the partition's rows `k` times.

## Evidence

**Established by reproducing it.** `partitions::tests::a_merges_fold_of_its_pieces_walks_its_rows_once` cuts a
partition of 6,000 rows into about 300 pieces, as a merge reads one past 128 records, and folds them as the merge's
load did. It counts every row a recount walks, through a counter of the tests' own. Against the unfixed tree:

```text
thread 'server::tables::partitions::tests::a_merges_fold_of_its_pieces_walks_its_rows_once' panicked at
shoal-core/src/server/tables/partitions.rs:5096:9:
folding the pieces walked 877369 rows of a partition of 6000
```

That is 146 walks of the partition. The A/B's profile of the busy shard thread (`sudo perf record -t`, 5 s, kept as
`../shoal-benchmarks/shoal-spike-scan/results/o164/merge-fold-profile.txt`) has 40% of its samples in
`SortedPartition::fold` and 36% in `Line::deep_size_of` under it. **`join`'s rebuild was established by reading
the source** of the standard library's `BTreeMap::append`, which merges both maps' iterators into a new tree.

## The fix

**`IntentReadSupport::fold_all`** folds every record after a partition's base in one pass: its pieces in sort
order, then its fragments oldest first. The default folds them one at a time, which is one pass for a type that
folds by replacing itself. A sorted partition's is `SortedPartition::fold_fragments`. It applies every record's
rows and tombstones in turn, then drops the tombstones and recounts **once**. `fold_fragment` is a fold of one.
The merge's load and `fold_chain` deserialize every later record and hand them to `fold_all`.

**`join`** collects every piece's rows in record order, which is sort order, and builds the tree from them once.

## Alternatives rejected

- **Keep the size by deltas through a fold**, as an insert keeps it, rather than recounting. A fold replaces rows
  of unknown sizes and drops tombstones it never counted. A recount is the one derived size, and once a fold is
  cheap.
- **Join the pieces and fold only the fragments.** It is faster still for a partition in pieces, since a piece
  needs no lookup. But the fold would have to tell pieces from fragments, which its `FoldFn` signature does not
  carry, and one pass is already linear in the rows.
- **Fold a merge's pieces in steps.** A merge runs on its compactor's task, not on a shard's loop, so it holds no
  foreground for the fold. The fold's cost was the work itself, not a hold.

## Invariants to uphold

- **A fold of a chain is one pass over its partition**: whatever folds a chain's records hands them all to
  `fold_all`. A loop of `fold` over a chain's records walks the partition once a record. It is cheap only while a
  chain is a few records, and pieces made chains of hundreds.
- **`fold_fragments` leaves what folding its records in turn leaves**: a later record's row replaces an earlier one
  at its key and a later tombstone removes it. The tombstones are dropped only after every record is applied,
  which gives the same result, since a record's tombstone removes a row rather than being kept.
- **A join's pieces are in sort order and disjoint**, as F133's cut writes them, so their rows in record order
  are the partition's rows in sort order.

## Still open

- ~~**A merge still rewrites every piece of a large partition** it merges whole (O167), so a gibibyte partition
  written in batches past a fragment's bound rewrites the gibibyte at every segment. This fix bounds what each
  rewrite costs the compactor's cpu, not how many there are.~~ Since
  [O167](../optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) a merge
  rewrites only the pieces its batch and its fragments land in. One whose writes land in every piece still folds
  them all, in the one pass this fix made.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `partitions::tests::a_merges_fold_of_its_pieces_walks_its_rows_once` | Folding about 300 pieces of a 6,000-row partition walks its rows 146 times, where it may walk them twice |
| `partitions::tests::a_chain_folded_in_one_pass_holds_what_it_does_folded_in_turn` | A one-pass fold of eight fragments, over 200 seeds of overwrites and deletes, leaves other rows or another size than folding them in turn and applying every batch whole |
| `partitions::tests::a_partition_is_cut_into_records_that_join_back` | A join of a cut partition's records holds other rows than the partition |
| `partitions::tests::a_folded_chain_holds_what_a_whole_merge_does` | A fold of one fragment, now a fold of a list of one, leaves what a whole merge does |

## Related

- [F133](../../features/bounded-records.md), which made a large partition a base and its pieces, folded as
  fragments.
- [O164](../optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones), whose 945
  records made the walks seven times as many, and whose before and after found it.
- [F61](../../features/fragmented-partitions.md), the fragments the pieces are folded as.
- [O167](../optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole), the
  rewrite this leaves.
