# 368, 470. rkyv's check never held an archived map's stored count to the entries it holds

Every archived value Shoal reads from a peer is validated by rkyv's `bytecheck` before anything
reads it. That covers a bundle at a server's front door (`Queries::access`), an answer at a client
(`RkyvSupport::access` in `ShoalResponse::new`), and a scan's partitions at the client's reader
([F132](../../features/whole-partitions-in-answers.md)). rkyv archives a `BTreeMap` as a B-tree of
fixed-size nodes and a `HashMap` as a swiss table. Each keeps its count of entries beside its root,
and each one's iterator counts down from that count. rkyv 0.8.12's check never compared either count
with what the map holds. Item 368 is the B-tree's half, filed by F132 when its byte-flipping test
panicked inside rkyv. Item 470 is the hash table's, found from reading rkyv's source while fixing 368.
Both are fixed by rkyv 0.8.18, whose own check counts both, and which the workspace now requires.

## Symptom

**A B-tree whose stored count is below its entries (368)**

- *How it shows:* the map validated. Its iterator then counted below zero:
  - a panic where overflow checks are on (`attempt to subtract with overflow`, rkyv's `RawIter::next`);
  - in a release build, an iterator whose `len` and `size_hint` were a wrapped number, which a `collect`
    reserves for.
- *Above its entries:* the iteration ended early and silently.
- *Where it reached:* any row's `BTreeMap` field in a client's insert, or in a node's answer. Only a
  scan's partitions were guarded, by the reader's own count pass (`Judged::counted`).

**A hash table whose stored count is above its full buckets (470)**

- *How it shows:* the map validated, as long as the count was still below the table's capacity. Its
  iterator then walked control groups past the table's last full bucket, with no bound, until the
  count was spent. It read past the table's control bytes, and treated what lay there as buckets.
- *What that is:* memory unsafety in code that bytecheck had just called safe to read.
- *Below its full buckets:* the iteration ended early.
- *Where it reached:* any row's `HashMap` or `HashSet` field, on either path.

**No schema in the workspace has a map field.** So neither was reachable in the workspace's own
programs, but any schema that declared one was.

## Cause

**The B-tree (368).**

- rkyv 0.8.12's `Verify for ArchivedBTreeMap` (`collections/btree/map/mod.rs`):
  - returns at once for a count of zero;
  - otherwise checks the tree from its root: each node's pointer in bounds and claimed once, each
    leaf's length at most its capacity, and every key and value.
- It never sums the entries it checked.
- `RawIter::next` (`iter.rs`) decrements `remaining`, which starts at the stored count, once an entry,
  with no check: `self.remaining -= 1`.

**The hash table (470).**

- rkyv 0.8.12's `Verify for ArchivedHashTable` (`collections/swiss_table/table.rs`):
  - checks the count only against the capacity (`len >= cap` is refused);
  - checks every full bucket's value, and that the wrapped control bytes repeat the first.
- It never counts the full buckets.
- `RawIter::next` returns `None` only once `items_left`, which starts at the stored count, is zero.
  Until then it reads the next control group through `ControlIter::move_next`, whose pointer has no
  bound, and moves the entries' pointer back a group each time.

**The two share a shape.** Each check verified the structure and never the count beside it, and
each iterator trusts that count over the structure.

## Evidence

**Both halves were reproduced** on europa at `4a33add4` (`ScanSupport`, 2026-11-28), on rkyv 0.8.12,
by the tests the fix keeps. Each test changes a valid map's stored count by one either way, and
asserts that validation refuses it:

- `an_archived_b_tree_whose_count_is_not_its_entries_is_refused` and
  `an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused`, in `shoal-proto`,
  through `RkyvSupport::access`;
- `an_insert_whose_maps_miscount_their_entries_is_refused` and
  `an_answer_whose_maps_miscount_their_entries_is_refused`, in `shoal/tests/archived_maps.rs`,
  through a bundle's `Queries::access` and an answer's `RkyvSupport::access`.

All four failed, each at the first count it tried:

```text
test shared::traits::tests::an_archived_b_tree_whose_count_is_not_its_entries_is_refused ... FAILED
test shared::traits::tests::an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused ... FAILED
thread 'shared::traits::tests::an_archived_b_tree_whose_count_is_not_its_entries_is_refused' panicked at
shoal-proto/src/shared/traits.rs:904:26:
a map holding 40 entries and counting 39 validated
thread 'shared::traits::tests::an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused' panicked at
shoal-proto/src/shared/traits.rs:904:26:
a map holding 40 entries and counting 39 validated

test an_answer_whose_maps_miscount_their_entries_is_refused ... FAILED
test an_insert_whose_maps_miscount_their_entries_is_refused ... FAILED
thread 'an_answer_whose_maps_miscount_their_entries_is_refused' panicked at shoal/tests/archived_maps.rs:102:23:
a map holding 40 entries and counting 39 validated
thread 'an_insert_whose_maps_miscount_their_entries_is_refused' panicked at shoal/tests/archived_maps.rs:102:23:
a map holding 40 entries and counting 39 validated
```

The raised count was run first once, with the two counts' order swapped for that run alone. It
validated too: *a map holding 40 entries and counting 41 validated*, for both kinds.

**What an iterator does past a validated count was established differently for each half.**

- *The B-tree's overflow was reproduced* on 2026-11-06, by F132's `every_byte_of_a_body_flipped_never_panics`.
  It panicked inside rkyv on its first run, before `Judged::counted` existed:
  *attempt to subtract with overflow*, at `rkyv-0.8.12/src/collections/btree/map/iter.rs:294:9`.
- *The hash table's read past its control bytes was established by reading the source*, and never
  run. It is undefined behaviour, which no test here should run on purpose.

**rkyv 0.8.18 refuses all of them.** With it, all four tests pass. rkyv now says why each count was
refused:

- *B-tree map claimed to have 39 entries, but actually had 40* (`EntriesLengthMismatch`);
- *hash table contained a different number of elements than indicated by its length*
  (`WrongNumberOfElements`).

**Which release first did so was not looked into.** 0.8.18 was the release in the local registry.

**The workspace passes on it** (2026-11-28, `cargo test --workspace -- --test-threads 6` in `/optane/shoal-target`,
europa's tmdb node stopped). It ran 3,597 tests, of which six failed, every one known:

- items 456, 457 and 460, and both of item 459's rows, which fail alone on the Optane as they did before;
- `snapshot_install_is_atomic_at_every_crash_point`, a setup write refused under load ([item 466](setup-writes-asked-again.md)), passing alone after
  in 36.7 s ([Tests That Fail Under Load](../flaky-tests.md)).

## The fix

**The workspace requires rkyv 0.8.18.**

- *The bump.* `[workspace.dependencies]` says `version = "0.8.18"`, and `shoaladm`'s own `rkyv` says
  the same. The lockfile moves rkyv and `rkyv_derive` from 0.8.12 to 0.8.18. rkyv's default
  `hashbrown` moves from 0.15 to 0.17, which the lockfile already held for another crate, so
  `hashbrown` 0.15 leaves it and no package enters it.
- *Its checks.* 0.8.18's `Verify for ArchivedBTreeMap` sums each leaf's length and each inner node's
  entries, and refuses a total that is not the stored count. Its `Verify for ArchivedHashTable` counts
  the full buckets it checks, and refuses a count that is not theirs.
- *Its API.* It changes no API this workspace uses. `de::pooling`'s `ErasedPtr`, `Metadata` and
  `FromMetadata` moved to a module of their own, `erased`, and are re-exported where they were. The
  validators' diffs are their tests moving.
- *No frozen byte moved.* Every test that freezes an archive's bytes passes unchanged:
  - `engine_partitions_archive_to_frozen_bytes`;
  - `undeclared_queries_and_intents_archive_to_frozen_bytes` (since item 453 `queries_and_intents_archive_to_frozen_bytes`);
  - `a_logged_chain_is_the_bytes_it_always_was`;
  - `chunk_format_is_frozen`;
  - `generated_rows_archive_to_frozen_bytes`;
  - the schema and table fingerprints;
  - the partition keys' hashes.

**So every validation holds both counts.** That covers a client's bundle at a server, a node's answer
at a client, a scan's partitions, and the engine's own archives and snapshots, whose B-trees a read
validates.

**The scan reader's own count pass is gone.** `Judged::counted` and the `visit` walk over every
partition that set it are removed from `shoal-proto/src/shared/partitions.rs`, and so is the
reader's check of it in `PartitionPage::read`.

- *Why it could go:* a partition whose count is not its entries is now refused where its root is
  validated, as `PartitionBodyError::Invalid`, with rkyv's reason.
- *What it saves:* `judge` makes one pass over a partition's entries where it made two.
- *Its test stays:* `a_partition_whose_count_is_not_its_entries_is_refused` now expects rkyv's own
  refusal.

**What it costs a node: nothing the runs can show.** titan's before and after of M24's reference cell put every
figure's ranges inside each other.

- *The host:* titan, an AMD Ryzen Embedded V1756B (Zen1, four cores and eight threads), at the `performance`
  governor, its tmdb node stopped. Both were put back after.
- *The two sides:* `shoal-workload` built for `znver1` from `4a33add4` (rkyv 0.8.12) and from `74fa103d` (rkyv 0.8.18).
- *How each run went:* the shards on cpus 2 and 4, the client on 6 and 7, and `/opt/shoal` wiped before every run.
- *The rounds:* `shoal-spike-scan/results/m24-ab-host.sh`, eight rounds of its three arms, the first side
  alternating by round (2026-11-28).
- *The data:* the runs are in `../shoal-benchmarks/shoal-spike-scan/results/i368-ab/`, and the whole report is
  `shoal-spike-scan/results/i368-ab/report.md`.

| Arm | Figure | Before, median [range] | After, median [range] | After ÷ before | Ranges |
| --- | --- | --- | --- | --- | --- |
| `macro/grid/unsorted/r50/1024` | operations a second | 8,120 [7,777, 8,251] | 8,208 [7,362, 8,344] | 1.011 | within |
| `macro/grid/unsorted/r50/1024` | read p99 µs | 398 [379, 471] | 398 [367, 723] | 1.000 | within |
| `macro/grid/unsorted/r50/1024` | write p99 µs | 15,049 [13,868, 15,656] | 14,203 [12,924, 15,248] | 0.944 | within |
| `macro/grid/unsorted/r100/1024` | operations a second | 69,412 [63,068, 73,107] | 71,214 [65,285, 73,232] | 1.026 | within |
| `macro/grid/unsorted/r100/1024` | read p99 µs | 842 [779, 929] | 830 [795, 926] | 0.985 | within |
| `macro/get_ephemeral` | operations a second | 68,155 [58,453, 69,245] | 67,935 [54,944, 69,135] | 0.997 | within |
| `macro/get_ephemeral` | get p99 µs | 379 [367, 527] | 372 [367, 489] | 0.982 | within |

None of the reference cell's rows holds a map, so no run exercises the new counts. What the table shows is that
nothing else in the six releases between the two sides moved what every query pays, its bundle's validation
included.

## Alternatives rejected

**A check generated beside each row, which walks each archived map after validation.** It was this
item's fix direction, and it is the guard F132 wrote for a partition, extended to rows.

- *It cannot see inside a nested type.* The table derive sees only a field's syntax. A `BTreeMap`
  inside a struct of the user's, or inside a `Vec`, an `Option` or an enum, is invisible to it.
- *It needs every path to remember to call it.* Each place a peer's bytes are validated would need a
  second call, and a new path would need one too.
- *It walks the same nodes twice.*

rkyv's own check covers every archived map wherever it lies, at the one call every path already
makes, as part of the walk it already does.

**A fork of rkyv beside the repository**, as `openraft` and `base2histogram` are, carrying the two
checks.

- *It was the plan until exploring found 0.8.18:* two small changes to `verify`, entered through
  `[patch.crates-io]`.
- *Why not:* upstream holds both counts already, and a fork is a branch to rebase at every release.

**Keeping `Judged::counted` as a second guard.** After validation it can never be false, and it costs
a walk of every partition's nodes a client reads. The `shoal-proto` tests pin rkyv's refusal instead:
a lockfile that resolved an older rkyv fails them.

## Invariants to uphold

- **rkyv is 0.8.18 or later.** Every reader of a peer's archived map depends on its check:
  - the iterators trust the stored count;
  - `judge` iterates a partition without a pass of its own.

  Never lower the workspace's floor. If the lockfile is ever regenerated or downgraded, run
  `shoal-proto`'s two `traits::tests`: they fail on 0.8.12.
- **No archived map from a peer is read before it is validated.** Every path that reads one validates
  it first, as each does today:
  - `Queries::access` at the front door;
  - `RkyvSupport::access` at a client;
  - `validate` in the scan reader.

  `ShoalDatabase::unarchive_queries` reads unchecked only bytes `Queries::access` already validated.
- **A change to rkyv's version reruns the frozen-bytes tests above**, since a release that moved an
  archived layout would be an archive format change.

## Still open

- **rkyv's other archived collections were not studied** for the same shape, a count trusted over
  what holds it: `ArchivedIndexMap`, `ArchivedIndexSet` and `ArchivedVecDeque` among them.
  - Vectors and strings are a pointer and a length checked against the buffer, so they cannot miscount.
  - No schema in the workspace uses the others.
- **The releases between 0.8.12 and 0.8.18 were not read**, so which one first held the counts is not
  known here.
- **No run measures what the new counts cost a row that holds a map.** No schema in the workspace has
  one, and the reference cell's rows hold none. The counts add one integer to each B-tree node or full
  bucket that validation already visits.

## Tests

| Test | Where | What breaks if this is reverted |
| --- | --- | --- |
| `an_archived_b_tree_whose_count_is_not_its_entries_is_refused` | `shoal-proto`, `shared::traits::tests` | On rkyv 0.8.12 a B-tree of 40 entries counting 39 or 41 validates (368) |
| `an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused` | `shoal-proto`, `shared::traits::tests` | On rkyv 0.8.12 a hash map of 40 entries counting 39 or 41 validates (470) |
| `an_insert_whose_maps_miscount_their_entries_is_refused` | `shoal/tests/archived_maps.rs` | A bundle inserting a row whose map miscounts its entries validates at `Queries::access` |
| `an_answer_whose_maps_miscount_their_entries_is_refused` | `shoal/tests/archived_maps.rs` | A get's answer whose row's map miscounts its entries validates at `RkyvSupport::access` |
| `a_partition_whose_count_is_not_its_entries_is_refused` | `shoal-proto`, `protocol::scan::tests` | On rkyv 0.8.12, without `Judged::counted`, the reader iterates a partition counting one below its two entries |
| `every_byte_of_a_body_flipped_never_panics` | `shoal-proto`, `protocol::scan::tests` | The panic inside rkyv's iterator that item 368 was filed from |

## Related

- [F132](../../features/whole-partitions-in-answers.md), whose reader found item 368, and whose count
  pass this removes.
- [F10](../../features/framing-and-protocol-evolution.md) and
  [the wire protocol](../../architecture/wire-protocol.md#validation), where every path's validation is
  listed.
- [F44](../../features/repair.md), whose checksum is what a record of the engine's own was trusted by
  before its B-tree's count was checked too.
