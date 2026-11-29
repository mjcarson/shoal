# 367. The partitions micro bench did not compile

`shoal/benches/partitions.rs` is the micro layer's bench of the partition layer
([F3](../../features/performance-harness.md)). Its criterion arms are what an
[optimizations](../optimizations.md) entry about how a partition is held is judged on. It reaches
`SortedPartition` and `MaybeLoaded` through `shoal-core`'s `tables::bench_exports`, which exists
only under the `bench` feature, so `shoal/Cargo.toml` declares it with
`required-features = ["bench"]`. [F132](../../features/whole-partitions-in-answers.md) found it
broken on 2026-11-06, while it moved the partitions' archived layout into `shoal-proto`, and filed
it. It had not compiled since 2026-09-25. The fix changes no product code and no benchmark id.

## Symptom

`cargo check -p shoal --benches --features bench` failed with nine errors in the bench:

```text
partitions.rs:162:51: error[E0277]: the trait bound `Result<AlignedVec, rkyv::rancor::Error>: tables::partitions::StableBytes` is not satisfied
partitions.rs:162:5: error[E0271]: type mismatch resolving `<SortedPartition<_> as PartitionSupport>::Resident<_> == ValidatedArchive<_, _>`: expected `ValidatedArchive<_, Result<_, Error>>`, found `ValidatedPieces<SortedPartition<_>, _>`
partitions.rs:305:92: error[E0308]: mismatched types: expected `&[u8]`, found `&Result<AlignedVec, Error>`
partitions.rs:322:88: error[E0308]: mismatched types: expected `&[u8]`, found `&Result<AlignedVec, Error>`
partitions.rs:361:24: error[E0308]: mismatched types: expected `Box<SortedPartition<TitleByKeyword>>`, found `SortedPartition<TitleByKeyword>`
partitions.rs:435:48: error[E0599]: no method named `len` found for enum `Result<T, E>` in the current scope
partitions.rs:439:24: error[E0599]: the method `clone` exists for enum `Result<AlignedVec, rkyv::rancor::Error>`, but its trait bounds were not satisfied
partitions.rs:512:53: error[E0599]: no method named `len` found for enum `Result<T, E>` in the current scope
partitions.rs:525:88: error[E0308]: mismatched types: expected `&[u8]`, found `&Result<AlignedVec, Error>`
```

So no micro arm of the partition layer could run. That ruled out `cargo bench -p shoal --features bench`,
`shoal-bench run --layer micro`, which runs one `cargo bench` per bench target, and any `shoal-bench list`
that had to discover its ids again. The `wire` and `routing` benches built and ran throughout, since they
need no feature. A default build, `cargo check --workspace --all-targets` and `cargo test --workspace`
passed throughout.

## Cause

Three changes to the partition layer each broke one thing the bench builds. Nothing that runs
builds the bench, so none of the three saw it.

- **`RkyvSupport::serialize` returns a `Result`** since `5088128f` (2026-09-25, which stopped the
  hot path panicking on its failures). The bench used its value as the bytes in five calls. The
  four that build an archive the arms read failed: `accessible`, `bench_archived_scan`,
  `validate_once`'s bytes and `bench_partition_codec`'s. The fifth, the timed `serialize` arm,
  hands its value to `black_box` and compiled.
- **`MaybeLoaded::Loaded` boxes its partition** since `09c22d38`, the same day
  ([Resolved #150](inline-partition-buckets.md)), so a table's map holds no wider entry for a
  loaded one. The bench's `loaded_get_key` control built one unboxed.
- **A cold sorted partition is held as its pieces** since [F133](../../features/bounded-records.md)
  (`bb09726f`, 2026-11-07). `MaybeLoaded::Accessible` holds a `PartitionSupport::Resident<B>`.
  For a sorted partition that is a `ValidatedPieces`, the validated archive of every record it is
  written in. The bench handed it a bare `ValidatedArchive`, and `bench_exports` did not export
  `ValidatedPieces`. This landed a day after the item was filed, which is why item 367 names two
  causes and the build found three. The second error above is this one.

**Nothing builds the bench.** `required-features = ["bench"]` takes it out of every build that
does not name the feature, `cargo check --workspace --all-targets` and `cargo test --workspace`
among them. No workspace member enables `shoal/bench`, so feature unification never brings it
back. Of the commands that do name the feature:

- `shoal-bench list` caches its ids in `target/shoal-bench/registry.json`. The cache is keyed on
  each bench file's size and modification time (`criterion_list::source_keys`), not on the engine
  code a bench reaches, so a list cached before the engine moved kept answering.
- Only `run --layer micro` and `list --refresh` ask cargo to build the bench. The newest micro
  capture in `docs/perf/runs/` is `f28-rearchive` (2026-08-26), a month before the first break,
  so neither had been asked since.

## Evidence

**Reproduced** on europa at `005c7985` (`ScanSupport`, 2026-11-28): the nine errors above, from
`cargo check -p shoal --benches --features bench --message-format short`, paths shortened. Item
367 was filed from a build on 2026-11-06, before F133, so its count and its causes are of that
tree. The build here is of today's.

With the fix:

- **The check passes**, with no warning from `partitions.rs`.
- **`cargo bench -p shoal --features bench --bench partitions -- --test` passes**: every arm ran
  once and all 63 answered `Success`, in 49 s.
- **No id moved.** `-- --list` names 63 ids, and they are exactly the 63 partition and
  `seek_bytes` ids in `f28-rearchive.micro.json`.

## The fix

- **The four archives the arms read are unwrapped** where they are built, outside any timed
  closure, as the unit tests' own `accessible` in `shoal-core/src/server/tables/partitions.rs`
  does. The timed `serialize` arm still hands its `Result` to `black_box`, so it measures what it
  did.
- **A cold partition is built as a load builds it.** `accessible` holds
  `ValidatedPieces::one(ValidatedArchive::new(raw).unwrap())`, a partition of one record held
  inline, which is what almost every partition a load reads is. `maybe_loaded/*`'s archived arms
  therefore go through `pieces()`, as a real get does. `bench_exports` exports `ValidatedPieces`.
- **The loaded control is boxed**, as a table's map holds one.
- **The two unused `&size` bindings** in the `get_all` closures are `_`, so the bench builds
  without a warning.
- **`archived/*` and `validate_once` still call `RkyvSupport::access` and `ValidatedArchive::new`
  directly.** They are the codec's control and the cost [F4](../../features/validated-archives.md)
  moved, and how a partition's records are held is not theirs to measure.
- **CLAUDE.md builds it.** `cargo check -p shoal --benches --features bench` is a build command
  beside the other feature-gated checks nothing else makes. F3's page no longer says
  `--workspace --all-targets` compiles the benches.

No capture was taken. The arms measure what they did, under the same ids, and no workload or
`shoal.yml` moved.

## Alternatives rejected

**Dropping `required-features`.** `bench_exports` exists only under `bench`, so the bench cannot
build without the feature. Ungated, a bare `cargo bench -p shoal` or
`cargo check --workspace --all-targets` would fail on it rather than skip it. The gate is right.
What was missing was a line that builds through it.

**A workspace member that enables `shoal/bench`, so `--workspace --all-targets` builds it.** Cargo
unifies features across the workspace, so every build of `shoal-core` in a workspace run would
carry `bench_exports`. The builds of one feature set that this repository keeps apart on purpose,
`shoal-client-check`'s regression test among them, would no longer be what they say.

**A test that runs `cargo check` on the bench.** A test that shells out to cargo either takes the
target directory's lock its own run holds, or needs a second target directory and minutes inside a
test. [Resolved #227](stage-profile-build.md#alternatives-rejected),
[Resolved #229](hotpath-build.md#alternatives-rejected) and [Resolved #97](stage-join-storage.md)
rejected the same for the same reason. The runbook line is this repository's mechanism.

**A constructor of a cold partition in `bench_exports`**, such as an `accessible(raw)` beside the
re-exports. It would hide how a cold partition is held from the bench that measures holding it.
It would also put code under a feature that F3's *Performance* table promises is re-exports only.

**Building the partition in pieces**, to measure F133's path. These arms are sized to keyword
partitions of 16 to 4,096 rows, far below `max_record_bytes`. A partition in pieces would be a new
arm with a new id, which belongs to a change of its own, not to this fix.

## Invariants to uphold

- **A target behind `required-features` is built only by a line that names its feature.**
  `cargo check -p shoal --benches --features bench` is that line for `partitions`. A gated target
  added without such a line goes unbuilt the same way.
- **The bench builds its partitions the way the product holds them**: a cold sorted partition as
  `ValidatedPieces`, a loaded one boxed. A change to `MaybeLoaded` or to
  `PartitionSupport::Resident` changes the bench in the same change, and the check line is what
  catches one that does not.
- **No arm's id moves.** Captures join on criterion's ids, so renaming a group, a function or a
  size orphans every capture taken before it. Compare `-- --list` before and after.
- **Fixture bytes are unwrapped outside the timed closures.** An `unwrap` inside one adds a branch
  to what is measured.
- **`bench_exports` stays re-exports only.**

## Still open

- **Nothing runs the check line on its own.** It runs when somebody runs the build commands, as
  every other feature-gated line does.
- **`shoal-bench list`'s cache is still keyed on the bench files alone.** A list cached before the
  engine moved keeps answering while the bench does not build, and `run --layer micro` is what
  finds out. Keying the cache on what the bench links would need the build the cache exists to
  avoid.
- **No micro arm reads a sorted partition in pieces.** F133 is measured by its own ignored timing,
  ~~`the_longest_hold_a_scan_page_makes_on_its_shard`~~ `page_holds::what_a_large_partitions_page_holds_its_shard_for`
  since [Resolved #375](page-hold-was-a-shared-cpu.md).
- **`shoal/benches/wire.rs` warns of an unused import** (`Response as ShoalResponse`) in every
  build. That warning is not this item's.

## Tests

| Test | Where | What breaks if this is reverted |
| --- | --- | --- |
| `cargo check -p shoal --benches --features bench` | `CLAUDE.md` | The nine errors above |
| `cargo bench -p shoal --features bench --bench partitions -- --test` | `shoal/benches/partitions.rs` | It does not build, so no arm runs |
| `cargo bench -p shoal --features bench --bench partitions -- --list`, against the ids of the newest micro capture | `shoal/benches/partitions.rs`, `docs/perf/runs/f28-rearchive.micro.json` | Nothing on a revert. It is what shows that a fix renamed no id |
| `tables::partitions::tests` | `shoal-core` | Nothing: the fix changes no product code |

## Related

- [F3](../../features/performance-harness.md): the micro layer, and `bench_exports`.
- [F4](../../features/validated-archives.md), whose `validate_once` and `maybe_loaded/*` arms
  these are, and [F28](../../features/rearchived-rows.md), whose `build_all` is.
- [F132](../../features/whole-partitions-in-answers.md), which found this.
- [F133](../../features/bounded-records.md), which holds a cold sorted partition as its pieces.
- [Resolved #150](inline-partition-buckets.md), which boxed a loaded partition.
- [Resolved #227](stage-profile-build.md) and [Resolved #229](hotpath-build.md), the other
  feature-gated builds found broken because nothing built them.
