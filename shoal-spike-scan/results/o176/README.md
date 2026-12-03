# O176's before and after: a scan's spec read once a page, and sent uncopied

## What was measured

[O176](../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)
said a scan's spec was copied into every page three times on the client and twice on the node. It also said the spec
was validated and deserialized at a page's admission, again at its route or its wait, and again for every walk whose
rows or fold it wrote. As decided with the user, it was measured in process before it was applied.

- **Side A** is the commit before (`eaa9fbb6`), with the harness and the counter of the specs a shard reads
  (`ScanFigures::specs_read`), and no change to any path.
- **Side B** is O176 (`21a1a71e`):
  - the spec read once at the page's first admission, into a `ReadSpec` the page's ask carries through its route,
    its wait and its task;
  - the spec's bytes a slice of the frame the node read;
  - one buffer on the client that every page shares, written as the second part of its frame.

[The predictions](predictions.md) were written before either side ran in release. The raw runs, the profiles and the
scripts that took them are in `../shoal-benchmarks/shoal-spike-scan/results/o176/`.

**The decision rule, set before either side ran.** The candidate is applied only if both hold:

1. In the 3,000-title way, the shard's cpu a page is lower than side A's, the ranges disjoint.
2. No way is slower than side A beyond its ranges, by its shard's cpu or by its wall time.

Otherwise the result goes to the user before anything is applied.

**Rule 1 held by a multiple. Rule 2 missed by 2% on the one-kind way.** That went to the user, as the rule says, with
a profile of the miss, and is settled below.

## How it was run

`what_a_spec_costs` (`shoal/tests/scan_cpu.rs`, ignored) ran each side's release build, made one after the other in
`target/lab/o176-ab/wt-before` and `wt-after`, beside the sibling forks.

- **Where.** In process on europa:
  - the shard on cpu 8 (`SHOAL_O176_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14;
  - storage on the Optane, `/optane/o176`, wiped before each run;
  - europa's tmdb node stopped, and reef.service never touched;
  - the cpus on the `powersave` governor, the host's own, on both sides.
- **Rounds.** Four rounds a side, in the order A B B A B A A B (`inproc.sh`). A round's figure is the median of its
  three runs.
- **The report.** `inproc-report.py` turned the runs into [the side by side tables](inproc-report.md).
- **The table.** One table of 200,000 items with 64 B bodies, one a partition, over every tablet of one shard. Every
  row was resident.
- **The ways.** Each was scanned whole in rows at a page's default bounds, or as a sum of its kept rows' kinds:
  - no filter;
  - one kind in a hundred;
  - that kind and 300 titles;
  - that kind and 3,000 titles (55,848 bytes of spec);
  - the aggregate under the 3,000-title filter.

## What it did

The shard's cpu a page, median and range over four rounds a side:

| Way | A, ms | B, ms | B/A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| no filter (201 pages) | 1.13 [1.12, 1.14] | 1.14 [1.14, 1.14] | 1.009 | yes |
| one kind (7 pages) | 27.77 [27.65, 28.26] | 28.33 [28.29, 28.43] | **1.020** | yes |
| one kind, 300 titles | 32.59 [32.23, 33.17] | 28.44 [28.34, 28.75] | 0.873 | yes |
| one kind, 3,000 titles | 80.35 [76.83, 83.96] | 29.06 [29.01, 29.31] | **0.362** | yes |
| aggregate, 3,000 titles | 80.05 [76.26, 83.86] | 28.77 [28.60, 28.97] | 0.359 | yes |

- **The spec's reads went from one a walk to one a page.** The 3,000-title way read its spec 4,112 times for 7
  pages on side A and 7 times on side B. No filter read 4,497 times for 201 pages, against 201.
- **The page tasks.** Under the 3,000-title filter they spent 372.7 ms on side A and 20.4 ms on side B. Side A held
  27 to 1,311 polls past 100 µs a run, side B none. Wall time fell as the cpu did, 0.364 times.
- **Every run on both sides took the same pages, walks and rows.**
- **The miss.** The one-kind way spent its shard 194.4 ms [193.5, 197.8] on side A and 198.3 [198.0, 199.0] on side
  B, and its wall time was 1.021 times, both disjoint.
  - The loop's capture and encode steps account for most of it: 70.3 ms against 74.0, 1.052 times, disjoint. The
    pages' tasks account for 17.2 against 17.9, 1.044 times, not disjoint.
  - No filter's steps were 1.030 times, disjoint, and its shard's cpu 1.009 times, disjoint by its narrow ranges,
    though its wall time was not.
  - O176 changes nothing the steps run, and its task does strictly less a walk.

## The miss, profiled

**Profiling it.** `perf.sh` ran each side twice under `perf record -e cycles:u -e instructions:u -F 4000`, in the
order A B B A, the same harness and placement. `perf-symbols.py` compared the shard thread's symbols across them.

- **Under perf the one-kind way did not separate.** Side A spent 198.0 and 202.0 ms, side B 199.6 and 198.9. Side
  B's steps were still about 2 ms higher: 72.0 and 73.6 against 74.5 and 74.1.
- **The one-kind way alone.** In the profile's window over its three runs, both sides ran the shard at the same
  rate: about 667M instructions and 445M cycles every 100 ms, the same IPC. So side B's extra time there is about as
  many more instructions, not the same instructions run slower.
- **No symbol O176 changed holds the extra.**
  - Side B keeps `UnsortedPartition::serialize_unsized` out of line, where side A inlines it into
    `to_bytes_in_with_alloc`.
  - On side B, `scan_rows`' closure and `PendingWalk::finish` carry more instructions, and `to_bytes_in_with_alloc`
    fewer.
  - glommio's `yield_if_needed` is inlined into fewer callers on side B.
  - glibc's malloc internals ran fewer instructions on side B in that window (348M against 431M) but more cycles
    (293M against 212M).
  - Over the whole run, the walk's capture (`PendingWalk::capture_saving`) ran the same instructions on both sides,
    671.1M against 673.9M, in 4.5% more cycles on side B.
- **The workspace sets no release profile**, so its release builds take 16 codegen units and no LTO. A change to
  `shoal-core`'s scan path repartitions them, which moves inlining across the crate.
- **What is not known.** The extra instructions were not pinned to a symbol.

## Again with one codegen unit a side

Both sides were built again with one codegen unit each (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, each in
`target-cgu1`, no change to the repository). They were run as before, four rounds a side in the order A B B A B A A B
(`inproc-cgu1.sh`), and reported in [their own tables](inproc-cgu1-report.md):

| Way | A, ms | B, ms | B/A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| no filter | 1.09 [1.09, 1.11] | 1.11 [1.10, 1.12] | 1.015 | no |
| one kind | 27.42 [27.08, 27.44] | 27.41 [27.14, 27.70] | **1.000** | no |
| one kind, 300 titles | 32.06 [31.49, 32.76] | 27.38 [27.16, 27.62] | 0.854 | yes |
| one kind, 3,000 titles | 80.30 [76.04, 83.97] | 28.08 [27.94, 28.26] | **0.350** | yes |
| aggregate, 3,000 titles | 79.55 [75.02, 84.19] | 27.75 [27.72, 28.14] | 0.349 | yes |

- **Both clauses of the rule hold.** The 3,000-title way is 0.350 times, disjoint. No way is slower beyond its
  ranges, by the shard's cpu or by wall time: no filter's wall time was 1.017 times and one kind's 1.000, neither
  disjoint.
- **The one-kind way's page tasks** were 0.967 times, disjoint (17.0 ms against 16.4), as a task that no longer reads
  its spec a walk should be.
- **The miss came from the build.** Under the default 16 codegen units the two builds inline differently in code
  O176 never touches. Built as one unit each, they do not differ there.

## The predictions, held or missed

1. **The count tests pass on side B: held.** One spec a page, in rows, as an aggregate and ordered, on one shard or
   several.
2. **The 3,000-title way, 0.15 to 0.4 times: held,** at 0.362. A release read of its 55,848-byte spec cost about
   90 µs (the way's cpu less one kind's, over 4,105 walks), under the 100 to 200 µs predicted.
3. **The aggregate's way, as the rows': held,** at 0.359.
4. **The 300-title way, 0.6 to 0.85 times: missed narrowly,** at 0.873. Its read cost about 8 µs, a little under
   the 10 to 20 µs predicted, out of a scan that cost less than expected.
5. **No filter and one kind, within side A's ranges or up to 3% lower: missed.** No filter was 1.009 times and one
   kind 1.020 times, both disjoint. Where the extra lies is profiled above.
6. **Task polls past 100 µs, about one a walk on side A: missed.** A release read of about 90 µs is mostly under 100 µs,
   so side A held 27 to 1,434 a run, not about 4,100. Side B held none, as predicted.
7. **Wall time falls about as the cpu does: held,** 0.364 times in the 3,000-title way.
8. **The same pages, walks, rows and reads on both sides, only `specs_read` moving: held.**
9. **The client's copies are not seen here: held.** Nothing in the figures prices them.

## What was decided

The rule's miss went to the user with the first A/B's figures and the profile. The user chose to confirm it with
codegen-units=1 on both sides before deciding.

**Applied** (2026-12-03). Built as one codegen unit a side, both clauses of the rule hold:

- the 3,000-title way spends 0.350 times its shard's cpu a page, disjoint;
- the aggregate under it 0.349 times, disjoint;
- the 300-title way 0.854 times, disjoint;
- no way is slower beyond its ranges.

The default build's 2% on the one-kind way is the build's, and no less a part of every release build in the workspace
([item 66](../../../docs/src/appendix/known-issues.md#66-the-release-profile-nothing-has-been-reading)). Whether A/B
builds fix one codegen unit is left to the user, in [the todos](../../../docs/src/appendix/todos.md#an-in-process-ab-built-with-one-codegen-unit).

Found on the way, by reading: a filter's values are matched against each row by a linear search, so a filter of
thousands of values costs every row thousands of comparisons. It is filed as
[O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row).
