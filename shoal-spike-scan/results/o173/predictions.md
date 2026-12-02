# O173's A/B: each record a cut page reads validated once

Written 2026-12-02. This was before any release run, and before the change was built. One debug run of side A's new
harness came first, to see that it ran. Its validation counts are quoted below, since they do not depend on the build.

[O173](../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)
was found by reading the code. A page that hands a sorted partition out part way validates a record up to three times:

- `walk_edge` with the page's position, to find where the page goes on;
- `walk_edge` again on the last record it took, to cut there;
- the fold, as the record is handed out.

A page answered in rows validates every piece once more in its encoder. Each validation is a run on the shard of up to
a record, a mebibyte at the default, and none of them yields.

Side B validates a record once, at its first look, and keeps that the record was validated as its table's archived
partition. It also keeps the record's first and last sort keys. Every later look reads the record where it lies: the
table's span and fold, a fold over pieces, and the rows, aggregate and listing encoders. A resident record shared from
its validated archive is not validated by the walk at all. A page in rows validates the copy it hands out, once.
Side A is the commit before. It has the same harness, and since that commit it counts every validation on a walk's
path (`ScanFigures::validated`, `validated_bytes`).

## How it is run

Both sides are release test binaries, each built in a worktree beside the repo, one after the other. They run on
europa, with storage on the Optane. Europa's tmdb node is stopped, and reef.service is never touched. The client runs
under `taskset -c 12-14`. There are four rounds a side, in the order A B B A B A A B, and the data directory is wiped
before each. A difference is a result only when the sides' ranges over the rounds are disjoint.

- **`what_a_cut_partition_costs`** (`shoal/tests/scan_pages.rs`, ignored). It uses one shard on cpu 8
  (`SHOAL_O173_EXCLUDE_CORES=0,...,7`). One group holds 65,536 rows of about a kibibyte, 69.0 MB in 68 records at the
  default record bound. It is scanned whole at a page's default bounds, in rows and in partitions:
  - archived, after two restarts;
  - then resident as its archive's records, once a get has loaded them.

  Three runs a way, each a JSON line. A round's figure for a way is its median run.
- **`where_a_scans_cpu_lands`** (`shoal/tests/scan_cpu.rs`, ignored). Two shards on cpus 8 and 9
  (`SHOAL_SCAN_CPU_EXCLUDE_CORES`). 200,000 unsorted items, resident and then archived, read four ways. Each round's
  table is its median of three runs.

Side A's debug run of `what_a_cut_partition_costs` validated, a run:

| Way | Records read | Records validated | Bytes validated, of 69.0 MB read |
| --- | ---: | ---: | ---: |
| archived, rows | 68 | 169 | 171.9 MB, 2.49 times |
| archived, partitions | 68 | 101 | 102.9 MB, 1.49 times |
| resident, rows | 0 | 202 | 205.8 MB |
| resident, partitions | 0 | 134 | 136.8 MB |

Every page but the last cut the group: 33 of 34 archived, 33 of 35 resident.

## Predictions

1. **Archived, every record read is validated once.** Side B validates 68 records a run in rows and in partitions,
   their bytes the 69.0 MB read. The count is exact, since nothing else is validated on that path.
2. **Resident, the walk validates nothing.** Side B validates 0 records in partitions. In rows it validates 68, the
   copies the encoder reads.
3. **The shards' threads spend less cpu a run in every way of the cut partition but archived partitions, the ranges
   disjoint.** Resident ways lose the most: from 2 or 3 validations a record to 1 or none. Archived rows lose about
   1.5 validations of 69 MB. Archived partitions lose half a validation of 69 MB. That may not be disjoint beside a
   device read's cpu.
4. **The resident ways take less wall time, the ranges disjoint.** They are bound by the shard's cpu. **The archived
   ways stay within side A's wall time.** Their reads are paced by the device's share of scan time (F128). That share,
   and not the cpu, holds an archived scan at this size.
5. **The pages' tasks' polls past 100 µs a run fall in archived rows**, since the encoder validates nothing there.
   **The merges' polls past 100 µs fall in both resident ways**, since a fold of a shared record validates nothing.
   No way's long polls rise.
6. **In `where_a_scans_cpu_lands`, the archived ways' validated bytes a row halve:** rows, filtered, projected and the
   sum. An archived unsorted record is validated by its fold and then by its encoder on side A, and once on side B.
   The resident ways' stay as they are: a resident item's capture is a copy the encoder alone validates.
7. **No way of `where_a_scans_cpu_lands` is slower than side A's range.** The archived ways' shard cpu a row falls,
   perhaps within the ranges: an item's record is about a hundred bytes, which a validation passes quickly beside a
   row's other work.
8. **Every row is handed out once on both sides**, as both benchmarks assert.
