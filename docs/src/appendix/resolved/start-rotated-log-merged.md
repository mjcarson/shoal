# 458. The failed-rotation test read the start's rotated log before its compactor removed it

## Symptom

`a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is` (`shoal/tests/intent_log_failure.rs`) checks that a
rotation whose fdatasync fails fails the log where it is and renames nothing
([Resolved #122](intent-log-failure.md)). It works in three steps:

1. Once the tables are open, it reads the rotated logs under its root.
2. It fails the next rotation's fdatasync.
3. It asserts that the rotated logs are as they were.

On the Optane's XFS that failed in the workspace runs from 2026-11-26 on, and alone there too:

```text
thread 'a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is' panicked at shoal/tests/intent_log_failure.rs:301:9:
a failed rotation left a rotated log behind: []
```

It passed in the repository's `target/` on btrfs. Its comment said the start's own rotation left nothing behind.
[O192](../optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll) loosened the
assertion to *no rotated log that was not there before* when the test failed in its run, without finding why.

## Cause

**Every persistent table's start rotates its log, and that table's compactor removes the rotated file a moment
later.**

- **The start forces a rotation.** A table's construction replays its logs (`read_intents`) and then forces a
  rotation with `compact_if_needed::<R>(true)` (`shoal-core/src/server/tables/persistent/unsorted.rs` and
  `sorted.rs`), whatever the log holds.
  - On a fresh directory this renames an empty `Shard-0-active` to `Shard-0-inactive-1`.
  - It hands the file to the table's compactor as a `CompactionJob::IntentLog`
    (`compact_if_needed`, `shoal-core/src/server/tables/storage/fs.rs`).
- **The compactor removes it.** The compactor runs in the shard's merge queue (`spawn_intent_compactor`).
  - `compact_intent` folds the log into the archives and commits the order index through its generation.
  - It then removes the file with `glommio::io::remove` (`fs/compactor.rs`). Nothing else removes a rotated log.
- **The compactor runs only when the executor gives the merge queue a turn.**
  - The test's schema builds its sorted table first, so that table's rotated log is merged while the unsorted
    table is built.
  - The unsorted table's rotation is the last thing the open does, so `UnsortedRow/intents/Shard-0-inactive-1` is
    still there when the test first reads its root. That read is `std::fs` and never yields.
- **The test's own awaits give the compactor its turn.**
  - Between its two reads the test inserts a row and sweeps the table, whose rotation fails at the injected fault.
    Those awaits are where the compactor runs.
  - Its merge of the empty log takes about 1.1 ms of the executor's time from its first turn, and the test's two
    reads are 0.28 to 0.46 ms apart.
  - Whether the second read still finds the file depends on how far the compactor gets in that window. On btrfs it
    never got there in twenty runs. On XFS it got there in about one run in ten at `2d7a591d`, and in every run tried
    from 2026-11-26 to 2026-12-05.

So the comment was false on both filesystems. On btrfs the first read held the unsorted table's start log too, and
the test passed only because both reads held it.

## Evidence

**Established by reproducing it** against the assertion as it was before O192 (`after == before`), at `2d7a591d`.
For the runs, the test printed what each read held and when, timed from the open's return. Each filesystem ran it
alone ten times:

```text
btrfs (target/), 10 of 10 passing:
I458 btrfs +144.631µs before ["UnsortedRow/intents/Shard-0-inactive-1"]
I458 btrfs +443.751µs after ["UnsortedRow/intents/Shard-0-inactive-1"]

XFS on the Optane (/optane/shoal-target), 9 of 10 passing, the tenth:
I458 xfs +116.757µs before ["UnsortedRow/intents/Shard-0-inactive-1"]
I458 xfs +500.571µs after []
thread 'a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is' panicked at shoal/tests/intent_log_failure.rs:312:9:
a failed rotation left a rotated log behind: [], where ["UnsortedRow/intents/Shard-0-inactive-1"] were before it
```

With the merges held as they ran before O192 (`faults::hold_merge_yields`, in the medium queue with no steps), the
counts were the same: btrfs 10 of 10 passing, and XFS 9 of 10, the tenth's second read finding nothing.

Across the ten runs on each, the two reads were 0.28 to 0.43 ms apart on btrfs and 0.33 to 0.46 ms on XFS. Read
every millisecond after the open instead, three runs on each, the start's log went 1.1 to 1.2 ms after the test
first yielded, on both filesystems:

```text
I458 btrfs +1.685701ms start left ["UnsortedRow/intents/Shard-0-inactive-1"]
I458 btrfs +2.859718ms now []
I458 xfs +1.481956ms start left ["UnsortedRow/intents/Shard-0-inactive-1"]
I458 xfs +2.631476ms now []
```

Before O192 the test failed on the Optane every time it was tried: in the workspace run of 2026-11-26 and alone
after it, and alone on 2026-12-05
(`/optane/shoal-target/i379-alone-a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is.log`). Holding the
merges as before O192 does not bring that back, so something else between those trees and `2d7a591d` moved the
race. What it was is not established.

## The fix

**The test waits for the start's rotated logs to be merged before its fault, and then asks for none.**

- `start_logs_merged(root)` reads the root's rotated logs until there are none.
  - It sleeps 5 ms between reads, so the merge queue has the executor.
  - It fails after 10 s, naming what is left.
- The test calls it once the tables are open, in place of its first read.
- After the failed rotation, the test asserts that no rotated log is there at all.

No engine code changed. The test now passes alone five times of five on btrfs and on the Optane's XFS, as does
its whole binary on each.

Two checks were run against the fix:

- **A rotated log planted after the wait** (`Shard-0-inactive-99`) fails the test: *a failed rotation left a
  rotated log behind: ["UnsortedRow/intents/Shard-0-inactive-99"]*.
- **The wait taken out, with the strict assertion kept**, fails it on btrfs three times of three:
  *a failed rotation left a rotated log behind: ["UnsortedRow/intents/Shard-0-inactive-1"]*.

## Alternatives rejected

- **O192's check alone: no rotated log that was not there before.**
  - It does judge only what the failed rotation added, since that rotation's name, `Shard-0-inactive-2`, can never be
    one the start left.
  - But what it compared against was whatever the device's timing left, and the comment over it stayed false.
  - Waiting makes the first read the same on every filesystem, and turns the start's merge into a checked fact.
- **Holding the compactor until the failed rotation was read.** No fault holds a compactor's job. Adding one to the
  engine for this test would put the failed rotation beside a compactor that never runs so.
- **A start that rotates only a log holding something.** The start's rotation also seals the generation its replay
  wrote into: the table's writes take the generation it opens. That rotation is what every start does, and a test
  is no reason to change it.

## Invariants to uphold

- **A table's start always rotates its log, and hands the rotated file to its compactor**, which removes it once it
  is merged. A test that reads a table's log directory after opening it waits for that file to go, or reads it as
  the start's.
- **A failed rotation renames nothing and asks for no compaction**, so a rotated log found after it, once the start's
  are gone, is its own.

## Still open

- **The race's rate is not explained.** Up to 2026-12-05 it failed on the Optane every time it was tried; at
  `2d7a591d` it fails one run in ten, with the merges in either queue. The fix does not depend on the rate, since
  the test now waits the start's logs out wherever they are.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is` (`shoal/tests/intent_log_failure.rs`) | Without the wait, the strict assertion fails on btrfs, where the start's log is still there after the fault. With `after == before` and no wait, the assertion fails on the Optane's XFS whenever the compactor merges the start's log between the two reads. |

## Related

- [Resolved #122](intent-log-failure.md), the failed log this test checks.
- [O192](../optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll), which moved the
  compactor into the merge queue and loosened the assertion.
- [Resolved #456](apply-batch-held-to-its-bound.md) and [#457](test-disk-that-names-no-cache.md), filed from the same
  workspace run on the Optane.
