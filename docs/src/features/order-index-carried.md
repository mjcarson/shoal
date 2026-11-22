# F165. The order index carried with its tablet's data

M27's third step ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): every path that changes a
tablet's archives without applying its writes makes the tablet's order index entries again from what the archives hold,
crash safely, and a scrub holds a copy's index to its rows. It closes what [F164](order-index-at-apply.md) left: an index
kept only at apply named partitions its copy no longer held once an install, a move, a rehome or a retirement changed
them.

## Context

W8 requires the index carried wherever a tablet's data goes ([W8](../future-work/scans/declared-order.md#the-order-index)).
Four paths change a copy's archives under its index without applying writes: an **install** (a repair's, a lagging
follower's, a move's learner's or a restore's, every one a snapshot installed by the compactor), a **drop** of a retired
copy's tablets, a **rehome** that moves archives between executors, and a **lost or unreadable index**, which mirrors
nothing. The plan's design was F162 gaining range tombstones in its manifest and a rebuild whose runs are ranked at the
tombstone's place ([the plan](../future-work/scans/whats-left-todo.md)). Built, the delta's maps were already placed by
generation and every commit's run outranks the runs before it, so a tablet's entries could be made right with ordinary
puts and removals, and the design below needs no new run kind.

## What it does

- **A reconcile** (`OrderIndex::reconcile`): every map of the delta committed (`Through::All`), each tablet's live entries
  read in order and held to the entries its archived partitions make, the difference put and removed at generation
  zero, below every map a later write opens, and committed again. A write applied after it, at any generation, outranks
  what it put; a run committed before it is outranked by it.
- **Durable marks** (`fs/order_index/pending.rs`): the tablets being made again, one checksummed page of a bit a tablet
  (`{shard}.order-pending`), saved beside, synced, renamed over and its directory synced, as the manifest is. A path
  marks its tablets before their archives change and clears them once their entries are committed; an empty set is no
  file.
- **An install** marks its tablets, makes each installed record's entry as it writes it (the table's encoder,
  `ArchiveMap::order_encoder`, reading the archived row where it lies), and once the map is repointed reconciles the
  tablets against those entries and clears them. The group applies no write to those tablets until the install
  returns, and the log it replays after it outranks what the reconcile put.
- **A drop** of a retired copy's tablets marks them, removes their partitions, reconciles them against nothing, and
  clears them.
- **A table's open** (`FileSystem::make_order_again`), before its logs replay: an index opened with tablets marked
  makes them again from their archives; one opened with no manifest makes every tablet its archives hold again, 64
  tablets at a time so what it holds is bounded; and one whose files do not check (a run, the manifest or the marks) has
  its files removed and is made again whole. A record that fails its checksum is left out, counted and warned of: its
  partition is quarantined and repaired as any is, and the repair's install makes its entry.
- **A rehome** removes every executor's order index files of every table before any file moves, durably, and each
  executor's open makes its index again from the archives it ends with. A resumed rehome removes them again.
- **A scrub's check.** A declared table's canonical cut copies and pins the index's entries of the group's tablets and
  makes every resident partition's entry on the loop, at the cut; its read makes every archived partition's entry and
  holds the two to each other (`OrderCut`). A disagreement is counted (`OrderStats::mismatches`), warned of, and its
  tablets marked, so the copy's next start makes them again. A cut with a corrupt record checks nothing, since what it
  could not read would read as missing entries.
- **Figures.** `OrderStats` gains the tablets reconciled and the entries that put or removed, the mismatches scrubs
  found, and the tablets marked now. `ReplicationVerb::OrderStray` (the fixture's `ORDER_STRAY <table> <tablet>`) puts a
  stray entry for a test of the check, and `OrderStats` (`ORDER_STATS <table>`) reads a table's index's figures;
  `ShoalDatabase::order_index` reaches a table's index on a shard.

## Design choices

- **Corrections at generation zero, not a tombstone.** F162's delta places a new map by its generation and its runs
  rank by when they were committed, so a reconcile that commits everything first and its corrections after makes them
  outrank every run before it and lose to every write after it. A tombstone would have changed the manifest's format,
  every probe, range and merge, and ranked runs by something other than when they were made.
- **The expected entries made from the records the install writes**, read where they lie with no deserialize, rather than
  read back from the map after it is repointed.
- **A scrub marks, and the next start mends.** A reconcile has to hold every write to its tablets back; an install and a
  drop run on the compactor's task while their group applies nothing to them, and a start before its groups start. A
  scrub's check runs beside a group that is applying, so it marks and leaves the mending to the start, as a scrub of
  F89's marks and leaves the mending to the rebuild.
- **A mismatch counted on the index's figures, not the digest report.** The plan named `IntegrityStats`; a digest report
  crosses between copies and is compared, and a copy's index is held to its own rows, so its count lives with the index.
- **Marks a tablet at a time**, a bitmap of 4,096 bits on one page, so every mark and clear is one write and one rename.

## Alternatives rejected

- **Range tombstones in the manifest**, the plan's: above.
- **A reconcile from the scrub's own task.** A write committed to a run between its first commit and its corrections
  would be outranked by them.
- **Rebuilding every tablet at every start**: a start would read every archived record of every declared table.
- **Carrying the index's runs in a snapshot**: a snapshot is a tablet's records, and a run covers every tablet of its
  shard; a copy's entries are a function of its records, so they are made from them.

## Limitations

- **A scrub's mismatch is mended only at the copy's next start**, and its tablets stay marked until then; F166 refuses
  an ordered page of a marked tablet for now.
- **A rebuild of a whole index holds the table's open**: every archived record of the table is read once, at about the
  rate a scrub reads them.
- **An install holds every installed partition's entry** until its reconcile, the encodings and covers of the
  snapshot's live rows, at most 1,279 bytes each: about 20 MB for X10's group of 320,000 partitions.
- **A corrupt record's partition has no entry** until its repair installs it.
- **An index whose files cannot be read at a range** fails that read; it is made again only at the next open.
- **The pending marks name tablets, not tables**: a mark of a tablet makes every entry of it again.

## Invariants to uphold

- **A path that changes a tablet's archives without applying its writes marks the tablet before the change and clears
  it only after its entries are committed.**
- **A reconcile holds every write to its tablets back**, and commits every map before its corrections and its
  corrections before any mark is cleared.
- **A table's index is made again before its logs replay and before its groups start**, so what they put outranks it.
- **A rehome removes every order index file before any file moves**, durably, and again when resumed.
- **A table sets its encoder before it opens its index.**

## Performance

An undeclared table pays nothing: no index, no encoder, a `None` checked once per job. A declared table's install makes
an entry a record it writes, and reconciles each tablet it installed with one range of its entries; a drop reads its
tablets' entries once. A scrub copies its group's entries from the delta and pins the runs on the loop, and reads them
off it. The lab's figures are taken at M27's exit.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_tablets_marks_survive_a_reopen_until_cleared` (`fs/order_index/tests.rs`) | A mark is lost by a reopen, kept after its clear, or a flipped mark is read |
| `a_pending_page_reads_back_its_tablets_and_refuses_a_flipped_byte` (`fs/order_index/pending.rs`) | A marks page reads back other tablets, or any flipped byte of it is read |
| `a_reconcile_makes_its_tablets_what_their_archives_hold` (`fs/order_index/tests.rs`) | A reconcile leaves an entry its archives do not make, misses one, touches another tablet, or outranks a later write |
| `a_snapshot_reads_its_entries_as_they_stood` (`fs/order_index/tests.rs`) | A scrub's pinned entries change under a commit or a merge, or stop at a share of removals |
| `an_index_lost_or_unreadable_is_made_again_from_its_archives` (`shoal/tests/ordered_index.rs`) | A start with its index's files lost or a manifest flipped leaves an index missing its archived partitions (159 missing with the rebuild off) |
| `a_rehome_makes_every_index_again_from_the_archives_it_moved` (`ordered_index.rs`) | A rehome to fewer executors leaves indexes missing the archives it moved (81 missing with the removal off) |
| `the_index_is_carried_by_an_install_a_drop_and_a_scrub` (`shoal/tests/cluster_fixture.rs`) | A move's install leaves the spare's index empty, the copy moved off keeps its entries, a stray entry escapes the scrub, or the copy's restart does not mend it |

## Related

- [F162](order-index-storage.md), the storage; [F164](order-index-at-apply.md), the index kept at apply.
- [W8](../future-work/scans/declared-order.md#the-order-index), the design.
- [F44](repair.md) and [F89](scrub-and-repair.md), whose scrub's cut the check rides.
- [F47](local-rehome.md), the rehome.
