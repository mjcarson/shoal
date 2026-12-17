# F164. The order index kept at apply

M27's index at apply ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): a declared table's
writes change its rows and its order index entries in the same apply, on a standalone node and on every copy of a
cluster's, its compactions commit the entries with the archives, and a key that collides with another in its tablet is
refused by name. It wires [F162](order-index-storage.md)'s storage to [F163](declared-order.md)'s declaration.

## Context

F162 built the index's storage and wired it to nothing; F163 gave a declared row its identity and its entry
([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)). W8 requires the index changed by the same entry of the
same log as its rows, so it is never behind them on any copy, and a collision refused rather than silent
([W8](../future-work/scans/declared-order.md#the-order-index)). M27's design review (2026-11-22) found the hazards the
plan had to close first: a refused insert merged into an archive anyway, a checkpoint passing an entry after an install,
a stale entry turning into copies that disagree, and a standalone start's replay with no row to remove an entry by. It
also found [item 435](../appendix/resolved/replayed-intent-logs-compacted.md), fixed before this.

## What it does

- **The index opens with its table.** A declared table opens its shard's `OrderIndex` beside its archive map before its
  logs replay (`StorageSupport::open_order_index`), held on the map (`ArchiveMap::order`), where its compactor and every
  reader of the map find it. Its delta's bytes are charged to the shard's memory beside its rows. It closes after its
  map at shutdown, once its compactor's merges have ended.
- **An insert is judged before it applies** (`tables/persistent/order.rs::judge_insert`), against what its copy holds:
  - a resident partition says itself whose it is: another key's live row is a **collision**, refused
    `ConditionRefusal::KeyCollision`; ~~this key's row with the same cover is unchanged;~~ anything else puts the entry,
    this key's row with the same cover too since [Resolved #436](../appendix/resolved/order-index-follows-its-merges.md),
    so an index that fell behind its rows is mended by the next write;
  - a partition the archive map rules out in memory (`may_hold_archived`) is held nowhere, so the key is new;
  - else the index's memory may say the partition is already this key's (`Probe::Live` of its identity);
  - else the partition is read first (`ApplyStep::NeedsLoad`, a standalone write parked on its load), and judged
    resident.
  A row whose encoding or cover passes its bound is refused `ConditionRefusal::OrderEntry`.
- **A delete removes its row's entry**, read from the row it held, and **an update puts its entry again** ~~when its covered
  fields moved~~, whether they moved or not (Resolved #436). An update that would carry its cover past the bound is refused before it changes anything, its new
  cover computed without applying it (`ShoalUnsortedTable::order_cover_updated`).
- **On a cluster** every copy judges and applies in committed order, so every copy refuses the same writes. A refused
  write's frame is excluded from compaction (`ShardWal::exclude`), as a refused placement claim's is, and so is every
  repeat of it under the same identity (Resolved #436). A conditional insert
  is judged for its collision before its condition. A cluster's coordinator refuses a row past its bound
  `InvalidRequest` before proposing it.
- **On a standalone node** a write is judged before it is logged and its entry put once it is, over whatever entry its
  partition holds then (`put_row_over`), ~~since another write may land during the log's await~~. Nothing lands during
  the log's await, since the write holds its table through it, so that entry is the one judged
  ([Resolved #482](../appendix/resolved/updates-judged-in-turn.md)); a replay puts over what the log's earlier writes
  left. A start's replay keeps the
  index as an apply would: the start loads every partition a replayed delete names, so each delete removes its row's
  entry in log order.
- **Commits ride their jobs.** A segment's job commits `Through::Generation(g)` ~~after its archives are written~~ or in its
  empty branch, before it marks anything evictable or tells its shard the segment is compacted; an intent log's job does
  the same before its log is removed. A failed commit is tried again in place, eight times with a doubling backoff, before
  it fails the job.
- **A merge makes the index follow what it merged, before its archives are seen** (since
  [Resolved #436](../appendix/resolved/order-index-follows-its-merges.md)): for every partition it writes it puts the
  entry its record holds, and removes the one its old copy held if it holds none or another, at the job's generation,
  then commits through it **before** `sync_job` and the map's repoint. A merge that died after its archives were seen,
  or a repair's re-handed segment merged before its replay, otherwise left a delete's entry no replay could name. A
  declared table's merge reads the old copy of every partition it deletes, which
  [O150](../appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole)
  skips for the rest.
- **Merges run on a task of their own** beside the compactor, ~~one at a time~~ one a level at once since
  [Resolved #448](../appendix/resolved/order-index-merges-a-level-at-once.md), each a task, so a cut or an install queued behind a job
  never waits for a merge and a large merge never holds a small one.
- **A declared table's group never checkpoints past what it applied** (`advance_checkpoints`): a segment re-handed after
  an install merges before its replay puts the entry, and a checkpoint past the replay would lose it to a crash.
- **The order check** (`ReplicationVerb::OrderCheck`, the fixture's `ORDER_CHECK <table>`) compares a shard's index with
  its table's live partitions, resident and archived: the partitions, the entries, and those missing, extra or wrong.
- **Figures.** `NodeStats::order` (`OrderStats`): the indexes, their deltas' bytes and peak, the most generations a delta
  holds open, runs, commits, merges, and collisions refused. A delta holding more than 64 generations open warns at most
  every ten seconds.

## Design choices

- **The index probed only once the archive map may hold the partition.** A new key, the common insert, is decided by the
  archive map's memory alone and puts its entry without a probe of the index. Only an overwrite of a partition that is not
  resident probes it. The plan had a delta-wide filter so a probe never walks every open map; the probe being off the
  new-key path made that unneeded, and a delta past 64 open generations warns instead.
- **A refusal is decided by what every copy holds alike**: resident rows, the archive map and the index at the same
  applied index, or a read of the partition. A page that is not cached changes the path, not the verdict.
- **The entry put in the same synchronous apply as the row on a cluster**, from the judgment's buffers. On a standalone
  node the judgment comes before the log's await and its put after it, encoded again from the row, which no other write
  can reach between them ([Resolved #482](../appendix/resolved/updates-judged-in-turn.md)).
- **A commit retried in place**, not failed at once, since a commit is idempotent on the maps it sealed and a failure
  fatal to a job ends the table's compactions.
- **The check made from rows, not compared between copies.** Each copy's index is held to that copy's rows, so a
  disagreement names the copy it is on.

## Alternatives rejected

- **A delta-wide filter for probes**, the plan's. Above: the probe is off the new-key path.
- **An insert's collision judged by a probe of the index alone.** A stale entry on one copy would put on that copy and
  refuse on the others, and the copies' rows would diverge. The partition's own row decides wherever it is held.
- **A collision judged at the coordinator only.** Two inserts racing to one identity would both be proposed.
- **A standalone delete's encoding carried in its intent.** It changes the intent log's archived layout for every table.
  Loading the deleted partitions at the start costs one read each, of the logs since the last fold.
- **Merges inline after each job**, as the lab branch had them. A merge of a large index holds the compactor for seconds,
  and a snapshot cut queued behind it waits.
- **A shutdown that commits everything**, `Through::All`. It would commit entries a re-handed segment's replay has not
  reached; a restart's replay rebuilds the delta instead.

## Limitations

- **Two colliding inserts in flight at once on a standalone node** are both judged before either lands, so both are
  logged: the second replaces the first's partition and its entry, as an insert without a declared order would. A
  cluster's apply has no such window. Finding a collision takes two keys of one placement value whose 52 low bits of
  their whole keys' hashes match, about 2^26 keys of one tablet.
- **An insert over an archived partition whose entry the index's memory cannot confirm reads the partition first**, as a
  delete or an update does: about one in a hundred in X21's probe.
- ~~**The index is not carried by an install, a move, a restore, a rehome or a retirement yet**
  ([F165](../appendix/todos.md#m27-the-rest-of-the-order-index)), and a scrub does not check it. Until then a copy
  installed from a snapshot keeps the entries it had.~~ Carried since [F165](order-index-carried.md) (2026-11-22): each of
  those paths makes its tablets' entries again from their archives, and a scrub checks them.
- ~~**A get, an update or a delete of a key refused as a collision reaches the other key's partition**, since each carries
  only the identity (item 441).~~ Since [Resolved #441](../appendix/resolved/key-named-beside-its-identity.md) (2026-11-23) every query names
  its key's encoding beside its identity: another key's row answers a get nothing and an exists false, and refuses an
  update, a delete and a conditional one `KeyCollision`, on every copy at apply, its frame excluded as a colliding
  insert's is.
- **The delta is charged, not bounded.** It is bounded by how far a table's compactions are behind its log, and a node
  past its memory sees it as what eviction cannot free.
- **The reference cell's A/B on titan is taken once at M27's exit**, over every step, since no step touches an undeclared
  table's path beyond a constant branch.

## Invariants to uphold

- **A declared table's rows and its entries change in one apply**, on every copy, and a write refused by name changes
  neither, its frame never reaching an archive.
- **A judgment reads only what every copy holds alike at the same applied index**, or a read of the partition.
- **A segment's or a log's job commits the index through its generation before it marks anything evictable or lets its
  log go**, and a commit that fails is tried again before the job fails.
- **A merge's entries are committed before its archives are synced and its map repointed** (Resolved #436), and a
  declared table's merge reads the old copy of every partition it deletes.
- **A repeat of a refused write is excluded as the refusal was.**
- **A declared table's group never checkpoints past its applied index.**
- **A standalone start loads every partition a replayed delete of a declared table names**, before any replay.
- **An index's merges end before it closes.**

## Performance

An undeclared table pays a constant branch at each write. A declared table's insert of a new key pays its encoding, the
archive map's memory probe and a pooled put; X21 priced an entry's apply at about a microsecond on europa and three on
titan, and F162's lab run timed the index's at 1,077 and 2,334 ns ([the record](../future-work/scans/m27-index-lab.md)).
M27's exit measures what was built against W12's declared-order line.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `writes_keep_the_index_naming_its_live_partitions` (`shoal/tests/ordered_index.rs`) | 3,000 seeded writes against a model, under a configuration that rotates, evicts and pages, leave an index that disagrees with the live partitions, after a clean restart or not |
| `the_index_and_its_rows_change_in_one_apply` (`ordered_index.rs`) | A child killed with every write acknowledged leaves an index that disagrees with its rows once its logs replay |
| `a_colliding_key_is_refused_by_name` (`ordered_index.rs`) | A real pair of colliding keys, found once and frozen, is answered anything but `KeyCollision`, resident or archived, or the second key reaches the archives |
| `an_entry_past_its_bound_is_refused_by_name` (`ordered_index.rs`) | An insert or an update past an entry's bound is kept, or changes its row |
| `a_declared_tables_copies_keep_their_indexes_at_apply` (`shoal/tests/cluster_fixture.rs`) | A copy's index disagrees with its rows, a colliding insert, or its repeat under one identity, is applied on a copy or reaches its archives, or a copy killed and started again comes back disagreeing |
| `a_merge_that_dies_after_its_archives_leaves_the_index_with_them` (`ordered_index.rs`) | A merge that dies once its archives are seen leaves entries of the partitions it deleted ([Resolved #436](../appendix/resolved/order-index-follows-its-merges.md)) |

## Related

- [F162](order-index-storage.md), the storage; [F163](declared-order.md), the declaration and the entry.
- [W8](../future-work/scans/declared-order.md#the-order-index), the design.
- [Resolved #435](../appendix/resolved/replayed-intent-logs-compacted.md), found on the way.
