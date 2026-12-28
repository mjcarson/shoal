# 503. A standalone node never judged the row types its archives were written as

## Symptom

A cluster commits each table's own fingerprint, and a build that does not hold the committed schema stops at its start
([F93](../../features/operations-and-the-real-cluster.md#the-committed-schema-and-extendschema)). A standalone node
recorded no fingerprint beside its data. So a build whose row struct had changed started over the old archives and
intent logs as if they held the new row. Before
[O225](../optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step), every read of such an
archive was validated. That refused the read wherever the old bytes did not hold as the new type, and let it through
wherever they did. Since O225 a walk reads a record its read verified against its checksum with no validation. A scan,
an aggregate, a listing or a backup of such a node therefore read the old bytes as the new type, which is undefined
behaviour. A get of the same partition was still refused.

An export was no better. `export_standalone` read the archives as the running build's partitions and stamped each file
with that build's table fingerprint, so a restore into a cluster serving the changed row would accept the old bytes as
the new row.

## Cause

The only checks a standalone start made of its directory were `StorageMeta::claim_roots`'s: the marker's format, mode,
layout and shard count. None of them names a type. `SCHEMA_FINGERPRINT` and `QuerySupport::table_fingerprints` were
read by a client's handshake, a cluster's committed schema and an export's file headers, and by nothing on a standalone
start. An archive names no type either: the format 2 header has a reserved word, and an intent log has no header at
all. Intent replay still validates every frame, so a changed build whose rows were still in its logs failed at replay.
Rows folded into archives were read only at the first walk or get, after the start had succeeded.

## Evidence

**Established by reading** (2026-12-22, found building O225), **then reproduced by a test** written first against the
unfixed tree (`reef test -p shoal --test storage_meta a_changed_row`, 2026-12-28).

`a_changed_row_is_refused_and_its_writer_starts_again` writes 400 rows with `TestDb` and exits. It then starts
`changed::TestDb`, whose `TestRecord` keeps its name (so its `TableId` and files are the same) and gains a field.
Its first version started the changed build straight after the writes, with the rows still in the intent logs. The
changed build started, and its shards failed replaying the logs as the new row, reported at `pool.exit()`:

```text
---- a_changed_row_is_refused_and_its_writer_starts_again stdout ----
Error: Server(Rkyv(Error { inner: BoxedError { inner: InvalidEnumDiscriminantError { enum_name: "ArchivedUnsortedIntents", invalid_discriminant: 112 } } }))
```

That case failed loudly only because replay validates the bytes. The test now restarts the writer once first, which
folds the logs into the archives a walk reads unvalidated, and on the unfixed tree the changed build started and exited
cleanly:

```text
running 1 test
test a_changed_row_is_refused_and_its_writer_starts_again ... FAILED
thread 'a_changed_row_is_refused_and_its_writer_starts_again' (1129344) panicked at shoal/tests/storage_meta.rs:587:13:
a build whose row changed was started instead of refused, and exited Ok(())
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 7 filtered out; finished in 8.27s
```

No walk was run under the changed build, so the misread itself was not observed. Reading old bytes as another type is
undefined behaviour, and a test that relied on what it produced would prove nothing.

## The fix

**The marker records each persistent table's own fingerprint, and a start or an export under a build that serves one at
another fingerprint is refused, naming each such table.**

- **`StorageMeta.tables`** (`server/meta.rs`) maps each table name to its fingerprint:
  `QuerySupport::table_fingerprint`, the fingerprint a cluster commits. It is
  `#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]`, so the format stays 3, as it did for `consumers`
  and `devices`. It is written to the primary root alone.
- **`StorageMeta::judge_tables`** is pure. It refuses every served table recorded at another fingerprint, all of them
  in one `ShoalError::TableRowChanged { tables }` (name, recorded, served). Otherwise it returns the record with each
  unrecorded served table added. A recorded table the build no longer serves is kept, so a later build that brings it
  back at another shape is still refused.
- **`StorageMeta::record_tables`** is the start's read-modify-write under `marker_lock()`. It judges, and writes only
  when a table was added. A marker with no record, which is every directory from before the fix, adopts the build's
  tables.
- **`ShoalPool::start`** calls `record_tables` on a standalone node right after `claim_root`, with
  `persistent_fingerprints::<S>()` (each `S::persistent_tables()` name with its table fingerprint). That is before the
  devices are claimed, the control plane starts, a rehome folds files, the orphan sweep runs or any shard opens a table.
  A refused start opens no table file. A cluster node records nothing: its tables are judged by the committed schema.
- **`export_standalone`** calls `judge_tables` on the marker it already read, after the standalone check and before the
  target is looked at or the fold opens a file. It records nothing, since an export writes nothing to the source but its
  fold.
- **The refusal** reads, for each table, "table X was written as 0x… and this build serves it as 0x…", then "a
  standalone node's archives are read as the row they were written as; serve this directory with the build that wrote
  it, or empty it and load its rows again".

`server::claim`, which knows no schema, records nothing; the first start does. No wire, layout or marker format change.
The only cost is one more read of the marker at a start, and a write when a table is added. No query path changes.

## Alternatives rejected

- **The format 2 header's reserved word** (the item's second direction). It marks each archive and moves no record. But
  an archive written before the fix holds zero there, an intent log has no header, and the word would be judged at an
  archive's first read, after the start, not by refusing the start. A table's archives could also disagree among
  themselves.
- **A file per table directory** (the item's first direction). A table has a directory under every shard, and under its
  own root when `storage.tables` names one, so that is many files to write atomically and judge together. The marker
  already has the lock, the atomic write and a read that happens before anything opens a table.
- **A row-only fingerprint** (`TableSchemaSupport::SCHEMA_FINGERPRINT` of the row). It would let a projection change
  through, which leaves the bytes as they were. Decided with the user (2026-12-28) to judge by the table's own
  fingerprint, the cluster's rule, so one rule holds in both modes.
- **An override**, a flag to start anyway. Decided with the user: none. The refusal names the two ways past it, and a
  conversion is a later piece of work
  ([todos](../todos.md#migrating-a-standalone-nodes-tables-to-a-changed-row)).
- **Validating every walk's record again where a node's types are unknown.** That puts back the cost O225 took out of
  every page, to catch a change one judgement at the start catches.

## Invariants to uphold

- **A standalone node's tables are judged before any table's file is opened**: in `ShoalPool::start` right after the
  claim, and in `export_standalone` before the target and the fold. A new path that opens a standalone node's tables
  offline (a tool, a migration) judges first.
- **The record is added to, never rewritten or forgotten.** `judge_tables` keeps every recorded table, and only
  `record_tables` writes the record, and only to add a table.
- **Every rewrite of the marker carries `tables` across.** The claim, `finish_rehome`, `adopt_cluster`,
  `observe_topology`, `mint_consumers` and `record_devices` each read the whole marker and write it back. A rewrite
  that built a marker afresh would drop the record, and the next start would adopt whatever build ran it.
- **The record holds the table's own fingerprint** (`QuerySupport::table_fingerprint`). A change to what that
  fingerprint folds moves every table's, and every standalone node then refuses its next start, as every cluster's
  members would refuse the committed schema.
- **`tables` stays `default` and `skip_serializing_if` empty**, so a marker without it is read and the format stays 3.

## Still open

- **A directory from before the fix adopts the first build that starts it.** If a changed build already served it, that
  build's fingerprints are recorded, and nothing can tell.
- **A build from before the fix drops `tables` when it rewrites the marker**, which every start does (its incarnation),
  since serde ignores a field it does not know. Rolling back to such a build loses the record, and the next start of a
  fixed build adopts its own.
- **A projection or role change refuses** although the archived bytes are the same, since the table's fingerprint folds
  its projections and the type it is declared as. This is the cluster's rule too.
- **There is no way past a refusal but the build that wrote the directory, or an empty directory and a reload.**
  Converting a table's archives and intent logs to a changed row is filed in
  [todos](../todos.md#migrating-a-standalone-nodes-tables-to-a-changed-row) and drawn in the filesystem plan as
  `table-row-migration`.
- **An ephemeral table is not judged**: it keeps nothing on disk.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_changed_row_is_refused_and_its_writer_starts_again` (`shoal/tests/storage_meta.rs`) | The build whose row gained a field starts over the folded archives and exits cleanly: "a build whose row changed was started instead of refused". It also holds that the export is refused with nothing written to its target, that the refusal moves no record, and that the writer starts again and reads every row |
| `an_appended_table_starts_and_is_recorded` (`shoal/tests/storage_meta.rs`) | Does not build without the record. It holds that a schema that only appends a table serves the old rows, that both tables are recorded, and that the writer started again keeps the table it no longer serves |
| `a_fresh_record_takes_every_served_table` (`server/meta.rs`) | Does not build without `record_tables`. A claim records nothing, a first start records every table, and the same build again leaves the marker's bytes as they were |
| `a_changed_table_is_refused_by_name_and_the_record_kept` (`server/meta.rs`) | Two changed tables are named in one refusal with both fingerprints, and nothing is written, not even a table the same build appends |
| `an_appended_table_is_added_and_a_dropped_one_kept` (`server/meta.rs`) | A dropped table is kept, and a build that brings it back at another row is refused |
| `a_marker_with_no_record_reads_as_none_and_adopts` (`server/meta.rs`) | A marker with no `tables` reads as none at format 3, adopts the build's tables, and a reopen's claim keeps them |
| `single_node_data_has_a_verified_cluster_migration_path` (`cluster_fixture.rs`) | Not the fix's: an export by the build that wrote the directory still passes the judgement and restores into a cluster |

## Related

- [F93](../../features/operations-and-the-real-cluster.md#the-committed-schema-and-extendschema), the cluster's
  committed schema, whose table fingerprint this records.
- [O225](../optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step), which found it: a
  walk trusts a verified checksum.
- [F4](../../features/validated-archives.md#invariants-to-uphold)'s invariant 6: a walk reads a verified record only as
  its table's partition types.
- [F49](../../features/backup-and-recovery.md), the export.
- [Resolved #45](storage-marker-format.md) and [F37](../../features/node-identity-control-plane.md), the marker.
