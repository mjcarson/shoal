# F155. A listing's fields kept apart from inline bytes

A bucket's `ObjectMeta` row holds every object of its paths, and an object at or under its pool's inline threshold
holds its whole bytes in its entry. A listing reads the rows, so before this a listing of small objects read their
bytes too: at the default threshold of 16 KiB, 58 times the bytes of the fields it wanted.

Now a merge writes, beside each such row's whole record, a second and smaller record: the same row with its objects'
inline bytes left out, its **fields record**. A walk that asks for fields alone reads the fields record where a row
has one, and the whole record where it has none. Every other reader reads the whole record, as it always did. On the
Optane, a walk of fields alone read 20 times fewer device bytes an entry at 16 KiB, and 76 times fewer at 64 KiB.

## Context

[X19](../future-work/scans/the-edges.md#e3-a-listing-of-inline-objects) measured a listing of buckets of inline
objects on the lab, walking every tablet of each bucket's `ObjectMeta` table as scan pages. At the default threshold a
listing read 18,139 device bytes an entry for about 312 bytes of fields, and titan listed 901 entries a second at the
product's pace. The user decided with X19's figures that a listing's fields are kept apart from inline bytes, before
[M26](../future-work/scans/milestones.md#m26-listing-a-buckets-objects) builds the listing
([the decisions](../future-work/scans/contract.md#x19-measured-the-edges-decided-with-the-user-2026-11-07)). The
change touches what a bucket stores, so it costs least before buckets hold much.

[W9](../future-work/scans/bucket-listing.md#what-a-listing-reads) named two ways: a covering index of the fields, or
the inline bytes kept apart. Before building, the user chose between three designs, the code having fixed what each
would cost ([Alternatives rejected](#alternatives-rejected)):

- **A tablet group replicates one write per command**, so bytes in any second row, of any table, can never commit
  atomically with the entry that names them.
- **Any change to a bucket's row layout, or a third generated table, breaks the lineage** of every schema with a
  bucket ([F93](operations-and-the-real-cluster.md#a-schemas-lineage)): a new cluster and a restore.
- **An inline put is one conditional commit** of its row, which X10 measured at 3,267 puts a second at 1 KiB
  ([X10](../object-storage/stripe-row-costs.md#4-an-object-held-inline)).

The user chose a record written beside the whole one, engine side, which changes none of these. Three defects found
while mapping inline bytes were fixed first, each reproduced:
[Resolved #424](../appendix/resolved/inline-put-retry-after-replace.md),
[#425](../appendix/resolved/inline-write-offset.md) and [#426](../appendix/resolved/reclaim-without-a-store.md).
[Item 427](../appendix/known-issues.md#427-a-cluster-node-with-no-object-store-that-leads-objectmeta-groups-never-reclaims-their-striped-objects)
is filed.

## What it does

**A row may keep some of its bytes apart.** `ShoalUnsortedTable` gains `KEEPS_FIELDS_APART` and `fields_apart`, off
by default. The derive makes them from the field `#[shoal_table(fields_apart = "<field>")]` names, whose type
implements `BytesApart`. A bucket's generated `ObjectMeta` row names its `entries`. `BytesApart` for
`Vec<ObjectEntry>` leaves each inline object's bytes out and keeps `inline: Some(empty)`, so an entry still says the
object is held inline, and `ObjectEntry::as_retired` answers the same. A row with no byte inline keeps nothing apart.
The attribute reaches no fingerprint.

**A merge writes the fields record beside the whole record.** `write_partition` makes a partition's fields record
before its whole record takes the partition (`IntentReadSupport::fields_record`). It keeps it when it is at most half
the whole record. A job's fields records wait in a stretch (`FieldsStretch`) and are written after every whole record
of the job, in key order, at most 4 MiB at a time. Each chain's `Fields` intent is staged after its base's own entry.

**A pass and an install make them too, and a rehome carries them.**

- An archive pass moves a fields chain with its chain, never as a lone record. It makes the fields record again from
  the base it moves, and gives a record written before fields records one as it passes, so old archives converge.
- An install makes them for what a snapshot holds, since a snapshot carries whole partitions alone.
- A rehome copies each fields record as the bytes it is, after the whole records, and names it with its chain.

**On disk.**

- `ChainEntry` gains `fields`, beside a base of one record with nothing over it. `records`, `is_single` and `bytes`
  keep their fold meaning, and never name it. `held_records` and `held_bytes` are what an archive holds of the
  partition, which the replay, the counters, the gather and the sweep take.
- `MapIntent::Fields(Box<LoggedFields>)` is appended and boxed, as F133's `Pieces` was, so the archived enum keeps
  its size.
- In an index page, the top bit of a slot's first-fragment index says its last later record is its fields record,
  counted among its later records. A page holds at most 253 of them, so no page written before sets the bit.

**A walk of fields alone.** `WalkAsk::fields_only`, and the admin walk's `fields` (advertised as `walk_fields`, echoed
in the answer). The walk's view hands out a chain's fields record as a partition of that one record
(`ChainEntry::fields_view`), so the page's waves, draws, pace and runs read it as they read any record, and a stretch
of them in one run. A fields record that fails its checksum, or whose archive is gone while the map names it, is read
as its whole record instead, counted (`IntegrityStats::fields_fallbacks`) and said once at WARN. A partition a pass
moved is followed to its fields record (`read_records_from_as`).

**Its rows never reach a commit.** A page of fields alone hands out `ListedRow`s through `WalkPage::object_fields`.
Their `ListedEntry`s answer by getters and convert to no `ObjectEntry` or `ObjectRow`, which every commit of an
entry takes. `WalkPage::objects` refuses a fields page.

**The reclaimer walks fields alone.** It reads none of an object's bytes, and each commit it makes reads its row
strongly first, as before.

**The gate is wire 19.** `FIELDS_WIRE_VERSION`, and `PROTOCOL_VERSION` with it. No frame moved. A cluster's nodes
write fields records only once 19 is activated; a standalone node always. Each shard decides it before it makes its
tables (`FieldsGate`, kept by its `FullArchiveMap` and given to each map as it is made), so a merge at a start is
gated as every later one. A cluster node's gate is its own map cell, made first and the shard's from then on.

## Design choices

- **The base stays the whole partition.** Every reader that existed reads what it read: a get, a load, a merge, a
  cut, a digest, a scrub, a snapshot, an export and a backup. Only a reader that asks for fields reads the new record,
  and a fields record missing or lost makes a listing slower, never wrong. *The alternative*: the bytes taken out of
  the base and rejoined by every reader.
- **Written when it is at most half the whole record.** A listing then reads at most about twice its fields from any
  row. A row of striped objects, or of objects smaller than their fields, gets none and is read whole. *The
  alternative*: any inline byte, which would double the archive of a bucket of tiny objects for nothing.
- **A stretch after the job's whole records, in key order.** A listing's runs read many fields records together, and
  a get's record lies where it always lay. *The alternative*: each fields record beside its base, which a listing's
  run reads through when the bytes kept apart are small and steps over, a read each, when they are large.
- **The bit in an index slot's first-fragment index.** A page written before reads as it did, byte for byte, and no
  older page can set it. *The alternative*: a seventh flag bit, which would have halved F133's pieces a base.
- **Gated by a wire version.** Each node's archive is its own, so no frame needed one. But a build before F155 ends
  its intent log at a `Fields` frame and cannot follow the bit, so a rolling upgrade's rollback must never meet one.
  *The alternative*: always on, which would break `--rollback`.
- **A type no commit takes.** A fields row's entries hold no bytes. Written back, they would empty every inline
  object of their row, so the type makes that a compile error rather than a rule. *The alternative*: a flag on the
  page, which a caller could ignore.

## Alternatives rejected

- **A third generated table holding inline bytes**, `{Marker}ObjectBytes`. It breaks every bucketed schema's lineage,
  makes an inline put two or three commits in two tablet groups, lets a get at `One` find an entry whose bytes its copy
  has not applied, and needs a reclamation protocol for bytes orphaned by a put that never committed and versions a
  write replaced. Today's reclaimer skips its safety check for an inline object, since its bytes go with its row.
- **The bytes stripped from the base and rejoined by every reader.** No archive byte more, but every unsorted read
  path changes, and a cold get reads two records and copies to rejoin them.
- **A covering index table of the listing's fields.** Every change to an entry is written twice, in two groups that
  do not commit together.
- **A lower default threshold.** It lists faster by holding fewer objects inline. That moves X10's knee rather than
  keeping fields apart, and a pool may set 16 MiB.

## Limitations

- **A fields record costs a merge about the bytes of its fields again**, written and synced in the same archive:
  about 336 bytes a row of one object, beside a whole record of 16,720 at the default threshold. The lab's put A/B
  measures what a put pays for it.
- **A row merged before 19 is activated has none** until it is rewritten, a pass moves it, or an install writes it.
- **Resident rows are handed out whole.** A walk of fields alone of a resident partition encodes the row as it is,
  with its bytes, since it costs no device read. M26 decides whether a listing's answer strips them, and where.
- **A fields record's checksum failure falls back silently to the page**, counted and said once. The copy holding it
  is not quarantined for it, since the base is whole and every other reader reads only the base.
- **A standalone node cannot be rolled back** past this build once it has merged a bucket's partition, as F96's
  standalone node could not.
- **The measurement in process is a page a tablet.** M24's pages read several of a shard's tablets, which reads fewer
  and larger runs; the lab's walk is X19's, a page a tablet, so its figures compare with X19's.

## Invariants to uphold

- **A partition's base is always its whole partition.** A fields record is never folded, and never read by a get, a
  load, a merge, a cut, an export, a digest, a scrub, a snapshot or a backup.
- **A fields record is made from exactly the base beside it**, by the merge, the pass or the install that wrote that
  base, or copied with it by a rehome. A new base or a fragment drops it or makes it again.
- **Only beside a base of one record with nothing over it, and at most half its bytes.** `fields_view` refuses any
  other chain.
- **`inline: Some(empty)` marks an inline object** in a fields record, and `None` a striped one.
- **Only a walk of fields alone reads one, and any failure to read it falls back to the base.**
- **What a walk of fields alone hands out reaches the object layer only as a `ListedEntry`.** No commit takes one, and
  every commit reads its row strongly first.
- **A fields record is counted in its archive's live bytes and its archive is known** (replay, counters, gather,
  sweep), so nothing removes an archive a named fields record lies in.
- **It is local**: in no snapshot, digest, backup or object archive, and never on the wire.
- **Written only once wire 19 is activated on a cluster**, and always on a standalone node, decided by the node's
  peer setup and never by the members its map names, which are none before a cluster node's first push.
- **A job's fields records are written after its whole records, in key order, in bounded stretches**, each chain's
  `Fields` intent after its base's entry, so a crash between them leaves the base alone.
- **`MapIntent` is append only and no larger than it was.**

## Performance

**In process, on europa** (2026-11-17): a node of one shard, its storage on the Optane's XFS, a release build pinned to
cpus 12 to 15. Each size's objects were put, merged by a start, and every tablet of the object table walked as a
scan's page a tablet, fields alone first and then whole, after another start so no row was resident. Device bytes are
the process's own `read_bytes`. `what_a_listing_reads_an_entry` in `fields_records.rs`.

| Inline | Entries | Whole, archived bytes an entry | Whole, device bytes an entry | Fields, archived bytes an entry | Fields, device bytes an entry | Device bytes, whole over fields |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 4,096 | 1,344 | 1,670 | 320 | 691 | 2.4 |
| 16 KiB | 4,096 | 16,704 | 17,179 | 320 | 842 | 20.4 |
| 64 KiB | 1,024 | 65,856 | 66,359 | 320 | 873 | 76.0 |

- **A fields record is 320 bytes an entry**, whatever the object's size. X19 measured an entry's fields at 296 to 312.
- **A device's bytes an entry for fields alone are twice their archived bytes or more**: a page a tablet, each read at
  least one 4 KiB block, and the map's pages read beside. Pages over several tablets read fewer blocks an entry.
- **A walk read as many runs either way**, one a tablet that held a row: the device bytes fell, not the reads. At a
  device's pace a listing of large rows gains by its bytes, and one of a row or two a tablet by little, as X19 said.

**On the lab**: X19's listing again, and a put's cost before and after, are below once run.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_page_round_trips_fields_records`, `a_page_written_before_fields_records_reads_as_it_did`, `a_page_holds_what_fits` (`index::page`) | A fields record is lost by a page, an old page reads otherwise, or one more record than fits is taken |
| `a_logged_chain_is_the_bytes_it_always_was`, `a_logged_fields_chain_is_pinned`, `an_older_reader_stops_at_a_fields_intent` (`fs::map`) | Old intent logs move, the `Fields` intent's bytes change, or the archived enum grows |
| `a_partition_with_a_fields_record_is_replayed_counted_gathered_and_saved` (`fs::map`) | A torn fields record is replayed, an archive holding only fields records counts as empty or unknown, or a whole record set over a fields chain keeps its bytes counted |
| `an_archive_only_the_log_names_is_kept` (`fs::sweep`) | A start's sweep removes an archive only a logged fields record names |
| `a_fields_page_reads_fields_records_in_runs`, `a_lost_or_corrupt_fields_record_falls_back_to_its_base` (`walk::reads`) | A fields page reads whole records or fails on a lost or corrupt fields record |
| `an_admin_walk_without_a_class_is_a_drivers` (`shard::walk`), `a_walk_names_its_class_only_for_a_scan`, `a_walk_request_round_trips_json` (`shoal-proto`'s `admin`) | A walk asks for fields alone unasked, or its JSON moves for a request that does not |
| `an_entrys_fields_are_every_field_but_its_inline_bytes` (`shoal-proto`'s `objects`) | A fields entry keeps its bytes, loses another field, or stops saying it is inline |
| `an_object_rows_fields_are_kept_apart_from_its_inline_bytes` (`buckets.rs`) | The generated row keeps nothing apart, or another row does |
| `a_merge_keeps_a_listings_fields_apart` (`fields_records.rs`) | A merge writes no fields record, one beside small objects, or one among its whole records, or a get reads otherwise |
| `a_pass_gives_old_records_fields_records_and_a_cut_reads_as_it_did` (`fields_records.rs`) | A pass drops a fields record or gives an old record none, or a cut reads a fields record |
| `a_rehome_carries_fields_records` (`fields_records.rs`) | A rehome drops a fields record or lands it among a chain's fragments |
| `a_fields_walk_reads_less_and_hands_out_every_entry` (`fields_records.rs`) | A fields walk reads whole records, misses an entry, or hands its rows out to commit |
| `fields_records_follow_wire_19` (`cluster_fixture.rs`) | A cluster writes fields records below wire 19, none at it, or an install writes none |
| `what_a_listing_reads_an_entry` (`fields_records.rs`, ignored) | The table above |

## Related

- [X19, the edges](../future-work/scans/the-edges.md), which measured the listing, and
  [W9](../future-work/scans/bucket-listing.md#what-a-listing-reads), which reads fields apart.
- [F133](bounded-records.md), whose pieces the chain beside them follows, and
  [F76](paged-archive-map.md), the index page.
- [F121](merges-in-key-order.md), the key order the stretch keeps, and [F134](walked-records-uncopied.md), which hands
  a fields record out where its read put it.
- [F92](reclamation-and-device-lifecycle.md), the reclaimer, and [F48](rolling-compatibility.md), the wire versions.
- [Resolved #424](../appendix/resolved/inline-put-retry-after-replace.md),
  [#425](../appendix/resolved/inline-write-offset.md) and [#426](../appendix/resolved/reclaim-without-a-store.md),
  found the same day.
