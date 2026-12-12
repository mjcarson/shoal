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
The attribute reaches no fingerprint. Since
[O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
the derive also makes `fields_apart_archived`, the same fields made from the row where it lies archived, through
`BytesApart::without_bytes_archived`, which deserializes every field of every entry but its inline bytes.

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
  about 336 bytes a row of one object, beside a whole record of 16,720 at the default threshold. On the lab a put paid
  nothing measurable for it, at 1 KiB or 16 KiB ([Performance](#performance)).
- **A row merged before 19 is activated has none** until it is rewritten, a pass moves it, or an install writes it.
- ~~**Resident rows are handed out whole.** A walk of fields alone of a resident partition encodes the row as it is,
  with its bytes, since it costs no device read. M26 decides whether a listing's answer strips them, and where.~~
  A resident row is captured as its fields on its shard's loop: a loaded one since
  [F158](bucket-listing-on-the-shard.md), and one a get left resident as its archive's bytes since
  [O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page),
  made where it lies by `fields_apart_archived`, which never reads its inline bytes.
- **A fields record's checksum failure falls back silently to the page**, counted and said once. The copy holding it
  is not quarantined for it, since the base is whole and every other reader reads only the base.
- **A standalone node cannot be rolled back** past this build once it has merged a bucket's partition, as F96's
  standalone node could not.
- **The measurement in process is a page a tablet.** M24's pages read several of a shard's tablets, which reads fewer
  and larger runs; the lab's walk is X19's, a page a tablet, so its figures compare with X19's.
- **A tablet's fields records lie over many merge jobs.** A job is one shard's, holding a few rows of each of its
  tablets, and writes its fields records in one stretch in key order, so a tablet's few records in each are followed at
  once by its shard's next tablets', and a walk of one tablet reads one short run a job: M26's exit read 3.0 archived
  entries a device read on the Zen1 hosts
  ([O191](../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
  Since O191 a walk's runs read on into its page's next tablets' fields records lying right after them, and its page
  keeps them for their walks ([F125](page-reads-in-runs.md#reading-on-into-the-pages-next-tablets-o191)), which pays
  most where a page's tablets are its shard's next, as a standalone node's listing reads them (43.9 archived entries a
  read in process against 2.8), and less on a cluster, whose client deals a page's tablets in an order drawn from its
  scan's id (3.75 against 3.10 on the lab, 11% more entries a second, the device bytes an entry the same).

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

**In process, on europa** (2026-11-17): a node of one shard, its storage on the Optane's XFS, a release build ~~pinned to
cpus 12 to 15~~ whose `taskset -c 12-15` placed its client alone: its shard ran on cpu 16, beside the tmdb node's object
executor ([Resolved #472](../appendix/resolved/timings-placed-off-pinned-cores.md); the figures stand as europa's, and the timing places its shard off every pinned core
since). Each size's objects were put, merged by a start, and every tablet of the object table walked as a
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

**On the lab, the listing** (2026-11-17, `listing-fields-lab.sh`, the predictions written first in
`shoal-spike-scan/results/listing-fields/predictions.md`): X19's side cluster again, named `lf`, on one build, branch
`listing-fields-lab` (1670a406, F155's code with X19's listing driver, never merged), the node built for znver1. Three
buckets of inline objects were filled, sealed into their archives and the cluster restarted: L1k (262,144 of 1 KiB,
sixty-four a tablet, X19's own), L16k (262,144 of 16 KiB, sixty-four a tablet where X19's held four) and L64k (16,384
of 64 KiB, four a tablet where X19's held one). Each round walked every tablet of each bucket's object table on titan
and on europa as a scan's page a tablet, eight in flight, at the product's pace, whole and of fields alone, the order
alternating by round; four rounds, the tmdb node stopped, the maintenance timers held and every governor at
performance, all put back and every host identical to its snapshot after. Device bytes are the member's whole NVMe's.
Medians of the four rounds, with their ranges:

| Member | Inline | Objects | Whole, entries a second | Fields, entries a second | Fields over whole | Disjoint | Whole, device bytes an entry | Fields, device bytes an entry | Device bytes, whole over fields | Whole, bytes beyond its records | Fields, bytes beyond its records |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| titan | 1 KiB | 262,144 | 7,751 [6,849, 7,855] | 10,448 [10,335, 10,693] | 1.35 | yes | 2,555 [2,537, 2,676] | 1,428 [1,139, 1,541] | 1.8 | 1,211 | 1,108 |
| titan | 16 KiB | 262,144 | 1,871 [1,828, 1,889] | 4,987 [4,743, 5,454] | 2.67 | yes | 18,531 [18,520, 19,249] | 1,701 [1,566, 1,708] | 10.9 | 1,811 | 1,365 |
| titan | 64 KiB | 16,384 | 585 [579, 588] | 3,272 [1,936, 5,268] | 5.59 | yes | 67,284 [66,251, 73,011] | 715 [715, 715] | 94.0 | 1,412 | 379 |
| europa | 1 KiB | 262,144 | 51,591 [51,333, 51,913] | 71,559 [71,131, 74,743] | 1.39 | yes | 2,007 [2,004, 2,256] | 980 [978, 981] | 2.0 | 663 | 660 |
| europa | 16 KiB | 262,144 | 5,996 [5,875, 6,060] | 26,016 [25,833, 26,520] | 4.34 | yes | 18,565 [18,411, 19,038] | 2,167 [1,584, 2,598] | 8.6 | 1,845 | 1,831 |
| europa | 64 KiB | 16,384 | 1,599 [1,592, 1,607] | 19,474 [13,325, 28,537] | 12.18 | yes | 66,235 [66,235, 66,235] | 699 [699, 699] | 94.8 | 363 | 363 |

"Bytes beyond its records" is the device's bytes an entry less the record bytes the pages handed out an entry: 1,344,
16,720 and 65,872 whole, 320, 336 and 336 of fields alone.

- **Every entry was listed both ways in every round**, every page of a fields walk said so, and no listing was cut,
  refused or answered from memory: every partition came from an archive.
- **A fields listing is faster at every size, and by more the larger the objects**: 1.35 to 1.39 times at 1 KiB, 2.7
  to 4.3 at 16 KiB and 5.6 to 12 at 64 KiB, every range disjoint. At 16 KiB, X19's case, titan lists 4,987 entries a
  second against X19's whole walk's 906 of a bucket four times sparser.
- **The rate gains less than the bytes**: at the pace a page's wait for its device is almost all its wall (titan's
  whole L16k pages waited 165 ms of 167 at the median, its fields pages 77 of 78), and a device's time for a small
  read is mostly its latency, so ten times fewer bytes is not ten times less time. Fields alone at 64 KiB split by
  order, fast in the rounds that walked whole first (4,502 and 5,268 a second on titan, 28,537 and 25,251 on europa)
  and slow in those that did not (1,936 and 2,042, 13,698 and 13,325): the share learns a byte's cost from the scans'
  reads before it ([F128](device-time-pace.md)), and after whole walks' large reads it charges a fields walk's small
  ones less.
- **Both walks read the same bytes beyond their records on europa**, 660 to 663 an entry of L1k, 1,831 to 1,845 of
  L16k and 363 of L64k, and within a few hundred on titan at 1 and 16 KiB: a cost of the archive map, which both walks
  read alike, and not of the records. It is what [O181](../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)
  describes: this driver asks one tablet at a time, the last first, so each walk's sixteen pages of map read ahead past
  its tablet are missed by the next. It was not counted (the driver reads no `map_reads`). Where it is paid, it is now
  most of a fields listing's device bytes: at 16 KiB 1,365 to 1,831 of 1,701 to 2,167. A listing on M26's client pages
  walks an executor's tablets in ascending order ([F141](scan-pages-over-tablets.md)) and reads ahead for itself, ~~as
  far as a read goes~~ since O181 only through the tablets its own page names
  ([the record](../future-work/scans/map-ahead-own-tablets.md)).
- **A whole walk of L1k read 2,555 device bytes an entry on titan, where X19's read 1,514**, for the same bucket: the
  map's cost above, which X19's build, before [item 392](../appendix/resolved/scan-map-reads-paced-and-read-ahead.md)
  read its map ahead, did not pay. At 16 and 64 KiB the whole walks read what X19's did within 2%.

The predictions, judged as written: (1) every entry listed both ways, met. (2) a whole walk within 10% of X19's: met at
16 and 64 KiB, missed at 1 KiB (+69%, the map). (3) fields under 1,000 device bytes an entry at every size: met on
europa at 1 and 64 KiB and on titan at 64 KiB, missed elsewhere; under 600 for the dense buckets, missed everywhere
(the map). (4) titan four times faster at 16 KiB: missed, 2.67 (europa 4.34). (5) at most 1.5 times at 1 KiB: met.
(6) 1.3 to 3 times at 64 KiB: missed, faster than that, 5.6 and 12. (7) europa's bytes within 10% of titan's: met for
whole walks at 16 and 64 KiB and fields at 64 KiB, missed at 1 KiB both ways and for fields at 16 KiB; and faster on
its Optane both ways, met.

**A listing over many merge jobs' stretches** (M26's exit and O191): a listing reads each of a tablet's fields records
where its job wrote it, a few to a read, so a page's walks read about one run a job a tablet. The walk that reads on
into its page's next tablets reads the same runs and keeps what lies right after them, and the walks of those tablets
read nothing; what that came to in process and on the lab is O191's
([its entry](../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job),
`what_a_scattered_listing_reads` in `listings.rs`).

**On the lab, a put's cost** (2026-11-17, `stores-lab.sh ab-start ssd rep3`, tag `f155-ssd-rep3`, predictions 8 and 9
written first in the same file): Shoal alone on the store comparison's SSD leg, three nodes and a pool of three copies,
the commit before any fields record is written (fb530c89, the gate alone) against F155's last code commit (344533aa),
each a clean worktree built for znver1, captured `before after after before` on devices made fresh, both sides'
inline threshold 16 KiB so that every object was held in its row. Each capture put and got objects of 1 KiB and
16 KiB at one and sixteen in flight, 1,024 preloaded, four runs of 30 s after 5 s of warmup, caches dropped between.
Operations a second, the median of every run of a side's two captures, with their ranges; each p99 the median of every
run's:

| Arm | Before | After | After over before | Ranges | p99 ms, before → after | Device bytes written a byte sent, before → after |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| put 1 KiB, one in flight | 194 [73.0, 199] | 194 [74.5, 199] | 1.00 | overlap | 9.80 → 9.51 | 36.3 → 36.2 |
| put 1 KiB, sixteen | 1,825 [1,782, 1,887] | 1,819 [874, 1,887] | 1.00 | overlap | 18.6 → 18.8 | 18.9 → 19.1 |
| put 16 KiB, one | 117 [113, 180] | 123 [112, 184] | 1.05 | overlap | 14.7 → 15.6 | 14.9 → 13.8 |
| put 16 KiB, sixteen | 1,092 [859, 1,485] | 1,024 [809, 1,487] | 0.94 | overlap | 37.1 → 36.2 | 7.40 → 7.27 |
| get 1 KiB, one | 1,459 [1,345, 2,034] | 1,424 [1,310, 1,504] | 0.98 | overlap | 8.00 → 8.55 | |
| get 1 KiB, sixteen | 20,053 [18,108, 23,364] | 20,140 [16,796, 21,114] | 1.00 | overlap | 8.12 → 7.56 | |
| get 16 KiB, one | 1,846 [1,272, 1,966] | 1,670 [1,276, 1,972] | 0.90 | overlap | 0.93 → 4.29 | |
| get 16 KiB, sixteen | 12,966 [12,160, 13,913] | 13,210 [12,682, 13,269] | 1.02 | overlap | 2.76 → 3.26 | |

- **Every arm is within its ranges either side**, its operations a second and its p99 both: no difference is a
  result. The p99 of a 16 KiB get alone moved most, and its runs on each side ran from 0.83 ms to 8.4 or 8.5.
- **A merge's fields records are not seen in the devices' bytes.** A put's device bytes written a byte sent are
  within 8% either side, and summed over a whole capture, every arm and every host, the devices wrote 30.1 and 30.7 GiB
  after against 31.7 and 31.7 before, and read 7.5 and 8.5 GiB against 7.6 and 7.5. A fields record's 336 bytes a row
  are a quarter of a 1 KiB row's record and a fiftieth of a 16 KiB one's, and a merge's records are a small part of
  what a replicated put writes: its WAL's syncs write seven to thirty-six device bytes a byte sent.
- **The gets' device reads are merges and passes left from the puts before them**, on both sides: a host read 100 to
  305 MiB in five runs of the 1 KiB gets of one after capture, one of the other's and one of a before capture's, and
  nothing in the rest. The report's device bytes read a byte received for the 1 KiB get alone (0.24 before, 3.63
  after) is theirs, not a get's: a get reads the whole record, as it did.

The slim captures are committed in `shoal-spike/results/stores-ab/f155-ssd-rep3/` with every member's scan figures
taken out of each second's sample of the nodes (`server_series[].scans`, 14.7 KB a sample, which no object report
reads and which made each file 8.9 MB); the reports read them as they read the captures, byte for byte.
~~[Item 428](../appendix/known-issues.md#428-a-slim-capture-keeps-every-members-scan-figures-for-every-second) is the
slim's.~~ [Resolved #428](../appendix/resolved/slim-scan-figures.md) drops them in the slim itself since 2026-12-08:
`stores-lab.sh`'s `ab-fetch` passes `bench slim --drop-scans`, so the next object A/B's slims need no script.

The predictions, judged as written: (8) puts within their ranges either side at both sizes, met. (9) gets within
their ranges either side, met.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_page_round_trips_fields_records`, `a_page_written_before_fields_records_reads_as_it_did`, `a_page_holds_what_fits` (`index::page`) | A fields record is lost by a page, an old page reads otherwise, or one more record than fits is taken |
| `a_logged_chain_is_the_bytes_it_always_was`, `a_logged_fields_chain_is_pinned`, `an_older_reader_stops_at_a_fields_intent` (`fs::map`) | Old intent logs move, the `Fields` intent's bytes change, or the archived enum grows |
| `a_partition_with_a_fields_record_is_replayed_counted_gathered_and_saved` (`fs::map`) | A torn fields record is replayed, an archive holding only fields records counts as empty or unknown, or a whole record set over a fields chain keeps its bytes counted |
| `an_archive_only_the_log_names_is_kept` (`fs::sweep`) | A start's sweep removes an archive only a logged fields record names |
| `a_fields_page_reads_fields_records_in_runs`, `a_lost_or_corrupt_fields_record_falls_back_to_its_base` (`walk::reads`) | A fields page reads whole records or fails on a lost or corrupt fields record |
| `a_corrupt_fields_record_read_on_falls_back_to_its_base` (`listings.rs`) | A corrupt fields record an earlier walk read on past is kept, or keeps its own walk from falling back to its whole record ([O191](../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)) |
| `an_admin_walk_without_a_class_is_a_drivers` (`shard::walk`), `a_walk_names_its_class_only_for_a_scan`, `a_walk_request_round_trips_json` (`shoal-proto`'s `admin`) | A walk asks for fields alone unasked, or its JSON moves for a request that does not |
| `an_entrys_fields_are_every_field_but_its_inline_bytes` (`shoal-proto`'s `objects`) | A fields entry keeps its bytes, loses another field, or stops saying it is inline |
| `an_object_rows_fields_are_kept_apart_from_its_inline_bytes` (`buckets.rs`) | The generated row keeps nothing apart, or another row does |
| `an_archived_rows_fields_are_its_loaded_rows_fields` (`buckets.rs`) | `fields_apart_archived` makes other fields than `fields_apart`, or none where it makes some ([O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)) |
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
