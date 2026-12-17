# F158. A bucket's listing on the shard

A node lists a bucket's objects. A listing is a scan page that names the bucket, never its generated table, and the
bucket's `scan` grant admits it. Its walks read each `ObjectMeta` row's fields record, and its answer hands out each
live object's fields as a `ListedObject`: its path, id, content version, size, times and content type. No object's
bytes, user metadata or tags are in it, whether the row was resident or archived.

## Context

A bucket's paths are hashed over the 4096 tablets of its generated `ObjectMeta` table, and nothing enumerated them
([W9](../future-work/scans/bucket-listing.md)). [M26](../future-work/scans/milestones.md#m26-listing-a-buckets-objects)
builds the first listing on the scans that M24 and M25 built, unordered, as decided on 2026-10-25. Two things it
needed were done first:

- **M25's scans across a cluster.** A listing is one more kind of scan page, so it rides their frames, routing,
  floors, barriers, pace and shares.
- **[F155](listing-fields-apart.md)'s fields records.** A walk of fields alone reads a row's fields record, so a
  listing of small inline objects reads none of their bytes.

`ScanTarget::Listing`, a page of kind 2, had been in the frame since M24 and was refused by name by every build. Its
target is a `u64` the page's head already carries.

The plan fixed the rest with the user on 2026-11-18 ([as planned](../future-work/scans/bucket-listing.md#as-planned-at-m26s-start-2026-11-18)):

- the target is the bucket's `BucketId`;
- the fingerprint is the listing's own;
- the answer carries entries in chunks of their own kind;
- a cluster lists only past wire 21.

## What it does

### On the wire

A listing's `ScanPage` is kind 2. Its target is the bucket's `BucketId`, its body `Rows`, and it carries no spec and
no terms. A listing with a spec, in partitions or as an aggregate is refused `InvalidRequest` by name
(`ScanPage::refusal`), so no node reads a spec for a listing.

**Its fingerprint is the listing's:** `listing_fingerprint` mixes the bucket's `ObjectMeta` table fingerprint, which
covers the rows the entries come from, with `LISTING_LAYOUT`, which covers the entries
(`shoal-proto/src/shared/listing.rs`). A client whose bucket rows or entries differ from the node's is refused
`WrongFingerprint` by name.

**`LISTING_LAYOUT`** is a hand-moved version, the archives' byte order, and the archived sizes and alignments of a
`ListedObject` and of a chunk's root of them. The golden test `a_listed_objects_bytes_are_pinned` holds it, as
`the_partition_layout_is_pinned_by_its_canonical_bytes` holds `PARTITION_LAYOUT`.

**The answer** is a page in rows' frame. Its chunks are of a kind of their own, 4 (`ChunkKind::Entries`), each a
`GetRows<ListedObject>`: the entries of some rows, and which row each run of them came from. Kind 4 appears only in a
listing's answer, and a table's rows only in a table's. A page's `rows` bound counts entries, 1,000 unless asked, and
the answer's `rows_out` is the entries handed out, `rows_read` the entries read, deleted ones among them.

**An entry** is a `ListedObject`. Its ETag is `etag(object, content_version)`, one function in `shared/objects.rs`
that a stat's `ObjectInfo::etag` calls too, so a listed object's ETag is its stat's
([Q32](../object-storage/contract.md#q32-and-q14-q20-q28-in-part-ceph-and-s3-at-the-source-2026-10-05)). The client's
reader (`ListingPage`, F159's) holds every entry to what a put admits: a path that is not empty and at most
`MAX_PATH_BYTES`, and a content type at most the same.

**Wire 21, `LISTING_WIRE_VERSION`.** A cluster answers a listing only once it is activated, judged at each page as
F156 judges an aggregate. A standalone node lists from its start. No capability bit was needed: a node of an older
build refuses a page of kind 2 by name and keeps its connection, so no client is ever cut off for sending one.
`PROTOCOL_VERSION` is 21.

### On the shard

**`judge_scan` sends a page of kind 2 to `judge_listing`**, after the refusals that name no table: tablets cut
otherwise, and a listing that asks for more than its entries. `judge_listing` refuses, in order:

1. a cluster below wire 21 (`WireVersion`);
2. a bucket the schema does not declare (`UnknownOperation`), found as an object operation finds it, by
   `QuerySupport::object_queries`;
3. a bucket whose tables the cluster has not committed (`UncommittedTable`);
4. a principal without `scan` on the bucket (`Unauthorized`, "may not list bucket"), by `Access::on_bucket`, which
   `read` never grants and `all` does;
5. a fingerprint that is not the listing's (`WrongFingerprint`);
6. what the page asks of any node.

It returns the bucket's `ObjectMeta` table, which the page reads from then on (`ScanAsk::listing`). A page of kind 1
that names the generated table is still refused `GeneratedTable`, as every query of one is.

**`start_scan` reads no spec for a listing**, and refuses one whose table is not a bucket's `ObjectMeta`
(`lists`), so an in-process caller can no more list a stripe table than a client can. From there a listing is a
page like any other:

- routed to the executor hosting its lowest tablet, the rest refused `HostedElsewhere`;
- on a cluster, its copies judged as voters and each group read at or past its floor and, at `Quorum`, past a
  barrier ([F152](cluster-scan-pages.md));
- held to its principal's share ([F148](scan-shares.md)), drawn from the scan budget, paced by its devices' share
  ([F128](device-time-pace.md)) and its link's ([F147](scan-link-pace.md)).

**Its walks read fields alone** (`WalkAsk::fields`), so an archived row is read as its fields record where it has one
([F155](listing-fields-apart.md)).

**A resident row is captured as its fields too.** Before this, F155's walk of fields alone serialized a resident row
whole, its objects' inline bytes and all, and left whether a listing kept them to M26. Now a page of fields alone has
each resident row that keeps bytes apart serialized as the partition its fields record would hold
(`fields_apart()`). `EncodeAsk::fields` and `EncodeBatch::fields` carry the flag from the page to its loop's encode
step. ~~A row held as its archive's bytes is still shared uncopied.~~ Since
[O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
a row a get left resident as its archive's bytes (`MaybeLoaded::Accessible`) is captured as its fields too, made
where it lies by `fields_apart_archived`, which deserializes every field but the inline bytes, and serialized as the
same partition. Before it such a row was shared whole, so its page counted and drew its inline bytes, and its fold
copied them off the loop. `faults::capture_resident_whole` puts both captures back as they were, for the measurements
below.

**`take()` writes the listing's entries into the page's rows body** with `D::scan_listing`, generated for each
bucket's `ObjectMeta` beside `walked_object`'s arms. That calls `tables/walk/listing.rs::encode::<M>`:

- each piece is accessed as `UnsortedPartition<M::ObjectMeta>` and validated where it lies;
- each live row's entries are read archived, where they lie (`ObjectQueries::object_entries`, generated as
  `&row.entries`);
- each live entry is projected into a `ListedObject` (`ListedObject::from_archived`), copying its path and content
  type and nothing else.

Every entry read is a step's work, its share of the piece's bytes, whether it is listed or not, so a page of deleted
objects never holds its shard for the entries it drops. Entries gather into chunks of about a step's bytes, each
drawn from the scan budget before it is made and placed into the body as a chunk of rows is (`RowsBody::place`, split
out of the rows encoder for both). So a shed chunk cuts the body back to its last whole row as
[item 389](../appendix/resolved/rows-page-shed-answers-what-it-covered.md) has it, and the answer is streamed, paced
and held to its connection's place unchanged. A listing keeps its marks at chunk ends, where a page of a table's rows
marks a partition inside a chunk too since [O183](../appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs): a
listing's row holds one entry but for paths that collide, so a chunk of its ends at a row's end nearly always.

**Counted beside scans:** `ScanPageFigures::listings`, the pages answered of a listing, and `entries_listed`, the
entries they handed out, both among `in_rows` and `rows`. A build before them reads them as zero.

## Design choices

- **The target is the bucket's id, never the table's.** P24 has no client name a generated table, a listing
  included, and the bucket's id is what a pool binding and an object frame name a bucket by. The node maps it to the
  table it reads; the page never does.
- **The fingerprint mixes the layout in.** A table's fingerprint covers its rows, not a listing's entries, which are
  `shoal-proto`'s own type. Mixing `LISTING_LAYOUT` in makes a change to either one refuse by name, and needs no
  field of its own in the frame.
- **Entries ride the rows body.** A listing's answer is a page in rows of a kind of its own, so the chunk heads, the
  draws, the cut on a shed, the stream, the pace and the client's checks are the rows body's. Only the projection is
  new.
- **The answer carries the fields W9 named, and the object's id and content version, but no user metadata or
  tags.** A listing is granted by `scan`, and carries what a person browsing a bucket needs. The ETag is derived
  from the id and the version, so carrying both lets a caller compare objects without a stat.
- **Wire 21 without a capability bit.** A page of kind 2 already decodes on every build since M24, which refuses it
  by name. So the version is needed only to keep a cluster from listing some members and being refused by others
  mid-upgrade.

## Alternatives rejected

- **A new kind of `ObjectOp`.** Its head describes one object and has no room for tablets, cursors or floors, and a
  second paging scheme would be a second set of invariants (W9).
- **Answering the walk's `ObjectRow`s, or the fields records themselves.** Each is the generated row, whose layout
  is the schema's, so a client would decode a table it may not name. It would also carry `floors`, `retired` and
  the rest of the object layer's bookkeeping, which a listing has no business handing out.
- **Deserializing each row into an `ObjectRow` and projecting from it**, as F155's `object_fields` does for the
  reclaimer. That copies every entry whole, a resident row's inline bytes among them. Reading the archived entries
  where they lie copies only the path and content type of each live one.
- **A capability bit, as F156's aggregates have.** An aggregate's body byte would have ended an older build's
  connection. A listing's page is refused by name and keeps it.
- **Leaving resident rows captured whole.** It costs a listing of a resident bucket a serialization of every inline
  object's bytes on its shard's loop, and a draw of them from the scan budget, for bytes the projection then drops.

## Limitations

- **Hash order only.** A listing hands out every object once, in no order a person would choose: no prefix, no
  delimiter, no ordered continuation. Those are [M28](../future-work/scans/milestones.md#m28-the-ordered-listing)'s.
- **No filter or projection of a listing.** A prefix filter on the unordered listing was weighed in W9 and left out:
  every listing would read the whole bucket however narrow its prefix.
- **Every object of a bucket is read whatever is asked**, a bucket of mostly deleted objects included, until a merge
  rewrites their rows.
- **A row's entries are handed out together.** A row of many colliding paths may take a page past its rows bound by
  that row's entries. Colliding paths need a 64-bit hash collision, so this is a bound in principle only. A row grown
  past the scan budget that way, or one read whole with no fields record, would be refused `ResponseTooLarge` at every
  listing, the class of [Resolved #370](../appendix/resolved/scan-partition-past-its-budget.md), now reachable by
  any principal who may write the bucket; a writer would need many paths of one key under the frozen seed.
- **A grant of `all`, or one on `*`, lists a bucket once wire 21 is activated**, since `all` includes `scan`
  ([Q39](../future-work/scans/contract.md#questions-to-answer)). An operator who wants a loader to put and get by path
  and never list grants it `[read, write]`, and audits its grants before activating 21.
- ~~**A client holds no listed entry to the row it came under** (item 431):
  a node that answers its pages is trusted for what they hold, as it is for a scan's rows.~~ A client holds every
  listed entry to the row its path keys, and every row to a tablet its page asked, since
  [Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md).
- ~~**A recently read row is shared whole**: a row a get left resident as its archive's bytes is handed out whole, its
  inline bytes counted against its page's work and draw, though none is copied
  ([O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)).~~
  A recently read row is captured as its fields since O190, as a loaded one is.
- **One entry no put could have made stops a listing**: a client refuses the whole page, and asks it again to the same
  end. Only a row written past a put's bounds holds one.
- **The S3 endpoint of the bench has no listing**, and nothing serves S3's `ListObjectsV2`: the ordered listing is
  what S3 promises.

## Invariants to uphold

- **A listing never carries an object's bytes.** Only `ListedObject::from_archived` (or `of`) makes an entry, and
  neither copies inline bytes, user metadata or tags. A page of fields alone captures a resident row as its fields,
  loaded or held as its archive's bytes, never whole, unless a test asks it to (O190). A row made as its fields from
  its archive's bytes is the partition `fields_apart` makes of the loaded row, so `fields_apart_archived` and
  `without_bytes_archived` move with `fields_apart` and `without_bytes`.
- **A listing hands out only live entries**, `state.live`, an object being written over a live one as the live one.
- **Every entry of a row is listed**, and a row's entries never span pages.
- **A client never names a generated table**: a listing's page names its bucket, the node maps it to the table, and
  a page of kind 1 naming the table is refused `GeneratedTable`.
- **A listing is admitted by `scan` on its bucket** and by nothing a table's grant says.
- **`LISTING_LAYOUT_VERSION` moves with any change to a `ListedObject`'s archived bytes**, which moves every
  listing's fingerprint with it.
- **No cluster node answers a listing below wire 21.**
- **Every entry read is a step's work, listed or not**, and every chunk is drawn before it is made.

## Performance

### In process

`what_a_listing_costs_an_entry` (`shoal/tests/listings.rs`, ignored) ran on europa (AMD Ryzen 9 7945HX, `powersave`,
a release build under `taskset -c 12-15`, which placed its client alone: its two shards ran on cpus 16 and 1, beside
europa's tmdb node, [Resolved #472](../appendix/resolved/timings-placed-off-pinned-cores.md), and the figures stand as europa's), its storage on the Optane's XFS,
2026-11-18. Each leg held 20,000 inline
objects on one node of two shards with 4 GiB of node memory, so every row stayed resident until a restart.

- **Resident:** eight listings a size, a row captured as its fields and whole as before alternating (F W W F F W W F).
- **Archived:** one listing after a restart.

Medians, with the runs' range:

| Inline | Read | Entries a second | Copied on the loop an entry | Walked an entry | Device bytes an entry | Pages |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | resident, fields | 561,264 (386,534..564,426) | 320 | 320 | 0 | 23 |
| 1 KiB | resident, whole | 469,686 (434,729..556,451) | 1,344 | 1,344 | 0 | 23 |
| 1 KiB | archived | 14,504 | 101 | 320 | 400 | 23 |
| 16 KiB | resident, fields | 448,127 (407,720..449,665) | 320 | 320 | 0 | 23 |
| 16 KiB | resident, whole | 326,034 (300,824..355,249) | 16,744 | 16,704 | 0 | 82 |
| 16 KiB | archived | 12,034 | 11 | 320 | 783 | 23 |

What it says:

- **Capturing a resident row as its fields pays where its objects' bytes are large and costs nothing where they are
  small.** At 16 KiB a listing ran 1.37 times as fast, ranges apart, copying 52 times fewer bytes off its loop. It
  needed 23 pages against 82, since a whole row's bytes count against a page's work. At 1 KiB the ranges overlap.
  So it is kept.
- **An archived listing is held by the scan class's share of its device**, 75 ms a second, at about 14,500 and
  12,000 entries a second. Each entry read 400 and 783 device bytes, its fields record and the map's runs around it,
  against F155's 691 and 842 for walks of one tablet at a time.
- **An entry is 320 bytes walked** at either size, the fields record F155 measured.

A second run the same day added a leg its review asked for: every object got once after the restart, so each row is
resident as its archive's bytes (`MaybeLoaded::Accessible`), which a page of fields alone shares whole. At 16 KiB that
listing walked 16,090 bytes an entry, took 78 pages and ran at 309,195 entries a second, where the same run's rows
captured as their fields walked 320, took 23 and ran at 419,104 (389,277 to 466,808): a recently read row costs a page
what a row captured whole does, in its work and its draw, though nothing is copied on the loop. It is filed as
[O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page).

#### A recently read row, as its fields (O190)

O190 captures such a row as its fields on the loop, made where it lies. The measurement's read leg became eight
listings, the row captured as its fields and shared whole as before O190 alternating (F S S F F S S F, through
`faults::capture_resident_whole`), and every leg gained the cpu its pages' captures and encode steps held their loops
for an entry and their steps past 100 µs. It ran twice on europa on 2026-12-06, the build and conditions above, europa's
tmdb node stopped and reef's planner, idle-weighted, on cpu 15. The first run, the second in brackets:

| Inline | Read | Entries a second | Walked an entry | Pages | Loop ns an entry | Steps past 100 µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | read, fields | 414,234 (369,689..442,998) [411,360 (358,154..412,762)] | 320 | 21 | 887 [893] | 0 |
| 16 KiB | read, shared | 294,761 (289,832..297,853) [293,318 (283,917..302,614)] | 16,704 | 81 | 747 [759] | 0 |
| 16 KiB | resident, fields | 414,998 (389,489..439,549) [440,445 (410,144..464,213)] | 320 | 21 | 785 [762] | 0 |
| 16 KiB | resident, whole | 308,760 (303,675..317,350) [300,821 (293,427..306,903)] | 16,704 | 81 | 1,957 [1,948] | 0 [0..1] |
| 1 KiB | read, fields | 571,873 (326,292..586,449) [567,664 (323,073..577,061)] | 320 | 21 | 662 [660] | 0 |
| 1 KiB | read, shared | 555,745 (322,903..562,299) [555,166 (321,890..557,964)] | 1,344 | 21 | 546 [565] | 0 |

What it says:

- **At 16 KiB a recently read row now lists as a loaded one does**: 1.41 and 1.40 times as fast as shared whole, the
  ranges apart in both runs, 320 bytes walked an entry against 16,704 and 21 pages against 81, the same as rows captured
  as their fields.
- **It costs the loop about 140 ns an entry more than sharing**, 887 against 747, and about 100 more than a loaded
  row's fields, 887 against 785, since its fields are deserialized from its archive rather than cloned. No step passed
  100 µs on either side. Sharing it cost the same thread a copy of the whole row at its fold off the loop, which the
  loop's figures never counted and the listing's rate does.
- **At 1 KiB the ranges overlap**, as F158's did for loaded rows.
- **"Copied on the loop" of the shared side is not zero** (627 and 426 bytes an entry in the full table): a start's
  merge leaves the rows of its log's tail loaded, so some rows were loaded after the single restart and captured as
  rows. The read leg's rows are otherwise held as their archives' bytes.

~~No lab run has put such a listing beside the reference cell: M26's exit listed `Inline` beside the cell after a
restart, from its fields records. That check is [filed](../appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell).~~
**On the lab beside the reference cell** (2026-12-17, [the record](../../../shoal-spike-scan/results/o190/README.md)):
M26's side cluster at 10 GiB a node, the cell beside 50 listings of `Inline` back to back, every copy of every row got
after the restart through each member ([F171](bench-get-pass-and-event-repeat.md)), four rounds ABBA of one build,
the row shared whole on side A:

- **W7 held at the medians with O190**, the cell's read p99 at 0.916 of its budget and its insert p99 at 0.845, two
  rounds of four within the read clause and four within the insert clause. Shared whole they were 1.01 and 0.977. The
  read p99 during the listings was the same on both sides, 4.03 ms against 4.12, the ranges overlapping: what moved
  the shares was the windows before.
- **The loop paid, the merges gained.** Captured as its fields a row cost the loop 1,701 ns an entry on the Zen1 hosts
  against 1,459, and 675 on europa against 601. The page merges' polls past 100 µs fell from 366 an arm to 188, the
  whole-row copies gone.
- **It listed slower beside the cell**, 177,029 entries a second against 249,084, the ranges apart, where in process
  it listed 1.41 times as fast. Filed as [O236](../appendix/optimizations.md#o236-a-listing-of-recently-read-rows-lists-about-29-slower-beside-the-cell-since-o190).
- **Three capture steps passed 1 ms on their own cpu**, keys and no rows, where shared whole none passed 148 µs. Filed
  as [item 495](../appendix/known-issues.md#495-a-listing-of-recently-read-rows-holds-a-capture-step-past-1-ms-on-its-own-cpu-a-few-times-an-arm-since-o190).

The lab's figures, the cell beside a listing of a cluster's bucket and entries a second a member, are M26's exit's.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_listed_objects_bytes_are_pinned` (`shoal-proto/src/shared/listing.rs`) | An entry's archived bytes move without `LISTING_LAYOUT_VERSION` |
| `a_listings_fingerprint_mixes_in_its_layout` (`listing.rs`) | A listing's fingerprint is its table's, or ignores the table |
| `only_a_live_entry_is_listed_and_never_its_bytes` (`listing.rs`) | A deleted object is listed, or an entry is built from more than its fields |
| `an_entry_no_put_could_make_is_refused` (`listing.rs`) | An empty path, or a path or content type past a put's bound, is handed out |
| `a_listings_page_hands_out_its_entries_in_order` (`scan/listing.rs`) | A listing's body does not read back as its entries |
| `a_listing_chunk_that_does_not_validate_hands_out_no_entry` (`scan/listing.rs`) | A chunk of rows in a listing, of entries in a table's answer, or a bad entry, is read |
| `every_byte_of_a_listings_body_flipped_never_panics` (`scan/listing.rs`) | A flipped byte panics the reader or hands out an entry no put could make |
| `a_chunks_head_is_pinned_by_its_bytes` (`scan.rs`) | Chunk kind 4 moves, or a kind past it is read |
| `a_listings_page_takes_no_spec_partitions_or_terms` (`frame_tests.rs`) | A listing with a spec, in partitions or as an aggregate is asked of a node, or one without is refused |
| `a_nodes_listings_are_its_shards_summed` (`stats.rs`) | Listings are not summed, or a build before them reads otherwise |
| `partitions_are_refused_with_a_filter_a_projection_or_a_listing` (`shoal/tests/scan_frames.rs`) | A listing with a spec or in partitions, or of a bucket the schema lacks, is answered |
| `a_listing_page_is_answered_in_entries_of_live_objects` (`shoal/tests/listings.rs`) | A page of kind 2 is not answered in entries, lists a deleted object, an ETag differs from a stat's, or the node does not count it |
| `a_listing_never_carries_an_objects_bytes` (`listings.rs`) | A run of an inline object's bytes reaches a listing's body, resident, archived or recently read (O190) |
| `a_recently_read_row_is_listed_as_its_fields` (`listings.rs`) | A row a get left resident as its archive's bytes is handed to a listing's page whole, its inline bytes and all (O190) |
| `an_archived_rows_fields_are_its_loaded_rows_fields` (`shoal/tests/buckets.rs`) | A row's fields made where it lies archived differ from its loaded row's, field by field, or one is none where the other is not (O190) |
| `a_listing_needs_the_buckets_scan_grant` (`listings.rs`) | `read` on the bucket, or a table's grant, lists it; or `scan` and `all` do not |
| `a_generated_table_is_still_refused_by_name` (`listings.rs`) | A query, a typed scan or a page of kind 1 reaches the `ObjectMeta` table |
| `a_listing_of_an_undeclared_bucket_is_refused_by_name` (`listings.rs`) | A bucket the schema lacks, or a listing of another build's entries, is answered |
| `what_a_listing_costs_an_entry` (`listings.rs`, ignored) | The measurement below |

## Related

[W9](../future-work/scans/bucket-listing.md), the design; [F159](client-listing.md), the client's listing;
[F155](listing-fields-apart.md), the fields records it reads; [F143](scan-rows.md), the rows body it rides;
[F156](shard-aggregates.md), the other body a scan page answers in; [M26](../future-work/scans/milestones.md#m26-listing-a-buckets-objects).
