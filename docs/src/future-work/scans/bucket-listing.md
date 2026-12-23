# W9. Listing a bucket's objects

## Context

The object store reaches an object by its exact path and nothing else. That was decided on
2026-10-02: "exact path only at first. An ordered listing is a later gate, and nothing may preclude
it" ([Object Storage](../../object-storage/overview.md#decisions-taken-on-2026-10-02)). A bucket's
paths are scattered over 4096 tablets by their hashes and nothing enumerates them
([S3](../../object-storage/objects.md#what-an-unsorted-table-cannot-do)). The user asked for every
object in a bucket to be listable too, and on 2026-10-25 decided the first listing gate lists every
live object, unordered, each with its path, size, ETag and modified time and none of its bytes; path
order, a prefix and a delimiter are a later gate ([R25](overview.md#what-is-being-asked-for)). A
listing is the first thing built on a scan, and this page is both: the unordered listing scheduled,
and the ordered one designed for its gate.

## What exists today

- **A bucket's metadata is a generated table.** `<Bucket>ObjectMeta`'s partition key is the path's
  hash, `path_key`, gxhash of the path's bytes under a frozen seed
  (`shoal-proto/src/shared/objects.rs:132-135`), and a row holds a list of `ObjectEntry`s: two paths
  whose keys collide are two entries of one row, told apart by the path. An entry carries the path,
  the object's id, a content version an ETag is derived from, the size, the attributes, the state
  (`live`, an object being written over it, objects retired and not yet reclaimed), the times, and the
  object's bytes themselves when it is no larger than its pool's inline threshold
  (`objects.rs:505-537`).
- **Inline bytes are part of the row.** 16 KiB by default, and a pool may set up to 16 MiB
  (`objects.rs:73`, `shoal-proto/src/shared/pools.rs:51`).
- **A client never names a generated table.** A query of one is refused `GeneratedTable` at the front
  door, whoever asks, before authorization ([F79](../../features/bucket-schema.md)).
- **The walk already reads object entries.** A walk of `ObjectMeta` reads its rows back as
  `ObjectRow`s (`walked_object`, ~~`shoal-core/src/server/tables/walk.rs:542`~~ `shoal-core/src/server/tables/walk.rs`),
  and the reclaimer walks a bucket's entries to find retired objects ([F92](../../features/reclamation-and-device-lifecycle.md)).
  Since [F155](../../features/listing-fields-apart.md) a walk can ask for fields alone, and hands its rows out as
  `ListedRow`s, which the reclaimer reads.
- **An object operation has a fixed head for one object**, 56 bytes for a request
  (`shoal-proto/src/shared/protocol/object.rs:60`), and a bucket's handle puts, gets, stats, deletes
  and opens ([F80](../../features/object-wire.md)).
- **What a listing would be held to was read at the source** by X14 ([Ceph and S3](../../object-storage/ceph-and-s3-sources.md#10-s3-listing)):
  S3 lists in the UTF-8 byte order of keys, at most 1,000 to a page, continued by an opaque token,
  with a prefix and a delimiter that rolls keys up into common prefixes, and promises a listing sees
  a put once it is acknowledged and stops showing an object once its delete is. RGW keeps its index in
  shards chosen by a hash of the name and merges them for an ordered listing, and writes an index entry
  pending before an object's head and completes it after
  ([§8](../../object-storage/ceph-and-s3-sources.md#8-rgw-head-tail-and-index), recorded as
  [Q32](../../object-storage/contract.md#q32-and-q14-q20-q28-in-part-ceph-and-s3-at-the-source-2026-10-05)).

## The design

### A listing is a scan with a target

**Built** (2026-11-18) as [F158](../../features/bucket-listing-on-the-shard.md), the node's half, and
[F159](../../features/client-listing.md), the client's; M26 is delivered once its exit is run on the lab.

**`client.bucket::<M>().list()` drives a scan of the bucket's `ObjectMeta`** with ~~the target
`BucketListing`~~ a page of kind 2, `Listing`, naming the bucket's id, through the same frames, the same driver and the same reader as any scan
([W4](cursor-and-pages.md), [W6](distribution.md), [W5](tablet-reader.md)). Naming the generated table
is still refused at the front door; a listing is the one way in, and it reaches only what a listing
answers. The shard reads each row's entries and keeps:

- **live entries only**: `state.live`, so an object deleted, or one replaced but not yet reclaimed, is
  not listed, and an object being written over a live one is listed as the live one;
- **every entry of a row**, so two paths whose keys collide are each listed;
- **a projection, never the bytes**: an entry's inline bytes are never copied into an answer.

| A listing entry holds | From |
| --- | --- |
| The path | The entry's path, as unnormalised bytes |
| The size | The entry's size |
| The ETag | Derived from the object's id and its content version, as a stat derives it ([Q32](../../object-storage/contract.md#q32-and-q14-q20-q28-in-part-ceph-and-s3-at-the-source-2026-10-05)) |
| The modified time | The entry's `modified_ms` |
| The content type | The entry's attributes |

A page holds up to 1,000 entries, S3's bound, and the listing is in hash order: every object once,
in no order a person would choose. It is granted by the bucket's `scan` privilege
([W10](api.md#grants)).

```mermaid
sequenceDiagram
    participant C as client calling bucket.list()
    participant S as hosting shard
    participant M as its ObjectMeta tablets
    C->>S: ScanPage: kind 2 Listing, Posters' id, tablets, floors
    Note over S: admit: the bucket's scan grant, the scan class
    opt Quorum, a group's first page
        Note over S: one barrier from the group's leader
    end
    S->>M: the rebuilt walk: rows in key order
    M-->>S: each row's entries
    Note over S: keep live entries, every entry of a row,<br>project path, size, ETag, modified, type
    S-->>C: ScanAnswer: up to 1,000 entries, reached, groups
    Note over C: hand entries on, keep the resume token
```

### What a listing promises

**At `Quorum`, the default, a listing lists every object whose put was acknowledged before it began,
and no object whose delete was.** One barrier a group, taken on the group's first page after the
listing began, makes every write acknowledged in that group before then visible to every page of it,
and no page reads below the group's floor ([W6](distribution.md#floors-and-barriers)). That is S3's
list-after-write and list-after-delete, for writes acknowledged before the listing began. A put or a
delete acknowledged while a listing runs may or may not be in it, and an object is listed at most once
whatever happens to it meanwhile ([W13](contract.md#the-contract)). At `One` a listing is cheaper, a
copy's committed state, and may miss a recent put.

### On the wire

A listing rides the scan frames, ~~its target `BucketListing` with the bucket's id and fingerprint~~ a page of kind 2
naming the bucket's id, with the listing's fingerprint, its table's mixed with the entries' layout
([W4](cursor-and-pages.md#the-request-scanpage), [F158](../../features/bucket-listing-on-the-shard.md#on-the-wire)). It is not a new kind of `ObjectOp`: that head
describes one object and has no room for tablets, cursors or floors, and a second paging scheme would
be a second set of invariants.

### As planned at M26's start (2026-11-18)

M26's plan, approved with the user, fixed what this page named in outline:

| Part | As planned |
| --- | --- |
| The target | A `ScanPage` of kind 2, `Listing`, whose target is the bucket's `BucketId`: a client never names the bucket's generated table, which a page of kind 1 is still refused `GeneratedTable` for |
| The fingerprint | The listing's: its `ObjectMeta` table's fingerprint mixed with `LISTING_LAYOUT`, a version of the entry's archived bytes moved by hand and pinned by a golden test, as `PARTITION_LAYOUT` is. A client whose bucket rows or entries differ from the node's is refused `WrongFingerprint` by name |
| What it asks | Rows (body 0), no spec, no terms: a filter, a projection, partitions or an aggregate of a listing is refused by name |
| The answer | The rows body's frame, its chunks of a kind of their own, 4, each `GetRows<ListedObject>`: only in a listing's answer, never a table's. A page's rows bound counts entries, 1,000 unless asked, and a row's entries are never split across pages |
| An entry | `ListedObject`: the path, the object's id and content version, its size, its created and modified times and its content type. Its ETag is `etag(object, content_version)`, the one function a stat's `ObjectInfo::etag` calls too. User metadata and tags are not carried |
| The level | `Quorum` unless the caller asks for `One`, whatever the `ObjectMeta` table's policy |
| The gate | Wire 21, `LISTING_WIRE_VERSION`: a cluster answers a listing only once it is activated. No capability bit, since a node of an older build refuses a page of kind 2 by name and keeps its connection |
| What it reads | Fields records (F155), each live entry's fields read where they lie and copied into its entry, a resident row captured as its fields rather than whole, measured before it is kept |
| By name | SHQL's `LIST <Bucket> [LIMIT n]`, which shoalctl's query tab runs a page at a time as it runs `SCAN`, and with no `LIMIT` opens as [a tree](../../operations/shoalctl.md#browsing-a-bucket) since 2026-12-23 |

### What a listing reads

~~**A listing reads whole rows, inline bytes and all.**~~ **A listing reads its entries' fields kept apart
from their objects' inline bytes**, required before M26 since [X19](the-edges.md) (2026-11-07, with the
user). Read as rows hold them today, an archived row is read whole to find its entries, so a bucket of
small inline objects is listed at about the cost of reading their bytes: up to 16 KiB an object by default,
up to 16 MiB on a pool that sets it. X19 measured it on titan's 970 EVO at the product's pace: 1,514 device
bytes an entry and 9,823 entries a second at 1 KiB, 18,139 bytes and 901 a second at 16 KiB, 50 a second at
1 MiB, where an entry's fields are about 300 bytes. A page there covered one tablet, and the rates follow the
buckets' objects a tablet as much as their bytes ([its record](the-edges.md#e3-a-listing-of-inline-objects)). Keeping a listing's fields where they can be read without
an object's bytes, a covering index or the inline bytes kept apart, ~~is a later gain~~ changes no listing's
answer, and is M26's first work ([beside the gates](milestones.md#beside-the-gates)).

**Built on 2026-11-17 as [F155](../../features/listing-fields-apart.md)**, with the user's choice of the design. A
merge writes beside each row of inline objects past twice its fields a **fields record**, the row with its objects'
inline bytes left out, after its job's whole records in key order; the whole record stays the base every other
reader reads. M26's listing asks its pages for fields alone (`WalkAsk::fields_only`), which read a row's fields
record where it has one, its whole record where it has none, and the whole record again where its fields record is
lost or corrupt, counted. A page's rows reach the object layer only as `ListedEntry`s, which no commit takes. On the
Optane, in process, a page a tablet read 842 device bytes an entry against 17,179 whole at 16 KiB, and 691 against
1,670 at 1 KiB ([its performance](../../features/listing-fields-apart.md#performance)). ~~A listing's resident rows are
handed out whole, which costs no read; whether its answer strips them is M26's.~~ Since
[F158](../../features/bucket-listing-on-the-shard.md#on-the-shard) a page of fields alone captures a resident row as its
fields too, and a listing's answer carries entries alone: in process a resident listing of 16 KiB objects ran 1.37 times
as fast as with its rows captured whole, copying 320 bytes an entry off its loop against 16,744.

### Where it is used

`shoalctl`'s bucket view lists a bucket a page at a time; a loader's command lists a bucket for the
lab; the bench gains a `list` operation kind for object arms ([W12](performance.md)). The admin `walk`
stays the operator's check of a tablet, keys and counts, as F87 built it.

### The ordered listing, a later gate

S3's listing is ordered by the bytes of a key, takes a prefix and a delimiter, and continues from a
token. None of that is in the first gate. What it would take is designed here so the first gate
precludes none of it, and decided at [M28](milestones.md#m28-the-ordered-listing) with
[X22](spikes.md#x22-the-ordered-listing-two-ways)'s figures ([Q41](contract.md#questions-to-answer)).

| Option | How it works | What it costs | For |
| --- | --- | --- | --- |
| **An ordered `ObjectMeta`, on W8's index** | A bucket kind whose `ObjectMeta` is placed by the bucket and a spread shard and ordered by the path's bytes, the listing's fields covered in the index ([W8](declared-order.md)). A prefix is a range of the index; a delimiter skips past a common prefix by seeking beyond it | A bucket's metadata writes on N tablets, N fixed at its creation; a new layout of a generated table, for new buckets only, since `path_key` is frozen | One commit a put, strongly consistent, a listing of covered fields reading no object row |
| **Q32's listing index** | A table of its own, ordered by path, beside `ObjectMeta`. An entry is written pending before an object's commit and completed after it; a lister that meets a pending entry asks `ObjectMeta`, as RGW's does | A second commit before every put and delete, orphans to reconcile when a put never commits, and the index table itself ordered, which is W8 again | Existing buckets, whose `ObjectMeta` layout stays |
| **A merge of every tablet's path order** | Each tablet of `ObjectMeta` keeps its own entries in path order; a listing merges 4096 streams | Every page touches every tablet, each giving a fraction of an entry | No layout change at all |
| **A prefix filter on the unordered listing** | Each shard keeps only paths under a prefix; the client sorts what comes back | Every listing reads the whole bucket however narrow its prefix | Small buckets, now |

```mermaid
flowchart TD
    need{"An ordered listing<br>at M28: for which buckets?"}
    newb["New buckets"]
    oldb["Existing buckets too"]
    a["An ordered ObjectMeta on W8's index:<br>one commit a put, covered fields"]
    b["Q32's index: pending, then complete,<br>itself ordered by W8"]
    x22["X22 prices both on the lab"]
    need -->|only new| newb --> a
    need -->|old too| oldb --> b
    a --> x22
    b --> x22
```

The preferred direction is the first, for new buckets: it keeps one commit a put, it is as consistent
as a stat, and it needs no reconciliation. The second is the way if buckets that exist must list in
order, and Q32 recorded it as the shape a later index would take; either way the order comes from W8.

## Alternatives rejected

**A new `ObjectOp` kind.** Above: one object's head, and a second paging scheme.

**The admin walk as the listing.** It reads one tablet, answers keys and counts in JSON, and needs an
admin; it is an operator's check, not a client's listing.

**An ordered listing first.** Decided against on 2026-10-25: the unordered listing is a scan with a
projection, while an ordered one needs W8's index and a choice between layouts that only measurement
should make.

## What it costs

A scan of the bucket's `ObjectMeta`, paced as any scan; ~~whole rows read, inline bytes included~~ each row's
fields record read where it has one ([F155](../../features/listing-fields-apart.md)); one barrier a group at
`Quorum`; entries of a few hundred bytes on the wire, never an object's bytes. A merge writes a fields record's
bytes beside each row of inline objects, about 336 a row of one object.

## What it breaks

Nothing. No row's format changes for the unordered listing, the front door's refusal of a generated
table stands, and a bucket's grant gains a privilege it did not have. F155's fields records change what each
node's archives hold, behind wire 19, and no row, frame or fingerprint.

## Invariants to uphold

- **A listing hands out only live entries**, and each once.
- **A listing never carries an object's bytes.**
- **Every entry of a row is listed**, so colliding paths are each listed.
- **At `Quorum` a listing shows every put acknowledged before it began, and no object deleted before
  it began.**
- **A generated table is never named by a client**, a listing included.

## Prerequisites

Scans across a cluster, [M25](milestones.md#m25-scans-across-a-cluster).

## How it would be measured

[X19](the-edges.md) measured bytes read a listed entry against the inline threshold, 58 times an entry's
fields at the default (2026-11-07);
[W12](performance.md)'s listing arms measure entries a second a node and the foreground beside a
listing, by the same budget as a scan.

## Acceptance tests

| Test | Gate | Proves |
| --- | --- | --- |
| `a_listing_lists_every_live_object_once` | M26 | Every live object of a bucket, each once, across every tablet |
| `a_quorum_listing_sees_every_acknowledged_put_and_no_acknowledged_delete` | M26 | S3's list-after-write and list-after-delete, for writes acknowledged before the listing began |
| `a_listing_never_carries_an_objects_bytes` | M26 | Entries of inline objects carry no bytes |
| `colliding_paths_are_each_listed` | M26 | Two paths of one row, both listed |
| `a_listing_needs_the_buckets_scan_grant` | M26 | A principal with `read` on the bucket and not `scan` is refused |
| `a_generated_table_is_still_refused_by_name` | M26 | A query or a scan naming `ObjectMeta` is refused `GeneratedTable` |

## Related

[S3](../../object-storage/objects.md#what-an-unsorted-table-cannot-do), which deferred this;
[X14](../../object-storage/ceph-and-s3-sources.md) for S3's listing and RGW's index read at source;
[W8](declared-order.md) for the order an ordered listing needs; [F92](../../features/reclamation-and-device-lifecycle.md)
for the walk of object entries that exists; [todos](../../appendix/todos.md#a-listing-index-and-an-s3-gateway)
for the listing index and gateway left out of the object store.
