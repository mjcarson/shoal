# F159. A client's listing

A client lists a bucket through its handle:

```rust
let mut listing = client.bucket::<Posters>().list().start().await?;
while let Some(object) = listing.next().await {
    let object = object?;
    println!("{} {} {}", object.path, object.size, object.etag());
}
```

Every live object of the bucket is handed out once, as a `ListedObject`, in no order a person would choose. A
listing reads at `Quorum` unless its level is named, so it lists every object whose put was acknowledged before it
began and none whose delete was. It is resumable from a checkpoint, and it runs on a standalone node or across a
cluster through the same scan driver.

## Context

[F158](bucket-listing-on-the-shard.md) has a node answer a listing's page. Before this a client had no call that
reached it: a bucket's handle reached one object by its exact path, and the scan driver knew tables alone.
[W10](../future-work/scans/api.md#the-client) sketched `client.bucket::<M>().list().start()`, and
[W9](../future-work/scans/bucket-listing.md#what-a-listing-promises) the promise at `Quorum`.

## What it does

**`Objects::list()`** returns a `ScanBuilder<'_, S, ListedObject>`, and a bucket's handle reaches it through its
`Deref`. So a listing has every knob a scan has:

- its level, its tablets, its parts (`split`), its page bounds, its patience, the copies it prefers and its pages in
  flight;
- `checkpoint()`, and `Objects::resume_listing(token)` to go on from one.

**`Shoal::listing(bucket_id)`** is the same call for a caller that holds a bucket's id and not its marker, a
benchmark's driver or an operator's tool. It finds the bucket's `ObjectMeta` table through
`QuerySupport::object_queries`, as an object operation does. A bucket the client's schema does not declare is
refused `Config` by name at the start, before anything is sent.

**In the driver** a scan's erased description, `ScanOf`, gains its kind and its target:

- a table's scan names its table, as before;
- a listing names `ScanTarget::Listing` and the bucket's id, while its `table` stays the `ObjectMeta` table, which
  its pages are routed by and its floors are kept by.

`identity()` names the listing's fingerprint (`listing_fingerprint` of the table's), and the token carries its kind,
its target and that fingerprint. So a listing's token resumes only that bucket's listing, and is refused
`WrongFingerprint` for a table's scan. A scan's own refusal, such as a bucket not declared, is now judged before its
table is looked up.

**The level.** On a cluster a listing reads at `Quorum` unless asked, whatever the `ObjectMeta` table's read policy,
resolved once at its start as every scan's level is (Q38). On a standalone node its one copy is read.

**The reader.** Each page's body is read by `read_listing`, through `ListingPage::read`. The page is held to every
rule a page in rows is held to:

- its chunks of kind 4 alone;
- every entry a path that is not empty and at most `MAX_PATH_BYTES`, and a content type at most the same;
- since [Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md), every row in a tablet its page asked and its answer did not refuse, past its cursor;
- and every entry under the row its path keys: `route_key(path_key(path))` is the row's key, by the bucket's route key
  (`ObjectOps::router`), which `PageReader::Listing` carries beside its reader.

No entry is handed out until the page is whole, as no row of a scan is ([Q35](../future-work/scans/contract.md#q35-what-a-scans-answer-carries-2026-11-06)).

**Across a cluster** nothing is new: M25's driver deals the `ObjectMeta` table's tablets to voters' lanes, keeps a
floor a group, takes one barrier a group at `Quorum`, and routes every refusal around ([F153](cluster-scan-driver.md)).

**`ListedObject::etag()` and `ObjectInfo::etag()`** derive an object's ETag from its id and content version by one
function, so a listed object's ETag is its stat's. `shoal::client::ListedObject` is exported beside `ObjectInfo`.

## Design choices

- **A listing is a `ScanBuilder`, not a type of its own.** Every knob, every refusal and the checkpoint come with it,
  and a second driver would be a second set of invariants.
- **`Quorum` by default.** W9's promise is S3's list-after-write and list-after-delete for writes acknowledged before
  a listing began, which only a barrier a group gives. `.level(ReadLevel::One)` reads a copy's committed state, and
  may miss a recent put.
- **By id as well as by marker.** The bench and shoalctl are generic over a schema and know a bucket by its name, so
  `Shoal::listing` takes the id and the handle's `list` calls it.

## Alternatives rejected

- **A `Listing<'a, S>` stream of its own** around the scan: it would wrap every builder method again for nothing.
- **The table's read policy as a listing's level**: a bucket's `ObjectMeta` is read strongly by every object
  operation anyway, and a listing that silently read at `One` where a policy said so would break W9's promise.

## Limitations

- **No order, prefix or delimiter**: F158's.
- **`.after(token)` takes session tokens of the `ObjectMeta` table**, which no object operation hands a caller, so a
  listing is held after its writes by `Quorum` alone.
- **A client pinned to its endpoints cannot list a cluster**, as it cannot scan one.
- **A listing hands one principal's paths to another, verbatim.** A put admits any UTF-8 path, so a path may hold a
  terminal's escape sequences, newlines or `..`: a caller that prints listed paths, or writes files by them, escapes
  or checks them first. shoalctl's renderer strips control characters.

## Invariants to uphold

- **A listing's pages name the bucket's id, its kind `Listing` and the listing's fingerprint**, and route by the
  `ObjectMeta` table.
- **A listing reads at `Quorum` unless its caller names a level.**
- **No entry of a page is handed out before every chunk and every entry of it validated.**
- **A listing's token resumes only its bucket's listing.**

## Performance

Nothing new on a scan's path: a listing's pages are a scan's. What a listing costs is [F158's](bucket-listing-on-the-shard.md#performance).

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_listing_lists_every_live_object_once` (`shoal/tests/listings.rs`) | An object is missed, listed twice, listed deleted, or listed as the object it replaced, resident or archived |
| `colliding_paths_are_each_listed` (`listings.rs`) | One of two paths of one row is missed, or a deleted one listed; since [Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md) the two paths truly share a key, found by a search, with no fault armed |
| `an_entry_under_a_row_its_path_does_not_key_is_refused` (`listings.rs`) | A listing hands out an entry under a row its path does not key ([Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md)) |
| `a_listing_resumes_from_its_checkpoint` (`listings.rs`) | A resumed listing misses or repeats an object, or its token resumes a table's scan |
| `a_listing_of_an_undeclared_bucket_is_refused_by_name` (`listings.rs`) | An undeclared bucket's listing is sent, or refused as a table |
| `a_client_lists_a_bucket` (`shoal-client-check/tests/client_half.rs`) | A listing needs the engine to compile |
| `a_quorum_listing_sees_every_acknowledged_put_and_no_acknowledged_delete` (`shoal/tests/cluster_fixture.rs`) | A listing of a cluster at its default level misses a put or shows a delete acknowledged before it began, lists an object twice or one never put, or is answered by one member alone |
| `a_cluster_answers_no_listing_before_its_activation` (`cluster_fixture.rs`) | A cluster lists a bucket below wire 21, or not once it is activated |
| `a_listing_survives_a_copy_killed_under_a_page` (`cluster_fixture.rs`) | A listing loses or repeats objects when a copy dies under its page, or reads the dead copy |

## Related

[F158](bucket-listing-on-the-shard.md), the node's half; [F145](scan-driver.md) and [F153](cluster-scan-driver.md),
the driver; [W9](../future-work/scans/bucket-listing.md); [W10](../future-work/scans/api.md#the-client).
