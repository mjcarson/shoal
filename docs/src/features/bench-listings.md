# F161. The bench's list kind, and a listing beside a load

`shoaladm bench` lists a bucket two ways:

- **`--list-buckets Images` makes an arm of whole listings back to back**, `list/Images[/c{n}]/none`. Each page is
  recorded under the member that answered it, its entries counted as its rows.
- **The `scan` event lists a bucket** when `--event-table` names one, cutting the arm beside it at its marks as it
  cuts a table's scan.

```sh
shoaladm bench run -i <inventory> --dataset <folder with Images.yaml> --list-buckets Images --scan-streams 4
shoaladm bench run -i <inventory> --dataset <folder> --workloads rw50 --events scan --event-table Images
```

## Context

[W12](../future-work/scans/performance.md#what-the-driver-gains) planned "a `list` kind for a bucket's arms" and "a
listing's" `scan` event beside [F115](bench-scans.md)'s scan kind and event. M26's exit measures both: the cell beside
a listing of a cluster's bucket, and a listing alone ([milestones](../future-work/scans/milestones.md#m26-listing-a-buckets-objects)).
[F154](bench-client-scans.md) already scans a table through a client's pages, recording each page under its member.
A listing is one more scan of a client's.

## What it does

**The spec.** `BenchSpec.list_buckets` is the buckets a list arm lists, by their markers' names (`--list-buckets`,
comma separated). It is left out of a spec that names none, so no earlier spec's digest moves.
`a_spec_naming_no_listing_keeps_its_digest` holds that.

**The arms.** A bucket listed is an arm `list/{bucket}[/c{n}][/{override}]/{event}`, after the scan arms. Its
workload is named `list`, and it is a `ScanArm` whose `table` is the bucket's name and whose `list` says so, left out of
a scan arm's record. `--scan-streams` gives its pages in flight, as a scan arm's. `--scan-tables` names tables alone.

**The driver.** A list arm lists by `ScanDriver::list_once_client`, and `ScanDriver::scan_whole`, which the `scan` event
asks, lists a name no table of the schema has and a bucket does:

- through `Shoal::listing` ([F159](client-listing.md)), its copies the spec's and its pages in flight its streams;
- its pages recorded by F154's `client_pages`, under the member that answered each and whether it led most of the
  tablets it read, judged by the bucket's `ObjectMeta` table;
- each page's entries counted as its partitions and its rows.

**A listing goes through a client's pages whatever `--scan-path` says**, since no admin walk lists a bucket. Under
`--scan-path walk` the orchestrator gives the driver a client routed by topology for a listing alone. The `scan`
event calls `scan_whole`, so naming a bucket with `--event-table` lists it.

**The orchestrator.**

- **It judges the names.** A listed bucket, or the event's, must be one the schema declares and one the dataset
  describes objects of (`<Bucket>.yaml`); a scan arm's must be a table.
- **It fills the bucket first.** Before a list arm or a listing event's clock starts, the object driver puts the
  dataset's objects at their described sizes, once a size, as an object arm's preload does (`--preload` and
  `--preload-file` say how many), as many in flight as the largest `--concurrency` names and never fewer than eight.
- **A run that lists its buckets chooses its workloads.** Naming buckets to list runs no default table workloads and
  no default object mixes, and a run whose `scan` event lists a bucket runs no default object mixes either
  (`BenchSpec::takes_default_objects`), since their puts would change the bucket under its listing. M26's exit's quick
  pass found it: its captures of the cell beside a listing ran the default mixes too.
- **It can read the bucket before the listing**, since [F171](bench-get-pass-and-event-repeat.md): `--get-buckets`
  gets every object the bucket describes once through each member at `One`, after the bucket is filled and before
  the arm's clock starts, so the listing reads rows read since their nodes started, every copy resident, and puts
  nothing.

## Design choices

- **A list arm is a scan arm of a bucket**, so its windows, its capture, its report and its comparisons are a scan
  arm's, and `compare` joins them by id as any arm's.
- **Its own prefix, `list/`**, so a bucket's arm is never mistaken for a table's in a report, though both are
  `ScanArm`s.
- **Its objects put at their described sizes**, which a listing's cost follows. An object arm's preload is at its own
  size.

## Alternatives rejected

- **A `list` weight in an object mix** (`get:N,list:M`): a listing is a whole read of a bucket, never one operation in
  a mix of single-object operations, and would hold a mix's concurrency for seconds at a time.
- **Listing through the admin walk**: it answers keys and counts, as JSON, and needs an admin; a listing's cost is a
  client's pages'.

## Limitations

- **The `scan` event needs a deployment**, as every event does: a run against `--addr` asks no event.
- **No S3 listing**: the S3 endpoint lists nothing, so `shoaladm bench s3` has no list arm. S3's listing is ordered,
  which is [M28](../future-work/scans/milestones.md#m28-the-ordered-listing)'s.
- **A list arm's windows count entries as rows and partitions alike**, since a client's listing hands out entries and
  says nothing of the rows they came from.
- **A listing's preload puts every described bucket's objects**, the object driver's preload being of every bucket at
  a size, not only the one listed.

## Invariants to uphold

- **A spec that lists no bucket digests as it did before F161.**
- **A listing is driven through a client's pages**, never a walk.
- **A listed bucket holds its dataset's objects before its arm's clock starts.**

## Performance

Nothing on a node's path: a list arm is a client's listing. What a listing costs is
[F158's](bucket-listing-on-the-shard.md#performance) and M26's exit's.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_spec_naming_no_listing_keeps_its_digest` (`shoal-loadgen/src/spec.rs`) | A spec naming no bucket moves its digest, or one naming a bucket gains no `list/` arm |
| `a_listing_by_the_scan_event_takes_no_default_object_mix` (`shoal-loadgen/src/spec.rs`) | A run whose scan event lists a bucket puts into it with the default object mixes while it lists it, or one whose event names a table loses them |
| `a_list_kind_drives_a_buckets_listing` (`examples/bench_dataset/tests/scans.rs`) | A bucket arm does not list, its pages are not counted under their member, or a listing misses or repeats an image, by either path |
| `a_listing_run_writes_a_capture` (`examples/bench_dataset/tests/objects.rs`) | `--list-buckets` runs no list arm, runs the default object mixes beside it, or lists an empty bucket |

## Related

[F115](bench-scans.md), the scan kind and event; [F154](bench-client-scans.md), scans through client pages;
[F159](client-listing.md), the listing it drives; [F171](bench-get-pass-and-event-repeat.md), a get pass before
it and a listing event repeated; [W12](../future-work/scans/performance.md).
