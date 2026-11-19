# W11. Tradeoffs, and when not to scan

## Context

Every choice on these pages bought something and cost something, and a scan itself is a tool with a
price a user pays. This page puts both in one place: what a scan costs the person who calls it and
when not to call it, and each design choice beside what it cost and what its alternative would have.
Each row points to the page that argues it.

## What exists today

No scan. A query names its partitions; a get naming many keys reads them in one round trip a node
([Reading many partitions at once](../../performance/fanout.md)); a sorted partition's rows are read in
ranges ([F1](../../features/sort-key-ranges.md)); a consistent copy of a table is a backup, cut a group at
a time at committed boundaries ([F49](../../features/backup-and-recovery.md)); and an operator walks a
tablet through an admin read ([F87](../../features/tablet-walk.md)).

## The design

### What a scan costs the person who calls it

1. **A scan costs what the table costs, not what it returns.** A filter that keeps one row in a
   million reads the million. Only an ordered scan of a declared order reads in proportion to its
   range ([W8](declared-order.md)).
2. **Filters save bytes moved, not bytes read**, and a projection saves the network, not the disk. A
   page is bounded by what it reads, so a selective filter returns short pages, often empty ones
   ([W4](cursor-and-pages.md#bounds-and-short-pages)).
3. **At `One` a row may be stale**: a copy's committed state, which a recent write may have moved past;
   never an uncommitted write. `Quorum` costs one barrier a group and sees every write acknowledged
   before the scan reached the group ([W6](distribution.md#floors-and-barriers)).
4. **There is no snapshot.** A row may be handed out in its state before a concurrent write or after
   it; a partition made or removed while a scan runs may or may not be in it; two partitions of two
   groups are never read at one moment. A scan is a sequence of moments that never go back
   ([W13](contract.md#the-contract)). A consistent copy is a backup's job.
5. **A short or empty page is normal**, and the end is a flag. A caller that counts rows to decide it
   is done will stop early.
6. **A scan is slower when the cluster is busy, on purpose.** It reads a device only in its shards'
   idle time, under a ceiling, and at its trickle on a shard that is never idle; how long a scan takes
   is not promised ([W7](isolation.md#device)).
7. **A scan's speed has a ceiling**, near 100 MiB/s ~~a node~~ a device on the table shards by
   default. Faster would cost the foreground's tail or cores of its own, and is a decision of its own
   ([Q37](contract.md#questions-to-answer)). ScyllaDB's unpaced scan read 4.6 times that a node and
   doubled its foreground's tail ([W42](scan-speed.md)). Cores of its own were priced after M25 and not taken: the
   part they could run is a tenth of a scan's cost to its shards ([X42](scan-executors-priced.md)).
8. **A declared order is fixed when its table is made.** Changing the placement fields, the order
   fields or the spread is a new table filled from a scan of the old ([W8](declared-order.md#the-lineage)).
9. **A placement value is one group's writes and one tablet's bytes.** A large value needs a spread,
   which divides its writes and multiplies an ordered scan's tablets by the same number.
10. **An ordered page that is not covering reads its partitions at random**, in the index's order and
    not the archives'.
11. **A listing is unordered at first, and reads whole rows**, an inline object's bytes included,
    though it never sends them ([W9](bucket-listing.md#what-a-listing-reads)).
12. **A resume token lasts until its table's schema changes**, and is refused by name after.
13. **A scan needs a grant of its own**, which an application that only reads by key should not be
    given ([W10](api.md#grants)).
14. **Partitions spare the shard and cost your client.** An unfiltered scan that asks for partitions
    is decoded by its own client, at several times what a row costs it in rows; a filtered or projected
    scan cannot ask ([W4](cursor-and-pages.md#the-body-rows-or-partitions-on-request)).

### When not to scan

- **On a request's path.** A scan is a throughput tool. A user waiting on a page is waiting on idle
  time.
- **To find a few rows by a field that is not a key, often.** Every such scan reads the table; a
  table keyed by that field, written beside the first, reads one partition.
- **To read keys you already know.** A get naming them reads only them, in one round trip a node.
- **To count often.** Every count reads the table; a counter kept as rows is read in one get.
  Aggregates pushed to the shards ~~are a later addition, and they would~~ still read every row
  ([F156](../../features/shard-aggregates.md)): they send none of it, and are cheaper than a scan by what is not
  sent and decoded, never by what is read.
- **To take a consistent copy.** A backup cuts every group at a committed boundary
  ([F49](../../features/backup-and-recovery.md)); a scan does not.
- **With one huge placement value and no spread.** Its scan is one stream and its writes one leader.

### When to scan

Exports and migrations; a backfill or a reindex into another table; an analytics batch; verification
and repair tools; listing a bucket for an operator or a sync; filling a table of a declared order from
the table it replaces.

```mermaid
flowchart TD
    q0{"Is a user waiting<br>on the answer?"}
    q1{"Do you know<br>the keys?"}
    q2{"Do you need a<br>consistent copy?"}
    q3{"Is it one value's<br>partitions in order?"}
    q4{"Will you ask it often,<br>by the same field?"}
    get["A get naming the keys"]
    backup["A backup (F49)"]
    ordered["An ordered scan<br>of a declared order (W8)"]
    keyed["A table keyed by that field,<br>written beside this one"]
    scan["A scan"]
    redesign["Not a scan: a key<br>or a table for it"]
    q0 -->|yes| redesign
    q0 -->|no| q1
    q1 -->|yes| get
    q1 -->|no| q2
    q2 -->|yes| backup
    q2 -->|no| q3
    q3 -->|yes| ordered
    q3 -->|no| q4
    q4 -->|yes| keyed
    q4 -->|no| scan
```

### What each design choice cost

| Choice | What it buys | What it costs | The alternative, and its cost |
| --- | --- | --- | --- |
| A scan in hash order ([W2](ordering.md)) | No layout and no format; a total, stable, splittable order exists already | No order a person would choose | Range placement: hot spots on sequential keys, and placement, routing and moves redesigned |
| The client drives ([W6](distribution.md)) | No hop between nodes, no server state, recovery on any copy | Every client language needs a driver; a thin client cannot scan ([Q42](contract.md#questions-to-answer)) | A coordinator: a hop for every page, peer streams that do not exist, a scan's state in a node |
| A page carries many tablets of one shard ([W4](cursor-and-pages.md)) | An empty table in a page a shard; no concurrency to grow | A page's figures mix tablets | A page a tablet: 4096 requests a table |
| Pull, one page in flight a stream ([W4](cursor-and-pages.md#pull-one-page-in-flight)) | An idempotent request, failover by asking again | A round trip a page a stream, offset by streams in parallel | One request streaming every page: a session on one copy, failover that loses pages in flight |
| Rows re-encoded on the shard, by default ([W4](cursor-and-pages.md#the-body-rows-or-partitions-on-request)) | Filters and projections where the rows are; no server type on the wire; a client's decode of 29 to 80 ns a row | A decode and an encode a row: since [X17](page-rebuilt.md#rows-encoded-on-the-shard-against-walked-partitions) (2026-10-30) 80 to 280 ns a row past a partition handed out at most, 1.3 to 2.9 times what a client spends decoding the partition; under 3% of a walked partition's cost for `Big`'s rows on a Zen1 shard | Partitions as they lie, for every scan: ~~the client decodes for free~~ the shard pays nothing past its walk but the client decodes, 68 to 298 ns a row by X17; no filter, inline bytes shipped, and a server layout on the wire. Since 2026-11-06 an unfiltered scan's opt-in, below ([Q35](contract.md#q35-what-a-scans-answer-carries-2026-11-06)) |
| Partitions on request, for an unfiltered, unprojected scan ([W4](cursor-and-pages.md#the-body-rows-or-partitions-on-request)) | The shard spared every row's encode | The client's decode, several times a row's; a layout version of its own, `PARTITION_LAYOUT`, pinned by a golden test; refused with a filter, a projection, a listing or a generated table | Partitions for every unfiltered scan, unasked: every client pays the decode whether or not it has the cores. Or none: the shard pays the encode for every caller |
| A page's rows handed on once its answer is whole ([W4](cursor-and-pages.md#the-body-rows-or-partitions-on-request)) | A page asked again after a cut hands out nothing twice ([P20](contract.md#the-contract)) | A page's answer held a stream until it validates, a bound the client sets | Rows handed on as each chunk arrives: a chunk sooner, and a cut page's first rows handed out twice, unless each chunk carries the last partition it finished |
| Pages only move forward, per group ([W13](contract.md#the-contract)) | Nothing held between pages; compaction never blocked | No moment across a table | A snapshot a group: archives held from compaction for as long as a client paces itself |
| Followers first ([W6](distribution.md#choosing-copies)), then leaders once a member has read every tablet it follows, since [X38](copies-two-ways.md) | A scanned group's leader keeps its writes and strong reads, most of the time; a member never idle while another's tablets wait | Staleness at `One`; leading copies still answered 0.36 of a scan's pages on the lab | Leaders: freshest, and in the way of every write. Every voter alike: as fast on the lab, and 0.48 from leaders. A fixed copy a tablet: the scan at its slowest device's pace |
| One barrier a group at `Quorum` ([W6](distribution.md#floors-and-barriers)) | A barrier's cost once, not a page | Later pages see writes before the group's first page, not each page's | A barrier a page: a round each for no promise a scan needs |
| On the shard, in a scan queue ([W7](isolation.md#cpu)) | Rows read where they live; no cores given up | A cost to the tail at high rates, so a ceiling | Cores of their own: cores, and every byte hopped from the shard that owns it |
| Idle time, a ceiling and a trickle ([W7](isolation.md#device)) | Fast when the device rests, gentle when it does not | A scan slows under load | A fixed rate: too slow when idle, too fast when busy ([X12](../../object-storage/recovery-scrub-rates.md)) |
| Admission apart from the drivers' ([W7](isolation.md#admission)) | A client never sheds recovery | Two counts to set | One count: an export sheds a backfill |
| Resident partitions encoded later, in steps ([W5](tablet-reader.md#why-deferring-is-sound)) | Loop holds of microseconds | A second lookup a partition, and three invariants to keep, each with its test | Bytes copied at the capture: holds of milliseconds |
| Archives read in disk order ([W5](tablet-reader.md#3-read-archives-in-the-order-they-lie-on-disk)) | O78's tenfold on a snapshot's cut; on a scan's page only where merges lay a tablet's records together ([W42](scan-speed.md)) | A run reads through other groups' records | Key order: a read a record, at random |
| Merges written in key order ([W42](scan-speed.md)) | A tablet's records together in every merge block, so a page reads a run a block | A sort of each merge's keys | Hash order: free, and a page a read a record |
| A declared order kept by an index ([W8](declared-order.md)) | Rows stay partitions: conditions, eviction and fragments unchanged | A persisted index that every path moving a tablet's data must carry | A remap onto sorted partitions: a value read whole when cold, conditional writes rewriting its base, eviction all or nothing |
| Spread ([W8](declared-order.md#spread)) | A large value's writes divided | An ordered page reads N tablets and merges | No spread: one leader a value; salting by hand |
| A `scan` privilege ([W10](api.md#grants)) | A reader by key cannot read everything | One more privilege to grant, and an activation | `read` implies `scan`: every reader can read every row |
| An unordered listing first ([W9](bucket-listing.md)) | A listing is a scan with a projection | No S3 order yet | An ordered listing first: an index and a layout decision before any listing |
| A listing over the scan frames ([W9](bucket-listing.md#on-the-wire)) | One paging path and one isolation path | A listing entry's shape is new | An object operation: a second paging scheme in a head built for one object |

## Alternatives rejected

A page that listed costs without the alternative beside each: a cost means nothing next to nothing.

## What it costs

Nothing of its own; this page is a summary.

## What it breaks

Nothing.

## Invariants to uphold

- **Every choice above has its cost written beside it**, here and on its page; a choice whose cost is
  found later is added, not left to be rediscovered.

## Prerequisites

None.

## How it would be measured

Each cost above that is a number is measured where its page says: the foreground beside a scan by
[W12](performance.md), the reader's steps by [X17](spikes.md#x17-a-page-rebuilt), the ceiling by
[X18](spikes.md#x18-table-reads-paced-by-idle-time), a listing's bytes by [X19](the-edges.md), measured 2026-11-07,
and a declared order by [X21](spikes.md#x21-declared-order-priced), reported 2026-11-19 ([the record](declared-order-priced.md)).

## Acceptance tests

None of its own; every row's test is on its page.

## Related

[W2](ordering.md) and [W7](isolation.md), where the largest of these tradeoffs are argued;
[W3](prior-art.md) for how other stores made the same choices.
