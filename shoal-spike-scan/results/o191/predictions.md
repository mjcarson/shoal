# O191's sides: a scan page reads on into its next tablets' records and keeps them

Written 2026-12-06, before any run of side B. Side A's harness was committed alone (`32b236ac`) and its quick pass run once;
side B was not yet written.

## What is being tested

[O191](../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)
and [O211](../../../docs/src/appendix/optimizations.md#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time)
are one shape. A merge job writes a shard's partitions in key order, its whole records and then its fields records, so
a tablet's few records in a job are followed at once by the shard's next tablets'. A scan page walks its tablets one
at a time, and each walk's wave plans from a view of its own tablet alone, so a walk reads one short run a job.

The way taken, decided with the user on 2026-12-06:

- **Side A** is the tree before the change: a wave reads its own tablet's records alone.
- **Side B** reads on. A run a wave already makes reads on through the page's next tablets' records lying right after
  it, within the run gap and span and short of the next own run, so no wave issues more reads. The page keeps those
  verified records, and a later walk takes one only where its own view names that exact place.
- **One binary alternates both** in process: `faults::hold_read_on(true)` is side A's behaviour exactly.

## What side A's quick pass showed

[`what_a_scattered_listing_reads`](code:shoal/tests/listings.rs::what_a_scattered_listing_reads) (`shoal/tests/listings.rs`), one run a size, europa, one shard, `/optane`:

| Inline | Merge jobs | Rows of a tablet a job | Jobs a tablet | Entries a second | Archived entries a read | Device bytes an entry | Walks | Pages |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 22 | 2.9 | 21.9 | 36,063 | 2.8 | 511 | 270 | 17 |
| 1 KiB | 22 | 2.9 | 21.9 | 36,680 | 2.8 | 511 | 270 | 17 |

The layout is the lab's: M26's exit read `Inline` at 3.02 archived entries a device read on the Zen1 hosts. The map's
bytes are none after the first listing, which reads them into the scans' cache, so device bytes an entry are record
bytes here.

## What the code says that bears on the predictions (read 2026-12-06)

- **A standalone node's listing reads a page's tablets in ascending order**: its stream's page asks every tablet it has
  left, and its executor reads them from the lowest until a bound (`shoal-client/src/client/scans.rs`'s module doc). So
  in process a page's next tablets are the shard's next, whose records lie right after its own in every job.
- **A cluster's listing does not.** Its tablets are dealt to lanes in an order shuffled by the scan's id ([`order_of`](code:shoal-client/src/client/scans/cluster.rs::order_of), a
  Fisher-Yates shuffle in `scans/cluster.rs`), and a stream's page takes the next tablets of its member's lane that its
  executor hosts, sorted. On the lab a shard holds about 680 to 820 tablets and a page about 14 of them, so a page's
  next tablet lies about 58 of the shard's tablets on in a job's stretch: about 56 KiB of other pages' fields records,
  where a run reads through a gap of 4 KiB at most. A run then reaches a record of its page's next tablets only where
  one of the next four or so tablets of its shard is the page's, about one run in seventeen.

## Predictions

### In process: [`what_a_scattered_listing_reads`](code:shoal/tests/listings.rs::what_a_scattered_listing_reads), held and on alternating, four of each

1. **Every object is listed once** each way, at both sizes.
2. **Archived entries a device read rise from about 2.8 held to at least 20 on, median about 30**, at both sizes: a
   fields record is the same few hundred bytes whatever the object's size. A page's first walk reads its own 22 runs and
   reads on through the page's later tablets as far as its rows left (about 960 entries a page here), and the walks of
   those tablets read nothing. Acceptance asks at least 10.
3. **Kept records are about nine in ten of the archived entries** on, and none held.
4. **Device bytes an entry fall from about 511 to 340 to 420**, about a fields record's bytes and a share of a block a
   read.
5. **Entries a second rise by at least 10%**: about a tenth of the reads, against a copy of each record read on. The
   shard's work a listing is mostly its merge and the listing's encoding, so not by the reads' share.
6. **Walks and pages are the same each way** (about 270 and 17).

### In process: [`what_a_merge_costs`](code:shoal/tests/scan_cpu.rs::what_a_merge_costs)'s archived legs (O211)

7. **The archived kibibyte leg issues fewer than half the reads a walk on**, from about 19 to 5 or fewer. Its page's
   first walks read on through as many tablets as the page's rows and bytes, the device's second and the store's cap
   allow, and whole kibibyte records fill the store's cap sooner than fields records do.
8. **Its shard spends 15% to 35% less cpu a row**: O189 measured 5,012 ns a row, 2,650 of it in the kernel, mostly
   io_uring submissions and completions, which fall with the reads. Each record read on is copied once, and a run read
   on is copied out whole since its own records fill less than half its buffer, which adds well under 200 ns a row.
9. **The 64-byte leg moves less than the kibibyte one**: its runs held more records each already.
10. **The resident legs do not move.**

### On the lab: M26's exit harness, `Inline` listed alone, ABBA by round, four rounds

11. **Almost nothing moves.** The lab's listing is a cluster's, whose pages take shuffled tablets, so a run reads on into
    its own page's next tablets about one run in seventeen. Device bytes an entry on the Zen1 hosts stay within 5% of
    side A's (M26: 1,268 [1,250, 1,280]); archived entries a read rise from about 3.0 to 3.3 at most; entries a second
    stay within 5% (M26: 26,463 [25,964, 27,201]). Acceptance's fifth criterion, both figures better with the ranges
    disjoint, is predicted **unmet**.
12. **Every whole listing lists every object once**, each side.

The lab prediction is the reason a page's tablets might be dealt in runs of the key space on a cluster, which is not
part of O191 and is the user's to decide.
