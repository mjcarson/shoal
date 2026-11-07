# 374. Scan pages each read a large partition and waited for room for its copy, shed with their reads thrown away

## Symptom

A listing of a bucket of 16 MiB inline objects through one member, eight streams, hardly moved. On X19's side
cluster (2026-11-07, titan, a node of five shards and so a scan budget of 40 MiB), it listed one object of 32 in
120 s. Its pages were shed `Shedding` 73,210 times while titan's NVMe read 7.46 GB, about 440 records of
16 MiB, for the one object handed out. Every bucket of objects up to 4 MiB listed whole, at the device's pace.

## Cause

A scan's page draws an archived partition's bytes from the budget twice, in two steps:

1. its wave draws the record's read, before the read is issued ([F125](../../features/page-reads-in-runs.md));
2. its merge draws the copy it hands out, as it folds the read ([Resolved #370](scan-partition-past-its-budget.md)).

Between the two, the page holds its read and waits up to 250 ms for room for the copy. With several pages
over large partitions at once, each drew and read its record, and each then waited for room the others' reads
held. A page whose wait ran out was shed, its read given back unused, and its stream asked again at once, so a
new page took the room and read again. The budget was never short of one partition's whole need, two records'
worth: it was spread over several pages' first halves.

Two pages in lockstep get out of it, since the first wait to run out frees its room for the other's. Eight
streams asking again on their own did not.

## Evidence

**Established by reproducing it**, twice:

- **On the lab**, as the symptom says: `x19 list` of the 16 MiB bucket on titan, paced, eight streams, each of
  X19's four rounds at e3c7d639 and 512f2ece, the listing cut at 120 s. Europa's Optane listed the same bucket
  in 34.6 s, reading 113 MB an object of 16.8 MB.
- **In process**, by `a_page_holds_no_read_while_it_waits_for_its_copy` (`shoal/tests/scan_edges.rs`). It holds
  the first of two pages' reads once its wave is drawn (`faults::hold_page_reads`), asks the second, and counts
  the reads held. On the tree before the fix:

```text
test a_page_holds_no_read_while_it_waits_for_its_copy ... FAILED
assertion `left == right` failed: the second page read its partition while the first held its own
  left: 2
 right: 1
```

A first test that asked two pages at once in rounds passed both before and after the change, since the rounds
kept the pages in step, so it was not kept.

## The fix

**A wave draws its partitions' merge copies with their reads, in one draw** (`PageDraws::cover_ahead`, from
`plan_reads`). The copies are left drawn and not yet held, so each merge's cover finds them there. A page then
holds the whole of its partitions' need or nothing past its admission: one that finds no room waits, and is
shed, before it reads anything.

## Alternatives rejected

- **A budget whose waiters are served in turn**, as a device's scan takes are since item 355. That orders the
  draws but keeps the two halves, so the first page in line could still hold its read while the next took the
  rest.
- **Back off a shed stream at random**, in the drivers. That spreads the collisions out and keeps them, and every
  driver would have to know it.
- **Fewer streams for large partitions.** No driver knows a partition's size before it asks.

## Invariants to uphold

- **A page never holds part of a partition's need while it waits for the rest**: a wave draws its reads and
  their copies together.
- **A merge's cover of a partition its wave drew finds the room already drawn**, and draws nothing.
- **A partition past the whole budget is still refused by name at once** (item 370): the wave's single draw is
  judged whole.

## Still open

A page's admission still draws its byte bound first, so with many pages admitted at once a partition needing
nearly the whole budget may wait until most of them are done.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_page_holds_no_read_while_it_waits_for_its_copy` | `shoal/tests/scan_edges.rs` | A page reads its partition while another holds the room its copy needs, or is refused where it should wait |
| `a_scan_page_keeps_its_reads_in_flight` | `shoal-core/src/server/tables/walk/reads.rs` | A wave's reads are drawn without their partitions' copies, or the copies are drawn twice |

## Related

[Resolved #370](scan-partition-past-its-budget.md), the draws' whole need judged; [F118](../../features/scan-budget.md),
the scan budget; [X19](../../future-work/scans/spikes.md#x19-the-edges), whose listing found it.
