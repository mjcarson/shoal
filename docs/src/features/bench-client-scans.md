# F154. The bench scans through client pages

## Context

`shoaladm bench` has scanned a table whole since [F115](bench-scans.md), in scan arms and in its `scan` event, by every
member's admin walk: a driver of the bench's own, an admin's, its pages one tablet each, the tablets shared out over the
members by [X38](../future-work/scans/copies-two-ways.md)'s rule since [Q38](../future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14).
A client's scan, on the wire since [M24](../future-work/scans/milestones.md) and over a cluster since
[F153](cluster-scan-driver.md), is what a caller reads a table by, and is what M25's exit has to measure beside the
reference cell. [M25's plan](../future-work/scans/whats-left-todo.md#finishing-m25) decided with the user that **the
bench scans through client pages by default** on a cluster that activated the scans' wire version, its copies named by
`--scan-copies followers|leaders|voters`, and that **a spec from before reads back as the admin walk**, as a spec from
before [F74](client-routing.md) reads back as routing by endpoints, so every capture taken before stays comparable. This
is M25's tenth step.

## What it does

- **A spec names which way its scans read a table** (`BenchSpec::scan_path`, `ScanPath`): `pages`, a client's scan, or
  `walk`, every member's admin walk. A run without `--scan-path` names `pages`; a spec that names none, every one from
  before F154, reads back as `walk` and is written without the field, so its digest is what it was.
- **A scan arm and the `scan` event read by the spec's path** (`ScanDriver::scan_whole`). On client pages the scan goes
  through a client routed by topology (`Cluster::scan_client`, `shoaladm/src/bench/orchestrate.rs`): a deployed cluster's
  connected as the driver's principal, which has to hold `scan` on the table; `--addr`'s with no credentials. Its pages
  are F153's, at most `--scan-streams` in flight across every node, two a shard of every member unless named. Since
  [O182](../future-work/scans/one-stream-a-shard.md) that is a cap that never binds unless named lower: the client asks one page at a time of each executor.
- **`--scan-copies leaders`** joins followers and voters: on client pages the copies the scan's driver reads first,
  followers unless named (the walk's rotated choice reads as followers there); on the walk, every tablet dealt to its
  leader.
- **Each page is recorded under the member that answered it**, by the node its facts name, and **counted as a leading
  copy's** when that member was the route table's preferred leader of most of the tablets it read, the figures X38's
  report reads (`ab-report.py`'s share of the pages by member and the share a leader's copy answered). The pages its scan
  asked again are counted as the walk's sheds are, and the tablets a copy refused as waits, `Refused`. A client's scan
  hands out rows, which a page's partitions are counted as.
- **The walk keeps its build check**, a member whose build answers no walk class refused (F116); client pages need none.

## Design choices

**Client pages by default.** What M25's exit judges is a caller's scan beside the reference cell; an admin walk is the
bench's own driver, which no caller runs.

**The old path kept, and old specs reading back as it.** Every capture of a scan before F154 is the walk's, and a
comparison joins arms by id and spec digest: a spec read back as pages would compare a new path against an old capture
under one name.

**One routed client for the scan.** The client's driver knows every member from the topology it is pushed, so one
connection seeds all of them; a client a member, as the walk keeps, would be pinned to its endpoints, which a cluster's
scan refuses.

**Leading by the route table's preferred leader.** A page's facts name its node and tablets, not each group's leader at
the time; the preferred leader is the one the scan's dealing is judged by too.

## Alternatives rejected

- **A spec's path defaulting to the walk.** Every new run would measure the bench's driver, not a caller's scan, and the
  exit would need a flag every run.
- **The walk's per-member figures on client pages** (a page's hold, its reads, its device's pace). A client's answer
  carries none of them; the node's own figures carry them a member.

## Limitations

- **A client's scan draws its own order**, from its id; the run's seed draws the walk's alone.
- **No hold or read times a page on client pages**: the capture's per-member histograms of them ~~stay empty~~ held a
  time of 1 µs for every page, read as 0.001 ms, until [Resolved #451](../appendix/resolved/ordered-pages-recorded-by-tablet.md),
  and since then stay empty, a page's times recorded only where its answer carries them (`PageFigures::times`). The
  node's figures are where they are read.
- ~~**Tablets taken from another member's lane are not counted on client pages**, since the client's driver takes them
  inside its state.~~ Counted since [O187](../future-work/scans/batch-by-reach.md): a page's facts carry the tablets
  its stream took (`PageFacts::taken`), which the bench credits to the page's member as its walk does.
- **A cluster that has not activated the scans' wire version** refuses a client's scan by name (`WireVersion`); such a
  run names `--scan-path walk`.
- **The driver's principal has to hold `scan`** on a deployed cluster's table; the walk needed an admin's connection.

## Invariants to uphold

- **A spec that names no scan path is the walk's**, and is written without it.
- **A client's scan in the bench goes through a client routed by topology.**
- **Every client page is recorded under the member that answered it**, never under the member the client was made for,
  and an ordered read's pages by the same rule, each its tablet's own (`PageNames`, since Resolved #451).
- **A client page is given no time**: its answer carries none.

## Performance

None on a node: a client's scan is F153's. The bench's own cost a page is a lookup of its node's name and a count of its
tablets' leaders, at most 64.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_spec_naming_no_scan_path_reads_as_the_walk` (`shoal-loadgen`'s `spec`) | An old spec reads back as client pages, moves its digest, or a new one does not name pages |
| `a_scan_reads_through_client_pages_unless_named` (`shoaladm`'s `bench::args`) | A run scans by the walk unless told otherwise, or a path it does not know is taken |
| `a_scan_reads_the_copies_its_flag_names` (`shoaladm`'s `bench::args`, `leaders` since F154) | `--scan-copies leaders` is refused |
| `a_clients_scan_is_driven_and_recorded_a_page_at_a_time` (`bench-dataset`'s `scans`, since F154 by path too) | A standalone node's client scan is not recorded under its member, or the driver's path does not read it |
| `a_clusters_scan_is_read_through_client_pages` (`bench-dataset`'s `stats`) | A cluster's scan through the bench misses an item, is recorded under no member, or its leading copy's pages are not counted, or, since Resolved #451, a page is given a time |

The digest-pinned spec tests (`table_arm_ids_are_unchanged`, `a_spec_naming_no_copies_keeps_its_digest`, the object arms'
and `an_arm_beside_a_scan_keeps_its_id`) name the walk, as a spec before F154 did.

## Related

- [F115](bench-scans.md), the bench's scans, and [F146](shql-scan.md), the client path they first had.
- [F153](cluster-scan-driver.md), the client's driver over a cluster.
- [X38](../future-work/scans/copies-two-ways.md), which copies a scan reads, and [F74](client-routing.md), the spec's
  precedent for an old field's meaning.
