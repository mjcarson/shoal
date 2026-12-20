# 496. A copy a merge quarantined unreadable was judged clean by its resident rows, and never installed

## Symptom

Found by [item 485](merge-quarantine-waited-by-its-count.md)'s wait, once it counted the quarantine.
`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` was then made to ask for the repair's install, and the
install never came. On the follower:

- the update's merge met the corrupt record and quarantined the copy `Unreadable`;
- 0.5 to 1.1 s later the leader judged the group's copies `Clean { unreported: [] }` and lifted the quarantine, with
  no snapshot sent (`snapshots.installed` 0);
- the merge kept failing on the record, every 5 s for as long as the row looked (16 and 17 retries in 60 s):

```text
WARN shoal_core::server::tables::storage::fs::compactor: msg="A compaction failed before writing and will be tried again"
  table="Note" attempts=… retry_in_ms=5000 error=Shoal(CorruptArchive { archive: …, partition_id: …, … })
```

That is [Resolved #166](segment-compaction-corrupt-loop.md)'s symptom back: a segment job in retries holds every
later merge of the table on its shard, so the note group's checkpoint stops and the WAL behind it grows. The row had
passed anyway. Its last checks asked only for a checkpoint other than 0 (`wait_checkpointed`), which the seed's
merges had already moved, and compared the copies' digests, which fold the resident rows.

## Cause

**The judge made a copy an unreadable target only when the copy said it had stalled.**

- `repair_stalled_copies` asks for a repair of a group in `repair` mode when a member is committed `Unreadable`,
  whatever made it so: an apply that stalled ([#160](unreadable-partition-stalls-one-copy.md)), a lost archive
  ([#363](lost-archive-repaired.md)) or a merge's report (#166).
- `judge` made a member a target under `Unreadable` only if its digest answer was `Stalled`, and a copy answers
  `Stalled` only when its *apply* stalled (`MachineState::stalled`). A merge's report quarantines the copy and leaves
  its apply running.
- So the copy was judged by its digest like any other. The scrub's cut folds a resident partition from memory, and
  the fault left the partition resident with the right rows, so the copy's digest agreed with the others'. Agreeing
  and verified, it was trusted, the outcome was `Clean`, and the trusted copies' quarantines were lifted, the
  unreadable one's among them.
- The compactor reports a partition once for its lifetime, so nothing quarantined the copy again, and the merge
  retried for good.

A resident partition whose archived record has gone bad is the ordinary case of this, not only a fixture's: the
partition is served from memory, and only the next merge of its writes reads the record. A copy whose digest read
the bad record (a partition not resident) reported `Invalid` and was made a target for its checksum, so it was
installed.

## Evidence

**Reproduced by the row, made to ask for the install and for the merges after it.** On the engine before the fix
(`ac42f4bf` with the row's change), the row alone on the Optane failed three runs in three, 62.7 to 62.9 s each:

```text
thread 'a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired' (3735436) panicked at shoal/tests/cluster_fixture.rs:26328:5:
the follower's quarantined copy was never repaired by an install: [
    Object {
        "checksum_failures": Number(2),
        "ever_quarantined": Number(1),
        "installed": Number(0),
        "ms": Number(507),
        "quarantined": Number(1),
    },
]
```

Its children's logs (repair, compactor and groups at INFO):

```text
06:08:11.174937Z ERROR shoal_core::server::shard::repair: msg="quarantined this shard's copy of a group" group=9d65b47cd30c4fae reason="unreadable" at=22
06:08:11.861640Z  INFO shoal_core::server::shard::repair: msg="judged a group's copies" … group=9d65b47cd30c4fae boundary=23 outcome=Clean { unreported: [] }
06:08:11.862209Z  INFO shoal_core::server::shard::repair: msg="lifted the quarantine on this shard's copy of a group" group=9d65b47cd30c4fae was="unreadable"
```

and sixteen failed merges after it. Item 485's widened looks met the same three of three, the merge retrying 17
times. The records are in `../shoal-benchmarks/shoal-spike-scan/results/i485/` (`i496-unfixed/`, `widened/`).

## The fix

**A copy the map holds quarantined `Unreadable` is a target without a judgement, whatever its digest says.**

- The repair's driver reads, as it starts, the members whose committed quarantine for the group is `Unreadable`
  (`DriverContext::unreadable`).
- `judge` takes them. Each is quarantined `Unreadable` as a target, named once if it also stalled, and its report is
  neither trusted nor tallied, since a digest of its resident rows may never have read the record that failed. The
  outcome is `Divergent`, and the copy is installed from the leader like any target.
- The trusted copies' quarantines are lifted at the first judgement as before, and an unreadable copy is not among
  them, so its quarantine stays until the install.
- The verify after the install judges every copy by its digest (`judge(.., &[])`): the install replaced the archives
  that held what could not be read, and a copy that agrees then is lifted.

Run alone after, the row passed three runs in three (3.33 to 3.50 s, against 2.5 s before: the install's time). Each
time the leader judged the group `Divergent` with the follower `Unreadable`, sent it a snapshot (in one run twice,
the follower's checkpoint past the first cut), and lifted its quarantine after the install, 0.97 to 1.19 s after it
was set; the merge failed three times and then went on past the install's boundary.

## Alternatives rejected

- **The copy answers its digest `Stalled`, or a new answer, while it holds an unreadable quarantine.** The answer
  crosses the peer lane, so a mixed cluster would need a wire version for it; the map's committed reason is on every
  shard already.
- **Stall the copy's apply on a merge's report.** That ends the group's core on the shard and restarts it, for a
  record only the merge needs; the quarantine already routes reads away.
- **A scrub's digest reads every archived record, resident or not.** Every scheduled scrub would read every resident
  partition's record again, to catch what the map already says.
- **The compactor reports again at each retry.** The leader would judge the copy clean again each time, a quarantine
  set and lifted every 5 s and never repaired.

## Invariants to uphold

- **A copy held quarantined `Unreadable` is installed whatever its digest says**: at the first judgement its report is
  neither trusted nor tallied.
- **The verify after an install judges every copy by its digest alone**, or a repaired copy would never be lifted.
- **The first judgement's lift reaches only trusted copies**, so an unreadable copy is lifted only once an install has
  been verified.

## Still open

- **With one member unreadable and another not answering, no strict majority of the replica set is left**: the
  repair comes to `Unresolved`, installs nothing, and is asked again every 30 s until the other member answers.
  Before, the unreadable copy's own digest could make up the majority, and the outcome was `Clean` with nothing
  repaired.
- **A scheduled scrub in `verify` mode** of a group with a copy held unreadable now comes to `Divergent` naming it,
  where it said `Clean`; no row covers that case.
- **A leader whose own copy is held unreadable** is not among the trusted, so it hands its lead on before the install,
  as a stalled leader does; established by reading the source, since no row has a merge's report on the leader.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` (`shoal/tests/cluster_fixture.rs`) | The leader judges the copy clean and lifts its quarantine with nothing installed: *the follower's quarantined copy was never repaired by an install*, three runs in three. The checkpoint wait after it would fail too, since the merge in retries holds every later merge of the table on the shard; established by reading, not run with the install check taken out |
| `a_copy_held_unreadable_is_installed_whatever_its_digest` (`shoal-core`, `shard/repair.rs`) | A copy held unreadable that reports the trusted digest is trusted and the group judged `Clean` |

## Related

- [Resolved #485](merge-quarantine-waited-by-its-count.md), the row's wait that found it.
- [Resolved #166](segment-compaction-corrupt-loop.md), the merge's report of a record it cannot read.
- [Resolved #160](unreadable-partition-stalls-one-copy.md), the unreadable quarantine and the repair asked for it.
- [Resolved #363](lost-archive-repaired.md), a lost archive's unreadable quarantine.
- [F44](../../features/repair.md), the repair and its judge.
