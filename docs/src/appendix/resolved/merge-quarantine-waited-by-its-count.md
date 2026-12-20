# 485. A segment merge's quarantine was waited for by the copies quarantined now, which its repair lifts again

## Symptom

`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` failed three workspace runs at six threads in
`/optane/shoal-target` (O166's on 2026-11-29, O189's on 2026-12-05 and I466's third on 2026-12-11), and passed
alone after every one, in about 2.5 s:

```text
thread 'a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired' panicked at shoal/tests/cluster_fixture.rs:25281:5:
the merge's corrupt record never quarantined its copy
```

The row corrupts a follower's archived record of one note, keeps its resident copy, holds the follower's
compactor, updates the note through the leader, and lets the merges go. It then asked a compaction of the follower
(`compact_now`: `ROTATE`, `COMPACT`, then 500 ms asleep) and looked at its `GROUPS` view, until the view counted
one copy quarantined, for 30 s.

## Cause

**The row looked at the copies quarantined now, and the quarantine it waited for was lifted within a second.** The
view's `quarantined` counts the follower's copies quarantined at the look. The merge's report quarantined the copy
`Unreadable`, and the group's leader, which repairs an unreadable copy with nobody asking, lifted it again 0.5 to
1.1 s later. Each look came 500 ms and three commands through a child's command channel after the one before, so a
loaded host could put two looks either side of the quarantine. After that every look counted none: the compactor
reports a partition once for its lifetime, so the merge's retries never quarantined the copy again.

The lift came that soon because the leader's repair installed nothing: it judged the copy clean by the digest of its
resident rows ([Resolved #496](unreadable-copy-installed-whatever-its-digest.md)). That made the window short, but a
repair that installs still lifts the quarantine about a second after it is set (0.97 to 1.19 s alone with #496's
fix), so the wait was wrong either way.

## Evidence

**Established by a reproduction; no failing workspace run's child logs.** Each look of the row now records the time
since the merges went, the copies quarantined now, the copies ever quarantined (`integrity.quarantined`), the records
that failed their checksum and the snapshots installed, and a failure prints them all.

- **Alone**, three runs with the repair, compactor and groups logs at INFO: the follower's copy was quarantined for
  806, 598 and 821 ms. Each time the leader logged *judged a group's copies … outcome=Clean { unreported: [] }* and
  the follower *lifted the quarantine*, with no snapshot sent.
- **Under load**, 30 rounds of the row beside the fixture's seven heaviest rows at six threads, each round's binary
  the same, europa's tmdb node stopped (`shoal-spike-scan/results/i485/loop.sh`): 30 of 30 passed, the quarantine
  held for 510 to 1,061 ms. The row runs before the heavy rows reach their load, so the loop gave the window's range
  and no failure.
- **The looks widened**: a scratch build of the row with 1.5 s asleep before each `GROUPS`, its looks about 2 s apart,
  failed three runs of three with the workspace's message. Every look counted one copy ever quarantined, none now
  and nothing installed, while the merge's retries kept failing their checksums:

```text
thread 'a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired' (3734548) panicked at shoal/tests/cluster_fixture.rs:26283:5:
the merge's corrupt record never quarantined its copy: [
    Object {
        "checksum_failures": Number(4),
        "ever_quarantined": Number(1),
        "installed": Number(0),
        "ms": Number(2007),
        "quarantined": Number(0),
    },
    Object {
        "checksum_failures": Number(5),
        "ever_quarantined": Number(1),
        "installed": Number(0),
        "ms": Number(4014),
        "quarantined": Number(0),
    },
    …
```

The same widened build with the wait below passed it in every run, and then failed at the install the row now asks
for, which found item 496. The records are in `../shoal-benchmarks/shoal-spike-scan/results/i485/` (`before/`,
`widened/`).

## The fix

**The row waits on counts that only rise.** Only the row changed for this item; the engine's change is
[#496](unreadable-copy-installed-whatever-its-digest.md)'s.

- **Before the merges go**, it reads the follower's copies ever quarantined and snapshots installed.
- **The quarantine** is waited for by `integrity.quarantined` passing what it read, still compacting between looks,
  for 30 s as before. A quarantine set and lifted between two looks is counted.
- **The repair** is waited for by the member's committed quarantine clearing, then by the view's copies quarantined
  now at 0 *and* an install past what it read. Only an unreadable copy is repaired with nobody asking, so the install
  says the quarantine counted was the merge's own report, not an archive pass's checksum failure.
- **The merges after**: the follower's checkpoint of the note group passes every write after the update
  (`wait_checkpoint_past`, durable), in place of a checkpoint other than 0 (#496).
- **Every look goes into a failure's message** (`quarantine_look`), so a failure says which wait it was and what the
  follower held at each look.

The three workspace runs after (2026-12-20, `/optane/shoal-target`, six threads, europa's tmdb node stopped) passed
the row each time ([Tests That Fail Under Load](../flaky-tests.md#runs), I485a to I485c).

## Alternatives rejected

- **Looking more often.** Each look is three commands through a loaded child's channel, so on a loaded host two
  looks can still be a second apart, and the race is only narrowed.
- **Waiting on the member's committed quarantine** (`wait_member_quarantined(true)`), as item 160's row does. The
  map holds it for as long as the shard does, so it races the same way.
- **Holding the repair until the quarantine is seen** (`cluster.repair.unreadable: false`). The row would no longer
  test the repair with nobody asking, which is what it is for.
- **A longer deadline.** The merge met the record within a second each time; the looks missed it.

## Invariants to uphold

- **A fixture row waits for a quarantine that a repair lifts with nobody asking by a count that only rises**
  (`integrity.quarantined`), never by the copies quarantined now.
- **`IntegrityStats::quarantined` counts every quarantine set since the node started and never goes down**, and
  `snapshots.installed` every install.

## Still open

- **Item 160's row**, `an_unreadable_partition_stalls_one_copy_and_repairs_it`, waits for the committed member
  quarantine 200 ms apart. A stalled copy's repair restarts its group, which holds the quarantine for longer, and the
  row has never failed; it is left as it is.
- The fixture's other rows that look at the copies quarantined now wait for a `Checksum` or `Divergent`
  quarantine, which only an operator lifts, so nothing races them.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` (`shoal/tests/cluster_fixture.rs`) | Waiting on the copies quarantined now, a look every 2 s missed the quarantine three runs in three, and the workspace's load made the row miss it in three runs |

## Related

- [Resolved #496](unreadable-copy-installed-whatever-its-digest.md), why the quarantine was lifted with nothing
  installed.
- [Resolved #166](segment-compaction-corrupt-loop.md), the merge's report the row was written for.
- [Resolved #160](unreadable-partition-stalls-one-copy.md), the unreadable quarantine and its repair.
- [Tests That Fail Under Load](../flaky-tests.md), the row's failures.
