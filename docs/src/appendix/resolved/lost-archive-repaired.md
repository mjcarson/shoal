# 363. A copy that lost an archive was never repaired

## Symptom

A cluster copy whose archive file was gone kept answering every read of the records in it
`ArchiveMissing`, and nothing asked for it to be repaired from the copies that held them. A file holds
records of many partitions of every group a shard hosts, so one lost file left every one of those
groups' copies on the node short. The copy went on serving its other tablets, and every read of a lost
record through the node was refused, while its peers held the record. An archive pass met the file,
counted it (`IntegrityStats::archives_missing`) and warned of it once
([Resolved #361](lost-archive-skipped.md)), and quarantined nothing either.

A partition still resident when its archive went was served from memory as if nothing were wrong,
until it was evicted. From then its reads were refused like the rest.

## Cause

Two gaps, the second found while reading the first.

**Nothing quarantined the copy.** A read that met a record failing its checksum quarantined the copy
it belonged to, and an `Unreadable` quarantine has the group's leader repair it from a peer with no
operator ([F44](../../features/repair.md), [Resolved #160](unreadable-partition-stalls-one-copy.md)).
A read that met `ArchiveMissing` ([Resolved #57](missing-archive.md)) answered its client by name and
stopped there: `ServerMsg::PartitionLoadFailed` (`shoal-core/src/server/shard.rs`) quarantined only on
`CorruptArchive`. An archive pass, a merge and a snapshot cut that met the lost file each warned, failed
or retried, and told the shard nothing.

**A scrub could not see the loss either.** So quarantining alone would have repaired nothing. A repair
scrubs every member and installs onto the copies its judge finds wrong (`judge`,
`shard/repair.rs`). A scrub's canonical cut (`archived_cut_once`,
`shoal-core/src/server/tables/storage/fs.rs`) opened a handle on every archive its non-resident
partitions were in, and failed whole on one whose file was gone. It tried three more times, for the
race with a pass that removed an archive under it, and then failed. The copy's report was an error,
which the judge leaves out as unreported. With the other two copies agreeing, the repair ended `Clean`,
installed nothing, and lifted no quarantine but those of the agreeing copies. And the cut never looked
for a resident partition's archive at all, so a lost archive whose partitions were all resident
digested `Verified` from memory. Its quarantine would then have been lifted as that of a copy that
holds the trusted digest.

## Evidence

**Established by reproducing it.** Three tests were written first and run against the tree before the
fix. They need two pieces of fixture support built with them: `ArchiveFault::Lose`, the fault a
start that found the file gone leaves, and the fixture's `.archive_pass_interval`.

**The cut.** `a_cut_of_a_lost_archive_counts_its_records_as_failures` writes two partitions into one
archive and loses it, and takes a scrub's cut with one of them resident. The cut's body had been
moved onto the map as `cut_archived`, a move with no change of behaviour, so a test could take it
without a whole table. On the tree before the fix:

```text
a cut of a copy that lost an archive failed whole: Shoal(ArchiveMissing { archive: b0e57aac-fbe1-4669-b118-a0a15c9f5ffd,
path: ".../target/shoal-test-tmp/.tmpkljq3Z/TestRecord/archives/b0e57aac-fbe1-4669-b118-a0a15c9f5ffd" })
```

**A follower.** `a_follower_that_lost_an_archive_is_repaired_from_its_peers` loses the archive one of a
follower's records is in and evicts the key's tablet. On the tree before the fix, the first read of
the key through the follower was refused `ArchiveMissing`, which the row's first version asserted,
and that held. Then nothing was quarantined:

```text
Error: NotReady("node 1's committed quarantines never became true: {... \"health\":\"up\", ...
\"quarantined\":[], ... \"state_name\":\"up\", ...}")
```

**A leader.** `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` loses the archive with
every partition resident. Then it writes, rotates and compacts until a pass meets the file, for up to
a minute. On the tree before the fix:

```text
no archive pass quarantined the leader that lost an archive within 60 s
```

The same run with its children's logs shows that a pass did meet the file, 0.8 s after the fault.
It warned once, as Resolved #361 has it, and nothing was quarantined for the minute after:

```text
07:29:58.481399Z WARN msg="lost an archive, as the fixture asked" table=Note partition="e4eb6d75d8adaecd" archive=29ae9415-...
07:29:59.261064Z WARN msg="an archive the map names is not on disk: its records are read as missing, and archive passes go on
                  without it" table="Note" archive=29ae9415-...
```

**On the fix.** The follower's row passes in about 5 s and the leader's in 15 to 36 s. Their
children's logs show each step:

- The follower's copy is quarantined `Unreadable` 13 ms after the fault, by the test's own read, with
  no compactor report.
- The leader's pass meets the file 0.8 s after the fault and reports 58 tablets. The node's three
  groups are quarantined within 32 ms.
- Each scrub's cut holds the archive as lost, with 13 to 25 resident partitions counted. The group
  the node led hands its lead on (*this leader's copy is not trusted; transferring the lead*), and
  every group is `Repaired` by an install.
- The node then starts again and reads every note from its archives.

Writing the follower's row turned up one more change. Its first read is now refused `Quarantined
(unreadable)` rather than `ArchiveMissing`: the read's own failure quarantines the copy before the
queries parked on it are released, and they are answered by the quarantine's gate. That is a code a
client takes to another replica, where `ArchiveMissing` was final. The row asserts it.

## The fix

**Every path that meets a lost archive on a cluster copy quarantines it `Unreadable`.** A missing file
is something the copy found out about itself, as a stall is (Resolved #160). So its group's leader
repairs it without an operator (`repair_stalled_copies`), and a leader whose own copy is not trusted
hands its lead to a verified member first.

- **A read**: `PartitionLoadFailed` whose error's code is `ArchiveMissing` quarantines the partition's
  copy `Unreadable` (`quarantine_partition`), beside the `CorruptArchive` arm's `Checksum`. The
  quarantine is set before the queries parked on the partition are released, so they are answered
  `Quarantined`, which a client takes to another replica. On a standalone node `quarantine_partition`
  does nothing, and the read is answered `ArchiveMissing` as before.
- **The compactor** tells the shard with a new message, `ServerMsg::LostRecords { table, partitions }`,
  which quarantines each partition's copy `Unreadable`. `report_lost` sends one partition a tablet,
  each tablet once while the compactor runs (`reported_lost`) and again once an install covering it
  has landed. It is sent from:
  - **an archive pass** that finds a chosen archive's file gone at its open. The archive joins the
    pass's one `gather`, so the same walk of the index that finds the chosen archives' live records
    finds the lost one's, and every tablet they are in is reported. Each lost archive is gathered and
    reported once a compactor run (`lost_gathered`);
  - the pass's chain and record arms, which meet a lost archive with the key in hand;
  - **a segment merge** whose reads meet it (`load_partitions_for_intents`). Every read of the
    merge is drained, so one try reports every partition it lost before it fails and is tried again
    (`MergeReadFailure`). The job waits for the install, as
    [Resolved #166](segment-compaction-corrupt-loop.md)'s does;
  - **a snapshot or backup cut** whose run's archive is gone (its run's keys), or whose chain's is (its
    key). A source that lost an archive is quarantined and hands its lead on.

**A scrub's digest counts a lost archive's records as failures**, so the copy's report is `Invalid`
and the judge makes it a target.

- The cut's body moved from `FileSystem` onto its map, as `cut_archived` and `cut_archived_once`
  (`fs.rs`), so a unit test takes it without a whole table. `cut_archived_once` takes a `last` flag,
  which `cut_archived` sets on its final try. Its three tries before it stay for the race with a pass
  that removed an archive, and a try that fails now lets go of the handles it took.
- It opens a handle for the archives of every scanned chain, resident ones included. On the last try
  an archive that answers `ArchiveMissing` while the map's counters still hold live records in it
  (`ArchiveMap::counts_live`) is kept as lost (`ArchivedCut::lost`), with a count of the resident
  chains that name it, rather than failing the cut. One the counters no longer name was removed by a
  pass that repointed its records first, which is the race, and the cut still fails on it.
- `read_cut_chain` answers `ArchiveMissing` for a record in a lost archive, where it answered a
  generic error for a missing handle.
- `PendingDigest::finish` counts every record it cannot read for its archive's loss, and every
  resident chain the lost archives held, in `checksum_failures`, with an ERROR log. The report's shape
  is the same; its count is now of records that could not be read verified.
- `order_entries`, an order index made again from its archives, still fails on the error, as it did.

**The fixture.** `ArchiveFault::Lose` rotates the active archive if the record is in it, takes the
archive out of the map's set and cache (`remove_archive`) and unlinks it. The verb is `LOSE <table>
<key-hex> [kept]`, which evicts the key's tablet unless `kept` is named. `.archive_pass_interval(d)`
sets `storage.default.filesystem.throughput_sensitive.archive_pass_interval` on every node.

## Alternatives rejected

- **Quarantine it for its checksum**, through `report_corrupt` as a record that failed one is.
  [Resolved #361](lost-archive-skipped.md) rejected that, and its reasons still hold: `Checksum` waits
  for an operator, and the message would name a checksum that nothing failed. `Unreadable` says what
  happened, and a copy that knows it lost records needs no judgement to be a target, only a source.
- **Quarantine without changing the digest.** The repair would scrub, find the lost copy unreported or
  `Verified`, end `Clean` and leave it as it was, or lift its quarantine. Every new quarantine would
  fail the same way at every try.
- **Count only the records the scrub reads from the lost archive**, leaving out resident ones. A copy
  whose lost partitions are all resident would digest `Verified` until they were evicted, and the
  first eviction would make it short with its quarantine already lifted.
- **Fail the cut at once, without its three earlier tries.** A pass that removed an archive between
  the scan and the open makes the same error, and is the same state cut again: a race taken for a loss
  would install onto a whole copy.
- **Hold any archive still missing on the last try as lost**, the counters unread. Passes can run one
  after another while a cut reads the index, so four tries in a row can each meet an archive a pass
  just removed. Taken for a loss, that would have a whole copy installed onto. The counters tell the
  two apart at no cost: a pass's removal has repointed the records first.
- **Report every partition of the lost archive, or report again at every pass.** A file holds
  thousands of partitions and the quarantine is a group's, so one partition a tablet says all of it.
  A report at every pass would quarantine again a copy an operator released on purpose.
- **Rebuild the lost archive's records from the log.** A copy's log keeps only what is past its
  checkpoint, and an archive holds what was merged before it. Only a peer holds the rest.
- **Drop the lost archive's entries from the map.** Rejected by Resolved #361 for good: the records
  would read as never written.

## Invariants to uphold

- **`ArchiveMissing` on a cluster copy means the copy is short until a repair installs onto it.**
  Every path that meets it either quarantines the copy `Unreadable` or is one whose caller does. A new
  reader of archives that handles `ArchiveMissing` itself has to say so to the shard too.
- **A scrub never reports `Verified` for a copy whose cut names a lost archive**, resident or not. The
  judge decides by integrity before digests, so a copy short of records has to say it is.
- **The cut takes a missing archive for a loss only on its last try, and only while the map's counters
  still hold live records in it.** Every try before it may be the race with a pass, and a pass
  repoints an archive's records, moving its bytes off the counters, before it removes the file. A race
  taken for a loss installs onto a whole copy for nothing, so nothing that removes an archive may
  leave its bytes counted.
- **A lost archive is reported once a compactor run, by tablet**, and a tablet again only once an
  install covering it has landed: never at every pass, which would fight an operator's release.
- **The quarantine is the shard's, from the partition's tablet**: `quarantine_partition` maps it to its
  group, and does nothing on a standalone node, which has no peer to repair from.

## Still open

- **A walk or a scan's page that meets a lost archive quarantines nothing.** It is refused by name,
  and the copy is quarantined by the next read, pass, merge or cut that meets it, or by a scrub. Not
  filed as a defect: a walk reads what the map names, the same records a read does, and the pass that
  runs behind every merge finds the archive within an interval.
- **A standalone node has no copy to repair from**, and keeps naming the loss
  ([Resolved #361](lost-archive-skipped.md)).
- **Two copies of three that lost the same records** leave no trusted majority, and their repair is
  `Unresolved` for an operator, as any quarantine without one is.
- ~~**Several groups quarantined at once on one leader are repaired 30 s apart**:
  item 469, found by the leader's row. `repair_stalled_copies` proposes each due group's repair at one map version,
  so every proposal after the first is refused stale and waits out its retry. One lost file quarantines
  every group its shard hosts, so this fix makes it matter.~~ Resolved by
  [Resolved #469](stalled-copies-asked-in-turn.md): a shard asks for one group's repair at a time and reads each
  answer, and an ask refused stale is asked again once its map has moved past it.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_follower_that_lost_an_archive_is_repaired_from_its_peers` | `shoal/tests/cluster_fixture.rs` | A read that meets `ArchiveMissing` stops quarantining the copy, or a scrub of it stops reporting it `Invalid`: the follower is never quarantined, or its quarantine is never lifted by an install |
| `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` | `shoal/tests/cluster_fixture.rs` | An archive pass stops reporting a lost archive's tablets, the digest stops counting a resident partition of a lost archive, or a leader's lost copy is no longer handed on and installed onto: the old leader is never quarantined, or reads a lost note after its restart |
| `a_cut_of_a_lost_archive_counts_its_records_as_failures` | `shoal-core/src/server/tables/storage/fs/tests.rs` | The cut fails whole again on a lost archive, or its digest counts the lost archive's resident or archived records as anything but failures |
| `a_cut_never_takes_an_archive_a_pass_removed_for_a_loss` | `shoal-core/src/server/tables/storage/fs/tests.rs` | The cut's last try takes an archive the counters no longer name, a pass's race, for a loss |
| `an_unreadable_partition_stalls_one_copy_and_repairs_it` | `shoal/tests/cluster_fixture.rs` | The `Unreadable` repair this fix hands its copies to changes |
| `a_pass_skips_an_archive_whose_file_is_gone_and_deletes_the_dead_ones` | `shoal/tests/missing_archive_pass.rs` | The pass's skip of a lost archive, which now also reports it, fails the pass again |

## Related

[Resolved #361](lost-archive-skipped.md), the pass that skips a lost archive, which found this;
[Resolved #57](missing-archive.md), a read of a lost archive answered by name;
[Resolved #160](unreadable-partition-stalls-one-copy.md), the `Unreadable` quarantine and its repair
with no operator; [Resolved #165](corrupt-record-compaction-loop.md) and
[#166](segment-compaction-corrupt-loop.md), a corrupt record's quarantine from the compactor;
[F44](../../features/repair.md), the scrub, the judge and the install.
