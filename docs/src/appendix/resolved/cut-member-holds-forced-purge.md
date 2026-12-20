# 464. A cut member held its leader's forced purge, and the sealed WAL with it, for seconds

## Symptom

`retention_and_recovery_memory_are_bounded` (`shoal/tests/cluster_fixture.rs`) cuts node two's data lanes both ways
and writes 800 notes of 20 KB through node zero, with 1 MiB segments and a 4 MiB `retained_bytes`. It asks for a
sweep (`COMPACT`) every 25 writes, and asserts that the leader's WAL never holds more than three times the budget,
since every sweep past the budget forces the groups pinning the oldest segments to snapshot and purge
([F43](../../features/node-recovery.md#retention-in-bytes)).

With the fixture's storage on the Optane's XFS it failed alone about one run in two, from the workspace run of
2026-11-26 on (`flaky-tests.md` lists runs from 12.66 to 16.18 MB), and it passed on btrfs:

```text
thread 'retention_and_recovery_memory_are_bounded' (3247390) panicked at shoal/tests/cluster_fixture.rs:10705:5:
the sealed WAL on the leader reached 16178886 bytes against a 4194304 byte budget: {…,"forced":18,"forced_held":0,…}
```

A run on the Optane takes about 11.5 s, writing about 3 MB a second, and one on btrfs about 26 s.

## Cause

**openraft holds a leader's purge back while any member's log range is in flight, and a cut member's range stays in
flight through openraft's retry backoff.** A leader group's first forced purge after the cut waited for it.

- **A leader's purge waits on every member's range in flight.** `trigger_purge_log` sets the group's `purge_upto`.
  `ReplicationHandler::try_purge_log` (`../openraft/src/engine/handler/replication_handler/mod.rs`) then postpones the
  purge while any member's in-flight range reaches into it (`ProgressEntry::is_log_range_inflight`). It tries again
  only when some member's progress is reported, or when a snapshot is built or another purge triggered. A follower
  purges at once.
- **A cut member's range stays in flight until a failure of it is reported.** The engine counts the range in flight
  from when it sends the member's replication task a command. The task ~~builds its next request, reading the batch
  of entries, then sleeps openraft's backoff (`backoff_if_enabled`, `src/replication/stream_state.rs`), then sends~~
  sleeps openraft's backoff (`backoff_if_enabled`, `src/replication/stream_state.rs`) and then sends, since
  [O221](../optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry) (2026-12-20) an append with no entries while the backoff holds. The
  backoff is the groups' `Config::backoff`, `"200ms"`, which doubles to a 1 s cap after the member's first failure.
  So each round to a cut member holds its range in flight for up to a second, before the link fails the send.
- **A third of the failures were never reported.** After a failed stream the task takes its next event: a command, or a
  move of the commit index, at random (`drain_events`, `src/replication/mod.rs`). Under writes the commit index
  moves all the time. A commit sync carries no in-flight id, and its failure is reported to no one
  (`send_progress_error`). Meanwhile the command the engine had sent waited behind it, its range in flight through
  the commit sync's backoff and failure as well.
- **One forced purge holds back every later one.** A segment is deleted only once every group with frames in it is
  durably purged past it (`sweep_segments`, `shoal-core/src/server/shard/groups.rs`). So the slowest group's purge
  sets when the oldest segment goes.
- **The cost is the write rate times the wait.** Once a leader group's purge passes the cut member's matching point,
  openraft sends the member a snapshot rather than logs (`ProgressEntry::next_send`). A snapshot is never counted in
  flight, and every later purge of that group lands at once. So the wait is one per leader group per cut: about 3 s
  at most here. At the Optane's 3 MB a second that is about 10 MB past the 4 MiB budget. At btrfs's rate it fit
  inside the row's bound.

F43's page said nothing pins the leader's log for a follower. For the first purge after a cut, that was false.

## Evidence

**Established by reproducing it, then reading a failing run's child logs.** The row was run alone on the Optane at
`e5596ff1`, with the WAL's bytes and segment count kept after every sweep (`SHOAL_CHILD_LOG_LEVEL=info`). It failed
its first run, peaking at 14,176,800 bytes with 15 purges forced, in 11.75 s. Times are from the first write:

```text
4.1s key 24125: 529650 bytes in 1
5.2s key 24300: 4067372 bytes in 4        (the budget passed; the first forces at about 5.2 s)
…
8.5s key 24800: 14176800 bytes in 14      (nothing deleted for 3.3 s)
8.6s key 24825: 5216664 bytes in 5
```

Node zero led two of the shard's three groups (`965da…` and `5db85…`) and followed the third (`30f67…`). The leader's
log, at the first force:

```text
39.956298 FORCE group=965da11cf62c56e8 generation=1 checkpoint=54 purged=0 through=22 held_bytes=4208788
39.956326 FORCE group=5db85ff6ca32cc15 generation=1 checkpoint=52 purged=0 through=17 held_bytes=4208788
39.956337 FORCE group=30f676292b3acef9 generation=1 checkpoint=64 purged=0 through=27 held_bytes=4208788
39.957248 purge log, last_purged: None, purge_upto: …477f7ffa…/0.27             (the follower's: at once)
40.991784 update progress error: Unreachable … went down before the request was written
40.991794 purge log, last_purged: None, purge_upto: …ad9c5959…/0.54             (965da…, 1.0 s later)
41.960929 purge log, last_purged: …/0.54, purge_upto: …/0.108                   (965da… again: at once)
43.220452 update progress error: Unreachable …
43.220463 purge log, last_purged: None, purge_upto: …ad9c5959…/0.139            (5db85…, 3.3 s later)
```

- `5db85…` was forced three more times while it waited, its `purged` still 0.
- The leader logged 42 failed sessions to node two (`ReplicationCore recv RPCError`), and 28 of them reached the
  engine (`update progress error`). They came about a second apart, the backoff's cap.
- The segments went at the sweep after `5db85…`'s purge, the trajectory's drop at 8.6 s.

Two tests were written first and failed against the unfixed code:

- **The fork's `a_pending_command_goes_before_a_commit`** (`../openraft/src/replication/event_watcher.rs`), with
  the task's pick factored out and still taken at random: *round 5: the commit … was taken before a pending
  command*.
- **`a_failing_members_appends_are_tried_every_heartbeat_while_forced`** (`shoal-core`, `replication::network`), on
  a tree with no backoff of shoal's own: *the replication network's own backoff, not openraft's*.

## The fix

Two changes, one in the openraft fork and one in shoal's replication network.

- **A pending command goes before a commit sync** (`../openraft` at `dbb48d2`, `EventWatcher::next_event`). The
  fork's 552 library tests pass with it. The task takes a
  command and a move of the commit index with `select_biased!`, the command first. So when a command waits behind
  a failure, its own failure is the next one reported. A commit sync's failure is still reported to no one.
- **A failing member's appends try again every heartbeat interval while a forced purge of their group is in
  flight** (`GroupPeer::backoff`, `shoal-core/src/server/replication/network.rs`). The interval is a tenth of the
  failover base, never under 10 ms: 100 ms at the default base.
  - Otherwise they keep openraft's own pace, 200 ms doubling to a second. The heartbeat's pace is read at each retry
    from the sweep's set of groups whose forced purge is in flight (`SnapshotHolds::forcing`), which a force joins
    and leaves a second after its purge was asked.
  - The member's link already redials at its floor for the heartbeats, so these retries add no dial.
  - **Snapshots keep openraft's backoff** (`new_snapshot_client`). A transfer's retry asks the shard loop for a cut
    and the receiver to begin, and a busy receiver (item 257) is asked again only once the backoff has passed.

With both, a forced purge waits at most for the backoff a cut member's task had already begun to sleep, up to a
second, and one retry at the heartbeat's pace after it.

The row also keeps the WAL's trajectory after each sweep in its failure message, and prints its peak.

**Measured on europa**, the row alone on the Optane's XFS with tmdb's node stopped, eight runs:

| Side | Passed | Peak sealed WAL | Run |
| --- | --- | --- | --- |
| Before (`e5596ff1`) | 0 of 1 (2 of 3 and 2 of 4 failed before) | 14,176,800 bytes | 11.75 s |
| The fix | 8 of 8 | 6,308,760 to 7,360,166 bytes | 13.2 to 14.3 s |

With the fix each run forced 15 purges, and its writes and sweeps took 10.8 to 11.2 s of the run. In the
repository's `target/` on btrfs it passed twice of two, peaking at 4,573,054 and 4,573,108 bytes in 26.1 and 25.8 s,
with 36 purges forced in each.

## Alternatives rejected

- **Every retry of a failing member's appends at the heartbeat's pace.** Eight runs of eight passed on the Optane,
  peaking at 6,430,398 to 7,360,166 bytes, no lower than the fix's, though its worst case is shorter: a pin of a
  heartbeat or two rather than up to the second a cut member's task had begun to sleep. ~~But openraft reads a retry's batch of
  entries, up to `append_batch_bytes` (8 MiB), before it sleeps. A cut member is fed from the log until the leader
  purges past it, which at the default `retained_entries` of 100,000 can be a long time. So a dead member's retries
  would have read ten times what they read at openraft's pace: up to 80 MB a second a group, against 8. The cost of
  the read is filed as [O221](../optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry).~~
  [O221](../optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry) (2026-12-20) took that read away: a retry
  while the backoff holds sends an append with no entries and reads nothing. It stays rejected, as decided with the
  user, for the failure each retry reports to its group's engine, ten times as often, and a peak no lower.
- **The fork's patch alone.** With openraft's backoff a pin is still up to two of its 1 s waits, about 6 MB at the
  Optane's rate on top of the budget and a force's second of writes. That is past the row's bound.
- **A shorter backoff alone.** Commit syncs taken at random leave a pin of a random number of rounds.
- **Purging what is in flight.** A replication task that reads entries a purge took gets a storage error, which
  stops the group's `Raft`.
- **An append refused at once while the member's link is down.** The time is spent in openraft's backoff, before the
  append reaches shoal's network. And a link dials only for what is queued on it.
- **The row's writes paced to fit.** That would have left the pin in place, and F43's claim false.

## Invariants to uphold

- **A replication task takes a pending command before a commit sync** (the fork's `EventWatcher::next_event`).
  Shoal's purges depend on the failure of a command's range reaching the engine.
- **A forced purge stays in `SnapshotHolds::forcing` until a second after its purge was asked.** That is the window
  in which its group's failing members retry at the heartbeat's pace.
- **Snapshots are sent through a client of their own** (`new_snapshot_client`), which keeps openraft's backoff.
- **The backoff is judged at each retry.** A force that begins during a wait shortens the next wait, not that one.

## Still open

- **The bound still depends on the write rate.** A shard's sealed WAL may reach the budget plus what is written in a
  force's second in flight, plus the backoff a cut member had begun. A shard writing faster than this row, or a
  smaller budget, could pass three times the budget. Q9's *no time budget* is the same gap.
- **A commit sync's failure is still reported to no one.** A command that arrives during a commit sync waits out
  that one sync's backoff before it is taken.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `retention_and_recovery_memory_are_bounded` (`shoal/tests/cluster_fixture.rs`) | On the Optane the leader's sealed WAL passes three times its budget in about one run in two, 14 to 16 MB |
| `a_failing_members_appends_are_tried_every_heartbeat_while_forced` (`shoal-core`, `replication::network`) | Without shoal's backoff the network has none of its own. Retrying at the heartbeat's pace always, or never, fails its forced or unforced arm. Pacing snapshots like appends fails its last check |
| `a_pending_command_goes_before_a_commit` (`../openraft`, `replication::event_watcher`) | Taken at random, a commit goes before a pending command within a few of its 64 rounds |

## Related

- [F43](../../features/node-recovery.md#retention-in-bytes), the retention budget this bounds.
- [Resolved #185](snapshot-outrun-by-purge.md), whose holds rely on the same in-flight rule from the other side.
- [Resolved #192](forced-build-deferred.md), the force's one second in flight.
- [O221](../optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry), ~~the read
  each retry makes~~ applied 2026-12-20: a retry while the backoff holds sends the member's matching point alone and
  reads nothing.
