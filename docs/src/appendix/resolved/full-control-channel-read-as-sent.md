# 489. A shard read a full control channel's refusal as a request sent

## Symptom

A shard's requests to its node's control thread go on one `kanal::bounded(64)` (`control/plane.rs`, `requests_tx`),
shared by every shard and every admin call a client sends. On a full channel each one was lost in silence, and each
site went on as though it had been taken:

| Request | What a full channel did |
| --- | --- |
| A tick's replication report (`groups.rs`, `report_step`) | Held as the last one sent, so it was **not sent again until something in it moved**: on an idle shard that can be never, and the control thread's view of the shard's groups, which readiness, the `Replication` admin read and the planner's capacity read fold, stayed a report behind |
| A scheduled scrub's proposal (`repair.rs`, `schedule_scrubs`) | Taken as asked; the task waiting on its answer read the dropped reply as nothing to say, so **the scrub was skipped for its whole `scrub_interval`, unsaid** |
| A stalled copy's repair (`repair.rs`, `repair_stalled_copies`) | Taken as asked; its waiter logged it "dropped unanswered", and the group waited out `STALL_REPAIR_RETRY` (30 s) |
| A client's admin call (`shard.rs`, `handle_admin`) | Taken as asked; its waiter's receive ended at once on the dropped reply, and the call was **answered `Timeout`, "the control thread did not answer within the deadline"**, though no deadline had passed |
| A driver's progress (repair, backup, move and restore `commit`, an archive's `commit_archive`) | Taken as asked; the dropped reply read "the control thread dropped the proposal", and the loop asked again after its 500 ms pause: the right behaviour under the wrong name |
| An object move's slots and proposals (`objects/moves.rs`) | Taken as asked, then refused "the control thread dropped the request" (or "proposal") |

No run is known to have filled the channel.

## Cause

**kanal 0.1.1's `Sender::try_send` answers a full bounded channel `Ok(false)`, not an error, and drops the message**
(`kanal-0.1.1/src/lib.rs`, `try_send`): only a closed channel is an `Err`. Every site above judged its send as `Ok`
against `Err` (`.is_ok()`, `.is_err()` or `.map_err(..)?`), so a refusal for being full read as a request taken.
The reply channel the request carried was dropped with it, which is why every waiter heard a dropped reply.

The channel fills only while the control thread's `pool_relay` task, which drains it into the thread's own unbounded
event channel, does not run: the control thread is one executor, shared by RaftCore, the control links and the loop, so
a burst of reports, proposals and admin calls from every shard can outpace it while it is busy.

## Evidence

**Established by reading kanal's source** (2026-12-12, found planning
[O199](../optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)), **then reproduced
by tests**, written first against a refactor that kept the old judgment (`offer` mapping `Ok(_)` to taken,
`send_report` judging `.is_ok()`) and run on it (`reef test -p shoal-core --lib`, 2026-12-21):

```text
test server::control::plane::offer_tests::kanal_drops_a_send_to_a_full_channel ... ok
test server::control::plane::offer_tests::a_proposal_the_full_control_channel_refused_is_answered_busy ... FAILED
test server::shard::groups::tests::a_report_the_full_control_channel_refused_is_sent_on_the_next_round ... FAILED
test server::control::plane::offer_tests::every_control_request_is_offered ... FAILED

---- ...a_proposal_the_full_control_channel_refused_is_answered_busy stdout ----
panicked at shoal-core/src/server/control/plane.rs:6743:54:
a full channel takes no proposal: Receiver { .. }

---- ...a_report_the_full_control_channel_refused_is_sent_on_the_next_round stdout ----
panicked at shoal-core/src/server/shard/groups.rs:6759:9:
assertion `left == right` failed
  left: Sent
 right: NotTaken(Busy)

---- ...every_control_request_is_offered stdout ----
a control request sent by a bare try_send rather than control::offer: [
    ".../shard/migrate.rs:209", ".../shard/objects/moves.rs:534", ".../shard/objects/moves.rs:554",
    ".../shard/backup.rs:131", ".../shard/restore.rs:200", ".../shard/restore.rs:1434",
    ".../shard/repair.rs:844", ".../shard/repair.rs:1586", ".../shard/repair.rs:1726",
    ".../shard/groups.rs:306", ".../shard/groups.rs:6757", ".../shard.rs:4267",
]
test result: FAILED. 1 passed; 3 failed; 0 ignored; 0 measured; 948 filtered out; finished in 0.07s
```

`kanal_drops_a_send_to_a_full_channel` passing is the library's fact run rather than read: a second send to a full
channel of one is `Ok(false)`, and only the first is there to receive. (`groups.rs:6757` is the report test's own
fill of the channel, since written through `offer`.) Not reproduced on a running node.

## The fix

**One judgment, `control::offer`** (`control/plane.rs`): a request is taken on `Ok(true)` alone, and refused
`NotTaken::Busy` on `Ok(false)` (the channel was full; asking again later may be taken) or `NotTaken::Gone` on an
`Err` (the control thread is gone). `offer_proposal` makes a proposal's reply channel, offers it, and hands back the
receiver its answer comes on. `CONTROL_BUSY_RETRY` (1 s) is how long a background ask waits after a busy refusal.
Every site goes through them:

- **The report** (`groups.rs`, `send_report`): held against the last report the control thread took, and only one it
  took becomes that, so a report a full channel refused is found moved and sent again by the next round. A refusal is
  logged at DEBUG.
- **A driver's progress** (repair, backup, move, restore, an archive's): a busy refusal is asked again after the loop's
  500 ms pause, within its deadline, and named "the control thread is busy" if the deadline passes; a control thread
  gone ends the commit as before, under each loop's prefix (`RETRIABLE`, `UNCOMMITTED`).
- **A scheduled scrub**: a busy refusal is said (WARN) and the group asked again after `CONTROL_BUSY_RETRY`, not a whole
  interval later.
- **A stalled copy's repair**: the same, after `CONTROL_BUSY_RETRY` rather than `STALL_REPAIR_RETRY`.
- **A client's admin call**: answered at once by `control_not_taken` (`shard.rs`), `ErrorCode::Shedding` ("the
  control thread is busy: its request channel is full") for busy, a definite refusal the client's retry takes, and
  `Unavailable` for gone, as before.
- **An object move's slots and proposals**: refused by `NotTaken`'s words, so a busy one says so.

**Every other judged `try_send` was read and is on an unbounded channel**: the shard mesh (`comms.rs`), a client's
replies (`shard.rs`'s acceptor, `peer/listener.rs`), the compactor sinks (`fs.rs`, whose `send_job` already judged
`Ok(true)`), and replicate replies (`peer/listener.rs`); or on a fresh `bounded(1)` that takes its one answer. The
blocking `send`s to the control thread (`ControlHandle::ask` and `admin`, `AdminSender`, a dying shard's
`ShardHealth`) wait for room and lose nothing.

## Alternatives rejected

- **A larger channel**: any bound fills; it moves the threshold, not the judgment.
- **An unbounded channel**: a control thread that is behind would queue reports that are stale by the time it reads
  them (it folds only each shard's newest), and the bound is what tells a shard the control thread is behind.
- **An awaited send**: a shard's loop never awaits a core, and a driver awaiting room would wait on a stalled control
  thread with no deadline; the loops' pause keeps theirs.
- **Asking again at once**: a busy control thread is behind on every shard's asks, and an immediate retry only adds to
  them.

## Invariants to uphold

- **Every request a shard sends the control thread goes through `control::offer`** (or `offer_proposal`), never a
  bare `try_send`; `every_control_request_is_offered` scans the engine for the bare form.
- **Any bounded kanal `try_send` is judged by `Ok(true)`**; `Ok(false)` is a message dropped.
- **Only a report the control thread took is `last_report`.**
- **A busy refusal is asked again after a pause**, the loop's 500 ms or `CONTROL_BUSY_RETRY`, never at once.
- **A busy admin call is answered `Shedding`**: the call was dropped untaken, so nothing of it ran.

## Still open

- ~~**An object executor's full mailbox drops a map install** in silence (`ObjectStore::install_map`'s `let _ =
  try_send` on its `kanal::bounded(4096)`), found reading the unjudged sends for this fix~~: fixed by
  [Resolved #502](map-kept-past-a-full-mailbox.md), the newest map kept where the lanes read it and the message only a
  wake. Its `ShrinkCache` is the same shape and harmless, since the limit it acts on is an atomic set beside it, and is
  judged explicitly since.
- **No figure counts busy refusals**: a report not taken is logged at DEBUG, a scrub or a stalled copy's ask at WARN.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_report_the_full_control_channel_refused_is_sent_on_the_next_round` (`shard/groups.rs`) | A report a full channel dropped is held as the last one sent (`Sent` where `NotTaken(Busy)`), so the next round's same report sends nothing |
| `a_proposal_the_full_control_channel_refused_is_answered_busy` (`control/plane.rs`) | A proposal a full channel dropped is taken as asked, and a receiver whose reply was dropped is handed back |
| `every_control_request_is_offered` (`control/plane.rs`) | Lists every bare `try_send` of a control request |
| `a_busy_control_thread_answers_an_admin_call_shedding` (`shard.rs`) | Does not build; it holds a busy call to `Shedding` and a gone one to `Unavailable` |
| `kanal_drops_a_send_to_a_full_channel` (`control/plane.rs`) | Not the fix's: it fails if a kanal upgrade makes a full channel an error, which would want the judgment read again |

## Related

- [O199](../optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop), which found it
  planning the report's send.
- [Resolved #152](kanal-receive-races.md), kanal's other trap: a raced receive loses its value.
- [Resolved #322](archive-refusals-retried.md), a backup's refusals for now, which a control thread gone still is.
- [Resolved #469](stalled-copies-asked-in-turn.md), how a stalled copy's repair is asked.
- [F44](../../features/repair.md), the drivers' proposals.
- [Resolved #502](map-kept-past-a-full-mailbox.md), what it left: an object executor's map install, since kept past a
  full mailbox.
