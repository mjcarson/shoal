# F192. What a cluster is running, listed and stopped

A client can ask a cluster what it is running for its clients, and stop one of those operations. The scans, listings, ordered scans
and aggregates every member is reading pages of are listed, and the reads split over several shards that are still owed an answer,
each with whose it is and how far it has got. The client of a stopped operation is told so by name. shoalctl draws the list as
[a tab](../operations/shoalctl.md#what-the-cluster-is-running) and stops the operation under the cursor.

## Context

This is shoalctl's `ctl-running-ops`, decided with the user on 2026-12-25. An operator could see from the
[figures](cluster-stats.md) that a cluster was busy, and not what with. A [client cancel](client-cancel.md) reaches only its own
connection's bundles, so a scan left running by a program nobody could find ran until that program ended.

What was there:

- **A scan's identity.** Every page a client asks for carries the scan's id, and so does its resume token
  ([F140](scan-frames.md)).
- **A page's way to stop.** A page watches whether its client still waits, and ends between reads when it does not.
- **A split read's record.** The shard that coordinates a read of several shards holds a gather for it, with the
  shares it is owed and which have come.
- **A board of cancels** every shard of a node reads before it runs a query ([F75](client-cancel.md)).
- **An admin request to one member**, over the connections a client already has.

## What it does

```rust
// what every member is running, for this client to see
let running = client.running().await?;
for seen in &running.operations {
    println!("{} of {} for {:?}", seen.op.kind.name(), seen.op.on, seen.op.principal);
}
// stop the one running longest
if let Some(longest) = running.operations.first() {
    let stop = client.stop(longest.op.id).await?;
    assert!(stop.found);
}
```

**What is listed.** A scan of any kind from its first page until its last, and for a minute after a page if no other comes. A read
split over several shards, until its answer is whole. A read or a write one shard serves is not listed: it is over in the time it takes
to ask. A scan is one operation however many members it reads, its pages, rows and bytes summed over them.

**Who sees what.** An admin sees and stops everyone's. Any other principal sees and stops its own, and another's id is answered as one that
is not there. A node that authenticates nobody shows everyone everything. A standalone node with users has no admins, so there each has
its own.

**What a stop does.** Every member is asked, since a scan's next page may go to another copy.

- A scan's pages in flight end at their next read, answered `Stopped` (34). Its id is refused for ten minutes after, so its next page is
  refused too, on any connection and from its resume token.
- A split read is answered `Stopped` at once, and so is every other read of its bundle that is still waiting. Its shares are cancelled on the
  shards and the peers that have not run them, as a client's cancel is.
- **A write is never stopped**, as a cancel never stops one.

Each stop is written to the node's log with who asked for it.

**What is missing is said.** An answer holds a thousand operations a member, and says how many more there were. A shard that does not
answer its node within two seconds is named, and so is a member that did not answer within five. A stop names the members it did not
reach, where a scan may go on.

**The wire.** `AdminKind::Running` and `AdminKind::Stop` are admin requests, answered by the member asked and never committed. A
cluster is asked either only once wire 34 is activated, and a client of one below it is refused `WireVersion` with nothing sent. A
standalone node always answers.

## Design choices

- **A code of its own, `Stopped`, and not `Cancelled`.** A client drops an error frame coded `Cancelled` as the acknowledgement of a
  cancel it sent itself. Told that way, a stopped client would have waited on to its deadline. A client built before reads the new code as
  one it does not know, and still fails with its message.
- **A wire version, for a request that is JSON.** A node ends the connection on an admin kind it cannot decode, so a member built
  before would have dropped every query on that connection.
- **The board is beside the scans, and the shards are asked for the rest.** A scan's pages are read by any shard, so what is known of it is
  in one table a node behind a lock ([`RunningBoard`](code:shoal-core/src/server/running.rs::RunningBoard)), taken twice a page. A
  split read is known to one shard already, so it is asked for and nothing is written down as a query runs.
- **A stop outlives what it stopped.** A scan waiting for its reader has nothing in flight to end, so what is kept is that its id is
  refused.
- **The client folds the members.** Each answers for itself, with no leader to ask, so a cluster with no leader can still be listed.

## Alternatives rejected

- **Listing every query.** Each would have been entered in a table and taken out again on the path every query pays for, to show what is
  gone before it can be read.
- **Listing scans alone.** A read of many partitions held by a slow peer is what an operator looks for next, and its record was there.
- **Letting only an admin stop anything.** A user could not then stop a scan of its own left by another program.
- **Cancelling by connection.** It would end every query of a program for the sake of one.

## Limitations

- **A page being read ends between reads**, not within one, so a stop waits for the read in flight.
- **A split read's shares already running run on**, as [F75](client-cancel.md#limitations)'s do, and are dropped as they arrive.
- **Another scan can be started.** A stop is of one scan, and its principal may begin the next at once. A grant is what takes that away.
- **A restarted node has forgotten its stops**, so a stopped scan's token is taken there again. So has any node after ten minutes.
- **Past 4,096 scans a node counts what it does not list**, and those cannot be stopped.
- **A scan's connection is told from another's by the node alone.** The list says whose a scan is and not where that client is.
- **On a cluster a tablet read from a second copy is counted on both**, so the tablets asked can be more than a table has.

## Invariants to uphold

- **Never answer a stop `Cancelled`.** The client it is meant for would drop it.
- **A bundle someone else stopped is written its answers, where one its client cancelled is not.** The write relay asks the board which it
  was ([`was_stopped`](code:shoal-core/src/server/cancel.rs::was_stopped)), and only of a bundle already covered, so no other answer
  pays for it.
- **A client's own cancel wins over a stop** of the same bundle, whichever came first: nobody waits for that answer.
- **The shards are asked on a task and never on the loop**, and waited for through `KeptReceiver`.
- **One function says who may see what**, for the list and the stop alike
  ([`viewer_of`](code:shoal-core/src/server/shard/running.rs::viewer_of)).
- **Neither admin kind is sent to a cluster that has not activated wire 34.**
- **Both of the board's tables are bounded**, and a scan past the bound runs unlisted: it is never refused for it.

## Performance

Not measured. A scan's page takes one lock twice, against up to 1 MiB read for it, and a stopped scan is looked up under the same lock.
A query served by one shard does nothing it did not do before. A split read keeps one more time stamp in its gather. No lab A/B was run,
since nothing was added to the path a query takes.

## Tests

| Test | Where | What fails if the feature is reverted |
| --- | --- | --- |
| `a_scan_is_stopped_from_another_ui` | `examples/tmdb_dataset/tests/shoalctl_running.rs` | A scan of one shoalctl is not listed in another's tab, or the first is not told it was stopped |
| `a_scan_is_listed_and_stopped_as_its_page_is_read` | `shoal/tests/running.rs` | A page held at its reads goes on, or another scan ends with it |
| `a_scan_between_pages_is_stopped_and_so_is_its_token` | `shoal/tests/running.rs` | A stopped scan's next page is read, or its token goes on from another connection |
| `a_split_read_is_listed_and_stopped` | `shoal/tests/running.rs` | The read waits for its shares, or its client is told nothing since the relay dropped the answer as a cancelled one's |
| `a_client_that_goes_takes_its_scans` | `shoal/tests/running.rs` | A scan is listed after its client went |
| `a_principal_sees_and_stops_its_own_alone` | `shoal/tests/running.rs` | A principal lists or stops another's scan |
| `a_scan_of_a_cluster_is_stopped_from_another_client` | `shoal/tests/cluster_fixture.rs` | A scan over three members is listed as three, or goes on from another copy |
| `what_runs_is_listed_only_once_its_wire_version_is_activated` | `shoal/tests/cluster_fixture.rs` | A cluster at wire 33 is sent the request, which a member built before ends the connection on |
| Seven of the board's | `shoal-core/src/server/running.rs` | A scan is listed after it is done or idle, a stop misses what comes after it, or a full board refuses a scan |
| `a_stop_is_told_from_a_cancel` | `shoal-core/src/server/cancel.rs` | A stopped bundle's answers are dropped, or a cancelled one's written |
| `a_bundle_is_taken_whole_and_once` | `shoal-core/src/server/shard/gather.rs` | A bundle's reads are left waiting by its stop |
| `a_scan_over_several_members_is_one` | `shoal-client/src/client/running.rs` | Members' answers are not folded by the scan |
| `what_is_running_round_trips` | `shoal-proto/src/shared/protocol/running.rs` | An answer does not decode as it was encoded |
| `an_operation_is_listed_and_stopped_once_previewed` | `shoalctl/tests/running.rs` | The tab draws a row otherwise, or one key sends a stop |
| `a_read_only_session_stops_nothing` | `shoalctl/tests/running.rs` | A read-only session sends a stop |
| `the_cursor_follows_its_operation` | `shoalctl/tests/running.rs` | A read that moves the rows changes what is stopped |
| `what_is_missing_is_said` | `shoalctl/tests/running.rs` | A list with a silent member looks whole |
| `a_cluster_below_the_wire_is_told_what_to_activate` | `shoalctl/tests/running.rs` | The tab does not say what to do |
| `what_is_running_is_read_only_while_shown` | `shoalctl/tests/running.rs` | A tab nobody sees asks every member every other second |

## Related

- [F75. `Cancel` on the client wire](client-cancel.md), a client's cancel of its own reads
- [F52. The cluster's figures](cluster-stats.md), what the cluster is doing in numbers
- [F39. Membership](membership.md), whose admin requests these are
- [Resolved #565](../appendix/resolved/dropped-scans-connections.md), a leak its tests found
- [shoalctl's running tab](../operations/shoalctl.md#what-the-cluster-is-running)
