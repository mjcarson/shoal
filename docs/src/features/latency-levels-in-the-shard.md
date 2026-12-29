# F174. A shard's loop and its tasks by level

## Context

[F173](latency-levels-on-the-wire.md) put a request's latency level on the wire and judged it where the request is
admitted, and nothing honoured it. A shard's loop took its one kanal channel in arrival order. Every connection's
reader and writer ran in the acceptor's `HighPriority` queue, and a get's partition read ran in `MediumPriority`
behind one long-lived loader task. So a Critical get waited behind a burst of Standard ones at every hop.
[X43](../future-work/scans/latency-levels-priced.md#leg-1-the-cpu-a-critical-get-by-its-queue-and-its-ring) priced
it: a Critical inbox and a Critical queue for the partition read alone took a Critical get's p99 beside Standard gets
at saturation to only 0.84 of the same get named at no level. The rest was the bundle's way in, the connection's
relays, which ran in the queue the load shares.

This is M40's second step (`m40-shard`, [W43's shard section](../future-work/scans/latency-levels.md#a-shards-cpu)).
Three choices were made with the user on 2026-12-25:

- **A Critical connection is set apart by the client and flagged on its hello.** The node runs that connection's
  reader and writer in Critical's queue, but only for a principal that may name Critical, ~~judged once at the hello~~
  and since [item 538](../appendix/resolved/critical-judged-by-table.md) only while it carries Critical bundles alone and its principal holds `critical`
  somewhere.
- **glommio's scheduling of a woken queue is left as it is, and measured first.** If the perf criterion is missed,
  the change to it is filed as O253 with the figures and brought to the user. It was missed, and
  [O253](../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake) is filed.
- **The perf criterion is measured on europa** with X43's leg 1 harness, and marked met or unmet as measured.

## What it does

- **An inbox by level** (`shoal-core/src/server/shard/inbox.rs`, `LeveledInbox`).
  - The loop still awaits its one kanal receiver, so no channel between shards changes.
  - At each turn `Shard::next_message` drains what the channel holds, at most its length as the drain begins, into a
    queue a level: System, Critical, Standard and Bulk.
  - It takes the head of the highest level holding a message.
  - A message that came alone while nothing is held is taken as it came and never queued. A loop that keeps up pays
    one length check a message and reads no clock.
- **The bound.** A lower level's head passed over by a higher one is taken ahead of it once it has waited
  `FORCED_EVERY` (10 ms) since it was first passed over, and no sooner than `FORCED_DUTY` (50) times what its
  last forced message held the loop. That is the second inbox's rule from [F117](scan-class.md). Each lower level has
  its own clock: Standard under Critical, and Bulk under both.
- **Where each message waits** is `ServerMsg::placement`.
  - **System:** what must never wait behind a request, and none of it a client sends. That is the control plane's
    `Map`, a peer link's events, `AdoptLane`, a group's `Apply`, `Replication`, `GroupUp`, `GroupsDown`,
    `GroupStopped`, `HandedOff`, `ReplicationVerb`, `ReadVerb`, and a peer's `Cancel`, which names the attempts
    it covers.
  - **A client's request** waits at the level it named, or its kind's default (`LatencyLevel::or_default`). That is a
    bundle (`Client`), a scan's page (`ScanFrame`) and an object's operation (`Object`). ~~Critical counts only
    from a connection whose principal may name Critical~~ Since [item 538](../appendix/resolved/critical-judged-by-table.md) Critical counts only where what the
    message names holds `critical` for its connection's principal, judged as the shard drains it
    (`Shard::admits_critical`): the tables a bundle names, the table a scan's page reads or a listing's bucket, an
    object operation's bucket. A connection with no principal, or an admin's, is admitted. Any other Critical message
    waits as Standard, and is refused by name where it is judged, as F173 refuses it.
  - **A peer's `Forward`** waits at its preamble's level, which its origin judged.
  - **Every step of a routed query after its coordinator** waits at the level the coordinator resolved and put on
    `QueryMetadata::latency`: `Query`, `Released`, `Gathered`, `Proposed` and `ReadReady`. So does a partition
    read's answer (`Partition`, `PartitionLoadFailed`).
  - **Everything else is Standard,** in the order it came. That includes a client's `Subscribe` and `Admin`, the
    housekeeping, a scan's calls between shards, `Internal`, and the test hooks `Hold` and `Busy`. Since
    [Resolved #528](../appendix/resolved/level-figures-attributed.md) each waits *beside* Standard (`Placement::Beside`)
    and is counted at no level. The log's completions (`DataFlushed`, `WalSealed`, `SegmentCompacted`,
    `CheckpointWritten`) wait at System since [Resolved #515](../appendix/resolved/waits-raised-to-their-waiters.md),
    and a landed read's `MarkEvictable` is a fence behind the lowest level it released since #546.
- **Fences.** ~~A client's `Cancel` bounds by its connection's next attempt, and~~ `ClientGone` drops the connection's
  principal, so a bundle handled after it would be judged unrestricted. ~~Each~~ It must follow every message its
  connection sent before it.
  - The read relay sends through `RelayTx`, which keeps the lowest level any message it sent waits at (`Lowest`).
  - ~~A cancel waits at that level, as a fence: behind that level's older messages, and taken only once no older
    message waits at a higher level.~~ A client's cancel is no fence since
    [Resolved #511 and #512](../appendix/resolved/cancel-bounded-at-arrival.md): every arrival it may cover is minted
    its attempt as the shard drains it, the cancel takes its bound then, and it waits at System. A fence let a retry
    sent after it at a higher level be minted below its bound, and kept it behind every connection's Bulk backlog.
  - The connection's `ClientGone` waits behind the lowest level its relay used. A peer lane's waits behind Bulk.
- **A connection's opening is never held.** `NewClient` is handled the moment it is drained. A lower level's forced
  turn could otherwise take one of the connection's bundles ahead of it, and that bundle would be judged by no grant.
- **Admission and the loop's own checks.** `Comms::queued`, the [Resolved #15](../appendix/resolved/shard-mesh-admission.md)
  bound, is the channel's length plus what the shard's inbox holds (`Comms::held`, an `AtomicUsize` a shard). The
  idle steps' "a message waits" check and the flush's "nothing waits" judgment ask the inbox as well as the channel.
- **Task queues by level.**
  - Every shard has `CriticalPriority`, a task queue at `Shares::Static(2000)` and `Latency::Matters(50 µs)`,
    X43's figures.
  - `Shard::spawn_at` spawns a request's task into its level's queue: Critical's queue, the loop's own queue for
    Standard (as every such task was spawned before), or the scan queue for Bulk.
  - A read barrier's task (`shard/reads.rs`) is spawned at its read's level.
- **Partition reads by level** (`shoal-core/src/server/level_queues.rs`).
  - `QueryMetadata::latency` reaches `StorageSupport::load_partition` through the persistent tables' loads, and
    `LoaderMsg::Request` carries it.
  - The one `FsLoader` task runs in Critical's queue, so a Critical read is never behind the loader's own turn.
  - It spawns each read into its level's queue through a thread-local registry each shard installs at its start
    (`level_queues::install`, `queue_for`): Critical's queue, the medium queue for Standard as before, or the scan
    queue for Bulk.
  - `LoadedPartition` and `PartitionLoadFailed` carry the level back, so the answer waits at it in the inbox.
- **A Critical connection.**
  - **On the wire:** `Flags::CRITICAL_CONNECTION`, bit 10 of the hello's header, meaningful on `Hello` and
    `HelloAck` alone, as bit 9's `READS_LATENCY_LEVELS` is. A node that reads it echoes it on its ack, which goes
    out before the proof, so the echo means only that the node reads the flag. A build before it keeps the hello's
    flags and never judges them.
  - **Who may:** after the proof, `CriticalGate::admits` judges whether the connection's principal may name Critical
    at all. That holds for no principal (a node that asks no authentication), for an admin, and for a principal holding
    `critical` on any table or bucket (`Access::names_critical`). The judgment uses the shard's compiled authorizer,
    shared with its acceptor through an `Rc<RefCell<..>>` that is borrowed only for the judgment.
  - **The relays:** a flagged connection whose principal may name Critical has its read relay and its write relay
    spawned into `CriticalPriority` ~~for its whole life~~. Every other connection's stay in the acceptor's queue.
    Since [item 538](../appendix/resolved/critical-judged-by-table.md) its read relay holds a `CriticalWatch` and judges each frame's header before its body:
    - `Data`, `Cancel` and a `Queries` frame naming Critical, whole or a stream's opener, pass;
    - any other frame ends the connection with an ERROR event, as a frame that cannot be right does: a bundle naming
      another level or none, a scan's page, an object's operation, a subscription or an admin request;
    - every compile of the shard's grants bumps a counter (`grants_compiled`) the watch compares, and once it has
      moved the watch judges the principal again. One that holds `critical` nowhere now has its connection closed
      before the frame's body is read, with an INFO event, and its client opens an ordinary one in its place.
  - **Ordering:** ~~whether a principal may name Critical rides `NewClient` to every shard. Its Critical messages wait
    as Critical whichever connection of its client they came on.~~ Since [item 538](../appendix/resolved/critical-judged-by-table.md) each message naming Critical
    is judged by what it names where its shard drains it, whichever connection of its client it came on, so
    `NewClient` carries only who the connection is. A Critical bundle from an F173 client, which opens no
    Critical connection, is ordered as Critical too, and its relays run in the acceptor's queue.
- **The client** (`shoal-client`).
  - `StreamConfig::critical_connections` (default 2) sets how many connections to each node are set apart for
    Critical bundles. They open lazily with the flag, beside the endpoint pools and in each node's pools
    (`NodePools::Own::critical`).
  - A bundle whose level is Critical (`client.at(LatencyLevel::Critical)`, or `SendOptions::latency`) goes on them.
    A stream, or a bundle marked bulk, still goes on the connections set apart for long streams. An object's
    operation and a scan's pages keep their own pools.
  - Zero sends a Critical bundle on the shared pool.
  - `Shoal::critical_connections` counts what is open.

## Design choices

- **One channel, sorted on the shard's own thread.** The inbox is filled from the one kanal receiver at each turn, so
  no channel between shards, nor the derive's layout, changes, and the sorting costs the shard alone.
- **A message that came alone is never queued.** A loop that keeps up, the common case, pays one length check and
  reads no clock (`a_loop_of_one_level_reads_no_clock`).
- **The second inbox's bound, a clock a level.** It is the rule the scans' encode steps are already held to, and
  needs nothing new tuned. Bulk's clock runs under Standard and Critical both, so Bulk never starves under either.
- **No client message is System.** `Subscribe` and `Admin` wait as Standard, so no client can put a message ahead
  of every request.
- **Ordered by who may, not by which connection.** The connection decides only where the relays run, and ~~the
  principal decides the order~~ what each message names, against its principal's grants as the shard drains it,
  decides the order ([item 538](../appendix/resolved/critical-judged-by-table.md)). So an F173 client's Critical bundles are ordered as Critical, and a client with no
  connections set apart for Critical loses only the relays.
- **Fences by the lowest level a connection used.** A cancel waits no longer than the connection's own messages
  require, and the inbox never searches its queues for a connection's messages.
- **The connection set apart by the client**, decided with the user. A relay is one task for a connection's life, and
  a task cannot move between queues, so a frame's level cannot choose where its own read runs. A connection that
  carries Critical bundles alone can be read in Critical's queue from its first byte.
- **The ack's echo says only that the node reads the flag.** The ack goes before the proof, and the judgment comes
  after it.
- **One loader, its reads spawned by level.** The derive's loader channel and the `FsLoader` stay one, and each read
  is spawned into its level's queue. The loader itself runs in Critical's queue, so it never holds a Critical read
  behind its own turn.
- **glommio's wake as it is, measured first**, decided with the user (see Performance).

## Alternatives rejected

- **A channel a level between each pair of shards.** It changes every shard's channel layout and the derive's, and a
  message's order across two channels would need sequence numbers anyway.
- **`NewClient` held at System.** A Standard or Bulk turn forced ahead of System could take the connection's first
  bundle before its opening, judged by no grant.
- **`Subscribe` and `Admin` as System.** Then any client could put a message ahead of every request.
- **No System level, the control plane at Standard.** W43's invariant keeps System above every level, and the bound
  gives every lower level a message every 10 ms even under steady replication.
- **A loader a level, three `FsLoader`s**, as the plan sketched. Three loader channels change the derive's layout.
  Spawning each read into its level's queue from one loader in Critical's queue buys the same order.
- **Ordering by the connection alone**, Critical only from a flagged connection. An F173 client's Critical bundles,
  sent on shared connections, would have waited as Standard. And a principal granted `critical` would have lost its
  order whenever its client set nothing apart.
- **Ordering by the principal alone, judged once at the hello**, as this page first built. A principal with `critical`
  on one table had its Critical gets of every table taken ahead, and a grant or revoke since the hello was not seen
  ([item 538](../appendix/resolved/critical-judged-by-table.md)).
- **Reading each frame's level in a shared relay** and spawning its work by it. The relay's own read of the socket is
  what X43 found waiting, and it runs before any frame's level is known.

## Limitations

- **A scan's calls between shards wait as Standard** (`Scan`, `Scanned`, `ScanServed`, a scan's `Walk`,
  `Walked` and `EncodeStep`). Only the page's own `ScanFrame` takes its level. A scan's steps stay in the scan queue,
  since they need that queue's goal to yield.
- **A large partition's decode step** (the loader's `Decode`) runs at Standard, whatever its read's level.
- ~~**A get parked on a load already in flight waits for that load** at the level the load was started with.~~ Since
  [Resolved #513 and #514](../appendix/resolved/waits-raised-to-their-waiters.md) a load's answer waits at the highest
  level parked on it, System for an apply; its read's I/O keeps the priority it was issued at.
- **A group's replication and apply run where they did.** A Critical write's proposal waits at Critical, but its
  replication and apply are System and run in their groups' own tasks.
- ~~**A revoked `critical` grant does not move an open connection's relays,** judged once at the handshake, by
  principal and not by table, and a grant made since is half seen until the connection is recycled
  (item 538). Each bundle is still judged query by query.~~ Since [Resolved #538](../appendix/resolved/critical-judged-by-table.md) every message naming Critical
  is judged by what it names as its shard drains it, and a revoke of a principal's last `critical` closes its
  Critical connections at their next frame. **A grant made since the hello reaches a flagged connection the hello
  judged ordinary only at its next connection**: its bundles are ordered as Critical at once, its relays stay in the
  acceptor's queue. **A mixed principal's Critical bundle past `CRITICAL_JUDGED_BUNDLE_BYTES` (4 KiB) waits as
  Standard** unread.
- **A forward's answers come back to its origin as peer frames, at System**, whatever level its client named
  ([item 545](../appendix/known-issues.md)).
- ~~**A Critical write on a standalone node is answered after its loop's queue** (item 547):
  its log's write is a task the loop runs only once it suspends, which it never does while a message is held.~~ Since
  [Resolved #547](../appendix/resolved/log-io-held-by-a-burst.md) the loop's turn polls its rings once
  `storage.loop_poll_budget` (100 µs) has passed since the last poll, and a message taken at Critical is written
  out after it: a Critical write is answered ahead of a held burst.
- ~~**`Internal` waits as Standard,** and an object operation's tasks are m40-objects'.~~ Since [F179](latency-levels-in-the-object-store.md) an
  `Internal` bundle carries its object operation's level and waits at it, and the operation's task is spawned into its
  level's queue. A background driver's bundles still go at Standard.
- ~~**A Critical read's completion lands on glommio's main ring.** The latency ring is m40-latency-ring's.~~ Since
  [F181](latency-levels-latency-ring.md) a read in Critical's queue completes on the latency ring, and ends the running poll at once.
- **Two connections a node carry a client's Critical bundles** by default. A burst wider than their writes shares them.

## Invariants to uphold

- **A connection's opening is never held** in the inbox (`Shard::hold`).
- **No client message is System.**
- **Every message a client connection's read relay sends goes through its `RelayTx`,** and its cancels and its end are
  fences behind the lowest level it used. A peer lane's end waits behind Bulk.
- **`Comms::queued` counts what the inbox holds**, and every check the loop makes for an empty channel asks the
  inbox too.
- **A lower level is forced only after `FORCED_EVERY` since its head was first passed over**, and no sooner than
  `FORCED_DUTY` times its last forced hold.
- **`level_queues::install` runs before any storage spawns a loader**: `Shard::new` installs it as it makes the
  queues.
- **`CRITICAL_CONNECTION` means something on `Hello` and `HelloAck` alone**; on any other frame bit 10 is a level's.
- **The authorizer's `RefCell` is never borrowed across an await**: `CriticalGate::admits` reads and lets go, and so
  do the drain's judgment and the meter's.
- **A message naming Critical waits as Critical only where what it names holds `critical` for its principal as the
  shard drains it** (`Shard::admits_critical`), and the drain reads at most `CRITICAL_JUDGED_BUNDLE_BYTES` of a
  bundle, only for a principal holding `critical` on some tables and not others ([item 538](../appendix/resolved/critical-judged-by-table.md)).
- **A connection's relay counts a message naming Critical as Standard in its `Lowest`,** since the shard may judge it
  Standard, so its `ClientGone` never passes a message its connection sent.
- **Every compile of the grants bumps `grants_compiled`,** or a revoke never reaches an open Critical connection.
- **A Critical connection carries `Queries` frames naming Critical, their `Data` frames and `Cancel`s, and nothing
  else**, and the client's Critical pool sends nothing else on it.

## Performance

**A Critical get, in process on europa (2026-12-26): m40-shard's third criterion is unmet, as measured.**
[The record](../../../shoal-spike-scan/results/m40/levels-report.md) is read by `levels-report.py` beside it, from
`../shoal-benchmarks/shoal-spike-scan/results/m40/levels.jsonl`.

- **The method** is X43's leg 1, ported as `levels_timing` (`shoal/tests/levels.rs`, ignored).
  - Release, with one shard on cpu 8 (`SHOAL_TEST_EXCLUDE_CORES=0-7`), the client on cpus 12 to 14 and storage on
    the Optane.
  - The `performance` governor, with europa's tmdb node held and both put back after.
  - 200 gets a second for 20 s an arm, each of a cold partition the node has not read. One side names no level (the
    control) and the other Critical.
  - Each runs alone, beside Standard gets at saturation, beside a Bulk scan's pages, and beside both, in four runs
    ordered A B B A.
- **The figures**, in µs: medians over the runs with their ranges, and the share paired by run.

  | Beside | Critical p50 | Critical p99 | Control p99 | Critical's p99 over the control's |
  | --- | --- | --- | --- | --- |
  | nothing | 213 | 245 [241, 253] | 253 [246, 256] | 0.978 [0.952, 0.996], overlapping |
  | Standard gets at saturation | 636 | 800 [789, 827] | 1,045 [1,037, 1,064] | **0.766 [0.742, 0.797]**, disjoint |
  | a Bulk scan | 135 | 857 [842, 870] | 878 [829, 906] | 0.975 [0.959, 1.02], overlapping |
  | both | 659 | 1,102 [1,007, 1,127] | 1,300 [1,128, 1,400] | 0.856 [0.790, 0.893], disjoint |

- **Where the half was missed.** X43 found a Critical inbox and a Critical queue for the read alone took the share
  to 0.84. The connection's relays in Critical's queue take it to 0.77, 245 µs [210, 275] off the p99. But a
  Critical get beside the load still waits about 420 µs at its p50 that it does not wait alone. By glommio's code
  ([O253](../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)) it waits
  three times:
  - for its frame's readiness, reaped on the main ring only after the busy queue's preempt timer;
  - for one more of the busy queue's polls at each wake of Critical's queue;
  - for its read's completion, on the main ring too, which is `m40-latency-ring`'s, ~~to come~~ taken since
    [F181](latency-levels-latency-ring.md): on the latency ring a Critical get's p99 beside saturation is 619 µs [594, 646], 0.602 of the control.

  The change to the first two is O253, filed with these figures and brought to the user, as decided before the runs.
- **What it costs Standard.** Standard's rate beside the Critical gets was 0.986 [0.972, 0.994] of the control's,
  paired by run, every run below it, though the two rates' ranges overlap. Beside both loads it was 0.991
  [0.971, 1.03], and the Bulk scan's pages a second were the same either side.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `the_highest_level_is_taken_first_and_each_in_order` | `shoal-core/src/server/shard/inbox.rs` | Messages are taken in arrival order, or out of order within a level |
| `a_lower_level_is_taken_within_its_bound_under_a_steady_higher_one` | `shoal-core/src/server/shard/inbox.rs` | A lower level starves under a steady higher one, or is taken before its bound |
| `each_lower_level_keeps_its_own_bound` | `shoal-core/src/server/shard/inbox.rs` | Standard's forced turn resets Bulk's clock, or the reverse |
| `a_fence_follows_every_older_message` | `shoal-core/src/server/shard/inbox.rs` | A ~~cancel or a~~ connection's end is taken ahead of a message its connection sent before it |
| `a_connections_fences_wait_behind_the_lowest_level_it_used` | `shoal-core/src/server/shard/inbox.rs` | A connection's fences wait at the wrong level |
| `what_the_inbox_holds_is_counted_where_every_shard_reads_it` | `shoal-core/src/server/shard/inbox.rs` | The admission bound misses what the inbox holds |
| `a_loop_of_one_level_reads_no_clock` | `shoal-core/src/server/shard/inbox.rs` | A loop of one level reads the clock a message |
| `each_level_runs_in_its_own_queue_once_named` | `shoal-core/src/server/level_queues.rs` | A partition read runs in the wrong level's queue |
| `critical_on_any_table_or_bucket_names_critical` | `shoal-core/src/server/authorize.rs` | A principal without `critical` anywhere gets a Critical connection, or one with it does not |
| `a_hello_opens_a_critical_connection_in_its_header` | `shoal-proto/src/shared/protocol/tests.rs` | The hello cannot ask for a Critical connection, or a refusal echoes it |
| `flag_bits_are_stable` | `shoal-proto/src/shared/protocol/tests.rs` | `CRITICAL_CONNECTION` moves off bit 10 |
| `a_critical_get_is_answered_ahead_of_a_saturated_shards_queue` | `shoal/tests/levels.rs` | A Critical get waits behind a held shard's queue of Standard gets (m40-shard's first criterion), or opens no connection of its own |
| `a_bulk_message_is_handled_within_its_bound` | `shoal/tests/levels.rs` | A Bulk get starves under a steady Standard level, or is taken ahead of a Standard get sent after it (the second criterion) |
| `a_critical_get_without_its_grant_waits_its_turn_and_is_refused` | `shoal/tests/levels.rs` | A principal who may not name Critical jumps the queue, or one who may does not |
| `a_critical_get_of_a_table_without_its_grant_waits_as_standard` | `shoal/tests/levels.rs` | A Critical get of a table its principal holds no `critical` on jumps the queue, or one past 4 KiB of a mixed principal's does ([item 538](../appendix/resolved/critical-judged-by-table.md)) |
| `a_critical_grant_made_after_the_hello_is_seen_at_the_next_message` | `shoal/tests/levels.rs` | A grant or revoke after the hello is not seen at the next Critical message (item 538) |
| `a_revoke_ends_a_critical_connection_at_its_next_frame` | `shoal/tests/levels.rs` | A Critical connection carries a get after its principal's last `critical` is revoked, or its replacement is taken as Critical (item 538) |
| `a_critical_connection_carries_critical_bundles_alone` | `shoal/tests/framing.rs` | A Critical connection carries a subscription or a bundle naming no level (item 538) |
| `critical_reach_counts_the_declared_tables_alone` | `shoal-core/src/server/authorize.rs` | The drain misreads which tables a principal holds `critical` on (item 538) |
| `a_node_before_levels_runs_a_named_one_at_its_default` | `shoal/tests/cluster_fixture.rs` | A node built before levels refuses a client's Critical connection (run with `SHOAL_PREVIOUS_TEST_BINARY`) |
| `levels_timing` (ignored) | `shoal/tests/levels.rs` | The third criterion's timing, run by hand in release |

## Related

- [F173](latency-levels-on-the-wire.md), the level on the wire.
- [W43](../future-work/scans/latency-levels.md#a-shards-cpu), the design, and
  [X43](../future-work/scans/latency-levels-priced.md), its pricing.
- [F117](scan-class.md), the second inbox whose bound this reuses.
- [Resolved #15](../appendix/resolved/shard-mesh-admission.md), the admission bound.
- [Thread per core](../architecture/thread-per-core.md).
- [O253](../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake), what the third
  criterion's miss left, and [O242](../appendix/optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll),
  the woken queue's turn for every queue.
