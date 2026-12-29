# 538. Critical judged by what a message names, where its shard drains it

## Symptom

Found by M40's review (2026-12-27), reading how [F174](../../features/latency-levels-in-the-shard.md) decides which
messages wait as Critical.

- **By principal, not by table.** A principal granted `critical` on any one table or bucket had every Critical-named
  message of its connections ordered at Critical in a shard's inbox, whatever it named. `authorize` refused a bundle
  naming a table without the grant, but only once it had been taken ahead of every Standard message waiting.
- **A Critical connection's relays carried anything at Critical's shares.** A flagged connection whose principal could
  name Critical had its read and write relays in `CriticalPriority` for its life. A Standard or Bulk bundle, a scan's
  page, an object's operation or a subscription that a custom client sent on it was read and answered at Critical's
  shares.
- **Once.** A grant or revoke after the hello was half seen. `authorize` and a routed query read the live grants, but
  the inbox and the relays kept the handshake's until the client recycled the connection. That recycle is only bb8's
  default, 5 minutes idle and 30 at most, and the server closes no connection on a timer. So a client that never
  recycles kept Critical's relays after a revoke indefinitely.

## Cause

- `CriticalGate::admits` judged a connection once, after its proof, by `Access::names_critical`: `critical` on any
  table or bucket, an admin, or no principal.
- That one bool rode `ServerMsg::NewClient { critical }` into every shard's `critical_clients` set, and `Shard::hold`
  placed by it (`placement(|client| critical_clients.contains(client))`). Nothing a message named was read, and the set
  changed only when a connection opened or ended.
- The same bool spawned the connection's relays into `CriticalPriority`, where a task stays for its life. Nothing
  judged the frames they read, nor the grants after the hello.

## Evidence

**Reproduced by tests before the fix** (`95659968`, with the tests below copied in). A rank is a get's place among
the answers, from 0:

```text
the row's Critical get was answered 1 of 1003, the cold partition's 0, the wide one 16
thread 'a_critical_get_of_a_table_without_its_grant_waits_as_standard' panicked at shoal/tests/levels.rs:574:5:
the cold partition's Critical get was answered 0 of 1003
before the grant: the Critical get was refused 1000 of 1001
after the grant: the Critical get was answered 1000 of 1001
thread 'a_critical_grant_made_after_the_hello_is_seen_at_the_next_message' panicked at shoal/tests/levels.rs:1079:5:
after the grant: the Critical get was answered 1000 of 1001
thread 'a_revoke_ends_a_critical_connection_at_its_next_frame' panicked at shoal/tests/levels.rs:1125:18:
the Critical get after the revoke did not end its connection: Err(Server { .., code: Unauthorized,
  msg: "pager may not read Warm at critical: it holds read, write on it" })
thread 'a_critical_connection_carries_critical_bundles_alone' panicked at shoal/tests/framing.rs:149:21:
the server sent 64 bytes instead of closing the connection
```

- **By table.** A get of `Cold`, where the pager holds no `critical`, was taken first of 1,003, ahead of a held queue
  of 1,000, and refused. The wide get of `Warm`, past 4 KiB, came 16th.
- **A grant after the hello.** It left the next Critical get behind the whole queue.
- **A revoke.** The Critical connection carried the next Critical get on to `authorize`, which refused it.
- **Other frames.** A subscription on a Critical connection was answered with its 64-byte topology frame, read and
  written at Critical's shares.

The rows that were there before, `a_critical_get_is_answered_ahead_of_a_saturated_shards_queue` and
`a_critical_get_without_its_grant_waits_its_turn_and_is_refused`, passed on both trees.

**How the rows rank.** A get the shard answers marks no turn in the order it was taken: its share for its own shard
goes back through the mesh as a `Query`, behind every message still waiting. Only a get refused where it is judged,
at coordination, is answered in the order it was taken. So every held queue in the new rows is of gets its principal
holds nothing on, each refused as it is taken: `Queued::Lines` standalone, `Queued::Cold` on a cluster. A first draft
held a queue of answered gets, and ranked a Critical get that should have waited as Standard 4 of 1,001.

## The fix

- **Judged where the shard drains it.** `Shard::hold` places a message naming Critical by `Shard::admits_critical`,
  asked of that message alone (`ServerMsg::placement(|| ..)`), against the grants as they stand then:
  - a connection with no principal is admitted, on a node that asks no authentication or a connection that did not
    authenticate, and so is an admin's;
  - a bundle (`Client`), by the tables it names. It is admitted unread when its principal holds `critical` on every
    table the schema declares, and waits as Standard unread when it holds it on none (`Access::critical_on_tables`, a
    `Reach` compiled with the grants). When it holds it on some, the bundle is read to find each query's table, up to
    `CRITICAL_JUDGED_BUNDLE_BYTES` (4 KiB), and one past it, or one that does not validate, waits as Standard unread;
  - a scan's page, by the table it reads or a listing's bucket (`scan::page_holds_critical`);
  - an object's operation, by its bucket.

  One not admitted waits as Standard and is refused by name where it is judged, as before.
- **Metered as it was judged.** `handle_client` counts and times a Critical bundle at Critical only where every table
  it names holds `critical`, judged on the archive it has just read. A bundle taken alone, never placed, is metered as
  one placed would be.
- **`critical_clients` and `NewClient`'s `critical` are gone.** A shard keeps only who each connection is.
- **A Critical connection carries Critical bundles alone.** Its relays are still judged at the hello and spawned into
  `CriticalPriority`. Its read relay holds a `CriticalWatch`, which judges each frame's header before its body:
  - `Data` and `Cancel` pass, and so does a `Queries` frame naming Critical, whole or a stream's opener;
  - anything else ends the connection, as a frame that cannot be right does, with an ERROR event: a `Queries` frame
    naming another level or none, a `ScanPage`, an `ObjectOp`, a subscription or an admin request. The client's own
    Critical connections send none of them.
- **A revoke ends it at its next frame.** Every compile of a shard's grants at a map install bumps a counter
  (`grants_compiled`, which the shard's `CriticalGate` shares). The watch keeps the counter it saw at the hello. When
  the counter has moved, it judges the principal again, and a principal that holds `critical` nowhere now has its
  connection closed before the frame's body is read, with an INFO event. The client reads that as `ConnectionLost`
  for what it owed on that connection, drops the connection from its pool and opens another, which the hello judges an
  ordinary one. A standalone node compiles its grants once, so its counter never moves.
- **The relay's fence counts Critical as Standard.** `RelayTx` no longer knows whether its connection may name
  Critical, so its `Lowest` counts a message naming Critical as Standard (`placement(|| false)`). The shard may judge
  that message Standard at the drain, and a `ClientGone` fenced behind Critical alone could pass it, after which the
  connection's principal is forgotten and the message held to nothing.
- `Authorizer::held_by` borrows a principal's `Access` where `access` clones it, for the drain's judgment.

### What it costs, and why no lab A/B

Decided with the user (2026-12-29): no lab A/B, for these reasons.

- On a node that asks no authentication, a message naming Critical costs an `is_empty` check where it cost a hash set
  lookup. Every loadgen and bench arm at Critical runs unauthenticated.
- With authentication, a principal holding `critical` on every table or on none pays a lookup of its `Access` and a
  match. Only one holding it on some reads its bundle, at most 4 KiB, once, at the drain.
- A Critical connection's relay compares one counter a frame, about a nanosecond.
- A message naming no level is never judged, so nothing else is read on any path.

## Alternatives rejected

- **Leave a revoke to the client's recycle.** The server closes no connection on a timer, and bb8's 5 minutes idle and
  30 at most are the client's own settings. A client that never recycles would keep Critical's relays after a revoke
  for good.
- **Close every Critical connection at any recompile.** Every map install recompiles, so every Critical connection would
  reconnect each time. The counter only asks the question again.
- **Run a Critical connection's other frames at their own level.** A relay is one task in one queue for its life, and
  a frame's level is known only once the relay has read it in Critical's queue, so the work could move only after the
  read. Ending the connection costs a custom client that connection, and keeps the queue's shares for the bundles it is
  for.
- **Validate a mixed principal's bundle whatever its size.** The drain runs ahead of every level, so an unhealthy
  client could have it validate large bundles there. A Critical bundle is a few gets.
- **Judge a bundle by its first query's table.** A bundle mixing tables would be taken ahead for the one it may name.
- **Keep `critical_clients`, refreshed at each recompile.** What decides is the table a message names, which no set of
  connections can say.

## Invariants to uphold

- **A message naming Critical waits as Critical only where what it names holds `critical` for its principal now**,
  judged at the drain (`Shard::admits_critical`), or where it has no principal or an admin's.
- **The drain reads at most `CRITICAL_JUDGED_BUNDLE_BYTES` of a bundle**, and only for a principal holding
  `critical` on some tables and not others.
- **Every compile of the grants bumps `grants_compiled`**, or a revoke never reaches an open Critical connection.
- **A Critical connection carries `Queries` frames naming Critical, their `Data` frames and `Cancel`s, and nothing
  else**, and the client's Critical pool sends nothing else on it.
- **A connection's relay counts a message naming Critical as Standard in its `Lowest`**, so its `ClientGone` never
  passes a message the shard may judge Standard.
- **The authorizer's `RefCell` is never borrowed across an await**: the drain, the meter and the watch each borrow and
  let go.

## Still open

- **A grant reaches a flagged connection the hello judged ordinary only at its next connection.** The inbox orders its
  Critical bundles as Critical from the grant on, but its relays stay in the acceptor's queue until the client opens
  another, at its pool's recycle.
- **Answers owed on a connection a revoke closes are lost**, read by the client as `ConnectionLost`. Only a revoke of
  the principal's last `critical` closes one.
- **A mixed principal's Critical bundle past 4 KiB waits as Standard**, though it is served at Critical once its turn
  comes, if every table it names holds `critical` then.
- **Nothing caps the connections a principal holds or how fast it opens them** ([item 551](../known-issues.md#551-nothing-caps-the-connections-a-principal-holds-nor-how-fast-it-opens-them)). A
  revoke's close adds one reconnection for each Critical connection, since the one that replaces it carries no watch.
  [Item 63](../known-issues.md#63-nothing-limits-how-often-a-peer-may-guess-a-password) is the unauthenticated half.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `levels::a_critical_get_of_a_table_without_its_grant_waits_as_standard` | a Critical get of a table its principal holds no `critical` on is taken ahead of the held queue, and so is a get past 4 KiB of a table it holds it on |
| `levels::a_critical_grant_made_after_the_hello_is_seen_at_the_next_message` | a grant made after the hello leaves the next Critical get behind the queue, or a revoke leaves it ahead |
| `levels::a_revoke_ends_a_critical_connection_at_its_next_frame` | a Critical connection carries the get after a revoke on to `authorize`, which refuses it there, or the connection that replaces it is taken as Critical |
| `framing::a_critical_connection_carries_critical_bundles_alone` | a subscription, or a bundle naming no level, is answered on a Critical connection |
| `authorize::tests::critical_reach_counts_the_declared_tables_alone` | new with the fix: `Reach` counts a bucket's generated tables, or misreads `*`, a bucket's grant or an admin |

`levels::the_logs_completions_wait_at_system` changed only for `placement`'s new argument.

## Related

- [F174](../../features/latency-levels-in-the-shard.md): the inbox, the relays and the Critical connection.
- [F173](../../features/latency-levels-on-the-wire.md): the level on the wire, and its refusal by name.
- [F77](../../features/authorization.md): the grants and the authorizer.
- [Resolved #528, #529](level-figures-attributed.md): the level a bundle is metered at.
- [Resolved #530](seeded-grants-on-crossing.md): an activation's grants of `critical`.
- [Item 63](../known-issues.md#63-nothing-limits-how-often-a-peer-may-guess-a-password) and
  [item 551](../known-issues.md#551-nothing-caps-the-connections-a-principal-holds-nor-how-fast-it-opens-them): what a connection costs a node, unbounded.
