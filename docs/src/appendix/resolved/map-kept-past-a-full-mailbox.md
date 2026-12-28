# 502. An object executor's full mailbox dropped a map install in silence

## Symptom

A node hands each of its object executors every map its control plane installs (`ObjectStore::install_map`). An
executor's lanes dial another member's slice at the address that map names, and size a whole chunk's file by class
only once it has activated wire 16 ([F96](../../features/chunk-file-classes.md)). The map went to each executor's
mailbox, a `kanal::bounded(4096)`, by `let _ = sender.try_send(Message::Map(..))`. An executor whose mailbox was full
when a map was installed never heard of it. Its lanes went on dialling by the map before it, so a member that joined
or moved its address was unreachable from that executor (refused `Unavailable`, "no object lane reaches node"), and
an activation went unseen, until the next map was installed, which on a quiet cluster can be a long while. Nothing
said so. No run is known to have filled an executor's mailbox.

## Cause

kanal 0.1.1's `try_send` answers a full bounded channel `Ok(false)` and drops the message
([Resolved #489](full-control-channel-read-as-sent.md)), and `install_map` judged nothing. The map rode in the message
itself, so the message the full mailbox dropped was the executor's only way to learn of that map. Neither caller can
wait for room: the control sink runs on the control thread, which must never block on an executor, and the pool's start
hands the committed map over synchronously.

## Evidence

**Established by reading** (2026-12-21, item 489's sweep of the unjudged `try_send`s), **then reproduced by a test**
written first against the unfixed tree, with only its hook added (`reef test -p shoal-core --lib
a_map_installed_while_an_executors_mailbox_is_full`, 2026-12-28):

```text
running 1 test
test server::objects::lane::tests::a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by ... FAILED
thread 'server::objects::lane::tests::a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by' (1111769) panicked at shoal-core/src/server/objects/lane/tests.rs:440:9:
A's lanes dialled by the map before the one installed while 4097 messages filled its mailbox: Refused { code: Unavailable, message: "no object lane reaches node 5b2c43e2-0b24-4d6b-9b6c-bbf178bc1be2" }
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 1038 filtered out; finished in 0.15s
```

Node A's first map names no node B. A job blocks A's one executor thread, the test fills its mailbox until it takes no
more, and A installs a second map that names B. Once the job lets the executor go, a request for B's slice is refused,
since the second map was dropped. The fill took 4,097 messages on a mailbox of 4,096. kanal hands a send straight to a
receiver already waiting, and the executor's loop was waiting on its mailbox when the job that held its thread began,
so the first message went to the loop and the next 4,096 to the buffer. Not reproduced on a running node.

## The fix

**The newest map is kept where every executor's lanes read it, and the message is only a wake.**

- **`NewestMap`** (`objects/lane.rs`) holds the newest map the node installed behind a mutex, with a count of the
  maps kept beside it. `keep` takes a map at least as new as the one it holds, the rule a lane's own install has always
  had, and counts it under the lock.
- **`ObjectStore::install_map`** keeps the map there first, then wakes every executor with `Message::NewMap` and judges
  each send: `Ok(true)` woken, `Ok(false)` full (its lanes read the map before their next dial), `Err` stopped.
- **`Lanes::refresh`** takes the newest map once the count has moved since the lanes last read it, through the lane's
  own install, which keeps its version check and fills in a joiner's cluster from the first map that names one. It runs
  on the wake, and before every read of the map: in `Lanes::send` before a dial, and in `Lanes::classed` before the
  activated wire is read. A dropped wake therefore delays the map only until the next request that needs it, and that
  request reads the newest one.
- **`yield_caches`'s `ShrinkCache` send** is judged the same way, its behaviour unchanged. A dropped one is harmless,
  since the bound it acts on is the atomic lowered beside it, which the cache's next insert holds it to.

No wire or layout change.

## Alternatives rejected

- **Sending the map again until it is taken.** Neither caller can wait for room. A retry would need a task or thread of
  its own for each executor, and the version check to keep a stale retry from landing after a newer map.
- **Reading the newest map at every message the executor takes.** That would make the executor hold the newest map the
  moment its mailbox drains. But it puts a load on every request, its own slices' chunk reads and writes included,
  which never read the map. The lanes read the map only to dial and to size a file, so they check there.
- **A larger mailbox.** It moves the bound, not the loss.
- **`Message::Map` kept and judged, with a refused map kept aside.** That makes two paths for one map. The wake alone is
  simpler, and the map is read in one place.

## Invariants to uphold

- **The lanes read their map only after `Lanes::refresh`.** A new read of `Lanes::map` that skips it misses a map whose
  wake was dropped.
- **An executor's map is handed over only through `NewestMap`**, never in a message.
- **`NewestMap::keep` refuses only an older map**, so of two installs at once the newer stays. Its count moves under
  the lock, so a count read beside the map is the one the map was kept at.
- **Any bounded kanal `try_send` is judged by `Ok(true)`** ([Resolved #489](full-control-channel-read-as-sent.md)).

## Performance

The fix adds one Relaxed load of a count that moves only when a map is installed, in `Lanes::send` (where it sits
beside the `Arc` clone of the map the send already made) and in `Lanes::classed`. No lab A/B was run, as decided with
the user (2026-12-28): the load costs less than the clone beside it, and the count's cache line is written only when a
map is installed.

## Still open

- **An executor that sends nothing after its wake was dropped reads the map only at its next send.** A link it dialled
  earlier and that redials on its own still sends the hello it held until then. A joiner's cluster, filled in from the
  first map that names one, therefore reaches that link late. Before the fix it came only with the next map installed.
- **No figure counts a dropped wake.**

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by` (`objects/lane/tests.rs`) | The map installed while the executor's mailbox is full is dropped, and the request for B's slice is refused `Unavailable`, "no object lane reaches node" |
| `the_newest_map_keeps_only_a_map_as_new_or_newer` (`objects/lane/tests.rs`) | Does not build without `NewestMap`. It holds that an older map is refused and a map at the version kept is taken again |
| `a_cluster_node_sizes_files_by_class_only_past_wire_16` (`objects/lane/tests.rs`) | Not the fix's: a lane's own install, which `refresh` goes through, still takes an activation |

## Related

- [Resolved #489](full-control-channel-read-as-sent.md), which found it: kanal's `Ok(false)`, and every control request
  judged.
- [F86](../../features/replicated-pools.md), the object lane and each executor's links.
- [F96](../../features/chunk-file-classes.md), a chunk file sized by class past wire 16.
- [Resolved #152](kanal-receive-races.md), kanal's other trap: a raced receive loses its value.
- [Resolved #550](discarded-std-receive-read-as-kept.md): this page's first test blocked its executor on a std receive written
  `let _ = release_rx.recv();`, which the kanal guard read as a kept receive, until it was written `.ok()`.
