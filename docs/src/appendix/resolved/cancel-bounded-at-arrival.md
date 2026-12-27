# 511, 512. A client's cancel takes its bound as it is drained, and waits at System

## Symptom

Both found by M40's review (2026-12-27), reading [F174](../../features/latency-levels-in-the-shard.md)'s inbox against
[F75](../../features/client-cancel.md)'s cancel.

- **511.** A client that cancels a bundle and sends it again under the same id at a higher level can have the retry
  cancelled with it. A connection sends a Bulk bundle, a Standard bundle, the Standard one's cancel and the Standard
  one again: the retry is answered `Cancelled`, though the cancel came before it.
- **512.** A client's cancel waits behind every connection's Bulk backlog. On a shard kept busy at Standard, with
  three hundred Bulk gets of another client queued, a connection's cancel of its own Bulk bundle was acknowledged three
  seconds later. F174's page said a cancel waits no longer than its own connection's messages require, which was
  false.

## Cause

**A client's cancel was a fence, and its bound was the attempts minted by the time it was handled.**

- F174 placed a client's cancel as a fence behind the lowest level its connection had used
  (`ServerMsg::placement`, `Placement::Fence`), so it would follow every bundle the connection sent before it. A
  fence is ordered only against the older messages waiting above its level: a message of a higher level that came
  after it is still taken first.
- A bundle's attempt was minted when the shard handled it (`send_to_shard`, `handle_object`), and a client's
  cancel took as its bound `next_attempt` when it was handled (`handle_cancel`). F75 made that exact when a shard took
  its messages in the order they came. Under F174's levels it was not.
- **511:** the retry, at Standard, was taken ahead of the cancel fenced at Bulk, minted an attempt, and the cancel's
  bound, taken after, covered it.
- **512:** a fence at Bulk waits in Bulk's queue, behind every older Bulk message of every connection. While a higher
  level holds work, Bulk is given one message a forced turn (`FORCED_EVERY`, 10 ms), so three hundred of them are
  three seconds.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in):

```text
thread 'a_retry_at_a_higher_level_after_a_cancel_is_answered' panicked at shoal/tests/cancel.rs:551:9:
the retry was cancelled with the bundle it retried; before the acknowledgement [Seen { kind: Error, flags: Flags(1),
id: 01a2b53d-..., code: Some(Cancelled) }], the server's cancels CancelCounters { received: 1, forwarded: 0, ... }
thread 'a_cancel_is_taken_ahead_of_every_connections_bulk_backlog' panicked at shoal/tests/cancel.rs:615:5:
the cancel waited 3.04576586s behind the Bulk backlog
```

**The first fix broke F75's forward row, found by the workspace run** (2026-12-27): the cancel, now handled ahead of
the bundle written with it, was recorded before anything of the bundle was forwarded and was passed to no node.

```text
thread 'a_cancel_follows_a_forward_to_the_node_that_holds_it' panicked at shoal/tests/cluster_fixture.rs:28106:5:
assertion `left == right` failed: {"cut":0,"dropped":0,"dropped_bytes":0,"forwarded":0,"received":0,"refused":0,"unrecorded":0}
  left: Number(0)
 right: 16
```

## The fix

**Every arrival a client's cancel may cover is minted its attempt as the shard drains it, and a client's cancel
takes its bound then.**

- `Shard::arrival` stamps each message as it leaves the mesh, in the order the connection's relay sent it: a client's
  bundle, scan page or object operation is minted its attempt there, and a client's cancel takes `next_attempt` as its
  bound. The inbox holds each message beside its stamp, and the loop passes it to the handler.
- So a cancel covers exactly what its connection sent before it, whatever order the levels then take them in: a
  bundle it names waiting at a lower level is still covered when its turn comes, and a retry sent after it, taken
  first at a higher level, never is.
- A cancel, a client's or a peer's, now waits at System. Where it waits changes nothing it covers, so it is taken
  ahead of every backlog.
- A scan page still queued when its cancel was handled is answered by the cancel alone: its start asks the cancel board
  whether its attempt is covered, and drops it unread if it is (`shard/scan.rs`). Before, a page's cancel stopped only
  a page already served (`walks.cancel_served`), and the fence kept the cancel behind the page.
- An object task's internal bundle is minted as it is handled, as before: no client's cancel names it.
- **A cancel taken before its bundle follows the bundle's forward.** Since the cancel waits at System and its bundle at
  its level, a cancel written with its bundle is now handled first, when nothing of the bundle has been forwarded, so
  F75's peer cancel went to no node and the node holding the shares ran them all, their answers dropped at the origin.
  The workspace run found it (below). A forward is now checked against the cancel board as it is queued
  (`flush_forwards`, `CancelBoard::bound`): where this node holds a cancel covering the forward's attempt, the peer
  cancel goes down the same lane right behind it (`send_peer_cancel`), as it would had the cancel come second.

## Alternatives rejected

- **Fence the cancel at the highest level its connection used.** It would still be taken behind a retry sent after it
  at a level above that, and would wait behind every connection's backlog at that level.
- **Have a client wait for a cancel's acknowledgement before it retries.** F75 lets a client retry at once, and the
  server, not every client, is where the order is known.
- **Bound a cancel by the inbox's own sequence numbers.** They are the drain order too, but the board, the peers and
  every forward already speak in attempts.

## Invariants to uphold

- **A client's bundle, page and object operation are minted their attempts as their shard drains them**, in their
  connection's order, and nowhere else.
- **A client's cancel takes its bound as it is drained**, and so may wait anywhere.
- **A page's start consults the cancel board**, since its cancel may be handled while the page waits.
- **A connection's end is still a fence** behind the lowest level the connection used: it drops the principal every
  older bundle is judged by.
- **A cancel follows every forward of the bundle it covers**, whichever was handled first: `forward_cancel` sends it to
  the nodes already owed shares, and `flush_forwards` behind a forward queued after it.

## Still open

- Nothing known. A peer's cancel names its own bound, minted on its origin shard, and is unchanged.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cancel::a_retry_at_a_higher_level_after_a_cancel_is_answered` | the Standard retry sent after the cancel is answered `Cancelled` |
| `cancel::a_cancel_is_taken_ahead_of_every_connections_bulk_backlog` | the cancel waits seconds behind another client's three hundred Bulk gets |
| `scan_frames::a_page_cancelled_in_its_shards_queue_is_never_read` | a page whose cancel was handled while it waited is read to its end once its turn comes |
| `server::cancel::tests::a_bound_is_what_its_cover_is_judged_by` | the board offers no bound for a forward to be checked against |
| `cluster_fixture::a_cancel_follows_a_forward_to_the_node_that_holds_it` (F75's) | with the peer cancel behind a covered forward reverted, node one refuses none of the sixteen gets it was forwarded and runs them all |

## Related

- [F75](../../features/client-cancel.md), the cancel and its bound.
- [F174](../../features/latency-levels-in-the-shard.md), the inbox whose levels reordered what F75 relied on.
- [F144](../../features/scan-pages-on-the-wire.md), a scan's page on the wire and its cancel.
