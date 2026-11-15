# 412. A client that sent no cancels kept a page it left to a connection that ended, its slot and its socket

## Symptom

A client built with `cancel_abandoned(false)` that dropped a scan or gave a page up left the page's slot to its
connection's reader, closed, since [Resolved #402](uncancelled-page-place.md), so the reader gave its place back as its
answer came. When the connection ended first, as a node killed or restarted ends it, nothing answered the page: its
slot stayed in the client's channel map for the life of the process, and with it the connection's write half and its
socket, so repeated failovers grew the client's open files without bound.

## Cause

`ReplyRelay::fail_waiting` (`shoal-client/src/client.rs`) gives back the place of every page its connection owed and
forgets a stream bundle's slot, which nobody else releases; a page's slot it forgot only by failing its waiter, which a
closed slot is not sent. A page's waiter holds what its connection owes it, the connection's shared write half among it.

## Evidence

Found by M25's security review of the client half (2026-11-15), by reading. **Reproduced** by
`a_client_sending_no_cancels_forgets_a_left_page_when_its_connection_ends` (`scans.rs`): a page held on its node, its scan
dropped by a client that sends no cancels, and the connection cut by a forwarder, on the tree before the fix:

```text
thread 'a_client_sending_no_cancels_forgets_a_left_page_when_its_connection_ends' (3512986) panicked at shoal/tests/scans.rs:1096:5:
a page left to a connection that ended kept 1 slots and 0 places
```

## The fix

**A connection that ends forgets every page slot left to it**, closed, as it forgets a stream bundle's: nothing will
answer it, and its place goes back with it as before. A hidden `Shoal::channel_slots` counts a client's slots for the test.

## Alternatives rejected

- **A left slot timed out.** Its node holds the page as long as it takes to answer; only the connection's end says
  nothing will.

## Invariants to uphold

- **No slot outlives the connection that owed it**, a page's left to its reader included.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_client_sending_no_cancels_forgets_a_left_page_when_its_connection_ends` (`scans.rs`) | A left page's slot, and its socket, outlive the connection that owed it |

## Related

- [Resolved #402](uncancelled-page-place.md), the slot left to the reader.
- [Resolved #413](stopped-reader-checked-before-return.md) to [#420](holders-swept-in-batches.md), found by the same review.
