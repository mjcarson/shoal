# 402. A client that did not cancel abandoned pages gave a page's place back before its node did

## Symptom

A client built with `cancel_abandoned(false)` that dropped a scan, or gave a page up at its wait, gave the page's place
on its connection back at once, while its node, which was sent no cancel, still owed the page and held its place until
it wrote its answer. The client then placed another page there, and its node shed it `Shedding` for the connection's
bound of eight, the retry and back-off [Resolved #386](scan-pages-held-to-the-bound.md) removed.

## Cause

A page's ask gave its place back however it ended (`PlaceHeld`, `shoal-client/src/client/scans.rs`), and its slot was
forgotten as its cancel was sent (`cancel_owed`), which is right only where a cancel is sent: the node takes a page's
cancel as giving its place back. A client that sends none sent nothing, so its count went down and its node's did not.

## Evidence

Found by the After M24 exit's review of the client half (2026-11-15), by reading. **Reproduced** by
`a_client_sending_no_cancels_keeps_a_pages_place_until_its_answer` (`scans.rs`): a client that sends no cancels, one
connection for its scans, its page held before its reads by `faults::hold_walk_reads`, and its scan dropped, on the tree
before the fix:

```text
thread 'a_client_sending_no_cancels_keeps_a_pages_place_until_its_answer' (3387820) panicked at shoal/tests/scans.rs:964:5:
assertion `left == right` failed: a client that sends no cancels gave a page's place back while its node still owed the page
  left: 0
 right: 1
```

## The fix

**A client that sends no cancels leaves an abandoned page's slot to its connection's reader**, closed
(`leave_to_reader`): the page's waiter carries an open flag the abandoning sets down, and the reader, as the answer
arrives, gives the place back, drops the answer and forgets the slot, as it does a closed stream's; a connection that
ends gives back every place it owed, as it always did. The ask's place guard keeps the place in that case. A page no
connection owes, never written or written to a connection whose reader had already stopped, is forgotten at once with
its place, since nothing will answer it.

## Alternatives rejected

- **The place given back after a wait.** A node holds a page as long as it takes to answer it, so any wait is a guess.
- **Cancels sent anyway.** A client that turned them off asked for nothing to be sent behind its pages.

## Invariants to uphold

- **A page's place on its connection is given back no sooner than its node gives back its own**: at its answer, at its
  cancel, or when its connection ends.
- **A slot left to a reader is closed**, so nothing of its answer reaches a channel another query may hold by then.

## Still open

~~Nothing.~~ A left slot outlived a connection that ended before its answer came, until
[Resolved #412](left-page-slot-forgotten.md).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_client_sending_no_cancels_keeps_a_pages_place_until_its_answer` (`scans.rs`) | An abandoned page's place goes back while its node still owes the page, or never goes back once it answers |

## Related

- [Resolved #386](scan-pages-held-to-the-bound.md), a connection's eight places, and [F75](../../features/client-cancel.md),
  a client's cancels.
- [Resolved #141](recycled-stream-channels.md), a closed stream's late answer dropped by the reader.
