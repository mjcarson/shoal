# 413. A scan's page written to a connection whose reader had stopped waited out its whole wait

## Symptom

A scan's page written to a connection whose reader stopped between the connection's checkout and the page's being
counted owed, as a node restarting under the write stops it, was answered by nothing and waited its whole wait, 15 s on a
cluster and 45 s on a standalone node, before its tablets were asked again; a client that sends no cancels left its slot
to the reader that was gone ([Resolved #412](left-page-slot-forgotten.md)).

## Cause

`AskFront::write` (`shoal-client/src/client/scans.rs`) asked whether the connection's reader had stopped after giving the
connection back to its pool, and bb8's return asks the manager's `has_broken`, which takes the stopped reader's mark: the
check after it never found one.

## Evidence

Found by M25's security review of the client half (2026-11-15), **established by reading the source** and bb8 0.8.6's
`put_back`. Not reproduced: the window is between a connection's checkout and the page's frame being owed.

## The fix

**The mark is read before the connection goes back to its pool**, and a page written to a connection whose reader had
stopped is forgotten at once, its slot and its place with it.

## Alternatives rejected

- **A mark the pool's return leaves in place.** The pool depends on taking it, so a broken connection is closed once.

## Invariants to uphold

- **A page's ask reads its connection's state before the connection leaves its hands.**

## Still open

Nothing.

## Tests

None of its own: the window cannot be made to happen through a test. The scan suites run every path the fix touches.

## Related

- [Resolved #402](uncancelled-page-place.md), whose fix depends on this check, and [#412](left-page-slot-forgotten.md).
