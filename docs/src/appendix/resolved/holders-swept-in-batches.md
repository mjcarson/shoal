# 420. Every new connection of a node that authenticates nobody walked every holder's count under one lock

## Symptom

Since [Resolved #401](anonymous-scan-share.md) each connection of a node that authenticates nobody is a holder of its own,
and the first page of each made a count for it in the node's map of holds, which forgot every count nothing held as each
new one was made, under one lock every shard shares: with many connections open, each new one cost every shard a walk of
them all under that lock.

## Cause

`PrincipalHolds::of` (`shoal-core/src/server/scan_shares.rs`) swept the map at every count it made, which cost little while
a node's holders were its principals.

## Evidence

Found by M25's security review of the node half (2026-11-15), **established by reading the source**.

## The fix

**The map is swept once it has doubled since its last sweep**, at least 64 counts: a walk of every count is paid once for
as many counts made, and the map holds at most twice its live counts and 64.

## Alternatives rejected

- **A count dropped from the map by the last holder's drop.** Every drop would take the lock; a sweep is rarer.

## Invariants to uphold

- **The map of holds stays within twice its live counts and 64**, and a live count is never forgotten.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `holders_that_come_and_go_are_swept_as_the_map_doubles` (`shoal-core`'s `scan_shares`) | The batched sweep lets the map grow past its bound or forgets a live count; a sweep at every count, the defect's, passes it too, its cost being the lock's |

## Related

- [Resolved #401](anonymous-scan-share.md), a connection's own share, and [#417](floor-wait-held-to-what-is-heard.md).
