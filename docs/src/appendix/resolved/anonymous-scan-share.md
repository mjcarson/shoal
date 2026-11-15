# 401. On a node that authenticates nobody, one slow reader shed every client's scans

## Symptom

On a node without authentication, one client's connection that stopped reading, its eight scan pages of the most answer
answered and unwritten, held half the node's scan budget, and every other client's page past that was shed `Shedding`,
*an unauthenticated client's scan answers waiting to be written hold its share of this node's scan budget already*,
while the other half of the budget sat free, until the stall bound ended the slow connection, 30 s unless set. F152's
waiting places were held the same way: every connection's pages waiting on floors and barriers counted as one
principal's, half the places at most between them.

## Cause

[F148](../../features/scan-shares.md) counts what a principal's unwritten answers hold against half the budget, and
[Resolved #405](scan-waits-shared.md) a principal's waiting pages against half a shard's waiting places, and every
connection of a node that authenticates nobody is the one principal `ScanPrincipal::Anonymous`
(`shoal-core/src/server/scan_shares.rs`, `Shard::handle_scan_frame` and `Shard::wait_for_copies` in
`shoal-core/src/server/shard/scan.rs`). A share among tenants became one tenant's whole share.

## Evidence

Found by the After M24 exit's review of the node half (2026-11-15), by reading. **Reproduced** by
`a_slow_reader_on_a_node_that_authenticates_nobody_holds_only_its_own_share` (`scan_frames.rs`), a connection that reads
nothing owing pages until it is held to its share, and another client's page of the most answer asked beside it, on the
tree before the fix:

```text
thread 'a_slow_reader_on_a_node_that_authenticates_nobody_holds_only_its_own_share' (3383524) panicked at shoal/tests/scan_frames.rs:1324:5:
another client's page was refused for the slow reader's share: Some((Shedding, "an unauthenticated client's scan answers waiting to be written hold its share of this node's scan budget already"))
```

## The fix

**On a node that authenticates nobody, what a connection's pages hold is counted by connection**: a page's *holder* is
its principal, or `ScanPrincipal::Connection` of its connection where its principal is anonymous
(`ScanPrincipal::holder`). The budget's half (`HeldBytes`) and the shard's waiting half (`waiting_full`, `Waiting`) are
counted by the holder; the scan class's fair share is still counted by the principal, which on such a node contends
with nobody, as before. A named principal's connections share one share, as F148 has it.

F148's two rows of a principal's share across connections, which held every raw connection to be one principal, now
run against a node that authenticates alice and connections that prove they are hers (`raw_with`, SCRAM over a raw
socket), which is what they meant.

## Alternatives rejected

- **A share of the budget an operator names.** A setting to choose for a node that knows nothing of its tenants, where
  the connection is the only thing it can tell apart.
- **No share at all without authentication.** One slow connection could then hold the whole budget, F148's defect again.
- **The class's fair share by connection too.** A client's many connections would take more of the class than one
  tenant should, which a principal's share exists to stop; and on such a node there is only one tenant to share it with.

## Invariants to uphold

- **On a node that authenticates nobody, no connection holds another's share of the budget or of the waiting places.**
- **A named principal's connections share one share** of each.
- **The class's fair share is a principal's**, never a connection's.

## Still open

Many slow connections of a node that authenticates nobody can between them hold the whole budget, each its own half
at most, until the stall bound ends them: such a node cannot tell its tenants apart, and its pages past the budget are
shed by the budget itself. Each connection's count is made and forgotten in batches since
[Resolved #420](holders-swept-in-batches.md), which found the sweep at every count a walk of them all.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_slow_reader_on_a_node_that_authenticates_nobody_holds_only_its_own_share` (`scan_frames.rs`) | Another client's page beside a slow reader is shed for the reader's share |
| `a_principals_unwritten_answers_hold_at_most_its_share_of_the_budget` (`scan_frames.rs`, alice's since #401) | A named principal's connections hold more than one share between them |
| `a_principals_burst_of_pages_is_held_to_its_share` (`scan_frames.rs`, alice's since #401) | A named principal's burst across connections passes its share |

## Related

- [F148](../../features/scan-shares.md), a scan's share a principal.
- [Resolved #396](principal-share-reserved-at-admission.md), a principal's burst held to its share, and
  [#405](scan-waits-shared.md), a principal's waiting places.
