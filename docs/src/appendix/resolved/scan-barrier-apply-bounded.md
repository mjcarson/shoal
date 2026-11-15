# 406. A cluster's `Quorum` scan page waited its whole deadline for its copy to apply through its barrier

## Symptom

A `Quorum` page whose copy could not apply through its group's barrier, a follower whose leader's appends to it were
lost, waited for it until the page's deadline, five seconds by default and up to thirty, holding a waiting place all
that time. A page at `One` behind its floor waits at most `FLOOR_WAIT` (250 ms) and is refused at once when its copy
is far short of the floor ([F152](../../features/cluster-scan-pages.md)), since another copy is a page away; past a
barrier neither bound held.

## Cause

A page's barrier and its copy's apply were waited for by a get's `wait_on_group`, which waits for the apply through the
barrier until its read's deadline, and the page passed it its whole deadline (`wait_for_copies`,
`shoal-core/src/server/shard/scan.rs`; `wait_on_group`, `shard/reads.rs`).

## Evidence

Found by a fresh reader's review of F152 (2026-11-15), by reading. **Reproduced** by
`a_quorum_pages_apply_wait_is_bounded_after_its_barrier` (`cluster_fixture.rs`), in which node zero's appends to node
one are cut and a write commits on zero and two, and node one is asked a `Quorum` page of the group's tablet with a
deadline of five seconds, on the tree before the fix:

```text
thread 'a_quorum_pages_apply_wait_is_bounded_after_its_barrier' (3344336) panicked at shoal/tests/cluster_fixture.rs:32396:5:
a copy that could not apply through its barrier refused after 5.003760548s
```

## The fix

A scan's page waits on a group by a wait of its own (`scan_wait_on_group`, `shard/reads.rs`): its barrier, where it
takes one, within the page's deadline as a get's is; then, once its need is known, the same rules as a floor's: a copy
that takes no entries, or one more than `FLOOR_LOG_SLACK` entries short of its need, is refused at once, and the rest is
waited for at most `FLOOR_WAIT`, never past the page's deadline. A get's own wait is unchanged.

## Alternatives rejected

- **A page's deadline shortened for a barrier.** The barrier itself may need its round to a leader on another node, and
  an election to end; the apply after it is what one copy can do and another may do sooner.

## Invariants to uphold

- **A scan page's copy is waited for at most `FLOOR_WAIT` once its need is known**, a barrier's or a floor's.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_quorum_pages_apply_wait_is_bounded_after_its_barrier` (`cluster_fixture.rs`) | A copy that cannot apply through its barrier holds its page to the deadline |

## Related

- [F152](../../features/cluster-scan-pages.md), the waits of a cluster's page.
- [F41](../../features/read-consistency.md), a get's barrier and its wait.
- [Resolved #405](scan-waits-shared.md) and [#407](scan-wait-path.md), found by the same review.
