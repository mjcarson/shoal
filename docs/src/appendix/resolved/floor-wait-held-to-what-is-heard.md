# 417. A scan page's floor nothing had committed held a shard's waiting place for 250 ms at no cost

## Symptom

A client's page naming a floor up to 4,096 entries past its copy's last log entry was waited for `FLOOR_WAIT`, 250 ms,
before its group's tablets were refused ([F152](../../features/cluster-scan-pages.md)), however idle the group: a floor no
copy had committed, and none would. Each such page held one of its shard's waiting places, eight by default, half a
holder's, for the whole 250 ms, at a first draw the page sets to a byte. Two principals with `scan`, or on a node that
authenticates nobody two connections ([Resolved #401](anonymous-scan-share.md)), sending such pages again and again held
every waiting place of a shard, and every other page that had to wait, every `Quorum` scan's first page of a group among
them, was shed `Shedding` for as long as they did.

## Cause

`Shard::page_copies` and `reads::scan_wait_on_group` (`shoal-core/src/server/shard/scan.rs`, `reads.rs`) judged a floor by
its copy's last log entry and a slack of 4,096 entries, which is how far behind a copy may be in receiving entries a
quorum committed, and waited the rest for `FLOOR_WAIT` whether or not anything committed it.

## Evidence

Found by M25's security review of the node half (2026-11-15), by reading. **Reproduced** by F152's own row, restated to
hold a floor a thousand entries past anything its copy has heard of to a replication round, on the tree before the fix:

```text
thread 'a_page_waits_briefly_for_its_floor_then_refuses' (3523789) panicked at shoal/tests/cluster_fixture.rs:32181:5:
a copy behind a floor it has heard of nothing near refused after 250.682368ms
```

## The fix

**A page's floor past everything its copy has heard of is waited for at most `FLOOR_UNHEARD_WAIT`** (50 ms, a replication
round): what a copy has heard of is its last log entry or the commit its leader last reported (openraft's
`cluster_committed`), and a floor some voter reached is heard of within a round. A floor it has heard of keeps
`FLOOR_WAIT`, and a barrier's index, which the leader just named, keeps it too. The far check, refusing at once, is
held to what is heard as well.

## Alternatives rejected

- **A floor past the copy's log refused at once.** A copy behind its leader by a replication round would send every
  page that carried a fresher copy's boundary to another copy, a write load's ordinary lag a round trip each.
- **The waiting places counted by principal, not holder.** An anonymous node's connections would share one half again
  (#401's defect), and two named principals still fill them.

## Invariants to uphold

- **A floor no copy has committed holds a waiting place no longer than a replication round.**
- **A barrier's need, and a floor a copy has heard of, are waited for `FLOOR_WAIT`.**

## Still open

A floor a principal names past what its copy has heard of still costs a waiting place for 50 ms: an authorized principal
can shed other waiting pages five times less cheaply than before, not never.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_page_waits_briefly_for_its_floor_then_refuses` (`cluster_fixture.rs`, restated) | A floor nothing committed holds its page 250 ms |

## Related

- [F152](../../features/cluster-scan-pages.md), the page's waits, and [#405](scan-waits-shared.md), the waiting places.
- [Resolved #418](page-barriers-capped.md), found by the same review.
