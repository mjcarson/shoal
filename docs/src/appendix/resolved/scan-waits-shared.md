# 405. One principal's scan pages waiting on their floors took every waiting place of a shard, and a cancelled page's wait held its place

## Symptom

A cluster's shard holds at most four of a client's scan pages waiting on their floors and barriers for each place in
its scan class, eight by default ([F152](../../features/cluster-scan-pages.md)). One connection could keep all eight:
eight pages at a floor its copy would not reach in 250 ms, asked again as each was refused. Every other principal's
page that needed a wait, every `Quorum` scan's first page of a group among them, was shed `Shedding` for as long as
it did. And a page its client cancelled, or whose connection ended, kept its waiting place until its wait ended,
which for a barrier against a partitioned leader is the page's whole deadline, up to 30 s.

## Cause

`Walks::waiting_full` counted a shard's waiting pages in all and no one's apart from the rest: [F148](../../features/scan-shares.md)'s
fair share covers the scan class and the scan budget, not the waits F152 placed before the class
(`shoal-core/src/server/shard/walk.rs`). The wait task joined its groups' waits and looked at the page's watch only
once they were all done (`wait_for_copies`, `shoal-core/src/server/shard/scan.rs`).

## Evidence

Found by a fresh reader's review of F152 (2026-11-15), by reading. **Reproduced** by
`one_principals_waits_never_take_every_waiting_place` (`cluster_fixture.rs`), in which alice sends eight pages at once
to node one, each at a floor a thousand entries past its copy, and bob sends one beside them, on the tree before the fix:

```text
thread 'one_principals_waits_never_take_every_waiting_place' (3344337) panicked at shoal/tests/cluster_fixture.rs:32332:5:
bob's page beside alice's waiting ones was answered Err(Server { query_id: Some(01a1e0ef-b511-7dd0-a622-ad00f4f4c493), index: None, code: Shedding, msg: "this shard holds as many scan pages waiting on their floors and barriers as it may" })
```

The cancelled page's held place was not reproduced.

## The fix

- **A principal holds at most half of a shard's waiting places** (`WaitingPages`, counted in all and by principal, and
  `Walks::waiting_full`, which says which bound a page met): a page past it is shed `Shedding` by name, *holds its share
  of this shard's scan pages waiting on their floors and barriers*, and counted among those shed for the waiting bound.
  A shard of one place keeps one a principal.
- **A page's waits end the moment it is gone**: the wait task races its joined waits against the page's watch, read
  every 10 ms (`GONE_EVERY`), so a page its waiter gave up or its client cancelled gives its waiting place back at once.
  It goes back to its host marked given up (`Waited::abandoned`), which counts it so and answers nobody.

## Alternatives rejected

- **A fair share of the waiting places, as F148's of the class.** A waiting page takes no place in the class and holds
  a count only for a quarter second or a barrier's round; half of them a principal bounds one tenant the same way with
  no turns to keep.
- **A count a connection.** A principal of many connections, a service account's, would take every place anyway.

## Invariants to uphold

- **No principal holds more than half of a shard's waiting places**, at least one.
- **A page that is gone holds no waiting place**: its waits are raced against its watch.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `one_principals_waits_never_take_every_waiting_place` (`cluster_fixture.rs`) | One principal's waiting pages shed another's page for the waiting bound. Since [Resolved #463](scan-turn-after-asking-again.md) bob asks his page again under one scan's identity, as a client does |

## Related

- [F152](../../features/cluster-scan-pages.md), the waits a cluster's page makes before it takes a place.
- [F148](../../features/scan-shares.md), a principal's share of the scan class and the budget.
- [Resolved #406](scan-barrier-apply-bounded.md) and [#407](scan-wait-path.md), found by the same review.
