# 424. A late retry of an inline put made a replaced or deleted object current again

## Symptom

A put whose answer is lost is sent again under the same identity, and a put of the same identity is the same put
([F80](../../features/object-wire.md)). For an object held inline, a retry that arrived after a newer put had replaced
the object, or after a delete had removed it, committed again: the replaced object became current over the newer one,
and the deleted one came back. The newer put and the delete had both been acknowledged. A striped put's retry is refused
`Gone` in both cases, since its registration refuses an id its entry names retired.

## Cause

`ObjectTask::put_inline` (`shoal-core/src/server/shard/objects/put.rs`) checked one thing before committing: whether the
path's entry already named its object, live, which a retry of a put that committed finds. An inline put registers
nothing, so the check that refuses a retired id, which `register` makes for a striped put, was never made for one. A
replace had retired the first object (`made` retires the object it replaces), so the retry found another object live,
built its entry over it, and committed, its own id now live while still in the retired list it copied.

A delete went further. `ObjectTask::delete` (`shoal-core/src/server/shard/objects/mod.rs`) kept an entry, retired, only
when its objects had stripes, and dropped a plain inline entry with its row. Nothing then named the deleted id at all,
so even a guard on the retired list would have found nothing.

## Evidence

**Reproduced** by a test against the unfixed tree, and found by reading the object layer while mapping inline bytes for
[a listing's fields kept apart](../../future-work/scans/bucket-listing.md#what-a-listing-reads).

`a_late_retry_of_a_replaced_put_is_refused` (`shoal/tests/objects.rs`) puts an object under an identity, replaces it
under another, and sends the first put again; then puts one under an identity, deletes it, and sends that put again; each
held inline on a node of no devices, then striped on a node with them. Against the unfixed tree the inline retry after
the replace committed, at the third content version, as a third write:

```text
thread 'a_late_retry_of_a_replaced_put_is_refused' panicked at shoal/tests/objects.rs:830:63:
called `Result::unwrap_err()` on an `Ok` value: ObjectInfo { object: 2169884147294651545347619100667347378,
content_version: 3, size: 4096, created_ms: 1794886098151, modified_ms: 1794886098151, checksum: 3577511182695835932,
attributes: None, offset: 0 }
```

## The fix

- **An inline put refuses an id its entry names retired**, `Gone`, by the same refusal a striped put's registration
  makes (`ObjectTask::retired_refusal`, which both paths answer): the id was replaced or deleted after it committed, or
  given up, and is never made current again under it.
- **A delete retires the object it deletes whether it is held inline or striped**: the entry is kept, not live, its id
  retired, until reclamation forgets the id and removes the entry, and its row with it when it was the last. A deleted
  entry keeps none of the object's bytes, so its row stops carrying them through every commit; it still says the object
  was held inline. On a node with no object store that reclamation runs since
  [Resolved #426](reclaim-without-a-store.md).

## Alternatives rejected

- **Register an inline put before its commit**, as a striped put does. That is a second commit for every small put,
  where X10 measured an inline put at one ([its record](../../object-storage/stripe-row-costs.md#4-an-object-held-inline)).
  The guard needs only the retired list a replace and a delete already keep.
- **Answer a late retry `Done`, as the put that committed.** Its answer would name an object that is no longer at the
  path. `Gone` says what happened, and a client that minted the identity puts again under a new one, as it does for a
  striped put.
- **Keep a deleted inline entry's bytes.** Nothing reads a deleted object's bytes, and every commit of the row would
  carry them until the entry is removed.

## Invariants to uphold

- **A put never makes current an id its entry names retired**, inline or striped. The guard lasts while the id is
  retired: once reclamation forgets it, past its grace, a retry finds nothing and is a new put, as a striped put's is.
- **A delete retires what it deletes, and keeps its entry until reclamation removes it.** No delete drops an entry that
  names a live object, since only the retired id refuses a late retry.

## Still open

The window after reclamation forgets an id, at least `reclaim_grace` (five minutes by default) after the replace or the
delete, during which a retry delayed longer would be taken as a new put. A striped put has the same window.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_late_retry_of_a_replaced_put_is_refused` (`objects.rs`) | An inline put's late retry commits over the newer put that replaced it, or brings back an object a delete removed; its striped half holds both paths to one answer |
| `a_node_without_a_store_reclaims_its_inline_objects` (`objects.rs`) | A deleted inline entry is never removed on a node with no store, which the kept entry now relies on |

## Related

- [F92](../../features/reclamation-and-device-lifecycle.md#a-put-retires-what-it-replaces-and-a-given-up-try-retires-itself),
  where a striped put's guard and a delete's retirement are described.
- [Resolved #425](inline-write-offset.md) and [Resolved #426](reclaim-without-a-store.md), found in the same reading.
