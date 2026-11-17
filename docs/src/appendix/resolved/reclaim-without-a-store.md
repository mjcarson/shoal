# 426. A node with no object store reclaimed nothing, so its inline objects' retired ids and deleted entries were kept forever

## Symptom

On a node that names no object cpu, which holds every object inline and needs no device
(`inline_object_never_touches_a_device`), nothing was ever reclaimed. Every replace of an inline object adds the id it
replaced to the entry's retired list, and every delete of one whose entry names a retired id keeps the entry, deleted.
Those ids and entries were never forgotten. A path replaced a million times held a million retired ids in its row, 24
bytes each, and since every commit rewrites its whole row, every later put, delete or tag change of any path in that
row wrote all of them again, through every replica's log and every merge.

## Cause

Each shard's reclamation task (`poll`, `shoal-core/src/server/shard/objects/reclaim.rs`) built its reclaimer only once
the node's object store existed, and skipped every pass until then. A node with no object cpu never starts a store, so
its reclaimer was never built. What a store is needed for is a striped object's chunks, which are removed through their
holders under seals. Forgetting an inline object's id, extent 0 and no stripes, and removing a deleted entry that names
nothing are commits of the entry's row alone, which any shard can make.

## Evidence

**Reproduced** by a test against the unfixed tree, and found by reading the reclaimer while mapping inline bytes for
[a listing's fields kept apart](../../future-work/scans/bucket-listing.md#what-a-listing-reads).

`a_node_without_a_store_reclaims_its_inline_objects` (`shoal/tests/objects.rs`) starts a node of no devices and no
object cpu, its reclamation polling every 100 ms with no grace. It puts one path three times, and puts another twice and
deletes it, then reads both rows through a walk. Against the unfixed tree, after 30 s the first still named its two
replaced ids and the second was still there, deleted, its two retired ids and its bytes beside it:

```text
thread 'a_node_without_a_store_reclaims_its_inline_objects' panicked at shoal/tests/objects.rs:1867:9:
a node without a store kept Some(ObjectEntry { path: "gone/kept", ... state: ObjectState { live: true, replacing: None,
retired: [Retired { object: 2169884382542743524617955071160721439, extent: 0 }, Retired { object: 2169884382551469726200910417086309030, extent: 0 }] }, ...
inline: Some([2, 33, 64, ...]), extent: 0 }) and Some(ObjectEntry { path: "gone/deleted", object: 0, ... state: ObjectState {
live: false, replacing: None, retired: [Retired { ..., extent: 0 }, Retired { ..., extent: 0 }] }, ... inline: Some([8, 39, 70, ...]) ... })
```

## The fix

**A node that names no object cpu runs its reclaimer at once, its store optional.** `poll` is told whether its node
starts a store (`store_starts`, from `resources.object_cpus`): a node that does waits for its store as before, and one
that does not builds its reclaimer at the first pass. The reclaimer holds the node's store as the shared cell the shard
holds (`Reclaimer::store`), and reaches it through `store()` and `needs_store()`. Without one it:

- **forgets inline objects' retired ids** past the grace, which `reclaim_object` does with no seal when the retirement's
  extent reaches no stripe, and **removes deleted entries** that name nothing, and their rows when they were the last;
- **leaves a striped object's retirement and a live object's floor waiting**, counted in the pool's `pending` figure and
  in a count of its own, which a pass says once at WARN, since only a holder removes a chunk;
- **runs no sweep of stray groups**, since it serves no slice.

## Alternatives rejected

- **Stop retiring inline objects.** An inline object has nothing to reclaim, so its retirement could be skipped. But the
  retired list is also what refuses a late retry of the put that made it ([Resolved #424](inline-put-retry-after-replace.md)),
  and a striped put's guard is the same list.
- **Refuse a node with buckets and no object cpu.** An inline-only pool needs no device, which is the configuration
  `inline_object_never_touches_a_device` holds working.
- **Forget a retired inline id at the commit that retires it.** Its grace is what lets a reader that began before the
  replace finish, and what keeps a late retry refused while a client could still send it.

## Invariants to uphold

- **What needs no holder is reclaimed on every node that leads it**: an inline object's id forgotten past its grace, a
  deleted entry that names nothing removed with its row when it was the last.
- **What needs a holder waits for a leader with a store, counted and said, never dropped.** A striped retirement and a
  floor stay in their entries until then ([item 427](../known-issues.md#427-a-cluster-node-with-no-object-store-that-leads-objectmeta-groups-never-reclaims-their-striped-objects)).
- **A node that names an object cpu never reclaims before its store starts**, so a retirement with stripes is never
  counted as left for want of a store that is only on its way.

## Still open

[Item 427](../known-issues.md#427-a-cluster-node-with-no-object-store-that-leads-objectmeta-groups-never-reclaims-their-striped-objects):
a cluster node with no store that leads a bucket's `ObjectMeta` groups leaves their striped retirements and floors
waiting until a leader with a store takes the group over.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_node_without_a_store_reclaims_its_inline_objects` (`objects.rs`) | A node of no store keeps an inline path's replaced ids and a deleted entry past 30 s with no grace |
| `a_replaced_and_a_deleted_object_are_reclaimed_on_one_node` (`objects.rs`) | A node with a store stops reclaiming a striped object's chunks once its reclaimer takes the store from its cell |

## Related

- [F92](../../features/reclamation-and-device-lifecycle.md#a-retired-object), reclamation.
- [Resolved #424](inline-put-retry-after-replace.md), which keeps a deleted inline entry for this reclaimer to remove,
  and [Resolved #425](inline-write-offset.md), found in the same reading.
