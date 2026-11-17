# 425. An inline object's write in place or append answered offset 0, not where its bytes went

## Symptom

A write in place or an append to an object held inline answered `offset: 0` and `length: 0`, whatever it wrote and
wherever. The client hands that offset on as `ObjectInfo::offset`, which says "where a write in place or an append put
its bytes". For an append that is the only way a caller learns where its bytes landed, since another appender may have
moved the end between its read and its commit. The same write to a striped object answered where its bytes went. So did
neither an append that moved an inline object to stripes: it answered 0 too.

## Cause

`ObjectTask::write` (`shoal-core/src/server/shard/objects/write.rs`) handles an inline object in two calls:
`rewrite_inline`, which commits the object's new bytes in its entry, and `move_to_stripes`, which commits them as the
object's first stripes when they pass the pool's inline threshold. Both answer through `done(&next, 0)`, whose offset
and length are zero. The striped path sets the answer's offset and length after its stripes commit, since "an append is
told only here". The inline path returned the answer as `rewrite_inline` or `move_to_stripes` made it. Truncate shares
both helpers and answers no offset, which is right for it, so the helpers' answer was never wrong for their first caller.

## Evidence

**Reproduced** by a test against the unfixed tree, and found by reading the object layer while mapping inline bytes for
[a listing's fields kept apart](../../future-work/scans/bucket-listing.md#what-a-listing-reads).

`an_inline_write_says_where_its_bytes_went` (`shoal/tests/objects.rs`) puts 1,000 bytes inline, appends 100, writes 10
at 40, and on a node with devices appends 10 KiB to a 10 KiB object so it moves to stripes. Against the unfixed tree:

```text
---- an_inline_write_says_where_its_bytes_went stdout ----
thread 'an_inline_write_says_where_its_bytes_went' panicked at shoal/tests/objects.rs:854:5:
assertion `left == right` failed: an inline append said its bytes went elsewhere
  left: 0
 right: 1000
```

## The fix

**The inline path's answer says where its bytes went**, as the striped path's does: once `rewrite_inline` or
`move_to_stripes` answers `Done`, `write` sets the answer's offset to where the write landed (the entry's size for an
append, the asked offset for a write in place) and its length to the bytes written. Set at the call site, not inside the
helpers, so truncate, which shares them, answers as it did.

## Alternatives rejected

- **Pass the offset into `rewrite_inline` and `move_to_stripes`.** Truncate calls both, and has no offset to give; a
  helper that takes one for some callers and not others reads as though truncate's were lost.
- **Leave the inline answer and document it.** A caller that appends cannot tell an inline object from a striped one,
  and an answer whose meaning depends on the object's size is one nobody can use.

## Invariants to uphold

- **A write in place's or an append's `Done` names where its bytes went and how many**, whether its object is held
  inline, striped, or moved to stripes by it. An append's offset is the end it read and committed against, never one read
  again after its commit.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_inline_write_says_where_its_bytes_went` (`objects.rs`) | An inline append answers offset 0 where it landed at 1,000, a write in place 0 where it landed at 40, and an append that moved its object to stripes 0 where it landed at 10 KiB |

## Related

- [F80](../../features/object-wire.md), the object frames and `ObjectInfo`, and [F86](../../features/replicated-pools.md),
  writes in place and appends.
- Items 424 and 426, found the same day in the same reading.
