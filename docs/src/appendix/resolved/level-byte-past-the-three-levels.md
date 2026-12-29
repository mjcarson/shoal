# 509. A level byte past the three levels was read as one of them

## Symptom

`LatencyLevel::from_byte` (`shoal-proto/src/shared/levels.rs`) read a byte above 3 by its low two bits: 4 and 8 as
none, but 5 as Critical, 6 as Standard, 7 as Bulk and 9 as Critical again. Its doc says *a byte past the three levels
is read as none, since a level is never a reason to refuse a request*.

It reads a forward's preamble byte ([F174](../../features/latency-levels-in-the-shard.md), `peer/forward.rs`) and,
since [F179](../../features/latency-levels-in-the-object-store.md), an object lane request's level byte
(`peer::chunk::level_of`). Every build writes `as_byte`, 0 to 3, so nothing was served at a wrong level. A later
build that gave the byte new values would have had them served here as one of the three, where they should run at their
kind's default.

## Cause

`from_byte` shifted its byte into a frame header's two level bits (bits 9 and 10, `LEVEL_SHIFT`) and read them back
through `of_flags`, which masks every bit but those two. The byte's higher bits landed on flags `of_flags` never reads,
so they were dropped rather than making the byte name no level. `of_flags` is right for a header, whose other bits are
other flags; a byte of its own has no other bits to keep.

## Evidence

**Established by reproducing it.** F179's head test first asserted the doc's contract for a byte of 9 and failed
(*left: Some(Critical), right: None*), and filed the item. The unit test
`every_byte_past_the_three_levels_reads_as_none` was written first and run on the unfixed tree, at `1b38426c`
(`reef test -p shoal-proto --lib every_byte_past_the_three_levels`, 2026-12-29):

```text
running 1 test
test shared::levels::tests::every_byte_past_the_three_levels_reads_as_none ... FAILED

failures:

---- shared::levels::tests::every_byte_past_the_three_levels_reads_as_none stdout ----

thread 'shared::levels::tests::every_byte_past_the_three_levels_reads_as_none' (1316326) panicked at shoal-proto/src/shared/levels.rs:308:13:
assertion `left == right` failed: byte 5
  left: Some(Critical)
 right: None
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace


failures:
    shared::levels::tests::every_byte_past_the_three_levels_reads_as_none

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 527 filtered out; finished in 0.00s

error: test failed, to rerun pass `-p shoal-proto --lib`
```

## The fix

`from_byte` returns none for any byte above `0b11` before it reads the bits, so only 0 to 3 go through `of_flags`. It
stays a `const fn`, and its doc is unchanged, since it now holds. `as_byte` and every byte a build writes are unchanged,
so no wire version moves and a forward or lane request from any build reads as it did.

## Alternatives rejected

- **A match of its own** (`1 => Critical, 2 => Standard, 3 => Bulk, _ => None`). It would keep the levels' numbering
  a second time beside their header bits, which `as_byte` derives its byte from. The guard keeps the one mapping.
- **Refusing the byte.** The levels' rule ([F173](../../features/latency-levels-on-the-wire.md)) is that a level is
  never a reason to refuse a request: one whose level a build does not know runs at its kind's default. A refusal would
  turn a later build's new level into a failed forward or lane request between the nodes of a mixed cluster.

## Invariants to uphold

- **A level byte or level bits a build does not know read as none, never as a level and never refused.** The request
  runs at its kind's default (`LatencyLevel::or_default`).
- **`from_byte` and `as_byte` stay inverse over 0 to 3,** and every other byte reads as none.

## Still open

None.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `every_byte_past_the_three_levels_reads_as_none` (`shoal-proto/src/shared/levels.rs`) | Fails at byte 5, *left: Some(Critical), right: None*, as above |
| `a_lane_requests_level_rides_its_head_and_none_encodes_as_before` (`shoal-proto/src/shared/protocol/peer/chunk.rs`) | A lane head whose level byte is 9 reads `level_of` as Critical, where it should read none |

## Related

- [F173](../../features/latency-levels-on-the-wire.md), the levels and their rule that a level never refuses a request.
- [F174](../../features/latency-levels-in-the-shard.md), the forward's preamble byte.
- [F179](../../features/latency-levels-in-the-object-store.md), the object lane head's byte, whose test found it.
