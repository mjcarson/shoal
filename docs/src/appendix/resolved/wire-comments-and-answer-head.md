# 366. Three comments in the wire's code said what it did not, and an object answer's head was pinned by no test

Four small things, found together on 2026-11-06 while [Q36](../../future-work/scans/contract.md#q36-the-cursor-and-the-frames-2026-11-06)
laid the scan frames out on [F80](../../features/object-wire.md)'s pattern. Three were comments that said what the
code does not. One was a test that did not reach far enough: nothing held an object answer's head to its bytes. Nothing
ran differently, but a reader of these lines reasoned from what was not so. Fixed on 2026-11-28, when the scans plan's
*Found on the way* reached it.

## Symptom

- **The client's object module said a read's checksum is checked "as the bytes come in".** Its *Checksums*
  paragraph (`shoal-client/src/client/objects.rs`) said so. `judge` checks it once, over the whole range, after the
  range is assembled. What the paragraph promised a caller was still true: a range that does not match is an error,
  never a value.
- **`PROTOCOL_VERSION`'s history said, at version 2, that the constant "is also mixed into every schema fingerprint".**
  It was, in its day. Since F48 a fingerprint folds in `CLIENT_WIRE_VERSION` instead, and
  `CLIENT_WIRE_VERSION`'s own comment says so. So the sentence was true of version 2 and false of the code.
- **A golden test's paragraph sat above another test.** `generated_rows_archive_to_frozen_bytes`
  (`shoal-proto/src/shared/objects.rs`) had no doc comment of its own. Its paragraph ("The generated rows' nested
  types archive to the same bytes they always have") sat above `a_label_is_ahead_at_another_tag_or_a_later_sequence`,
  whose comment then read as two.
- **No test pinned `ANSWER_HEAD_LEN` at 80.** `an_operation_that_cannot_be_right_is_malformed` pinned `OP_HEAD_LEN`
  at 56, and reached two of the operation's bytes on the way. Nothing held the answer's head at all. A field added
  to it, moved or widened would have passed every test and moved every offset a client of another build reads.

## Cause

- **The client's paragraph described a design, not the code.** F80 planned to check a read's checksum through a
  `Chain` as its frames arrived. The client never did that: it assembles the range and `judge` checks it whole.
  F109 found this, and F80's page was corrected then ("it never chained"). The module's own paragraph was not.
- **F48 moved the fingerprint's version and left the history alone.** F48 made the client lane's version
  `CLIENT_WIRE_VERSION`, folded into the fingerprint in `PROTOCOL_VERSION`'s place, so that a version only the peer
  lanes moved to does not orphan every client (`start_expr`, `shoal-derive/src/traits/fingerprint.rs`). The
  paragraph about version 2 was written in the present tense and was never put in the past.
- **A test was inserted between a paragraph and its test.** `a_label_is_ahead_at_another_tag_or_a_later_sequence`
  came with F93, and was placed directly under the golden test's comment, which then documented it instead.
- **The object frames' heads were held only by round trips.** `operations_round_trip` and `answers_round_trip`
  encode and decode with this build's own code, so a field that moved in both moved together and passed. They are
  fixed little-endian heads, never archives, so no layout constant or golden archive stands behind them either. The
  scan frames' heads were pinned from the start (`the_scan_frames_heads_are_pinned_by_their_bytes`), which is how the
  gap was seen.

## Evidence

**Filed by reading the source** (2026-11-06). There was nothing to reproduce for the three comments: each says what
the code does not, and the code is the evidence (`judge`; `start_expr`; the two tests' order).

**The missing pin was shown before the fix** by the new test on a scratch change. `created_ms` and `modified_ms` were
swapped in both `ObjectAnswer::encode_body` and `ObjectAnswer::decode`, a change that moves two of the answer's fields
and keeps the frame's length. Every existing object test passed, `answers_round_trip` among them. The new test failed
on the first field that moved:

```
test shared::protocol::object::tests::operations_round_trip ... ok
test shared::protocol::object::tests::answers_round_trip ... ok
test shared::protocol::object::tests::the_object_frames_heads_are_pinned_by_their_bytes ... FAILED
thread 'shared::protocol::object::tests::the_object_frames_heads_are_pinned_by_their_bytes' panicked at shoal-proto/src/shared/protocol/object.rs:1416:9:
assertion `left == right` failed: created
  left: [7, 16, 16, 16, 16, 16, 16, 16]
 right: [6, 15, 15, 15, 15, 15, 15, 15]
test result: FAILED. 6 passed; 1 failed; 0 ignored; 0 measured; 471 filtered out
```

The swap was put back, and all seven object tests pass on the tree as committed.

## The fix

- **The client's paragraph** says a read's checksum is checked over the whole range once all of it is in, and names
  `judge`.
- **`PROTOCOL_VERSION`'s history** says that at version 2 the constant was mixed into every schema fingerprint, and
  that since 5 (F48) `CLIENT_WIRE_VERSION` is folded in its place. It links `CLIENT_WIRE_VERSION`.
- **The golden test has its paragraph back**, directly above its `#[test]`. `a_label_is_ahead…` keeps its own two
  lines.
- **A new test pins both object heads by their bytes**: `the_object_frames_heads_are_pinned_by_their_bytes`
  (`shoal-proto/src/shared/protocol/object.rs`). It is written on the scan frames' pattern, and every field carries
  a value distinct from every other.
  - *The operation.* A put's frame is message type 28 with `STREAMED` set. Every field of its 56-byte head is read at
    its offset: id, bucket, kind, level, the path's and the attributes' lengths, offset, length and checksum. The path
    and the attributes after it fill the frame. A read at `One` pins the level byte and an offset a put leaves at zero.
  - *The answer.* A read's answer is message type 29 with `STREAMED` set and the operation's id after its header.
    Every field of its 80-byte head is read at its offset: the outcome, the kind, the tail's flag and the reserved
    byte, the tail's length, the object, then the seven words. A stat's answer pins the attributes flag and its tail.
    A refusal pins a message tail.
  - `OP_HEAD_LEN == 56` and `ANSWER_HEAD_LEN == 80` are asserted beside the bytes they count.
- **Two pages said what the client's paragraph said, and were corrected with it.** CLAUDE.md's client model and the
  client API page's example (`api/client.md`). F80's page had been corrected at F109.

## Alternatives rejected

- **A golden hash of each frame's bytes**, as `generated_rows_archive_to_frozen_bytes` holds the generated rows. It
  would catch the same changes. But it says only *that* something moved, never *which* field, and a head of fixed
  little-endian fields has no derive to blame. A byte at each offset names the field, as the scan frames' test does.
- **Pinning only the answer**, which is all the item named. The operation's head was held by its length and two
  bytes, so a field moved within it would have passed just the same. One test for both heads costs a few lines more.
- **Deriving the offsets in the test from the constants**, for example `HEADER_LEN + 8`. Offsets written as literals
  are what a peer of another build reads. Offsets computed from the code under test move with it.
- **Deleting the history's sentence rather than putting it in the past.** The history exists to say what each version
  changed. That version 2's constant guarded the fingerprint is part of why it was safe to move without a framing
  change.

## Invariants to uphold

- **A field added to an object head moves its length constant and this test together.** The heads are not archives.
  Only `the_object_frames_heads_are_pinned_by_their_bytes` holds a field to its place, and it is meant to fail on any
  change. Change it in the same change as the head, as the wire's version or a capability bit requires anyway.
- **The answer's reserved byte (3) is written zero.** A later field may take it, and would rely on old builds having
  written zero there.
- **A comment that describes the wire says what the code does now.** A rule that changed is put in the past with what
  replaced it, as `PROTOCOL_VERSION`'s history now does, and is never left in the present tense.

## Still open

Nothing of this item. The object frames' data frames (F73's) and the chunk lane's frames are pinned elsewhere, by their
own tests.

## Tests

| Test | What fails if the fix is reverted |
| --- | --- |
| `the_object_frames_heads_are_pinned_by_their_bytes` (`shoal-proto/src/shared/protocol/object.rs`) | Removed with the fix, nothing holds either head to its bytes, as the scratch swap above shows. Asserts every field of an operation's 56-byte head and an answer's 80-byte head at its offset, the message types 28 and 29, the stream flag, and the tails |
| `generated_rows_archive_to_frozen_bytes` (`shoal-proto/src/shared/objects.rs`) | Not a failure: its paragraph moves back above the wrong test. Asserts the generated rows' archived bytes, unchanged |
| `a_read_whose_bytes_do_not_match_its_checksum_is_refused` (`shoal-client/src/client/objects.rs`) | Not a failure: the comment it bears out is a comment. Asserts `judge` refuses a range whose bytes do not hold its checksum, which is what the corrected paragraph says |

## Related

- [F80: the wire, pool policy, inline objects and the baseline](../../features/object-wire.md): the frames, their
  heads and the checksum, whose page says the client checks a read's range whole.
- [F48: Rolling compatibility and activation](../../features/rolling-compatibility.md): what gave the fingerprint `CLIENT_WIRE_VERSION`.
- [W4's acceptance tests](../../future-work/scans/cursor-and-pages.md#acceptance-tests) and
  `the_scan_frames_heads_are_pinned_by_their_bytes`: the scan frames' heads, pinned the same way from the start.
- [Q36](../../future-work/scans/contract.md#q36-the-cursor-and-the-frames-2026-11-06): the reading that found this.
