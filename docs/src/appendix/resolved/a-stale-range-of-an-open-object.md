# 500. An object read through `ObjectFile` could repeat one range in place of the next

## Symptom

An object longer than one range, read through [`ObjectFile`](code:shoal-client/src/client/objects.rs::ObjectFile), could come back with a range's bytes where the next range's
belong. Its length was right and no error was returned. Only a caller that checks the whole object's checksum would know.

## Cause

`ObjectFile` keeps the range it last read, `ahead`, and where that range starts, `ahead_at`. To ask for the next range it moved
`ahead_at` to the new range's start and left the old range's bytes in `ahead`. A read polled once was right: it waited, and the
answer replaced `ahead`. Polled again before the answer was in, it found bytes that seemed to cover the position, and handed
out the old range's as the new one's.

A future is polled again whenever anything beside it in the same task wakes, as under `join`, `select` or `FuturesUnordered`,
and the client's own channels may wake it more than once an answer.

## Evidence

**Reproduced**, by two tests. shoalctl's first download of a 20 MiB object was refused by its checksum:

```text
! /tmp/.tmpWQ31vQ/a.bin  0 objects downloaded, 1 refused, 20.0 MiB read in 0.2s
    a.bin: the bytes read do not match its checksum
```

And on a node, through `ObjectFile` alone, before the fix:

```text
---- a_stream_holds_no_more_than_its_window stdout ----
thread 'a_stream_holds_no_more_than_its_window' (321759) panicked at shoal/tests/objects.rs:1997:9:
the stream read back at 1048576
```

That test already compared every byte, and had passed. Its object's bytes repeated each 256, so a range in another's place was
its twin. It fails since its bytes no longer repeat at a power of two.

## The fix

`ahead` is emptied as the next range is asked for, so nothing covers the position until the answer is in.

## Alternatives rejected

- **Moving `ahead_at` only once the answer is in.** The range's start would have to be kept beside the read in flight, a second
  field to hold in step, to keep bytes nobody can want.

## Invariants to uphold

- **`ahead` holds the bytes at `ahead_at` or nothing**, at every return from `poll_read`, `Pending` included.
- **A test's bytes do not repeat at the length of a range or a chunk.** `bytes` of `shoal/tests/objects.rs` says so.

## Still open

- **What was read through `ObjectFile` before this may be wrong**, if it was longer than 1 MiB and not checked. What was stored
  is right: only reads through `ObjectFile` had this, and `get` and `read_range` never did.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_stream_holds_no_more_than_its_window` (`shoal/tests/objects.rs`) | The second mebibyte read back is the first |
| `a_download_is_streamed_and_its_file_matches` (`shoalctl/tests/downloads.rs`) | The download is refused by its checksum |

## Related

- [499. An open object on a task](an-open-object-on-a-task.md), fixed beside it.
- [F80](../../features/object-wire.md), which built `ObjectFile`.
- [Downloading objects](../../operations/shoalctl.md#downloading-objects), which found it.
