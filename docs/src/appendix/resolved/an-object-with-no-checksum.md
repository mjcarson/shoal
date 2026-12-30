# 560. An object on a device could not be downloaded

## Symptom

shoalctl refused to [download](../../operations/shoalctl.md#downloading-objects) any object too long to be kept in its row, on any node, saying *the bytes
read do not match its checksum*. The bytes were right. Its file was never kept, and one already there and the same was said
to differ.

## Cause

A `stat` carries the CRC-64/NVME of an object kept inline in its row, and 0 for any other: nothing a `stat` reads holds a
striped object's. The download held every object to that figure. Nothing in the client's documentation said a `stat` may
have none, and [its page](../../api/client.md) told a caller to compare with it.

## Evidence

**Reproduced** on a standalone node with a device, by the test below, before the fix:

```text
! /tmp/.tmpscn1TY/reel  0 objects downloaded, 1 refused, 9.0 MiB read in 0.0s
    reel: the bytes read do not match its checksum
```

It was found by the first [upload](../../operations/shoalctl.md#uploading-objects) of a gigabyte, whose own closing check made the same mistake. The download's tests
missed it twice over: the node they ran had no device, so every object was in its row, and the stub node answered a checksum
for an object of any length.

## The fix

[`known_checksum`](code:shoalctl/src/same.rs::known_checksum) says whether a `stat` has a checksum. Where it has none:

- **a download is whole when each range is.** The client already holds a range's bytes to the checksum the node answered for
  that range. [`range_of`](code:shoalctl/src/same.rs::range_of) also holds each to the object, the version and the length first seen, so ranges of two versions are never
  joined;
- **a file is told from an object by its bytes** ([`holds_the_same`](code:shoalctl/src/same.rs::holds_the_same)), read a range at a time until one differs.

The stub node answers 0 for an object over 16 KiB, as a node does.

## Alternatives rejected

- **A checksum kept by the node.** It would let a `stat` tell two objects apart without reading either, and is a change to the
  row and the wire. It is not needed to be right, only to be quick.
- **Skipping the check where there is none.** An object replaced part way would leave a file made of two.

## Invariants to uphold

- **A `stat`'s checksum of 0 is no checksum,** unless the object is empty.
- **Ranges are joined only while each answers the same object, version and length.**

## Still open

- Finding that a large object is there already reads all of it, so running a download or an upload again saves the
  writing and not the reading.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoalctl_downloads.rs::what_is_downloaded_is_what_was_put` (`tmdb-dataset`) | An object of 9 MiB on a node's device is refused, and its own file is said to differ |
| `shoalctl_uploads.rs::a_gigabyte_is_uploaded_a_chunk_at_a_time` (`tmdb-dataset`) | An upload whose bytes all landed is refused and deleted |
| `uploads.rs::a_large_object_is_told_from_a_file_by_its_bytes` (`shoalctl`) | A file is said to differ from an object with the same bytes |

## Related

- [559. A stale range of an open object](a-stale-range-of-an-open-object.md), the last defect a download found.
- [The client's objects](../../api/client.md).
