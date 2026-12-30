# 565. A dropped client left its scan's connection open

## Symptom

A program that scanned a table and dropped its client kept the connection the scan's pages went on, for as long as the program and the
node both ran. The node counted it as a client. A program that opened a client for each scan gathered one a scan.

## Cause

A client keeps a slot for each answer it waits for, in a `papaya` map. What is removed from that map is freed only once enough more has
been removed after it, and for a client that is gone nothing more ever is.

A slot held the write half of its connection in two places: the [place](code:shoal-client/src/client/cancel.rs::ScanPlace) a scan's page
takes on its connection, and the record of who still owes an answer, which a cancel is written by. So a removed slot still held the
connection open. The connection's reader, a task of its own, holds the map, and ends only when the connection closes. Each kept the
other.

The write half is shut down as its last holder lets go. The pool had, and the slot never did.

## Evidence

**Reproduced**, on `jove` (2026-12-25), while testing [F192](../../features/running-operations.md): a scan was still listed after its client was
dropped. The test written for it, on the client before the fix, with its node's two shards at eleven connections each before the scan:

```text
the node holds [12, 12] connections a shard, [11, 11] before
```

Letting go of the scan's place alone left the test failing the same way, which is how the second hold was found.

## The fix

What a slot holds of a connection is let go of as the slot is removed, and not as it is freed.

- [`forget_slot`](code:shoal-client/src/client.rs::forget_slot) takes a slot out of the map and drops every write half it holds. Every
  removal in the client goes through it, but for a cancel's.
- A cancel is queued on the connections still owed first, and they are let go of after.
- A scan's place gives its connection up as it is given back.

## Alternatives rejected

- **Clearing the map as the client is dropped.** It frees nothing sooner, since it is the map's own freeing that waits.
- **A weak reference in the slot.** A cancel is written after the send gave its connection back to the pool, and a connection the pool let go of
  in between would be closed with the cancel unsent.
- **Another map.** The client's path to a slot is one lookup a frame, which this map was taken for.

## Invariants to uphold

- **A slot is removed through `forget_slot`.** A bare `channel_map.pin().remove(..)` that drops what it returns brings the leak back.
- **Nothing kept in a `papaya` map is relied on to be dropped**, at any time. Whatever must end when its entry goes is ended by whoever
  removes it.
- **A cancel is queued before its connections are let go of.**

## Still open

Nothing known. The slots themselves are still freed late, which costs their memory and holds nothing open.

## Tests

| Test | Where | What fails if the fix is reverted |
| --- | --- | --- |
| `a_dropped_client_closes_its_scans_connections` | `shoal/tests/scans.rs` | The node holds a connection more on a shard ten seconds after the client is gone |
| `a_client_that_goes_takes_its_scans` | `shoal/tests/running.rs` | The scan of a client that is gone is still listed |

## Related

- [F75. `Cancel` on the client wire](../../features/client-cancel.md), whose cancels are why a slot holds a write half
- [F192. What a cluster is running, listed and stopped](../../features/running-operations.md), whose tests found this
- [Resolved #303](dropped-client-dials-nothing.md), a dropped client that went on dialling
