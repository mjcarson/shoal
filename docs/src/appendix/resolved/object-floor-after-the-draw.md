# 522, 523, 524. A client's Bulk object request across the lane is bounded, charged and drawn as a rebuild's is

## Symptom

Found by M40's review (2026-12-27), reading the floor [F179](../../features/latency-levels-in-the-object-store.md)
put Bulk object requests behind.

- **522.** A client's Bulk read across the object lane is refused `Unavailable` at `object_read_timeout` while its
  holder still serves it: *no answer to a read came from slice ... within 500ms, the object lane's bound on one*.
- **523.** A Bulk piece shed for its buffers after it passed its floor is charged the time it waited for them as its
  device time, and that time is taken as how long a piece takes. A read shed in 11 µs set its floor's next estimate to
  11 µs where it was 1 ms.
- **524.** Bulk requests across the lane waiting at their holder's floor hold the bodies they crossed with outside the
  holder's object budget, so a peer's queue of them reaches memory nothing counts.

## Cause

- **522.** `bound_of` bounded every read across the lane by the lane's bound on one reader's answer. A Bulk read
  waits at its holder's floor behind the foreground, 75 ms of the device a second, which no reader's bound allows for.
  Its comment already said reads that wait behind the foreground are not bounded so; Bulk was left out when F179 put
  client reads behind the floor.
- **523.** A gated piece's floor clock and its slice's floor permit started as it passed its gate (`AtFloor`), before
  it drew its buffers. A read draws in its store, inside `run`, so a shed for its buffers came as an answer, and
  `AtFloor`'s drop settled the take by the time since the gate.
- **524.** The lane's Bulk arm waited at the floor (`client_bulk_gate`) before it drew the request's bytes from the
  holder's budget, though the body was already in memory.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in):

```text
thread '...lane::tests::a_bulk_read_across_the_lane_is_not_refused_at_a_readers_bound' panicked at lane/tests.rs:1394:5:
a Bulk read was answered Ok(Refused { code: Unavailable, message: "no answer to a read came from slice ... within
500ms, the object lane's bound on one" }) while its answer was held,
thread 'a_bulk_read_shed_for_its_buffers_takes_nothing_of_its_floor' panicked at shoal/tests/device_store.rs:853:5:
assertion `left == right` failed: a shed read's time was taken as its floor's next estimate
  left: 11292
 right: 1000000
thread '...lane::tests::a_bulk_requests_body_is_drawn_before_it_waits_at_its_floor' panicked at lane/tests.rs:1391:9:
a Bulk request waiting at its floor held its body outside its holder's budget
```

523's first fix, restarting the clock after the executor's own draw, still failed: a read draws in its store, and only
treating a `Budget` answer as a shed made the row pass.

## The fix

- **522.** `bound_of` takes the request's level, and bounds no read at Bulk.
- **523.** `AtFloor` knows whether it was shed: its drop gives the take back whole (`refund_floor`) and leaves the
  estimate. `Gated::drawn` starts its clock again once the piece's buffers are held, and `Gated::shed` marks it. The
  executor sheds on a failed draw and on an answer of `StoreError::Budget`; the lane sheds on a `Refused` answer of
  `StoreCode::Budget`.
- **524.** The lane's Bulk arm draws the request's bytes (`served_draws`) from its holder's budget before it waits at
  the floor, refusing it at once if they do not fit, and lets them go once it is answered.

## Alternatives rejected

- **Raise the lane's bound for Bulk.** No bound fits a floor whose turn depends on the foreground; a client's own
  patience bounds its read, as a rebuild's is bounded by its plan.
- **Draw a lane request's bytes after its floor.** The body is in memory from the moment it crosses; only drawing it
  first counts it.

## Invariants to uphold

- **A read waiting behind the foreground is never bounded by a reader's bound.**
- **A piece's device time is counted from when it holds what it needs to run**, and a shed piece is charged nothing.
- **A lane request holds its body inside its holder's budget** from before it waits.

## Still open

- Floor turns are taken by polling, not handed out in turn, so a piece's wait has no bound (item 525, filed open).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `objects::lane::tests::a_bulk_read_across_the_lane_is_not_refused_at_a_readers_bound` | the Bulk read is refused `Unavailable` at the lane's bound |
| `device_store::a_bulk_read_shed_for_its_buffers_takes_nothing_of_its_floor` | the shed read is charged its wait and sets the floor's estimate |
| `objects::lane::tests::a_bulk_requests_body_is_drawn_before_it_waits_at_its_floor` | a request waiting at its floor holds its body outside the budget |

## Related

- [F179](../../features/latency-levels-in-the-object-store.md), the object store's floor by level.
- [F128](../../features/device-time-pace.md), the device's share the floor takes from.
