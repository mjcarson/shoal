# F179. The object store's executors by level

## Context

An object executor ran three queues until this step: `ObjectForeground` (1,000 shares), `ObjectApply` (500) and
`ObjectBackground` (100), each with a 100 µs goal ([F85](devices-and-pools.md#object-executors-and-the-budget)). It
ordered work by kind alone. A client's Critical object get waited behind Standard ones on the same executor.
[F88](recovery-and-moves.md#budgets) and [F89](scrub-and-repair.md#pacing) ran a rebuild's, a move's and a scrub's
piece only while its slice had no foreground request or apply in flight ([Q29](../object-storage/recovery.md#budgets),
[X12](../object-storage/recovery-scrub-rates.md)). Under steady Standard load that slice is never idle, so the piece
never ran. That broke M40's rule that Bulk never starves.

Each step before this one left the object store to this one:

- [F175](latency-levels-at-a-device.md): the object store's I/O was not counted at its device's gate.
- [F176](latency-levels-io-priority.md): the object executors' queues carried no I/O priority.
- [F173](latency-levels-on-the-wire.md) and [F174](latency-levels-in-the-shard.md): a shard's object task and the
  internal bundles it builds carried no level.

[W43's object store section](../future-work/scans/latency-levels.md#the-object-store) drew the rest. This is M40's
object step (`m40-objects`). Three choices were made with the user on 2026-12-26 while planning it:

1. **The floor is a share of device time.** While a slice's gate is shut, its Bulk pieces go one at a time. Each takes
   its measured time from [F128](device-time-pace.md)'s share on its device's pace (`levels.bulk.device_time`, 75 ms
   a second). While the gate is open they run as before, under F88's recovery ceiling.
2. **The object store counts and consults its device's gate.** Every object I/O is counted at its level on its
   device's pace, so a table scan's gate shuts for it too. Object Bulk is open only while nothing higher has been on
   the whole device within the hold. On a disk, that means while nothing higher is in flight. A pace is made for
   object devices even with scans off, and each object executor has a slot of its own.
3. **A scrub sits below recovery.** It shares the floor, but still waits out every rebuild or move piece in flight on
   its slice or waiting there, as S11 does.

## What it does

**A request's level rides the object lane** (`shoal-proto/src/shared/protocol/peer/chunk.rs`).

- A request's head is `[id u64][kind u8][flags u8][level u8][reserved 5 B]`. The level byte is
  `LatencyLevel::as_byte`, as a forward's preamble carries it ([F174](latency-levels-in-the-shard.md)). Zero means
  none, and so does a byte past the three levels, as a later build might write
  ([Resolved #509](../appendix/resolved/level-byte-past-the-three-levels.md)).
- [`ChunkRequest::encode_body_at`](code:shoal-proto/src/shared/protocol/peer/chunk.rs::ChunkRequest::encode_body_at) and
  `encode_parts_at` write the byte, and [`level_of`](code:shoal-proto/src/shared/protocol/peer/chunk.rs::level_of)
  reads it from a head. `ChunkRequest` itself is unchanged, and a Background or Scrub flag still makes a request Bulk
  where it is served.
- **A lane writes Standard, an object operation's default, as none,** so every request a node sent before levels is
  written byte for byte as before. A build before levels `skip(6)`s the byte unread and serves the request as
  Standard. So there is **no wire version**.

**Each executor runs four queues, one for each level** (`shoal-core/src/server/objects/executor.rs::serve`).

| Queue | Shares | Goal | I/O priority | What runs there |
| --- | --- | --- | --- | --- |
| `ObjectCritical:{i}` (new) | 2,000 | 50 µs | Critical's, best effort 0 | A Critical request, job or remote send, and a Critical whole chunk's stream |
| `ObjectForeground:{i}` | 1,000 | 100 µs | none | A Standard request, job or remote send |
| `ObjectApply:{i}` | 500 | 100 µs | none | An apply or a discard, whatever its level |
| `ObjectBackground:{i}` | 100 | 100 µs | Bulk's, best effort 7 (new) | A rebuild's, a move's and a scrub's piece, and a client's Bulk request, each waiting for its gate here |

- Critical's figures are a shard's Critical queue's ([F174](latency-levels-in-the-shard.md)). Each executor installs
  its Critical and background queues as its thread's level queues (`level_queues::install`), which also sets their I/O
  priorities as a shard's are set ([F176](latency-levels-io-priority.md)).
- `Request`, `Message::Run` and `Message::Remote` carry a level. **The store's handle carries the level it asks at:**
  [`ObjectStore::at`](code:shoal-core/src/server/objects/executor.rs::ObjectStore::at) makes a handle at a level, and
  every request it sends, job it runs and remote request it makes goes at that level. A plain handle asks at Standard.
- **Critical and Standard requests are counted as foreground on their slice.** A client's Bulk request is not: it
  waits for its slice's Bulk gate in the background queue, draws nothing from the recovery ceiling, and is never
  counted as recovery. An apply or a discard stays in the apply queue and is counted as a Standard write on its device,
  since what a write leaves owing is never Bulk.
- The lane's served side dispatches by the level its head named in the same way
  (`shoal-core/src/server/objects/lane.rs::Lanes::dispatch`): Critical in the Critical queue, Bulk at its gate, and
  Standard as before levels, on a task of its own.

**Every object I/O is counted on its device's pace** (`shoal-core/src/server/scans.rs`).

- `ScanResources.paces` is `Option<Arc<Paces>>`, made with `shards + object_cpus.len()` slots. Object executor `i`
  counts in slot `shards + i`.
- `ObjectPlan.paces` is the node's own when scans are on. Otherwise the object store makes its own from
  `levels.bulk` and the roots' named media. Each slice finds its device's pace once, at the store's start
  ([`Paces::of_media`](code:shoal-core/src/server/scans.rs::Paces::of_media)). A pace a table root made first is the
  device's. Otherwise the root's named media decides, then what the device's claim found of its disk.
- Each request holds a count (`PaceSlot::io`, a `HeldIo` guard) while it runs. A read, a verification, a listing and
  a confirmation count as reads. A stage, a write, an apply and a discard count as writes. A seal does no I/O and is not
  counted. Standard and Critical are in flight on the device until the request is answered. Bulk is counted at its
  level and is in flight nowhere, so it holds nothing back.
- A pace made for an object device and a table's are one pace, so **a Standard object read shuts a table scan's gate
  on the same device, and a Standard get's read shuts a rebuild's.** Since [Resolved #549](../appendix/resolved/device-gate-by-drive.md) the device is the
  drive under the volume, so a slice on one LVM volume and a table's root on another of the same drive share one pace
  too: a get on the tables' volume shuts a rebuild's writes to a pool volume beside it.

**A Bulk piece passes its slice's gate or takes its floor**
([`bulk_gate`](code:shoal-core/src/server/objects/executor.rs::bulk_gate)).

- **Open**: the slice has no foreground request or apply in flight (`idle_for_background`), and its device is open
  to Bulk ([`TablePace::open_to_bulk`](code:shoal-core/src/server/scans.rs::TablePace::open_to_bulk)). A solid state
  device is open when its gate is open, with nothing higher having been in flight within `levels.bulk.hold` (5 ms). A
  rotational device is open when nothing higher is in flight. The piece then goes as before levels, its bytes drawn
  from the device's recovery ceiling (F88), and is counted in the pace's `open_takes`.
- **Shut**: the piece takes its floor.
  - The slice's one floor permit ([`SliceState::try_floor`](code:shoal-core/src/server/devices/mod.rs::SliceState::try_floor))
    keeps one Bulk piece at its floor on a slice at a time.
  - [`TablePace::take_floor`](code:shoal-core/src/server/scans.rs::TablePace::take_floor) takes the piece's estimated
    device time from the share. The estimate is the time the device's last floor piece took, 1 ms before any has, and
    never more than the share's burst (7.5 ms) at once.
  - Its bytes still come from the recovery ceiling. If the ceiling holds too few, the share's take is given back
    (`refund_floor`) and the piece looks again.
  - It is counted in `held_takes`.
  - When it is answered, [`TablePace::settle_floor`](code:shoal-core/src/server/scans.rs::TablePace::settle_floor)
    settles the take by the time the piece took, from passing its gate to its answer. Time it did not use is given
    back. Time it used past its take is owed, the share going below zero down to a second's share at most, so the next
    floor piece waits until the debt is paid back. The time it took becomes the next estimate.
- **A slice whose device has no pace has no floor**, and its piece waits for its slice's idle time as before levels.
  This is a slice under a directory no device number could be read from.
- **A scrub's piece** first waits until no rebuild or move piece is in flight on its slice or waiting at its gate
  (`SliceState::recovery_idle`). A rebuild's piece counts as recovery from before its own wait, so a waiting one is
  seen too. The scrub piece then takes the slice's one scrub permit and passes the same gate. At its floor it takes
  the same floor permit as a rebuild's piece.
- **A client's Bulk request** takes the same gate without the recovery ceiling (`client_bulk_gate`).

**A shard runs an object operation at its level** (`shoal-core/src/server/shard.rs::handle_object`).

- The operation's level is `LatencyLevel::or_default(op.latency, RequestKind::Object)`. Its grant was judged there by
  F173.
- Its task is spawned into that level's queue (`Shard::spawn_at`), and its store handle is `store.at(level)`.
- Its internal bundles carry it: `Meta.latency` sets `ServerMsg::Internal { latency }`. `ServerMsg::placement`
  places it at that level, and `handle_internal` routes it with `Some(latency)`, so every step routed for it carries
  the level on `QueryMetadata::latency`.
- A background driver's own bundles (recovery, moves, scrubs, reclamation, decisions) and a backup's or a restore's go
  at Standard.

## Design choices

- **The store's handle carries its level rather than every method taking one.** `ObjectStore` is called from about
  150 places: the put pipeline, ranges, archives, the drivers, the lane, tests. A handle made with `at(level)` carries
  the level to every call it makes, and a job is handed the store at its own level. So a put's pipeline asks at its
  operation's level with no argument threaded through. The plan said the methods would take a level, and this does
  the same with one change at each entry.
- **Standard is written as none on the lane.** Every request a node sent before levels was Standard's. Writing none
  keeps that traffic byte for byte as it was, so a mixed cluster needs no wire version.
- **A floor piece's overrun is owed, not capped.** The plan said the extra a piece took was charged up to what the
  share holds. A piece longer than the share's burst (7.5 ms) would then cost only the burst, and on a slow or busy
  device a slice's pieces would take several times their share. Under the rebuild test's saturating load each piece
  took about 14.6 ms, twice the burst, so the cap would have bitten. The overrun is charged as debt instead, bounded at
  one second's share, and the next piece waits for it.
- **The estimate is the last piece's measured time, not bytes times a learned cost.** An object piece may be a unit, a
  whole chunk up to 4 MiB, a verification or a listing. Its time from gate to answer is what it held the slice and the
  device for. F128's learned cost a byte is a scan read's, and nothing teaches it for object pieces.
- **One floor piece a slice, not a depth.** A rebuild's piece may be a whole chunk, and one at a time on a slice is
  what S10 and S11 issued while idle. The share, one for every slice on a device, bounds the device's Bulk time
  whatever the number of slices.
- **A client's Bulk request draws nothing from the recovery ceiling.** The ceiling is F88's budget for recovery's
  bytes. A Bulk read is a reader's, which F88 never charged, and the floor already holds it to the share.
- **An apply counts as a Standard write.** It is the tail of a write already acknowledged. Holding it at Bulk would
  leave journal space owed under steady load, as [item 216](../appendix/known-issues.md#216-writes-faster-than-a-nodes-merges-hold-it-past-its-memory-budget)
  does for a table's merges.

## Alternatives rejected

- **A floor of one piece in flight with no share.** Under steady Standard load one rebuild piece at a time on an SSD
  would still take up to half the device. The user chose F128's share.
- **A scrub on a floor of its own, below recovery's.** The user chose one floor that a scrub shares, yielding to any
  rebuild or move piece first.
- **The object store on paces of its own, apart from the tables'.** A table scan on the device would not see an
  object get's read, nor a rebuild a get's. The user chose one gate for the device.
- **A level argument on every store method.** It changes about 150 call sites for what a handle carries.
- **A wire version for the level byte.** A build before levels skips the reserved bytes unread and serves the request
  at its default, which the levels' rule asks for anyway (F173).

## Limitations

- **The lane's link queue and a served lane's room stay first in, first out.** A Critical request sent behind a full
  link's queue waits for the requests ahead of it to be written, and a served lane reads requests in the order they
  came. Filed in [todos](../appendix/todos.md#the-object-lanes-queue-by-level).
- **A background driver's own bundles go at Standard.** A rebuild's reads of its stripe rows and a move's placement
  queries are Standard on the shards that serve them. Only their chunk requests are Bulk.
- **A client's Bulk whole-chunk piece is not held at its gate.** Pieces of one stream must be written in the order
  they came, so a Bulk write or stage piece goes to its stream at once. It is counted at Bulk and not as foreground,
  but it takes no floor. Rebuild pieces, sent one at a time by their driver, still take theirs.
- **A floor piece's time includes the executor's queueing.** It is measured from the gate to the answer, so under
  saturating cpu load a piece is charged more than the device's time.
- **A device's slices on different executors share its one share**, but each has a floor permit of its own. Two slices
  of one device may each have a piece at its floor at once, both taking from the one share. Since
  [Resolved #549](../appendix/resolved/device-gate-by-drive.md) so may the slices of two volumes of one drive, whose share is the drive's.
- **Two roots on one ~~device~~ drive that name different media are refused only with scans on.** With `scans.enabled: true`
  the node's paces are the scans' and its start is refused by name (`ScanResources::new`). With scans off the object
  store makes its own (`own_paces`, `shoal-core/src/server/objects/mod.rs`): the node starts, says so once at WARN,
  and drops every root's named media, the agreeing ones too, so each object device's claim decides its pace.
- **A floor's turns are taken by polling**, not handed out in turn, so a rebuild's piece among many waiting Bulk
  requests has no bound on its wait ([item 525](../appendix/known-issues.md)).
- **With scans off, the object store's I/O never reaches the level figures**, its paces being its own
  ([item 543](../appendix/known-issues.md)).
- ~~**A client's Bulk read across the lane is bounded by the lane's bound on a reader**, its piece charged from its gate,
  and its body held outside its holder's budget while it waits.~~ Since
  [Resolved #522 to #524](../appendix/resolved/object-floor-after-the-draw.md) a Bulk read takes no reader's bound, a
  piece's clock starts once it holds its buffers and a shed one is charged nothing, and a lane request draws its body
  before it waits. A local rebuild's write is counted once, and a Bulk `Reclaim` or `DiscardThrough` across the lane runs
  as an apply ([Resolved #526 and #527](../appendix/resolved/m40-review-edges.md)).
- **No lab A/B was run.** ~~M40's exit (`m40-exit`) measures the levels whole on the lab, a rebuild beside a Standard
  load among them.~~ [M40's exit](../future-work/scans/m40-exit.md#row-4-a-rebuild-and-a-scrub-at-saturation) measured
  the levels whole on the lab. Beside `get100` at saturation a failed device's moves settled in 126 s and a deep scrub
  ended in 85 s, each doing the same Bulk I/Os as at 2 in flight, at its floor where the gate was shut. A failed device
  halved the gets' rate beside it at 2 in flight and raised their p99 four times, ~~its cause not isolated~~ the
  rebuild's own I/O at an open gate on a pool volume of a drive whose other volumes took the foreground
  ([item 549](../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times)),
  whose gate is the drive's since [Resolved #549](../appendix/resolved/device-gate-by-drive.md). Its A/B found that
  bought the gets nothing measurable: titan's drive carries almost none of their reads, and its gate saw only the WAL's
  writes, many of them the moves' own commits, so where the gets wait beside a rebuild is still item 549's to find.

## Invariants to uphold

- **Every object request is counted on its device's pace at its level while it runs**: a Standard or Critical one in
  flight until it is answered, a Bulk one at its level only. An apply is a Standard write.
- **A Bulk piece never starves on a slice.** While its gate is shut it takes its floor, one at a time, from the share.
- **A floor take is settled on every way out.** `AtFloor` settles it as it drops. A take whose piece never ran
  because the ceiling held too few bytes is given back whole.
- **A scrub never takes the floor while a rebuild or move piece is in flight or waiting on its slice.**
- **A lane writes Standard as none, and nobody reads the head's five reserved bytes.**
- **`Paces` has a slot for every shard, then one for every object executor**, and an object executor counts only in
  its own.

## Performance

- **A table shard's paths are unchanged.** A get is counted on its device's pace as it was (F175).
- **An object request** adds a level byte to its head on the lane and a pace count on its executor's own slot: two
  relaxed atomics on a cache line of its own. Critical and Standard requests pass no gate.
- **In the tests.** Its one executor held, 1,024 Standard reads were queued, then one Critical read. The Critical read
  was answered first of 1,025, against 1,021st when routed through the foreground queue. A rebuild of 16 pieces beside a
  held foreground request and eight Standard reads always in flight finished in 3.1 s, beside 10,192 Standard reads.
  Its pieces took 233.5 ms of device time at their floor, against about 253 ms the share allowed over the run.
- **No lab A/B was run.** The work added to an object request is a count; to a Bulk piece, a gate it was already
  waiting at. M40's exit measured the levels whole on the lab ([the record](../future-work/scans/m40-exit.md)).

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| [`a_critical_get_is_answered_ahead_of_standard_gets_on_a_busy_object_executor`](code:shoal/tests/device_store.rs::a_critical_get_is_answered_ahead_of_standard_gets_on_a_busy_object_executor) | `shoal/tests/device_store.rs` | A Critical read queued behind 1,024 Standard reads on a held executor is answered in their order. Routed through the foreground queue it failed: *"the Critical read was answered 1021th of 1025 on a busy object executor"* |
| [`a_rebuild_finishes_under_standard_load_at_saturation`](code:shoal/tests/device_store.rs::a_rebuild_finishes_under_standard_load_at_saturation) | `shoal/tests/device_store.rs` | A rebuild's reads and writes beside a held foreground request and steady Standard reads never finish, pass their gate unheld, run two at once on the slice, or take more device time than the share gave |
| `a_bulk_object_read_waits_for_its_floor_beside_standard_ones` | `shoal/tests/device_store.rs` | A client's Bulk read is held back while its slice is busy, runs two at once at its floor, draws on the recovery ceiling, or holds a Standard read beside it |
| `a_scrub_takes_the_floor_only_once_recovery_is_done` | `shoal/tests/device_store.rs` | A scrub takes its floor while a rebuild's piece is in flight on its slice, or never once it is done |
| `rebuild_waits_for_the_slices_idle_time` (S10, rewritten) | `shoal/tests/device_store.rs` | A rebuild's piece is held back while a foreground request is in flight, is not counted at its floor, or moves past its ceiling |
| `scrub_waits_for_the_slices_idle_time` (S11, rewritten) | `shoal/tests/device_store.rs` | A scrub is held back while a foreground request is in flight, served beside a rebuild's piece, or two at once |
| `a_lane_requests_level_rides_its_head_and_none_encodes_as_before` | `shoal-proto/src/shared/protocol/peer/chunk.rs` | A request with no level is not written as before levels, a level does not read back from its head, a byte past the three levels reads as a level ([Resolved #509](../appendix/resolved/level-byte-past-the-three-levels.md)), or a decoder reads the byte or the reserved bytes |
| `a_floor_piece_takes_its_measured_time_from_the_share` | `shoal-core/src/server/scans.rs` | A floor piece takes other than its last measured time, its overrun is not owed, its debt passes a second's share, or an unused take is not given back |
| `an_object_read_is_counted_at_its_level_on_its_devices_pace` | `shoal-core/src/server/scans.rs` | An object executor's I/O is not counted at its level in its own slot, Bulk's shuts a gate, or a claim decides over a root's named media |
| `an_object_executors_critical_and_bulk_queues_carry_their_io_priority` | `shoal-core/src/server/objects/lane/tests.rs` | A job at a level runs outside its level's queue, or the Critical or background queue carries another I/O priority |
| `a_level_crosses_the_lane_and_is_served_at_it` | `shoal-core/src/server/objects/lane/tests.rs` | A level named across the lane is not counted at it on the holder, a Bulk read across it is not held to its floor, or a Critical one is |

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md), its object store section
- [F175. A device's gate by level](latency-levels-at-a-device.md), the gate the object store now counts on and consults
- [F128. A scan's device time from its share](device-time-pace.md), the share a floor piece takes from
- [F88. Recovery and moves](recovery-and-moves.md#budgets) and [F89. Scrub and repair](scrub-and-repair.md#pacing),
  whose idle-only gate this gives a floor
- [F174. A shard's loop and its tasks by level](latency-levels-in-the-shard.md), whose Critical queue figures the
  object executor's takes
- [F176. Each SQE's I/O priority by level](latency-levels-io-priority.md), whose priorities the Critical and background
  queues carry
