# S13. Sharing a node with tables

## Context

A node that serves buckets still serves tables, and a table's read is answered in tens of
microseconds ([Row size and what it costs](../tables/row-size.md#the-shape)). Object work
is the opposite kind: megabytes checksummed, encoded, written and synced at a time, and
recovery and scrub that would use every idle cycle and every idle sector if nothing held
them back. "Performance is important" (R14) cuts both ways here. An object store that is
fast and doubles a table's tail is a regression.

This page is where object work runs, what it may use, and what keeps the constraint the
[overview](overview.md#the-constraint-every-page-inherits) states: tables keep their
latency.

## What exists today

**Since [F85](../features/devices-and-pools.md), on 2026-10-12, object work runs on executors of
its own** (M14): one a cpu named in `resources.object_cpus`, each with three task queues at a
100 µs goal, the node's slices dealt over them so that each is served by one, and every buffer drawn
from an object budget carved out of `node_memory` before the rows'. A failing pool device is marked
failed and reported, and the node and its tables go on. The design below says where each is built.

**Since [F86](../features/replicated-pools.md#the-object-lane), on 2026-10-13, the object lane is
built** (M15): `Lane::Object`, behind `CAP_OBJECT_LANE_V1` and the object wire, version 9, a
connection a remote slice whose hello names the slice, handed whole to the object executor that owns
it, and bounded on both ends. Object work never runs on a table shard; a put's bytes reach a device
through an object executor, and so does every byte of a write in place. What follows is the tree as
it was before.

- **One executor a core, each owning its files.** A shard is a glommio executor pinned to a
  core, placed by `PoolPlacement::MaxSpread`
  (`shoal-core/src/server/shard.rs:5546`), and nothing on disk is shared between two
  ([Thread per Core](../architecture/thread-per-core.md)).
- **Two task queues a shard**: a high priority queue at 1000 shares with a latency goal of
  500 µs, which runs the listeners and every connection, and a medium one at 500 shares and
  100 ms for the compactor, the loader and the sweeper (`shard.rs:2366-2376`). The shard's own loop
  runs in glommio's default queue, 1,000 shares and no latency goal.
- **Nothing yields inside a computation.** No call to glommio's yield appears in
  `shoal-core/src` ~~;~~ ~~outside X9's spike code, `server/x9.rs` behind the `x9` feature~~
  outside the object store since [F85](../features/devices-and-pools.md), whose loops yield every
  64 KiB of input (X9's spike code, the first that did, was removed by F85); a task
  gives up its core where it awaits and nowhere else. Row work is short enough that it has not
  mattered.
- **Memory is rows.** `resources.memory` is what a shard's resident partitions may sum to,
  and `node_memory` is judged against the process's resident set, at most four times a
  second (`shard.rs:1540`, `:4954`); a node past it has every shard evict rows
  (`shoal-core/src/server/conf.rs:88-94`). The book has already met memory that was not
  rows squeezing rows out: openraft's channels, allocated to their bound
  ([Resolved #191](../appendix/resolved/raft-channels-preallocated.md)).
- **Four lanes between nodes**, each a socket of its own with a bound in bytes, because
  "bytes already written to a socket cannot be preempted"
  ([C2](../distributed/transport.md#design-choices)). A frame naming a slot is handed to
  the executor that hosts it (`shoal-core/src/server/peer/listener.rs:181`), and a peer
  never learns an executor's number ([F47](../features/local-rehome.md)).
- **A storage failure stops a node.** A node whose WAL cannot be written stops, by design
  ([Resolved #156](../appendix/resolved/wal-failure-stops-the-node.md)).

## The design

### Who owns a slice

**One executor does all of a slice's I/O.** That is the existing rule, "per-shard files, no
coordination", applied to a new kind of file, and it is what lets
[S6](device-store.md#reads) run a read and an apply of one stripe chunk in turn without a
lock.

Which executor is the node's own business, recorded beside its hosting table and never
sent to a peer. A frame names a slice; the node turns that into an executor in the one
place it turns a slot into one.

A device one core cannot keep busy is one slice, and that slice may share its executor with
other slices. A device one core cannot drive is given several slices, each owned by an
executor of its own. That is why the failure domain is the device and not the slice: the
slices of one disk fail together, however many cores drive them
([S5](placement.md#failure-domains)). How many slices a device is given, and which share an
executor, are an operator's choices, informed by [X6](device-store-ssd.md#8-one-device-several-slices):
one slice drives the lab's SSDs for 64 KiB units and whole chunks. A slice's executor thread can
show a whole core busy while it waits on a fast device, which says little about what it needs
([O89](../appendix/optimizations.md#o89-a-reactor-waiting-on-a-fast-device-does-not-sleep)).
Its blocking thread, where every rename and unlink goes, belongs on its core's sibling: glommio's
`Placement::Fixed` puts it on the executor's own cpu. ✅ Built by
[F85](../features/devices-and-pools.md#object-executors-and-the-budget): a node's slices are dealt
round-robin over its object executors, each opened on its owner and every request for it sent
there, the owner table never sent to a peer; each executor's blocking pool is placed explicitly on
its cpu's sibling, or on the cpu itself when a shard holds the sibling.

**A rotational device's slice never shares an executor with an SSD's**, and a disk has one slice
([X7](device-store-hdd.md#12-one-executor-an-ssds-slice-and-a-disks)). On an executor it
shared with a disk's slice, an SSD slice's stage or read p99 rose about a hundredfold on three of
the lab's four disk legs. With the disk's slice on an executor of its own it did not rise, and
that executor was under 1% busy. So a node sets a core aside for its disks; a core a disk is not
needed. A second slice on one disk read 40% less than one. Whether disks' slices may share an
executor among themselves, with no SSD's among them, X7 could not say with one disk a host.
✅ Built by [F91](../features/rotational-devices.md): every disk's slice is on the node's last object
executor and every SSD's on the others, a put's pipeline and the code's arithmetic keep off it, and a
node serving both kinds with one object cpu is refused by name. Disks share that executor among
themselves, which is unmeasured.

### Shared executors or dedicated ones

| | Object work on the table shards | Executors of its own |
| --- | --- | --- |
| How | A third task queue on each shard, below the other two | Cores named for object work in `resources`, each an executor owning slices |
| Isolation | By shares and by yielding. A computation that does not yield is a stall for every table on that shard | By construction. A table's shard never runs object code |
| Cost | No cores. Every loop has to be cut into steps short enough for a 500 µs goal | Cores. On a four-core host one is a quarter of the node |
| Crossings | None | A hop between executors for a client's bytes and for a commit |

~~**Dedicated executors are preferred** where a node has the cores, and
[Q24](contract.md#questions-to-answer) is whether a small node can do without them.
[X9](spikes.md#x9-table-latency-beside-object-work) measures both before either is built
on: it is the experiment this whole page waits for.~~ **Object work runs on executors of its own**,
and a node of four cores gives one core up ([Q24, in part](contract.md#q24-and-q15-in-part-table-latency-beside-object-work-2026-10-09)).
[X9](table-latency.md) measured both. On an executor of its own, on titan's coordinating core's
other thread, object work at 500 MiB/s cost the workload grid's reference cell nothing measurable,
0.97 to 1.06 times its read p99 alone at both units. On the table shards, in a third queue, a step of
a 1 MiB unit moved it 2.0 to 3.8 times with or without a latency goal on the queue; a step of a
64 KiB unit, 1.05 to 1.20 times. Steps of 64 KiB inside a 1 MiB unit under a 100 µs goal held it at
100 MiB/s and not at 500. So the table's first column is not built at M14
([TODOs](../appendix/todos.md#object-work-on-the-table-shards)). ✅ The second is, by
[F85](../features/devices-and-pools.md#configuration): `resources.object_cpus` names the cpus, one
executor each, taken off the shards' candidates one thread at a time, and refused by name where
it is cpu 0, the control cpu, a shard's, not online or named twice, or where the shards can no
longer have their `cores`. The lab names cpu 1, the control core's other thread, which the
control thread's whole-core reservation left idle, so no shard is given up. [X3](bytes-through-groups.md#6-a-small-table-beside-the-stripes)
measured the worst case of the first column already, object bytes as rows on the table shards
with nothing yielding and the WAL shared: a small table paced beside them read with a p99 126 to
165 times its p99 alone on three nodes over loopback, and wrote with one of up to a second.

~~Whichever it is~~ On an executor of its own as on a shared one, **no call runs long**, since a
slice's executor serves the object lane and its other slices. A megabyte encoded at a gibibyte a second is a
millisecond, twice the high queue's latency goal. So is a megabyte sent under kTLS: the kernel
encrypts a send inside the syscall, and X11 found a small request on another connection to the
same Zen1 executor waiting 2.7 ms at its p99 beside 1 MiB frames, against 0.36 ms beside 64 KiB
ones ([X11](streamed-bodies.md#3-a-small-request-beside-a-stream)); a frame is written in pieces
short enough for the goal ([todos](../appendix/todos.md#write-object-frames-under-ktls-in-pieces)). Checksumming and encoding are done a
chunk unit at a time with a yield between units, which makes this the first code in the
engine that yields in the middle of a computation. **A yield is real only on a queue with a latency
goal**: glommio's `yield_if_needed` gives the core up only on a latency-ring event, its preempt timer
is 100 ms while no active queue has a goal, and an unconditional yield picks the next runnable
queue without polling I/O, so a table's readable socket is not seen. On a queue with no goal X9's
work kept a shard for a whole stripe, 2 ms at the p99 at 1 MiB units; with a 250 µs goal, the goal
plus a step ([X9](table-latency.md#3-what-a-table-waits-behind-the-hold)). An object queue has a
goal of its own, and a step of at most 64 KiB of input. The checksum is the cheaper half:
[X5](checksums.md) found CRC-64/NVME holds a Zen1 core 5.3 µs for a 64 KiB unit and 85 µs
for 1 MiB. Fed in pieces, it keeps eight bytes of state between them, so a yield can fall
inside a unit as well as between units.

### A lane for object bytes

Bytes between nodes travel on a **fifth lane**, for the reason there are four: a megabyte
of stripe chunk already written to a socket would sit in front of a vote, a forward or a snapshot
chunk behind it. The lane has its own socket for each executor and peer, its own bound in
bytes, its own capability bit in the peer hello, and is gated by an activated wire version
as every addition since [F48](../features/rolling-compatibility.md) has been. It is
encrypted as the others are, and plaintext with them where a deployment names its lanes plaintext
([F103](../features/plaintext-peer-lanes.md)).

Its frames name a slice, a chunk and a label, and carry bytes that are not an archive:
stage and its answer, apply, read and its bytes, and a slice's inventory of a placement
group. ~~Their layouts are left until [Q14](contract.md#questions-to-answer) and
[Q15](contract.md#questions-to-answer) say who sends them.~~

**As built by [F86](../features/replicated-pools.md#the-object-lane)** (M15):

- **The lane.** `Lane::Object`, number 5, behind the optional capability `CAP_OBJECT_LANE_V1`
  (`1 << 8`) and wire version 9, which a cluster activates before any lane is dialled.
- **A connection a remote slice, a link an object executor.** Each object executor dials one link
  to each remote slice it sends to, lazily, with the shard links' backoff, hello and kTLS; a node
  holds one a remote slice for each executor that sends to it. A request sent from an object
  executor - a put's pipeline - goes out on that executor's own link, so its bytes never hop an
  executor; one sent from a table shard is handed to the executor the holder is dealt to, so one
  caller's requests to one holder keep their order. The link's queue is bounded by
  `transport.object_queue_bytes`, 16 MiB by default, and ~~a request that does not fit is refused at
  once as unavailable, which its sender counts as a holder that did not answer~~ a request that does
  not fit waits for room while the link writes, and is refused as unavailable only once the link
  has written nothing for five seconds, `STALL_AFTER`. Refusing at once refused a live holder
  whenever a put outran 1 GbE ([Resolved #238](../appendix/resolved/object-lane-backpressure.md)).
- **The hello names the slice**, in the sixteen bytes after the record; every other lane's hello
  is as it was.
- **Two frame types**: `ChunkRequest` (30) - a piece of a put's whole chunk, a piece of a staged
  whole chunk, a stage of units, an apply, a discard, a confirmation, a fold or a read - and
  `ChunkResponse` (31) - done, refused with a store code, a label, or bytes. Fixed little-endian
  heads, never an archive; every request is answered once, and a frame that cannot be right ends
  its connection. ~~A slice's inventory of a placement group is M16's.~~ Since
  [F88](../features/recovery-and-moves.md#moves) a request may also be a `List`, a page of a
  placement group's chunks on the slice with the label each is at, and carries a **background**
  flag for a rebuild's or a move's work ([below](#io-on-a-slice)).
- **Bounded where it is served.** A served lane reads at most 256 requests ahead of its answers,
  and draws every request's buffers from its executor's budget.

An accepted connection lands on whichever shard the kernel chose. ~~A frame for a slice
owned elsewhere is handed across as an owned buffer, as a snapshot chunk is handed to its
slot today. Handing the connection itself to the owner would save that hop for every
frame; it is not something the glommio fork is known to allow, and
[X11](spikes.md#x11-streamed-bodies) finds out ([S1](prerequisites.md#optional)).~~ **The
connection is handed to the executor of the slice it names**, since a lane's connection carries
one slice's bytes. [X11](streamed-bodies.md#4-a-connection-handed-over-and-bytes-that-hop) handed
one under kTLS between executors of the fork with a `dup` and `TcpStream::from_raw_fd`, every byte
checked, at no cost against a direct stream; the same bytes crossing as owned buffers cost 1.3 to
1.7 times the cpu a gibibyte at 1 MiB in plaintext, and twice at 64 KiB. A client connection,
which carries many slices' bytes, still hands each frame across as an owned buffer
([S1](prerequisites.md#optional)). ✅ The mechanism is built:
[F84](../features/replication-lane-handoff.md) gave the fork's `TcpStream` `IntoRawFd`, so a
connection leaves the executor that accepted it with no `dup`, and hands each replication lane,
whose hello names its member's slot, to the executor hosting that slot. The object lane names a
slice where a replication lane names a slot, and the node turns either into an executor in the
one place it already does (`peer::handoff::destination`, beside `dispatch_target`). As built by
[F86](../features/replicated-pools.md#the-object-lane), the shard that accepts an object lane gives
it, whole and with nothing read past its hello, to the object store, whose own table of which
executor owns which slice says where it goes; `destination` stays the replication lanes'. A lane the
store cannot take - no executors yet, a slice this node does not serve, a peer that did not agree
the capability - is closed, and its peer dials again.

### Memory

Object work holds memory that is not a row: a stream's window, a stage in flight, the units
of a partial write, the `k` units of a rebuild, what is read ahead. And the kernel's: a stream
holds its window in buffers the executor allocated, and up to about 4 MiB a side more in its
socket's buffers whatever the window, which a budget that counts only its own allocations misses
([X11](streamed-bodies.md#2-the-window-and-what-a-stream-holds)).

**It is budgeted, and the budget is the node's to check.** Each executor that does object
work has a budget every such buffer is drawn from. An operation that cannot draw what it
needs waits, and past a bound is shed by name, as a query to a full shard is shed today. At
start, the rows' budgets and the objects' are added and refused if they exceed
`node_memory`. ✅ Built by [F85](../features/devices-and-pools.md#object-executors-and-the-budget):
`resources.object_memory`, 256 MiB unless set, is split over the object executors, with each
executor's 16 MiB of registered I/O memory counted beside it, and is carved out of `node_memory`
before the rows' budget, so a node where that leaves the rows nothing is refused at start. A
request draws its bytes on its executor before any is allocated; a draw that does not fit waits
up to 250 ms and is then shed `Budget`, a code its caller retries on. `try_draw_stream` charges a
window and 4 MiB of socket buffers, for M15's streams. Since
[F86](../features/replicated-pools.md) a served object lane draws each request's buffers from its
executor's budget, and a chunk's previous state is kept only when a draw that does not wait fits.
Since [F102](../features/read-unit-cache.md) a node may also keep `resources.object_cache` of the units its
reads verified, carved out of `node_memory` beside the budget and counted the same way.

Without that, object buffers would grow the resident set, the node would cross
`node_memory`, and every shard would evict rows to make room for bytes that are not
theirs: the failure of item 191 again, with a different guest.

### I/O on a slice

One executor ordering one slice's work makes a priority order possible, and it is:

1. reads and stages for foreground operations;
2. applies of committed writes, batched, ~~and on a rotational disk in offset order~~ and on a
   rotational disk ~~a whole batch in flight at once~~ a batch issued in parts, each in flight at
   once, the batch bounded by the time it takes ([Resolved #456](../appendix/resolved/apply-batch-held-to-its-bound.md));
3. rebuilds and moves, inside the device's byte budget ([S10](recovery.md#budgets)) as their
   ceiling, and issued ~~only while the slice has no foreground operation in flight, one piece at a
   time~~ unpaced while the slice has no foreground operation in flight and its device is open to Bulk, and otherwise
   at their floor, one piece a slice at a time from F128's share of the device's time, since [F179](../features/latency-levels-in-the-object-store.md)
   ([X12](recovery-scrub-rates.md));
4. scrubs, inside the same budget and ~~in the same idle time~~ at the same gate and floor, after every rebuild or move
   piece, last ([S11](scrub.md#schedule-and-budget)).

Applies are below stages on purpose. A staged write is already durable and already readable,
so applying it late costs journal space and nothing else. ~~F85 to F90 ran a writer's applies on
the foreground queue, counted as foreground, though the executor's own comment put them below it.~~
Since [F91](../features/rotational-devices.md) every apply runs on the apply queue and is counted
apart (`applying`), and a rebuild, a move and a scrub wait for every apply in flight as well as the
foreground. A rotational slice's applies wait for their batch: issued whole once the foreground is
done or a bound has passed, 100 ms unless the device says otherwise.

✅ The three queues are built by [F85](../features/devices-and-pools.md#object-executors-and-the-budget),
each with a latency goal of 100 µs: foreground at 1,000 shares, apply at 500 and background at 100,
every loop yielding every 64 KiB of input. At M14 the background queue refills a slice's files
written ahead, until [F96](../features/chunk-file-classes.md) retired the refill; rebuilds
and scrubs are ~~M16's and~~ ~~M17's~~ built. ✅ Rebuilds and moves are built by
[F88](../features/recovery-and-moves.md#budgets): each of their requests is background, and waits
until its slice has no foreground request in flight, at the source and at the destination, then
draws its bytes from its device's `recovery_ceiling`, a token bucket every executor serving one of
the device's slices shares: 256 MiB/s on an SSD and 64 MiB/s otherwise unless set. ✅ Scrubs are
built by [F89](../features/scrub-and-repair.md#pacing) as a class of their own: a scrub's request
waits until its slice has no foreground request and no rebuild's or move's in flight, takes the
slice's one scrub permit, so a slice serves one scrub piece at a time, and draws its bytes from the
same ceiling.

**A background takes the slice's idle time, not a rate** (and, since [F179](../features/latency-levels-in-the-object-store.md), a floor of F128's share of its device's time when its slice is never idle). [X12](recovery-scrub-rates.md#the-comparison)
put a rebuild and a deep scrub beside a foreground on every lab device. A fixed byte budget issues
its pieces whatever the foreground is doing: on the 970 EVO a scrub held to 50 MiB/s doubled the
foreground's read p99, while one that issued a piece only when the slice had nothing in flight
read the device at 385 MiB/s and left it alone. On titan's and hyperion's disks a rebuild paced so
ran 2.3 times as fast as the best fixed budget that kept the foreground under twice its own. The
executor that owns the slice is what knows it is idle, which is one more reason the slice has one.
Its cpu runs in a task queue of its own below the foreground's, with a latency goal of 100 µs and a
step of a 64 KiB unit, as X9 found a shared executor needs. On the Optane, whose foreground answers
in a tenth of a millisecond, even that hold, 0.2 ms at the p99, was six times the foreground's own
tail, and no pace kept it under twice: what an SSD that fast is held to is ~~M16's~~
([X12](recovery-scrub-rates.md#what-x12-does-not-settle)) settled with F88: through a rebuild or a
move, its foreground's p99 is at most `max(2 × its own, its own + 1 ms)`, and a disk's stays twice
its own ([S18](contract.md#m16-recovery-and-moves-2026-10-14)). M16's lab figures, which judge it,
are taken after F88's commit.

**On a disk, the batch is what a read waits for.** [X7](device-store-hdd.md#10-reads-and-stages-beside-applies)
put the order to the lab's disks. Applies issued one at a time in offset order, by FIEMAP or by
inode, finished no sooner than in the order they arrived, and on the 14 TB disks with their cache
on they kept only 8 of the 48 a second offered. A whole batch in flight is ordered by the block
layer's scheduler and the disk's own queue, and kept its offer. A foreground read beside it waited
less than one batch: its p99 was 0.16 to 0.71 of a batch's median plus an idle read's. That p99
rose with the batch, from 176 to 353 ms at 32 applies to 441 to 694 ms at 128. So what M19 bounds
is the batch, in time, and the offset order is dropped. ✅ Built by
[F91](../features/rotational-devices.md): a batch as large as 100 ms holds at what an apply has been
taking, decided with the user, and in the fixture sixty-four applies at a 10 ms arm ran as batches of
at most four, with a read among them waiting for one batch.

**A table's files and a pool's device may be the same disk.** On the lab they ~~are: each host
has one device~~ were until 2026-10-06, when each host was given a rotational disk beside its
SSD; a pool on the SSD still shares it with the tables, so a stage's sync and the WAL's sync
queue for the same flush. The promise
about table latency is made for a node whose tables and whose pools are on different
devices, and a node where they are not is measured and labelled as that.

### A failing pool device does not stop its node

A device that returns errors is marked failed by its node and reported, and every slice on
it fails with it; their chunks are rebuilt elsewhere ([S10](recovery.md)). Their executors go on
with their other slices, and no tablet group notices. That is
[P17](contract.md#the-contract), and it is the opposite of what a failing WAL does,
deliberately: a WAL is the node's ability to promise anything, and a pool device's slices
are among several holders of data the pool was sized to lose.

✅ Built by [F85](../features/devices-and-pools.md#the-device-store): any I/O error marks the
device failed and every slice with it, it is reported, and every later operation on it is refused
`DeviceFailed`, while the node and its tables go on (`tables_survive_pool_device_loss`). ~~Rebuilding
its chunks is M16's.~~ ✅ Since [F88](../features/recovery-and-moves.md#a-failed-device-a-down-node)
a failed device on a node that is up is retired, its era ended, and its placement groups move off
it at once, a stripe its old holder cannot give copied from another position.

## Alternatives rejected

**Object work on the queue that serves connections.** It is where a client's bytes arrive,
and it is the queue with a 500 µs goal.

**A process for each device**, as Ceph runs an OSD, one a device by default and several for a
fast NVMe device ([X14](ceph-and-s3-sources.md#9-how-osds-are-deployed-whom-a-pool-serves-and-crimson)).
Isolation by process is real, and it is
a second program to build, deploy, upgrade and authenticate, speaking to the first over a
socket. The executor is the unit this engine already has.

**Buffers nobody counts.** See [Memory](#memory).

**The bulk lane.** It exists and it carries large frames. It is also the path a group's
snapshot takes, with a protocol judged against a group, and object bytes on it would queue
with a recovering replica's.

**Trusting shares alone.** Shares divide a core between queues that yield. They do nothing
about a task that does not.

## What it costs

- **Cores**, where executors are dedicated.
- **A lane**: as many more links as there are object executors and peers, each with buffers.
- **Memory set aside** that rows could have used.
- **A hop between executors** for bytes that arrive on one and belong to another, on a client's
  connection; the lane's connections are handed over instead, as
  [F84](../features/replication-lane-handoff.md) hands replication lanes.
- **Yielding in the middle of work**, which makes a checksum loop a state machine and costs
  a little throughput for a bounded stall.

## What it breaks

- "Every executor is a shard and every shard is alike."
- "Four lanes on two ports."
- "`node_memory` is rows, and what else the process happens to hold."
- "A task yields where it awaits."
- "A storage failure stops the node": not a pool device's.

## Invariants to uphold

- A slice's files are touched by one executor.
- A peer names a slice and never an executor.
- Every buffer of object work is drawn from a budget, and the budgets fit inside
  `node_memory`.
- No object computation runs past the latency goal of the queue it is on without yielding.
- An object queue has a latency goal of its own, and a step of at most 64 KiB of input: a yield on
  a queue with no goal is not taken ([X9](table-latency.md#3-what-a-table-waits-behind-the-hold)).
- Object work never runs on a table shard's executor; the cores it runs on are named and refused
  if a shard holds one.
- The object lane is bounded in bytes and ~~sheds before it queues without limit~~ holds its sender
  at the bound while it writes; it refuses a request only once it has written nothing for
  `STALL_AFTER`, and never queues without limit.
- A pool device's failure stops no tablet group and no other device's work.
- Scrub yields to rebuild, rebuild to apply, apply to foreground.
- A rebuild's or a scrub's piece is issued ~~only while its slice has no foreground operation in
  flight~~ unpaced only while its slice has no foreground operation in flight and its device is open to Bulk, at its
  floor otherwise ([F179](../features/latency-levels-in-the-object-store.md)), and never past the device's ceiling ([X12](recovery-scrub-rates.md)).

## Prerequisites

[S4](pools-and-devices.md) for devices and slices. Handing a connection to another executor,
~~only if X11 says the hop costs too much~~ which X11 found worth building
([S1](prerequisites.md#optional)), ✅ built by [F84](../features/replication-lane-handoff.md) for
the replication lane.

## How it would be measured

✅ [X3](bytes-through-groups.md#6-a-small-table-beside-the-stripes) measured the case this page
exists to prevent, object bytes as rows on the table shards and in their WAL, and found a small
table's tail moved a hundredfold. ~~[X9](spikes.md#x9-table-latency-beside-object-work) is this page's experiment.~~ ✅
[X9](table-latency.md) was this page's experiment. It ran the
workload grid's reference cell, `macro/grid/unsorted/r50/1024`, beside a task that does
what object work does (~~checksums, encodes and direct writes~~ a copy in, checksums, encodes and
direct writes at a set rate), ~~once on the table shards' own executors and once on a core of its
own~~ on the table shards' own executors with and without a latency goal on its queue and on a core
of its own, and reported the table's p99 in each case against the same cell alone. It followed the
lab's before-and-after procedure, since anything that adds work to a node's query path is measured
that way ([Benchmarking](../performance/benchmarking.md#before-and-after-on-the-lab)), and found that
procedure's layout wrong for the lab's hosts ([Resolved #218](../appendix/resolved/lab-core-layout.md)).

X9's harness was spike code, and [F85](../features/devices-and-pools.md#the-spikes-code-goes-and-its-measurements-come-back)
removed it with the `x9` feature. Its replacement is `shoal-bench`'s `object-load`, which stages and
applies whole 1 MiB chunks on the node's real object executor beside a workload, so M14's exit
takes X9's cell again beside the store's own work; those figures are F85's to record, on
[its page](../features/devices-and-pools.md#on-the-lab).

## Acceptance tests

| Test | Asserts | Milestone |
| --- | --- | --- |
| `tables_survive_pool_device_loss` | A pool device failed by an injected fault stops no tablet group; tables on the node answer throughout | M14 |
| `object_buffers_never_evict_rows` | Under a load of stages and reads inside its budget, a shard's resident rows do not shrink | M14 |
| `object_work_past_its_budget_is_shed_by_name` | An operation that cannot draw its buffers is refused with a code its caller can retry on, and nothing grows | M14 |
| `a_slice_is_served_by_one_executor` | Every read, stage and apply of a slice runs on the executor recorded as its owner | M14 |
| `stalled_object_lane_leaves_the_others_answering` | A peer that stops reading object frames holds only that lane's queue; votes, forwards and snapshots proceed | M15 |
| ~~`rotational_applies_are_batched_in_offset_order`~~ `rotational_applies_are_batched_and_bounded` | On a device marked rotational, committed applies are issued a whole batch at a time, ~~in offset order~~ the batch bounded by its time, and a foreground read waits for no more than one batch. X7 found offset order bought nothing ([X7](device-store-hdd.md#10-reads-and-stages-beside-applies)). ✅ Runnable since [F91](../features/rotational-devices.md) | M19 |
| `rotational_slice_never_shares_an_ssd_executor` | A node given an SSD's slice and a rotational device's puts them on different executors, whatever the inventory says, and says so. ✅ Runnable since F91 | M19 |

## Related

[S6](device-store.md) for what an owning executor does; [S10](recovery.md) and
[S11](scrub.md) for the work that has to be held back; [S12](wire-and-client.md) for the
client's side of a stream; [S15](performance.md) for the budget;
[Thread per Core](../architecture/thread-per-core.md) and
[C2](../distributed/transport.md) for the rules this page extends.
