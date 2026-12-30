# W43. Latency levels a request names

**Proposed 2026-11-22; its wire and its grant built 2026-12-25 ([F173](../../features/latency-levels-on-the-wire.md)),
~~honoured nowhere yet~~ honoured in a shard ([F174](../../features/latency-levels-in-the-shard.md)), at a device
([F175](../../features/latency-levels-at-a-device.md), [F176](../../features/latency-levels-io-priority.md)) and on a
link ([F177](../../features/latency-levels-at-a-link.md)) since 2026-12-26, and a Critical read completes on glommio's
latency ring since 2026-12-27 ([F181](../../features/latency-levels-latency-ring.md)); delivered as M40 on 2026-12-28
([its exit](m40-exit.md)).** The user asked, after [M27's exit](m27-exit.md), whether a request could name its
latency need among two or three levels in place of a scan's fixed pace, so a scan is slow only where something faster
needs the resources it would take, and so queries are not the highest priority by default. This page is the design;
[Q63](contract.md#questions-to-answer) ~~settles~~ settled its choices, [X43](spikes.md#x43-latency-levels-priced) ~~measures~~ measured what it
rests on ([its record](latency-levels-priced.md), 2026-12-25), and [M40](milestones.md#m40-latency-levels-a-request-names) ~~builds~~ built it.
**What X43 moved**: a Critical request's way in is Critical's too; a device's hold is its kind's, 0.5 ms on an Optane
and 5 ms on a 970 EVO, and a disk keeps today's pace; a link keeps F147's share; and the latency ring is built ([F181](../../features/latency-levels-latency-ring.md)). On
M23's cluster the gate read `Big` alone at its unpaced rate and kept the cell within W7's budget beside a whole scan,
but 200 inserts a second kept it shut.
**What Q63 settled** ([the record](contract.md#q63-the-latency-levels-a-request-names-2026-12-25), 2026-12-25, with the user): three levels; ordered scans Standard and
aggregates Bulk by default; `critical` granted by name alone, never by `all`; a level past its grant refused by
name; every WAL sync Standard I/O at its device's gate; a 5 ms hold on every solid state device unless a node sets it;
a disk at today's pace at best effort; every level's `ioprio` a level of best effort; and the pace's keys under
`levels.bulk`, the old `scans.*` ones refused by name.

## Context

A scan is held to its pace whether anything competes with it or not. Three caps bind always:

- **A device's byte ceiling**, ~~100 MiB a second~~ since [O208](../../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)
  256 MiB a second of a solid state device and 100 MiB of a rotational one, for every shard's scans of it together
  ([F119](../../features/scan-pacing.md)).
- **A device's time**, 75 ms of its busy time a second, at what the scans' own reads have shown a byte costs
  ([F128](../../features/device-time-pace.md)).
- **A link's share**, a quarter of each link's speed for the scan answers leaving by it
  ([F147](../../features/scan-link-pace.md)).

They were chosen to hold [W7's budget](isolation.md#the-budget), the reference cell beside a scan, and they do; but they
cost a scan the same on an idle cluster. On M27's exit an ordered read of whole rows alone after a restart kept titan's
and hyperion's SSDs busy 73 and 80 ms a second, the share, with nothing else on them, and read 1,315 rows a second. M26's
listing of `Inline` alone read 26,463 entries a second at its devices' share. A scan's answers leave a node at a quarter
of its gigabit whatever else is on the link.

Not every cap is a pace: a shard's cpu is already shared out by glommio's task queues, which give an idle core's whole
time to whatever queue has work, and a scan's encode steps run from the loop's second inbox only while no message
waits. What does not give way is the device and the link.

## What exists today

| Resource | What a scan takes | Gives way when idle |
| --- | --- | --- |
| A shard's cpu | Its steps in the scan queue (`Shares::Static(100)`, `Latency::Matters(100 µs)`) beside the loop's queue (1,000 shares, 500 µs) and the medium queue a get's partition reads run in (500, 100 ms), and since [O192](../../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll) the merge queue a merge's steps run in (500, 500 µs); its encode steps from the second inbox, while no message waits or once every 10 ms and fifty holds ([F117](../../features/scan-class.md)) | Yes |
| An object executor's cpu | ~~Three queues at a 100 µs goal; a rebuild, a move and a scrub wait for their slice's foreground and recovery~~ Four since [F179](../../features/latency-levels-in-the-object-store.md), Critical's above the three, a request in its level's queue; a rebuild's, a move's, a scrub's and a client's Bulk piece unpaced while its slice and device are idle, at its floor of F128's share otherwise, a scrub after recovery | ~~Partly~~ Yes since F179, with a floor |
| A device | F119's ceiling, its trickle while a foreground read is in flight, F128's share of busy time, sixteen scan reads in flight | **No** |
| A link | F147's quarter of the link, set on each socket by `SO_MAX_PACING_RATE`, ~~every scan's answers~~ a Bulk scan's alone since [F177](../../features/latency-levels-at-a-link.md), a Standard or Critical scan's never paced | **No**, and since X43 it stays so for Bulk |
| A shard's places and the scan budget | Two scan pages in flight a shard, ~~drawn in turn~~ at each level since [F178](../../features/latency-levels-places-and-budget.md), drawn in turn by level, shares by principal ([F148](../../features/scan-shares.md)) | ~~Yes~~ No since F178; before it yes, ~~though a shed page is not served in turn~~ ~~a freed place held for the scan of its principal shed there longest ago since [Resolved #446](../../appendix/resolved/scans-served-in-turn.md)~~ a page past the places waiting on the shard, a freed place going to the queued page whose principal, then scan, holds the fewest, since [O198](../../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) |

## glommio's rings and queues, read for this

The question put with the proposal was whether a level could be a glommio latency ring. Read in the fork at its
current head (`4fb93d2`):

- **An executor has three rings, chosen by a request's kind, ~~never by its task queue~~ and since
  [F181](../../features/latency-levels-latency-ring.md) a file read by its task queue's mark** (`Reactor::ring_for_source`,
  `sys/uring.rs`). Disk reads and writes go to the poll ring if their device polls and to the main ring otherwise
  (since the fork's `a063f96` a stacked device, an LVM volume's, never polls: [Resolved
  #465](../../appendix/resolved/polled-reads-through-device-mapper.md));
  socket receives, accepts and connects go to the latency ring; everything else to the main ring. A socket receive
  there is a `SockRecv` submitted to the ring: a `TcpStream`'s read tries a nonblocking recv and then waits on a
  `PollAdd`, which goes to the main ring, so a Shoal connection's readiness preempts nothing ([item
  471](../../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)). A source carries
  `IoRequirements`, a latency, which nothing reads to choose a ring. Since F181 it carries its task queue's mark too
  (`set_latency_reads`), which sends a file read to the latency ring whatever its device. glommio keeps busy requests off the latency ring on
  purpose: "the more request we issue there, the less effective it becomes".
- **The latency ring is a preemption signal.** `need_preempt` reads its completion queue's head and tail
  (`preempt_pointers`), one comparison and no syscall. The ring holds the preempt timer, armed at the shortest latency
  among the active `Latency::Matters` queues, and the eventfd another thread's wake lands on.
- **Task queues are picked by virtual runtime weighted by shares** (`executor/mod.rs`), a fair scheduler that gives an
  idle executor's whole time to any queue with work. A queue's latency only sets how soon the preempt timer fires.
  Preemption is cooperative: a task yields where it checks. A queue that wakes is given the active queues' least
  virtual runtime plus one, so it runs after a busy queue's next poll
  ([O242](../../appendix/optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)).
  Since [O224](../../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)
  a task may also ask for a preemption by its own clock (the fork's `yield_if_past`), honoured until the next io poll;
  a scan's steps do, at `scans.poll_budget`.
- **Every SQE has an `ioprio` field** (`uring_sys`), which ~~nothing sets~~ a read's and a write's take from their task
  queue, or a scope over it, since [F176](../../features/latency-levels-io-priority.md).

So **a level is not a ring.** The rings are three submission paths sorted by the kind of I/O. Every ring's requests to
one device land in the same device queue, so none orders the device: every NVMe on the lab runs the `none` scheduler,
which ignores an SQE's priority. A ring per level would add rings to poll and submit at every turn of every executor.
What glommio gives a level cheaply is **a task queue**, its shares and its latency, and the latency ring's preemption.
~~One ring change is worth measuring: a Critical request's disk reads routed to the latency ring (`ring_for_source`
reading the source's `IoRequirements`), so their completion preempts a Bulk step at once rather than at the next timer.~~
One ring change was worth making, and is built ([F181](../../features/latency-levels-latency-ring.md), 2026-12-27): a
Critical queue's file reads go to the latency ring, so their completion preempts a Bulk step at once rather than at the
next timer. The queue is marked, rather than `ring_for_source` reading `IoRequirements`, since every shard queue has
a goal and the scan queue's is among the shortest. Beside Standard gets at saturation it took 197 µs [165, 208] off a
Critical get's p99. Critical is rare by its grant, which is what keeps the ring effective.

## The design

### The levels

Three a request may name, and one none may:

| Level | Taken by default by | Means |
| --- | --- | --- |
| System | The control plane, replication rounds and heartbeats, a WAL's syncs | Above every other; never named by a request, so no load holds a lease or a vote ([item 284](../../appendix/resolved/a-burst-starves-its-replication.md)) |
| Critical | Nothing: a request names it, and its principal holds a grant for it | Ahead of every other request at every resource |
| Standard | Gets, inserts, updates and deletes, SHQL's `SELECT`, object operations, ordered scans | Today's foreground |
| Bulk | Whole scans of a table, listings, aggregates; rebuilds, moves, scrubs, backups | Takes whatever the others leave, all of it while nothing else is there, and is guaranteed a floor while something is |

~~The defaults are [Q63](contract.md#questions-to-answer)'s to settle.~~ The defaults are these, settled by
[Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25): an ordered scan is a range query a client pages through, and Standard; an aggregate reads its table
whole, and is Bulk. Queries are never the highest by default: a client asks for Critical, and only a principal granted
it gets it.

### On the wire

**Two of a frame header's free flag bits** (9 and 10 of the sixteen; 0 to 8 are spent) on a request frame, a bundle
(`Queries`), a scan page (`ScanPage`) or an object operation (`ObjectOp`): `00` its kind's default, `01` Critical, `10`
Standard, `11` Bulk. ~~A peer round trips a bit it does not know and never refuses one
([F10](../../features/framing-and-protocol-evolution.md), `Flags`), so a node built before levels runs the request at
its kind's default: **no capability and no wire version**, and the hello's full capability byte is not touched.~~ A
peer round trips a bit it does not know on a bundle ([F10](../../features/framing-and-protocol-evolution.md),
`Flags`), so a node built before levels runs one at its kind's default. **But not on a page or an operation**:
`ScanPage::decode_parts` refused any header flag, and `ObjectOp::decode` any but `STREAMED`, so a build before levels
ends the connection on either. So, as built ([F173](../../features/latency-levels-on-the-wire.md), decided with the user
on 2026-12-25), **a client asks by a flag on its hello's header**, `READS_LATENCY_LEVELS`, which a node that reads levels
sets on its ack; a page or an operation names a level only down such a connection, and goes at `00` down any other. The
hello's full capability byte is not touched, and the level's bits take no wire version. ~~A forward, a run of a bundle
and a gather's share carry the level the same way between peers.~~ A forward, and a gather's share, carry the bundle's
level in its preamble's free byte 33, which a build before it writes as zero and never reads.

### Who may name one

**Critical takes a grant**, a privilege `critical` on a table or a bucket that `read` and `write` never imply ~~and
`all` holds~~ and `all` never holds either: it is granted by name alone ([Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)), so it stays rare, which is
what keeps the latency ring effective. It is judged where the request is admitted, beside its table's grant. ~~Standard and Bulk take none: a client may always ask for less,
though for a whole scan, a listing or an aggregate, whose default is Bulk, Standard asks for more: M40's review filed it
as [item 537](../../appendix/known-issues.md), and whether it should take a grant is
[Q67](contract.md#questions-to-answer).~~ **A level above its kind's default takes that level's grant**
([Q67](contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29), settled 2026-12-29 with the user): Standard on a whole
scan, a listing or an aggregate, whose default is Bulk, takes `standard`, a privilege on a table or a bucket granted by
name alone and never in `all`, which `critical` admits too. Bulk, and Standard on any other kind, take none, since a
client asks there for its kind's default or less. ~~Not built: until item 537's fix, a
node takes Standard on those kinds with no grant.~~ Built by [Resolved #537](../../appendix/resolved/standard-scans-granted.md) (2026-12-29), wire 31
(`STANDARD_GRANT_WIRE_VERSION`) gating committing `standard`. A
request naming a level its principal is not granted is refused by name, never quietly lowered, so a client
misconfigured finds out (settled by [Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)). Within a level, [F148](../../features/scan-shares.md)'s shares between principals hold
as they do now.

**A grant naming `critical` commits only once wire 30 is activated** (`LEVELS_WIRE_VERSION`), as one naming `scan` does
at 18 ([F151](../../features/scan-wire-version.md)), since a member built before it refuses a privilege's name it does not
know ([F173](../../features/latency-levels-on-the-wire.md)). As built, a Critical request is judged beside the grant its
work needs, a query at a time in a bundle, and on its bucket for an object or a listing. An admin, and any connection to a
node that asks no authentication, is held to nothing.

### A shard's cpu

- **The loop**: a message carries its level. At each turn the loop moves what its inbox holds into a queue a level, all
  on its own thread, and handles the highest level that has one. A lower level is guaranteed a message after a bounded
  run of higher ones or a bounded time, as the second inbox is today (once every 10 ms and fifty holds). The
  inbox-to-inbox channels stay one a pair of shards, so nothing in the shards' channel layout changes. As built
  ([F174](../../features/latency-levels-in-the-shard.md)), a message's level is read from what it already carries (`ServerMsg::placement`, a routed query's
  `QueryMetadata::latency`), ~~a client's cancel and~~ its connection's end ~~are fences~~ is a fence behind the lowest level the
  connection used, a client's cancel takes its bound as it is drained and waits at System
  ([Resolved #511](../../appendix/resolved/cancel-bounded-at-arrival.md)), and a connection's opening is handled as it
  is drained, never held.
- **The tasks a request spawns** (a gather's waits, a read barrier, a page's task, a partition's load, an object
  operation) are spawned into its level's queue: Critical's new queue above today's, Standard's today's loop and medium
  queues, Bulk's today's scan queue. A queue costs a few hundred bytes and a heap entry; a request costs nothing more
  than a spawn into another handle. As built ([F174](../../features/latency-levels-in-the-shard.md)), a read barrier and a partition's read are spawned so,
  the reads by one loader in Critical's queue rather than a loader a level; ~~a page's task~~ a scan's steps stay in the
  scan queue, which their yield needs, and ~~an object operation's task is m40-objects'~~ an object operation's task is
  spawned into its level's queue since [F179](../../features/latency-levels-in-the-object-store.md).
- **What a step yields to is unchanged**: Bulk's steps yield where scan steps yield now, on `need_preempt`, which a
  higher level's work coming in raises through the latency ring.
- **A Critical request's way in is Critical's too.** [X43](latency-levels-priced.md#leg-1-the-cpu-a-critical-get-by-its-queue-and-its-ring)
  found a Critical inbox and task queue alone took a Critical get's p99 beside Standard gets at saturation to 0.84 of
  the same get sent with no level, and the latency ring to 0.60. The rest was the bundle's way in: the connection's
  reader and the shard's relay, run in the queues the saturating load shares. So a Critical request's frame is read
  and relayed in Critical's queue as well. As built ([F174](../../features/latency-levels-in-the-shard.md)), decided with the user, a client sets
  connections apart for its Critical bundles and flags them on the hello (`CRITICAL_CONNECTION`), and a node runs
  such a connection's relays in Critical's queue ~~for its whole life~~ for a principal that may name Critical: a relay is
  one task, which cannot move between queues frame by frame. Since
  [Resolved #538](../../appendix/resolved/critical-judged-by-table.md) such a connection carries Critical bundles alone,
  any other frame ending it, and is closed at its next frame once its principal holds `critical` nowhere; and each
  message naming Critical is ordered by what it names, judged where its shard drains it.
- **A table's compaction and an order index's merges stay where they are.** Their debt is the writes': a compactor
  held behind a steady foreground holds a node past its memory
  ([item 216](../../appendix/known-issues.md#216-writes-faster-than-a-nodes-merges-hold-it-past-its-memory-budget)),
  and an index whose merges fall behind its commits ~~refuses them once a manifest is full (item 448)~~ holds them once
  a manifest is full, and so the writes behind them, since its merges run a level at once
  ([Resolved #448](../../appendix/resolved/order-index-merges-a-level-at-once.md)).

### A device

**Built as [F175](../../features/latency-levels-at-a-device.md)** (2026-12-26), as this section says but where it
says otherwise: the object store's slices are left to m40-objects (counted since [F179](../../features/latency-levels-in-the-object-store.md)), a merge is counted as one job rather than write
by write, and ~~each SQE's `ioprio` is m40-ioprio's~~ each SQE's `ioprio` is
[F176](../../features/latency-levels-io-priority.md)'s. A root may name its `media`, which overrides the kernel's probe.

A device's pace (`TablePace`, `server/scans.rs`, one a device a node's shards share) becomes **a gate by level**:

- **Every I/O on the device is counted at its level**: a get's partition read and a scan's, a WAL's writes and syncs,
  a table's merges' and an order index's writes, at Standard with the writes they pay for, the object store's reads
  and writes on the device's slices. Each level keeps the last time one of
  its I/Os was in flight on a cache line of the shard's own, as F119's foreground counters are.
- **Critical and Standard I/O is never held.** Whether Standard is held to a depth while Critical is in flight is
  ~~X43's to answer~~ M40's to measure: X43's device leg ran Standard and Bulk alone.
- **Bulk I/O is work-conserving with a floor.** While no Standard or Critical I/O has been in flight on the device
  within a hold time, Bulk may keep up to sixteen reads in flight and is paced by nothing. Otherwise it is held to its
  floor: one read in flight, or a few, and the floor's share of the device's time a second, F128's share with
  item 449 fixed ([Resolved #449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md)). **The share becomes a floor under contention, not a ceiling always.**
- **The hold and the depth are a kind of device's** ([X43](latency-levels-priced.md#leg-2-a-device-the-gate-by-hold-and-depth)).
  A 0.5 ms hold kept W7's budget on europa's Optane beside every stream and read ten times today's pace beside a light
  one; a 970 EVO needed 5 ms, and read 1.28 times today's pace beside a steady stream. Depth set the tail on the Optane
  once the gate was shut, and only Bulk's rate on a 970 EVO. **A disk keeps today's pace**, its Bulk reads at best
  effort ([Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)): no hold and depth kept the budget on two disks of three. **The hold is 5 ms on every solid
  state device unless a node sets it** (`levels.bulk.hold`, Q63), since the kernel tells no Optane from a 970 EVO; a
  hold learned from what an open gate costs the device's Standard reads is
  [O252](../../appendix/optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads).
- **A WAL on the scan's device keeps the gate shut.** A 970 EVO's WAL flushing back to back was in flight the whole
  time, and the flushes its reads waited behind taught the floor a cost fifty times its own
  ([O250](../../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind)).
  [Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25) kept it so: every sync counts as Standard I/O, and beside a writing foreground the gate opens only where
  the WAL has a device of its own ([X44](host-settings-priced.md)).
- **Each SQE carries its level's I/O priority** (`ioprio`: ~~real time, best effort, idle~~ since [Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25) a
  level of best effort each, Critical's the highest, Standard's the default and Bulk's the lowest, never real time and
  idle on no device by default), a change in glommio's fork. **Built as
  [F176](../../features/latency-levels-io-priority.md)** (2026-12-26): a task queue's priority, a read's and a write's
  SQE alone carrying it, and a scan's page and walks, which run in the scan queue whatever their level, at their page's.
  The lab's disks run `mq-deadline`, which honours it; the NVMe's `none` ignores it. It costs nothing where it does
  nothing. X43 found idle cut a disk's Standard p99 beside an unpaced scan to 0.03 to 0.50 of best effort's, though it
  kept no budget
  ([O251](../../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail)),
  and on an NVMe switched to `mq-deadline` it only took Bulk's rate. The real-time class is refused a process
  without `CAP_SYS_ADMIN` or `CAP_SYS_NICE`, which the lab's nodes lack, and would put a Critical read ahead of
  System's WAL syncs. `mq-deadline` orders by class, so the three levels order nothing on the lab's disks; a scheduler
  that reads a level within its class does.

[X18](table-reads-paced.md) is why the gate counts what F119's idle check did not. Idle gating changed nothing there
because it never engaged: a device rarely had a foreground read in flight with the cell's rows warm, and the cell's
inserts paid for the WAL's flushes on the scan's device. The read tail followed how many scan reads waited ahead of a
foreground read, not their bytes. So the gate counts a WAL's syncs as Standard I/O, and it bounds Bulk's depth, never
its bytes.

### A link

F147's pace binds always. Under levels a connection's level sets its socket's priority (`SO_PRIORITY`), and ~~**a Bulk
connection is paced to its floor's share of its link only while a Standard or Critical connection has sent on that link
within the hold time**, unpaced otherwise: the device's gate, a link at a time, the pace set again at most once a
millisecond a connection.~~ **a link keeps F147's share**
([X43](latency-levels-priced.md#leg-3-a-link-the-gate-against-f147s-share-and-fqs-bands)). With two members answering
one gigabit client, a link's gate left a Standard connection's p99 at 3.7 to 3.8 times the share's: the member whose
Bulk stream filled the client's port beside the other answered no Standard request, so its gate never shut.

The other way is the host's queueing discipline: `sch_fq`'s three bands by a packet's priority (Linux 6.8 and later).
Every lab NIC runs `fq_codel`, which has none, and fq's bands weight rather than order. Neither way governs a switch
port two senders share, as a client's port is when every member answers its scan. [M24's
confirmation](../../appendix/resolved/paced-scan-reads-and-inserts.md) found any steady quarter of the lab's gigabit
doubling the cell's read p99, ~~so that case is X43's too~~ and X43 measured it there: `fq`'s bands
held a Standard connection worse than the share with one member (1.96 and 2.84 times its p99) and with two (4.49).

**As built** by [F177](../../features/latency-levels-at-a-link.md) (2026-12-26): only a Bulk scan's answers are paced,
to F147's share, and a paced connection's packets carry `TC_PRIO_BULK` (`SO_PRIORITY` 2) until it is let go. A
Standard or Critical scan's answers are never paced and keep the kernel's priority, 0, so no connection is raised above
the replication and control lanes. A scan's reply carries its page's level to the write relay, and a client keeps a Bulk
page's scan connections apart from the others', since a pace is a socket's. A link's speed is still read from its
interface, now capped by `networking.link_speed` (once `scans.link_speed`, refused by name), so a speed named too high
never unpaces Bulk.

### Places and memory

A shard's scan places are kept by level, so a Standard scan never waits for a place behind Bulk pages, and within a
level a freed place goes to the queued page whose principal, then scan, holds the fewest places, as
[O198](../../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) gives it, so a level
keeps a queue of its own ([Resolved #446](../../appendix/resolved/scans-served-in-turn.md); ~~to the scan shed there longest
ago that asked again since, [Resolved #463](../../appendix/resolved/scan-turn-after-asking-again.md)~~ until O198). The scan
budget's draws are served in turn by level, then by arrival.

**As built** by [F178](../../features/latency-levels-places-and-budget.md) (2026-12-26). Each level keeps `scans.pages_in_flight` places on a shard, with a queue, a
share and a drain of its own, so a shard reads up to three times that many pages while every level is busy. The scan
budget serves its draws by level, then by arrival, and a lower level's head passed over by higher draws for F174's
bound (10 ms) is served next, so Bulk never starves. Both were chosen with the user
([the record](contract.md#m40-admission-places-and-the-budget-by-level-2026-12-26)).

### The object store

An object operation's foreground runs at its request's level, Standard by default; a rebuild and a move at Bulk; a
scrub at Bulk ~~with the lowest floor~~. Each object executor's three queues become the levels' queues, and its slices'
I/O goes through its device's gate as a table's does.

**As built** by [F179](../../features/latency-levels-in-the-object-store.md) (2026-12-26), with three choices made with the user. An object executor runs a Critical queue
above its foreground, apply and background queues, at a shard's Critical figures, and its background queue reads at
Bulk's I/O priority. The object lane's head names a request's level in its first reserved byte, Standard as none, so
no wire version was needed. Every object I/O is counted at its level on its device's pace, in a slot of its executor's
own, so a table scan's gate and the object store's shut for each other. A Bulk piece runs unpaced while its slice is
idle and its device open to Bulk, and otherwise **takes its floor**: one piece a slice at a time, its device's last
floor piece's time taken from F128's share and settled by what it took. A scrub does not take a lower floor: it shares
the floor and waits out every rebuild or move piece in flight or waiting on its slice. The lane's own queues stay first
in, first out ([todos](../../appendix/todos.md#the-object-lanes-queue-by-level)).

### The settings

~~`scans.ceiling`, `scans.trickle`, `scans.device_time` and `scans.link_share` stop being caps. What remains is the
floor (`levels.bulk.device_time`, `levels.bulk.link_share`, `levels.bulk.depth`) and the hold time. Whether the old
keys are read as the floor's for a release, or refused by name, is Q63's.~~ Since X43 a disk keeps today's pace and a
link F147's share, so only a solid state device's caps give way. [Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25) moved every pace key into a block of
Bulk's, since they govern Bulk work of every kind, a rebuild's and a scrub's as much as a scan's, and no longer an
ordered scan, which runs at Standard. A node refuses the old `scans.*` pace keys by name at its start, its message
naming each one's new key:

```yaml
levels:
  bulk:
    hold: 5ms           # a solid state device stays shut to Bulk this long after Standard or Critical I/O
    device_time: 75ms   # Bulk's floor while shut, F128's share; a rotational device's pace always
    depth: 16           # Bulk's reads in flight a device, never under 4 (was scans.device_reads)
    link_share: 25%     # a Bulk scan answer's share of each link, F147's, Bulk's alone since F177 (was scans.link_share)
    disk:               # a rotational device keeps today's pace (was scans.ceiling and scans.trickle)
      ceiling: 100MiB
      trickle: 2MiB
```

`scans` keeps what is a scan's own: `enabled`, `pages_in_flight`, `stall_after` and `poll_budget`. ~~Where
`link_speed` goes is M40's link step's.~~ M40's link step moved `link_speed` to `networking.link_speed`, a cap on what
each interface reports, and refuses `scans.link_speed` by name ([F177](../../features/latency-levels-at-a-link.md)).

As built by [F175](../../features/latency-levels-at-a-device.md): the five old keys are refused whatever each holds,
`null` included, with scans on or off, every one present named in the one refusal. `link_share` moved in the
device's step, decided with the user on 2026-12-26, so every old key is refused at once; ~~until m40-link it still
paces every scan's answers whatever their level~~ since F177 it paces a Bulk scan's answers alone. A filesystem root's `media: rotational | solid_state` overrides
the kernel's probe of its device, so a node, or a test, can keep today's pace on a device the kernel calls solid
state.

### The client

A request names its level on the client's builders: `client.at(Level::Critical).send(..)`, a scan's
~~`.level(Level::Standard)`~~ `.latency(LatencyLevel::Standard)`, SHQL's `AT BULK` before a statement, a level picker in shoalctl, and the bench's `--level`
for an arm and its event. A client without a level sends `00`, its kinds' defaults. As built
([F173](../../features/latency-levels-on-the-wire.md)), a scan builder's `.level(..)` was its read level already, so the
latency level is `.latency(LatencyLevel)`, on `SendOptions`, a scan's, an ordered scan's and a bucket's builders, and
`client.at(LatencyLevel::Critical)` borrows the client. shoalctl's picker is the key ~~`l`~~ `Space L` ([shoalctl's keys](../../operations/shoalctl.md#keys)). ~~The bench's `--level` is
m40-bench's.~~ As built by [F180](../../features/bench-latency-levels.md), the bench's are `--levels` (a list, each
level an arm of its own named `at-<level>` before its event), `--event-level` and `--paced-level`, and a node's figures
count each level's requests and waits apart (`NodeStats::levels`).

## Alternatives rejected

- **A ring per level.** The rings are submission paths sorted by the kind of I/O; none orders a device, and each more
  is one more to poll and submit at every turn.
- **Every foreground disk read on the latency ring.** glommio's own warning: a ring that completes at every read
  preempts at every read, and stops meaning anything.
- **The kernel's I/O priority alone.** The lab's NVMe run `none`, which ignores it; `mq-deadline` on them costs a lock
  a request, which X43 can price but which is not a default to choose blind. X43 priced it: under `mq-deadline` idle
  bought an NVMe's Standard tail only by taking Bulk's rate, and on a disk cut the tail without keeping the budget.
- **A deadline a request names, an SLO.** A scheduler can order levels; what a deadline bounds, a query's
  `query_deadline` already does.
- **The pace kept and its share raised.** It still binds on an idle cluster, and raises the cell's tail when it does
  not.
- **A priority by principal alone.** One principal runs interactive gets and bulk scans both.
- **A cap a principal sets on its own scans**: what it does not know is what else is on the device.

## What it costs

A request's level is two bits it already had room for and a branch where it is admitted. A device's gate reads one
timestamp a level before each Bulk read, as F119 reads its foreground counters now; a foreground I/O stores one. A
~~link's gate sets a socket's pace at most once a millisecond~~ link keeps F147's pace for Bulk, and its socket's priority
costs two system calls a Bulk stream (F177). Critical's task queue is one more queue an executor.

## What it breaks

- **A Bulk scan beside a steady foreground reads at its floor**, as slowly as today beside the reference cell. The gain
  is where nothing competes.
- **W7's budget is judged with the scan at Bulk.** A scan named Standard is held to no budget: it is an equal.
- **A writing foreground keeps a device's gate shut**: every WAL sync is Standard I/O ([Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)), so a Bulk scan
  on a device its WAL shares reads at its floor while anything writes. A WAL on a device of its own is the way out.
- **An ordered scan is Standard unless it names Bulk** (Q63), so no budget holds the foreground beside one by default.
- **A WAL's batch is shared**: a Bulk write syncs with every other in its batch, so a level orders a write's cpu and
  admission, never its log.
- **No host governs a switch's port.**

## Invariants to uphold

- **System is above every level, and no request names it.**
- **Every I/O on a device is counted at its level by its gate**, a WAL's syncs among them.
- **Bulk never starves**: its floor holds under any load, so a rebuild, a move and a scrub finish.
- **What a write leaves owing is never Bulk**: a table's compaction and an order index's merges keep pace with the
  writes that made them.
- **A level never widens a grant**: Critical by grant alone, `all` never including `critical` (Q63); Standard on a
  whole scan, a listing or an aggregate by `standard` or `critical`, `all` never including `standard` (Q67, ~~built by
  item 537's fix~~ built by [Resolved #537](../../appendix/resolved/standard-scans-granted.md)); and a request's table grant judged as before.
- **An older node runs a request at its kind's default**, never refuses it for its level: a page or an operation names
  one only down a connection whose ack said it reads levels ([F173](../../features/latency-levels-on-the-wire.md)).
- **No grant naming `critical` commits below wire 30**, nor ~~, once item 537's fix builds it,~~ one naming `standard`
  below its wire, 31 (Q67, [Resolved #537](../../appendix/resolved/standard-scans-granted.md)).

## Prerequisites

[Item 449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md) (resolved),
since the floor is F128's share and its cost must be right, and
[item 446](../../appendix/resolved/scans-served-in-turn.md) (resolved),
since places by level are served in turn. Both are among M27's fixes.

## How it would be measured

**Measured** (2026-12-24 and 25): [X43's record](latency-levels-priced.md).

[X43](spikes.md#x43-latency-levels-priced), on the lab before any of it is built:

1. **The cpu**: a Critical get beside Standard gets at saturation and a Bulk scan's steps, three queues on a lab
   branch, its disk reads on the main ring and on the latency ring.
2. **A device**: on the 970 EVOs, europa's Optane and a disk, a Standard read stream at 100, 1,000 and 10,000 a second
   beside a WAL's syncs, and Bulk reads under the gate at depths of 1 to 16 and holds of 0.5 to 20 ms; and the disks
   under `mq-deadline` with each level's `ioprio`.
3. **A link**: a Standard connection's p99 beside a Bulk stream on one gigabit link, F147's share against the link's
   gate and fq's bands, and two members answering one client.
4. **The whole**: the reference cell beside a full scan of `Big` at Bulk, and `Big` alone, today's pace against the
   gate.

## Acceptance tests

The names are the rows' until M40's design names its tests. A row of the lab's is an exit, not a function: its
*Proves* cell links the page that records its run once there is one, by [Resolved #360](../../appendix/resolved/lab-exit-rows.md)'s
rule.

| Test | Gate | Proves |
| --- | --- | --- |
| `the_reference_cell_holds_its_budget_beside_a_bulk_scan` | M40 | The reference cell within W7's budget beside a whole scan at Bulk, on every lab host. **Lab exit**, ~~its record not yet run~~ **met** at [M40's exit](m40-exit.md#rows-1-and-2-the-side-cluster) (2026-12-27): its read p99 1.02 of before and its insert p99 1.06 at the defaults |
| `a_bulk_scan_alone_reads_near_its_unpaced_rate` | M40 | A whole scan alone at Bulk reads at least three quarters of its rate with no pace. **Lab exit**, ~~its record not yet run~~ **met** at [M40's exit](m40-exit.md#big-alone) both ways: 0.998 of the device's pace lifted and 0.829 of every Bulk limit lifted, each Zen1 member at a quarter of its link |
| `a_critical_get_holds_its_p99_beside_standard_gets` | M40 | A Critical get's p99 beside Standard gets at saturation within its p99 alone. **Lab exit**, ~~its record not yet run~~ **unmet** at [M40's exit](m40-exit.md#row-3-a-critical-get-beside-standard-saturation): 631 µs against a budget of 350 on 250 alone ([O253](../../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)) |
| `a_rebuild_and_a_scrub_finish_under_standard_load` | M40 | A rebuild and a scrub finish under Standard load at saturation, their floor held. **Lab exit**, ~~its record not yet run~~ **met** at [M40's exit](m40-exit.md#row-4-a-rebuild-and-a-scrub-at-saturation): at 16 in flight a failed device's moves settled in 126 s and a deep scrub ended in 85 s, each doing the same Bulk I/Os as at 2 in flight; the failure's cost to the gets beside it is [item 549](../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times) |
| `a_critical_request_without_its_grant_is_refused` | M40 | An integration test: a request naming Critical without its grant is refused by name |
| `a_node_before_levels_runs_a_named_one_at_its_default` | M40 | An integration test: a node built before levels answers a request naming one at its kind's default |
| `every_io_on_a_device_is_counted_at_its_level` | M40 | A unit test: every I/O on a device is counted at its level, a WAL's syncs among them |
| `a_read_in_each_levels_queue_carries_its_levels_io_priority` | M40 | A unit test: a read from each level's task queue carries its level's `ioprio`, a level of best effort each ([F176](../../features/latency-levels-io-priority.md)) |
| `all_never_includes_critical` | M40 | A unit test: `all` is read, write and scan, never `critical`, so Critical is granted by name alone (Q63) |
| `an_old_scans_pace_key_is_refused_by_name` | M40 | An integration test: a node whose configuration sets a `scans.*` pace key refuses to start, naming the `levels.bulk` key that replaced it (Q63), or `scans.link_speed`, naming `networking.link_speed` (F177) |
| `a_standard_scan_beside_a_bulk_one_is_not_paced` | M40 | An integration test: a Standard scan's answers are never paced on their link, alone or beside a Bulk scan's, which are held to F147's share ([F177](../../features/latency-levels-at-a-link.md)) |
| `a_standard_scans_page_takes_a_place_ahead_of_every_bulk_page_waiting_for_one` | M40 | An integration test: a Standard page is answered at once beside a Bulk page held in a shard's one place and four Bulk pages queued for it, one of its own table, which wait on ([F178](../../features/latency-levels-places-and-budget.md)) |

## Questions for Q63

✅ **Settled 2026-12-25** with the user, on [X43's figures](latency-levels-priced.md) ([the record](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)). Each
question is kept with its answer.

- **The defaults**: is an ordered scan Standard, as a range query, or Bulk, as a scan? Is an aggregate Bulk?
  **Settled**: an ordered scan is Standard, an aggregate Bulk.
- **A level past a grant**: refused by name, as preferred, or lowered to the highest granted? **Settled**: refused by
  name. Critical's grant, `critical`, is never implied by `all`.
- **Two levels or three**: Critical exists so the default need not be the highest; without it Standard is the
  highest and the default both. **Settled**: three.
- **The old settings**: read as the floor's for a release, or refused by name at a node's start? **Settled**: the
  pace's keys move to `levels.bulk`, and the old `scans.*` ones are refused by name at a node's start
  ([the settings](#the-settings)).
- **The gate's hold by kind of device** (X43): 0.5 ms on an Optane and 5 ms on a 970 EVO, set by the device's class, or
  learned from what an open gate costs a Standard read? **Settled**: 5 ms on every solid state device unless a node
  sets `levels.bulk.hold`; a learned hold is
  [O252](../../appendix/optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads),
  optional.
- **A disk's level** (X43): today's pace, its Bulk reads at idle
  ([O251](../../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail)),
  or both? **Settled**: today's pace, its Bulk reads at best effort; O251 stays optional.
- **Critical's `ioprio`** (X43): best effort's highest level, or real time where a deployment grants the capability?
  **Settled**: best effort's highest, by design, since real time would put a Critical read ahead of System's WAL syncs.
- **What a WAL's syncs count for** (X43): a gate that counts each as Standard I/O was shut through a whole scan of
  `Big` by 200 inserts a second across three members, so a Bulk scan reads at its floor whenever anything writes.
  Every sync, the syncs past a rate, or none where the WAL has a device of its own
  ([X44](host-settings-priced.md))? **Settled**: every sync, as Standard I/O; a WAL on a device of its own counts its
  syncs there.
- **A grant for Standard where the default is Bulk** ([Q67](contract.md#questions-to-answer)), opened by M40's review
  (2026-12-27, [item 537](../../appendix/known-issues.md)): a whole scan, a listing or an aggregate at Standard takes
  Standard's places, no device's gate and no link's share, with no grant. ~~Open; Q63's answer stands meanwhile.~~
  **Settled** 2026-12-29 with the user ([Q67's record](contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)): a level above
  a kind's default takes that level's grant, so Standard on these kinds takes `standard`, granted by name alone and
  never in `all`, `critical` admitting it too; ~~item 537's fix builds it~~ built by [Resolved #537](../../appendix/resolved/standard-scans-granted.md).

## Related

[W7](isolation.md), [F117](../../features/scan-class.md), [F119](../../features/scan-pacing.md),
[F128](../../features/device-time-pace.md), [F147](../../features/scan-link-pace.md),
[F148](../../features/scan-shares.md), [X18](table-reads-paced.md), [M27's exit](m27-exit.md).
