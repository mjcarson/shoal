---
id: "m40steps"
title: "M40's steps and its exit"
group: "latency-levels"
needs: ["Q63"]
docs: ["../latency-levels.md", "../milestones.md#m40-latency-levels-a-request-names"]
nodes:
  - id: "m40-wire"
    title: "A request's level on the wire and in the client"
    status: "done"
    docs: ["../latency-levels.md#on-the-wire", "../../../features/latency-levels-on-the-wire.md"]
    description:
      why: "No request can say how urgent it is: every query reaches a shard at one priority and every scan at its pace."
      what: "A request's level rides header flags 9 and 10, a page's or an object operation's only to a node whose hello ack says it reads levels; `.latency`, `client.at`, SHQL's `AT` and shoalctl name it; Critical needs `critical`, never in `all`, committed past wire 30; a level past its grant is refused by name."
      details: "Q63 (2026-12-25, `docs/src/future-work/scans/contract.md`): three levels; `critical` a fourth privilege on a table or a bucket, never in `all`, unlike Q39's `scan`; a level past its grant refused by name, never lowered. Built as F173 (2026-12-25), with three changes from W43 decided with the user: a page or an operation names its level only where the ack set `READS_LATENCY_LEVELS`, since a build before levels refuses a flag on either and ends the connection; the client's name is `.latency(LatencyLevel)`, since `.level(..)` is a scan's read level; wire 30 (`LEVELS_WIRE_VERSION`) gates committing `critical`. A forward carries the level in its preamble's byte 33. `At` has no `exists` (todos). Nothing honours a level yet."
    acceptance:
      - unit: { text: "A frame's level round trips through a peer that does not know its bits", test: "shoal-proto/src/shared/protocol/tests.rs::a_frames_level_round_trips_through_a_peer_that_does_not_know_its_bits", status: met }
      - integration: { text: "A node built before levels answers a request naming one at its kind's default", test: "shoal/tests/cluster_fixture.rs::a_node_before_levels_runs_a_named_one_at_its_default", status: met }
      - integration: { text: "A request naming Critical without its grant is refused by name", test: "shoal/tests/authorization.rs::a_critical_request_without_its_grant_is_refused", status: met }
      - unit: { text: "`all` is read, write and scan, never `critical`", test: "shoal-proto/src/shared/grants.rs::all_never_includes_critical", status: met }
  - id: "m40-shard"
    title: "A shard's loop and its tasks by level"
    status: "done"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#a-shards-cpu", "../../../features/latency-levels-in-the-shard.md"]
    description:
      why: "A shard's loop takes its messages in the order they came and a request's tasks run in the queue its kind chose, so a Critical get waits behind a burst of Standard ones."
      what: "The loop takes the highest level it holds, a lower one within its bound; a request's partition read runs in its level's queue, and so do the relays of a connection set apart for Critical."
      details: "X43 (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`) gave only the shard's inbox and a partition read a Critical queue, and that took a Critical get's p99 beside Standard saturation to 0.84 of the same get sent with no level, the latency ring to 0.60: the rest was the connection's reader and the shard's relay, run in the queues the saturating load shares. So a Critical request's frame is read and relayed in Critical's queue too. Built as F174 (2026-12-26): an inbox a level drained from the one kanal channel, F117's bound for each lower level, and its held count in the admission bound; a client's cancel and end are fences behind the lowest level its connection used; a bundle is ordered as Critical only for a principal that may name Critical, so one refused waits its turn; one loader in Critical's queue spawns each read in its level's queue; a client sets Critical connections apart (`critical_connections`, 2), flagged on the hello (bit 10, `CRITICAL_CONNECTION`), their reader and writer in Critical's queue for a principal that may. glommio's wake left as it is, as decided with the user: criterion 3 is unmet as measured, 0.766 [0.742, 0.797], and O253 is filed."
    acceptance:
      - integration: { text: "On a shard saturated by Standard gets, a Critical get is answered ahead of the queue", test: "shoal/tests/levels.rs::a_critical_get_is_answered_ahead_of_a_saturated_shards_queue", status: met }
      - integration: { text: "Under a steady higher level a Bulk message is handled within its bound", test: "shoal/tests/levels.rs::a_bulk_message_is_handled_within_its_bound", status: met }
      - kind: performance
        text: "A Critical get's p99 beside Standard gets at saturation within half the same get's sent with no level"
        metric: "critical-get-p99-ratio"
        at-most: 0.5
    performance:
      labels: ["No level", "Critical"]
      note: "In process on europa (2026-12-26): `levels_timing` (`shoal/tests/levels.rs`, X43's leg 1 ported), release, one shard on cpu 8, the client on cpus 12 to 14, storage on the Optane, the performance governor; 200 gets a second of cold partitions for 20 s an arm beside each load, four runs ordered A B B A, medians over them with their ranges. Each side is the same get in the same runs, named at no level or at Critical; the ratio is paired by run, its first side the no-level get over itself. The record is `shoal-spike-scan/results/m40/levels-report.md`, the data in `../shoal-benchmarks`."
      metrics:
        - { name: "Critical get p99 over the no-level get's, beside Standard saturation", key: "critical-get-p99-ratio", better: lower, before: 1, after: [0.766, 0.742, 0.797] }
        - { name: "get p99 beside Standard gets at saturation", key: "critical-get-p99-saturated", unit: "µs", better: lower, before: [1045, 1037, 1064], after: [800, 789, 827] }
        - { name: "get p99 beside Standard gets and a Bulk scan", key: "critical-get-p99-both", unit: "µs", better: lower, before: [1300, 1128, 1400], after: [1102, 1007, 1127] }
        - { name: "get p99 alone", key: "critical-get-p99-alone", unit: "µs", better: lower, before: [253, 246, 256], after: [245, 241, 253] }
        - { name: "Standard gets a second beside it", key: "standard-gets-beside-critical", better: higher, before: [1272950, 1259444, 1285860], after: [1253069, 1237119, 1267874] }
  - id: "m40-latency-ring"
    title: "A Critical read's completion on the latency ring"
    status: "done"
    needs: ["m40-shard"]
    docs: ["../latency-levels.md#glommios-rings-and-queues-read-for-this", "../../../features/latency-levels-latency-ring.md"]
    description:
      why: "A Critical read that completes while a Bulk step runs waits for the next preempt timer, since a disk read's completion lands on the main ring."
      what: "glommio's fork sends a marked task queue's file reads to the latency ring, and Critical's queues on a shard and an object executor are marked, so a Critical read's completion preempts at once."
      details: "~~Built only if X43 finds it buys a Critical get 20 µs or more at its p99.~~ X43 found it does (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`): beside Standard gets at saturation on europa the latency ring took a Critical get's p99 from 1,125 µs on the main ring to 806, 318 µs [316, 321] paired by run, and beside saturation and Bulk pages both by 208 [147, 216], disjoint; alone it made no difference. So it is a step, no longer optional. X43's lab branch marks a task queue for the ring in glommio's fork (`spike_queue_latency_ring`, read in `Reactor::ring_for_source`). Built as F181 (2026-12-27). Decided with the user while planning: every file read in a Critical queue, a shard's and an object executor's, goes to the latency ring, while writes and a Critical scan page's reads stay where they are; measured in process on europa as F174 was. As built: glommio's fork (621d079 on ZeroCopyDmaStreamWriter) gives a TaskQueue a latency_reads mark (ExecutorProxy::set_latency_reads, refused for an unknown queue), which a source takes as it is made beside F176's I/O priority (current_source_io, InnerSource::latency_reads), and Reactor::ring_for_source sends a marked source's SourceType::Read to the latency ring whatever its device; level_queues::install marks Critical's queue, so one call covers a shard and an object executor. A measurement hook, faults::keep_critical_reads_on_main_ring, read once at install, gives levels_timing a main side in the same build. Where the plan named levels-report.py for the record, a new latency-ring-report.py reads it, so F174's record stays as it was made. Its page is docs/src/features/latency-levels-latency-ring.md (F181), its record shoal-spike-scan/results/m40/latency-ring-report.md."
    acceptance:
      - unit: { text: "A read from a Critical task queue is submitted on the latency ring, and one from any other queue on the main ring", test: "shoal-core/src/server/level_queues.rs::a_read_in_criticals_queue_is_submitted_on_the_latency_ring", status: met }
      - kind: performance
        text: "A Critical get's p99 beside Standard gets at saturation is at least 20 µs lower on the latency ring than on the main ring's 819 µs"
        metric: "critical-get-p99-saturated"
        at-most: 799
    performance:
      labels: ["Main ring", "Latency ring"]
      note: "In process on europa (2026-12-27): `levels_timing` (`shoal/tests/levels.rs`) at e7b035e6, release, one shard on cpu 8, the client on cpus 12 to 14, storage on the Optane, the performance governor, europa's tmdb node held; 200 gets a second of cold partitions for 20 s an arm beside each load, four runs ordered A B B A, medians over them with their ranges. Both sides are the same get at Critical in the same runs, its read kept on the main ring on one by `faults::keep_critical_reads_on_main_ring`. Paired by run the latency ring took 197 µs [165, 208] off the p99 beside Standard saturation and 243 [212, 254] beside it and a Bulk scan, both disjoint, and 2.94 [-2.18, 4.05] alone, overlapping. The share's sides are each ring's p99 over the same get named at no level in the same runs. The record is `shoal-spike-scan/results/m40/latency-ring-report.md`."
      metrics:
        - { name: "Critical get p99 beside Standard gets at saturation", key: "critical-get-p99-saturated", unit: "µs", better: lower, before: [819, 759, 850], after: [619, 594, 646] }
        - { name: "Critical get p50 beside Standard gets at saturation", key: "critical-get-p50-saturated", unit: "µs", better: lower, before: [609, 537, 622], after: [391, 377, 399] }
        - { name: "Critical get p99 beside Standard gets and a Bulk scan", key: "critical-get-p99-both", unit: "µs", better: lower, before: [1095, 1075, 1115], after: [861, 843, 863] }
        - { name: "Critical get p99 alone", key: "critical-get-p99-alone", unit: "µs", better: lower, before: [250, 247, 253], after: [248, 246, 251] }
        - { name: "Critical get p99 over the no-level get's, beside Standard saturation", key: "critical-get-p99-ratio", better: lower, before: [0.781, 0.778, 0.798], after: [0.602, 0.581, 0.611] }
        - { name: "Standard gets a second beside it", key: "standard-gets-beside-critical", better: higher, before: [1286675, 1252909, 1296380], after: [1265939, 1244109, 1269782] }
  - id: "m40-device"
    title: "A device's gate by level"
    status: "done"
    needs: ["m40-wire", "I449"]
    docs: ["../latency-levels.md#a-device", "../../../features/latency-levels-at-a-device.md"]
    description:
      why: "A device's scans are held to their ceiling and their share of its time whether anything else uses the device or not, and its foreground is judged by reads alone, never by a WAL's syncs."
      what: "Every I/O on a device is counted at its level, every WAL sync, intent log write and merge at Standard; Critical and Standard are never held, and on a solid state device Bulk reads up to its depth unpaced while nothing higher was in flight within its hold, 5 ms unless `levels.bulk.hold` sets it, and is held to its floor otherwise; a rotational device keeps today's pace at best effort; a root's `media` overrides the kernel's probe; the device's keys and the link's share are under `levels.bulk`, the old `scans.*` pace keys refused by name."
      details: "X43 (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`): a 0.5 ms hold kept W7's budget on europa's Optane beside every stream it ran; a 970 EVO needed 5 ms or more, at any depth; no hold and depth kept the budget on hyperion's or europa's disk, so a disk keeps today's pace by the spike's clause. A gate that counts every WAL sync as Standard was shut through a whole scan of Big by 200 inserts a second across three members. Q63 (2026-12-25, `docs/src/future-work/scans/contract.md`) kept every sync counted, a WAL on a device of its own counting its syncs there; set one hold of 5 ms for every solid state device, a learned one being O252; kept a disk's Bulk at best effort, O251 optional; and moved the pace's keys to levels.bulk (hold, device_time, depth, link_share, disk.ceiling and disk.trickle), the old scans.* pace keys refused by name at a node's start. O250 (a learned cost counting flushes) bears on the floor beside a WAL. Built as F175 (2026-12-26). Decided with the user while planning: a filesystem root's `media` (rotational or solid_state) overrides the kernel's probe, two roots on one device naming different media refused; and scans.link_share moved to levels.bulk.link_share in this step, so every old key is refused at once, still pacing every scan's answers until m40-link. As built: the gate is judged on Bulk's take, never with a clock read on the foreground's path; a shut gate holds Bulk to F128's share alone, O208's 256 MiB solid state ceiling gone; a Standard or Critical scan read takes no place and teaches no cost; a retired key is refused whatever it holds, null included. Left: a merge counted as one job, not write by write; the object store's I/O uncounted until m40-objects; no SQE's ioprio until m40-ioprio. No lab A/B was run for this step; M40's exit measures it."
    acceptance:
      - unit: { text: "Every I/O on a device is counted at its level, a WAL's syncs among them", test: "shoal-core/src/server/scans.rs::tests::every_io_on_a_device_is_counted_at_its_level", status: met }
      - integration: { text: "A Bulk scan alone on an idle solid state device is paced by nothing, and beside Standard reads is held to its floor", test: "shoal/tests/scan_admission.rs::a_bulk_scan_alone_on_a_solid_state_device_is_paced_by_nothing_and_held_beside_standard_reads", status: met }
      - integration: { text: "A Bulk scan on a rotational device is paced as today, whatever else uses it", test: "shoal/tests/scan_admission.rs::a_scan_reads_only_in_idle_time_or_its_trickle", status: met }
      - integration: { text: "A node whose configuration sets a `scans.*` pace key refuses to start, naming the `levels.bulk` key that replaced it", test: "shoal/tests/scan_admission.rs::an_old_scans_pace_key_is_refused_by_name", status: met }

  - id: "m40-ioprio"
    title: "Each SQE's I/O priority by level"
    status: "done"
    needs: ["m40-device"]
    docs: ["../latency-levels.md#a-device", "../../../features/latency-levels-io-priority.md"]
    description:
      why: "A device whose scheduler orders by priority, as the lab's disks' `mq-deadline` does, sees every request at one, since nothing sets an SQE's `ioprio`."
      what: "glommio's fork sets each read's and write's SQE `ioprio` from its task queue's level, each a level of best effort: ~~real time~~ its highest for Critical, its default for Standard and ~~idle~~ its lowest for Bulk, never real time and idle on no device by default; a scan's page and walks, which run in the scan queue whatever their level, carry their page's."
      details: "X43 (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`): the real-time class is refused a process without CAP_SYS_ADMIN or CAP_SYS_NICE, which the lab's nodes lack. Bulk at idle cut a disk's Standard p99 beside an unpaced scan to 0.03 to 0.50 of best effort's without keeping W7's budget, and mq-deadline serves idle only while no best-effort request waits or after prio_aging_expire (10 s). On an NVMe switched to mq-deadline idle only took Bulk's rate. Q63 (2026-12-25, `docs/src/future-work/scans/contract.md`) kept every level best effort: real time would put a Critical read ahead of System's WAL syncs, and idle cannot carry Bulk's floor, so O251 stays optional. mq-deadline orders by class, so on the lab the levels order nothing; a scheduler that reads a level within its class does, which is why the step stays. Built as F176 (2026-12-26), glommio's fork at d1085c4. Decided with the user while planning: a scan's page and its walks, which run in the scan queue whatever their level (F174), carry their page's level, through a scoped priority in glommio's fork (`io::with_io_priority`, shoal's `level_queues::at_level`), never a task spawned inside it; and the step is a feature of its own. As built: a task queue's priority is set once at the shard's start and taken by a source as it is made; only a read's and a write's SQE carry it, since the field holds flags on a socket's ops and older kernels refuse it on a sync, so a WAL's syncs carry none; Standard's queues carry none of their own. No lab A/B was run: the lab's schedulers order nothing by level."
    acceptance:
      - unit: { text: "A read from each level's task queue carries its level's `ioprio` in its SQE", test: "shoal-core/src/server/level_queues.rs::tests::a_read_in_each_levels_queue_carries_its_levels_io_priority", status: met }
  - id: "m40-link"
    title: "A link's levels, Bulk at F147's share"
    status: "done"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#a-link", "../../../features/latency-levels-at-a-link.md"]
    description:
      why: "A scan's answers leave a node at a quarter of its link whether anything else is on the link or not, and no connection says what level its answers are."
      what: "Only a Bulk scan's answers are paced on their link, to F147's share, at `TC_PRIO_BULK`; a Standard or Critical scan's are never paced; `networking.link_speed` caps each link's speed as read; a client keeps Bulk pages' scan connections apart."
      details: "~~A Bulk connection paced to its floor's share only while a higher level has sent on its link within the hold, unpaced otherwise.~~ X43 (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`) found a link's gate left a Standard connection's p99 at 3.7 to 3.8 times the share's where two members answered one gigabit client, the member filling the port answering no Standard request, so by the spike's clause the link keeps F147's share. fq's bands held worse than the share with one member and two. Q63 (2026-12-25) names Bulk's share levels.bulk.link_share, once scans.link_share, the old key refused by name; where link_speed goes is this step's to choose. m40-device (F175, 2026-12-26) moved the key already, with the other pace keys, so every old key is refused at once (decided with the user): levels.bulk.link_share is read by Links::read and still paces every scan's answers whatever their level, a Standard ordered page's among them, until this step paces Bulk's alone. scans.link_speed stays under scans for this step to place. Built as F177 (2026-12-26). Decided with the user while planning: scans.link_speed moves to networking.link_speed, the old key refused by name; a named speed caps what an interface reports, the lesser of the two, since under F147 a speed named too high paced Bulk at a share of a speed no link had (the speed was read from each interface already); only Bulk's SO_PRIORITY is lowered, to TC_PRIO_BULK (2), Standard and Critical keeping the kernel's 0, so none is raised above the peer lanes and no capability is needed; and the client keeps its scan pages apart by level, since a pace is a socket's. As built: a scan's reply carries its page's level (`ReplyKind::Scan { latency }`, from `ScanPage::latency_level`, which both ends read); the write relay paces on a Bulk scan's stream alone, every scan's still watched (items 380, 397); ConnPace reads a socket's priority once and puts it back when it lets the socket go; the client's `ScanPools` opens each level's connections up to scan_connections when first needed. The lab's fq_codel reads no priority, so the share does the work there. No lab A/B was run: two system calls a Bulk stream and none on a Standard path; M40's exit measures it."
    acceptance:
      - integration: { text: "A Bulk scan's answers are paced to F147's share of the link, and a Standard connection's beside them are not paced", test: "shoal/tests/scan_link_pace.rs::a_standard_scan_beside_a_bulk_one_is_not_paced", status: met }
  - id: "m40-admission"
    title: "A shard's scan places and its scan budget by level"
    status: "done"
    needs: ["m40-wire", "I446"]
    docs: ["../latency-levels.md#places-and-memory", "../../../features/latency-levels-places-and-budget.md"]
    description:
      why: "A shard's scan places and its budget are one pool, so a Standard scan waits behind Bulk pages for a place."
      what: "Each latency level keeps scans.pages_in_flight scan places on a shard, with its own place queue, share and drain, so a Standard page never waits behind Bulk pages; the scan budget serves draws by level, then by arrival, a lower level's head passed over for 10 ms served next."
      details: "Built as F178 (2026-12-26). Decided with the user while planning: each level keeps places of its own (Critical, Standard and Bulk each scans.pages_in_flight, each with its own queue, FairShare and drain), so a shard reads up to three times the pages while every level is busy; and the budget serves draws by level, then by arrival, a lower level's head passed over by higher draws for F174's FORCED_EVERY (10 ms) served next, so Bulk never starves. As built: LevelPlaces in shard/walk.rs, a page taking and giving back its place at its own level (ScanAsk::latency, Scanned::latency), place_next filling each level's places from its own queue, Critical first, a shed naming its level; LeveledTurns in turns.rs, one waiter served next, displaced by a higher level's unless forced, try_draw refused while a draw at its level or above, or a forced one, waits, still one atomic load; every scan-budget draw passing its page's or walk's level (RowsBody::level for rows, listings and ordered pages); the object store's budget has no turns. A node's figures still sum the levels; places per level as a setting, and figures by level, are in todos. No lab A/B was run: a get's path is unchanged and a page adds an index; M40's exit measures it. Its page is docs/src/features/latency-levels-places-and-budget.md (F178)."
    acceptance:
      - integration: { text: "A Standard scan's page takes a place ahead of every Bulk page waiting for one", test: "shoal/tests/scans.rs::a_standard_scans_page_takes_a_place_ahead_of_every_bulk_page_waiting_for_one", status: met }
  - id: "m40-objects"
    title: "The object store's executors by level"
    status: "done"
    needs: ["m40-shard", "m40-device"]
    docs: ["../latency-levels.md#the-object-store", "../../../features/latency-levels-in-the-object-store.md"]
    description:
      why: "An object executor's three queues and its background gates order foreground, recovery and scrubs by their kind alone."
      what: "An object operation runs at its request's level, a Critical one in a queue above the rest; every object I/O is counted on its device's pace; a rebuild's, move's, scrub's or client's Bulk piece is unpaced while its slice and device are idle, and otherwise takes its floor of F128's share, a scrub after recovery."
      details: "Built as F179 (2026-12-26). Decided with the user while planning: a Bulk piece's floor is a share of device time, one piece a slice at a time while the gate is shut, each taking its device's last floor piece's measured time from F128's share (levels.bulk.device_time) and settled by what it took, unpaced under F88's ceiling while open; every object I/O is counted at its level on its device's pace, which the object store's Bulk consults, a pace made for object devices even with scans off and a slot an object executor after the shards'; a scrub shares the floor but waits out every rebuild or move piece in flight or waiting on its slice. As built: ObjectCritical at 2,000 shares and 50 us at Critical's ioprio, the background queue at Bulk's; the store's handle carries the level (ObjectStore::at); the lane's head names it in its first reserved byte, Standard as none, no wire version; an overrun is owed as debt down to one second's share, where the plan said up to what the share holds; a client's Bulk whole-chunk pieces are not gated, to keep a stream in order; ServerMsg::Internal carries the operation's level, and a background driver's bundles stay Standard. The criterion's second half is device_store.rs::a_rebuild_finishes_under_standard_load_at_saturation. Found: item 509 (I509), LatencyLevel::from_byte reads a byte past the three levels by its low two bits. Left in todos: the object lane's queues by level. Workspace run (2026-12-26, europa's tmdb node running): 4,025 of 4,027 passed, item 497's and item 506's rows failing as before. No lab A/B was run: M40's exit measures it. Its page is docs/src/features/latency-levels-in-the-object-store.md (F179)."
    acceptance:
      - integration: { text: "A get at Critical is answered ahead of Standard gets on a busy object executor, and a rebuild finishes under Standard load at saturation", test: "shoal/tests/device_store.rs::a_critical_get_is_answered_ahead_of_standard_gets_on_a_busy_object_executor", status: met }
  - id: "m40-bench"
    title: "The bench's levels and a node's figures by level"
    status: "done"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#the-client", "../../../features/bench-latency-levels.md"]
    description:
      why: "No bench arm can name a level, and no node counts what each level waited for, so nothing could show the levels working."
      what: "The bench's `--levels` for its arms, `--event-level` for its scan event and `--paced-level` for its paced stream, and each node's requests, waits and gate holds by level in its figures and a capture."
      details: "Built as F180 (2026-12-26). Decided with the user while planning: arms, the scan event and the paced stream each take a level (--levels multiplies the arms as --bundles does, --event-level and --paced-level apart); the full set of figures; no lab A/B, M40's exit measures it; the capture only, a stats-view panel filed in todos. As built: NodeStats::levels (LevelsFigures, a LevelFigures a level): answers and p50_us/p99_us from the meter's bundle clocks (QueryCounters::level_answers, level_latency; whole microseconds, since ShardReplication is Eq), the inbox's held and forced takes (only what waited: a lone message bypasses the inbox), a client's scan pages answered, queued, waited and shed (Walks::by_level), the scan budget's forced draws (LeveledTurns::forced_at), and the devices' I/Os and Bulk gate takes (TablePace::counted, gate_takes), a shard's own summed and the node's taken once by max. An arm at a level is named `at-<level>` before its event and carries it (ArmPlan::level, ArmResult::level); an arm at none keeps its id and a spec at none its digest. A table arm's bundles go at its level (ArmSettings::latency), a scan arm's through ScanDriver::at_level, the scan event through a driver of its own at event_level, an object arm's through the endpoint's provided *_leveled methods, which an S3 endpoint refuses; a capture keeps each member's figures (ServerSample::levels). Refused: a level through the admin walk, --event-level with no scan event, a level twice, --paced-level without --paced, --levels for bench s3. Where the plan named a separate turns test, the assertion went into a_lower_head_passed_over_past_its_bound_is_served_next. Left in todos: levels in the stats view, the bench wizard's levels, a device's figures by level with scans off. Workspace run (2026-12-26, europa's tmdb node running): 4,036 of 4,038 passed, item 506's row failing as before and an_encode_step_ends_once_its_rows_have_held_the_loop under the load, passing alone five times in five (a single failure on flaky-tests). The criterion's test was not run against the tree before it, which it cannot compile against. Its page is docs/src/features/bench-latency-levels.md (F180)."
    acceptance:
      - integration: { text: "A capture's arm at each level records its requests and its waits under its level", test: "examples/bench_dataset/tests/stats.rs::a_captures_arm_at_each_level_records_its_requests_and_waits_under_its_level", status: met }
  - id: "m40-review"
    title: "M40's review and sweep"
    status: done
    needs: ["m40-shard", "m40-latency-ring", "m40-device", "m40-ioprio", "m40-link", "m40-admission", "m40-objects", "m40-bench"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names", "review40.md"]
    description:
      why: "Nothing has read M40's whole change as one, for defects or for what a client could reach by naming a level."
      what: "M40's whole change read by seven fresh reviewers, a security review among them: items 511 to 536 but 525, and 546, each reproduced and fixed; items 525, 537 to 545 and 547 and Q64 filed; and the docs swept, F119's, F128's and F147's pages first."
      details: "Done 2026-12-27. The security review found no way to Critical without `critical`, and no panic, hang or loss of membership a client can cause. Decided with the user: the High, every Medium and the small Lows fixed, the rest filed; Standard on a kind whose default is Bulk filed as item 537 with Q64 drawn in Found on the way, Q63 standing meanwhile; europa's tmdb node held for the workspace run. The fixes are drawn in review40, each with the test that failed before it; I547 was found by the fix for 515 and reproduced by a levels row left ignored. The workspace run (4,070 tests, 3 failed) found the first fix of 511 broke F75's forward row, a cancel handled before its bundle following no forward; the second sends the peer cancel behind a covered forward, and the row passed alone after. The other two failures were items 501 and 506, already filed; the hold added a third Expiry plan on tmdb, item 510's."
    acceptance:
      - feature: { text: "Every finding of the reviews is fixed with a test that failed on the tree before it, or filed with an item number", test: "docs/src/appendix/resolved-issues.md", status: met }
      - feature: { text: "F119's, F128's and F147's pages say what M40 made of them, each old claim struck beside the new", test: "docs/src/features/scan-pacing.md", status: met }
      - integration: { text: "The workspace run passes but for rows filed as flaky or as known issues", test: "docs/src/appendix/test-coverage.md", status: met }
  - id: "m40-exit"
    title: "M40's exit on the lab"
    status: "done"
    needs: ["m40-review"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names", "../latency-levels.md#acceptance-tests", "../m40-exit.md"]
    description:
      why: "M40 is not delivered until the levels are shown to keep W7's budget beside a Bulk scan and to let one read at the device's and the link's rate where nothing competes."
      what: "W43's four lab rows judged on the build, predictions first: the cell kept W7's budget beside a whole scan at Bulk, a scan alone read at least 0.83 of its unpaced rate, a Critical get missed its budget, a rebuild and a scrub finished at saturation."
      details: "Run 2026-12-27 on the exit's build (2384ebc4, the product at 4a52dd19); the record is docs/src/future-work/scans/m40-exit.md, its predictions shoal-spike-scan/results/m40/exit-predictions.md, its data ../shoal-benchmarks/shoal-spike-scan/results/m40-exit. Decided with the user while planning: run every row now and record a miss; row 3 in process on europa (levels_timing, 4 runs); rows 1 and 2 on M23's side cluster as three sides after the quick pass (A every Bulk limit lifted, B the defaults, C the device's pace lifted with the link's quarter kept), twelve side-rounds, row 2 judged against both; row 4 on the exit's build alone. Rows 1, 2 and 4 met, row 3 unmet (631 µs against a budget of 350 on 250 alone). Found on the way: item 548 (a scrub of a pool with nothing placed is never served, so row 4 ran with the tmdb schema's bulk left out, m23-lab.sh DRIVERS_NO_BULK=1), item 549 (a failed device halves the gets beside its moves at 2 in flight, cause not isolated), O254 (alone a Critical get is 1.18 of the control) and O255 (a shut gate holds a whole scan beside the cell to a seventh of its rate for no measured gain). Predictions 3, 14, 15, 16 and 17 missed. Put to the user before M40 is delivered: O253 for row 3, the link's quarter on a scan alone, O255, items 548 and 549. Answered 2026-12-27 (m40-exit.md's decisions): row 3 recorded unmet, O253 and O254 optional; the quarter kept and X46 filed; O255 and item 548 after delivery; item 549's cause isolated first (i549-cause)."
    acceptance:
      - kind: performance
        text: "The reference cell within W7's budget beside a whole scan at Bulk, on every lab host (cell-read-p99-ratio, at most 1.10 at the defaults)"
        metric: "cell-read-p99-ratio"
        at-most: 1.1
        test: "docs/src/future-work/scans/m40-exit.md"
      - kind: performance
        text: "A whole scan alone at Bulk reads at least three quarters of its rate with no pace (big-alone-partitions-s, three quarters of side A's 1,159,000 with every Bulk limit lifted)"
        metric: "big-alone-partitions-s"
        at-least: 869250
        test: "docs/src/future-work/scans/m40-exit.md"
      - kind: performance
        text: "A Critical get's p99 beside Standard gets at saturation within its p99 alone (critical-get-p99-saturated, at most 350 µs on 250 alone)"
        metric: "critical-get-p99-saturated"
        at-most: 350
        test: "docs/src/future-work/scans/m40-exit.md"
      - perf: { text: "A rebuild and a scrub finish under Standard load at saturation", test: "docs/src/future-work/scans/m40-exit.md", status: met }
    performance:
      labels: ["The reference", "M40's exit"]
      note: "Rows 1 and 2: m23-lab.sh BIGCELL_ONLY on M23's side cluster (europa, titan, hyperion; tmdb held, performance), twelve side-rounds A C B B C A A C B B C A, 2026-12-27 07:51 to 12:36, PACED_RATE=0; each figure [median, lo, hi] over a side's four rounds. C, the device's pace lifted and the link's quarter kept: Big alone 963,100 [954,000, 970,100], the cell's read p99 1.02 [0.987, 1.05] of before, the whole scan beside it 3.5 s [3.4, 3.6]. Row 3: levels_timing in process on europa at 4a52dd19, one shard on cpu 8, four runs, 200 gets a second for 20 s an arm. Row 4: the drivers on the tmdb schema's side cluster with bulk left out, get100 of 1 MiB objects at 2 and 16 in flight, two rounds, 12:37 to 13:24. The record is docs/src/future-work/scans/m40-exit.md."
      metrics:
        - { name: "Big alone, partitions a second (reference side A, every Bulk limit lifted; exit side B, the defaults)", key: "big-alone-partitions-s", better: higher, before: [1159000, 1156000, 1164000], after: [960700, 958300, 966600] }
        - { name: "The cell's read p99 during a whole scan of Big over its p99 before it (A; B)", key: "cell-read-p99-ratio", better: lower, before: [1.37, 1.34, 1.46], after: [1.02, 1, 1.07] }
        - { name: "The cell's read p99 during a whole scan of Big, ms (A; B)", key: "cell-read-p99-ms", unit: "ms", better: lower, before: [4.04, 3.98, 4.29], after: [3.07, 3.02, 3.19] }
        - { name: "The cell's insert p99 during a whole scan of Big over its p99 before it (A; B)", key: "cell-insert-p99-ratio", better: lower, before: [1.25, 1.15, 1.36], after: [1.06, 1.05, 1.07] }
        - { name: "A whole scan of Big beside the cell, s (A; B)", key: "big-beside-cell-s", unit: "s", better: lower, before: [2.9, 2.9, 3.1], after: [24.8, 24.3, 25.2] }
        - { name: "Keyword alone, partitions a second (A; B)", key: "keyword-alone-partitions-s", better: higher, before: [1939000, 1929000, 1971000], after: [1854000, 1807000, 1862000] }
        - { name: "A get's p99 beside Standard gets at saturation, µs (reference the same get at no level; exit at Critical)", key: "critical-get-p99-saturated", unit: "µs", better: lower, before: [1044, 1016, 1075], after: [631, 631, 642] }
        - { name: "A get's p99 alone, µs (the same get at no level; at Critical)", key: "critical-get-p99-alone", unit: "µs", better: lower, before: [213, 209, 228], after: [250, 246, 278] }
        - { name: "A failed device's moves settled after, s (reference at 2 in flight; exit at 16, saturation)", key: "failure-settled-s", unit: "s", better: lower, before: [75.6, 75.1, 76.1], after: [126, 122, 129] }
        - { name: "A deep scrub of fast ended after, s (at 2 in flight; at 16)", key: "deep-scrub-s", unit: "s", better: lower, before: [68.1, 68.1, 68.1], after: [85.1, 80.1, 90.1] }
        - { name: "The gets' p99 at 2 in flight, ms (reference before a device fails; exit during its moves)", key: "failure-get-p99-ms", unit: "ms", better: lower, before: [21.3, 21.2, 21.3], after: [86.9, 76.5, 97.3] }
  - id: "i549-cause"
    title: "Item 549's cause: an open gate or the failed device's own gets"
    status: "done"
    needs: ["m40-exit"]
    docs: ["../m40-exit.md#item-549s-cause-isolated", "../../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times"]
    description:
      why: "At M40's exit a failed device's rebuild halved light gets' rate and quadrupled their p99, and whether M40's open gate or the failed device's own gets did it is unknown."
      what: "The drivers' failure arm named the cause: the rebuild's own I/O at its unpaced rate. With every gate shut, or the rebuild held to 16 MiB a second, the gets kept most of their rate, disjoint from the defaults."
      details: "Decided with the user on 2026-12-27, as M40's exit record asked: item 549's cause is isolated before M40 is delivered, its fix after. Run 2026-12-27 21:48 to 23:30 on the exit's build (target/lab/m40-exit/wt-m23, the product at 4a52dd19): get100 of 1 MiB objects at 2 in flight, device_fail alone, four rounds, through m23-lab.sh's DRIVERS_LEVELS and DRIVERS_DEVICES; the record is m40-exit.md's \"Item 549's cause, isolated\", the report shoal-spike-scan/results/m40/i549-drivers.md, the data ../shoal-benchmarks/shoal-spike-scan/results/m40-i549. The quick passes found the planned hold side (hold 50ms) leaving titan's gate open for 0.977 of its takes and depth 4 moving nothing, so the counted sides were base (the defaults), shut (hold 1s, every gate shut) and ceiling (recovery_ceiling 16MiB, titan's gate open), the predictions' addendum written first. A failed device's copies move by host to its host's other pool volume, whose gate is its own volume's (a filesystem's major:minor) though it shares titan's one 970 EVO, so it stayed open (0.986) and its writes went unpaced. Left beside a slowed rebuild: 0.80 to 0.83 of the rate and 1.5 times the p99, past W7's budget; a floor alone left the moves unfinished at 400 s."
    acceptance:
      - feature: { text: "The isolation's predictions and its decision rule are committed before its counted rounds", test: "shoal-spike-scan/results/m40/i549-predictions.md", status: met }
      - perf: { text: "The failure arm at 2 in flight on the hold side and on the depth side against the defaults names item 549's cause, its rounds disjoint or not, each side's gate shut share showing it ran as meant", test: "shoal-spike-scan/results/m40/i549-drivers.md", status: met }
    performance:
      labels: ["The defaults (base)", "Every gate shut (shut)"]
      note: "m23-lab.sh DRIVERS_ONLY on the tmdb schema's side cluster (europa, titan, hyperion; tmdb held), 2026-12-27 21:48 to 23:30, four rounds a side, each figure [median, lo, hi] paired within its run. The third side, ceiling (recovery_ceiling 16MiB on every solid state pool device, titan's gate open): 0.803 [0.790, 0.821] and 1.57 [1.45, 1.64], its moves settled in 302 s [298, 309] against 91.1 at the defaults; shut's were unfinished at 400 s."
      metrics:
        - { name: "The gets' rate during a failed device's moves over before, at 2 in flight", key: "failure-gets-ratio", better: higher, before: [0.573, 0.515, 0.594], after: [0.832, 0.821, 0.867] }
        - { name: "The gets' p99 during a failed device's moves over before, at 2 in flight", key: "failure-get-p99-ratio", better: lower, before: [2.79, 2.59, 3.01], after: [1.5, 1.33, 1.54] }
---
# M40's steps and its exit

M40's steps as planned on 2026-11-22, ~~before Q63 is settled, so they are a sketch Q63 may move~~ moved since by X43
and by Q63's answers ([the record](../contract.md#q63-the-latency-levels-a-request-names-2026-12-25), 2026-12-25): the level on the wire
first, since every other step reads it; then each resource's ordering of the levels, a shard's cpu, a device, a link, a
shard's places and the object store's executors; the bench and the figures; a review; and the exit on the lab. Only
these arrows are needs: every step reads the wire's level; a device's gate needs item 449's cost learned right and a
shard's places item 446's turn; the object store needs a shard's levels and a device's gate. The latency ring ~~is
optional, built only if X43 finds it buys a Critical read enough~~ is a step since X43 found it took 318 µs off a
Critical get's p99 beside Standard saturation ([its record](../latency-levels-priced.md)).
