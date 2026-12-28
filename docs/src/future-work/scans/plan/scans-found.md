---
id: "scans-found"
title: "Found on the way, any time"
group: "scans-plan"
docs: ["../whats-left-todo.md#the-work-beside-the-gates"]
nodes:
  - id: "I338"
    title: "Item 338: a node below its resident floor evicts each check"
    status: done
    docs: ["../../../appendix/resolved/resident-floor-reserve.md"]
    description:
      why: "A node whose floor, what eviction cannot free, sat past its `node_memory` had every shard evict two fifths of its rows at every check, and its reads went to disk for them."
      what: "A check past the floor is counted and warned of, each shard keeps a reserve of rows, and a node whose floor leaves its rows nothing is refused at ready."
  - id: "I340"
    title: "Item 340: an archive the map forgot is never deleted"
    status: done
    docs: ["../../../appendix/resolved/orphan-archives-swept.md"]
    description:
      why: "An archive file no map named, left by a crash between a pass's settle and its unlink, held its device for good, since nothing ever read the directory."
      what: "A node's start sweeps every persistent table's archive directory before any shard opens a table, and removes a file only once no map on disk names it."
  - id: "I349"
    title: "Item 349: a driver's shed page logged at ERROR"
    status: done
    docs: ["../../../appendix/resolved/shed-pages-logged-quietly.md"]
    description:
      why: "A walk page its shard shed, the admission working, was logged at ERROR by `walk_page`'s `err(Debug)`: about a thousand lines a device event, burying everything else."
      what: "A shed asked again is logged at DEBUG, and a walk says once at WARN what it gave back after its tries; every shed is still counted in the walk figures."
  - id: "I352"
    title: "Item 352: every core probed after each applied batch"
    status: done
    docs: ["../../../appendix/resolved/core-probes-off-the-loop.md"]
    description:
      why: "After nearly every applied batch, a shard's loop stopped to ask each of its groups' cores in turn whether it still ran, dozens of round trips a batch with no message taken."
      what: "A shard probes its groups' cores at most once a second, on a task of its own that asks them all at once and posts the dead back to the loop."
  - id: "I355"
    title: "Item 355: a scan's tablet shed for a minute, given up"
    status: done
    docs: ["../../../appendix/resolved/scan-pages-served-in-turn.md"]
    description:
      why: "A scan's tablet beside the cell was given up after a minute: its pages starved at their device eleven seconds at a time, a page asking a burst behind pages taking less."
      what: "A device serves its scans' waiting takes and reads in the order they came, the head alone asking, and a page its waiter gave up takes and reads nothing more."
  - id: "I357"
    title: "Item 357: a preload's inserts shed past every retry"
    status: done
    docs: ["../../../appendix/resolved/preload-sheds-waited-out.md"]
    description:
      why: "A bench's preload sent a shed insert again only eight times, though a shed write is always safe to send again, and failed; no node said what had shed it."
      what: "A preload sends a shed query again for a minute from its first send, and every node counts the writes it sheds by cause and warns of each cause's first."
  - id: "I358"
    title: "Item 358: no control leader for 15 s under load"
    status: done
    docs: ["../../../appendix/resolved/control-answers-waited-for.md"]
    description:
      why: "The control group dropped every append answer later than openraft's 50 ms budget, so under load its leader committed nothing and a cluster's first initialization found no leader for 15 s."
      what: "A control append or heartbeat waits at least a second for its answer, votes keeping openraft's budget, so a loaded follower's late answers still move the commit on."
  - id: "I359"
    title: "Item 359: the cell's own climb, not the scan's"
    status: done
    docs: ["../../../appendix/resolved/the-cells-own-climb.md"]
    description:
      why: "A whole scan of `Big` seemed to lift the cell's read p99 past W7's tenth in seven rounds of eight, and the control rounds made the rise look like the scan's."
      what: "The rise is the cell's own: its read tail is a disk read's and climbs there with or without a scan, so M23's read clause is judged against the arm's twin, and holds."
  - id: "I360"
    title: "Item 360: M23's exit row names no function"
    status: done
    docs: ["../../../appendix/resolved/lab-exit-rows.md"]
    description:
      why: "W7's first acceptance row, a lab run gated on M23, named a test no function is, so once M23 was delivered the workspace's acceptance check failed every time."
      what: "A row marked as a lab exit is held to the page recording its run, which must exist once its milestone is delivered; every other row is still held to a function."
  - id: "I361"
    title: "Item 361: a missing archive fails every archive pass"
    status: done
    docs: ["../../../appendix/resolved/lost-archive-skipped.md"]
    description:
      why: "With an archive's file gone and its map still counting records in it, every archive pass on its shard failed at its open, and no other archive's dead bytes were given back."
      what: "A pass skips an archive whose file is missing, keeping its entries so a read still names it missing, counts and warns of it once, and copies and deletes the rest."
  - id: "I363"
    title: "Item 363: a copy that lost an archive is not repaired"
    status: done
    docs: ["../../../appendix/resolved/lost-archive-repaired.md"]
    description:
      why: "A cluster copy whose archive file is gone answers its records `ArchiveMissing` and quarantines nothing, so nothing repairs it from the peers that hold them."
      what: "A read, a pass, a merge or a cut that meets `ArchiveMissing` on a cluster copy quarantines it as unreadable, and a scrub's digest counts the lost records, resident ones too, so its group's leader repairs it from a peer."
    acceptance:
      - unit: { text: "A scrub's canonical cut of a copy that lost an archive is taken rather than failing whole, and its digest counts every record the lost archive held as a failure, a resident partition's too, so the copy reports `Invalid`", test: "shoal-core/src/server/tables/storage/fs/tests.rs::a_cut_of_a_lost_archive_counts_its_records_as_failures", status: met }
      - integration: { text: "A follower whose archive file is gone is quarantined `Unreadable` by the first read of a lost record, which it refuses `Quarantined` rather than `ArchiveMissing`, and is repaired from its peers by an install with no operator; it then answers the record and its digest agrees", test: "shoal/tests/cluster_fixture.rs::a_follower_that_lost_an_archive_is_repaired_from_its_peers", status: met }
      - integration: { text: "A leader whose archive file is gone, every partition still resident, is quarantined `Unreadable` by an archive pass alone, hands its lead on and is installed onto; started again with nothing resident it reads every row from its archives and its digest agrees", test: "shoal/tests/cluster_fixture.rs::a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired", status: met }
  - id: "I365"
    title: "Item 365: a projection still needs its partition key"
    status: done
    docs: ["../../../appendix/resolved/projection-without-its-partition-key.md"]
    description:
      why: "A projection that names no partition key field does not compile, while F2's page and the derive reference say it does since F27; the derive or the pages are wrong."
      what: "The derive drops its panic and `ShoalProjection` its `PartitionKeySupport` bound, so a projection of a title alone compiles and answers a get; one that marks its key keeps the assertion holding it to its row's."
    acceptance:
      - integration: { text: "A projection that marks no partition key compiles and answers an unsorted get spread over shards with its rows in the order the get named their partitions, and under a limit keeps the first", test: "shoal/tests/persistent_unsorted_table.rs::a_projection_without_its_partition_key_answers_a_get", status: met }
      - integration: { text: "A projection that marks no partition key reads an unsorted partition still in its archive", test: "shoal/tests/persistent_unsorted_table.rs::a_projection_without_its_partition_key_reads_an_archived_partition", status: met }
      - integration: { text: "A projection that marks no partition key answers a sorted get over many partitions partition by partition in the order named and each in its sort order, under a limit too, and out of an archive", test: "shoal/tests/persistent_sorted_table.rs::a_projection_without_its_partition_key_keeps_its_partitions_order", status: met }
      - integration: { text: "SHQL binds a projection that marks no partition key and answers it under a limit", test: "shoal/tests/persistent_sorted_table.rs::shql_binds_a_projection_without_its_partition_key", status: met }
  - id: "I366"
    title: "Item 366: three wire comments wrong, a head unpinned"
    status: done
    docs: ["../../../appendix/resolved/wire-comments-and-answer-head.md"]
    description:
      why: "Three comments in the wire's code say what it does not, a golden test's paragraph sits above another test, and no test pins an object answer's head at 80 bytes."
      what: "The comments say what the code does, the golden test has its paragraph back, and both object heads, the operation's 56 bytes and the answer's 80, are pinned by a byte at each field's offset."
    acceptance:
      - unit: { text: "An object operation's 56-byte head and an object answer's 80-byte head have every field at its offset, read from the bytes, so a field added, moved or widened fails a test", test: "shoal-proto/src/shared/protocol/object.rs::tests::the_object_frames_heads_are_pinned_by_their_bytes", status: met }
      - feature: { text: "The client's object module says a read's checksum is checked over the whole range once it is in, as `judge` does", test: "shoal-client/src/client/objects.rs::tests::a_read_whose_bytes_do_not_match_its_checksum_is_refused", status: met }
      - feature: { text: "`PROTOCOL_VERSION`'s history says a fingerprint folded it in only until F48, and `CLIENT_WIRE_VERSION` since", status: met }
      - unit: { text: "`generated_rows_archive_to_frozen_bytes` carries its own paragraph, and `a_label_is_ahead_at_another_tag_or_a_later_sequence` only its own", test: "shoal-proto/src/shared/objects.rs::tests::generated_rows_archive_to_frozen_bytes", status: met }
  - id: "I367"
    title: "Item 367: the partitions micro bench does not compile"
    status: done
    docs: ["../../../appendix/resolved/partitions-bench-build.md"]
    description:
      why: "The partitions micro bench stopped compiling when `RkyvSupport::serialize` began returning a `Result`, a loaded partition was boxed and F133 held a cold one as its pieces, and nothing that runs builds it."
      what: "The micro layer's partition benches compile and run again, a cold partition held as a load holds it, and CLAUDE.md lists their feature-gated check beside the other builds nothing else makes."
    acceptance:
      - feature: { text: "`cargo check -p shoal --benches --features bench` builds every bench, with no error and no warning from `partitions.rs`", test: "shoal/benches/partitions.rs", status: met }
      - feature: { text: "Every arm of the partitions bench runs once under criterion's test mode (`-- --test`), and `-- --list` names the same ids the last capture holds", test: "shoal/benches/partitions.rs", status: met }
      - feature: { text: "CLAUDE.md lists `cargo check -p shoal --benches --features bench` beside the other feature-gated builds nothing else makes", status: met }
  - id: "I368"
    title: "Item 368: a B-tree's count unchecked by bytecheck"
    status: done
    docs: ["../../../appendix/resolved/archived-map-counts.md"]
    description:
      why: "rkyv's check of an archived B-tree never compares its stored count with its entries, so a client's crafted insert with a map field could panic a shard built with overflow checks."
      what: "The workspace requires rkyv 0.8.18, whose own check holds every archived B-tree's count to its entries, so every validation refuses a mismatch and the scan reader's own count pass is gone."
    acceptance:
      - unit: { text: "`RkyvSupport::access` refuses an archived B-tree whose stored count is below or above the entries its nodes hold", test: "shoal-proto/src/shared/traits.rs::tests::an_archived_b_tree_whose_count_is_not_its_entries_is_refused", status: met }
      - integration: { text: "A client's insert of a row whose `BTreeMap` field's count was changed is refused by `Queries::access`, the server's validation of a bundle", test: "shoal/tests/archived_maps.rs::an_insert_whose_maps_miscount_their_entries_is_refused", status: met }
      - unit: { text: "The scan reader refuses a partition whose stored count was lowered at validation, with no count pass of its own, and `every_byte_of_a_body_flipped_never_panics` passes", test: "shoal-proto/src/shared/protocol/scan.rs::tests::a_partition_whose_count_is_not_its_entries_is_refused", status: met }
      - perf: { text: "M24's reference cell on titan is unchanged by the bump (ref-cell arms), its run intervals overlapping or the difference named", test: "shoal-spike-scan/results/m24-ab-host.sh", status: met }
    performance:
      labels: [rkyv 0.8.12, rkyv 0.8.18]
      note: "titan (Ryzen Embedded V1756B, Zen1), performance governor, its tmdb node stopped: `shoal-workload` built for znver1 at 4a33add4 and 74fa103d, run by `m24-ab-host.sh`, eight rounds of three arms, the first side alternating by round, shards on cpus 2 and 4 and the client on 6 and 7, `/opt/shoal` wiped each run (2026-11-28). [median, lo, hi] of the eight rounds; every figure's ranges overlap. The runs are in ../shoal-benchmarks/shoal-spike-scan/results/i368-ab/."
      metrics:
        - name: The reference cell (half reads, 1 KiB rows), operations a second
          key: ref-cell-r50-ops
          unit: ops/s
          better: higher
          before: [8120, 7777, 8251]
          after: [8208, 7362, 8344]
        - name: The reference cell's write p99
          key: ref-cell-r50-write-p99-us
          unit: µs
          better: lower
          before: [15049, 13868, 15656]
          after: [14203, 12924, 15248]
        - name: Reads alone (1 KiB rows), operations a second
          key: ref-cell-r100-ops
          unit: ops/s
          better: higher
          before: [69412, 63068, 73107]
          after: [71214, 65285, 73232]
        - name: Ephemeral gets, operations a second
          key: get-ephemeral-ops
          unit: ops/s
          better: higher
          before: [68155, 58453, 69245]
          after: [67935, 54944, 69135]
  - id: "I470"
    title: "Item 470: a hash table's count unchecked by bytecheck"
    status: done
    docs: ["../../../appendix/resolved/archived-map-counts.md"]
    description:
      why: "rkyv 0.8.12's check of an archived hash table never compares its stored count with its full buckets, and its iterator walks control bytes until that count is spent, so a crafted row's map field read past them."
      what: "The workspace requires rkyv 0.8.18, whose own check holds every archived hash table's count to its full buckets, so every validation refuses a mismatch before anything iterates it."
    acceptance:
      - unit: { text: "`RkyvSupport::access` refuses an archived hash map whose stored count is below or above its full buckets", test: "shoal-proto/src/shared/traits.rs::tests::an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused", status: met }
  - id: "I364"
    title: "Item 364: a dropped client's last connect logs an ERROR"
    status: done
    docs: ["../../../appendix/resolved/dropped-client-connects-quietly.md"]
    description:
      why: "A client dropped while its pool was opening a connection logged an ERROR for it, since the hand-off to its stopped proxy failed inside `connect_to`'s logged span."
      what: "`connect_to` only opens and shakes hands; `hand_over` gives the connection to the proxy outside that span, and refuses a dropped client's connection with no log line."
  - id: "I362"
    title: "Item 362: a bundle its access check refuses ended its node"
    status: done
    docs: ["../../../appendix/resolved/unreadable-bundle-ends-its-connection.md"]
    description:
      why: "One well-framed bundle that did not validate ended the shard that read it, and with it every connection of its node; a peer's forward did the same."
      what: "A client's bundle that does not validate refuses only its own connection with `InvalidRequest`, and a peer's unreadable forward is refused entry by entry; the node serves on."
  - id: "I370"
    title: "Item 370: a partition past half the scan budget shed for ever"
    status: done
    docs: ["../../../appendix/resolved/scan-partition-past-its-budget.md"]
    description:
      why: "A partition needing more than half the scan budget was shed on every ask, since a page holds it twice and each draw was judged alone, so its scan never finished."
      what: "A page's draw is judged by what the page would hold, a page that covered a key ends short there, and a partition that can never fit is refused by its key."
  - id: "I371"
    title: "Item 371: a page over dead partitions never moved"
    status: done
    docs: ["../../../appendix/resolved/scan-page-over-dead-partitions.md"]
    description:
      why: "A scan's page over partitions with no live row counted none toward its bounds and kept their draws, so it was shed at every ask from the same cursor."
      what: "Every key a page's merge covers moves the page, a dead partition's bytes count toward its byte bound, and its merge's draw is given back at once."
  - id: "I372"
    title: "Item 372: a table's encode steps held at a row or two"
    status: done
    docs: ["../../../appendix/resolved/encode-cost-relearned.md"]
    description:
      why: "One slow first encode step set its table's row cost outright, and steps of under eight rows taught nothing, so a shard's steps could stay at a row or two."
      what: "A step of fewer than eight rows teaches its table's cost when it took every row the cost allowed, so a wrong cost falls back within about ten steps."
  - id: "I374"
    title: "Item 374: pages held a read and waited for its copy"
    status: done
    docs: ["../../../appendix/resolved/scan-draws-held-and-waited.md"]
    description:
      why: "Scan pages over large partitions each drew and read a record, then waited for room for its copy that the others' reads held, and were shed with their reads thrown away."
      what: "A wave draws its partitions' merge copies with their reads in one draw, so a page that finds no room waits, or is shed, before it reads anything."
  - id: "I204"
    title: "Item 204: the stream budget a shard's, not a node's"
    status: done
    docs: ["../../../appendix/resolved/stream-budget-a-nodes.md"]
    description:
      why: "Every page called the stream budget one bucket a node, but each shard built its own, so a node of six executors could send six times what its operator set."
      what: "One `StreamBudget` a node, built once and handed to every shard, takes every chunk of every snapshot stream the node sends."
  - id: "O140"
    title: "O140 A resident read's tail beside inserts"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts"]
    description:
      why: "A resident read's p99 beside the cell's synced inserts was six times ScyllaDB's on the same hosts, and where its tail went was unknown."
      what: "Measured: its p99 was item 352's core probes and its p999's longest holds O159's, both fixed; the cell's read p99 is now below ScyllaDB's, synced or not."
  - id: "O156"
    title: "O156 An integer sort key beside a padded string"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string"]
    description:
      why: "Two sorted tables still order by numbers padded into strings, written when a sort key could only be a `String`, and what an integer key would save was unknown."
      what: "A pair of workloads differing in the key alone shows an integer key cheaper wherever a key is touched; moving `Event`'s or TMDB's key is a baseline decision, not taken."
  - id: "O157"
    title: "O157 A node's heap on transparent huge pages"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages"]
    description:
      why: "mimalloc puts a node's heap on transparent huge pages, where a 2 MiB page is resident once any byte is touched and a free returns nothing, raising every node's floor."
      what: "Measured, not taken: without huge pages a node holds half as much at ready, but its foreground's tails lose, so the default stays and a deployment near its floor may choose it."
  - id: "O158"
    title: "O158 What openraft holds of every node's floor"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o158-what-openraft-holds-of-every-nodes-floor"]
    description:
      why: "openraft allocated a queue of 4,096 commands a group and every histogram's scale tables whole at start, and Shoal a full retry table, a large part of every node's floor."
      what: "Through forks of openraft and base2histogram, those queues and tables grow as they fill: a node holds a quarter as much at ready, its foreground unmoved."
  - id: "O159"
    title: "O159 A segment's checkpoint holds a shard's loop"
    status: done
    docs: ["../../../appendix/optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds"]
    description:
      why: "A compacted segment's checkpoint write built a whole retry sidecar on a shard's loop, and its evictable marking walked every partition in one step, holding a Zen1 shard for milliseconds."
      what: "A checkpoint write is a task of its own, a group a step, and a segment's partitions are marked 256 a step, so neither holds the loop past a quarter of a millisecond."
  - id: "O160"
    title: "O160 A shard's tick and a sealed segment"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds"]
    description:
      why: "With O159's holds gone, a shard's tick and a sealed segment are the longest things holding a Zen1 shard's loop, up to two milliseconds, and where the tick's time goes is unknown."
      what: "Measured by their parts: 92% of the tick is its replication report, built whole every tick, and 96% of a sealed segment is its frames' hand-off, which sweeps between messages pay too."
      details: "Four side-rounds of the cell alone on the `m23` side cluster (2026-11-28, `618c1f17`). Its follow-ups are O199 and O200, both optional and unscheduled."
    acceptance:
      - integration: { text: "Every part of a shard's tick and of a sealed segment's sweep is counted once each time it runs, in a `loop-profile` build", test: "shoal/tests/cluster_fixture.rs::a_ticks_and_a_sealed_segments_parts_are_counted", status: met }
      - feature: { text: "The tick's and a sealed segment's holds on a Zen1 shard are attributed to their parts on the lab, recorded on O160's entry", test: "shoal-spike-scan/results/found-o160/report.md", status: met }
  - id: "O161"
    title: "O161 A WAL batch synced by a flush, not a FUA write"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o161-a-wal-batch-is-made-durable-by-a-flush-where-a-fua-write-would-do"]
    description:
      why: "A WAL batch is made durable by `fdatasync`, a flush on the 970 EVO, where ScyllaDB's commit log makes its writes durable by a FUA write that issues no flush."
      what: "Measured, not taken: on the lab's 970 EVOs a FUA write costs twice a write and a flush, so the WAL keeps its `fdatasync`."
  - id: "O163"
    title: "O163 A partition refused only once it is read"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused"]
    description:
      why: "A resident or overlaid partition the scan budget cannot hold is still encoded, or read and folded, before each refusal, and asks of it raise the cell's insert p99 on its shard."
      what: "A planned partition is judged after its first encode step by what that piece projects its page will hold, and an overlay's archive before it is read, so one the budget cannot hold is refused for one step's work."
      details: "Since Resolved #374 an archived partition is refused before it is read. Applied 2026-11-28 (`57bc024e`, its timing corrected in `d0eaf766`): the user chose the first piece's projection over the charge alone, which counts node slots and runs 5 to 25% over the encoded bytes. ~~Item 377 stays open: such a row is still refused, now for one step's work.~~ Item 377 is resolved since (2026-12-04): the projection counts the parts once, so it refuses only a partition past the whole budget."
    acceptance:
      - unit: { text: "A partition's first piece projects what its page will hold of it, by that piece's own bytes over its own count, with an overlay's archive read and its copy beside it", test: "shoal-core/src/server/tables/walk.rs::draws_tests::a_first_piece_projects_its_partitions_hold", status: met }
      - integration: { text: "A resident sorted partition the scan budget cannot hold is refused `ResponseTooLarge` by its key after one encode step an ask, never encoded whole first", test: "shoal/tests/scan_edges.rs::a_resident_partition_past_the_budget_is_refused_at_its_first_step", status: met }
      - integration: { text: "An overlay whose archive and the fold's copies cannot fit is refused before its archive is read", test: "shoal/tests/scan_edges.rs::an_overlay_past_the_budget_is_refused_before_its_archive_is_read", status: met }
      - integration: { text: "A resident sorted partition the budget holds is still handed out whole", test: "shoal/tests/scan_edges.rs::a_resident_partition_the_budget_holds_is_served_whole", status: met }
      - perf: { text: "A resident 15 MiB partition past a four-shard node's budget is refused within a millisecond, where the base took 156 ms (refusal-ms)", metric: refusal-ms, at-most: 1 }
      - perf: { text: "The cell's insert p99 on the partition's shard beside back-to-back asks of it, against the cell alone, is under the base's lowest round, 2.64× (cell-insert-p99-ratio)", metric: cell-insert-p99-ratio, at-most: 2.64 }
      - feature: { text: "The before and after is recorded on O163's entry, in process on europa beside the cell, four rounds a side", test: "shoal-spike-scan/results/o163/report.md", status: met }
    performance:
      note: "`scan_edges::what_a_refusal_past_the_budget_costs` on europa (Ryzen 9 7945HX, `performance`, cpus 12 to 15, the Optane's XFS), a standalone node of four shards and a 32 MiB scan budget. The tree before (`3d6318c6`) against O163 (`d0eaf766`), four rounds a side in the order A B B A A B B A, release builds; a run's refusal time is the median of its five asks, and each figure the sides' median with the range of the runs. The cell is half gets and half inserts of kibibyte rows, four in flight on the partition's executor, 20 s alone and 20 s beside back-to-back asks. Record: `shoal-spike-scan/results/o163/report.md`."
      metrics:
        - name: Resident 15 MiB partition, refused after
          key: refusal-ms
          unit: ms
          better: lower
          before: [156, 156, 156]
          after: [0.075, 0.0723, 0.0767]
        - name: Resident 8 MiB partition, refused after
          key: refusal-8mib-ms
          unit: ms
          better: lower
          before: [82.6, 82.5, 82.6]
          after: [0.0783, 0.0765, 0.0836]
        - name: Overlaid 17 MiB partition, refused after
          key: refusal-overlaid-ms
          unit: ms
          better: lower
          before: [177, 177, 177]
          after: [0.0536, 0.0523, 0.0541]
        - name: Resident 15 MiB partition, encode steps an ask
          key: refusal-steps
          better: lower
          before: [262, 261, 262]
          after: [1, 1, 1]
        - name: Cell's insert p99 beside the asks, against alone
          key: cell-insert-p99-ratio
          unit: "×"
          better: lower
          before: [2.70, 2.64, 2.94]
          after: [1.30, 1.25, 1.34]
        - name: Cell's get p99 beside the asks, against alone
          key: cell-get-p99-ratio
          unit: "×"
          better: lower
          before: [1.47, 1.41, 1.73]
          after: [1.28, 1.21, 1.35]
  - id: "I375"
    title: "Item 375: a page of 64 MiB delays a get past 1 ms once a page"
    status: done
    docs: ["../../../appendix/resolved/page-hold-was-a-shared-cpu.md"]
    description:
      why: "A scan's page of a 64 MiB partition in bounded records still delays a get on its shard past a millisecond about once a page, and nothing yet says why."
      what: "The tail is attributed, and was not the page's. Each such get was the shard woken and waiting for its cpu, which another process's thread held. On a core nothing else uses, a get beside a large partition's pages keeps to W7's budget."
      details: "Resolved 2026-11-29 (Resolved #375). On europa a node of one shard runs it on cpu 16 whatever its `taskset`. That is where europa's tmdb node pins its object executor, and where the scheduler put the Claude Code CLI's threads (`claude`, `JITWorker`, `mi-scavenger`), which a bpftrace of the shard's thread named as the holders of every wait past 1 ms. On cpu 8 no get passed 1 ms beside the pages, through the admin walk or a client's scan, on the system allocator or mimalloc. No engine change for the tail: the timing moved to `shoal/tests/page_holds.rs`, which places its shard and attributes each slow get, and a page's polls off its loop are counted by part (`WalkClassFigures::polls`). Found on the way: item 471 (a page's merge polls past 100 µs) and item 472 (`taskset` places no shard)."
    acceptance:
      - feature: { text: "Every get past 1 ms beside a 64 MiB partition's pages is attributed: the shard on its cpu, waiting for it or asleep over the get, its page faults, the thread that held its cpu, and any page step or poll past 100 µs, under the system allocator and under mimalloc at a purge delay of 100 ms", test: "shoal/tests/page_holds.rs::what_a_large_partitions_page_holds_its_shard_for", status: met }
      - integration: { text: "A page's merge and wave-reader polls past 100 µs by the wall are counted by class, with the longest", test: "shoal/tests/scan_encodes.rs::a_pages_long_polls_off_its_loop_are_counted", status: met }
      - perf: { text: "Beside a client's scan of a 64 MiB partition at the default scan budget, a resident get's p99 stays within max(1.10 × alone, alone + 0.1 ms), 144 µs at alone's median (page-hold-get-p99)", metric: page-hold-get-p99, at-most: 144 }
      - perf: { text: "Beside the same scan no get passes 1 ms, as none does alone (page-hold-longest-get)", metric: page-hold-longest-get, at-most: 1000 }
    performance:
      labels: ["Alone", "Beside a client's scan"]
      note: "`page_holds::what_a_large_partitions_page_holds_its_shard_for` on europa (Ryzen 9 7945HX, powersave as the host was), a standalone node of one shard in release, storage on the Optane's XFS. The shard was placed on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), a core nothing else pins, and the client was under `taskset -c 9-14`. A resident partition of 50 lines was got one get after another, for 3 s alone, then for 8 s beside back-to-back client scans of the table's archived 64 MiB partition in records of 1 MiB at the default scan budget. Four runs: two on the system allocator and two on mimalloc at a purge delay of 100 ms, each figure the median of the four runs with their range. With the shard on cpu 16, where a node of one shard lands by default, the same runs had up to 8 gets past 1 ms in a window, alone and beside. Logs: `../shoal-benchmarks/shoal-spike-scan/results/i375/`."
      metrics:
        - name: Resident get p99, µs
          key: page-hold-get-p99
          unit: µs
          better: lower
          before: [44.5, 44, 45]
          after: [54, 52, 57]
        - name: Longest resident get, µs
          key: page-hold-longest-get
          unit: µs
          better: lower
          before: [202.5, 145, 456]
          after: [698, 618, 780]
  - id: "O164"
    title: "O164 A partition past 128 records grows them"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones"]
    description:
      why: "A slot counts a partition's pieces in seven free bits, so past 128 records a merge cuts it into 128 larger ones, each verified and folded in one call."
      what: "A partition is cut into records within `max_record_bytes` up to 945 records, its pieces packed in its index slot as runs of sizes; past that its records grow to fill 945. A cluster packs them once wire 23 is activated."
      details: "Its before and after found item 474 (node I474), a merge's fold of a chain's pieces one at a time, fixed in the same node. The record is `shoal-spike-scan/results/o164/README.md`."
    acceptance:
      - unit: { text: "A chain today's slot names encodes as it always did; one past it packs its pieces in runs and reads back whole, two runs, fragments and a fields record among them; a run breaks where an offset is not where `write_record` lays it", test: "shoal-core/src/server/tables/storage/fs/index/page.rs::tests::a_chain_past_its_slot_packs_its_pieces_in_runs", status: met }
      - unit: { text: "`chain_fits` takes a chain of 945 records and 16 fragments and no more, and the cut fills at most the records it is allowed", test: "shoal-core/src/server/tables/storage/fs/index/page.rs::tests::a_page_holds_the_most_records_a_merge_writes_and_their_fragments", status: met }
      - unit: { text: "A cluster's map allows 128 records below wire 23 and 945 at it; a standalone map always 945, an ungated one 128", test: "shoal-core/src/server/tables/storage/fs/map.rs::tests::a_map_packs_pieces_only_once_its_gate_allows", status: met }
      - integration: { text: "A partition past 128 records at its bound is written in more than 128 records, each within the bound, and reads back whole by a get, a scan's page, after a restart and with a fragment over it", test: "shoal/tests/bounded_records.rs::a_partition_past_128_records_keeps_its_bound", status: met }
      - integration: { text: "A cluster of one cuts a partition past 128 records only once wire 23 is activated", test: "shoal/tests/bounded_records.rs::a_cluster_packs_pieces_only_once_its_wire_is_activated", status: met }
      - perf: { text: "Beside a 1 GiB partition's scan pages at the 1 MiB bound, a page's longest poll off its loop is at most half of before's", metric: page-longest-poll-us, at-most: 930.0 }
    performance:
      note: "`page_holds` in release, in process on europa, one shard on cpu 8, mimalloc at a 100 ms purge delay, the governor at powersave, the record bound 1 MiB; two rounds a side, before, after, after, before. Before is `945c947d` with the after's harness; after is O164 with item 474's fix (`e6551e46`). Each figure is `[median, lo, hi]` of the two rounds. At 1 GiB the partition was 128 records before and 945 after; at 256 MiB, 128 and 337. The gets' p99 beside the pages rose: seven times as many holds of 100 to 300 µs stand where 128 of 1.8 ms did."
      metrics:
        - name: "1 GiB, a page's longest merge poll, µs"
          key: page-longest-poll-us
          unit: µs
          before: [1861.5, 1843.0, 1880.0]
          after: [262.5, 245.0, 280.0]
        - name: "1 GiB, gets past 1 ms beside the pages in 8 s"
          key: gets-past-1ms
          before: [194.0, 193.0, 195.0]
          after: [0.0, 0.0, 0.0]
        - name: "1 GiB, longest get beside the pages, µs"
          key: longest-get-us
          unit: µs
          before: [3063.0, 2797.0, 3329.0]
          after: [563.5, 537.0, 590.0]
        - name: "1 GiB, gets' p99 beside the pages, µs"
          key: get-p99-beside-us
          unit: µs
          before: [33.0, 33.0, 33.0]
          after: [53.5, 52.0, 55.0]
        - name: "256 MiB, a client scan page's longest merge poll, µs"
          key: page-longest-poll-256-us
          unit: µs
          before: [302.5, 286.0, 319.0]
          after: [143.5, 142.0, 145.0]
  - id: "O165"
    title: "O165 A get validates its pieces in one call"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call"]
    description:
      why: "A get's load of a partition in pieces validates every piece in one call on the shard's loop, holding it for the whole partition's validation, as a scan's page did before F133."
      what: "The loader checks each piece in its own task, sleeping between two so the reactor is polled, and the loop only makes each checked piece an archive, so a get of a large partition holds its shard for a piece at a time."
      details: "The table gives its archive map a check of its partition type (`set_checker`, beside F61's `set_folder`); the loader checks each piece with it (`CheckedRecord::check::<P>`) and the table makes each an archive by `ValidatedArchive::from_checked`, which refuses a check of another type or a failed one. A sleep, not `yield_task_queue_now`, which keeps the loader's queue active so the reactor waits for its 100 ms preemption. Found on the way, O201. The record is `shoal-spike-scan/results/o165/README.md`."
    acceptance:
      - unit: { text: "A record checked as a partition type becomes an archive of that type alone and reads back the same; one checked as another type, or one that did not validate, is refused", test: "shoal-core/src/server/tables/partitions.rs::tests::a_checked_record_becomes_an_archive_only_of_its_own_type", status: met }
      - integration: { text: "A get's load of a partition in pieces, each piece's check stretched, leaves its shard answering a resident get between pieces, its longest wait under half the load's stretched total", test: "shoal/tests/piece_checks.rs::a_gets_load_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time", status: met }
      - integration: { text: "A piece that verifies its checksum and fails its check is refused to a get by name, and the partition beside it still reads", test: "shoal/tests/bounded_records.rs::a_piece_that_fails_its_check_is_refused_by_name", status: met }
      - perf: { text: "Beside one-line gets that each load a 64 MiB partition in pieces at the 1 MiB bound, the cell's longest get is at most half of before's", metric: longest-get-load-us, at-most: 2300.0 }
    performance:
      note: "`page_holds` with `PAGE_HOLD_PATHS=get`, in release, in process on europa: four 64 MiB partitions of 85 records at the 1 MiB bound got one line at a time in turn on one shard on cpu 8 whose rows hold one (`resources.memory` 96 MiB), so every get loads every piece, beside a resident cell's gets; mimalloc at a 100 ms purge delay, the governor at powersave; two rounds a side, before, after, after, before. Before is `e6551e46` with the after's harness; after is O165's commit. Each figure is `[median, lo, hi]` of the two rounds. The p99 beside rose: a get's path waits a piece for each queue it wakes, about 55 µs a piece, where most gets waited for no load before."
      metrics:
        - name: "64 MiB loads, the cell's longest get beside them, µs"
          key: longest-get-load-us
          unit: µs
          better: lower
          before: [4599.5, 4582.0, 4617.0]
          after: [298.0, 294.0, 302.0]
        - name: "64 MiB loads, the cell's gets past 1 ms beside them in 8 s"
          key: gets-past-1ms-load
          better: lower
          before: [210.5, 210.0, 211.0]
          after: [0.0, 0.0, 0.0]
        - name: "64 MiB loads, the cell's p99 beside them, µs"
          key: get-p99-beside-load-us
          unit: µs
          better: lower
          before: [67.0, 67.0, 67.0]
          after: [135.0, 135.0, 135.0]
        - name: "64 MiB loads made in 8 s"
          key: loads-in-8s
          better: higher
          before: [211.0, 211.0, 211.0]
          after: [203.5, 203.0, 204.0]
  - id: "O166"
    title: "O166 A snapshot cut folds a partition in pieces"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record"]
    description:
      why: "A snapshot and a backup's export hold one record a partition, so a cut folds a partition in pieces into one, deserializing and serializing each, and the install cuts it again."
      what: "A snapshot, a backup and an export carry a partition as its pieces, several records of one key in sort order, in a format 4 a cluster writes once wire 24 is activated."
      details: "The cut sends a chain of pieces with no fragment over it as its records, read a run at a time (`write_cut_records`); the install reads a partition at a time (`SnapshotReader::next_partition`), holds a sender's pieces to `IntentReadSupport::check_pieces` and writes them as they came, joining and cutting again only past the records its map names. A restore below wire 24 refuses a backup holding pieces by name (`in_pieces_past`), and an export is written at format 4 always, as the user chose. A chain with fragments is still folded. The record is `shoal-spike-scan/results/o166/README.md`."
    acceptance:
      - unit: { text: "A version 4 snapshot file reads a partition's base and pieces back as one partition in order, a version 3 file each record as its own, and a format past 4 is refused by name", test: "shoal-core/src/server/replication/snapshot.rs::tests::a_version_4_file_reads_a_partitions_pieces_together", status: met }
      - unit: { text: "A sorted partition's records are taken as its pieces only when each follows the one before it, refused swapped, overlapping or empty, and an unsorted partition is never more than one record", test: "shoal-core/src/server/tables/partitions.rs::tests::a_partitions_pieces_are_judged_by_their_order", status: met }
      - integration: { text: "A backup cut at wire 24 carries a partition past the bound as its pieces, a restore into a cluster at a larger bound keeps the sender's records and reads every line back, and a cluster below wire 24 refuses that restore by name", test: "shoal/tests/bounded_records.rs::a_backup_carries_a_partition_in_pieces_and_its_restore_keeps_them", status: met }
      - integration: { text: "A backup cut below wire 24 holds one record a partition, and its restore cuts the partition again at the receiver's bound", test: "shoal/tests/bounded_records.rs::a_backup_below_wire_24_folds_and_its_restore_cuts_again", status: met }
      - integration: { text: "A standalone node's export carries a partition past the bound as its pieces, and a cluster restores every line of it", test: "shoal/tests/bounded_records.rs::an_export_carries_a_partition_in_pieces", status: met }
      - perf: { text: "Beside a backup's cut of 64 MiB partitions at the 1 MiB bound, a resident get's longest wait is at most half of format 3's", metric: longest-get-beside-cut-us, at-most: 65652.0 }
    performance:
      labels: ["Wire 23, folded", "Wire 24, pieces carried"]
      note: "`page_holds` with `PAGE_HOLD_PATHS=cut`, in release, in process on europa: a cluster of one's backups of four 64 MiB partitions in 85 records each at the 1 MiB bound, one after another for 8 s, each behind a line written and merged so its cut is new, beside a resident cell's gets on the same shard on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0..7`, the client under `taskset -c 9-14`); mimalloc at a 100 ms purge delay, the governor at powersave. One build, its arms in the order 23, 24, 24, 23: the cut's format follows the activated wire. Each figure is `[median, lo, hi]` of the two arms a side. The p99 beside rose because twice as many backups ran in the window; the after side's longest get is the cell's own longest alone, about 2.1 ms, a wait behind the node's own io_uring worker or glommio thread on the shard's cpu."
      metrics:
        - name: "The cell's longest get beside the backups, µs"
          key: longest-get-beside-cut-us
          unit: µs
          better: lower
          before: [131304.5, 118769.0, 143840.0]
          after: [2105.0, 2071.0, 2139.0]
        - name: "The cell's gets past 5 ms beside the backups in 8 s"
          key: gets-past-5ms-beside-cut
          better: lower
          before: [34.5, 32.0, 37.0]
          after: [0.0, 0.0, 0.0]
        - name: "The cell's gets past 1 ms beside the backups in 8 s"
          key: gets-past-1ms-beside-cut
          better: lower
          before: [169.0, 81.0, 257.0]
          after: [64.5, 59.0, 70.0]
        - name: "A backup of four 64 MiB partitions, its median time, ms"
          key: backup-4x64-ms
          unit: ms
          better: lower
          before: [957.5, 907.0, 1008.0]
          after: [433.0, 433.0, 433.0]
        - name: "The cell's p99 beside the backups, µs"
          key: get-p99-beside-cut-us
          unit: µs
          better: lower
          before: [120.5, 98.0, 143.0]
          after: [165.0, 164.0, 166.0]
  - id: "O167"
    title: "O167 A merge rewrites every piece"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole"]
    description:
      why: "A merge of a batch a fragment cannot carry, an update or a conditional write among them, reads every piece of a large partition and writes every piece again, however few rows it touched."
      what: "A merge rewrites only the pieces its batch and its fragments land in, found by the pieces' first keys, and keeps the rest where they lie, and an archive pass moves only the pieces in the archives it empties."
      details: "Decided with the user (2026-11-29): the merge probes pieces by their first keys as it needs them rather than reading every piece, a fragment's rows are routed into their pieces too, the archive pass moves only the records that lie in its chosen archives, and the before and after are measured in process (`page_holds`), not on the lab. A write lands in the last piece whose first key is at or before its own (`fs/pieces.rs`, about log2 of the records read for each piece a batch lands in). A chain that would pass its map's count or a page's room, hold more than twice the records its bytes need, or keep a record larger than a whole cut writes is rewritten whole instead (`pieces_hold`). The record is `shoal-spike-scan/results/o167/README.md`."
    acceptance:
      - unit: { text: "The piece search routes every place to the last piece whose first key is at or before it, within its probe bound", test: "shoal-core/src/server/tables/storage/fs/pieces.rs::tests::every_place_lands_in_its_piece_within_its_reads", status: met }
      - unit: { text: "A batch applied piece by piece leaves the rows it leaves applied whole", test: "shoal-core/src/server/tables/partitions.rs::tests::a_batch_applied_piece_by_piece_leaves_what_it_leaves_whole", status: met }
      - integration: { text: "A one-row update to a partition in pieces rewrites that piece alone, every other record kept where it lies, and reads back by get, page and restart", test: "shoal/tests/bounded_records.rs::a_merge_rewrites_only_the_pieces_its_batch_lands_in", status: met }
      - integration: { text: "A full chain of fragments over pieces, merged, rewrites only the pieces its fragments and batch land in", test: "shoal/tests/bounded_records.rs::a_full_chain_over_pieces_rewrites_the_pieces_its_fragments_touch", status: met }
      - integration: { text: "An emptied piece leaves the chain, and a thinned or over-cap chain is rewritten whole", test: "shoal/tests/bounded_records.rs::a_merge_drops_emptied_pieces_and_rewrites_a_thinned_partition_whole", status: met }
      - integration: { text: "A chain over several archives cuts, digests and rehomes as the same rows written whole", test: "shoal/tests/bounded_records.rs::a_partition_over_several_archives_cuts_and_digests_as_it_does_whole", status: met }
      - integration: { text: "A pass moves only a chain's pieces that lie in its chosen archives, the rest kept where they lie", test: "shoal/tests/bounded_records.rs::a_pass_moves_only_the_pieces_in_its_archives", status: met }
      - perf: { text: "A merge of a one-row update to a 64 MiB partition in 85 pieces writes at most 4 MiB of archive", metric: merge-archive-kib, at-most: 4096.0 }
    performance:
      labels: ["Rewritten whole", "In pieces"]
      note: "`page_holds` with `PAGE_HOLD_PATHS=merge`, in release, in process on europa: a cluster of one's merges of one-line updates (the middle line and the last, in turn) to a 64 MiB partition in 85 records at the 1 MiB bound, one after another for 8 s, beside a resident cell's gets on the same shard on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0..7`, the client under `taskset -c 9-14`); mimalloc at a 100 ms purge delay, the governor at powersave. One build, its arms in the order whole, pieces, pieces, whole: `faults::rewrite_pieces_whole` forces the old path. Each figure is `[median, lo, hi]` of the two arms a side. The p99 beside rose because 32 times as many merges ran in the window."
      metrics:
        - name: "Archive written by a merge of one line's update, KiB"
          key: merge-archive-kib
          unit: KiB
          better: lower
          before: [69022.0, 69022.0, 69022.0]
          after: [503.0, 503.0, 503.0]
        - name: "A merge's median time, ms"
          key: merge-ms
          unit: ms
          better: lower
          before: [179.0, 177.0, 181.0]
          after: [4.0, 4.0, 4.0]
        - name: "The cell's longest get beside the merges, µs"
          key: longest-get-beside-merge-us
          unit: µs
          better: lower
          before: [82139.0, 81975.0, 82303.0]
          after: [1087.5, 1053.0, 1122.0]
        - name: "The cell's gets past 5 ms beside the merges in 8 s"
          key: gets-past-5ms-beside-merge
          better: lower
          before: [44.5, 44.0, 45.0]
          after: [0.0, 0.0, 0.0]
        - name: "Merges in 8 s"
          key: merges-in-8s
          better: higher
          before: [45.5, 45.0, 46.0]
          after: [1473.5, 1472.0, 1475.0]
        - name: "The cell's p99 beside the merges, µs"
          key: get-p99-beside-merge-us
          unit: µs
          better: lower
          before: [136.5, 136.0, 137.0]
          after: [504.5, 504.0, 505.0]
  - id: "I376"
    title: "Item 376: dead archived bytes counted toward no bound"
    status: done
    docs: ["../../../appendix/resolved/dead-archived-bytes-counted.md"]
    description:
      why: "After F133 moved an archived partition's fold, a dead partition counted none of its bytes toward its page's bound, so a page whose budget held them read every dead record to its tablet's end."
      what: "The merge counts a dead partition's record bytes toward its page's bound beside its arm's work, so a page over dead partitions ends at its bound again."
  - id: "O168"
    title: "O168 A fold over fragments holds every record"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made"]
    description:
      why: "A fold over a sorted partition with fragments holds every record of it until its last piece is made, so its page draws about twice the partition's bytes and a large one is refused."
      what: "A fold reads its base a record at a time and gives each record's room back once it has read past it, holding only the fragments to the end, so its page draws its bytes and one record's room."
      details: "A split page held no more than its work bound but twice it, and a whole tablet's walk as a scan or a partition within its page paid twice the partition. The overlay fold under a resident partition lets its records go too, since the fold is shared, but ~~keeps~~ kept its draws and O163's projection, which ~~stay~~ stayed item 377's (the user's choice, 2026-11-29), until item 377's fix gave it the same room (2026-12-04)."
    acceptance:
      - unit: { text: "A fold's room gives each record's read back once the fold has passed it, covers each piece it makes past the room drawn ahead, and gives the rest back at its end", test: "shoal-core/src/server/tables/walk.rs::draws_tests::a_fold_room_gives_each_record_back_as_it_passes_it", status: met }
      - integration: { text: "A partition with a fragment over its base, past half the scan budget, is walked whole as a scan's page and served, its budget's peak at most its read and one record's room", test: "shoal/tests/scan_edges.rs::a_partition_with_a_fragment_over_it_is_held_about_once", status: met }
      - integration: { text: "A page waiting for room for its fold's pieces holds no read meanwhile (item 374's row, which holds at its 4 MiB budget for the smaller room)", test: "shoal/tests/scan_edges.rs::a_page_holds_no_read_while_it_waits_for_its_copy", status: met }
      - integration: { text: "Every walk of a partition in pieces with a fragment over it, whole or split across pages, hands out the rows a get reads", test: "shoal/tests/bounded_records.rs::a_scan_page_folds_a_partition_in_pieces_a_record_at_a_time", status: met }
      - perf: { text: "A page of a partition with a fragment over its base draws at most its bytes and one record's room: at most 1.27 times a 4 MiB partition's, its record of 1 MiB beside it (fold-draw-x)", metric: fold-draw-x, at-most: 1.27 }
    performance:
      labels: ["284159ba", "O168"]
      note: "`scan_edges`' `what_a_fragmented_partition_draws` in release, in process on europa (2026-11-29): each partition of kibibyte rows alone on a node of one shard off cores 0 to 7, a scan budget of 256 MiB, walked whole five times; the release test binaries of 284159ba and of O168, ABBA twice. A peak is a count of bytes and repeated to the byte in every round; a time is the median of four rounds, each the median of five pages, with the rounds' range. A page's time is its pace's at the default 100 MiB/s ceiling. Records in `shoal-spike-scan/results/o168/`."
      metrics:
        - name: "A page's peak draw over its partition's bytes, a fragment over its base"
          key: fold-draw-x
          better: lower
          x: "partition (MiB)"
          points: [[4, 2.006, 1.245], [16, 2.001, 1.061], [64, 1.999, 1.015]]
        - name: "The same with no fragment"
          key: plain-draw-x
          better: lower
          x: "partition (MiB)"
          points: [[4, 1.001, 1.001], [16, 1.001, 1.001], [64, 1.0, 1.001]]
        - name: "A 64 MiB fragmented partition's page, ms"
          key: fold-page-ms-64
          unit: ms
          better: lower
          before: [666.6, 664.0, 667.9]
          after: [668.4, 667.3, 670.8]
        - name: "Its merge's own cpu a page, ms"
          key: fold-merge-cpu-ms-64
          unit: ms
          better: lower
          before: [41.0, 39.2, 46.5]
          after: [21.8, 20.7, 36.0]
  - id: "O169"
    title: "O169 A paced walk's reads take longer in flight"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight"]
    description:
      why: "Since F134 a paced walk that hands its records out has its reads longer in flight, so it waits longer for its pace; the cause is not attributed, fresh heap buffers the first suspect."
      what: "Attributed: F134's shards pinned fresh pages as they issued a handed-out walk's reads, which covers its extra time in flight. No build since pays it, in process or over the wire, so no read-buffer pool is built."
    acceptance:
      - perf: { text: "A paced walk's extra time in flight is attributed: every thread's minor faults, and traced, its GUP faults and their time, a MiB read, beside the device's scan busy time a MiB, for a walk handed out, a scan keeping nothing, a scan in partitions and one on a one-shard node, at mimalloc's default purge delay and at 100 ms", test: "shoal/tests/read_faults.rs::what_a_paced_walks_reads_fault", status: met }
      - feature: { text: "The run's figures are on O169's optimizations entry and in its performance key, and F134's Limitations say which callers pay", test: "shoal/tests/read_faults.rs::what_a_paced_walks_reads_fault", status: met }
      - feature: { text: "The pool is decided from them and recorded: filed as O200 if a scan over the wire pays, not taken if only the in-process walk does", test: "shoal/tests/read_faults.rs::what_a_paced_walks_reads_fault", status: met }
    performance:
      labels: ["Records dropped on the shard", "Records handed out"]
      note: "europa (Ryzen 9 7945HX, governor `performance`, the Optane), E4's million archived kibibyte partitions in sixteen hot tablets, paced. F134's rows: X19's E4 filter leg from F134's own binary (6ea6f770), its product arm against its drop arm at a work bound of 1 MiB, four rounds ABBA beside the build before. Today's rows: `shoal/tests/read_faults.rs` at a2f4320c, a walk handing every record out on the test's thread against a client's scan whose shard drops every record, four shards at the product's pace, four rounds ABBA a side. A busy figure is the median and range of the rounds; pins are one traced round each (bpftrace on `handle_mm_fault`, a fault by `get_user_pages`), whose timings are not used. The report is `shoal-spike-scan/results/o169/report.md`, the data in `../shoal-benchmarks`."
      metrics:
        - name: "F134's binary: device busy a MiB read, µs"
          key: read-busy-us-per-mib-f134
          unit: µs
          better: lower
          before: [1046, 1045, 1046]
          after: [1084, 1079, 1089]
        - name: "F134's binary: shards' pins a MiB, traced"
          key: read-pins-per-mib-f134
          better: lower
          before: 2.42
          after: 36.89
        - name: "Today's build, purge delay 100 ms: device busy a MiB read, µs"
          key: read-busy-us-per-mib
          unit: µs
          better: lower
          before: [548.4, 540.8, 560.6]
          after: [530.9, 525.4, 534.9]
        - name: "Today's build, mimalloc's default purge delay: device busy a MiB read, µs"
          key: read-busy-us-per-mib-default-purge
          unit: µs
          better: lower
          before: [550.2, 534.6, 557.1]
          after: [523.6, 515.1, 533.2]
        - name: "Today's build, purge delay 100 ms: shards' pins a MiB, traced"
          key: read-pins-per-mib
          better: lower
          before: 0.2011
          after: 0.6056
  - id: "O172"
    title: "O172 A split partition under an overlay reads more than its page"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page"]
    description:
      why: "A sorted partition handed out part way still reads every archived record a page while an overlay lies over it, and every fragment over it a page, whatever its page's window."
      what: "A page inside such a partition reads only its window's records and the fragments that overlap them, overlay or not."
      details: "Decided with the user (2026-11-30): fragments' key spans kept in a bounded cache on each table's archive map by where each lies, never persisted; a page under an overlay may hold up to twice its bytes; the benchmark is the counts the tests assert. Found item 476 on the way, an overlay judged by its resident rows alone."
    acceptance:
      - integration: { text: "A scan in small pages reads an archived partition under a dense resident overlay about once, each row handed out once with its newest value", test: "shoal/tests/scan_pages.rs::a_partition_under_a_dense_overlay_reads_its_archive_about_once", status: met }
      - integration: { text: "A scan in small pages of a partition with fragments past its base reads its base once and each fragment at most twice, never once a page", test: "shoal/tests/scan_pages.rs::a_split_partition_reads_only_the_fragments_over_its_window", status: met }
      - integration: { text: "A page cut inside a partition under an overlay holds at most twice its bytes and a record and a step", test: "shoal/tests/scan_pages.rs::a_split_partition_holds_through_writes_and_a_restart", status: met }
      - unit: { text: "Parts clamped at a cut keep only rows at or before it, and a fragment span cache stays within its bounds", test: "shoal-core/src/server/tables/walk.rs::split_tests::parts_clamped_at_a_cut_keep_only_rows_at_or_before_it", status: met }
      - perf: { text: "A scan in pages of 64 KiB of a partition under a dense overlay reads at most 1.1 times its archive (overlay-archive-reads)", metric: overlay-archive-reads, at-most: 1.1 }
    performance:
      labels: ["0dc758a5", "O172"]
      note: "`scan_pages.rs`' rows in process on europa (2026-11-30): one shard, records of at most 64 KiB, the big group of 600 kibibyte rows archived across a start; the test binary of 0dc758a5 with the new rows against O172's. Bytes read are what the scan's reads took of their device's pace, over what a scan of whole pages read of the same table. A count, so one run each."
      metrics:
        - name: "A row in four written again, pages of 64 KiB: archive bytes read over the archive's"
          key: overlay-archive-reads
          better: lower
          before: 1.887
          after: 1.0
        - name: "Two fragments past its base, pages of 128 KiB, a node's first such scan: bytes read over the archive's"
          key: fragment-archive-reads
          better: lower
          before: 1.317
          after: 1.106
        - name: "The same once the fragments' spans are known"
          key: fragment-archive-reads-known
          better: lower
          before: 1.317
          after: 1.0
        - name: "Ten rows past its end, pages of 128 KiB: the largest page, KiB"
          key: overlay-largest-page-kib
          unit: KiB
          better: lower
          before: 632.0
          after: 188.6
  - id: "I476"
    title: "Item 476: a client's scan hands out whole, or refuses, a large partition under an overlay"
    status: done
    docs: ["../../../appendix/resolved/overlay-judged-with-its-archive.md"]
    description:
      why: "A scan page judged a planned overlay by its resident rows alone, so a large archived partition with a few rows over it was read whole and handed out in one page past its bytes, or refused ResponseTooLarge past half the scan budget."
      what: "A planned overlay is judged by its rows and its archive together, so such a partition is cut across pages by its archive's records and never refused for its size."
      details: "Found reading O172's code (2026-11-30) and fixed in the same node."
    acceptance:
      - integration: { text: "A small overlay over a large archived partition is cut by its archive's records, every row once and no page past twice its bytes", test: "shoal/tests/scan_pages.rs::a_partition_under_a_small_overlay_is_cut_by_its_archive", status: met }
      - integration: { text: "A partition under an overlay past half the scan budget is served in pages, never refused for its size", test: "shoal/tests/scan_pages.rs::a_partition_under_an_overlay_past_half_the_budget_is_served", status: met }
  - id: "I477"
    title: "Item 477: a scan at One reads nothing from a copy its row never waited for"
    status: done
    docs: ["../../../appendix/resolved/scan-row-waits-every-copy.md"]
    description:
      why: "Under the workspace's load `a_scan_at_one_never_shows_an_uncommitted_write`'s scan from any copy read no note at all, an assertion of what a scan answered, which passes alone; its row waits for the first note on node two alone."
      what: "The row waits for each write on every copy at `One` before it reads one it may be dealt, before it cuts the leader's appends and after the heal, holding node one behind on purpose and scanning until node one's copy has served one; no defect in the scan's dealing."
      details: "Found by O172's workspace run (2026-11-30). Not O172's code, since `Note` is an unsorted table that no page cuts. Reproduced (2026-12-13) by lagging node zero's link to node one over the first write: three runs of three, each a scan from followers served by node one's copy at the group's boundary 1, which `One` allows. The row's last scan met the same on its write after the heal, about one run in seven once the first wait was fixed (Resolved #477)."
    acceptance:
      - integration: { text: "The cause is established by reproducing it: with node one's appends lagged and the row's old wait on node two alone, a scan served by node one's copy reads no note", test: "shoal/tests/cluster_fixture.rs::a_scan_at_one_never_shows_an_uncommitted_write", status: met }
      - integration: { text: "The row waits for the first note on every copy at `One` before it cuts the leader's appends, and every scan, from followers, leaders and any copy, node one's among them, reads the committed note while the second write stays uncommitted, its message naming the node that served each page", test: "shoal/tests/cluster_fixture.rs::a_scan_at_one_never_shows_an_uncommitted_write", status: met }
      - integration: { text: "The row passes 40 runs alone in a row, and the workspace run after it", test: "shoal/tests/cluster_fixture.rs::a_scan_at_one_never_shows_an_uncommitted_write", status: met }
  - id: "I377"
    title: "Item 377: a resident row past half the scan budget refused"
    status: done
    docs: ["../../../appendix/resolved/resident-row-held-once.md"]
    description:
      why: "A page holds a resident or overlaid row about twice, so a row past half the scan budget is refused `ResponseTooLarge` and ends its table's scan, though its node admitted the row."
      what: "A row past a step's bytes is never copied by a page's fold, handed out where its step wrote it or its read put it, and every other part and record is let go as the fold passes it, so any row a node admits fits a page alone."
      details: "Decided with the user (2026-12-04): all the way, any row a node admits fits a page alone, measured in process as O168 was, a lab A/B only if the timing showed a cost (none did). A step takes a row past its bytes alone; the fold hands such a row out where it lies, a part's or a base record's, and lets every other part go as it passes it; an overlay draws its read and a record's room; O163's projection counts the parts once; a split overlaid page sets aside a lone first step its window does not reach and lets go of parts' rows past its cut. Still open: a lone row in a fragment is folded, and a partition spread past its records' count has records past the bound of many rows, drawn as made."
    acceptance:
      - unit: { text: "A piece ends before a row past its bytes unless the row is its first, so such a row is taken alone", test: "shoal-core/src/server/tables/partitions.rs::tests::a_row_past_a_pieces_bytes_is_taken_alone", status: met }
      - unit: { text: "A fold's room gives each part back as the fold passes it and keeps what it hands out as it lies, a part's or a record's", test: "shoal-core/src/server/tables/walk.rs::draws_tests::a_fold_room_gives_each_part_back_and_keeps_what_it_hands_out", status: met }
      - integration: { text: "A resident sorted row past half the scan budget, among small rows with a tombstone beside it, is served on a whole page, its peak within its page's bytes and a step's room", test: "shoal/tests/scan_edges.rs::a_resident_row_past_half_the_budget_is_served", status: met }
      - integration: { text: "An overlaid row past half the scan budget, an archived row under new rows or a new row over archived ones, is served, its peak within its page's bytes and a record's room", test: "shoal/tests/scan_edges.rs::an_overlaid_row_past_half_the_budget_is_served", status: met }
      - integration: { text: "A resident unsorted row past half the scan budget is served, held once", test: "shoal/tests/scan_edges.rs::an_unsorted_resident_row_past_half_the_budget_is_served", status: met }
      - integration: { text: "A sorted row past half the scan budget is served on a client's split pages, resident, archived under new rows and new over its archive, every row once with the value written last", test: "shoal/tests/scan_pages.rs::a_row_past_half_the_budget_is_served_on_split_pages", status: met }
      - integration: { text: "Every walk of a partition holding a lone row past a step, resident, archived, under new rows, hidden by a newer row and after a merge, hands out the rows a get reads, each lone row a piece of its own", test: "shoal/tests/bounded_records.rs::every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads", status: met }
      - integration: { text: "A resident partition or an overlay past the whole scan budget is still refused by name, after one encode step or before its archive is read (O163)", test: "shoal/tests/scan_edges.rs::a_resident_partition_past_the_budget_is_refused_at_its_first_step", status: met }
      - integration: { text: "A resident partition past half the scan budget, the old 1.5 MiB case under 2 MiB, is served, held about once", test: "shoal/tests/scan_edges.rs::a_resident_partition_past_half_the_budget_is_served", status: met }
      - perf: { text: "A page of a partition holding a lone row of 16 MiB draws at most 1.1 times its bytes, resident, under new rows, new over its archive or under a fragment (row-draw-x), and a page of one with none is no slower, its rounds' ranges overlapping (plain-page-ms, overlaid-page-ms)", metric: row-draw-x, at-most: 1.1 }
    performance:
      labels: ["e3d60152", "I377"]
      note: "`scan_edges`' `what_a_lone_row_draws` in release, in process on europa (2026-12-04): a partition of 4,096 kibibyte rows alone on a node of one shard off cores 0 to 7, a scan budget of 256 MiB, walked whole five times, with and without a lone row of 16 MiB; the release test binaries of e3d60152 and of the fix, each one codegen unit, ABBA twice. A peak is a count of bytes and repeated to the byte; a time is the median of four rounds, each the median of five pages, with the rounds' range. Placements: 1 resident, 2 archived under new rows, 3 new over its archive (with no lone row: archived, nothing over it), 4 under a fragment. Records in `shoal-spike-scan/results/i377/`."
      metrics:
        - name: "A page's peak draw over its partition's bytes, a lone row of 16 MiB among the rows"
          key: row-draw-x
          better: lower
          x: "placement"
          points: [[1, 2.0, 1.003], [2, 2.0, 1.049], [3, 2.0, 1.049], [4, 1.797, 1.05]]
        - name: "The same with no lone row"
          key: plain-draw-x
          better: lower
          x: "placement"
          points: [[1, 2.0, 1.014], [2, 1.999, 1.236], [3, 1.001, 1.001], [4, 1.24, 1.24]]
        - name: "A resident partition's page with a lone row, ms"
          key: lone-row-page-ms
          unit: ms
          better: lower
          before: [16.9, 16.5, 17.7]
          after: [3.9, 3.7, 4.0]
        - name: "A resident partition's page with none, ms"
          key: plain-page-ms
          unit: ms
          better: lower
          before: [2.7, 2.6, 2.8]
          after: [2.8, 2.5, 2.8]
        - name: "A partition under new rows, its page with none, ms"
          key: overlaid-page-ms
          unit: ms
          better: lower
          before: [22.1, 21.5, 23.0]
          after: [22.3, 22.1, 22.4]
        - name: "A resident page's merge cpu with a lone row, ms"
          key: lone-row-merge-cpu-ms
          unit: ms
          better: lower
          before: [11.94, 9.53, 14.25]
          after: [1.32, 1.31, 1.36]
  - id: "I481"
    title: "Item 481: a lone row in a fragment held twice"
    status: done
    docs: ["../../../appendix/resolved/fragment-row-held-once.md"]
    description:
      why: "A fragment is held to its fold's end and its rows written again into the page's pieces, so a row past a step's bytes in a fragment is held twice and, past half the scan budget, refused `ResponseTooLarge`."
      what: "A fragment of one live row past a step's bytes is handed out where it lies, as a base record's lone row is, so its page holds it once; where a page's fold room could never fit its budget, it draws room leaving out every fragment of a step or more, so such a row is served."
      details: "Found by I377's fix (2026-12-04), by reading the source; reproduced (2026-12-15): a row of 1.8 MB in a fragment under 3 MiB refused needing 3,880,296 bytes, 3,882,584 under new rows, and an 800 KB one on split pages 1,877,912 of 1.25 MiB. Found while planning: a fragment never counts past the record bound (1 MiB by default) and the scan floor is 64 MiB by default, so the refusal needs a record bound past half the budget; at the defaults the row was copied and held twice, never refused. Decided with the user (2026-12-15): draw as today, and only where that room and the partition's own hold could never fit the whole budget draw the least, every fragment of a step or more left out, the fold drawing what it makes past it; no release measurement, the tests' peak bounds the evidence. Still open: a lone row's fragment within the budget is still drawn twice ahead, though held once."
    acceptance:
      - unit: { text: "A fold's room ahead names its most and its least, the least leaving out every fragment of a step or more, and a page draws the least only where the most and its own reads could never fit the budget", test: "shoal-core/src/server/tables/walk.rs::draws_tests::a_fold_room_falls_back_to_its_least_only_past_the_budget", status: met }
      - unit: { text: "A fold's room keeps a fragment it hands out where it lies as that piece's, never given back", test: "shoal-core/src/server/tables/walk.rs::draws_tests::a_fold_room_keeps_a_fragment_it_hands_out", status: met }
      - integration: { text: "A lone row past half the scan budget in a fragment is served whole, over an archived partition and under new rows written over it, each page's peak within its bytes and a lone row's room, the row a piece of its own", test: "shoal/tests/scan_edges.rs::a_lone_row_in_a_fragment_past_half_the_budget_is_served", status: met }
      - integration: { text: "A lone row past half the scan budget in a fragment is served on a client's split pages, every row once", test: "shoal/tests/scan_pages.rs::a_lone_row_in_a_fragment_is_served_on_split_pages", status: met }
      - integration: { text: "A fragment of many rows past half the scan budget is still refused by name, and its budget's use returns to nothing", test: "shoal/tests/scan_edges.rs::a_fragment_of_many_rows_past_the_budget_is_refused_by_name", status: met }
  - id: "I482"
    title: "Item 482: two standalone updates past the row bound together"
    status: done
    docs: ["../../../appendix/resolved/updates-judged-in-turn.md"]
    description:
      why: "A standalone node was read as judging an update against its row before logging it and applying it after the log's await, so two updates of one row judged during one backpressured await could together leave a row past its row bound."
      what: "Item 482 is closed as no defect, since a shard handles one message at a time and a standalone write holds its partition through its commit's await. A second update is judged against the row the first left, and a test pins it."
      details: "Found by I378's fix (2026-12-04), by reading the source; not reproduced. Closed (2026-12-17) by reading the source: the shard's loop awaits each message whole (`handle_query` then `execute_query` then `tables.handle`, all `&mut self`), the shard owns its tables and a table its partitions with no Rc, RefCell or raw pointer, and unsorted `update` holds its `&mut MaybeLoaded`, sorted `update` its row's `&mut`, across `storage.commit(..).await`. So nothing reaches the partition between the judgment and the apply; F164's \"another write may land during the log's await\" was the same misreading. A test of sixteen updates sent together passed on the tree as filed. No engine change: the comments in `insert`, `update` and `put_row_over`, F164's page and #378's Still open corrected."
    acceptance:
      - integration: { text: "Updates of one row sent together, each within the row bound alone and past it together, are judged in turn: exactly one is applied and the other refused `RowTooLarge`, sorted and unsorted, and each row is served by a scan of its archive after a restart", test: "shoal/tests/row_bound.rs::updates_of_one_row_in_flight_together_are_judged_in_turn", status: met }
  - id: "I378"
    title: "Item 378: a row past its node's body bound refusable"
    status: done
    docs: ["../../../appendix/resolved/update-row-bound.md"]
    description:
      why: "A node floors its scan budget at its request body bound, but a row an update grew, or one written through a peer of a larger frame, can pass it and be refused."
      what: "Every row a node holds fits its scan budget's floor, by a bound on a row's archived size checked at every update, the same on every copy, and one frame for every member of a cluster."
      details: "Decided with the user (2026-12-04), replacing F135's nothing on the write path for updates: every update is bounded at its apply against the node's row bound (a cluster node's frame, a standalone node's body bound), refused `RowTooLarge` when the row it leaves is past the bound and larger than before; a cluster's update carries the bound in a boxed intent once wire 25 is activated, so every copy and every fold judges it alike. The row is measured by a counting pass whose count is order-independent. Every peer link refuses a peer naming another `max_frame_bytes`, and a cluster node floors at its frame. Measured in process (8 ns an update at any width) and by a lab A/B on titan with a scratch update driver (no difference). Found item 482."
    acceptance:
      - unit: { text: "A row's measure is at least its archive's length and the same whatever order a hash map in it was filled in", test: "shoal-proto/src/shared/traits/measure.rs::tests::a_rows_measure_bounds_its_archive_whatever_its_order", status: met }
      - unit: { text: "`swap_update` leaves the row and the update as they were", test: "shoal-core/src/server/tables/partitions.rs::tests::an_update_is_held_to_its_bound_by_the_row_it_leaves", status: met }
      - unit: { text: "A cluster node's largest row is its frame even under a smaller body bound; a standalone node's is its body bound", test: "shoal-core/src/server/conf.rs::tests::a_scan_budget_is_at_least_the_largest_row_a_node_admits", status: met }
      - unit: { text: "A peer naming another frame is refused by name, on either end of the handshake", test: "shoal-core/src/server/peer/tests.rs::a_peer_naming_another_frame_is_refused", status: met }
      - integration: { text: "A standalone update that would take a row past its node's row bound is refused `RowTooLarge`, its row untouched, and the row is served by a scan after a restart and eviction, sorted and unsorted", test: "shoal/tests/row_bound.rs::an_update_past_the_row_bound_is_refused_by_name", status: met }
      - integration: { text: "On a cluster an update past the bound is applied below wire 25 and refused past it, an update that leaves an oversized row no larger is applied, and a refused update is still absent after a restart", test: "shoal/tests/row_bound.rs::a_clusters_update_is_bounded_only_past_its_wire", status: met }
      - integration: { text: "A conditional update whose condition holds is refused by the bound", test: "shoal/tests/row_bound.rs::a_conditional_update_past_the_bound_is_refused", status: met }
      - integration: { text: "On a cluster of three an update past the bound is refused on every copy alike", test: "shoal/tests/cluster_fixture.rs::an_update_past_the_row_bound_is_refused_on_every_copy", status: met }
      - integration: { text: "A member restarted naming another frame has its links refused by name", test: "shoal/tests/cluster_fixture.rs::a_member_naming_another_frame_is_refused_its_links", status: met }
      - kind: performance
        text: "An update's rate on titan at 1 KiB stays within the before side's range, at least its least round's 1,764 a second"
        metric: update-rate
        at-least: 1764
    performance:
      labels: ["95863904", "021fbd8c"]
      note: "titan (Zen1, kernel 7.0.0-44), governor `performance`, its tmdb node stopped: a standalone node of two shards on cpus 2 and 4 in process with a lab branch's driver, its client on 6 and 7, `/opt/shoal` wiped before each run; 10,000 rows at a width, then 20 s of 16 writers updating them in turn; four rounds a side, alternating which runs first. `[median, least, greatest]` over the rounds; no pair of ranges is disjoint. The judgment alone, in process on europa (release, one codegen unit, cpu 8, median of 201 rounds of a thousand steps), is the after side of the last metric: it did not exist before. Records in `shoal-spike-scan/results/i378/` and `../shoal-benchmarks/shoal-spike-scan/results/i378/`."
      metrics:
        - name: "Updates a second at 1 KiB, 16 writers"
          key: update-rate
          better: higher
          before: [1974, 1764, 2147]
          after: [2008, 1751, 2118]
        - name: "Update p50 at 1 KiB, µs"
          key: update-p50
          unit: µs
          better: lower
          before: [7259, 7121, 7544]
          after: [7247, 7002, 7586]
        - name: "Update p99 at 1 KiB, µs"
          key: update-p99
          unit: µs
          better: lower
          before: [19174, 15466, 23777]
          after: [18638, 15291, 22953]
        - name: "Updates a second by value width"
          key: update-rate-by-width
          better: higher
          x: "width (bytes)"
          points: [[64, 2133, 2130], [1024, 1974, 2008], [16384, 757, 757]]
        - name: "The judgment of one update by row width, ns"
          key: row-judgment-ns
          unit: ns
          better: lower
          x: "row width (bytes)"
          points: [[100, null, 7.9], [1024, null, 8.3], [65536, null, 8.1], [16777216, null, 7.9]]
  - id: "I483"
    title: "Item 483: an upgrade's wait takes a node's own lag of none for caught up"
    status: done
    needs: ["I379"]
    docs: ["../../../appendix/resolved/upgrade-judged-against-the-others.md"]
    description:
      why: "shoaladm's upgrade, rollback and reconfigure move to the next node once a restarted node reports no lag of its own, which a node behind reads until each of its groups' leaders reaches it."
      what: "The rolling wait judges a restarted node by its copies' applied index against what the other members' copies committed a poll before, through the bench's catch-up judgment (`cluster::catchup::Judge`), and moves on after two polls in a row at none; the node's own `lag_max` is no longer read."
      details: "Found by I379's fix (2026-12-04), by reading the source. Reproduced (2026-12-17) by a unit test against the unfixed tree: a node at 10,000 applied of 10,000 committed, the others at 60,000, read as caught up. A copy's `committed` is the leader's commit as last sent to it, so `upgrade::caught_up`'s `lag_max == 0` passed a node not yet reached, and under steady writes could revert a healthy one. Built: the bench's loop became `Judge` (`sample` reads every other member then the node, `judge` is the pure step), the admin read moved to `crate::cluster::read`, `behind` judges a node whose groups live on it alone with no other read (a one-node deployment), `caught_up` takes the judged gap in place of `lag_max`, and `restart_and_wait` dials every other member once all are up (`Deployment::others_as_admin`) and holds for two polls in a row (`HELD_POLLS`). Fixed in a1829703. On the lab (2026-12-17, rw50 at 16 a bundle on a side cluster, titan stopped 25 to 29 s and started again by each side's `reconfigure --force titan`, two rounds a side): the fix first judged titan 59,609 and 24,882 behind and let it go 72.0 s and 22.9 s after its restart, under load; the build before did not move on while titan was behind, but its wait on titan's own lag let titan go 68.6 s and 97.2 s after the restart, the second 15.0 s after the load ended, the steady-load half of the item. The early move on was not reproduced on the lab, so the fifth criterion is unmet as written; it stands on the source and the unit test. A bare restart kept titan down about 4 s and left nothing to judge. Found on the way: item 494, every round's load stalled while leads were handed back to titan as it still applied. Its lab record is `shoal-spike-scan/results/i483/`."
    acceptance:
      - unit: "A node with no lag of its own, behind the others' commit, is not caught up"
        status: met
        test: "shoaladm/src/deploy/upgrade.rs::tests::a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up"
      - unit: "The wait moves on only after two polls in a row at none"
        status: met
        test: "shoaladm/src/deploy/upgrade.rs::tests::the_wait_moves_on_after_two_polls_in_a_row_at_none"
      - unit: "The judgment is against the others' reads of the poll before"
        status: met
        test: "shoaladm/src/cluster/catchup.rs::tests::a_judge_reads_the_node_against_the_poll_before"
      - unit: "A node whose groups live on it alone is judged with no other read"
        status: met
        test: "shoaladm/src/cluster/catchup.rs::tests::a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read"
      - integration: "On the lab under rw50, the fixed wait holds a restarted titan until it is judged at none, where the build before moved on while it was behind"
        status: unmet
        test: "shoal-spike-scan/results/i483/README.md (lab run, 2026-12-17)"
  - id: "I494"
    title: "Item 494: a restarted member handed its leads back while it still applies"
    docs: ["../../../appendix/known-issues.md#494-a-restarted-member-is-handed-its-leads-back-while-it-still-applies-its-backlog-and-the-load-stalls"]
    description:
      why: "The lead balancer hands a group back to its preferred voter once that voter's matched log is within `BALANCE_LAG` of the leader's, and `MayLead` answers only for the disk and the links, so a member restarted behind is handed its leads while it still applies tens of thousands of entries, and the group's writes, and a closed-loop client's whole load, wait behind its backlog."
      what: "A lead is handed back only to a voter whose copy has applied what it was told committed, within `BALANCE_LAG`, so a returning member takes its leads once it has caught up."
      details: "Found by I483's lab run (2026-12-17), by reading the source (`groups.rs`, the balancer and the `MayLead` answer) and on the lab; not reproduced by a test. In every round that stopped titan 25 to 29 s under rw50 at 16 a bundle, the load fell under 2,000 inserts a second, often to none, for 2 to 23 s, each stall beginning within a second of europa handing titan a lead; in the fixed wait's rounds the stall ended 2 to 5 s before titan was judged at none. Which hand-back held which writes was not established. Fix direction: `MayLead` answers no while a copy's applied is more than `BALANCE_LAG` short of its commit, or the leader asks the existing `Applied` read (F45); confirm first by logging a stalled group's leader and its applied against its commit."
  - id: "I379"
    title: "Item 379: a bench's restart timed on a survivor"
    status: done
    docs: ["../../../appendix/resolved/bench-catch-up-on-the-victim.md"]
    description:
      why: "A bench's kill or stop event times the victim's catch-up by polling a member that stayed up, whose own lag is near zero, so `converged_ms` says only when the members saw the victim up."
      what: "The event times its catch-up on the restarted node itself, judging each of its copies' applied index against what the other members' copies had committed a poll before, so a capture's `converged_ms` says when the victim's groups caught up."
      details: "Decided with the user (2026-12-04): item 209 is the same defect and is resolved with it. A copy's `committed` is the leader's commit as last sent to it, so the victim's own `lag_max` reads zero until each leader reaches it and is rarely zero twice under steady writes; the victim's applied index per group is judged against the largest `committed` the other members' copies reported a poll before, since a member's read is its shards' last report, up to a 500 ms detector tick old. `upgrade::caught_up` has the same weakness and is filed as item 483 (I483), not fixed here. On the lab (2026-12-05, rw50 at 16 a bundle, titan killed for 15 s, two runs a side): the build before (6dd260ce) marked converged 1.0 s and 4.0 s after the restart on a survivor's lag of 0 to 56; the fix as first committed (e3c058ed), judging against the others' reads of the same poll, saw titan 46,588 and 45,466 behind at 1.5 s but then 30 to 1,800 short under load from the reads' age, converging only when the inserts ran out; the fix as kept (5db0e6ec) saw titan 44,393 and 31,161 behind and marked converged 6.8 s and 5.5 s after the restart, under load. The fourth criterion said the build before marks within about 2 s; its second run marked at 4.0 s, so it was reworded to what it is for. Its lab record is `shoal-spike-scan/results/i379/`."
    acceptance:
      - unit: "A returning node is judged behind by the most entries any of its copies applied short of what the other members' copies reported committed, and caught up at none"
        status: met
        test: "shoaladm/src/cluster/catchup.rs::tests::behind_by_the_gap_to_the_others_commit"
      - unit: "A node is never judged caught up while a group the other members say it hosts is missing from its report, starting, not up or installing"
        status: met
        test: "shoaladm/src/cluster/catchup.rs::tests::a_group_it_should_host_and_does_not_report_is_unjudged"
      - unit: "A group whose copies elsewhere did not answer leaves the node unjudged, and a group with no copy elsewhere is judged by its own commit"
        status: met
        test: "shoaladm/src/cluster/catchup.rs::tests::a_group_no_other_copy_answered_is_unjudged"
      - feature: "On the lab, the fixed build's `converged` mark lands when titan's samples fall to none, where the build before marks it while titan is still tens of thousands of entries behind"
        status: met
        test: "shoal-spike-scan/results/i379/README.md (lab run, 2026-12-05)"
  - id: "I381"
    title: "Item 381: a get that named no key was never answered"
    status: done
    docs: ["../../../appendix/resolved/empty-get-refused.md"]
    description:
      why: "A get naming no key routed to no shard, so nothing answered it and no deadline expired it, and its client waited without end."
      what: "A coordinator refuses a query that routes to no shard `InvalidRequest`, saying a table is read whole only by a scan, and the rest of its bundle is answered as before."
  - id: "I382"
    title: "Item 382: a scan in rows held its shard for the rows it dropped"
    status: done
    docs: ["../../../appendix/resolved/dropped-rows-stepped.md"]
    description:
      why: "A scan in rows told its shard's steps only of the rows its filter kept, so a filter that kept little read a whole tablet page on the shard's thread without yielding."
      what: "Every row read counts toward its page's steps, kept or not, and a row held to a filter offers the core up, so dropped rows yield the shard as kept rows do."
  - id: "I383"
    title: "Item 383: a page given up for no progress was never answered"
    status: done
    docs: ["../../../appendix/resolved/stalled-page-answered.md"]
    description:
      why: "A page given up for no progress was flagged on its watch as if cancelled, so its own `Timeout` refusal was dropped and its client heard nothing until its driver's own wait ran out."
      what: "A page's watch tells a cancel or an ended connection apart from a waiter giving up, so a page given up for no progress is answered `Timeout` once, under its id."
  - id: "I384"
    title: "Item 384: a scan's patience counted its caller's own pauses"
    status: done
    docs: ["../../../appendix/resolved/scan-patience-counts-its-own-wait.md"]
    description:
      why: "A scan's patience counted from its last progress, so a caller who paused between pages longer than it, as shoalctl's paging does, had the scan end at the next retriable refusal."
      what: "Patience counts from a page's last progress or the caller's last wait for a page, whichever is later, so a caller's own pauses never end a scan."
  - id: "I385"
    title: "Item 385: a page looking for its position read past its work"
    status: done
    docs: ["../../../appendix/resolved/position-search-bounded.md"]
    description:
      why: "A page whose position's hint could not be trusted read its sorted partition from the first record to find where to go on, counting none of it as work and checking no deadline."
      what: "Records passed over count as the page's work, and a page that reaches its work ends with a position marked as searching, so the next page looks on from where it got to."
  - id: "O173"
    title: "O173 A record validated up to three times on a page that cuts it"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it"]
    description:
      why: "A page that cuts a sorted partition validates a record up to three times, and once more in rows, each a run on the shard of up to a record that never yields."
      what: "A record's first look validates it once and keeps the type it validated as, and its sort keys' span beside it, so every later look reads it where it lies; a resident record is validated by no walk."
      details: "Applied 2026-12-02. A `RecordBytes` keeps what validating it found, the archived type's `TypeId` and its root (`RecordBytes::check`, the only setter, which validates first; no constructor sets it and a copy keeps none). Tables read a record through a `Look`; a fold over pieces takes a kept record with no validation (`ValidatedArchive::from_record`); the rows, aggregate and listing encoders read a piece by `archived::<R::Partition>()`, one type with the table's since the engine's partitions archive as shoal-proto's layouts. A resident archive's records are shared keeping their load's validation (`SharedRecord`) only where a clone of its bytes is a handle to the same buffer (`SharedBytes`). `walk_edge` is gone: a record's span is learned by its first look and kept for the cut. Every validation on a walk's path is counted (`ScanFigures::validated`), added first, by which it was reproduced: on the tree before, an archived cut partition validated 14 records for the 10 it read and a resident one 18 where it need validate none. Measured in process only, as decided with the user (x19-lab.sh has no huge leg); the record is `shoal-spike-scan/results/o173/README.md`, every prediction held, one only just."
    performance:
      labels: ["The commit before", "O173"]
      metrics:
        - { name: "a scan in rows of a 64 MiB sorted partition cut at every page, from its archive, the shard's cpu a row, ns", key: "cut-rows-cpu-ns-archived", unit: "ns", better: lower, before: [344.2, 336.9, 349.2], after: [308.6, 301.8, 311.8] }
        - { name: "the same scan's bytes validated a run, MB", key: "cut-validated-bytes-archived", unit: "MB", better: lower, before: 171.93, after: 69.04 }
        - { name: "a scan in partitions of it from its archive, the shard's cpu a row, ns", key: "cut-partitions-cpu-ns-archived", unit: "ns", better: lower, before: [246.0, 243.0, 250.2], after: [236.5, 232.7, 238.3] }
        - { name: "a scan in rows of it held in memory as its archive's records, the shard's cpu a row, ns", key: "cut-rows-cpu-ns-resident", unit: "ns", better: lower, before: [191.6, 190.5, 192.9], after: [156.7, 153.4, 158.1] }
        - { name: "a scan in partitions of it held in memory, the shard's cpu a row, ns", key: "cut-partitions-cpu-ns-resident", unit: "ns", better: lower, before: [117.4, 117.1, 117.6], after: [70.4, 70.2, 70.7] }
        - { name: "the records a scan in partitions of it held in memory validated a run", key: "cut-validated-records-resident", better: lower, before: 134, after: 0 }
      note: "In process on europa, release: `what_a_cut_partition_costs` (scan_pages.rs), one shard on cpu 8, 65,536 rows of a kibibyte in 68 records at the default bound, scanned whole at a page's default bounds so every page cuts it; the client on 12 to 14, storage on the Optane, its tmdb node stopped. `eb9815ee` against `ff4de637`, four rounds a side (A B B A B A A B), a round's figure its median of three runs. Archived wall time is its device's pace, 660.6 ms on both sides; resident partitions' 7.70 ms to 4.63. `where_a_scans_cpu_lands` beside it: archived ways' validated bytes a row 2,144 to 1,072, their tasks' cpu a row 14 to 32% less, no way slower. Each figure `[median, lo, hi]` (2026-12-02)."
    acceptance:
      - unit: { text: "A record validated as an archived type keeps that, and a later look as that type reads it where it lies with no validation; a look as another type, a copy of a record held in its own bytes, and bytes that failed are each validated again", test: "shoal-core/src/server/tables/partitions.rs::tests::a_record_validated_once_is_read_as_its_type_without_validating", status: met }
      - unit: { text: "A resident record shared from its validated archive, and a kept record a fold over pieces takes (`ValidatedArchive::from_record`), are read by every look with no validation", test: "shoal-core/src/server/tables/partitions.rs::tests::a_shared_or_kept_record_is_never_validated_again", status: met }
      - integration: { text: "A sorted partition cut across pages from its archive, in rows and in partitions, has each record the scan reads validated once: the node's validations equal its archive reads of records, and every row is handed out once", test: "shoal/tests/scan_pages.rs::a_cut_partition_validates_no_record_its_reads_verified", status: met }
      - integration: { text: "The same partition cut across pages while resident as its archive's records is validated by no walk or fold, and a page in rows validates each copy it hands out once", test: "shoal/tests/scan_pages.rs::a_resident_cut_partition_is_validated_only_as_its_copies", status: met }
      - performance: { text: "In process, a scan in rows of a 64 MiB sorted partition cut across pages from its archive costs the node's threads less cpu a row than the commit before, the ranges disjoint: at most side A's least (cut-rows-cpu-ns-archived)", metric: "cut-rows-cpu-ns-archived", at-most: 336.9 }
      - performance: { text: "Its validated bytes a run fall to its bytes read, 69.04 MB (cut-validated-bytes-archived)", metric: "cut-validated-bytes-archived", at-most: 69.04 }
      - performance: { text: "No way of `where_a_scans_cpu_lands` is slower than the commit before beyond its ranges", test: "shoal/tests/scan_cpu.rs::where_a_scans_cpu_lands", status: met }
  - id: "O174"
    title: "O174 A loop round trip for every tablet of a page"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything"]
    description:
      why: "A scan's page reads each tablet as a walk page of its own, a round trip of its shard's loop, so beside a busy foreground a thinly spread table takes pages of a few rows."
      what: "A capture step of a page's tablet also captures up to 16 of its next small tablets, kept on the shard, so each of their walks starts its reads with no step of the loop's second inbox."
      details: "Decided with the user (2026-12-02): captures only, measured in process on europa as O173 and O186 were, and applied only by a rule set before either side runs. A resident tablet still takes its encode step, so a resident sparse table gains about two times on a busy loop where an archived one gains up to the run; encoding a small tablet's partitions in its capture step is filed apart as O205, with the measured split. **Applied** (2026-12-03) as decided with the user after the rule's third clause failed: the foreground's get p99 while the archived busy scan ran rose 1.41 times. A second A/B placed it: the same scan work, 0.72 times the shard's cpu, ran in a sixteenth of the time, no step or poll past 100 µs, and over one 6 s window holding the scan the foreground's p99 was 0.986 times, disjoint. The record is `shoal-spike-scan/results/o174/README.md`."
    performance:
      labels: ["The commit before", "O174"]
      metrics:
        - { name: "an archived scan of one row in each of 256 tablets beside a busy loop, seconds", key: "sparse-scan-seconds-archived-busy", unit: "s", better: lower, before: [2.5624, 2.5623, 2.5625], after: [0.1601, 0.16, 0.1601] }
        - { name: "a resident scan of the same beside a busy loop, seconds", key: "sparse-scan-seconds-resident-busy", unit: "s", better: lower, before: [5.1233, 5.1224, 5.1235], after: [2.7214, 2.7212, 2.7216] }
        - { name: "an archived scan of the same on an idle loop, seconds", key: "sparse-scan-seconds-archived-idle", unit: "s", better: lower, before: [0.0535, 0.0533, 0.0545], after: [0.0539, 0.0521, 0.0554] }
        - { name: "a resident scan of the same on an idle loop, seconds", key: "sparse-scan-seconds-resident-idle", unit: "s", better: lower, before: [0.0027, 0.0027, 0.0028], after: [0.0024, 0.0024, 0.0025] }
        - { name: "a sparse scan's capture steps, of 256 tablets", key: "sparse-scan-capture-steps", better: lower, before: 256, after: 16 }
        - { name: "the foreground's get p99 while the archived busy scan ran, µs", key: "sparse-scan-foreground-p99-archived-busy", unit: "µs", better: lower, before: [63.6, 63.4, 63.8], after: [89.3, 80.0, 89.6] }
        - { name: "the foreground's get p99 over a 6 s window holding the archived busy scan, µs", key: "sparse-scan-foreground-p99-window-archived-busy", unit: "µs", better: lower, before: [61.7, 61.5, 61.8], after: [60.8, 60.4, 61.0] }
        - { name: "the archived busy scan's own cpu on its shard, ms", key: "sparse-scan-cpu-ms-archived-busy", unit: "ms", better: lower, before: [4.6, 4.4, 4.64], after: [3.32, 3.26, 3.42] }
      note: "`what_a_sparse_scan_costs` (shoal/tests/scan_pages.rs, ignored): an unsorted table of one row in each of 256 tablets, scanned whole in partitions, resident then archived, on an idle loop and beside a busy one (`faults::force_idle_steps` beside four gets in flight). In process on europa, release, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. `6813df03` against `13e7d83d`, four rounds a side A B B A B A A B, a round's figure its median of three runs; each figure `[median, lo, hi]` over the rounds. The window, the scan's cpu and the control (the foreground alone, p99 60.0 to 60.5 µs) are from a second A/B of the same sides with the harness's diagnosis (`b030d78b`) applied to both (2026-12-02 and 03)."
    acceptance:
      - integration: { text: "A scan of many small tablets, resident and archived, in partitions, in rows and as a count, hands out every row once in key order, and takes at most a quarter as many capture steps as tablets it reads", test: "shoal/tests/scan_pages.rs::small_tablets_are_captured_several_to_a_step", status: met }
      - integration: { text: "Every tablet captured ahead is read or dropped once its page is answered (ahead equals ahead_read plus ahead_dropped), a page that ended at its rows on its first tablet or was abandoned included", test: "shoal/tests/scan_pages.rs::a_page_leaves_no_capture_ahead_once_answered", status: met }
      - integration: { text: "A tablet a walk refusal names is never captured ahead, and is refused by name while the page goes on as before", test: "shoal/tests/scan_pages.rs::a_refused_tablet_is_never_captured_ahead", status: met }
      - unit: { text: "A capture ahead is used only while its copy (group, installs, boundary), its floor and its kind still match the walk that asks it, and is dropped otherwise", test: "shoal-core/src/server/shard/walk.rs::tests::a_capture_ahead_answers_only_the_walk_it_was_taken_for", status: met }
      - unit: { text: "A captured page's bounds are only ever lowered, and a page lowered to a smaller limit ends at it", test: "shoal-core/src/server/tables/walk/reads.rs::tests::a_lowered_page_ends_at_its_lower_bound_and_is_never_raised", status: met }
      - unit: { text: "A warmed run of AHEAD_TABLETS small captures allocates nothing on the loop, and a capture with no resident partition takes no kept deque", test: "shoal-core/src/server/tables/walk.rs::capture_tests::a_warmed_run_of_small_captures_allocates_nothing", status: met }
      - performance: { text: "In process, an archived scan of a sparse table beside a busy loop is faster than the commit before, the ranges disjoint: at most side A's least (sparse-scan-seconds-archived-busy)", metric: "sparse-scan-seconds-archived-busy", at-most: 2.5623 }
      - performance: { text: "The same scan on an idle loop is no slower than the commit before beyond its range: at most side A's greatest (sparse-scan-seconds-archived-idle)", metric: "sparse-scan-seconds-archived-idle", at-most: 0.0545 }
      - performance: { text: "No capture step past 100 µs on its own cpu, nor any step, merge, reader or task poll past 100 µs, more than the commit before in any way", test: "shoal/tests/scan_pages.rs::what_a_sparse_scan_costs", status: met }
      - performance: { text: "The foreground's get p99 while the archived busy scan runs is no worse than the commit before, as the rule was written: at most side A's greatest (sparse-scan-foreground-p99-archived-busy). Unmet, 1.41 times; over a 6 s window holding the same scan it was 0.986 times, disjoint (sparse-scan-foreground-p99-window-archived-busy)", metric: "sparse-scan-foreground-p99-archived-busy", at-most: 63.8 }
  - id: "O175"
    title: "O175 A body in partitions allocates twice a partition"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part"]
    description:
      why: "A page's body in partitions makes two small allocations a partition for its parts, and its writer finds each data frame's first part by a search from the range's first, quadratic in its parts."
      what: "A body's range is its roots where the walk left them between slices of one buffer of heads and padding, holding its page's holds itself, so it allocates nothing a partition, and the writer keeps a cursor across its windows, so cutting it into frames is linear in its parts."
      details: "Decided with the user (2026-12-03): every allocation a partition is cut, not only the heads (a root's owner too, the range holding the page's holds as item 430's empty answer already did), and measured in process on europa as O173 and O174 were, by a rule set before either side runs. **Applied** (2026-12-03), both clauses of the rule held: a resident scan of 64 B one-row partitions at the largest page spent 0.898 times its shard's cpu a row, disjoint, every scan in partitions spent less, and no way was slower beyond its ranges. A scan in partitions still costs its shard more than one in rows outside its counted parts, filed as O206. The record is `shoal-spike-scan/results/o175/README.md`."
    performance:
      labels: ["The commit before", "O175"]
      metrics:
        - { name: "a resident scan in partitions of 64 B one-row partitions at the largest page, the shard's cpu, ns a row", key: "body-partitions-cpu-small-resident-max", unit: "ns", better: lower, before: [1261.5, 1245.4, 1301.7], after: [1133.2, 1125.0, 1140.3] }
        - { name: "the same at a page's default bounds, ns a row", key: "body-partitions-cpu-small-resident-default", unit: "ns", better: lower, before: [1336.6, 1320.6, 1356.1], after: [1230.0, 1225.6, 1235.1] }
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, ns a row", key: "body-partitions-cpu-kib-resident-max", unit: "ns", better: lower, before: [1808.4, 1780.4, 1854.3], after: [1704.6, 1694.4, 1711.9] }
        - { name: "the same at a page's default bounds, ns a row", key: "body-partitions-cpu-kib-resident-default", unit: "ns", better: lower, before: [1651.1, 1631.0, 1664.5], after: [1567.1, 1564.2, 1573.8] }
        - { name: "an archived scan in partitions of 64 B one-row partitions at the largest page, ns a row", key: "body-partitions-cpu-small-archived-max", unit: "ns", better: lower, before: [2152.2, 2138.1, 2177.9], after: [2027.9, 2026.9, 2036.6] }
        - { name: "an archived scan in partitions of kibibyte one-row partitions at the largest page, ns a row", key: "body-partitions-cpu-kib-archived-max", unit: "ns", better: lower, before: [5343.6, 5297.6, 5387.6], after: [5255.3, 5231.6, 5265.6] }
        - { name: "the control, a resident scan in rows of 64 B rows at the largest page, ns a row", key: "body-rows-cpu-small-resident-max", unit: "ns", better: lower, before: [1066.3, 1051.0, 1076.0], after: [1051.2, 1048.2, 1055.6] }
        - { name: "the control, a resident scan in rows of kibibyte rows at the largest page, ns a row", key: "body-rows-cpu-kib-resident-max", unit: "ns", better: lower, before: [1507.1, 1480.2, 1533.5], after: [1521.2, 1508.8, 1525.7] }
        - { name: "a body's range of 1,000 one-row partitions, allocations", key: "body-range-allocations-1000", better: lower, before: 2012, after: 5 }
      note: "`what_a_body_in_partitions_costs` (shoal/tests/scan_cpu.rs, ignored): 200,000 unsorted items one a partition, of a kibibyte and of 64 bytes, each scanned whole through the client in rows at the largest page (10,000 rows, 4 MiB) and in partitions at the default and the largest, resident then archived. The shard's cpu is its thread's, its connection's writer's included. In process on europa, release, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. `3bdfb1bf` against `67f1ed0a`, four rounds a side A B B A B A A B, a round's figure its median of three runs by the shard's cpu; each figure `[median, lo, hi]` over the rounds (2026-12-03). The allocations are `a_bodys_range_allocates_nothing_a_partition`'s count, the same 5 for 10,000 partitions."
    acceptance:
      - unit: { text: "A body's range of 1,000 and of 10,000 one-row partitions, read and of their own, makes the same few allocations (at most 5), is at most 2N+1 parts, its gaps slices of one buffer and its roots the walk's own bytes", test: "shoal-core/src/server/tables/walk/body.rs::tests::a_bodys_range_allocates_nothing_a_partition", status: met }
      - unit: { text: "Windows cut in order leave the range's cursor on each window's first part, and every window, in order, backward or repeated, is the bytes the range stands for", test: "shoal-core/src/server/objects/range.rs::tests::windows_in_order_step_over_each_part_once", status: met }
      - unit: { text: "A body's range, in partitions with pieces and in rows, is its bytes at frames of 4 KiB to 1 MiB, and holds its page's draw until it is dropped", test: "shoal-core/src/server/tables/walk/body.rs::tests::a_bodys_range_is_its_bytes_and_holds_its_draw", status: met }
      - integration: { text: "A scan in partitions and in rows across many data frames hands out every row once, no frame past SCAN_DATA_FRAME_BYTES", test: "shoal/tests/scans.rs::a_scan_frame_under_ktls_is_written_in_pieces", status: met }
      - integration: { text: "A page's answer holds its draw and its place among its connection's pages until it is written, an empty one too (items 380 and 430)", test: "shoal/tests/scan_frames.rs::an_empty_answer_holds_its_place_until_it_is_written", status: met }
      - performance: { text: "In process, the shard's cpu a row of a resident scan in partitions at the largest page of 64 B one-row partitions is lower than the commit before, the ranges disjoint: at most side A's least (body-partitions-cpu-small-resident-max)", metric: "body-partitions-cpu-small-resident-max", at-most: 1245.4 }
      - performance: { text: "No way of the harness, rows or partitions, resident or archived, is slower than the commit before beyond its ranges, by its shard's cpu a row or its wall time", test: "shoal/tests/scan_cpu.rs::what_a_body_in_partitions_costs", status: met }
  - id: "O176"
    title: "O176 A scan's spec copied a page and read again a tablet"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet"]
    description:
      why: "A scan's spec, up to 64 KiB, is copied into every page's frame and the page's ask, and validated and deserialized at admission and again for every tablet whose rows it writes."
      what: "A page reads its spec once, at its first admission, into a typed `ReadSpec` its ask carries through its route, its wait and its task; the node takes the spec as a slice of the frame it read, and the client writes it as the second part of a page's frame from one buffer every page shares."
      details: "Decided with the user (2026-12-03): measured in process on europa as O174 and O175 were, the commit before (`eaa9fbb6`, with the harness, `what_a_spec_costs` in `shoal/tests/scan_cpu.rs`) against O176 (`21a1a71e`), by a rule written before either side ran. **Applied** (2026-12-03): the 3,000-title way spent 0.362 times its shard's cpu a page, disjoint. Built with the default 16 codegen units, the one-kind way was 1.020 times, disjoint, its extra in the loop's capture and encode steps O176 does not change; a profile found the two builds inline differently there. As the user asked, both sides were built again as one codegen unit each: 0.350 times, and no way slower beyond its ranges (one kind 1.000). Found on the way: O207 (a filter's values searched in a line for every row) and `ab-one-codegen-unit`. The record is `shoal-spike-scan/results/o176/README.md`."
    performance:
      labels: ["The commit before", "O176"]
      metrics:
        - { name: "a resident scan in rows filtered by one kind and 3,000 titles, the shard's cpu, ms a page", key: "spec-filter-cpu-page", unit: "ms", better: lower, before: [80.35, 76.83, 83.96], after: [29.06, 29.01, 29.31] }
        - { name: "the same, built as one codegen unit a side, ms a page", key: "spec-filter-cpu-page-cgu1", unit: "ms", better: lower, before: [80.30, 76.04, 83.97], after: [28.08, 27.94, 28.26] }
        - { name: "a sum under the same filter, ms a page", key: "spec-aggregate-cpu-page", unit: "ms", better: lower, before: [80.05, 76.26, 83.86], after: [28.77, 28.60, 28.97] }
        - { name: "filtered by one kind and 300 titles, ms a page", key: "spec-filter-300-cpu-page", unit: "ms", better: lower, before: [32.59, 32.23, 33.17], after: [28.44, 28.34, 28.75] }
        - { name: "filtered by one kind alone, ms a page", key: "spec-one-kind-cpu-page", unit: "ms", better: lower, before: [27.77, 27.65, 28.26], after: [28.33, 28.29, 28.43] }
        - { name: "filtered by one kind alone, built as one codegen unit a side, ms a page", key: "spec-one-kind-cpu-page-cgu1", unit: "ms", better: lower, before: [27.42, 27.08, 27.44], after: [27.41, 27.14, 27.70] }
        - { name: "no filter, ms a page", key: "spec-no-filter-cpu-page", unit: "ms", better: lower, before: [1.13, 1.12, 1.14], after: [1.14, 1.14, 1.14] }
        - { name: "no filter, built as one codegen unit a side, ms a page", key: "spec-no-filter-cpu-page-cgu1", unit: "ms", better: lower, before: [1.09, 1.09, 1.11], after: [1.11, 1.10, 1.12] }
        - { name: "specs read by a scan of 7 pages over 4,105 walks", key: "spec-reads-a-scan", better: lower, before: 4112, after: 7 }
      note: "`what_a_spec_costs` (shoal/tests/scan_cpu.rs, ignored): 200,000 64 B items, one a partition, over every tablet of one shard, resident, scanned whole through the client in rows at a page's default bounds with no filter, one kind, that kind and 300 and 3,000 titles (55,848 bytes of spec), and as a sum under the largest. In process on europa, release, the shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, powersave, four rounds a side A B B A B A A B, each the median of three runs; then again with both sides built as one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`). Figures are [median, least, greatest] over the rounds."
    acceptance:
      - integration: { text: "A page in rows or as an aggregate reads its spec once, however many tablets and walks it reads and wherever it is routed: the node's `specs_read` counts one a page", test: "shoal/tests/scan_rows.rs::a_page_in_rows_reads_its_spec_once", status: met }
      - integration: { text: "An ordered page of whole rows reads its row spec once, however many walks its index's steps take", test: "shoal/tests/ordered_pages.rs::an_ordered_page_of_whole_rows_reads_its_row_spec_once", status: met }
      - unit: { text: "A page's frame is written as two parts, its head and the scan's own spec buffer, the same bytes `encode` wrote before", test: "shoal-proto/src/shared/protocol/scan/frame_tests.rs::a_pages_spec_is_its_frames_last_part", status: met }
      - unit: { text: "The node takes a frame's spec as a slice of the frame it read, never a copy", test: "shoal-proto/src/shared/protocol/scan/frame_tests.rs::a_frames_spec_is_a_slice_of_its_body", status: met }
      - performance: { text: "A resident scan in rows of 200,000 64 B rows over every tablet, filtered by one kind and 3,000 titles, costs its shard less cpu a page than the commit before, the ranges disjoint: at most side A's least (spec-filter-cpu-page)", metric: "spec-filter-cpu-page", at-most: 76.83 }
      - performance: { text: "No way of the harness is slower than the commit before beyond its ranges, by its shard's cpu or its wall time, the rule's second clause: met built as one codegen unit a side; with the default 16 the one-kind way was 1.020 times, in code O176 does not change", test: "shoal/tests/scan_cpu.rs::what_a_spec_costs", status: met }
  - id: "O177"
    title: "O177 Small copies a chunk and a row, shoalctl's rows formatted again"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page"]
    description:
      why: "The rows encoder clones a chunk's groups and makes its vectors afresh each chunk, a client reading partitions copies each row twice, and shoalctl formats every kept row again at each page, without bound."
      what: "A chunk of rows is serialized where its rows lie into a root reserved once, its vectors reused by the next; a row read in partitions is deserialized once; shoalctl's scan view keeps its latest 10,000 rows and draws each once, so a long scroll costs it nothing quadratic."
      details: "Decided with the user (2026-12-03): measured in process on europa as O175 and O176 were, both sides built as one codegen unit from the start, by a rule written before either side runs; shoalctl's view keeps at most 10,000 rows; the scroll defect found reading shoalctl, a view past 65,535 lines, is filed and resolved as item 480 (node:I480). **Applied** (2026-12-03), both clauses of the rule held: a row read in partitions cost its client 0.680 times what it did at 64 B, disjoint, and a row in rows cost its shard 0.972 to 0.985 times, every way disjoint. In partitions the shard spent less too, 2.0 and 8.9% at a kibibyte, disjoint, in its merges and wave readers, as its client held each answer for less of a run; not placed. The record is `shoal-spike-scan/results/o177/README.md`."
    performance:
      labels: ["The commit before", "O177"]
      metrics:
        - { name: "a resident scan in partitions of 64 B one-row partitions at the largest page, the client's cpu, ns a row", key: "partitions-client-cpu-small-max", unit: "ns", better: lower, before: [187.1, 184.3, 189.2], after: [127.2, 125.4, 130.0] }
        - { name: "the same at a page's default bounds, ns a row", key: "partitions-client-cpu-small-default", unit: "ns", better: lower, before: [186.5, 186.1, 187.1], after: [127.6, 126.6, 128.6] }
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, the client's cpu, ns a row", key: "partitions-client-cpu-kib-max", unit: "ns", better: lower, before: [448.5, 435.6, 464.1], after: [336.3, 335.7, 338.4] }
        - { name: "a resident scan in rows of 64 B rows at the largest page, the shard's cpu, ns a row", key: "rows-shard-cpu-small-max", unit: "ns", better: lower, before: [1043.6, 1039.6, 1059.6], after: [1028.4, 1012.7, 1031.2] }
        - { name: "the same at a page's default bounds, ns a row", key: "rows-shard-cpu-small-default", unit: "ns", better: lower, before: [1125.0, 1113.5, 1131.6], after: [1101.7, 1094.1, 1111.5] }
        - { name: "a resident scan in rows of kibibyte rows at the largest page, the shard's cpu, ns a row", key: "rows-shard-cpu-kib-max", unit: "ns", better: lower, before: [1520.8, 1514.4, 1538.3], after: [1478.0, 1474.5, 1484.9] }
        - { name: "the control, a resident scan in rows of 64 B rows at the largest page, the client's cpu, ns a row", key: "rows-client-cpu-small-max", unit: "ns", better: lower, before: [104.6, 101.7, 105.9], after: [104.0, 101.6, 105.9] }
        - { name: "a client's allocations a row reading 5,000 rows of two out of line strings in partitions, debug", key: "partitions-client-allocations-a-row", better: lower, before: 4.01, after: 2.01 }
      note: "`what_small_copies_cost` (shoal/tests/scan_cpu.rs, ignored): 200,000 unsorted items one a partition, of 64 B and of kibibyte bodies, resident, each scanned whole through the client in rows and in partitions at the default page and the largest (10,000 rows, 4 MiB). The shard's cpu is its thread's, its connection's writer's included; the client's is every other thread, the test's own and tokio's workers. In process on europa, release, both sides built as one codegen unit, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. `3504e64e` against `0ac92531`, four rounds a side A B B A B A A B, a round's figure the median of three runs; each figure `[median, lo, hi]` over the rounds (2026-12-03). The allocations are `a_row_read_in_partitions_allocates_as_one_read_in_rows`'s count, 2.01 in rows on both sides."
    acceptance:
      - unit: { text: "A chunk's root serialized in place, from its gathering, is the bytes an owned GetRows of its rows makes, rows archived and built alike", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_chunks_root_is_a_gets_answer_of_its_rows", status: met }
      - unit: { text: "A warmed chunk gathers its rows asking the allocator for nothing and serializes them asking only for its root, once for rows with nothing out of line", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_warmed_chunk_allocates_nothing", status: met }
      - integration: { text: "A client reading a scan in partitions allocates no more a row than one reading it in rows, and hands out the same rows", test: "shoal/tests/scan_copies.rs::a_row_read_in_partitions_allocates_as_one_read_in_rows", status: met }
      - integration: { text: "A page in rows shed part way still answers what it covered, O183's chunk made again included", test: "shoal/tests/rows_page_sheds.rs", status: met }
      - unit: { text: "shoalctl's scan view formats each row once over a long scroll, again only when a page widens a column, keeps at most 10,000 rows numbered from the scan's first, and draws what it drew before when none were let go", test: "shoalctl/tests/scan_view.rs::a_long_scroll_formats_each_row_once", status: met }
      - performance: { text: "In process, the client's cpu a row of a resident scan in partitions of 64 B rows at the largest page is lower than the commit before, the ranges disjoint: at most side A's least (partitions-client-cpu-small-max)", metric: "partitions-client-cpu-small-max", at-most: 184.3 }
      - performance: { text: "No way of the harness is slower than the commit before beyond its ranges, by its shard's cpu a row, its client's, or its wall time", test: "shoal/tests/scan_cpu.rs::what_small_copies_cost", status: met }
  - id: "O178"
    title: "O178 A client's connection probes small answers for no loss, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o178-a-clients-connection-probes-three-in-a-hundred-of-its-small-answers-for-a-loss-that-did-not-happen"]
    description:
      why: "A client's connection holds a 5 ms minimum retransmission timeout until it carries an object, so its node probes about three in a hundred of its small answers for a loss that never happened."
      what: "Measured and not taken: a floor of 20 ms or more ended the needless probes and the node's early acknowledgements, but neither cost the cell anything, and the 5 ms floor keeps a lost answer's wait short."
  - id: "O179"
    title: "O179 A shard holds its cpu through its slice while its fsync waits, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o179-a-shard-holds-its-cpu-through-its-eevdf-slice-while-the-io-wq-worker-running-its-fdatasync-waits"]
    description:
      why: "A shard's io-wq worker woken for its fdatasync waited out its shard's EEVDF slice, past a millisecond some ten times a second beside a resident scan, a suspect in item 391's insert rise."
      what: "Measured and not taken: a 100 µs slice for the node's threads took the long waits away, but after item 392's fix the cell's inserts were no better than at the default slice."
  - id: "O180"
    title: "O180 A paced resident scan's encode steps past their bound, kept apart"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety"]
    description:
      why: "A paced resident scan's encode steps pass W7's 100 µs step bound on their own cpu about once in ninety, more often than an unpaced scan's, and why they cost more is not known."
      what: "Placed and kept apart: a paced scan's extra long steps are the kernel's work inside them, its paced sockets' sends from TCP's pacing timer on the shards' cpus and the allocator's purge, not their own work or an idle wait; the purge's part is filed as O202."
      details: "Two runs on titan (2026-11-30): the allocator never purging left the long steps at 57.5 a 10,000 against 62.0 at the default and 35.1 unpaced; a trace that took each long step apart found 13.4 a 10,000 more held by softirqs (HRTIMER, a median of 95 µs, on titan's r8169 without segmentation offload) and 9.4 more by the purge's madvise. No run has measured a cost of these steps to the foreground. The record is docs/src/future-work/scans/link-pace.md, its section The encode steps' long tail (O180)."
  - id: "O181"
    title: "O181 A walk of one tablet in no key order reads its map ahead"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss"]
    description:
      why: "A scan page's cursors read its map sixteen pages past its tablet, but a walk asking one tablet at a time out of key order seldom uses them, its device's share paying for them."
      what: "A scan's walk reads its map ahead only through pages its own request will use, an admin walk to its tablet's end and a client page through its own tablets, while drivers keep the read ahead."
      details: "Decided with the user on 2026-11-30. Measured in process and by a lab A/B of Big through client pages: a Zen1 member's map bytes a partition 0.51 of what they were, a scan of Big 3 to 6% faster over its arm, the cell beside it unmoved. The record is `docs/src/future-work/scans/map-ahead-own-tablets.md` (*On the lab*)."
  - id: "O182"
    title: "O182 A client's default of one scan stream a shard"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard"]
    description:
      why: "A client's scan asks two pages at once of each executor by default, a shard's whole scan class, though on the lab one stream a shard read as fast."
      what: "A client's scan asks one page at a time of each executor by default, leaving half its node's scan class to other principals' scans; on the lab's cluster a scan of Big reads a quarter faster for it, europa answering more of its pages."
      details: "Decided with the user (2026-11-30), by a rule written before the rounds. On titan's node, six rounds: a scan alone as fast at one stream a shard as at two, the cell beside it no worse by a disjoint range, its reads leaning higher by their medians. On the lab's cluster, M23's Big rounds, four a side: Big alone 1.26 times as many partitions a second, a whole scan beside the cell 0.66 of the time, the cell unmoved, europa answering 0.62 of the pages rather than 0.43 (carried to O187). The record is `docs/src/future-work/scans/one-stream-a-shard.md`."
  - id: "O183"
    title: "O183 A rows page shed at a chunk cuts back further than it needs"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs"]
    description:
      why: "A page in rows whose chunk is shed cuts back to the last place a chunk ended a partition whole, which for partitions of many rows lags far behind what it handed out."
      what: "A partition is marked whole at its last row as it is encoded, whatever chunk it ends in, and a shed makes the placed chunk it ended inside again up to that end, so a shed page gives up only what it must."
      details: "Decided with the user (2026-12-02): measured in process, not on the lab, since the path gains a copy of a few words a chunk and a mark a partition, never a draw, allocation or wait. The encoder keeps the last placed chunk a partition ended inside, its rows up to that end, until a later mark; a shed makes it again under the chunk's own draws (`RowsBody::cut_inside`, `walk/rows.rs`), and one that would come to more than it drew falls back to the mark before it. A mark inside the shed chunk itself is in no placed chunk. `shoal/tests/rows_page_sheds.rs`: a tablet of four documents of ten 8 KiB lines, refused whole before with a chunk shed, now answers with two whole documents (whole rows, fourth chunk shed) or one, ending at the document its filter left nothing of (projections, third chunk shed). A bucket's listing keeps its chunk-end marks: its rows hold one entry but for paths that collide."
    acceptance:
      - integration: { text: "A page in rows shed at a chunk keeps every partition that ended inside a chunk it placed, ending at the last of them by its budget", test: "shoal/tests/rows_page_sheds.rs::a_page_in_rows_shed_at_a_chunk_keeps_every_partition_that_ended_inside_its_chunks", status: met }
      - integration: { text: "A shed page of projections ends at a partition its filter left nothing of, its body read by the client", test: "shoal/tests/rows_page_sheds.rs::a_shed_page_of_projections_ends_at_a_partition_its_filter_left_nothing_of", status: met }
      - unit: { text: "A cut inside a chunk keeps its rows to the mark under the chunk's own draws and gives the rest back", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_cut_inside_a_chunk_keeps_its_rows_to_the_mark_and_gives_the_rest_back", status: met }
      - unit: { text: "A cut whose chunk's draws cannot hold it falls back to the last whole mark", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_cut_its_chunks_draw_cannot_hold_falls_back_to_the_last_whole_mark", status: met }
  - id: "O184"
    title: "O184 A count's resident partitions counted without their copy"
    status: done
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy"]
    description:
      why: "A page that counts its rows alone still copies each resident partition off the loop in encode steps, only to count the copy and drop it, which is most of a resident count's cost."
      what: "A count-only page takes each resident partition's live rows from its resident copy at its capture, with no encode step, counting exactly what a page of rows would hand out."
      details: "Decided with the user (2026-12-02): measured in process, not on the lab, whose counts read archived rows, which O184 leaves alone; and a sorted partition counted at the capture only within an allowance of its rows. A count's walk asks its capture to count (`WalkAsk::counts`). The capture counts a resident partition where it lies (`Captured::Counted`): an unsorted one always, a sorted one while the capture's rows stay within `COUNT_ROWS` (1,024, tombstones among them, judged by its length). A sorted partition written before it was read (`check_disk`) is counted as an overlay, handed out by its count only where the page's view holds no archived record of it; over a record, or where the page goes on inside it, it is planned at the merge and encoded as before, and an encode step batches counted overlays as it batches planned ones (F137). Found on the way: a count's branch inside the unsorted capture's closure had the compiler call it out of line for every key, every page's capture 8.6 to 9.0 µs of its own cpu against 6.4 to 6.5; the unsorted table counts in a pass after its unchanged capture. In process on europa, four rounds a side: a resident count of 200,000 sales 0.069 s against 0.116, no encode step against 4,193 a run, every other way within its ranges."
    acceptance:
      - unit: { text: "A count's walk hands out each partition counted at its capture by its rows alone, with no bytes and in key order among archived ones, its archive hidden and never read, its estimate counted toward the page's bound, and no encode step asked", test: "shoal-core/src/server/tables/walk/reads.rs::tests::a_counted_partition_is_handed_out_by_its_rows_and_hides_its_archive", status: met }
      - unit: { text: "A counted partition the page goes on inside is planned and encoded past its position, never counted whole again", test: "shoal-core/src/server/tables/walk/reads.rs::tests::a_counted_partition_a_page_goes_on_inside_is_planned_again", status: met }
      - integration: { text: "A count of resident unsorted sales and small sorted partitions comes to every row a scan hands out under deletes and takes no encode step, and a sorted partition past COUNT_ROWS counted across 256 KiB pages is planned, encoded and counted once", test: "shoal/tests/scan_aggregates.rs::a_count_of_resident_partitions_takes_no_encode_step", status: met }
      - integration: { text: "After a restart, rows read back by gets, new readings over an archived partition (some at existing sort keys) and deletes of archived rows are each counted as a scan hands them out", test: "shoal/tests/scan_aggregates.rs::a_count_over_archives_counts_overlays_deletes_and_rows_read_back", status: met }
      - performance: { text: "A count of 200,000 resident sales answers faster than at the commit before, below its whole range over four rounds a side: 0.069 s [0.066, 0.072] against 0.116 [0.108, 0.116]", status: met }
      - unit: { text: "New rows counted over an archived record the page's view holds are planned and folded over it, batched with the counted overlays after them as planned ones are, and new rows over no record are their count", test: "shoal-core/src/server/tables/walk/reads.rs::tests::a_counted_overlay_over_an_archived_record_is_planned_again", status: met }
      - performance: { text: "Every way of reading the table other than a count, and every archived way, within the commit before's ranges, the captures of a scan of rows unmoved at 6.5 µs", status: met }
  - id: "O185"
    title: "O185 A count from an archive's row counts"
    status: done
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows"]
    description:
      why: "An archived count reads every record of every partition from its device at the scan class's pace, to count rows the merge that wrote them already counted."
      what: "A count of an unsorted table takes each archived partition's one live row from its index entry, never reading its record; a sorted table's count from a stored row count is O203."
      details: "Decided with the user (2026-12-02): the unsorted half now, the sorted half filed as O203. An unsorted archive entry always holds exactly one live row, since a merge prunes a deleted partition rather than archiving its tombstone and an unsorted partition is never written as fragments or pieces, so its count needs no format change, no wire gate and no rollback row. A count's walk takes it from the entry (`EntryRows`, `ReadState::Counted`): in no wave, nothing drawn, paced or read, standing in its page's bound at its record's size. Reproduced first: on the tree before it a count of 1,500 archived sales issued 1,249 archive reads. Measured in process and on the lab (Big's count through client pages on M23's harness), the commit before against O185; the record is `shoal-spike-scan/results/o185/README.md`, every prediction held but one, pages a million partitions 0.26% more, just disjoint."
    performance:
      labels: ["The commit before", "O185"]
      metrics:
        - { name: "an archived count of 200,000 sales in process, seconds", key: "count-seconds-archived", unit: "s", better: lower, before: [2.561, 2.554, 2.567], after: [0.064, 0.063, 0.064] }
        - { name: "a count of Big alone on the lab, partitions a second", key: "big-count-partitions-per-second", better: higher, before: [108050.0, 107100.0, 108500.0], after: [836600.0, 814000.0, 845200.0] }
        - { name: "the whole count of Big beside the cell on the lab, seconds", key: "big-count-beside-cell-seconds", unit: "s", better: lower, before: [47.05, 46.1, 49.1], after: [9.75, 9.2, 11.6] }
      note: "In process: `what_an_aggregate_costs_beside_a_scan_of_rows` on europa, release, two shards on cpus 8 and 9, the client on 12 to 14, the Optane, its tmdb node stopped; `d9295008` against `baa5eff1`, four rounds a side (A B B A B A A B), each the median of three runs; archive reads a run 61,060 to 0, map reads and pages unmoved, every other way overlapping. On the lab: M23's harness, side cluster `m23` (europa, titan, hyperion), both sides `--scan-path count`, eight side-rounds ABBA twice, every row from its archives after a restart, every host identical to its snapshot after; the cell's budget kept beside the count. Each figure `[median, lo, hi]` (2026-12-02)."
    acceptance:
      - unit: { text: "A count page's archived single records whose table counts them from their entries are handed out by their rows with no bytes, no read issued and nothing drawn for them, each standing in the page's bound at its record's size", test: "shoal-core/src/server/tables/walk/reads.rs::tests::an_archived_partition_counted_from_its_entry_is_never_read", status: met }
      - unit: { text: "An entry the table's count refuses, one a resident copy shadows, and the same entries on a page that is not a count are read and counted as before", test: "shoal-core/src/server/tables/walk/reads.rs::tests::an_archived_partition_its_entry_does_not_count_is_read", status: met }
      - integration: { text: "After a restart a count of unsorted sales issues no archive read and equals a rows scan's rows beside rows read back by gets, deletes and new rows; a filter's count and a sum still read records, and a sorted table's count still comes to every row", test: "shoal/tests/scan_aggregates.rs::a_count_of_archived_unsorted_rows_reads_no_record", status: met }
      - performance: { text: "In process, an archived count of 200,000 sales takes at most half the commit before's time, the ranges disjoint (count-seconds-archived)", metric: "count-seconds-archived", at-most: 1.2805 }
      - performance: { text: "On the lab, a count of Big alone reads at least 1.5 times the commit before's partitions a second, the ranges disjoint (big-count-partitions-per-second)", metric: "big-count-partitions-per-second", at-least: 162075.0 }
      - performance: { text: "Every other in-process way, a rows scan, two sums, a filter's count and the sorted table's count, stays within the commit before's ranges", test: "shoal/tests/scan_aggregates.rs::what_an_aggregate_costs_beside_a_scan_of_rows", status: met }
  - id: "O186"
    title: "O186 An aggregate's walk past WALK_MAX_LIMIT partitions"
    status: done
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions"]
    description:
      why: "A walk hands a page at most `WALK_MAX_LIMIT` partitions, a bound sized for rows handed out, so an aggregate over small partitions ends each walk early and plans its map's view again."
      what: "An aggregate's walk asks up to 65,536 partitions, bounded by its bytes, while its capture still takes at most 10,000 resident keys, so an aggregate of small archived partitions takes fewer walks."
      details: "Decided with the user (2026-12-02): measured first, then decided, by a rule set before either side ran: applied only if an aggregate of small partitions was faster, the ranges disjoint, with no more captures past 100 µs. Two findings from reading the source shaped it: each walk of an aggregate's page is also held to its 1 MiB answer bound, so the limit came first only for partitions under about 105 bytes in a tablet of more than 10,000 (the cap filed as O204); and a capture of 10,000 resident partitions already holds its loop about 1.2 ms, so the capture keeps the old limit. Applied: an archived count of 400,000 ticks took 0.925 times as long and a sum 0.916, both disjoint, every resident way and capture the same; the record is `shoal-spike-scan/results/o186/README.md`. Found on the way, filed as item 479 (I479): side B's walks met their 1 MiB, and a walk at its bytes ends an aggregate's page as `AnswerBytes`, its pages a run 4 to 14; the user chose to apply O186 with that in hand."
    performance:
      labels: ["The commit before", "O186"]
      metrics:
        - { name: "an archived count of 400,000 small partitions in four tablets, seconds", key: "count-seconds-small-archived", unit: "s", better: lower, before: [0.1335, 0.132, 0.135], after: [0.1235, 0.121, 0.126] }
        - { name: "an archived sum of the same, seconds", key: "sum-seconds-small-archived", unit: "s", better: lower, before: [0.4895, 0.469, 0.495], after: [0.4485, 0.441, 0.456] }
        - { name: "the archived count's walks of a tablet a page", key: "count-walks-a-page-archived", better: lower, before: 10.75, after: 1.14 }
        - { name: "the archived count's walks of a tablet a run", key: "count-walks-archived", better: lower, before: 43, after: 16 }
        - { name: "the archived count's pages a run (item 479)", key: "count-pages-archived", better: lower, before: 4, after: 14 }
        - { name: "a resident count of the same, seconds", key: "count-seconds-small-resident", unit: "s", better: lower, before: [0.1365, 0.136, 0.156], after: [0.137, 0.135, 0.138] }
      note: "`what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored): 400,000 ticks of a u64 key and a u32 packed into tablets 0 to 3, in process on europa, release, two shards on cpus 8 and 9, the client on 12 to 14, the Optane, its tmdb node stopped, governor powersave; `495a8963` against the candidate `92619404` (lab branch `lab/o186-candidate`, whose code O186 is), four rounds a side (A B B A B A A B), each the median of three runs, walk and page counts the same in every round; resident ways and their captures past 100 µs (42 of 43 a run) the same on both sides. Each figure `[median, lo, hi]` (2026-12-02)."
    acceptance:
      - integration: { text: "A count and a sum over tablets of more than `WALK_MAX_LIMIT` small one-row partitions each, resident and archived, come to every row a scan hands out", test: "shoal/tests/scan_aggregates.rs::a_count_past_walk_max_limit_in_one_tablet_is_every_row", status: met }
      - performance: { text: "In process, the candidate's archived count of small partitions takes fewer walks a page than the commit before (count-walks-a-page-archived)", test: "shoal/tests/scan_aggregates.rs::what_a_count_of_small_partitions_costs", status: met }
      - performance: { text: "The candidate is applied only if an aggregate of small partitions is faster than the commit before, the ranges disjoint (its median at most side A's fastest round, 0.132 s), with no more captures past 100 µs; otherwise O186 is measured and not taken", metric: "count-seconds-small-archived", at-most: 0.132 }
      - unit: { text: "A capture takes at most `CAPTURE_KEYS_MAX` resident keys whatever its limit, the smallest, its page ending at the last of them", test: "shoal-core/src/server/tables/walk.rs::capture_tests::a_capture_takes_no_more_keys_than_its_most_whatever_its_limit", status: met }
      - unit: { text: "A scan page's walk is admitted up to `AGGREGATE_WALK_LIMIT`, and a driver's or an admin read's no further than `WALK_MAX_LIMIT`", test: "shoal-core/src/server/shard/walk.rs::tests::only_a_scan_pages_walk_asks_past_walk_max_limit", status: met }
  - id: "O187"
    title: "O187 What holds europa's share of a scan through client pages"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages"]
    description:
      why: "A cluster scan through client pages ends when the Zen1 hosts' device shares do, and europa answers less of it than its device has room for, its takes waiting anyway; why is unknown."
      what: "Found and taken - a cluster scan's stream asks twice the tablets its last page read into, so the scan's tail stays in the lanes and europa reads it rather than standing idle while the slower members' pages hold it."
      details: "The cause, read from O182's captures (2026-12-03): europa read at its byte ceiling while it read, at one stream a shard and at two, and stood idle 29.6 s a minute of Big alone at two and 17.2 at one, while the Zen1 members finished the 64 tablets a stream their pages held, out of every stealer's reach. Decided with the user: a stream asks twice what its last page read into, 4 to 64, taken by the rule written before the rounds ([the record](../batch-by-reach.md)). Found on the way: O208 and O209."
    performance:
      labels: ["Batch of 64", "Batch by reach"]
      metrics:
        - { name: "Big alone, partitions a second over its arm", key: "big-alone-pps", better: higher, before: [93100, 93080, 93610], after: [121700, 121200, 122400] }
        - { name: "europa's share of Big alone's pages", key: "europa-share-big-alone", better: higher, before: [0.617, 0.608, 0.619], after: [0.716, 0.716, 0.717] }
        - { name: "europa's dry seconds a minute of Big alone", key: "europa-dry-s-a-minute", unit: "s", better: lower, before: [17.9, 16.2, 19.0], after: [0, 0, 0] }
        - { name: "the whole scan of Big beside the cell, seconds", key: "whole-scan-beside-cell-s", unit: "s", better: lower, before: [63.4, 55.3, 66.3], after: [31.2, 30.5, 33.1] }
        - { name: "the cell's read p99 beside the scan, ms", key: "cell-read-p99-beside-scan", unit: "ms", better: lower, before: [3.54, 3.26, 3.72], after: [3.44, 3.17, 3.90] }
        - { name: "the cell's insert p99 beside the scan, ms", key: "cell-insert-p99-beside-scan", unit: "ms", better: lower, before: [33.3, 32.6, 34.4], after: [32.3, 31.6, 34.1] }
        - { name: "the Zen1 members' partitions a second, Big alone (O209)", key: "zen1-pps-big-alone", better: higher, before: [35980, 35880, 36180], after: [35200, 35090, 35280] }
        - { name: "Big alone's pages a million partitions", key: "big-alone-pages-a-million", better: lower, before: [1005, 1005, 1007], after: [1023, 1021, 1025] }
      note: "M23's Big rounds through client pages on the lab's cluster, d699fb57 against 771bfc28, A B B A A B B A, four rounds a side, every scan setting the default, one stream a shard, `performance` governor (2026-12-03). Each figure `[median, lo, hi]` from `ab-report.py big` (`shoal-spike-scan/results/o187/cluster-report.md`)."
    acceptance:
      - unit: { text: "Once every lane is empty, the tablets a cluster scan's pages in flight hold are no more than their pages read into, so a faster member reads the tail rather than waiting on whole batches", test: "shoal-client/src/client/scans/cluster/tests.rs::a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches", status: met }
      - unit: { text: "A cluster scan's stream asks twice the tablets its last page read into, at least `BATCH_MIN` (4) and at most `BATCH`", test: "shoal-client/src/client/scans/cluster/tests.rs::a_stream_asks_twice_the_tablets_its_last_page_read_into", status: met }
      - unit: { text: "A cluster scan's ask counts the tablets of its page taken from another member's lane, and the bench credits them to the member on client pages", test: "shoal-client/src/client/scans/cluster/tests.rs::a_pages_ask_counts_the_tablets_it_took_from_another_lane", status: met }
      - performance: { text: "On M23's Big rounds, Big alone reads more partitions a second over its arm than the commit before, the ranges disjoint (its median past side A's fastest round, 93,610)", metric: "big-alone-pps", at-least: 93610 }
      - performance: { text: "On M23's Big rounds, europa answers more of Big alone's pages than the commit before, the ranges disjoint (its median past side A's highest round, 0.619)", metric: "europa-share-big-alone", at-least: 0.619 }
      - performance: { text: "The cell's read and insert p99 beside the whole scan of Big are not higher than the commit before's by a disjoint range", test: "shoal-spike-scan/results/o187/cluster-report.md", status: met }
  - id: "O188"
    title: "O188 A resident partition's encode step costs its loop half a microsecond"
    status: done
    optional: true
    needs: ["X42"]
    docs: ["../../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond"]
    description:
      why: "A resident scan's encode steps cost their loops about half a microsecond a row, half its shards' whole cost, since a table of a row a partition pays a step's fixed costs every row."
      what: "A resident partition's encode step is profiled and made cheaper on its loop, each partition written into a buffer reserved at its size through one serializer a step and a sorted piece from where its rows lie, and a loaded unsorted row held to a filtered or projected page's spec there, so a resident scan, filtered or not, costs its shards less."
      details: "X42 settled Q37 on it: what a scan costs its shards is made cheaper on them, not moved off them. Decided with the user (2026-12-03): three sides, A the tree before with the harness, B the same output made cheaper, C B with the scan's filter and projection applied to the typed row in the step (unsorted tables, pages in rows), side A profiled first and B's and C's designs taken to the user before either was built, measured in process on europa on two allocators and on titan's resident arms of M24's exit harness. Side A's profile: a kibibyte item's encode step was 74% allocator on glibc and 48% on mimalloc, most of it realloc as rkyv's to_bytes grows a buffer from empty, 8 to 16% a serializer built a row, 1 to 2% the key's lookup. **Applied, B and C both** (2026-12-04), the user's choice: B passed both its rules on both allocators; C passed its first on both and its second on mimalloc, missing it under the system's malloc by a filtered scan of 64 B items' client cpu, 1.057 times A's, an extra page (C's pages are cut by its rows' counted sizes, so criterion 7's 'cut where side A's are' does not hold for a filtered scan). On titan C halved the cell's read p99 beside a filtered scan, 2,337 µs to 1,116. Found on the way: O210. The record is `shoal-spike-scan/results/o188/README.md`."
    performance:
      labels: ["Side A, the tree before", "The side named, applied"]
      metrics:
        - { name: "a kibibyte one-row partition's encode step in a resident scan in rows, its own cpu, system malloc, side B", key: "encode-cpu-rows-kib", unit: "ns", better: lower, before: [422.0, 419.7, 422.9], after: [298.4, 297.6, 299.0] }
        - { name: "the same on mimalloc, side B", key: "encode-cpu-rows-kib-mimalloc", unit: "ns", better: lower, before: [356.9, 351.5, 360.5], after: [329.2, 310.2, 329.4] }
        - { name: "a kibibyte one-row partition's encode step in a resident scan filtered to one kind in a hundred, its own cpu a row, system malloc, side C", key: "encode-cpu-filtered-kib", unit: "ns", better: lower, before: [415.1, 411.2, 417.7], after: [52.5, 52.2, 52.6] }
        - { name: "the same on mimalloc, side C", key: "encode-cpu-filtered-kib-mimalloc", unit: "ns", better: lower, before: [326.3, 325.3, 329.8], after: [54.4, 53.5, 55.2] }
        - { name: "a kibibyte one-row partition's encode step in a resident scan projected to its title, its own cpu a row, system malloc, side C", key: "encode-cpu-projected-kib", unit: "ns", better: lower, before: [408.9, 402.4, 414.8], after: [130.1, 127.2, 136.6] }
        - { name: "the same on mimalloc, side C", key: "encode-cpu-projected-kib-mimalloc", unit: "ns", better: lower, before: [312.9, 311.0, 316.0], after: [86.3, 83.9, 91.4] }
        - { name: "a sorted event's encode step in a resident scan in rows, a hundred kibibyte rows a partition, its own cpu a row, system malloc, side B", key: "encode-cpu-events-rows", unit: "ns", better: lower, before: [286.5, 278.7, 288.8], after: [173.9, 173.4, 175.8] }
        - { name: "the shard's cpu a row of a resident scan of kibibyte one-row partitions filtered to one kind in a hundred, system malloc, side C", key: "shard-cpu-filtered-kib", unit: "ns", better: lower, before: [1269.9, 1253.2, 1274.1], after: [785.0, 783.7, 789.0] }
        - { name: "the same on mimalloc, side C", key: "shard-cpu-filtered-kib-mimalloc", unit: "ns", better: lower, before: [1119.2, 1116.9, 1130.8], after: [758.8, 752.5, 765.1] }
        - { name: "the shard's cpu a row of a resident scan of kibibyte one-row partitions in rows, system malloc, side B", key: "shard-cpu-rows-kib", unit: "ns", better: lower, before: [1568.7, 1549.1, 1588.5], after: [1436.4, 1430.8, 1439.5] }
        - { name: "titan, the cell's read p99 beside a resident scan filtered to one tag in a hundred at the default share, side C", key: "titan-cell-read-p99-filtered", unit: "µs", better: lower, before: [2337, 2277, 2465], after: [1116, 958, 1235] }
        - { name: "titan, the cell's read p99 beside a resident scan projected at the default share, side C", key: "titan-cell-read-p99-projected", unit: "µs", better: lower, before: [1756, 1689, 2044], after: [1101, 948, 1340] }
        - { name: "titan, the scan steps' own cpu a row read, a resident scan filtered at the default share, side C", key: "titan-scan-steps-cpu-filtered", unit: "µs", better: lower, before: [1.05, 1.03, 1.05], after: [0.40, 0.39, 0.40] }
        - { name: "titan, the scan steps' own cpu a row read, a resident scan in rows at the default share, side B", key: "titan-scan-steps-cpu-rows", unit: "µs", better: lower, before: [1.31, 1.29, 1.37], after: [1.10, 1.06, 1.12] }
      note: "In process: what_an_encode_step_costs (shoal/tests/scan_cpu.rs, ignored), europa, release, each side built as one codegen unit, one shard on cpu 8, the client on 12 to 14, the Optane, the tmdb node stopped, powersave; 200,000 unsorted items of 64 B and a kibibyte and 200,000 sorted events, resident; A 7c849dcf, B 08bff8ba, C f3a4991b, four rounds a side in the order A B C C B A B C A A C B, each on the system's malloc and mimalloc, a round's figure the median of three runs, each figure [median, least, greatest] over the rounds (2026-12-04). Titan: m24-exit-lab.sh with sides, PACE_ONLY=1, the node m24-node (mimalloc, five shards, znver1), a million resident tagged rows, the cell beside a scan from europa at the default share, four rounds, the sides rotated by round (2026-12-04)."
    acceptance:
      - performance: { text: "In process, side B's encode steps' own cpu a row of a resident scan in rows of kibibyte one-row partitions is lower than side A's, the ranges disjoint (encode-cpu-rows-kib)", metric: "encode-cpu-rows-kib", at-most: 419.7 }
      - performance: { text: "In process, side C's encode steps' own cpu a row of a resident filtered scan of kibibyte one-row partitions, against side A's (encode-cpu-filtered-kib)", metric: "encode-cpu-filtered-kib", at-most: 411.2 }
      - performance: { text: "In process, side C's encode steps' own cpu a row of a resident projected scan of kibibyte one-row partitions, against side A's (encode-cpu-projected-kib)", metric: "encode-cpu-projected-kib", at-most: 402.4 }
      - unit: { text: "A row serialized at its counted size is the bytes rkyv's to_bytes makes of it, and an encode step allocates once a resident row", test: "shoal-core/src/server/tables/walk.rs::batch_tests::a_step_allocates_once_a_row", status: met }
      - unit: { text: "An encode batch past its copy's deadline starts no partition more than three rows past it", test: "shoal-core/src/server/tables/walk.rs::batch_tests::no_later_partition_starts_three_rows_past_the_copys_deadline", status: met }
      - unit: { text: "A sorted piece serialized from its rows where they lie is the bytes its cloned partition serializes to, its size and its cut the same", test: "shoal-core/src/server/tables/partitions.rs::tests::a_borrowed_piece_is_its_copys_bytes", status: met }
      - integration: { text: "Side C's resident filtered and projected pages hand out exactly the rows the same rows archived hand out, cut where side A's are, every row read counted, a dropped row hiding its archived copy", test: "shoal/tests/scan_loop_spec.rs", status: unmet }
      - integration: { text: "The scan suites pass on side B and on side C (scan_encodes, tablet_walk, scan_rows, scans, scan_pages, rows_page_sheds, listings)", test: "shoal/tests/scan_rows.rs", status: met }
      - performance: { text: "No way of the in-process harness is slower on side B or side C than side A beyond its ranges, by its shard's cpu a row, its client's or its wall time", test: "shoal/tests/scan_cpu.rs::what_an_encode_step_costs", status: unmet }
      - performance: { text: "On titan, the cell's read p99 beside a resident scan in rows, filtered and projected at the default share, and the scan's node cpu a row, each side against A, reported (titan-cell-read-p99-filtered)", test: "shoal-spike-scan/results/o188/lab-report.py", status: met }
  - id: "O189"
    title: "O189 A scan page's merge costs more a partition than its rows' work"
    status: done
    optional: true
    needs: ["X42"]
    docs: ["../../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows"]
    description:
      why: "A scan page's merge costs its shard more cpu a partition than the page's task spends validating, filtering and encoding the rows, resident and still more archived."
      what: "A page's merge is profiled and made cheaper a partition, a partition's fit judged by reference, a held step answer taken as it stands, a lone record handed out with no vector, and the archive map's view stepped with no await while its page is held, so a resident scan's merge costs two thirds of what it did."
      details: "Decided with the user (2026-12-05): run as O188 was, a harness and predictions first (`what_a_merge_costs`), side A profiled in user and kernel cycles, the sides' designs taken to the user before either was built, measured in process on europa only. Side A (865b1d26): a resident merge's cycles 47% its own code moving a partition's capture, chain and read state by value across awaits, 32% the archive map's cursor stepped for an entry a planned partition throws away; an archived scan's 55% the reactor's reads, 19 a walk of 48 records. **Applied, B and C both** (2026-12-05), the user's choice: B (cf75db4e) judges a partition's fit by reference (`page_fit`), takes a held answer as it stands (`held_capture`), hands a lone record out with no vector (`Handed`, `fold_piece`) and reserves the page's containers; C (8b59b73d) steps the map's view with no await while its page is held (`MergeCursor::try_next`). Both passed both rules on both allocators: a resident kibibyte merge 0.674 of A's on C, its shard 0.872; an archived one's merge and readers 0.862. Found on the way: O211, O212. The record is `shoal-spike-scan/results/o189/README.md`."
    performance:
      labels: ["Side A, the tree before", "Side C (B and C), applied"]
      metrics:
        - { name: "a kibibyte one-row partition's merge and wave readers in a resident scan in rows, their own cpu a row, mimalloc", key: "merge-cpu-rows-kib", unit: "ns", better: lower, before: [437, 434, 438], after: [295, 290, 305] }
        - { name: "the same under the system's malloc", key: "merge-cpu-rows-kib-system", unit: "ns", better: lower, before: [447, 446, 449], after: [295, 294, 298] }
        - { name: "a kibibyte one-row partition's merge and wave readers in an archived scan in rows, their own cpu a row, mimalloc", key: "merge-cpu-archived-kib", unit: "ns", better: lower, before: [1711, 1655, 1752], after: [1475, 1450, 1492] }
        - { name: "the same under the system's malloc", key: "merge-cpu-archived-kib-system", unit: "ns", better: lower, before: [1721, 1692, 1787], after: [1504, 1462, 1544] }
        - { name: "a 64 B one-row partition's merge in a resident scan in rows, its own cpu a row, mimalloc", key: "merge-cpu-rows-64b", unit: "ns", better: lower, before: [390, 387, 390], after: [264, 258, 268] }
        - { name: "the shard's cpu a row of a resident scan of kibibyte one-row partitions in rows, mimalloc", key: "shard-cpu-rows-kib-mimalloc", unit: "ns", better: lower, before: [1456, 1419, 1483], after: [1270, 1237, 1352] }
        - { name: "the shard's cpu a row of a resident scan of kibibyte one-row partitions in rows, system malloc", key: "shard-cpu-rows-kib", unit: "ns", better: lower, before: [1483, 1463, 1501], after: [1315, 1258, 1324] }
        - { name: "the shard's cpu a row of an archived scan of kibibyte one-row partitions in rows, mimalloc", key: "shard-cpu-archived-kib-mimalloc", unit: "ns", better: lower, before: [5541, 5388, 5654], after: [5280, 5193, 5346] }
        - { name: "the wall time of a resident scan of 200,000 kibibyte one-row partitions in rows, mimalloc", key: "scan-wall-rows-kib-mimalloc", unit: "ms", better: lower, before: [315, 309, 322], after: [276, 270, 294] }
      note: "In process: what_a_merge_costs (shoal/tests/scan_cpu.rs, ignored), europa, release, each side built as one codegen unit, one shard on cpu 8, the client on 12 to 14, the Optane 900P (XFS, unpolled), the tmdb node stopped, powersave; 200,000 unsorted items of 64 B and a kibibyte and 50,000 of a kibibyte, resident then archived; A 865b1d26, B cf75db4e, C 8b59b73d, four rounds a side in the order A B C C B A B C A A C B, each on the system's malloc and mimalloc, a round's figure the median of three runs, each figure [median, least, greatest] over the rounds (2026-12-05). B alone: the resident merge 331 [324, 333], the archived 1,508 [1,472, 1,531] on mimalloc."
    acceptance:
      - performance: { text: "In process, a chosen side's merge cpu a row of a resident scan in rows of kibibyte one-row partitions is lower than side A's, the ranges disjoint (merge-cpu-rows-kib)", metric: "merge-cpu-rows-kib", at-most: 434 }
      - performance: { text: "In process, a chosen side's merge cpu a row of an archived scan in rows of kibibyte one-row partitions is lower than side A's, the ranges disjoint (merge-cpu-archived-kib)", metric: "merge-cpu-archived-kib", at-most: 1655 }
      - performance: { text: "No way of the in-process harness is slower on a chosen side than side A beyond its ranges, by its shard thread's cpu a row, its client's cpu a row or its wall time", test: "shoal/tests/scan_cpu.rs::what_a_merge_costs", status: met }
      - feature: { text: "Side A's profile splits the merge's cpu, resident and archived, by what it does, and an archived scan's shard thread's kernel cycles by what they are (io_uring submit and reap, timers, wakes, the clock's own syscalls), recorded in shoal-spike-scan/results/o189/README.md", test: "shoal-spike-scan/results/o189/perf-groups.py", status: met }
      - integration: { text: "The scan suites pass on every side built (scan_encodes, tablet_walk, scan_rows, scans, scan_pages, rows_page_sheds, listings, page_holds, scan_aggregates)", test: "shoal/tests/scan_rows.rs", status: met }
      - unit: { text: "A part's polls and own cpu are counted apart in its figures, every poll once, and absorbed across shards", test: "shoal-proto/src/shared/protocol/stats.rs::tests::a_parts_polls_and_cpu_are_counted_apart", status: met }
      - unit: { text: "Side B: a partition's fit to its page is judged by reference as judge decided it by value, ending the page, handing it out whole or cutting it alike for every capture", test: "shoal-core/src/server/tables/walk.rs::fit_tests::a_partitions_fit_is_judged_by_reference", status: met }
      - unit: { text: "Side C: the archive map's cursor stepped with no await hands out the entries the awaited cursor does, in the same order, and awaits only where it must read a map page", test: "shoal-core/src/server/tables/storage/fs/index/mod.rs::tests::a_view_stepped_with_no_await_hands_out_what_the_awaited_one_does", status: met }
  - id: "I416"
    title: "Item 416: a member whose name failed to resolve once routed by endpoints"
    status: done
    docs: ["../../../appendix/resolved/member-lookups-retried.md"]
    description:
      why: "A client caches a failed lookup of a member's name until its address changes, so the member's queries go through the endpoints and every scan page to it is refused `Unavailable`."
      what: "A failed build of a member's pools is tried again after a backoff and every lookup runs under a timeout, so one failed lookup no longer cuts the member off."
      details: "Reproduced on the unfixed tree through a seam that arms a lookup to fail or hang: a member whose first lookup failed stayed `None` past its backoff, a lookup that never answered held its send past five seconds, and a name that failed for the client's homes (the same cache, found on the way) was never matched to its endpoint. A failed build is tried again after 1 s doubling to 30 s, every lookup is given up at the node pool's `connection_timeout`, and the homes are resolved again on the same backoff."
    acceptance:
      - unit: { text: "A member whose pools failed to build is built again once its backoff has passed, and no lookup is asked of it during the backoff", test: "shoal-client/src/client/routing.rs::tests::a_failed_build_is_tried_again_after_its_backoff", status: met }
      - unit: { text: "A lookup of a member's name that never answers is given up at the node pool's connection timeout, and its runs go through the endpoints", test: "shoal-client/src/client/routing.rs::tests::a_lookup_that_never_answers_is_given_up", status: met }
      - unit: { text: "A member whose name failed to resolve when the client's homes were judged is resolved again after the backoff and matched to the client's endpoint", test: "shoal-client/src/client/routing.rs::tests::a_home_whose_name_failed_is_resolved_again", status: met }
      - unit: { text: "A failing build's wait doubles from 1 s to its 30 s cap", test: "shoal-client/src/client/routing.rs::tests::a_failing_builds_wait_doubles_to_its_cap", status: met }
  - id: "I421"
    title: "Item 421: users named, none required: an unauthenticated connection holds all"
    status: done
    docs: ["../../../appendix/resolved/users-require-authentication.md"]
    description:
      why: "On a node that names users but requires no authentication, no connection authenticates at all, a client offering credentials included, so every one reads, writes and scans every table with no grant."
      what: "Users named without `auth.required` true refuse the node's start, naming every user and the setting; grants alone on an open node are left as F77 keeps them."
      details: "Reproduced on the unfixed tree, `reader`, granted a read of `Ledger` alone, wrote and read `Secret`. Found on the way, filed as item 478 (I478): a cluster member whose file requires nothing serves every client everything."
    acceptance:
      - integration: { text: "A node naming users without requiring authentication refuses to start, naming the user and `required`, where it started and let a user granted one table write and read another", test: "shoal/tests/authorization.rs::users_without_authentication_required_refuse_the_start", status: met }
      - unit: { text: "`Auth::check_required` refuses users without `required`, naming every user in order and the setting, and passes users that are required, grants alone and no auth section", test: "shoal-core/src/server/conf.rs::tests::users_without_required_are_refused", status: met }
  - id: "I422"
    title: "Item 422: an admin refusal names the cluster's admins"
    status: done
    docs: ["../../../appendix/resolved/admin-refusal-names-no-admins.md"]
    description:
      why: "The admin walk refuses a caller who is not one of `cluster.admins` by listing the admins, which tells an unprivileged caller which principals to aim at; a mutation's, a stripe resolution's and the control plane's refusals do the same."
      what: "Every admin refusal, the walk's, a mutation's at the shard and at the control plane, and a stripe resolution's, names who asked and what it may not do, never the admins, through one helper."
      details: "Reproduced on the unfixed tree, bob's refused walk, `Initialize` and `ResolveStripe` each named `alice`. The three refusals beside the walk's were found on the way and fixed in the same change; every one is built by `authorize::not_an_admin`."
    acceptance:
      - integration: { text: "A non-admin's walk is refused `Unauthorized` naming the caller and no admin", test: "shoal/tests/cluster_fixture.rs::a_walk_needs_an_admin", status: met }
      - integration: { text: "A non-admin's mutation is refused `Unauthorized` naming the caller and no admin", test: "shoal/tests/cluster_fixture.rs::admin_mutations_require_principal_and_operation_identity", status: met }
      - integration: { text: "A non-admin's stripe resolution is refused `Unauthorized` naming the caller and no admin", test: "shoal/tests/cluster_fixture.rs::pool_admin_is_authorized_versioned_and_idempotent", status: met }
      - unit: { text: "`not_an_admin` is `Unauthorized`, names the principal and the action, an unauthenticated connection as such, and no admin", test: "shoal-core/src/server/authorize.rs::tests::an_admin_refusal_names_who_asked_and_no_admin", status: met }
  - id: "I431"
    title: "Item 431: a client holds no scanned row or listed entry to where it came from"
    status: done
    docs: ["../../../appendix/resolved/scanned-keys-held-to-their-page.md"]
    description:
      why: "A client's reader never holds a page's row to a tablet the page asked, nor a listed entry's path to its row's key, so a hostile node could have a scan hand a row out twice or a listing list an object it invented."
      what: "Every key a page's body hands out is held to what its page asked, a tablet it asked and its answer did not refuse and, on a keyed page, never before its tablet's cursor, and every listed entry to its row by the route key of its path's hash, before anything of the page is handed out."
      details: "Reproduced on the unfixed tree, a page that asked tablets 3 and 7 handed out a row of tablet 5, and a node keying `invented/x` wrongly had it listed. `PageExpect` carries `PageKeys` (the page's tablets, the answer's refusals and the page's cursors), held by `RowsPage::read_as` and `PartitionPage::read`; `ArchivedListedObject::check_under` holds an entry by `ObjectOps::router`. The cursor hold goes past the item's fix direction, the same fault within a tablet. `colliding_paths_are_each_listed` lists a real 64-bit collision found by `find_two_colliding_paths` (rho, 2.4 s) in place of `force_path_key`."
    acceptance:
      - unit: { text: "A page of rows, partitions or ordered entries with any key in a tablet its page did not ask, or in one its answer refused, is refused whole and hands out nothing", test: "shoal-proto/src/shared/protocol/scan/rows.rs::tests::a_page_holding_a_key_outside_what_it_asked_hands_out_none", status: met }
      - unit: { text: "A keyed page's key before its tablet's cursor, or at an uncut cursor's key, is refused whole, and one at a cut cursor's key is read", test: "shoal-proto/src/shared/protocol/scan.rs::tests::a_page_of_partitions_holding_a_key_outside_what_it_asked_hands_out_none", status: met }
      - integration: { text: "A listed entry whose path's route key is not its row's key is refused whole, in the reader and end to end against a node that keys a path wrongly, failing on the unfixed tree", test: "shoal/tests/listings.rs::an_entry_under_a_row_its_path_does_not_key_is_refused", status: met }
      - integration: { text: "`colliding_paths_are_each_listed` lists two paths whose `path_key`s truly collide, with no fault armed", test: "shoal/tests/listings.rs::colliding_paths_are_each_listed", status: met }
      - integration: { text: "No page a correct node answers is refused, every scan, listing and ordered suite passing, the cluster fixture's scan and listing rows included", test: "shoal/tests/cluster_fixture.rs::a_scan_survives_a_copy_killed_under_a_page", status: met }
  - id: "O190"
    title: "O190 A listing shares a recently read row whole"
    status: done
    optional: true
    needs: ["F158"]
    docs: ["../../../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page"]
    description:
      why: "A row a get left resident as its archive's bytes is shared whole by a listing's page, so its inline bytes count against the page's work and draw: at 16 KiB 78 pages against 23."
      what: "A listing of recently read rows captures each as its fields on the loop, built from its archive's bytes without its inline bytes, so its pages cost no more than one of loaded rows; measured in process, as decided with the user."
      details: "Ways 1 and 3 were rejected: an archived listing runs about 25 times slower, paced by its device, and a shared row is copied whole at its fold, so counting it by its fields would hold bytes undrawn. A lab check beside the cell is left as optional work (o190-beside-the-cell)."
    performance:
      labels: ["Shared whole", "Fields"]
      note: "In process on europa (Ryzen 9 7945HX, powersave, taskset -c 12-15, europa's tmdb node stopped, reef's idle-weighted planner on cpu 15), the Optane's XFS, 20,000 inline objects each got after a restart, eight listings a size alternating fields and shared whole through `faults::capture_resident_whole`; medians and ranges of the first of two runs, the second agreeing (411,360 against 293,318 at 16 KiB). `what_a_listing_costs_an_entry`."
      metrics:
        - name: 16 KiB read since a restart, entries a second
          key: listing-16k-read
          better: higher
          before: [294761, 289832, 297853]
          after: [414234, 369689, 442998]
        - name: 16 KiB read since a restart, bytes walked an entry
          better: lower
          before: 16704
          after: 320
        - name: 16 KiB read since a restart, pages
          better: lower
          before: 81
          after: 21
        - name: 16 KiB read since a restart, loop ns an entry
          better: lower
          before: [747, 740, 754]
          after: [887, 796, 892]
        - name: 1 KiB read since a restart, entries a second
          better: higher
          before: [555745, 322903, 562299]
          after: [571873, 326292, 586449]
    acceptance:
      - unit: { text: "An archived row's fields, built without its inline bytes, equal its loaded row's fields, and are none where it holds no inline bytes", test: "shoal/tests/buckets.rs::an_archived_rows_fields_are_its_loaded_rows_fields", status: met }
      - integration: { text: "A listing of rows each read since a restart hands its pages each row's fields alone, every row resident, failing on the unfixed tree", test: "shoal/tests/listings.rs::a_recently_read_row_is_listed_as_its_fields", status: met }
      - integration: { text: "No listing's body carries an object's bytes, resident, archived or recently read", test: "shoal/tests/listings.rs::a_listing_never_carries_an_objects_bytes", status: met }
      - perf: { text: "A listing of 16 KiB inline objects each read since a restart lists faster than when they were shared whole, walking 320 bytes an entry in as many pages as rows captured as their fields do", metric: listing-16k-read, at-least: 310000 }
  - id: "I432"
    title: "Item 432: a fixture cluster's initialization finds no control leader under load"
    status: done
    docs: ["../../../appendix/known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable"]
    description:
      why: "Under a workspace run's load a fixture cluster of two voters, both reachable, elected no control leader for the fifteen seconds its initialization is asked again for, and its refusal could not say why."
      what: "A start refused for want of a control leader, or slow, carries every node's control metrics and how each try of its proposal ended, and the rows that met it were looped on btrfs without meeting it; the cause moved to i432-cause."
      details: "The split was the user's choice for a loop that met nothing (2026-12-06). I432l ran the five rows beside the seven heaviest ten rounds on btrfs `target/` (150 starts, slowest 803 ms, no `NotLeader`), and I432s the whole fixture on btrfs with the tmdb node running (330 starts, p99 654 ms). The cause, its reproduction and the before-and-after loop are i432-cause's."
    acceptance:
      - integration: { text: "A fixture start whose initialization is refused for want of a control leader fails naming every started node's control metrics and transitions, and how each try of the proposal ended", test: "shoal/tests/cluster_fixture.rs::an_initialization_without_a_leader_names_every_nodes_control_metrics", status: met }
  - id: "i432-cause"
    title: "Item 432's cause: a loaded fixture start finds no control leader"
    status: blocked
    needs: ["I432"]
    docs: ["../../../appendix/known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable"]
    description:
      why: "A fixture cluster's start went fifteen seconds with no control leader, both voters reachable, in four of sixteen workspace runs on europa's btrfs root, and why is not known."
      what: "The cause is named from a failure's control metrics and fixed, with a row that reproduces it on the tree before the fix."
      details: "Blocked on item 432's next failure. I432 made every such failure print every node's control metrics (`CONTROL_METRICS`: changes of standing, vote and append answer times on both ends, vote saves) and how each try of its proposal ended, but neither its loop (I432l) nor the whole fixture on btrfs with the tmdb node running (I432s) met it, and none of the thirty-six workspace runs on `/optane` since 2026-11-26 has. Read the next failure's vote answer and vote save times first; the item's fix direction says what each shape would mean."
    acceptance:
      - integration: "The cause, named from a failure's control metrics, is reproduced by a row that fails with item 432's text on the tree before the fix and passes on it"
      - integration: "The five rows that met item 432, beside the seven heaviest at six threads with their directories on europa's btrfs `target/`, run ten rounds with no start failing, and the slowest initialization a round is recorded before and after the fix (init-ms)"
  - id: "O191"
    title: "O191 A listing of inline objects reads its fields records a few at a time"
    optional: true
    needs: ["m26-exit"]
    docs: ["../../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job"]
    description:
      why: "M26's exit listed 16 KiB inline objects at 3.0 entries a device read and 1,268 device bytes an entry on the Zen1 hosts, against 336 walked, since each merge job writes less than one row a tablet and a tablet's fields records lie in about 64 jobs' stretches."
      what: "A listing of inline objects reads its fields records many to a read, by one of three ways measured on M26's exit's harness first."
  - id: "O192"
    title: "O192 A segment's merge holds its shard's thread for milliseconds a poll"
    optional: true
    needs: ["X21"]
    docs: ["../../../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll"]
    description:
      why: "X21 timed every poll of a compaction job by its own cpu: half of a table's job polls ran past 100 µs, the longest 16 to 33 ms in process and 42 to 138 ms on the side cluster's Zen1 hosts, since a merge writes a segment's sorted partitions through a stream writer that yields only when a buffer waits."
      what: "A segment's merge runs in a task queue of its own at the write queue's 500 µs goal and gives its shard up between items in every phase, so no poll of it holds a write behind it for milliseconds."
  - id: "I428"
    title: "Item 428: a slim capture keeps every member's scan figures"
    status: done
    docs: ["../../../appendix/resolved/slim-scan-figures.md"]
    description:
      why: "A slim capture keeps every member's scan figures in every second's sample, even where nothing scans, so most of a slimmed object A/B is figures no report reads."
      what: "`bench slim --drop-scans` drops every member's scan figures from the nodes' series of every arm, and the store lab's fetches pass it, so an object A/B's slim is small enough to commit again; a slim not asked is as it was."
      details: "Reproduced on the unfixed tree: a slim kept a sample's `{\"titan\": ScanFigures { driver: .. pages: 1 ..`. The item's fix direction, dropping them unless the arm's series are kept, was rejected with the user: `ab-report.py`, `m23-report.py`, `m27-exit-report.py` and `o191-report.py` read the members' scan figures from slims, several of arms no `--keep-series` names, though the item said none did. M23's drivers capture re-slimmed by today's build is 13.4 MB, 12.0 MB of it scan figures, and 1.4 MB with `--drop-scans`. `stores-lab.sh`'s `fetch` and `ab-fetch` refuse by name an `ADM` built before the flag."
    acceptance:
      - unit: { text: "A slim asked drops every sample's scan figures and scan steps by shard, keeps everything else of each sample and compares as the whole capture does; a slim not asked keeps the nodes' series whole", test: "shoaladm/src/bench/store.rs::tests::slim_drops_scan_figures_when_asked", status: met }
  - id: "I433"
    title: "Item 433: a run's trailer whose footer offset and length overflowed was read"
    status: done
    docs: ["../../../appendix/resolved/run-trailer-overflow.md"]
    description:
      why: "F76's run open summed its trailer's footer offset and length unguarded, so a corrupt trailer panicked a debug build and had a release build read past off_t or ask glommio for a terabyte's buffer."
      what: "The sum is checked, and a run whose trailer names a footer past its file is refused as corrupt, never read."
  - id: "I453"
    title: "Item 453: a key of an undeclared table whose whole hash another key's has shares its partition"
    status: done
    docs: ["../../../appendix/resolved/key-named-for-every-table.md"]
    description:
      why: "A table that declares no order identifies a partition by its whole key's 64-bit hash and refuses no colliding insert, so the second key silently replaces the first's row, and every query of either reaches it."
      what: "Every table's query names its key beside its identity and every read and write holds the partition's live row to it, a colliding insert refused `KeyCollision`; every intent logged today keeps its bytes, names riding forms a cluster logs past wire 26."
  - id: "O193"
    title: "O193 An order index's runs grow as the log of its commits"
    status: done
    optional: true
    needs: ["F162"]
    docs: ["../../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits"]
    description:
      why: "F162 merges by tiering, three runs a level, so a long-lived index holds 14 runs after 1,000 commits and 24 after 100,000, each a covering page's index read and a probe's false positives."
      what: "An index's oldest run takes in the stretch of four right above it once they hold a quarter of it (lazy leveling, ratio 4), so an index whose live entries stop growing holds a bounded number of runs."
      details: "Chosen with the user on 2026-12-08 over leveling above level 2 and a log behind the delta. In process on europa, where the live entries stop growing: 15 runs at the most against 21 and a covering page's index reads from the device at 0.39 of tiering's, for 1.25 times the rewrites, the writes a second unmoved. Its record is `shoal-spike-scan/results/o193/README.md`."
    acceptance:
      - unit: { text: "`plan` over 100,000 commits with a live set of 300 commits' worth holds at most 13 runs where tiering holds 24, its rewrites within 1.05 times tiering's; while the entries grow it holds no more runs than tiering, its rewrites within tiering's and 1.5; and levels never fall, with merges landing one to three commits late and a level at once at merge speeds 16 to 140", test: "shoal-core/src/server/tables/storage/fs/order_index/merge.rs::tests::a_bounded_index_holds_its_runs_by_its_oldest", status: met }
      - integration: { text: "The real index takes a stretch of four right above its oldest run into it, dropping its removals; its ranges and probes agree with a model across commits, merges and reopens; and a commit landing under such a merge strands no run", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_stretch_above_the_oldest_run_is_taken_into_it", status: met }
      - performance: { text: "On the harness's bounded shape the most runs an index held falls against the tiered side, the ranges apart: 15 against 21", test: "shoal/tests/order_runs.rs::what_an_index_of_many_commits_costs", status: met }
      - performance: { text: "On the bounded shape a covering page's index pages read from the device fall against the tiered side, the ranges apart: 2.58 [2.33, 3.41] against 6.72 [5.61, 10.21]", test: "shoal/tests/order_runs.rs::what_an_index_of_many_commits_costs", status: met }
      - performance: { text: "On the growing shape an entry's rewrites stay within 1.35 times the tiered side's, 6.93 against 5.87, and inserts a second overlap it", test: "shoal/tests/order_runs.rs::what_an_index_of_many_commits_costs", status: met }
  - id: "I484"
    title: "Item 484: an order index's figures never counted the pages its ranges read"
    status: done
    needs: ["F162"]
    docs: ["../../../appendix/resolved/order-index-page-reads-counted.md"]
    description:
      why: "`OrderFigures::page_reads` and `page_hits` were declared with F162 and never incremented, and `OrderStats` carried neither, so what an index's runs cost a read showed only as a scan's device bytes."
      what: "Every page an index's range reads from a device or finds cached is counted on the index beside its range, and a node's `OrderStats` carries both and the most runs an index held."
      details: "Found reading the order index for O193 (2026-12-08) and fixed in the same node."
    acceptance:
      - unit: { text: "Two ranges that read pages from the device and found them cached leave the index's figures counting each, the reads and the hits apart", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::an_indexs_range_reads_are_counted_in_its_figures", status: met }
  - id: "O194"
    title: "O194 A shard's allocator walks its whole heap every 10,000 slow allocations"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations"]
    description:
      why: "mimalloc collects a thread's whole heap every 10,000 slow-path allocations, which on a loaded lab shard was some thirty walks a second of about 600 µs each, inside whatever poll allocated, the order index's longest among them."
      what: "Every unit shoaladm renders runs mimalloc's periodic collection at its ceiling, a hundred times rarer, measured beside the lab's cell to hold no more memory and evict no more than mimalloc's default."
      details: "Planned with the user on 2026-12-09. The unit line as item 353's purge delay was placed, then the lab's reference cell at one build, side A put back to mimalloc's default by the drop-in, at 6 GiB and at 1350 MiB a node, the memory gate 5% at the medians, the user's choice. The record is `shoal-spike-scan/results/o194/README.md`."
    acceptance:
      - unit: { text: "Every unit shoaladm renders sets `Environment=MIMALLOC_GENERIC_COLLECT=1000000` once, in its service before its start, for a node alone, plaintext or colocated", test: "shoaladm/src/deploy/unit.rs::every_unit_collects_its_allocators_heap_at_its_ceiling", status: met }
      - performance: { text: "On the lab cell at 6 GiB each host's resident set, loaded and at rest, is at most 5% above the default side's at the medians: 1.018 to 1.044, the ranges overlapping, and 0.905 to 1.033 beyond the rows and indexes", status: met }
      - performance: { text: "On the lab cell at 6 GiB no node evicts a partition for its memory on either side", status: met }
      - performance: { text: "On both legs the cell's inserts a second stay within 5% of the default side's, and its insert and get p99 within max(1.10 × default, default + 0.1 ms) at the medians: 0.996 to 1.034 and 0.982 to 1.011", status: met }
      - performance: { text: "On the pressured leg the partitions each host evicts for its memory are at most 5% above the default side's at the medians: 0.973 to 1.031 over both arms", status: met }
  - id: "O195"
    title: "O195 A shard returns what it freed to the kernel in bursts of milliseconds"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds"]
    description:
      why: "mimalloc returns a thread's freed memory once its 100 ms delay passes, every range due at once, which on a loaded lab shard was 24 to 55 bursts past 100 µs in 42 s, up to 3.7 ms, inside whatever poll freed, the order index's reap and sync among them."
      what: "Measured, not taken: no setting of mimalloc's (shorter delays, no extended delay, MADV_FREE, no huge pages, v3) bounds a shard's bursts, and the purge off, the only one under the gate, evicts at every check past a node's memory; the purge stays at 100 ms, and a purge budget in a fork is O219."
      details: "Planned with the user on 2026-12-10: a sweep in process on europa (`what_a_merge_holds`, 256 in flight, one run a process, `o195-bursts.bt`), each side a setting of mimalloc's (100 ms, off, `PURGE_EXTEND_DELAY=0`, 50, 25 and 10 ms, `MADV_FREE`, no huge pages, v3 at 1 s and at 100 ms); a stop for the user to choose the lever; then the lever beside the lab's cell. A burst is a thread's returns back to back, each begun within 20 µs of the last one's end. Swept: at 100 ms 231 bursts past 100 µs a 30 s run, the longest 1.0 to 2.5 ms, and only the purge off met the gate. Traced at the user's choice: a burst lands in whatever allocation or free next touches a due segment, and what empties the pages is the shard's whole churn. Chosen for the lab, the purge off was first measured in process at a node memory of 4 GiB: it evicted at every check (171.5 passes a run against 11.5, 1.70 times the partitions), so the user closed O195 as measured and not taken. The record is `shoal-spike-scan/results/o195/README.md`."
    acceptance:
      - feature: { text: "The sweep in process on europa is recorded in `shoal-spike-scan/results/o195/`: every side's bursts of returns past 100 µs and the longest, its returns a second, faults and TLB shootdowns, its resident set, its inserts a second and its merge polls, four rounds a side at 256 in flight", test: "shoal-spike-scan/results/o195/inproc.sh", status: met }
      - performance: { text: "In process on europa at 256 in flight, the lever taken holds every shard's bursts of returns (madvise and munmap back to back) under 500 µs in every round, and those past 100 µs a run at most a quarter of 100 ms's at the medians: no setting met it but the purge off, which was not taken", status: unmet }
      - unit: { text: "Every node shoaladm deploys runs the lever taken, held by a test of what it renders or links: no lever was taken", status: unmet }
      - performance: { text: "On the lab cell at 6 GiB each host's resident set, loaded and at rest, is at most 5% above side A's at the medians, and no node evicts a partition for its memory on either side: not run", status: unmet }
      - performance: { text: "On both legs the cell's inserts a second stay within 5% of side A's, and its insert and get p99 within max(1.10 × side A's, side A's + 0.1 ms) at the medians: not run", status: unmet }
      - performance: { text: "On the pressured leg at 1350 MiB the partitions each host evicts for its memory are at most 5% above side A's at the medians: not run; in process at a 4 GiB node memory the purge off evicted 1.70 times the partitions", status: unmet }
      - performance: { text: "On titan and hyperion beside the cell the shards' bursts of returns past 100 µs and their TLB shootdowns a second are not above side A's: not run", status: unmet }
  - id: "O198"
    title: "O198 A page past a shard's scan places waits on the shard"
    status: done
    optional: true
    needs: ["I446"]
    docs: ["../../../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard"]
    description:
      why: "Since item 446's fix a place freed while one principal's scans outnumber a shard's places is held for the scan shed longest ago, idle until that scan asks again, up to a 250 ms shed wait at every handoff."
      what: "A page that finds its shard's scan class full waits in the shard's place queue, four a place, its first draw given back, and takes a freed place in the share's order, so no place idles while a page waits; a full queue's door displaces the page it ranks last. Applied on 2026-12-10, once measured."
      details: "Planned with the user on 2026-12-10. M27's exit again read 106 covering pages a second at 16 ordered scans in flight on europa's SSD against 642 at one, never attributed. First an in-process measurement (`what_scans_past_a_shards_places_read`, ignored, one shard of two places, 1 to 16 fresh ordered scans of one principal in flight, resident and archived); the queue was built only if, resident, 16 at once read under 0.8 times the pages a second of 2 at once, and it read 0.0006 times. The queue holds 4 pages a place; its door is fair by the share's rule, so a lone principal may fill it and a page finding it full displaces the one ranked last if that ranks behind it. A freed place goes to the queued page whose principal, then scan, holds the fewest places (`FairShare::next`), so `admit`'s give-way and item 463's `asked_again` are gone. Before and after in process on europa only, as the user chose: 16 at once reads 1.34 times two's resident covering pages, but its page p99 is 44 times two's p50, since six are shed past the queue, which O220 files. The record is `shoal-spike-scan/results/o198/README.md`."
    acceptance:
      - perf: { text: "In process on europa, on one shard of two places, 16 ordered scans of one principal at once read at least 0.9 times the pages a second of 2 at once, resident, at the medians of four rounds (o198-resident-16-over-2)", metric: o198-resident-16-over-2, at-least: 0.9 }
      - perf: { text: "The same, archived after a restart with every partition read from the device (o198-archived-16-over-2)", metric: o198-archived-16-over-2, at-least: 0.9 }
      - perf: { text: "At 16 at once and resident, the page p99 is at most 2 x (16/2) times the page p50 at 2 at once, so no page waits past twice its fair turn (o198-resident-p99-over-turn)", metric: o198-resident-p99-over-turn, at-most: 16 }
      - unit: { text: "The queue's model: sixteen scans of one principal on a class of two with a queue of eight leave no place free while a page is queued, every scan takes a place within a queue's length of handoffs, and two principals split the places", test: "shoal-core/src/server/scan_shares.rs::one_principals_scans_on_a_class_of_two_take_turns", status: met }
      - unit: { text: "A page finding the queue full displaces the queued page the share's rule ranks last, if that page ranks behind it, and is shed as today otherwise", test: "shoal-core/src/server/scan_shares.rs::the_door_takes_back_a_principals_share_and_a_scans_turn", status: met }
      - integration: { text: "A scan page that finds its shard's class full is queued, not shed, gives its first draw back while it waits, and is answered once a place frees", test: "shoal/tests/scans.rs::a_page_past_its_shards_places_waits_and_starts_as_one_frees", status: met }
      - integration: { text: "A queued page its client cancels, or whose connection ends, holds no queue slot and is never started", test: "shoal/tests/scans.rs::a_queued_page_cancelled_holds_no_slot", status: met }
      - integration: { text: "Item 446's six ordered scans over one place a shard still all read every row, the time its scans take printed before and after", test: "shoal/tests/ordered_pages.rs::scans_past_a_shards_places_are_served_in_turn", status: met }
    performance:
      labels: ["48887fa2", "O198"]
      note: "In process on europa, `what_scans_past_a_shards_places_read` (ignored, `shoal/tests/ordered_pages.rs`) in each side's release build: one standalone shard at its default two scan places on cpu 8, the client on cpus 12 to 14, 64 sensors of 100 days on the Optane, each unit a fresh ordered scan of one sensor's days, 10 s arms, the governor powersave, the tmdb node running. Sides A B B A, each run a process of two rounds, four rounds a side; each ratio taken within a round, its median and range. Resident and after a restart that evicts every partition; covering pages are the index's entries alone. Whole rows met criteria 1 and 2 too: 1.06 [1.06, 1.08] resident and 0.95 [0.90, 1.01] archived. The p99 over two's p50 was 19.0 for resident whole rows."
      metrics:
        - name: Resident covering pages, 16 at once over 2
          key: o198-resident-16-over-2
          better: higher
          before: [0.0007, 0.0006, 0.0007]
          after: [1.3379, 1.3162, 1.3647]
        - name: Resident whole rows, 16 at once over 2
          key: o198-resident-rows-16-over-2
          better: higher
          before: [0.0016, 0.0015, 0.0018]
          after: [1.0647, 1.0639, 1.079]
        - name: Archived covering pages, 16 at once over 2
          key: o198-archived-16-over-2
          better: higher
          before: [0.0007, 0.0007, 0.0007]
          after: [1.3167, 1.3007, 1.3491]
        - name: Archived whole rows, 16 at once over 2
          key: o198-archived-rows-16-over-2
          better: higher
          before: [0.0269, 0.0255, 0.0296]
          after: [0.9452, 0.9015, 1.0069]
        - name: Resident covering pages, 16 at once, page p99 over 2's p50
          key: o198-resident-p99-over-turn
          better: lower
          before: [28779.5, 23007.6, 30707.8]
          after: [44.3, 43.2, 45.3]
        - name: Resident covering pages a second, 16 at once
          key: o198-resident-pages-16
          better: higher
          before: [18.4, 16.7, 18.7]
          after: [35345.1, 35163.1, 35482.7]
  - id: "O220"
    title: "O220 A page shed past a shard's place queue waits out its client's shed wait"
    status: done
    optional: true
    needs: ["O198"]
    docs: ["../../../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait"]
    description:
      why: "Since O198 a shard queues four pages a place; sixteen scans on two places leave six shed at the queue's door, each asking again after a 2 to 250 ms client wait: page p99 3.26 ms, 44 times two's p50."
      what: "A shard's place queue holds as many pages as it drains in the client's least shed wait, never under four a place nor over 32, so a page is shed only where waiting in the queue would cost it more. Applied on 2026-12-19, measured in process."
      details: "Found by O198's in-process measurement on europa (2026-12-10), the criterion it missed: one shard of two places, sixteen fresh ordered scans of one principal at once, about 8,900 door sheds a 10 s arm; whole rows' p99 was 19 times, and where a device's share binds 7.8 times. Planned with the user on 2026-12-19: the queue bound by how fast it drains (the mean time between pages placed from it while it holds more, against the client's least shed wait of 2 ms, `SCAN_SHED_WAIT_LEAST`), measured in process on europa only, as O198 was. A client wait kept short cannot serve, since tokio's timer waits in whole milliseconds, 27 pages' time at 74 µs; the door saying how long would need a wire and meet the same timer. Built as `QueueDrain` in `shard/walk.rs`; before and after at sixteen at once no page is shed and the p99 is 9.0 times two's p50 against 46.0. Whole rows at 32 still shed where their queue drains about seventeen in 2 ms, as the bound means. The record is `shoal-spike-scan/results/o220/README.md`."
    acceptance:
      - perf: { text: "In process on europa, on one shard of two places, 16 ordered scans of one principal at once, resident covering pages, the page p99 is at most 16 times the page p50 at 2 at once, at the medians of four rounds (o198-resident-p99-over-turn)", metric: o198-resident-p99-over-turn, at-most: 16 }
      - perf: { text: "The same arm reads at least 1.3 times the pages a second of 2 at once, so the queue's bound costs no rate (o198-resident-16-over-2)", metric: o198-resident-16-over-2, at-least: 1.3 }
      - perf: { text: "At 16 at once, resident whole rows, the page p99 is at most 16 times the page p50 at 2 at once (o220-resident-rows-p99-over-turn)", metric: o220-resident-rows-p99-over-turn, at-most: 16 }
      - perf: { text: "At 32 at once, resident covering pages, the page p99 is at most 32 times the page p50 at 2 at once, twice a fair turn (o220-resident-32-p99-over-turn)", metric: o220-resident-32-p99-over-turn, at-most: 32 }
      - unit: { text: "The queue's drain: four a place with nothing measured, as many pages as it drains in the least shed wait when it drains fast, never under four a place nor over 32, each interval moving the mean an eighth, and an interval across an empty queue never counted", test: "shoal-core/src/server/shard/walk.rs::a_place_queue_holds_what_it_drains_in_a_shed_wait", status: met }
      - integration: { text: "While the queue drains faster than a shed waits, a page past four a place is queued, not shed, and answered once a place frees", test: "shoal/tests/scans.rs::a_page_past_four_a_place_waits_while_the_queue_drains_fast", status: met }
      - integration: { text: "With no drain measured, a page past four a place is still shed by name, the class's pages and the queue's named in its refusal", test: "shoal/tests/scans.rs::a_page_past_the_queue_is_shed_by_name", status: met }
    performance:
      labels: ["4179fa32", "O220"]
      note: "In process on europa, `what_scans_past_a_shards_places_read` (ignored, `shoal/tests/ordered_pages.rs`) in each side's release build, as O198 ran it: one standalone shard at its default two scan places on cpu 8, the client on cpus 12 to 14, 64 sensors of 100 days on the Optane, each unit a fresh ordered scan of one sensor's days, 1 to 32 at once, 10 s arms, the governor powersave, the tmdb node running. Sides A B B A on 2026-12-19, each run a process of two rounds, four rounds a side; each ratio taken within a round, its median and range, every range here apart from the other side's. Archived whole rows, which a device's share binds, moved nothing. Record: `shoal-spike-scan/results/o220/README.md`."
      metrics:
        - name: Resident covering pages, 16 at once, page p99 over 2's p50
          key: o198-resident-p99-over-turn
          better: lower
          before: [46.0, 45.6, 47.3]
          after: [9.0, 8.5, 9.3]
        - name: Resident covering pages, 16 at once over 2
          key: o198-resident-16-over-2
          better: higher
          before: [1.3735, 1.3499, 1.395]
          after: [1.4594, 1.4216, 1.5256]
        - name: Resident whole rows, 16 at once, page p99 over 2's p50
          key: o220-resident-rows-p99-over-turn
          better: lower
          before: [20.4, 20.2, 20.4]
          after: [12.0, 11.4, 12.0]
        - name: Resident covering pages, 32 at once, page p99 over 2's p50
          key: o220-resident-32-p99-over-turn
          better: lower
          before: [50.7, 50.6, 52.1]
          after: [19.4, 19.2, 19.7]
        - name: Resident covering pages, 32 at once over 2
          key: o220-resident-32-over-2
          better: higher
          before: [1.3015, 1.2688, 1.3186]
          after: [1.4238, 1.3855, 1.4491]
        - name: Resident whole rows, 32 at once, page p99 over 2's p50
          key: o220-resident-rows-32-p99-over-turn
          better: lower
          before: [43.3, 42.5, 43.5]
          after: [29.1, 28.5, 29.5]
        - name: Door sheds a 10 s arm, resident covering pages, 16 at once
          key: o220-resident-16-door-sheds
          better: lower
          before: [8886.5, 8701, 9035]
          after: [0, 0, 0]
  - id: "O221"
    title: "O221 A failing member's append reads its batch of entries at every retry"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry"]
    description:
      why: "openraft reads an append's batch of entries, up to 8 MiB, before it sleeps its backoff, so a cut member still fed from the log is read a batch for at every retry: once a second a group, ten while a forced purge waits."
      what: "A retry to a member that does not answer reads no batch of entries until it is about to send to a member that answers. Applied on 2026-12-20 in the openraft fork, measured by a fixture row."
      details: "Found by item 464's fix (2026-12-10), which keeps a heartbeat's pace of retries to the moments a forced purge waits on them because of this cost. Planned with the user on 2026-12-20: in the openraft fork a replication task that is backing off sleeps first and sends an append with no entries at the member's matching point, reading the batch only once an answer clears the backoff (shoal's networks send one append at a time, so the answer is seen before the next is built); `GroupPeer::backoff` keeps its pace; shown by a fixture row that counts the appends carrying entries to a cut member, run before and after. Built as the fork's `0cd023b` (`StreamState::next_request`), with a shard's asked-for replication report carrying what its appends to each member came to (`MemberAppends`). Before and after on europa, three runs a side: 35 appends carrying entries to the cut member in each 10 s window before, 1,498 to 1,551 entries, and none after."
    acceptance:
      - unit: { text: "A replication stream backing off sends an append with no entries at the member's matching point and reads nothing from the log; once an answer clears the backoff its next append carries the batch, read once, with no sleep; an empty commit sync is still sent once and cleared", test: "../openraft/src/replication/stream_state.rs::tests::a_retry_backing_off_reads_no_entries_until_answered", status: met }
      - integration: { text: "With a member's data lanes cut under writes, no append carrying entries is sent to it past its first failure while its retries go on, and healed it converges, fed its batch at its first answered retry", test: "shoal/tests/cluster_fixture.rs::a_cut_member_is_sent_no_entries_until_it_answers", status: met }
      - perf: { text: "The appends carrying entries sent to a cut member over the fixture row's window, past its first failure, counted before (the fork at dbb48d2) and after on europa, are none after (o221-cut-member-data-appends)", metric: o221-cut-member-data-appends, at-most: 0 }
    performance:
      labels: ["fork dbb48d2", "fork 0cd023b"]
      note: "`a_cut_member_is_sent_no_entries_until_it_answers` (`shoal/tests/cluster_fixture.rs`) on europa, the fixture in the repository's `target/` on btrfs, the tmdb node running: three nodes of one shard each, factor three, node two's data lanes cut both ways, about 50 writes a second through node zero; counted from nodes zero and one's `GROUPS` answers over the 10 s after every group of the table was led from them and two seconds more. Three runs a side, the unfixed stream first, each figure [median, lo, hi]. Every append to the cut member failed on both sides: 822 to 837 in each window."
      metrics:
        - name: Appends carrying entries to a cut member past its first failure, over the row's 10 s window
          key: o221-cut-member-data-appends
          better: lower
          before: [35, 35, 35]
          after: [0, 0, 0]
        - name: Entries those appends carried, each read from the log, over the row's 10 s window
          key: o221-cut-member-entries
          better: lower
          before: [1547, 1498, 1551]
          after: [0, 0, 0]
  - id: "O199"
    title: "O199 A shard's tick builds its whole replication report"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop"]
    description:
      why: "Every tick builds every group's replication report on a shard's loop, openraft's metrics cloned, compares it whole and sends a clone: 415 µs of a Zen1 shard's 450 µs tick."
      what: "A tick only starts its report, which is built 16 groups a step on the loop's second inbox, each group's usage summed again only once its table's map changed, and sent behind an `Arc`, so the report holds a Zen1 shard's loop about 32 µs a step at the mean where it held it 466 in one."
      details: "Found by O160's measurement (2026-11-28). The first fix (`5f350668`, the report built in place and sent by `Arc`) took a Zen1 shard's tick:report from about 420 µs to about 240 in a quick lab pass, the rest memory-bound in every group's cold state; the user chose to cache usage and build in steps (2026-12-12, `c866ad9d`)."
    acceptance:
      - unit: { text: "A paged index's delta bytes, kept by every change, equal a pass over its delta through applies, replacements, removals and a flush", test: "shoal-core/src/server/tables/storage/fs/index/mod.rs::tests::the_delta_heap_kept_by_every_change_equals_a_pass", status: met }
      - unit: { text: "A group's tablet usage summed in place equals the sums over a copy of its table's usage", test: "shoal-core/src/server/tables/storage/fs/map.rs::tests::a_groups_usage_summed_in_place_equals_the_copys", status: met }
      - unit: { text: "A map's usage version moves with every change to its counters and nothing else, and a map opened again never takes its last one's", test: "shoal-core/src/server/tables/storage/fs/map.rs::tests::a_maps_usage_version_moves_with_every_change_and_is_its_own", status: met }
      - integration: { text: "Every `report:*` part of a tick's report is counted once each step that builds it, and every step's whole hold, in a `loop-profile` build", test: "shoal/tests/cluster_fixture.rs::a_ticks_and_a_sealed_segments_parts_are_counted", status: met }
      - integration: { text: "The control thread's replication view holds each shard's groups as that shard's own report has them", test: "shoal/tests/cluster_fixture.rs::a_replication_view_holds_each_shards_own_groups", status: met }
      - perf: { text: "The report's hold on a Zen1 shard in the cell's rw50, its tick's and its steps' at the mean, is at most 60 µs in a `loop-profile` build, where it was 466 in one (report-hold-us)", metric: report-hold-us, at-most: 60 }
      - feature: { text: "The before and after is recorded on O199's entry, side-rounds of the cell alone on the `m23` side cluster", test: "shoal-spike-scan/results/o199/report.md", status: met }
    performance:
      labels: ["Whole a tick", "In steps"]
      note: "The cell alone on the `m23` side cluster (2026-12-12), eight side-rounds A B B A A B B A of `loop-profile` builds, A at `e9248cb2` (the report timed by its parts, built whole each tick) and B at `c866ad9d`; titan and hyperion (Zen1, 7.0.0-48) and europa (7.0.0-44) at `performance`. Each figure is `rw50`'s, the median of a side's four rounds' means over its 120 s measured, every shard of a member summed, with their range; every range is disjoint from the other side's. The report's hold is A's `tick:report` and B's `step:report`, the mean over all of a report's steps. B's last step alone sums its parts to 61.8 µs on titan and 62.6 on hyperion, 30 and 31 of them the loop profile's own figures, which only this attribution build carries: about 32 in a product build. The cell's read p99 and p999 do not separate. Record: `shoal-spike-scan/results/o199/report.md`."
      metrics:
        - name: The report's hold on a Zen1 shard, titan (µs)
          key: report-hold-us
          unit: µs
          better: lower
          before: [466.2, 447.9, 470.3]
          after: [31.7, 31.0, 32.1]
        - name: The report's hold on a Zen1 shard, hyperion (µs)
          key: report-hold-us-hyperion
          unit: µs
          better: lower
          before: [479.2, 478.7, 480.2]
          after: [31.5, 31.2, 31.7]
        - name: The report's hold, europa (µs)
          key: report-hold-us-europa
          unit: µs
          better: lower
          before: [180.0, 174.6, 188.6]
          after: [11.2, 10.8, 11.3]
        - name: The tick's hold, titan (µs)
          key: message-tick-us
          unit: µs
          better: lower
          before: [501.9, 482.5, 505.4]
          after: [44.3, 42.9, 44.8]
        - name: The tick's hold, hyperion (µs)
          key: message-tick-us-hyperion
          unit: µs
          better: lower
          before: [515.5, 515.2, 515.9]
          after: [45.0, 43.7, 45.5]
  - id: "O200"
    title: "O200 A segment's hand-off finds and sorts its frames in one step"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step"]
    description:
      why: "Handing a 40 MiB segment's 35,000 frames to the compactors walks every group's index and sorts the list in one step, holding a Zen1 shard's loop 1 to 4 ms, up to 8."
      what: "A hand-off walks only its segment's entries, in group order with no sort, 1,024 entries a step from the loop's second inbox, so it holds a Zen1 shard's loop about 50 µs a step where it held it about 2 ms in one; about one step of each hand-off still passed a quarter of a millisecond on Zen1, a huge page faulted in for its fresh list, until O222 kept the list."
      details: "Found by O160's measurement (2026-11-28): 96% of a sealed segment's hold, and europa's every hand-off, which runs between messages. Built as a hand-off taken in steps (`shard/handoff.rs`), each group walked to its last entry in the segment and in id order so nothing is sorted, the first step in the sweep that judged the segment and the rest from the loop's second inbox; its finish judges the segment, the checkpoints and the groups again, so it hands what a whole hand-off would at that moment. The lab A/B is the `loop-profile` builds alone, as for O199, decided with the user (2026-12-12). Its first run at 4,096 entries a step (`51713db3`) held a Zen1 shard 175 µs a step at the mean, 30 of 320 steps past 256 µs, so the step went to 1,024 (`3bd312e7`); the steps past their usual hold came about once a hand-off at both sizes, a cost a hand-off pays once, filed as O222. Since O222 (2026-12-21) that cost is attributed, a zeroed 2 MiB page faulted in for each table's fresh frame list, and removed by a list its shard's thread keeps: no step of a hand-off passed 128 µs on titan and hyperion in its A/B's measured windows, so this node's target is met on the Zen1 hosts too; its own figures below are as O200 measured them."
    acceptance:
      - unit: { text: "A segment's frames found a step at a time are those found whole, each group's walk ending at its last entry in the segment (`wal::tests`)", test: "shoal-core/src/server/wal/tests.rs::a_segments_frames_found_in_steps_are_those_found_whole", status: met }
      - unit: { text: "A hand-off in steps hands each table its frames in group and index order with no sort; a group forgotten, gone or checkpointed further between steps hands only what is left, a finish waits while a group applies short of the segment, and a group hosted since begins it again (`shard::handoff::tests`)", test: "shoal-core/src/server/shard/handoff.rs::tests", status: met }
      - integration: { text: "A segment handed three entries a step reaches its compactors whole, the checkpoints passing every note on every node and a restarted node holding the others' digest", test: "shoal/tests/cluster_fixture.rs::a_segment_handed_in_steps_reaches_its_compactors_whole", status: met }
      - perf: { text: "No hand-off holds a shard's loop past a quarter of a millisecond: the top bucket of `sealed:frames`, `sweep:frames` and `step:handoff` is 256 µs or under on titan, hyperion and europa in the cell's `loop-profile` A/B (handoff-hold-top-us)", metric: handoff-hold-top-us, at-most: 256 }
    performance:
      labels: ["Whole at its seal", "In steps of 1,024"]
      note: "The cell alone on the `m23` side cluster (2026-12-12), eight side-rounds A B B A A B B A of `loop-profile` builds, A at `c866ad9d` (the tree before O200) and B at `3bd312e7`; titan and hyperion (Zen1, 7.0.0-48) and europa (7.0.0-44) at `performance`. Each mean is `rw50`'s, the median of a side's four rounds' means over its 120 s measured, every shard of a member summed, with their range; every Zen1 range is disjoint from the other side's. The hand-off's hold is A's `sealed:frames` and B's `step:handoff`. The top bucket is the longest hold of any round on titan and hyperion, the worse of their `sealed:frames`, `sweep:frames` and `step:handoff`: 7 of B's 1,280 Zen1 steps passed 256 µs, none 512; europa's B never passed 128 µs. A first run at 4,096 entries a step (`51713db3`) held a Zen1 shard 178 µs (titan) and 171 (hyperion) a step at the mean, 30 of 320 past 256 µs. The cell's read p99 and p999 do not separate. Record: `shoal-spike-scan/results/o200/report.md`."
      metrics:
        - name: The longest hand-off hold on a Zen1 shard, its top bucket (µs)
          key: handoff-hold-top-us
          unit: µs
          better: lower
          before: 4096
          after: 512
        - name: The longest hand-off hold, europa, its top bucket (µs)
          key: handoff-hold-top-us-europa
          unit: µs
          better: lower
          before: 2048
          after: 128
        - name: The hand-off's hold on a Zen1 shard, titan (µs)
          key: handoff-hold-us
          unit: µs
          better: lower
          before: [2163.4, 2089.0, 2428.4]
          after: [50.1, 42.9, 56.4]
        - name: The hand-off's hold on a Zen1 shard, hyperion (µs)
          key: handoff-hold-us-hyperion
          unit: µs
          better: lower
          before: [1857.4, 1071.4, 2218.4]
          after: [51.1, 45.3, 52.4]
        - name: The sealing message's hold, titan (µs)
          key: message-walsealed-us
          unit: µs
          better: lower
          before: [2237.8, 2158.6, 2508.4]
          after: [73.5, 64.6, 74.8]
        - name: The sealing message's hold, hyperion (µs)
          key: message-walsealed-us-hyperion
          unit: µs
          better: lower
          before: [1919.1, 1111.6, 2281.4]
          after: [68.8, 39.6, 79.8]
  - id: "I456"
    title: "Item 456: a disk's first apply batch after cheap applies runs many bounds long"
    status: done
    docs: ["../../../appendix/resolved/apply-batch-held-to-its-bound.md"]
    description:
      why: "A rotational slice sizes a batch by what its last applies cost, so after cheap applies its next batch takes up to 128 and runs whole: on the Optane 64 applies ran 658 ms against a 50 ms bound, a read waiting 628 ms."
      what: "A batch of applies is held to its bound however cheap the applies before it were, and the test judges the bound rather than the device under it."
      details: "Found by the workspace run in `/optane/shoal-target` (2026-11-26) and fixed in the same node: a batch is issued in parts, its first apply alone and each part after it what is left of the bound holds at what an apply of the part before took."
    acceptance:
      - unit: { text: "A part of a batch is what is left of its bound holds at what an apply of the part before took, its first one apply, none once what is left holds none", test: "shoal-core/src/server/objects/store/applier.rs::tests::a_part_is_what_is_left_of_its_bound", status: met }
      - unit: { text: "A batch issued in parts holds its bound to within one apply at any cost of an apply, from a microsecond to the bound itself", test: "shoal-core/src/server/objects/store/applier.rs::tests::a_batch_of_parts_holds_its_bound_at_any_cost", status: met }
      - integration: { text: "After applies as cheap as the device makes them, a disk's batch under a 50 ms arm holds its 250 ms bound and a read among it waits for one batch, on btrfs and on the Optane", test: "shoal/tests/device_store.rs::a_disks_batch_after_cheap_applies_holds_its_bound", status: met }
      - integration: { text: "A disk's applies, every one under the slowed arm, are batched in parts each whole in flight, each batch bounded and a read behind one batch, and an SSD never batches", test: "shoal/tests/device_store.rs::rotational_applies_are_batched_and_bounded", status: met }
  - id: "I457"
    title: "Item 457: a devices test of a disk whose kernel names no cache reads the host's disk"
    status: done
    docs: ["../../../appendix/resolved/test-disk-that-names-no-cache.md"]
    description:
      why: "A test's disk facts that name no write cache leave it to the kernel, so on XFS over the Optane, which reports `write through`, the disk meant to be refused as `write cache is unknown` starts."
      what: "A test can say the kernel names no cache, and `rotational_device_with_its_cache_on_is_refused` passes whatever disk its directory is on."
      details: "Found by the workspace run in `/optane/shoal-target` (2026-11-26) and fixed in the same node: the probe's override says the kernel names no cache with `write_cache_unknown`, and the rotational stand-in keeps that word, which leaves item 252 its journal test alone."
    acceptance:
      - unit: { text: "An override can say the kernel names no write cache: it reports none whatever sysfs said, a cache it names is reported over it, and a rotational stand-in keeps its word", test: "shoal-core/src/server/devices/probe.rs::tests::an_override_can_say_the_kernel_names_no_cache", status: met }
      - integration: { text: "The cache test refuses a disk whose kernel names no cache on btrfs and on the Optane's XFS, whose kernel says `write through`", test: "shoal/tests/devices.rs::rotational_device_with_its_cache_on_is_refused", status: met }
      - integration: { text: "The cache test passes under `SHOAL_TEST_ROTATIONAL=1`, every device a stand-in disk", test: "shoal/tests/devices.rs::rotational_device_with_its_cache_on_is_refused", status: met }
  - id: "I458"
    title: "Item 458: the failed-rotation test finds the start's rotated log gone on XFS"
    status: done
    docs: ["../../../appendix/resolved/start-rotated-log-merged.md"]
    description:
      why: "`a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is` reads a rotated log the start left, gone by its second read, on the Optane's XFS, so it fails there and passes on btrfs."
      what: "What took the start's rotated log is known, and the test judges only what its failed rotation left."
      details: "Every persistent table's start rotates its log whatever it holds and hands the rotated file to its compactor, which removes it in the merge queue once merged. O192 (238e5801) loosened the assertion to \"no rotated log that was not there before\"; this node found the cause, waits for the start's rotated logs to go before the fault, and asserts the failed rotation left none."
    acceptance:
      - integration: { text: "On the Optane's XFS and on btrfs the start's rotated logs are merged and removed within 10 s, and the failed rotation leaves no rotated log behind, alone five times on each", test: "shoal/tests/intent_log_failure.rs::a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is", status: met }
      - integration: { text: "The whole intent_log_failure binary passes on the Optane's XFS and on btrfs", test: "shoal/tests/intent_log_failure.rs", status: met }
  - id: "I459"
    title: "Item 459: a killed member never seen down with the fixture's storage on the Optane"
    status: done
    docs: ["../../../appendix/resolved/unreported-member-never-judged.md"]
    description:
      why: "`maintenance_suspends_automatic_removal` kills node one and node zero still saw it `up` after 30 s, with the fixture's storage on the Optane's XFS, twice; on btrfs it passes in 17 s. `removal_grace_survives_control_leader_restart` fails there the same way, twice alone."
      what: "Why node zero's detector never judged the killed member down there is known from its children's logs, and fixed or the row made to wait on what it needs."
      details: "The control leader's detector held a member that joined after its election only from that member's first status report, so one killed before its first report tick was never called down while that leader led. Both rows kill node one about 130 ms after it joins, inside its first 200 or 250 ms interval in most runs on the Optane, where the start takes half a second. The leader now seeds every up member it holds no evidence about on every judging tick (`seed_unheard`), and `a_member_that_never_reported_is_called_down` makes the silence without the race, through `faults::withhold_reports`."
    acceptance:
      - integration: { text: "Both rows pass every workspace run at six threads in `/optane/shoal-target`, and alone there", test: "shoal/tests/cluster_fixture.rs", status: met }
  - id: "I460"
    title: "Item 460: shoaladm's metadata test assumes a target directory named target"
    status: done
    docs: ["../../../appendix/resolved/metadata-test-target-directory.md"]
    description:
      why: "`project::tests::cargo_metadata_is_read` asserts the target directory is named `target`, so it fails under any `CARGO_TARGET_DIR` of another name, such as `/optane/shoal-target`."
      what: "The test asserts the directory `CARGO_TARGET_DIR` names where it is set, and passes under any target directory."
      details: "The test now expects exactly the directory cargo was given: `CARGO_TARGET_DIR` joined to the crate's canonical directory (cargo takes a relative one from where metadata runs), else `target` under the workspace root. A target directory named by `CARGO_BUILD_TARGET_DIR` or a config's `build.target-dir` still fails it; neither is set."
    acceptance:
      - unit: { text: "The test passes under `CARGO_TARGET_DIR=/optane/shoal-target`, where it failed before", test: "shoaladm/src/project.rs::project::tests::cargo_metadata_is_read", status: met }
      - unit: { text: "The test passes with no `CARGO_TARGET_DIR`, cargo building in the repository's `target/`", test: "shoaladm/src/project.rs::project::tests::cargo_metadata_is_read", status: met }
      - unit: { text: "The test passes with `CARGO_TARGET_DIR` a relative directory and a directory that does not exist, and fails when `locate` names any other directory than the one cargo was given", test: "shoaladm/src/project.rs::project::tests::cargo_metadata_is_read", status: met }
  - id: "I464"
    title: "Item 464: a cut follower's leader holds almost every sealed WAL segment past its budget on the Optane"
    status: done
    docs: ["../../../appendix/resolved/cut-member-holds-forced-purge.md"]
    description:
      why: "`retention_and_recovery_memory_are_bounded` cuts a follower and writes 16 MB through its leader under a 4 MiB `retained_bytes`; with the fixture on the Optane's XFS the sealed WAL reached 15 to 16 MB though 18 purges were forced, failing alone 2 of 3 runs and 2 of 4 at the commit before, passing on btrfs."
      what: "Why a forced purge leaves the oldest segments held on the faster device is known from a failing run's child logs, and the bound F43 promises holds there, or the row judges what it is meant to."
      details: "Cause, read from a failing run's child logs (2026-12-10): openraft holds a leader's purge back while a member's log range is in flight, and a cut member's range stayed in flight through openraft's retry backoff (200 ms doubling to 1 s, slept after the range is marked) and through commit syncs, taken at random, whose failures it never reports, so a leader group's first forced purge after the cut waited up to 3.3 s, about 10 MB at the Optane's 3 MB a second. Fixed in two places, as decided with the user: in the openraft fork a replication task takes a pending command before a commit sync, and `GroupPeer::backoff` retries a failing member's appends every heartbeat interval while a forced purge of their group is in flight, keeping openraft's pace otherwise ~~since a retry reads its batch of entries first (O221)~~, since O221 (2026-12-20) for the failure each retry reports to its group's engine alone, a retry while the backoff holds reading nothing. Eight runs of eight passed alone on the Optane, peaking at 6.31 to 7.36 MB against the bound of 12.58."
    acceptance:
      - integration: { text: "`retention_and_recovery_memory_are_bounded` passes alone on the Optane's XFS as on btrfs, its leader's sealed WAL under three times its budget", test: "shoal/tests/cluster_fixture.rs::retention_and_recovery_memory_are_bounded", status: met }
  - id: "I465"
    title: "Item 465: a polled read through device-mapper oopsed Ubuntu's 7.0.0-34 kernel"
    status: done
    docs: ["../../../appendix/resolved/polled-reads-through-device-mapper.md"]
    description:
      why: "Glommio polls every DMA read of a file whose device reads `io_poll` 1, an LVM volume's included; on Ubuntu's 7.0.0-34 a polled read's completion through device-mapper dereferenced NULL in `dm_io_acct`, killed a shard thread in the kernel and hung its node."
      what: "Either glommio never polls a stacked device, or which kernels poll through device-mapper safely is known and an operator is told, with a reproducer outside Shoal kept for the kernel's fix."
      details: "Cause, read in upstream v7.0's source and tested with `i465-repro.sh` (fio alone) on titan and hyperion (2026-12-10 and 11): io_uring's first issue marks a polled bio `REQ_NOWAIT`; dm-linear's clone of a read past the 970 EVO's 128 KiB request cap must be split, and a `REQ_NOWAIT` bio is ended `EAGAIN` instead; `__dm_io_complete` then hands the bio to `md->work` to submit again and accounts against it after, when it may be freed with its `bi_bdev` cleared. Reading files on XFS, 7.0.0-34 and -38 oopsed both hosts within 3 s after thousands of `dm_wq_work` runs, 7.0.0-34 ran 30 minutes clean with no read past 128 KiB, and 7.0.0-42, -44 and -48, past Ubuntu 7.0.0-41's iomap fix, ran 30 minutes clean. Reading the volume itself through `block/fops.c` (`RAW=1`), 7.0.0-48 still oopsed within 1 s, and ran clean with no read past 128 KiB, so no kernel tested is cleared. Fixed in the glommio fork's `a063f96`, decided with the user: `BlockDevice::polls` refuses any stacked device, and Tuning tells the operator. Every run is in `../shoal-benchmarks/shoal-spike-scan/results/x44/kernel/repro/runs.txt`."
    acceptance:
      - integration: { text: "A reproducer outside Shoal, an `O_DIRECT` IOPOLL read load through XFS on dm-linear over a polled NVMe drive, oopses the kernels it names and runs clean on the ones it clears", test: "shoal-spike-scan/results/x44/kernel/i465-repro.sh", status: met }
  - id: "I466"
    title: "Item 466: two snapshot rows' setup writes are refused NotLeader under the workspace's load"
    status: done
    docs: ["../../../appendix/resolved/setup-writes-asked-again.md"]
    description:
      why: "`snapshot_duplicates_and_resume_are_safe`, `snapshot_install_is_atomic_at_every_crash_point` and `a_move_asked_again_rebuilds_its_learner_from_nothing` fail before their first check, a setup write answered `NotLeader` after a link reset or a moved lead, in most workspace runs at six threads, and the first fails alone too."
      what: "Whether a fixture setup write refused `NotLeader` before it was written is one the setup should send again is known, and all three rows' setup rides out a link reset or a moved lead, so they pass every workspace run."
      details: "Filed 2026-11-27 at each snapshot row's second failure, in X44's workspace run. Item 466 took in a third row of the kind on 2026-11-29, `a_move_asked_again_rebuilds_its_learner_from_nothing`, a write of its notes through node zero refused before its first move. Since O167's run (2026-11-29) `snapshot_duplicates_and_resume_are_safe` also failed alone. Resolved 2026-12-11: the setup should send it again. Every refusal the runs printed is the forward path's one hop to a group's leader ending before anything was appended (the link closed before the frame was written, the leader silent past a second, the lead moved again before the hop landed, or an election), and the client asks `NotLeader` again under one identity, but only with a `retry` budget, which these rows' writes never had. The rows' base writes, `leave_behind_purge`'s rows written right after node two's kill and the move row's two batches now go with `setup_send()` (15 s, still pinned to node zero), and `say_retried` prints a write that needed more than one try; the engine is unchanged. On the unfixed tree (`a36a4f5f`) the three rows together on the Optane, nothing else running, failed 6 of 10 rounds; fixed, 10 of 10 passed, rows after the kill landing at the seventh try. Three workspace runs (I466a to I466c) passed all three rows; the third failed `a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` a third time, filed as item 485."
    acceptance:
      - integration: { text: "All three rows pass every workspace run at six threads in `/optane/shoal-target` over several runs", test: "shoal/tests/cluster_fixture.rs::snapshot_duplicates_and_resume_are_safe, snapshot_install_is_atomic_at_every_crash_point, a_move_asked_again_rebuilds_its_learner_from_nothing (workspace runs I466a to I466c)", status: met }
  - id: "I485"
    title: "Item 485: a segment merge onto a corrupt record under the workspace's load does not quarantine its copy within 30 s"
    status: done
    docs: ["../../../appendix/resolved/merge-quarantine-waited-by-its-count.md"]
    description:
      why: "`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` fails in a workspace run now and then, *the merge's corrupt record never quarantined its copy*: the follower's compactions asked for 30 s never counted the copy quarantined, though alone the row passes in 2.5 s."
      what: "The row waits for the merge's quarantine by the copies ever quarantined, a count that only rises, then for the repair's install and the follower's checkpoint past every later write, so it passes under load; the repair it found installing nothing is fixed as item 496."
      details: "Filed 2026-12-11 from I466's third workspace run, its third failure after O166's (2026-11-29) and O189's (2026-12-05), each passing alone after on the Optane. Resolved 2026-12-20, established by a reproduction, no failing workspace run's child logs: the row looked at the follower's copies quarantined now every 500 ms and three commands, and the leader lifted the merge's `Unreadable` quarantine 0.5 to 1.1 s after it was set (alone 598 to 821 ms; 510 to 1,061 ms over 30 loop rounds beside the seven heaviest rows, all passing, the loop loading the row too lightly to fail it). Looks widened to about 2 s missed it three runs in three, every look counting one copy ever quarantined and none now. The row now reads `integrity.quarantined` and `snapshots.installed` before the merges go, waits for the first to pass, then for the member's quarantine to clear and an install, then for the follower's note group checkpoint past every later write (`wait_checkpoint_past`), and prints every look (`quarantine_look`). The install check found the repair judging the copy clean with nothing installed: item 496 (I496), fixed in the same change. Three workspace runs (I485a to I485c on `flaky-tests.md`) passed the row; the first failed `a_cluster_answers_no_listing_before_its_activation`, filed as item 497 (I497). Records in `../shoal-benchmarks/shoal-spike-scan/results/i485/`."
    acceptance:
      - integration: { text: "Why the follower's copy was not quarantined within 30 s under load is established from a failing run's child logs or a reproduction", test: "shoal/tests/cluster_fixture.rs::a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired (the widened looks' reproduction, records in ../shoal-benchmarks/shoal-spike-scan/results/i485/widened)", status: met }
      - integration: { text: "`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` passes every workspace run at six threads in `/optane/shoal-target` over several runs", test: "shoal/tests/cluster_fixture.rs::a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired (workspace runs I485a to I485c)", status: met }
  - id: "I496"
    title: "Item 496: a copy a merge quarantined unreadable is judged clean by its resident rows, and never installed"
    status: done
    docs: ["../../../appendix/resolved/unreadable-copy-installed-whatever-its-digest.md"]
    description:
      why: "A segment merge that cannot read a record quarantines its copy `Unreadable` without stalling it, and the leader's repair judged the copy by its digest, which folds its resident rows: clean, lifted with nothing installed, and the merge retried on the record for good, holding every later merge of the table on its shard."
      what: "A copy the map holds quarantined `Unreadable` is a repair's target whatever its digest says, installed from the leader, and lifted only once the verify after the install judges it by its digest."
      details: "Found 2026-12-20 by I485's install check. The judge made a copy an `Unreadable` target only when its digest answer was `Stalled`, which only a stalled apply answers. Reproduced by the row asking for the install: on the engine before the fix it failed three runs in three (62.7 to 62.9 s), the leader logging `outcome=Clean { unreported: [] }` and the follower's merge failing 16 to 17 times after. The driver now reads the members the map holds `Unreadable` (`DriverContext::unreadable`), and `judge` makes each a target, neither trusted nor tallied; the verify after the install passes none. Alone after, three of three passed (3.33 to 3.50 s), each judged `Divergent` and installed; the three workspace runs I485a to I485c passed the row."
    acceptance:
      - unit: { text: "A copy the map holds unreadable whose digest agrees is made a target and the group judged divergent, and the verify after the install judges it by its digest", test: "shoal-core/src/server/shard/repair.rs::a_copy_held_unreadable_is_installed_whatever_its_digest", status: met }
      - integration: { text: "`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired` asks for the install and the follower's checkpoint past every later write, and passes alone and in every workspace run", test: "shoal/tests/cluster_fixture.rs::a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired (alone three times, workspace runs I485a to I485c)", status: met }
  - id: "I497"
    title: "Item 497: a listing or scan of a cluster below its wire version waits out its patience before it is refused, and under load ends Timeout"
    docs: ["../../../appendix/known-issues.md#497-a-listing-or-scan-of-a-cluster-below-its-wire-version-waits-out-its-patience-before-it-is-refused-and-under-load-ends-timeout"]
    description:
      why: "A cluster below a wire version refuses every page `WireVersion`, and the client's driver suspends each refusing member, so other tablets' copies on it are never asked or counted refused: the scan ends only at its 60 s patience, and under load as `Timeout`."
      what: "A scan or listing of a cluster that has not activated the wire version it needs is refused `WireVersion` by name within a few seconds, whatever its load."
      details: "Filed 2026-12-20 from I485a, `a_cluster_answers_no_listing_before_its_activation`'s first failure, *… Timeout … no page of this scan moved it on for 60s*. Alone it passes in 61.4 s, its first listing answered `WireVersion` at 61.2 s, every other step under a second. Established by timing and by reading `ClusterScan::failed`'s `WireVersion` arm and Resolved #415's every-copy rule. Fix direction: count a member suspended for `WireVersion` as having refused every tablet it holds."
    acceptance:
      - unit: "A scan of several tablets whose every member answers `WireVersion` ends by it once each member has answered, not at its patience"
      - integration: "`a_cluster_answers_no_listing_before_its_activation` has its listing below the version refused within a few seconds, and passes every workspace run at six threads in `/optane/shoal-target`"
  - id: "I486"
    title: "Item 486: a range over an index of many open generations copies every map's share, past 100 µs a step from a few maps on a Zen1 core"
    status: done
    docs: ["../../../appendix/resolved/ordered-range-merged-over-its-maps.md"]
    description:
      why: "A range copies each delta map's share before it awaits anything and sorts the copies, so a step's copy is its maps times its limit: right after a load, 6 to 9 open generations made a range's first hold copy 1,644 to 2,304 entries in 223 to 416 µs on titan, and 223 to 276 made 16,000 to 23,500, 1.1 to 1.3 ms on europa and 2.9 to 3.9 ms on titan."
      what: "An ordered page's step copies about what its range can answer however many open generations its index holds: the maps merged as they are copied, each map's bounds kept in its tree, a lone map copied straight on."
      details: "Resolved 2026-12-20. `begin_range` merges the delta maps' cursors in a min-heap kept in `RangeRead` (by encoding, the newer map first) and stops once the merged copy holds the range's limit of live entries or its removals, with nothing to sort. Each `DeltaTree` keeps a copy of its least and greatest encodings, so a range rules a map in or out and orders its head with no search and no read of its leaves, and once one head is left its map's entries are copied straight on. Reproduced first by `a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer` on the unfixed tree: a range of 256 over 270 maps copied 27,000 entries. Checked on titan while it was built: the merge alone left a search of every map, about 190 ns a map a step (13 to 55 steps a read past 100 µs at 232 maps), and bounds read from the leaves about 50 (2 to 6); kept in the tree, 0 or 1. The first A/B found a key at one map 6 to 7% dearer, the heap's step after every entry, which the lone map's path took out. The criterion is not met: titan's later resident reads at 217 to 236 maps hold one step past 100 µs on their own cpu in 5 of 8, whole steps of 90 to 160 keys, and two first reads at 4 and 5 maps one that counted no key; reads with no delta hold both kinds, so they are item 487's, whose evidence now says so."
    acceptance:
      - kind: performance
        text: "In process on titan, the first read after a load of an index of 6 to 9 open generations, and any read of one of more than 200, holds no step past 100 µs on its own cpu"
        metric: "i486-later-read-past-100us-titan"
        at-most: 0
        test: "shoal/tests/ordered_steps.rs::what_an_index_step_costs"
    performance:
      labels: ["Before (a69ca656)", "The fix"]
      note: "`what_an_index_step_costs` in process, release builds for znver1 with one codegen unit, four rounds ABBA through `shoal-spike-scan/results/i486/host.sh`, each host's tmdb node, timers and governor held, 2026-12-20; the median of the rounds with their range. A later read is a run's second and third resident read. Records in `../shoal-benchmarks/shoal-spike-scan/results/i486/ab2`."
      metrics:
        - { name: "steps past 100 µs on their own cpu, a later resident read at 217 to 236 open maps, titan", key: "i486-later-read-past-100us-titan", better: lower, before: [2834, 2821, 2851], after: [1, 0, 1] }
        - { name: "steps past 100 µs on their own cpu, the first resident read at 217 to 236 open maps, titan", key: "i486-first-read-past-100us-titan", better: lower, before: [2844, 2830, 2856], after: [0, 0, 0] }
        - { name: "steps past 100 µs on their own cpu, the first resident read at 256 KiB logs and 3 to 8 open maps, titan", key: "i486-first-read-past-100us-few-maps-titan", better: lower, before: [1, 1, 1], after: [0.5, 0, 1] }
        - { name: "cost a key of an index step on its own cpu, the first resident read at 217 to 236 open maps, titan, ns", key: "i486-ns-a-key-many-maps-titan", better: lower, before: [25181, 24678, 26136], after: [562, 551, 622] }
        - { name: "cost a key of an index step on its own cpu, the first resident read at one map, titan, ns", key: "i486-ns-a-key-one-map-titan", better: lower, before: [161, 160, 165], after: [151, 147, 155] }
        - { name: "steps past 100 µs on their own cpu, the first resident read at 268 to 274 open maps, europa", key: "i486-first-read-past-100us-europa", better: lower, before: [2190, 2145, 2197], after: [0, 0, 0] }
        - { name: "cost a key of an index step on its own cpu, the first resident read at 268 to 274 open maps, europa, ns", key: "i486-ns-a-key-many-maps-europa", better: lower, before: [9648, 9476, 9720], after: [127, 124, 131] }
  - id: "I487"
    title: "Item 487: an ordered read's index steps on a Zen1 host still pass 100 µs on their own cpu a few times in a hundred thousand"
    status: done
    docs: ["../../../appendix/resolved/ordered-index-steps-held-to-their-time.md"]
    description:
      why: "On M27's exit side cluster at I468's fix, 1 to 18 index steps a capture of a read of entries on titan and hyperion still passed 100 µs on their own cpu, the longest 160 keys in 242 µs, five times the mean a key a step is sized by."
      what: "What such a step spends its time on is known and the engine's part of it bounded: a range held to its step's time, a page read into a full cache allocating nothing, a chunk a quarter of a step. What is left is items 498 and 499."
      details: "Resolved 2026-12-21. Attributed on the lab branch `i487-lab` (never merged), each index hold past 100 µs on its own cpu printed with its parts, counts and allocator calls (`I487HOLD`) and joined by `holds.py` to a bpftrace record of the kernel's work on its cpu: in process on titan 13 holds, the merge 7, a page read's new 4,112-byte page 4 (mimalloc's `madvise` inside, or a fault), a chunk's serialize after a restart 2; on M27's side cluster (one quick round, `cd9b1726`) 73 on titan and hyperion, a page read's allocation 15 and 4, the merge 8, a chunk's serialize about 6, softirqs 28 and 4 through the step clock's `clock_gettime`. The fix (`8919b4d0`): a range is held to `INDEX_STEP_TIME` past its fewest keys, its clock read every sixteenth key and counted again after a page read (`RangeRead::hold_to`); a page read into a full cache is written over the buffer of the page the cache lets go of (`written_over`); a chunk is a quarter of a step. Reproduced first: with each key held 20 µs a step took its 256 keys (22 steps for 3,000), and a pass over a run larger than the cache made a buffer for each of its 728 pages. In process (four rounds ABBA against `4ecc9346`) titan's steps past 100 µs went from 19 of 39,042 to 8 of 51,061, its whole steps gone; europa 2 and 2; a read at one map takes two fifths more steps and 5 to 10% more cpu (O241). The criterion is not met: M27's side cluster at the fix, four rounds (2026-12-21), counted 170 of 2,984,621 steps on the Zen1 hosts past 100 µs where 162 of 2,354,694 were at `43f82639`, 0 to 34 a capture. Attributed again at the fix (`i487-lab-fix`, one quick round): of 211 holds, softirqs about half (item 498), the rest the hold's own work (item 499): a page read into a cache not yet full, merges at 0.45 to 10 µs a key, fills of cached pages, a chunk's serialize, the pace. Runs in `shoal-spike-scan/results/i487/`."
    acceptance:
      - perf: { text: "On M27's exit side cluster, four rounds, no index step of an ordered read past 100 µs on its own cpu on titan or hyperion in any round", metric: "index-steps-past-100us-cpu", at-most: 0 }
    performance:
      labels: ["Before", "The fix (8919b4d0)"]
      note: "Side cluster: M27's exit side cluster `m27`, four rounds each, built by `m27-exit-lab.sh` on M27's exit's dataset, each host's tmdb node, timers and governor held; before is I468's fix (`43f82639`, 2026-12-11), after the fix (2026-12-21). A capture's figure is its read of entries on one Zen1 member that read it, the median of the captures with their range. In process: `what_an_index_step_costs`, four rounds ABBA through `shoal-spike-scan/results/i487/host.sh` against `4ecc9346`, glibc's allocator, the sums over every read (2026-12-20 and 21). Records in `../shoal-benchmarks/shoal-spike-scan/results/i487/`."
      metrics:
        - { name: "index steps past 100 µs on their own cpu, a capture of a read of entries on titan or hyperion", key: "index-steps-past-100us-cpu", better: lower, before: [9, 1, 18], after: [3, 0, 34] }
        - { name: "index steps past 100 µs on their own cpu on titan and hyperion, four rounds", key: "i487-index-steps-past-100us-zen1", better: lower, before: 162, after: 170 }
        - { name: "index steps past 100 µs on their own cpu a million on titan and hyperion, four rounds", key: "i487-index-steps-past-100us-a-million-zen1", better: lower, before: 68.8, after: 57.0 }
        - { name: "steps past 100 µs on their own cpu in process, titan, four rounds", key: "i487-inprocess-past-100us-titan", better: lower, before: 19, after: 8 }
        - { name: "steps past 100 µs on their own cpu in process, europa, four rounds", key: "i487-inprocess-past-100us-europa", better: lower, before: 2, after: 2 }
        - { name: "cost a key of an index step on its own cpu, the first resident read at one map in process, titan, ns", key: "i487-ns-a-key-one-map-titan", better: lower, before: [148, 148, 167], after: [163, 154, 166] }
        - { name: "cost a key of an index step on its own cpu, the first resident read at one map in process, europa, ns", key: "i487-ns-a-key-one-map-europa", better: lower, before: [70, 70, 73], after: [75.5, 74, 77] }
  - id: "I498"
    title: "Item 498: softirqs on a Zen1 shard's cpu hold an ordered read's index step past 100 µs on its own cpu"
    docs: ["../../../appendix/known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu"]
    description:
      why: "On M27's side cluster a net-rx, net-tx or timer softirq of 20 to 150 µs inside an index step of 50 to 80 µs on titan or hyperion passed W12's 100 µs on its own cpu, since the lab kernels count interrupt time as the thread's."
      what: "Decided with the user whether the hosts steer their network's interrupts off the shard cpus or W12 judges a step by its time less its interrupts, and measured again."
      details: "Filed 2026-12-20 by I487. In M27's side cluster's quick attribution round (`i487-lab` at `4ecc9346`), 28 of the 73 index holds on titan and hyperion past 100 µs on their own cpu had a softirq of 20 to 150 µs inside them without which each was under it, and 4 more a `clock_gettime` of the step clock's own lengthened to 44 to 85 µs by one. titan and hyperion take their interrupts on every cpu (`default_smp_affinity` ff, irqbalance inactive). A timer softirq runs the TCP timers of the sockets last processed on its cpu, the shard's own among them. At I487's fix (one quick round of `i487-lab-fix`, 2026-12-21), softirqs held 93 of the 211 holds past 100 µs on titan and hyperion and the step clock's `clock_gettime` 8 more, about half; item 499 is the rest. A host's change, the user's call."
    acceptance:
      - feature: "Decided with the user: titan's and hyperion's NIC interrupts and RPS steered to the cpus no shard holds and M27's side cluster measured again, or W12 judged by a step's time less its interrupts"
  - id: "I499"
    title: "Item 499: an ordered read's index holds on a Zen1 host still spend 100 µs of their own on M27's side cluster"
    docs: ["../../../appendix/known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster"]
    description:
      why: "At I487's fix about half of an ordered read's index holds past 100 µs on titan and hyperion were the hold's own work: a page read into a cache still filling, merges at many times a key's mean cost, a chunk's serialize, the pace."
      what: "No index hold of an ordered read on a Zen1 host spends 100 µs of its own cpu on M27's side cluster, interrupts apart."
      details: "Filed 2026-12-21 by I487. One quick round of the lab branch rebased onto I487's fix (`i487-lab-fix`): of 211 holds past 100 µs on the Zen1 hosts, 25 a page read into a cache not yet full after a restart (its new 4,112-byte page, 1 to 5 faults, some a `madvise` inside, fills of 110 to 214 µs), 38 a merge at 0.45 to 10 µs a key (14 resumed after a page read; a range reads its clock every sixteenth key), 19 a fill of cached pages in 74 to 114 µs, 10 a chunk's serialize of its 21,664-byte root, 18 the pace, the hand-out and the rest. The trace records no softirq under 20 µs, so some may be interrupts. Fix direction: a trace at 5 µs over the merges and fills first; then a cache whose pages are made at its start, a clock read every fourth key once a range resumed after a read, a chunk's root serialized into room the shard keeps."
    acceptance:
      - perf: "On M27's exit side cluster, four rounds, no index hold of an ordered read on titan or hyperion spends past 100 µs of its own cpu less the interrupts its cpu took, attributed by a lab branch as I487's was (index-holds-own-past-100us)"
  - id: "I488"
    title: "Item 488: an ordered read of whole rows beside the cell keeps the cost a byte a read of entries taught its devices, and reads a quarter of its rows"
    status: done
    docs: ["../../../appendix/resolved/scan-cost-unlearned-past-a-wake.md"]
    description:
      why: "On M27's exit side cluster at `43f82639` the ordered read of whole rows beside the cell read 250 rows a second where M27's exit again read 891, its devices keeping the 150 to 260 ns a byte the read of entries before it taught them, where they had relearned 23 to 40 within a minute."
      what: "A wake is judged by its opening read's time, so a cost set too high is unlearned by the reads its share spaces past the wake gap, and the read of whole rows beside the cell relearns its devices within its first window, as M27's exit again's did."
      details: "Resolved 2026-12-21. Cause, established: a share that binds makes a chunk 7.5 ms at the learned cost, so its reads come about 100 ms apart, past Resolved #467's 50 ms gap; every read the pace placed was taken for a wake and taught nothing, and the cost that spaced them was never unlearned. Reproduced first by a unit test (a device taught 200 ns a byte kept it through 256 reads of 32 KiB at 25 ns placed 100 ms apart) and by the wake-read figure alone (`8018a9cb`) in one quick side round: hyperion 92.9 of 96.2 reads a second taken for wakes at 146 ns, 3.3 of 393.5 at 42. The fix (`28aff692`): the read that opens a wake judges it as it ends, awake if it took no more than `AWAKE_RISE` (twice) what its bytes were learned to cost; then the wake's busy time and every one of its reads teach, otherwise, and always with no cost learned, none does. A node's figures count the reads taken for wakes and those taught (`ScanFigures::wake_reads`, `wake_reads_taught`). Four side rounds at the fix: whole rows beside the cell 807 a second [672, 841] where 260 [116, 336], the criterion met by the median and round 1 under its low end; every round relearned titan's and hyperion's cost from 151 to 300 ns to 23 to 35 within 100 s; 36 to 51% of the wakes' reads taught, the rest item 500. Entries beside the cell 14,300 [13,700, 15,900] where 16,600 [12,200, 18,200], overlapping. Runs in `shoal-spike-scan/results/i488/`."
    acceptance:
      - perf: { text: "On M27's exit side cluster, four rounds, the ordered read of whole rows beside the cell reads within the range M27's exit again read, 733 to 1,060 rows a second (rows-beside-cell-a-second)", metric: "rows-beside-cell-a-second", at-least: 733 }
    performance:
      labels: ["Before (I487's side cluster, 8919b4d0)", "The fix (28aff692)"]
      note: "M27's exit side cluster `m27`, four rounds each, built by `m27-exit-lab.sh` on M27's exit's dataset, each host's tmdb node, timers and governor held, every host verified identical to its snapshot after: before is I487's run at `8919b4d0` (2026-12-21; the engine unchanged to `522984d7`), after the fix (2026-12-21). A figure is the median of the rounds with their range, the read's rows (or entries) a second during the cell. M27's exit again read whole rows at 891 [733, 1,060] and entries at 18,300 [16,400, 18,700]. Records in `../shoal-benchmarks/shoal-spike-scan/results/i488/` and `i487/side4/`."
      metrics:
        - { name: "whole rows a second beside the cell", key: "rows-beside-cell-a-second", better: higher, before: [260, 116, 336], after: [807, 672, 841] }
        - { name: "entries a second beside the cell", key: "entries-beside-cell-a-second", better: higher, before: [16600, 12200, 18200], after: [14300, 13700, 15900] }
  - id: "I500"
    title: "Item 500: a wake's opening scan read is judged by its own bytes alone, though the reads placed beside it share its device"
    docs: ["../../../appendix/known-issues.md#500-a-wakes-opening-scan-read-is-judged-by-its-own-bytes-alone-though-the-reads-placed-beside-it-share-its-device"]
    description:
      why: "Since I488 a wake teaches only if its opening read took under twice its own bytes' cost, though the reads beside it share the device; about half the side cluster's wake reads still taught nothing."
      what: "A wake its device answered awake teaches, judged against every byte placed in it before its opening read ended, on a slow SSD and a fast one alike."
      details: "Filed 2026-12-21 by I488. Established by reading `TablePace::end_place` (`took <= time_at(bytes, cost) * AWAKE_RISE`, the opener's bytes alone): every read placed before the opener ends is in flight beside it, and a drive serves them in any order. On M27's side cluster at I488's fix (four rounds) 36 to 51% of the reads titan and hyperion took for wakes during a round's read of whole rows taught, and none of europa's Optane, whose 32 KiB read costs 33 µs at its learned 1 ns a byte, less than an opener's completion takes. Each device still relearned within 100 s. Not established: how many of the wakes set aside were awake. Fix direction: judge the opener against every byte placed in its wake before it ended, as the window's busy time is judged, with a floor of a read's least time on the device."
    acceptance:
      - unit: "A wake whose opening read ends after the reads placed beside it, within twice what all their bytes were learned to cost, is judged awake and teaches"
      - perf: "On M27's exit side cluster, four rounds, at least nine in ten of the reads titan and hyperion take for wakes during the read of whole rows beside the cell teach (wake-reads-taught-share)"
  - id: "I501"
    title: "Item 501: a leader that lost an archive still counts a copy quarantined just after the map lifts its quarantine, under the workspace's load"
    docs: ["../../../appendix/known-issues.md#501-a-leader-that-lost-an-archive-still-counts-a-copy-quarantined-just-after-the-map-lifts-its-quarantine-under-the-workspaces-load"]
    description:
      why: "In I488's workspace run the lost-archive repair row read one copy still quarantined on the old leader just after node zero's committed map named none, an assertion of what a node holds, though alone it passes in 6 s."
      what: "The row's failure is explained and either the row waits for the old leader's own count or the engine lifts it with the map, so the row passes under the workspace's load."
      details: "Filed 2026-12-21 by I488. `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` failed at `cluster_fixture.rs:25619` with left 1, right 0 in the workspace run at `28aff692` (`/optane/shoal-target`, europa's tmdb node stopped): after `wait_member_quarantined(.., false, ..)` saw node zero's committed member record clear, the old leader's own `GROUPS` counted `quarantined: 1` (over its life `integrity.archives_missing` 1, `integrity.quarantined` 4, 4 snapshots installed). Passed alone three times in three (5.9 s each). Not established: by its source the row reads two views one after the other, the committed map at node zero and the old leader's own shards, which take the lift when the map reaches them; a second quarantine set by a later archive pass would read the same. Fix direction: wait within the bound for the old leader's own `quarantined` to read 0 and its `integrity.quarantined` to stop rising, as item 485's row learned to; if it still fails, log the copy, its reason and the map version that set it. Seen again by I490 (2026-12-21, on its diff over `ead7b589`, europa's tmdb node stopped): it failed two workspace runs of three, I490a and I490c, at `cluster_fixture.rs:25788` (the row moved, unchanged), each view a Note copy `Unreadable` on the old leader, which no longer led that group, `integrity.quarantined` 4, and 4 and 3 snapshots installed. Run alone after I490c, europa's tmdb node running, it failed two times in three (5.1 s each) and passed once (6.0 s), so a loop of the row alone should reproduce it. The row starts no move, so I490's hold, which only a move's driver reaches, is not on its path (`driving_moves` 0 in both views)."
    acceptance:
      - integration: "`a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` passes in three workspace runs in a row, or its failure is shown to be the engine's and fixed with a row that reproduces it"
  - id: "I489"
    title: "Item 489: a shard reads kanal's try_send refusing a full channel as a message sent"
    status: done
    docs: ["../../../appendix/resolved/full-control-channel-read-as-sent.md"]
    description:
      why: "kanal 0.1.1's `try_send` answers `Ok(false)` on a full bounded channel and drops the message, and every shard site sending to the control thread's channel of 64 reads only `Ok` against `Err`, so a report or a proposal can be lost in silence."
      what: "Every request a shard sends the control thread goes through `control::offer`, taken on `Ok(true)` alone, so a report not taken is sent again by the next round, and a proposal or an admin call not taken is answered busy and asked again after a pause."
      details: "Resolved 2026-12-21. Filed 2026-12-12 by O199. On a full channel a report was held as sent and not sent again until something in it moved, a scheduled scrub was skipped for its whole interval unsaid, an admin call was answered `Timeout` though no deadline had passed, and every driver's progress heard its dropped reply as a dropped proposal (and asked again, under the wrong name). Reproduced by tests written against a refactor at the old judgment: a full channel's proposal was handed back a receiver, its report held `Sent`, and a source scan listed the twelve bare sends. The fix: `control::offer` and `offer_proposal` (`control/plane.rs`) refuse `NotTaken::Busy` on `Ok(false)` and `Gone` on an `Err`; a report is `last_report` only once taken (`groups.rs`, `send_report`); a driver's progress is asked again after its 500 ms pause; a scrub or a stalled copy's ask after `CONTROL_BUSY_RETRY` (1 s); an admin call is answered `Shedding` at once (`shard.rs`, `control_not_taken`); `every_control_request_is_offered` holds every control request to `offer`. Every other judged `try_send` is on an unbounded channel. Found on the way: item 502, an object executor's map install unjudged on its bounded mailbox."
    acceptance:
      - unit: { text: "A replication report the control channel refused for being full is sent again on the next tick", test: "shoal-core/src/server/shard/groups.rs::tests::a_report_the_full_control_channel_refused_is_sent_on_the_next_round", status: met }
      - unit: { text: "A proposal the control channel refused for being full is answered busy, retriable, not that the control thread is gone", test: "shoal-core/src/server/control/plane.rs::offer_tests::a_proposal_the_full_control_channel_refused_is_answered_busy", status: met }
  - id: "I502"
    title: "Item 502: an object executor's full mailbox drops a map install in silence"
    docs: ["../../../appendix/known-issues.md#502-an-object-executors-full-mailbox-drops-a-map-install-in-silence"]
    description:
      why: "`ObjectStore::install_map` hands each object executor the node's new map with a `let _ = try_send` on its `kanal::bounded(4096)` mailbox, so a full mailbox drops the install and the executor's lanes dial members by the map before it until another is installed."
      what: "An object executor comes to hold the newest map the node installed, whether or not its mailbox had room when it was installed."
      details: "Filed 2026-12-21 by I489, reading the unjudged `try_send`s on bounded channels. Established by reading; not reproduced. `ShrinkCache` is sent the same way and is harmless, since the limit it acts on is an atomic set beside it. Fix direction: keep the newest map where every executor reads it and send the message only as a wake, or judge the send by `Ok(true)` and send a map not taken again."
    acceptance:
      - unit: "A map installed while an object executor's mailbox is full is the map that executor holds once its mailbox drains"

  - id: "I503"
    title: "Item 503: a standalone node never judges the row types its archives were written as"
    docs: ["../../../appendix/known-issues.md#503-a-standalone-node-never-judges-the-row-types-its-archives-were-written-as"]
    description:
      why: "A standalone node records no table fingerprint beside its data, so a build whose row type changed starts over archives of the old layout, and since O225 a walk reads them as the new type with no validation."
      what: "A standalone node refuses to start a build whose table's row type differs from the one its archives were written as, naming the table, as a cluster refuses a build without its committed schema."
      details: "Filed 2026-12-22 by O225, reading where `SCHEMA_FINGERPRINT` and `table_fingerprints` are read (a client's handshake and a cluster's committed schema alone). Established by reading; not reproduced. Before O225 every read of such an archive was validated, which refused it where its bytes did not hold as the new type; since O225 a walk trusts a verified checksum, so a scan, aggregate, listing or backup reads the old bytes as the new type, while a get still refuses them. Fix direction: keep each table's fingerprint beside its archives and refuse a start whose table's differs, or mark an archive with it in the format 2 header's reserved word."
    acceptance:
      - integration: "A standalone node whose table's row type changed since its archives were written refuses to start, naming the table, and starts again under the build that wrote them"
  - id: "I504"
    title: "Item 504: a partition an apply read for a write that wrote nothing stays off its eviction list"
    status: done
    docs: ["../../../appendix/resolved/apply-reads-left-unlisted.md"]
    description:
      why: "A cluster's apply reads an evicted partition with nothing parked on the table, so its landing releases no query and no MarkEvictable lists it again; a refused insert-if-absent, a failed condition or an update of an absent row writes nothing, and its partition stays resident and unevictable until a later write to it is compacted."
      what: "A read's landing that releases no query lists its partition on the shard's eviction list if it is evictable at the flushed generation, sorted and unsorted."
      details: "Found building O227 (2026-12-23), by asking what lists a copy the loader decoded for an apply. Reproduced on 8afc7fd8 by both rows (one partition listed where two). O227 would have made it costlier: an apply's read is decoded since O227 and lands loaded, and a copy held in place a get had listed is decoded for an apply and replaced off the list. Fixed in O227's change (`list_if_evictable`)."
    acceptance:
      - integration: { text: "A cluster's refused insert-if-absent into a partition no copy of which is resident leaves it on its shard's eviction list, sorted and unsorted", test: "shoal/tests/piece_merges.rs::a_partition_an_apply_read_for_a_refused_write_stays_evictable", status: met }
  - id: "I505"
    title: "Item 505: a write that deserializes a held copy where it stands leaves it counted at its held bytes"
    docs: ["../../../appendix/known-issues.md#505-a-write-that-deserializes-a-held-copy-where-it-stands-leaves-the-copy-counted-at-its-held-bytes"]
    description:
      why: "A write that deserializes a sorted partition held in place where it stands replaces it with its loaded rows but moves the shard's counter only by its row, so the partition stays counted at its held bytes while its eviction takes its loaded size off, and the counter drifts from what the shard holds; in O227's insert arm on the tree before it the counter fell until the shard stopped evicting."
      what: "Every write that replaces a sorted partition held in place with its loaded rows moves the shard's counter by the loaded size less the held bytes, as O227's landing does, so an eviction takes off what was put on."
      details: "Found by O227's page_holds rounds (2026-12-23) and established by reading the insert, delete and update arms and their applies (`deserialize_resident` in each `MaybeLoaded::Accessible` arm). Since O227 only a copy held in one record and a write a failed decode released (`skip_disk`) still take the arm."
    acceptance:
      - integration: "An insert, a delete and an update into a sorted partition held in place in one record leave the shard's counted rows at the partition's loaded size, and its eviction brings them back to what they were before it was read"
  - id: "I506"
    title: "Item 506: a delete of an archived row of a sorted partition in pieces comes back after a restart on XFS"
    docs: ["../../../appendix/known-issues.md#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs"]
    description:
      why: "An acknowledged delete of an archived line of a sorted partition held in pieces is lost across a restart when the node's storage is on XFS: every read before the restart finds the line gone, and after it the line is back and the partition counts it. It needs the delete's log merged by the node that wrote it, and it predates O227."
      what: "A delete into a sorted partition in pieces, merged into its pieces before a stop, holds across the restart on any filesystem, and O227's row passes from the workspace's build on the Optane."
      details: "Found by O227's workspace run (2026-12-23). Its `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` fails every time from `/optane/shoal-target` and passes from `target/` on btrfs. The same binary, with its test directory moved by a symlink, fails on XFS and passes on btrfs. With every merge held from the delete through the restart, the delete holds on XFS. So the loss is in the merge of the delete's rotated log by the node that wrote it, or in what the next start reads of its pieces. Reproduced on the tree before O227 (`8afc7fd8`); the rows and logs are in `../shoal-benchmarks/shoal-spike-scan/results/o227/i506-*`."
    acceptance:
      - integration: "A row that deletes an archived line of a sorted partition in pieces, lets its log merge, and stops and starts the node with its directory on XFS finds the line gone and the partition a line shorter, and fails before the fix"
      - integration: "`writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` passes from a build whose test directory is on the Optane's XFS"
  - id: "I507"
    title: "Item 507: a routed client's lead-moved-back row finds no write hopped when the balancer settles every lead first, under the workspace's load"
    docs: ["../../../appendix/known-issues.md#507-a-routed-clients-lead-moved-back-row-finds-no-write-hopped-when-the-balancer-settles-every-lead-first-under-the-workspaces-load"]
    description:
      why: "`a_routed_clients_strong_reads_follow_a_lead_moved_back` failed in two workspace runs, ws15 and O234's, with no routed write hopped, since nothing holds the balancer and under load every lead can reach its preferred leader before the row's writes; alone it passes."
      what: "The row makes its premise, a group led away from its preferred leader as its writes go, rather than racing the balancer for it, so it passes under the workspace's load."
      details: "Filed 2026-12-24 by O234's workspace run (at `df25f986`, `/optane/shoal-target`, europa's tmdb node stopped), at its second run as Tests That Fail Under Load asks of a Fixture failure: at `cluster_fixture.rs:27763`, *no routed write hopped, so the client was told of no leader to keep*; ws15 (2026-11-08) failed it the same way at `:25508`. Passed alone three times in three after O234's (20.4 to 25.6 s). By its source the row starts three nodes at lead weights 4:1:1, waits for voters and leaders, and sends 300 routed writes, each to its group's preferred leader, which hops only where another node leads; nothing holds the balancer. Not established: neither run kept the leads at the first write, and a hop answered but not counted would read the same. Fix direction: read `leads_at_preferred` before the writes, and if every lead is there, move one group's lead off its preferred leader (`ELECT off`, as the row at `cluster_fixture.rs:16856` does) before them; if it still fails, log each group's leader and preferred leader at the first write."
    acceptance:
      - integration: "`a_routed_clients_strong_reads_follow_a_lead_moved_back` passes in three workspace runs in a row, or its failure is shown to be the engine's and fixed with a row that reproduces it"
  - id: "I508"
    title: "Item 508: a lab hold of a cluster's node past its grace removes the member for good"
    docs: ["../../../appendix/known-issues.md#508-a-lab-hold-of-a-clusters-node-past-its-grace-removes-the-member-for-good"]
    description:
      why: "The lab's hold stops a tmdb node for as long as a run takes, and a node down past `auto_remove_after` (30 minutes by default) is removed for good; M40's hour-long hold expired europa's member."
      what: "Every lab hold keeps its member in the cluster, its grace suspended while the node is held or longer than any hold, and the procedure says which."
      details: "Filed 2026-12-26 by m40-shard's measurement, which held europa's tmdb node from 23:56 to about 01:03 through its timing and its workspace run. At 00:26:19 titan logged *a down member's grace has elapsed; removing it* for europa (`aa3926a6`, elapsed 1,800,396 ms of a 1,800,000 ms grace) and recorded an `Expiry` plan, blocked since no fourth member can take europa's copies. europa is up again as a voter in the phase `removing`; 3 of 3 copies are held and writes admitted. The cluster was bootstrapped again on 2026-12-25 with the default grace, and that day's holds of titan and hyperion were under 25 minutes. Sixty lab files stop `shoal-tmdb`, and none names the grace. Fix direction: a hold suspends its member's grace (`Maintenance { node, suspend: true }`) once it is called down and resumes it after, or the tmdb cluster takes a longer `auto_remove_after`. Restoring europa's member is the user's call."
    acceptance:
      - feature: "A lab hold longer than the cluster's grace leaves its member in the phase `member`, shown by `status` after a hold of more than 30 minutes"
  - id: "I509"
    title: "Item 509: `LatencyLevel::from_byte` reads a byte past the three levels as a level, where its doc says none"
    docs: ["../../../appendix/known-issues.md#509-latencylevelfrom_byte-reads-a-byte-past-the-three-levels-as-a-level-where-its-doc-says-none"]
    description:
      why: "`LatencyLevel::from_byte` reads a byte through the frame header's two level bits, so 5 reads as Critical and 6 as Standard, where its doc promises none for any byte past the three levels."
      what: "Every byte above 3 reads as none, as the doc says, so a later build's new level values are served at a request's default."
      details: "Filed 2026-12-26 by m40-objects (F179), whose object lane head test first asserted the doc's contract for a byte of 9 and failed: left Some(Critical), right None. It costs nothing today: every build writes as_byte, 0 to 3, and the bytes it reads (a forward's preamble, an object lane request's head) come between nodes, judged where the request came in. Fix direction: return none for a byte above 0b11, with a unit test over every byte. Its page is known-issues.md's item 509, in m40-objects' commit."
    acceptance:
      - unit: "A byte of every value above 3 reads as none through `LatencyLevel::from_byte`, by a unit test over all 256"
  - id: "I510"
    title: "Item 510: a member already removing is expired again by its next down episode, a second Expiry plan recorded"
    docs: ["../../../appendix/known-issues.md#510-a-member-already-removing-is-expired-again-by-its-next-down-episode-a-second-expiry-plan-recorded"]
    description:
      why: "A down member already removing is given a fresh grace at its next down episode and expired again past it, so the control group records another Expiry plan for the same member and drops the grace that said why it was removing."
      what: "A member already removing keeps the grace that records its removal through every later down episode, and no second Expiry plan is recorded for it."
      details: "Filed 2026-12-27 by m40-latency-ring's workspace run, which held europa's tmdb node from 00:28:33 to 01:20:49. europa's member (`aa3926a6`) was removing since item 508's hold under the blocked `Expiry` plan `63471a83`. At 00:58:37 hyperion, the control leader, logged *a down member's grace has elapsed; removing it* for it (elapsed 1,800,480 ms of a 1,800,000 ms grace), and `status` lists a second blocked `Expiry` plan, `ab0e9306`, which it did not after the same night's 15-minute hold. By the source: `SetHealth` to `Down` gives the member a fresh `GraceState` whatever its phase (`types.rs`), `accrue_graces` passes over a `Removed` member and not a `Removing` one (`plane.rs`), and `apply_grace_elapsed` checks the grace's episode and flags, not the phase, so it records another `PlanKind::Expiry`. Fix direction: never open or expire a grace for a member already removing; a fixture row of a member expired, brought up and down past its grace again holding one plan. The tmdb cluster's second plan is the user's to clear, with item 508's. Its page is known-issues.md's item 510, in m40-latency-ring's commit."
    acceptance:
      - integration: "A member expired, brought up, then down past its grace again holds one Expiry plan and keeps the grace that names it, by a fixture row"
  - id: "I525"
    title: "Item 525: a floor's turns are taken by polling, so a rebuild's piece has no bound on its wait"
    docs: ["../../../appendix/known-issues.md#525-a-floors-turns-are-taken-by-polling-so-a-rebuilds-piece-has-no-bound-on-its-wait"]
    description:
      why: "Every Bulk piece waiting on a slice polls its floor every one to five milliseconds and the first poll after a release wins, so among many waiting requests a rebuild's piece has no bound on its wait."
      what: "A slice's floor turns are served in turn, and a rebuild's piece beside many waiting Bulk requests finishes within its bound."
      details: "Filed 2026-12-27 by M40's review. Plausible: the mechanism is read from the source and was not reproduced. With 200 client Bulk requests waiting on a slice at about 37 turns a second, about one rebuild piece in six would wait past ten seconds, and every waiter wakes about a thousand times a second. Its page is known-issues.md's item 525, in m40-review's commit."
    acceptance:
      - integration: "The rebuild row with 128 Bulk reads always waiting on its slice finishes within its bound"
  - id: "I537"
    title: "Item 537: naming Standard on a scan, listing or aggregate needs no grant and escapes every Bulk limit"
    needs: ["Q67"]
    docs: ["../../../appendix/known-issues.md#537-naming-standard-on-a-scan-listing-or-aggregate-needs-no-grant-and-escapes-every-bulk-limit"]
    description:
      why: "A whole scan's, a listing's and an aggregate's default is Bulk, yet naming Standard takes no grant and escapes Bulk's places, every device's gate and F147's link share, and keeps Bulk's gate shut for everyone."
      what: "Q67's answer is built: a grant for a level above a kind's default, or Standard scans held to a share of their own."
      details: "Filed 2026-12-27 by M40's review. Found by M40's security review. Q63 settled that Standard takes no grant since a client may always ask for less, which does not hold where a kind's default is Bulk; Q63 stands until Q67 (filed as Q64, renumbered 2026-12-28) is answered. Its page is known-issues.md's item 537."
    acceptance:
      - integration: "A client naming Standard on a whole scan is served as Q67 decided, by a row beside a Bulk scan of another tenant"
  - id: "I538"
    title: "Item 538: whether a connection may name Critical is judged by its principal once, at its handshake"
    docs: ["../../../appendix/known-issues.md#538-whether-a-connection-may-name-critical-is-judged-by-its-principal-once-at-its-handshake"]
    description:
      why: "A principal granted `critical` on any table has its Critical-named messages ordered at Critical whatever table they name, its flagged connections' relays in Critical's queue, and a grant or revoke since the hello half seen."
      what: "Critical is judged per message against its table's grant where the shard drains it, and a flagged connection's frames that name no Critical run at their own level."
      details: "Filed 2026-12-27 by M40's review. A grant or revoke after the hello is seen by `authorize` and a routed query at once, and by the inbox and the relays only once the connection is recycled, 5 minutes idle and 30 at most. Its page is known-issues.md's item 538, in m40-review's commit."
    acceptance:
      - integration: "A Critical get of a table its principal holds no `critical` on waits as Standard, and a grant made after the hello is seen at the next message"
  - id: "I539"
    title: "Item 539: the log's I/O priority sits below a Critical read's"
    docs: ["../../../appendix/known-issues.md#539-the-logs-io-priority-sits-below-a-critical-reads"]
    description:
      why: "A Critical read carries best effort 0 and the log's writes best effort 4, its syncs none, so on a scheduler that reads a level within its class System's log is not above Critical."
      what: "Decided with the user and built: the log's writes take best effort 0 as well, or F176 says the order holds in the shard and not at the device."
      details: "Filed 2026-12-27 by M40's review. A weighting, not a starvation, and only under a scheduler such as BFQ; the lab's mq-deadline and none read no level within a class. Its page is known-issues.md's item 539, in m40-review's commit."
    acceptance:
      - feature: "F176's page records the decision, and the log's writes carry the priority it names"
  - id: "I540"
    title: "Item 540: below wire 30 a grant naming `critical` beside another privilege drops it in silence"
    docs: ["../../../appendix/known-issues.md#540-below-wire-30-a-grant-naming-critical-beside-another-privilege-drops-it-in-silence"]
    description:
      why: "Below wire 30 a grant of `read` and `critical` commits `read` and answers `Applied`, never saying `critical` was held out, and no later activation grants it."
      what: "A grant naming a privilege its wire does not take yet is refused, or its reply names what was held out."
      details: "Filed 2026-12-27 by M40's review. As F151's `scan` was; F173 documents the holding out but not that the operator is never told. Its page is known-issues.md's item 540, in m40-review's commit."
    acceptance:
      - unit: "A grant of `read` and `critical` at wire 29 is refused, or its reply names `critical` as held out"
  - id: "I541"
    title: "Item 541: a root whose device the probe cannot read is gated as solid state, with no ceiling"
    docs: ["../../../appendix/known-issues.md#541-a-root-whose-device-the-probe-cannot-read-is-gated-as-solid-state-with-no-ceiling"]
    description:
      why: "A btrfs, ZFS, NFS or overlay root sits on an anonymous device the probe reads as solid state, so a rotational disk under it reads Bulk unpaced while its gate is open, where it kept O208's ceiling before M40."
      what: "A root whose media the probe cannot read keeps a ceiling or is warned of at start, and an inventory can name a root's media."
      details: "Filed 2026-12-27 by M40's review. A root's `media` names it today, but shoaladm renders none. Its page is known-issues.md's item 541, in m40-review's commit."
    acceptance:
      - unit: "`Paces::of` a root whose device the probe cannot read keeps a ceiling, or the node warns that its media is a guess"
  - id: "I542"
    title: "Item 542: a principal's unwritten scan answers are bounded across every level together"
    docs: ["../../../appendix/known-issues.md#542-a-principals-unwritten-scan-answers-are-bounded-across-every-level-together"]
    description:
      why: "F148's half of the scan budget for a principal's unwritten answers is one across its levels, so its Bulk export, whose answers its link's share holds, can shed its own Standard page."
      what: "The allowance is kept by level as a principal's places are, or the docs say it is shared."
      details: "Filed 2026-12-27 by M40's review. Older than M40; `scan_shares.rs`'s module doc was corrected in m40-review's commit to say so. Its page is known-issues.md's item 542, in m40-review's commit."
    acceptance:
      - integration: "A principal's Standard page is answered while its Bulk answers hold half the scan budget unwritten"
  - id: "I543"
    title: "Item 543: with scans off, the object store's I/O never reaches the level figures"
    docs: ["../../../appendix/known-issues.md#543-with-scans-off-the-object-stores-io-never-reaches-the-level-figures"]
    description:
      why: "With `scans.enabled: false` the object store makes paces of its own and F180's figures read only the scans', so an object-only node's device figures by level read zero."
      what: "The level figures read the object store's own paces beside the scans', each device once."
      details: "Filed 2026-12-27 by M40's review. F180 lists it as a limitation. Its page is known-issues.md's item 543, in m40-review's commit."
    acceptance:
      - integration: "An object-only node with scans off reports its devices' I/O by level"
  - id: "I544"
    title: "Item 544: shoal-bench renders an object arm and its twins at each level as one point"
    docs: ["../../../appendix/known-issues.md#544-shoal-bench-renders-an-object-arm-and-its-twins-at-each-level-as-one-point"]
    description:
      why: "`split_id` keys an object arm by its first three id segments, so an arm and its `at-critical` and `at-bulk` twins collapse into one point on a store's page."
      what: "Each twin is a point of its own, or the store pages go with shoal-bench."
      details: "Filed 2026-12-27 by M40's review. shoal-bench is being retired (todos.md, Retiring shoal-bench). Its page is known-issues.md's item 544, in m40-review's commit."
    acceptance:
      - unit: "`split_id` keeps an object arm's twins at each level apart"
  - id: "I545"
    title: "Item 545: a forwarded bundle's answer waits at System on its origin shard, whatever level its client named"
    docs: ["../../../appendix/known-issues.md#545-a-forwarded-bundles-answer-waits-at-system-on-its-origin-shard-whatever-level-its-client-named"]
    description:
      why: "Every peer frame is placed at System, so a forwarded Bulk get's answer lands on its origin shard ahead of every Critical request, in raft's queue, whatever level its client named."
      what: "A forward's answer carries its level and waits at it on its origin shard."
      details: "Filed 2026-12-27 by M40's review. F174 lists it as a limitation; no worse for raft than before M40. Its page is known-issues.md's item 545, in m40-review's commit."
    acceptance:
      - integration: "A forwarded Bulk get's answer waits at Bulk on its origin shard"
  - id: "I547"
    title: "Item 547: a Critical write on a standalone node is answered after every message its loop had queued"
    docs: ["../../../appendix/known-issues.md#547-a-critical-write-on-a-standalone-node-is-answered-after-every-message-its-loop-had-queued"]
    description:
      why: "A write's log I/O is a task in the shard loop's own queue, which glommio runs only when the loop suspends, and the loop never suspends while a message is held, so a Critical write is answered last."
      what: "A write's log I/O is issued as soon as it is spawned, and a Critical write beside a Standard backlog is answered ahead of it."
      details: "Filed 2026-12-27 by M40's review. Older than M40, reproduced by the ignored row `levels::a_critical_writes_answer_is_not_held_behind_the_standard_queue`: the write was handled at about the eightieth message of four thousand and answered last. Either fix moves the loop's share and wants a lab A/B. Its page is known-issues.md's item 547, in m40-review's commit."
    acceptance:
      - integration: { text: "A Critical write's answer is not held behind the Standard queue, by the levels row un-ignored", test: "shoal/tests/levels.rs::a_critical_writes_answer_is_not_held_behind_the_standard_queue" }
  - id: "I548"
    title: "Item 548: a scrub asked of a pool with nothing placed is never called served"
    docs: ["../../../appendix/known-issues.md#548-a-scrub-asked-of-a-pool-with-nothing-placed-is-never-called-served"]
    description:
      why: "A pool's scrub is served once a counted group has reported the request, and a pool no bucket is bound to counts none, so following its scrub never ends and the bench's deep_scrub runs out its timeout."
      what: "A scrub asked of a pool whose map places no group is served at once, and the bench's deep_scrub finishes on a cluster with such a pool."
      details: "Filed 2026-12-27 by M40's exit, whose drivers ran a deep scrub of fast and bulk on the tmdb schema: fast's 90 groups finished in about 100 s beside gets at concurrency 16, and the arm ran out its 1,200 s as unfinished, bulk never served. As old as the object store's follow (deep_against needs a counted group since F68 to F114); M23's exit's unfinished deep scrub had the same bulk. The exit measured its scrub with bulk left out (m23-lab.sh DRIVERS_NO_BULK=1). Its page is known-issues.md's item 548, in m40-exit's commit."
    acceptance:
      - unit: "ScrubFigures::served is true for a request of a pool with nothing placed and nothing counted, by a row in shoal-proto's scrub tests"
      - integration: "The bench's deep_scrub on a cluster with a pool no bucket is bound to finishes once the bound pools' groups are served"
  - id: "I549"
    title: "Item 549: a failed device's rebuild beside light gets halves their rate and raises their p99 four times"
    docs: ["../../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times"]
    needs: ["i549-cause"]
    helps: ["O252"]
    description:
      why: "With a pool device failed, the gets beside its moves fall to half their rate and four times their p99 at 2 in flight, and 1.41 times at saturation, past W7's budget, while a scrub of the same pool costs them nothing."
      what: "A solid state device's gate is kept by the drive under its volume, so the Standard I/O of every volume on a drive shuts Bulk on all of them, and a failed device's moves cost the gets beside them no more than W7's budget, or the cost left is recorded as the rebuild's floor."
      details: "Filed 2026-12-27 by M40's exit on the tmdb schema's side cluster at 4a52dd19, get100 of 1 MiB objects, two rounds (shoal-spike-scan/results/m40/exit-drivers.md): at 2 in flight the gets fell from 242 a second to 130, their p99 from 21.3 ms to 86.9 [76.5, 97.3]; at 16 from 413 to 355, their p99 from 159 ms to 224 [185, 263]. A deep scrub left them at 0.97 and 1.00. Its cause isolated by i549-cause (2026-12-27, four rounds a side, shoal-spike-scan/results/m40/i549-drivers.md): the rebuild's own I/O at its unpaced rate. At the defaults the gets ran at 0.573 of before and their p99 2.79 times; with every gate shut (hold 1s) 0.832 and 1.50; with the rebuild held to 16 MiB a second (recovery_ceiling) 0.803 and 1.57, both disjoint from the defaults. A failed device's copies move by host to the host's other pool volume, whose gate is its own (a filesystem's major:minor) though it shares titan's one 970 EVO with the tables, so it stayed open (0.986) and its writes went unpaced up to the 256 MiB a second ceiling. Decided with the user on 2026-12-28: the fix tried first is a gate kept by the drive under a volume (the probe already finds the disk through sysfs), measured on i549-cause's harness against W7's budget and the rebuild's time; a lower solid state recovery ceiling (16 MiB settled the moves in 302 s against 91) and O252's learned hold are the fallbacks. A floor alone left the moves unfinished at 400 s. Left beside a slowed rebuild: 0.80 to 0.83 of the rate and 1.5 times the p99, the failed device's own gets and the slowed rebuild not told apart. Delivered with M40 as filed, by the user's decision of 2026-12-28. Its page is known-issues.md's item 549."
    acceptance:
      - performance: { text: "The drivers' device_fail arm at 2 in flight on a side whose gate stays shut between gets against the defaults says which cause it is, its rounds disjoint or not", test: "shoal-spike-scan/results/m40/i549-drivers.md", status: met }
      - unit: "Two roots on volumes of one drive share one gate, so a Standard read on one shuts Bulk on the other within its hold, and roots on two drives keep a gate each"
      - performance: "With the cause fixed, the gets' p99 during a failed device's moves within W7's budget of before at 2 and at 16 in flight (failure-get-p99-ratio)"
  - id: "Q67"
    title: "Q67 Whether Standard on a kind whose default is Bulk needs a grant"
    docs: ["../contract.md#questions-to-answer", "../latency-levels.md#questions-for-q63"]
    description:
      why: "Q63 took Standard and Bulk without a grant since a client may always ask for less, but for a whole scan, a listing or an aggregate, whose default is Bulk, Standard asks for more (item 537)."
      what: "Settled with the user: whether naming a level above a kind's default takes a grant, or Standard scans are held to a share of their own, recorded on contract.md."
      details: "Opened 2026-12-27 by M40's security review as Q64, with the user, who chose to file item 537 and draw this question rather than change Q63's answer; Q63 stands meanwhile. Renumbered Q67 on 2026-12-28 with the user, since the shoalctl plan's Q64 came first and the filesystem plan holds Q66. contract.md's Q67 row and latency-levels.md's questions name it."
    acceptance:
      - feature: "contract.md's Q67 row says Settled, and its record says what a Standard scan, listing or aggregate needs"
  - id: "I490"
    title: "Item 490: a write with a move's old quorum short by one is answered Ok under the workspace's load"
    status: done
    docs: ["../../../appendix/resolved/move-held-at-its-third-phase.md"]
    description:
      why: "`learner_never_counts_before_configuration_commit` was answered `Ok` for a write with its move's old quorum short by one in O200's workspace run, an assertion of what a write was answered, though alone it passes in about 4 s."
      what: "Whether the row's cut raced the move past its third phase, so the write had a quorum of the new configuration, or a learner counted toward the old quorum is known, and the row or the engine is fixed."
      details: "Filed 2026-12-12 from O200's workspace run at `77e4834c`, its first failure, passing alone after on the Optane three times in three (4.2 to 4.4 s). Not O200's: no segment hand-off is on a write's commit. Keep its child logs at its next failure (`SHOAL_CHILD_LOG_TESTS`), and read the move's record at the cut. Its third failure, in O214's workspace run (2026-12-18, at `86e4f413`), was its first at the row's later assertion: the write was refused as expected, and one of the set's three groups had run its whole move to Activated (configuration 4) in 284 ms, the next a learner from 10 ms after, which fits the row racing its own cut. Which group the write went to is not in the message. It passed alone after three times in three (4.32 to 4.33 s)."
    acceptance:
      - integration: "Whether the move had passed its third phase when the row cut its quorum is established from a failing run's child logs or a reproduction"
      - integration: "`learner_never_counts_before_configuration_commit` holds the move at its third phase across its cut, and passes every workspace run at six threads in `/optane/shoal-target` over several runs"
  - id: "I467"
    title: "Item 467: a covering page on titan's mixed layout reads at a fifteenth of the SSD layout's rate"
    status: done
    docs: ["../../../appendix/resolved/scan-cost-taught-by-device-wakes.md"]
    description:
      why: "On titan's day-major mixed layout, the index and maps on the 970 EVO and the archives on the disk, archived covering pages read 624 entries a second where the SSD layout's read 9,224, the SSD busy 8 to 14 ms a second against the scans' share of 75."
      what: "A read that may be waking a solid state device teaches its pace nothing, so the 970 EVO's 14 ms wakes between a page's disk seeks no longer set its cost, and a covering page on the mixed layout reads at its SSD's share."
      details: "Cause, found 2026-12-11 on the lab branch `i467-lab`: under the kernel's default power state transitions the 970 EVO takes about 14 ms to answer a read after 300 ms idle (about 100 µs awake), and an ordered page of whole rows leaves it idle between its disk seeks, so a third of the post-restart check's index and map reads were wakes and the first window taught the SSD 942 ns a byte. The fix (`scans.rs`: `WAKE_GAP`, `TablePace::place`): a read placed after the device's scans left it idle 50 ms with no foreground read in flight, and every read placed before that one ends, is charged and counted busy but teaches nothing; a rotational disk's every read teaches. Runs in `shoal-spike-scan/results/i467/`."
    acceptance:
      - perf: { text: "On X21's pages leg on titan, an archived covering page on the day-major mixed layout reads within 0.8 of the SSD layout's entries a second, one in flight", metric: "covering-mixed-over-ssd", at-least: 0.8 }
    performance:
      labels: ["M27's exit again", "The fix"]
      note: "X21's pages leg in process on titan, archived covering pages one in flight, entries a second at the median of four rounds with their range. Before: M27's exit again (`f364a106`, 2026-11-27). After: the fix `e7a35dc1` on the lab branch `5c43a9c5` (2026-12-11), day-major SSD and mixed layouts turned by round, `performance` governor, tmdb node and timers held. The ratio's range is the rounds' own pairs."
      metrics:
        - { name: "mixed over SSD, covering entries a second", key: "covering-mixed-over-ssd", better: higher, before: [0.068, 0.057, 0.148], after: [0.918, 0.900, 1.096] }
        - { name: "day-major mixed, covering entries a second", key: "covering-mixed-entries", better: higher, before: [624, 535, 1344], after: [23230, 22972, 27827] }
        - { name: "day-major SSD, covering entries a second", key: "covering-ssd-entries", better: higher, before: [9224, 9063, 9388], after: [25292, 25087, 25533] }
  - id: "I468"
    title: "Item 468: an ordered page's index step holds a Zen1 host's core past 100 µs on its own cpu about once in a hundred"
    status: done
    docs: ["../../../appendix/resolved/ordered-index-steps-by-their-cost.md"]
    description:
      why: "On the side cluster `m27`, 0.35% to 1.9% of an ordered read's index steps on titan and hyperion passed 100 µs on their own cpu, europa's under 0.015%; Resolved #461 and #462 were measured on europa alone."
      what: "Which part of an index step holds a Zen1 core is known, and a step there takes no more entries than its host does in 100 µs, so no index step passes the bound on its own cpu."
      details: "Cause, found 2026-12-11 on the lab branch `i468-lab`: a range's merge filled every run's cursor after every entry it took, each fill searching its page for the lower bound, so a key cost every run a binary search, about 40 ns a run on europa and 130 to 160 on titan; a step of 256 over three runs held titan's core 147 µs. The fix (`0d6ab693`, `43f82639`): a page is searched once as its cursor takes it and only a moved cursor is filled (`fill`, `finish_range`), and a step takes what 50 µs holds at what a key has cost its index, learned over all of a step's holds on their own cpu, at least 16 (`KeyCost`, `INDEX_STEP_TIME`). On M27's exit side cluster at `43f82639`, four rounds, 162 of 2,354,694 index steps on the Zen1 hosts passed 100 µs on their own cpu where 16,995 of 2,259,855 had: 1 to 18 a capture of a read of entries remain, so the criterion is not met; they are item 487. The side cluster also found item 488. Runs in `shoal-spike-scan/results/i468/`."
    acceptance:
      - perf: { text: "On M27's exit side cluster, no index step of an ordered read past 100 µs on its own cpu on titan or hyperion in any round", metric: "index-steps-past-100us-cpu", at-most: 0 }
    performance:
      labels: ["M27's exit again", "The fix"]
      note: "M27's exit side cluster `m27`, four rounds each, each arm's last server sample less its first, the median of the captures with their range. Before: M27's exit again (2026-11-28). After: `43f82639` (2026-12-11), built by `m27-exit-lab.sh` on M27's exit's dataset, each host's tmdb node, timers and governor held. Steps past 100 µs are a capture's of a read of entries on one Zen1 member that read it; a key's cost and a step's mean are the reads of entries alone and after a restart."
      metrics:
        - { name: "index steps past 100 µs on their own cpu, a capture of a read of entries on titan or hyperion", key: "index-steps-past-100us-cpu", better: lower, before: [736.5, 135, 1357], after: [9, 1, 18] }
        - { name: "cost a key of an index step on its own cpu, titan and hyperion, ns", key: "index-step-ns-a-key", better: lower, before: [563, 534.7, 588.6], after: [311.6, 298.9, 322] }
        - { name: "mean index step on its own cpu, titan and hyperion, µs", key: "index-step-mean-cpu-us", better: lower, before: [30.5, 28.8, 32.8], after: [15.4, 14.9, 15.7] }
        - { name: "cost a key of an index step on its own cpu, europa, ns", key: "index-step-ns-a-key-europa", better: lower, before: [148.6, 144.6, 149.8], after: [103.8, 101.5, 105.4] }
  - id: "I469"
    title: "Item 469: several groups quarantined at once on one leader are repaired 30 s apart"
    status: done
    docs: ["../../../appendix/resolved/stalled-copies-asked-in-turn.md"]
    description:
      why: "A shard leading several groups whose copies are committed `Unreadable` proposes each group's repair at one map version, so every proposal after the first is refused stale and waits out the 30 s retry; one lost archive quarantines every group its shard hosts."
      what: "A shard asks for one stalled member's repair at a time and reads every answer, and an ask refused for a stale version is asked again once its map has moved past it, so every group it leads with a copy quarantined `Unreadable` is repaired in seconds, not 30 s apart."
      details: "Resolved 2026-12-11: `repair_stalled_copies` asks for the least due group alone, nothing while an ask is unanswered (`stall_repair_asking`); a task reads the answer and hands it to the shard's loop (`StallRepairAnswered`); the next ask waits for the map to reach the version the answer named (`stall_repair_floor`), and a `StaleVersion` refusal clears the group's retry, so it is asked again then. The control state applies nothing differently, so no wire version moves."
    acceptance:
      - integration: { text: "Two groups one node leads, quarantined `Unreadable` at once, are both repaired well inside 30 s", test: "shoal/tests/cluster_fixture.rs::stalled_copies_of_two_groups_one_node_leads_are_repaired_together", status: met }
  - id: "I471"
    title: "Item 471: a page's merge polls hold their shard past 100 µs about forty times a 64 MiB page"
    status: done
    docs: ["../../../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page"]
    description:
      why: "A page's merge, readers and task run on their shard's thread, and beside pages of a 64 MiB partition its merge's polls passed 100 µs about forty times a walk page and once a client's page, at most 221 µs, against W7's step clause."
      what: "What holds a merge's or a task's poll past 100 µs is known by its parts, and that a get waits for it; the fixes are filed as O223, O224 and O225, taken up apart with the user."
      details: "Filed 2026-11-29 by Resolved #375, which built the count (`WalkClassFigures::polls`). Attributed 2026-12-12 by a test-armed recorder of long polls by their parts (`faults::record_long_polls`, `step_clock::enter_poll_part`) read by `page_holds` beside its gets: a walk page's long merge poll is ~~one 1 MiB record's look (116 to 122 µs)~~ two 1 MiB records' looks of about 58 µs each (corrected by O224's runs, 2026-12-22), a client page's is its cut and its look in one poll, a task's a chunk's serialize; 92 to 99.5% had a get in flight across their end, which waited for nearly all of it, since a get's socket readiness is on glommio's main ring and never preempts. ~~glommio's `yield_if_needed` gives the thread up only once the scan queue's 100 µs slice ends or another queue has work, so a poll past 100 µs may cost a get nothing.~~ The fix of what it found was decided with the user (2026-12-12) to be taken up apart, so item 471 stays open."
    acceptance:
      - unit: { text: "A page's merge's and a client scan's task's polls past 100 µs are recorded split into the parts their work ran, the parts summing to the wall, and nothing is recorded while no test records", test: "shoal/tests/scan_encodes.rs::a_long_polls_parts_are_recorded", status: met }
      - perf: { text: "Beside back-to-back pages of a 64 MiB partition, on a core of its own, every merge and task poll past 100 µs is attributed to the parts that held it, and whether a get was in flight across its end and how long it waited is measured", test: "shoal/tests/page_holds.rs::what_a_large_partitions_page_holds_its_shard_for", status: met }
  - id: "I472"
    title: "Item 472: a taskset on an in-process timing places none of its node's shards"
    status: done
    docs: ["../../../appendix/resolved/timings-placed-off-pinned-cores.md"]
    description:
      why: "Every executor pins itself where its node's conf says, whatever the process's mask, so a timing quoted as run under `taskset -c 12-15` ran its shards on cpus 16 and 1 to 3 on europa, beside the tmdb node and whatever the scheduler put there."
      what: "Each in-process timing places its shards on cores nothing else pins and off its own client's (`utils::place_timing`), and says where they ran and what else is pinned there (`utils::report_placement`); the engine is unchanged."
      details: "Filed 2026-11-29 by Resolved #375, whose tail was this shared cpu. `page_holds` placed its shard by `PAGE_HOLD_EXCLUDE_CORES`; F155's, F156's, F157's, F158's, O197's and item 450's timings did not. Resolved 2026-12-12 (Resolved #472): every node-starting timing keeps its own list, else `SHOAL_TEST_EXCLUDE_CORES`'s, else core 0, every core another process's user thread is pinned to and the cores of its own `taskset`. A node that takes its cpus from its affinity was rejected with the user: a timing's shards would share its client's cpus. The figures quoted before stand as europa's."
    acceptance:
      - integration: { text: "An in-process timing on europa reports the cpu each of its shards ran on, and none of them is a cpu the deployed tmdb node pins", test: "shoal/tests/fields_records.rs::what_a_listing_reads_an_entry", status: met }
  - id: "I473"
    title: "Item 473: rows read back past a node's floor under the workspace's load are evicted past the row's bound"
    status: done
    docs: ["../../../appendix/resolved/floor-read-back-bound.md"]
    description:
      why: "`resident_floor::a_node_past_its_floor_holds_its_rows_to_a_reserve` evicts 8,997 to 9,997 of 10,000 partitions over its read-back, past its bound of seven tenths, in every workspace run since Resolved #375's, and alone after on the Optane and btrfs since O165's, so it is no flake of the load."
      what: "Whether a slow read-back only meets more checks than the row allows for, counting a partition twice, or a pass evicts past three fifths of the reserve Resolved #338 holds it to, is known, and the row or the reserve fixed so it passes."
      details: "Filed 2026-11-29 by Resolved #375's workspace run. Failing alone since O165's run (8,997 and 8,998 on two trees), on Resolved #453's tree (9,942 to 9,996), in O193's (9,997, alone after on btrfs 9,969), and again in O194's workspace run (2026-12-09, `c0f9742c`). The next failure must keep each pass's evictions with its pressure (`resident_passes`, `floor_passes`, by shard) across the read-back, which the row reads only before and after it. Resolved 2026-12-12 (Resolved #473): the row's bound, not the reserve. A debug read-back of about 790 ms met three memory checks, each pass evicting the rows it had still to read, which it loaded again; every pass left three fifths of the reserve. The row now judges the read-back by the eviction list it leaves (`ReadVerb::Evictions` reports it); the read-back's slowdown since #338 is O226."
    acceptance:
      - integration: { text: "`a_node_past_its_floor_holds_its_rows_to_a_reserve` passes every workspace run at six threads in `/optane/shoal-target` and alone, or what it found is attributed and fixed", test: "shoal/tests/resident_floor.rs::a_node_past_its_floor_holds_its_rows_to_a_reserve", status: met }
  - id: "I474"
    title: "Item 474: a merge folded a partition's pieces one at a time"
    status: done
    docs: ["../../../appendix/resolved/pieces-folded-in-one-pass.md"]
    description:
      why: "A merge's load and `fold_chain` folded a partition's pieces through `fold`, each fold recounting every row, so a partition in 945 records was walked about 470 times and a 1 GiB partition's merges fell behind for good; `join` rebuilt its tree at every piece."
      what: "Every later record of a chain is folded over its base in one pass (`IntentReadSupport::fold_all`), its tombstones dropped and its size recounted once, and `join` builds its tree once."
      details: "Found by O164's before and after (2026-11-29) and fixed in the same node."
    acceptance:
      - unit: { text: "Folding about 300 pieces of a 6,000-row partition walks its rows at most twice", test: "shoal-core/src/server/tables/partitions.rs::tests::a_merges_fold_of_its_pieces_walks_its_rows_once", status: met }
      - unit: { text: "A one-pass fold leaves what folding in turn and applying every batch whole leave, over 200 seeds", test: "shoal-core/src/server/tables/partitions.rs::tests::a_chain_folded_in_one_pass_holds_what_it_does_folded_in_turn", status: met }
  - id: "O201"
    title: "O201 A get's merge over resident rows deserializes every piece"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call"]
    description:
      why: "A get of a large sorted partition written to while cold merges its pieces under its resident rows by deserializing every piece in one call on the shard's loop."
      what: "The merge of a partition's pieces under its resident rows holds the shard's loop for one piece at a time, or none."
      details: "Found building O165, whose loader checks the pieces in steps; the merge path (`decode_read`, the `Loaded` arm of `PersistentSortedTable::load_partition`) deserialized them whole. Built (2026-12-12) as the loader decoding a merge read's pieces in its own task, a step each after its check (`set_decoder`, `decode_piece::<P>`), joined as they come with their size counted (`SortedPartition::append_piece`), and the loop replaying only its resident rows over the decoded copy (`merge_counted`). Its longest get beside merges halved but stayed just past half of before's, held by the eviction's drop of a merged partition, filed as O229. Found on the way, O227, O228 and O229. The record is `shoal-spike-scan/results/o201/README.md`."
    acceptance:
      - unit: { text: "Pieces joined one at a time with `append_piece` hold the rows `join` leaves, and a size equal to their recount", test: "shoal-core/src/server/tables/partitions.rs::tests::pieces_joined_one_at_a_time_count_what_a_recount_does", status: met }
      - unit: { text: "Resident rows (new rows, rows replacing archived ones, tombstones over archived rows) replayed over a decoded copy with `merge_counted` leave the rows, tombstones and size `merge_from_disk` leaves, recounting nothing", test: "shoal-core/src/server/tables/partitions.rs::tests::resident_rows_merged_over_a_decoded_copy_count_what_a_recount_does", status: met }
      - integration: { text: "A get's merge of a partition in pieces under a resident row, each piece's decode stretched, leaves its shard answering a resident get between pieces, its longest wait under half the merge's stretched total, and the get sees both an archived line and the resident one", test: "shoal/tests/piece_merges.rs::a_gets_merge_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time", status: met }
      - integration: { text: "A piece that fails its check on a merge read is refused to the get by name, and the partition beside it still reads", test: "shoal/tests/piece_merges.rs::a_piece_that_fails_its_check_on_a_merge_read_is_refused_by_name", status: met }
      - perf: { text: "Beside one-line gets that each merge a 64 MiB partition in pieces at the 1 MiB bound under a resident line, the cell's longest get is at most half of before's", metric: longest-get-merge-us, at-most: 29880.0 }
    performance:
      note: "`page_holds` with `PAGE_HOLD_PATHS=overlay`, in release, in process on europa, its tmdb node running: four 64 MiB partitions of 85 records at the 1 MiB bound, each with a line written over its archive unread (`faults::blind_sorted_inserts`, every line ending its log, `fragment_max_chain: 0`) before a get of one of its archived lines, so every get merged every piece under that line; beside a resident cell's gets on the same shard on cpu 8, mimalloc at a 100 ms purge delay, the governor at powersave; two rounds a side, before, after, after, before. Before is `8854378e` with the after's harness; after is O201's commit `58e0d2a6`. Each figure is `[median, lo, hi]` of the two rounds. The after side's slow gets are the eviction's drop of a merged partition (O229), by a perf profile of the shard's cpu; the p99 beside rose since a get waits for a piece's decode poll."
      metrics:
        - name: "64 MiB merges, the cell's longest get beside them, µs"
          key: longest-get-merge-us
          unit: µs
          better: lower
          before: [59759.0, 59579.0, 59939.0]
          after: [31680.5, 31561.0, 31800.0]
        - name: "64 MiB merges, the cell's gets past 5 ms beside them in 8 s"
          key: gets-past-5ms-merge
          better: lower
          before: [85.0, 85.0, 85.0]
          after: [38.5, 38.0, 39.0]
        - name: "64 MiB merges, the cell's p99 beside them, µs"
          key: get-p99-beside-merge-us
          unit: µs
          better: lower
          before: [134.0, 134.0, 134.0]
          after: [604.0, 603.0, 605.0]
        - name: "64 MiB merges made in 8 s"
          key: merges-in-8s
          better: higher
          before: [86.0, 86.0, 86.0]
          after: [79.0, 79.0, 79.0]
        - name: "A 64 MiB merge's cost to its shard's cpu, ms"
          key: merge-shard-cpu-ms
          unit: ms
          better: lower
          before: [92.5, 92.49, 92.56]
          after: [100.48, 100.46, 100.49]
  - id: "I475"
    title: "Item 475: a light scrub under load ends with an unexplained copy still on its holder"
    status: done
    docs: ["../../../appendix/resolved/restarted-member-judged-by-its-last-run.md"]
    description:
      why: "In O166's workspace run `a_scrub_refused_for_now_judges_its_group_again` saw a light scrub end with node two's copy no row names still there, an assertion of what a node holds, though it passed alone after."
      what: "A member restarted and committed up is judged by its own run, so a scrub asked as it rejoins reaches its slices; the two scrub rows read their scrub's end from every group's cursor too."
      details: "Found by O166's workspace run (2026-11-29). The control leader's detector judged a restarted member by its last run's silence and called it down again until its first report, and the row's scrub passed it over in that window (Resolved #475). Its other failure, the scrub's end read through `PoolStatus` while a group whose lead moved still ran, is item 491."
    acceptance:
      - integration: { text: "The cause is established by a failed run's evidence (the row's failure message and its children's logs at INFO), naming which way the pass ended with the copy still there", test: "shoal/tests/cluster_fixture.rs::a_restarted_member_is_not_called_down_for_its_last_runs_silence", status: met }
      - integration: { text: "The fix is the engine's where the engine is at fault, or the fixture's where the row asked too early", test: "shoal-core/src/server/control/detector.rs::a_newer_run_is_not_judged_by_an_older_runs_silence", status: met }
      - integration: { text: "`a_scrub_refused_for_now_judges_its_group_again` passes 40 runs alone in a row, where it failed about one in ten, and `unexplained_chunk_is_found_and_reclaimed` passes 20", test: "shoal/tests/cluster_fixture.rs::a_scrub_refused_for_now_judges_its_group_again", status: met }
  - id: "I478"
    title: "Item 478: a cluster member whose file requires no authentication serves every client everything"
    status: done
    docs: ["../../../appendix/resolved/cluster-requires-authentication.md"]
    description:
      why: "Each node reads `auth.required` from its own file and nothing compares it with the cluster's, so a member that requires nothing serves every client that reaches it every table, whatever the other members require."
      what: "The bootstrapper's `auth.required` is committed in the cluster's policy and every member reports its own; a member whose file requires none is refused by name where the cluster requires it, at the leader's door, at its restart and on any apply."
      details: "Filed while fixing item 421 (2026-12-02). Reproduced (2026-12-13, afaeefd5): a joiner whose file required nothing was admitted, and a client with no credentials wrote and read a `Row` through it. Fixed as Resolved #478: `BootstrapPolicy::requires_auth`, `MemberRecord::requires_auth` and `ControlState::judge_authentication`, and `ControlHandle` names the thread's own failure where an ask finds it gone. Decided with the user: a member requiring authentication on an open cluster is admitted, and a cluster bootstrapped before the fix holds nobody."
    acceptance:
      - integration: { text: "A cluster member whose file requires no authentication is refused by name where the cluster requires it, and a client reaching it is never served a table its grants do not name", test: "shoal/tests/cluster_fixture.rs::a_member_requiring_no_authentication_is_refused_by_name", status: met }
  - id: "O202"
    title: "O202 An encode step's copies from room its shard keeps"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps"]
    description:
      why: "An encode step copies each resident partition into a buffer of its own, so a paced scan's freed copies lie empty past mimalloc's purge delay, and the purge's madvise and refaults land inside its steps and cost every row a sixth more."
      what: "Every copy an encode step makes is written into room its shard's thread keeps and given back when its page is done with it, as F136 does for a capture's collections, so a paced scan's steps purge and fault nothing back."
      details: "Found by O180's runs (2026-11-30) and filed as decided with the user: 9.4 a 10,000 of a paced scan's encode steps were held most by the purge's madvise, a median of 121 µs inside the step, and with the purge off every row cost 0.77 µs of its step's own cpu against 0.93. O195 is the allocator's purge for every shard. **Built** (2026-12-13, 5465c402) as a pool of the copies' sizes, not one buffer a step: `StepCopy` in walk/serializer.rs, taken by `StepSerializer::serialize` from the thread's room by size class (four a doubling, 64 B to a step's 64 KiB), carried through the captured partitions, a planned partition's parts, a sorted fold's held parts and a walk's records (`HeldBytes::Step`), and kept again only when dropped on its own thread, at most 4 MiB a thread; a record written into a connection's frames leaves the keeping. A warmed step of forty kibibyte rows allocated 40 times before and none after. **Measured on titan** (O180's run with sides, four rounds, record shoal-spike-scan/results/o202/README.md): a paced scan's long encode steps 144.2 to 13.8 a 10,000, its cost a row 0.788 µs to 0.589, its shards' madvise 58.5 to 26.1 a second and faults 3,590 to 2,354, no node evicting and the cell unmoved. Criterion 1 is unmet as predicted: the shards still purge what a paced page frees outside its encode steps, above the unpaced scan's 21.1 a second, filed as O230. O180's 0.77 µs was that tree's, before O188."
    performance:
      labels: ["Side A, the tree before (a91797d6)", "Side B, O202 (5465c402)"]
      metrics:
        - { name: "titan, every encode step's own cpu a row of a resident scan in rows paced to 25% of the link", key: "encode-cpu-per-row", unit: "µs", better: lower, before: [0.788, 0.786, 0.83], after: [0.589, 0.584, 0.602] }
        - { name: "titan, a paced resident scan's encode steps past 100 µs on their own cpu, a 10,000", key: "titan-paced-encode-steps-past-100us", unit: "a 10,000", better: lower, before: [144.2, 137.1, 177.2], after: [13.8, 11.0, 15.4] }
        - { name: "titan, the shards' madvise(MADV_DONTNEED) calls a second beside a paced resident scan", key: "titan-paced-madvise-per-sec", unit: "a second", better: lower, before: [58.5, 51.8, 65.5], after: [26.1, 25.0, 28.3] }
        - { name: "titan, the shards' faults a second beside a paced resident scan", key: "titan-paced-faults-per-sec", unit: "a second", better: lower, before: [3590.0, 3377.0, 3897.0], after: [2354.0, 2312.0, 2457.0] }
      note: "Titan: m24-exit-lab.sh with sides (PACE_ONLY=1, AB_ORDER=\"A B\"), the node m24-node (mimalloc, five shards, znver1, 6 GiB), a million resident tagged rows of about a kibibyte, the cell beside a scan in rows from europa at 25% of the link, every arm traced by o180-alloc.bt; four rounds on 2026-12-13, the sides rotated by round, each figure [median, least, greatest] over the rounds (o202/lab-report.py over arms.json)."
    acceptance:
      - performance: { text: "A paced resident scan's shards call madvise(MADV_DONTNEED) and fault at most as often beside it as beside an unpaced scan, on titan, by o180-alloc.bt", test: "shoal-spike-scan/results/o202/lab-report.py", status: unmet }
      - performance: { text: "A paced resident scan's encode steps past 100 µs on their own cpu a 10,000 fall by the purge's share, and every step's own cpu a row falls toward the purge-off arm's 0.77 µs (encode-cpu-per-row)", metric: "encode-cpu-per-row", at-most: 0.786 }
      - integration: { text: "A node's resident set beside the cell stays within its budget with the kept room, and no row is evicted for it", test: "shoal-spike-scan/results/o202/lab-report.py", status: met }
      - unit: { text: "A warmed encode step writes every copy into room its thread kept and allocates none", test: "shoal-core/src/server/tables/walk.rs::batch_tests::a_warmed_step_copies_into_kept_room", status: met }
      - unit: { text: "A copy is kept, emptied, only by the thread it came from, within 4 MiB a thread and no buffer past a step's bytes, and one written into a connection's frames leaves the keeping", test: "shoal-core/src/server/tables/walk/serializer.rs::tests::a_copy_is_kept_by_its_thread_within_its_bounds", status: met }
  - id: "O203"
    title: "O203 A sorted partition's live rows kept in its index slot"
    status: done
    optional: true
    needs: ["O185"]
    docs: ["../../../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot"]
    description:
      why: "A count of a sorted table still reads every archived record nothing overlays, since no index slot keeps a chain's live rows, so only an unsorted entry (always one row) is counted from its index (O185)."
      what: "Each sorted chain's index slot keeps the live rows of its base and pieces as the writer that wrote it counted them, so a count of a partition with no fragment and nothing resident over it reads the index alone."
      details: "Filed from O185 (2026-12-02), as decided with the user; its entry is O203 in `docs/src/appendix/optimizations.md`. Planned 2026-12-13, measured in process and on the lab as O185 was (the user's choice). `ChainEntry.rows: Option<u32>` is the live rows of a chain's base and pieces, never its fragments, which a count reads past; a sorted partition counts them, an unsorted one never, so its maps stay the bytes they are. A page holding a counted chain lays every slot out at 32 bytes, its rows at +28, and names format 1 in the header's reserved word; a page with none stays 28-byte slots, so 145 bare entries a page to 127 only where a count is kept. A new boxed `MapIntent::Counted` carries it, since `LoggedChain` is pinned and an older build ends its log at an intent it cannot read; so a cluster counts only once wire 27 is activated (25 and 26 were taken since this was filed), a standalone node always, through the map's existing gate. The reserved word alone protects nothing: a build before never reads it, so the gate is what keeps one away. Every writer carries the count: a whole merge counts its partition, O167's piece merge takes the old count less and plus its touched pieces' rows (none where the old chain had none), a fragment keeps its base's, an archive pass copies it (Part, Records) or counts what it folds, `gather` hands singles back with theirs, a rehome copies it, an install counts what it validates. A count page's sorted chain its entry counts is exempt from the two cut checks that read a chain in pieces past the page's bytes (reads.rs's oversize, `page_fit`), as O184's counted resident partitions are. Built in `d4c68a9f`. The in-process harness's sorted table proved to hold nothing over its partitions after its restart, so its only change was a get of every sensor (`7158c7f4`). Measured (2026-12-13): an archived count of 10,000 sensors in process 0.010 times the commit before's time, and `Keyword` alone on the lab 7.56 times its partitions a second; the record is `shoal-spike-scan/results/o203/README.md`. Found on the way: item 492 (I492). Chains written before the wire keep no count until a whole merge, an install or a folding pass writes them (todos)."
    performance:
      labels: ["The commit before", "O203"]
      metrics:
        - { name: "an archived count of 10,000 sorted sensors in process, seconds", key: "sorted-count-seconds-archived", unit: "s", better: lower, before: [1.977, 1.971, 1.988], after: [0.0195, 0.018, 0.022] }
        - { name: "a get of every archived sensor in process, seconds", key: "sorted-gets-seconds-archived", unit: "s", better: lower, before: [0.8115, 0.807, 0.814], after: [0.818, 0.816, 0.822] }
        - { name: "a get of every archived sensor in process at one codegen unit, seconds", key: "sorted-gets-seconds-archived-cgu1", unit: "s", better: lower, before: [0.808, 0.8, 0.811], after: [0.802, 0.798, 0.807] }
        - { name: "a count of Keyword alone on the lab, partitions a second", key: "keyword-count-partitions-per-second", better: higher, before: [426000.0, 412500.0, 437800.0], after: [3220000.0, 2524000.0, 3708000.0] }
        - { name: "every node's cpu a 1,000 partitions of Keyword alone on the lab, ms", key: "keyword-count-cpu-ms-per-1000", unit: "ms", better: lower, before: [11.77, 11.52, 11.95], after: [1.976, 1.766, 2.368] }
      note: "In process: `what_an_aggregate_costs_beside_a_scan_of_rows` on europa, release, two shards on cpus 8 and 9, the client on 12 to 14, the Optane, its tmdb node stopped; `7158c7f4` against `d4c68a9f`, four rounds a side (A B B A B A A B), each the median of three runs, then again with both sides at one codegen unit. On the lab: M23's harness, side cluster `m23` (europa, titan, hyperion), `BIG_ONLY=1 AB_SIDES=1`, both sides `--scan-path count`, eight side-rounds ABBA twice, every row from its archives after a restart, every host identical to its snapshot after. Each figure `[median, lo, hi]` (2026-12-13)."
    acceptance:
      - unit: { text: "A page holding a counted chain lays every slot out at 32 bytes and names its format in its reserved word, each chain's rows read back; a page with none is the bytes it always was, and a page naming a later format is refused", test: "shoal-core/src/server/tables/storage/fs/index/page.rs::tests::a_page_keeps_its_chains_rows_in_wide_slots", status: met }
      - unit: { text: "A counted chain is logged as its own boxed intent and replays with its rows; LoggedChain stays pinned and an older reader stops at the new intent", test: "shoal-core/src/server/tables/storage/fs/map.rs::tests::an_older_reader_stops_at_a_counted_intent", status: met }
      - unit: { text: "A map counts rows only once its gate allows, standalone always, a cluster at wire 27, an ungated map never", test: "shoal-core/src/server/tables/storage/fs/map.rs::tests::a_map_counts_rows_only_once_its_gate_allows", status: met }
      - unit: { text: "Every writer leaves a chain whose rows are what a read of its base and pieces counts, a whole merge, a piece merge over a counted chain, a fragment (keeping its base's), the archive pass's part, records and folded moves, gather's singles, a rehome and an install", test: "shoal/tests/bounded_records.rs::assert_counts", status: met }
      - unit: { text: "A count page hands out an archived sorted chain its entry counts, single or in pieces past the page's bytes, by its rows with nothing read, drawn or cut; one with a fragment, an uncounted one or one under a resident copy is read as before", test: "shoal-core/src/server/tables/walk/reads.rs::tests::an_archived_sorted_partition_counted_from_its_entry_is_never_read", status: met }
      - integration: { text: "After a restart a count of archived sorted readings, some in pieces, issues no archive read and equals a rows scan's; new rows and deletes over some partitions are still counted right, and once a restart merged them every partition is counted from its slot again", test: "shoal/tests/scan_aggregates.rs::a_count_of_archived_sorted_rows_reads_no_record", status: met }
      - integration: { text: "A cluster keeps no partition's rows below wire 27 and those of every partition it merges whole once 27 is activated, each read back as written; a piece merge over a chain written before the wire carries none", test: "shoal/tests/bounded_records.rs::a_cluster_counts_rows_only_once_its_wire_is_activated", status: met }
      - performance: { text: "In process, an archived count of the sorted table with nothing over its partitions takes at most half the commit before's time, the ranges disjoint (sorted-count-seconds-archived)", metric: "sorted-count-seconds-archived", at-most: 0.9885 }
      - performance: { text: "Every other in-process way stays within the commit before's ranges, the sorted rows scan's map reads rising by no more than the wider slots' share", test: "shoal/tests/scan_aggregates.rs::what_an_aggregate_costs_beside_a_scan_of_rows", status: unmet }
      - performance: { text: "On the lab, Keyword's count reads at least 1.5 times the commit before's partitions a second, disjoint (keyword-count-partitions-per-second), and the cell's read p99 stays within side A's range", metric: "keyword-count-partitions-per-second", at-least: 639000.0 }
  - id: "I492"
    title: "Item 492: a sorted partition whose deletes a start replays stays resident past it"
    status: done
    docs: ["../../../appendix/resolved/replayed-deletes-left-resident.md"]
    description:
      why: "After a restart whose intent log held deletes of an archived sorted partition's rows, the partition stays in memory and is never evicted, even at a memory budget that evicts everything it can."
      what: "A sorted partition whose deletes a start replayed is marked evictable once that start's merge covers it, and leaves memory as any other does."
      details: "Found by O203's `a_count_of_archived_sorted_rows_reads_no_record` (2026-12-13), filed as a possible defect at once since it is about what a node holds. Reproduced on O203's tree, which changes neither a replay nor an eviction: at `resources.memory = 1`, readings deleted from two archived sensors, then a restart, and a scan of every reading found those two resident in 241 tries over 30 s, the other 42 from their archives; with new readings and no deletes none was resident. A third start, its log holding nothing of them, read every sensor from its archives. An unsorted table's deletes leave nothing so. Fixed (2026-12-24): a start replays such a delete as new rows over the archive holding the tombstone alone, and the merge's marking swept it to a copy of no row, charged nothing; a shard holding only such copies never passed its budget, so no pass evicted them. A marking now drops a partition its sweep leaves with no row (`drop_emptied`) unless a read, decode or parked query waits on it. Reproduced first: deletes alone from two archived sensors left them resident past 10 s on `d2902e63`; a first form that also inserted passed there, since an inserted sensor on the same shard kept it past its budget."
    acceptance:
      - integration: { text: "After a restart whose log held deletes of archived sorted partitions' rows, at a budget that evicts everything, a scan of the table reads every partition from its archives within the eviction check's few seconds", test: "shoal/tests/scan_aggregates.rs::a_sorted_partition_whose_deletes_a_start_replayed_is_evicted", status: met }
  - id: "I479"
    title: "Item 479: an aggregate's page over a tablet past its answer bound ends there"
    status: done
    needs: ["F156"]
    docs: ["../../../appendix/resolved/aggregate-pages-read-on-to-their-work.md"]
    description:
      why: "Each walk of an aggregate's page is sized by its 1 MiB answer bound, and a walk whose next partition passes it ends full, which ends the page as `AnswerBytes` with three quarters of its 4 MiB of work left."
      what: "An aggregate's page reads on past a walk full of its answer bound, inside a sorted partition it cut too, and ends at its work, its deadline, the budget or its tablets' end, so an aggregate over large tablets takes the pages its work allows."
      details: "Found by O186's in-process A/B (2026-12-02): once O186's walks met their bytes before their limit, an archived count of 400,000 ticks took 14 pages a run against 4. Read from the source, the same holds on the tree before O186 for any aggregate over a tablet past 1 MiB, a tablet of 365-byte sales ending its page after about 2,870. Decided with the user (2026-12-13): an aggregate's page reads on after a full walk while its work has room, and inside a partition it cut too, the next walk going on from the cut's position (F142's resume). Filed beside it and fixed in the same change, item 493 (I493). Reproduced first: about 2.1 MiB of sales in one tablet, and a sensor of about 2 MiB, each took four pages, two ended `AnswerBytes`. The tests' first versions asked pages of 64 KiB of answer and passed on the unfixed tree: the client sends an aggregate's page with no answer bound (`ScanBuilder::start`), so it is always the default 1 MiB."
    acceptance:
      - integration: { text: "An aggregate over a tablet of small partitions past its 1 MiB answer bound reads on to its work, resident and archived; no page ends `AnswerBytes`, every page reads its tablets to their end, and every row is counted and folded once", test: "shoal/tests/scan_aggregates.rs::an_aggregates_page_reads_on_past_its_answer_bound", status: met }
      - integration: { text: "An aggregate over a sorted partition past its walk's bytes reads on inside it from where its walk cut it, filtered and not, resident and archived; no page ends `AnswerBytes`, every page reads its tablets to their end, and every row is folded once", test: "shoal/tests/scan_aggregates.rs::an_aggregate_reads_on_inside_a_partition_it_cut", status: met }
      - integration: { text: "A page in partitions still ends at a walk full of its answer bound, labelled `AnswerBytes`", test: "shoal/tests/scan_pages.rs::a_page_reads_its_shards_tablets_in_order_until_a_bound", status: met }
      - performance: { text: "In process, an archived count of 400,000 ticks in four tablets takes the pages its work allows, about 4 a run rather than 14 (count-pages-archived)", metric: "count-pages-archived", at-most: 4 }
    performance:
      labels: ["Full walk ends the page", "Reads on to its work"]
      note: "In process on europa (`what_a_count_of_small_partitions_costs`, release, 2026-12-13): 400,000 ticks in four tablets on the Optane XFS, the node's shards on cpus 8 and 9, the client under `taskset -c 12-14`, one process a side, each way the median of three runs; the commit before (`54e87946` with the tests) then the fix. In process a page is a loopback round trip, so ten fewer pages moved no time; the sum took 0.454 s against 0.451, and every resident way 4 pages either side."
      metrics:
        - name: an archived count of 400,000 ticks, pages a run
          key: count-pages-archived
          unit: pages
          better: lower
          before: 14
          after: 4
        - name: an archived sum of 400,000 ticks, pages a run
          key: sum-pages-archived
          unit: pages
          better: lower
          before: 14
          after: 4
        - name: an archived count of 400,000 ticks, seconds
          key: tick-count-seconds-archived
          unit: s
          better: lower
          before: 0.121
          after: 0.122
        - name: an archived count of 400,000 ticks, walks a run
          key: count-walks-archived
          unit: walks
          better: lower
          before: 16
          after: 18
  - id: "I493"
    title: "Item 493: a filtered page cut inside a partition is labelled as if its deadline had passed"
    status: done
    needs: ["O188"]
    docs: ["../../../appendix/resolved/aggregate-pages-read-on-to-their-work.md"]
    description:
      why: "A page in rows held to its spec on the loop that cuts a sorted partition ends there by F142's rule, but the full walk's arm leaves it unmarked full, so its page ends labelled `Deadline`."
      what: "A page held to its spec on the loop that cuts a partition ends there labelled by the bound that sized its walk, `AnswerBytes` or `Work`."
      details: "Found while planning I479 (2026-12-13), reading `PageTask::walk_span`'s full arm: since O188 a held page reads on past a walk full of its bytes unless its work sized the walk, and a cut walk cannot be read on (`can_read_on_held` is false inside a partition), so `read_tablet` returns the tablet left and the page's loop, finding no bound met and the page not full, names it `Deadline`. Filed and fixed in I479's change, as decided with the user. Reproduced first: a filtered scan of a document of 500 lines in pages of 64 KiB ended all six of its cut pages `Deadline`."
    acceptance:
      - integration: { text: "A filtered scan of rows over a sorted partition past its page's answer bound hands out every kept row once and ends no page `Deadline`", test: "shoal/tests/scan_rows.rs::a_filtered_page_cut_inside_a_partition_ends_by_its_bound", status: met }
  - id: "I480"
    title: "Item 480: shoalctl's view past 65,535 lines scrolls back and never reaches its end"
    status: done
    docs: ["../../../appendix/resolved/long-views-scroll-to-their-end.md"]
    description:
      why: "shoalctl counts a tab's lines as a u16, which wraps past 65,535 lines, about 32,766 scan rows, so a view scrolled down jumps back and asks a scan's next page from there, and ratatui's u16 scroll can never draw a line past 65,535."
      what: "A tab's view scrolls through any number of lines to its last, drawing only the lines it shows, and asks a scan's next page only at its end."
      details: "Found reading shoalctl's scan view for O177 (2026-12-03), and fixed in the same node, as decided with the user. Reproduced first: at the end of 60,000 lines, a page that took the view to 70,000 sent it back to line 4,444. A tab's offset is now a usize and its pane hands ratatui only the lines it shows."
    acceptance:
      - unit: { text: "A view of 70,000 lines scrolled down never moves back, draws its last line at its end, and asks a running scan's next page only there", test: "shoalctl/tests/scan_view.rs::a_view_past_65535_lines_scrolls_to_its_end", status: met }
  - id: "O204"
    title: "O204 An aggregate's walk sized by its work, not its answer"
    status: done
    optional: true
    needs: ["F156"]
    helps: ["I479"]
    docs: ["../../../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer"]
    description:
      why: "An aggregate's page answers no body, yet each of its walks is sized by `read_chunk`, the fewer of its 1 MiB answer bound and its work left, so since item 479's fix its page reads a tablet in about four walks where its work would allow one, each a round trip of its shard's loop and a draw."
      what: "A page that counts its rows alone sizes each walk by its work left, its draw still `read_chunk` and what it holds past it drawn as held, so a count reads a tablet in fewer walks; a sum's or a filtered count's walk keeps its answer bound."
      details: "Found by O186's plan (2026-12-02), and filed apart from it as decided with the user. O186's A/B then showed what the bound costs past a walk: once its walks met their bytes before their limit, an archived count took 14 pages a run against 4, each ended full at its answer bound (I479). Since I479 (2026-12-13) a walk full of that bound is read on from, past the partition that did not fit or inside the one it cut, so the page ends at its work: the archived count takes 4 pages a run again, in 18 walks. What is left is walks. The tradeoff: a walk's draw is sized by the same `read_chunk`, so a walk sized by its work would draw up to 4 MiB of a shard's default 8 MiB scan budget, two aggregate pages in flight holding all of it. The draw would need sizing apart from the walk's byte bound, or a page of small partitions would shed other scans. Decided with the user (2026-12-14), from reading the source: the scan budget is one per node, `max(8 MiB × shards, Conf::scan_floor)`, about 64 MiB at the defaults (F135's floor), and a page in rows asking its largest answer already draws 4 MiB a walk. Only a page that counts its rows alone, no filter and no term, has its walks sized by its work, since it holds almost nothing of what it walks (O184, O185, O203); its draw stays `read_chunk`, and what it holds past it is drawn as it is held. A sum or a filtered count keeps walks of its answer bound. Built as `ScanAsk::walk_bytes` (5a0f2775), reproduced first: `a_counts_walk_is_sized_by_its_work` took 3 walks to count about 2.1 MiB of sales on the tree before. Measured in process only, in three sets each decided with the user (`shoal-spike-scan/results/o204/README.md`): two ways O204 does not touch moved disjointly at the workspace's codegen units and overlapped at one, the build's layout; the archived tick count's slowest run of three came out 1.107 times the commit before's, waiting on no device and spending no more shard cpu, filed as O231."
    acceptance:
      - unit: { text: "A page that counts its rows alone sizes each walk by its work left and draws `read_chunk`, at most its answer bound; any other page's walk and draw are both `read_chunk`", test: "shoal-core/src/server/shard/scan.rs::tests::a_counts_walk_is_sized_by_its_work_and_draws_its_answer", status: met }
      - integration: { text: "A count over about 2.1 MiB of sales in one tablet reads it in one walk, resident and archived, every sale counted once and every page ending at its tablets' end; a sum over the same sales still takes a walk for each mebibyte, every sale folded once", test: "shoal/tests/scan_aggregates.rs::a_counts_walk_is_sized_by_its_work", status: met }
      - integration: { text: "Every aggregate test stays green, a count's pages read on past a full walk, inside a cut partition and past `WALK_MAX_LIMIT` as before", test: "shoal/tests/scan_aggregates.rs", status: met }
      - performance: { text: "In process, an archived count of 400,000 ticks in four tablets takes at most 10 walks a run, against 18 (count-walks-archived)", metric: "count-walks-archived", at-most: 10 }
      - performance: { text: "Its time is no worse than the commit before's, its median within side A's range, 0.121 to 0.123 s (tick-count-seconds-archived); its slowest run's tail is O231's", metric: "tick-count-seconds-archived", at-most: 0.123 }
      - performance: { text: "A resident count of sales packed four tablets deep takes captures no longer, each, than a resident count of ticks' 10,000-key captures in the same runs, 1,223 µs (sales-count-capture-us-resident)", metric: "sales-count-capture-us-resident", at-most: 1223 }
    performance:
      labels: ["A walk of its answer bound", "A count's walk of its work"]
      note: "In process on europa (`what_a_count_of_small_partitions_costs`, release, 2026-12-14): 400,000 ticks and 44,000 sales packed into four tablets on the Optane XFS, two shards on cpus 8 and 9, the client under `taskset -c 12-14`, the tmdb node stopped, the `powersave` governor; each way the median of three runs. Side A the commit before with the harness (`4337eb6e`), side B O204 (`5a0f2775`), four rounds a side A B B A B A A B; the figures are that set's, but for the slowest run and the pace waits, from six rounds a side with the waits harness (`babef75b` against `5fad1501`). At one codegen unit the archived tick count's median was 0.135 s [0.120, 0.158] against 0.1215 [0.120, 0.122], overlapping, and the archived sales count 0.683 times, disjoint. A resident tick count's 10,000-key captures took 1,223 µs each in the same runs."
      metrics:
        - name: "an archived count of 400,000 ticks, walks a run"
          key: count-walks-archived
          unit: "walks"
          better: lower
          before: 18
          after: 10
        - name: "an archived count of 400,000 ticks, seconds"
          key: tick-count-seconds-archived
          unit: "s"
          better: lower
          before: [0.1215, 0.121, 0.123]
          after: [0.121, 0.119, 0.132]
        - name: "an archived count of 400,000 ticks, slowest run of three, seconds"
          key: tick-count-slowest-seconds-archived
          unit: "s"
          better: lower
          before: [0.1305, 0.129, 0.132]
          after: [0.1445, 0.142, 0.157]
        - name: "an archived count of 44,000 packed sales, walks a run"
          key: sales-count-walks-archived
          unit: "walks"
          better: lower
          before: 18
          after: 6
        - name: "an archived count of 44,000 packed sales, seconds"
          key: sales-count-seconds-archived
          unit: "s"
          better: lower
          before: [0.020, 0.020, 0.021]
          after: [0.014, 0.014, 0.014]
        - name: "a resident count of 44,000 packed sales, walks a run"
          key: sales-count-walks-resident
          unit: "walks"
          better: lower
          before: 20
          after: 11
        - name: "a resident count of 44,000 packed sales, capture cpu µs each"
          key: sales-count-capture-us-resident
          unit: "µs"
          better: lower
          before: [196.9, 194.3, 212.7]
          after: [358.2, 347.2, 362.3]
        - name: "an archived count's pages' waits for their device's pace, ms a run"
          key: count-take-wait-ms-archived
          unit: "ms"
          better: lower
          before: [69.4, 66.8, 70.1]
          after: [13.8, 5.4, 15.6]
  - id: "O205"
    title: "O205 A capture step encodes its small tablets' planned partitions"
    status: done
    optional: true
    needs: ["O174"]
    docs: ["../../../appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions"]
    description:
      why: "With O174 a sparse resident table's tablets share their capture steps, but each still takes an encode step of the loop's second inbox for its few planned partitions, one every 10 ms beside a busy foreground."
      what: "A capture step encodes a small tablet's planned partitions within an encode step's bounds, so a sparse resident table's tablets take a step several at a time as an archived one's do."
      details: "Filed from O174's plan (2026-12-02), as decided with the user: O174 takes captures only, and this half is decided on its measured split. The answers wait in the page's `encoded` as F137's do. Decided with the user (2026-12-14): only a scan page's tablets; an ahead tablet's encodes drawn at the capture step itself, one try_draw of an encode step's 64 KiB split among the tablets it encodes, and none encoded when the budget has no room then; measured in process on europa as O174 was, its tmdb node stopped, and applied only if (1) a resident sparse scan beside a busy loop is faster, disjoint, (2) no idle scan is slower beyond its ranges, and (3) no more steps or polls past 100 µs and the foreground's get p99 over the 6 s window holding the busy scan no worse beyond its ranges. **Applied** (2026-12-14): clause 2 failed by its letter in the first set, the archived idle scan, on a path O205 returns from at its first check, 1.036 times, disjoint; as decided with the user both sides were built again at one codegen unit, where it overlapped (1.010) and every other clause held again. The record is `shoal-spike-scan/results/o205/README.md`."
    performance:
      labels: ["The commit before", "O205"]
      metrics:
        - { name: "a resident scan of one row in each of 256 tablets beside a busy loop, seconds", key: "sparse-scan-seconds-resident-busy", unit: "s", better: lower, before: [2.7142, 2.714, 2.7143], after: [0.1507, 0.1506, 0.1507] }
        - { name: "a resident scan of the same on an idle loop, seconds", key: "sparse-scan-seconds-resident-idle", unit: "s", better: lower, before: [0.00243, 0.00239, 0.00247], after: [0.00169, 0.00165, 0.00172] }
        - { name: "an archived scan of the same on an idle loop, seconds", key: "sparse-scan-seconds-archived-idle", unit: "s", better: lower, before: [0.00237, 0.00235, 0.00239], after: [0.00245, 0.00244, 0.00248] }
        - { name: "an archived scan of the same on an idle loop at one codegen unit, seconds", key: "sparse-scan-seconds-archived-idle-one-unit", unit: "s", better: lower, before: [0.00238, 0.00235, 0.00241], after: [0.0024, 0.00235, 0.00243] }
        - { name: "an archived scan of the same beside a busy loop, seconds", key: "sparse-scan-seconds-archived-busy", unit: "s", better: lower, before: [0.1505, 0.1505, 0.1505], after: [0.1505, 0.1505, 0.1505] }
        - { name: "a resident sparse scan's encode steps, of 256 tablets", key: "sparse-scan-encode-steps-resident", better: lower, before: 256, after: 0 }
        - { name: "the foreground's get p99 over a 6 s window holding the resident busy scan, µs", key: "sparse-scan-foreground-p99-window-resident-busy", unit: "µs", better: lower, before: [62.1, 62.0, 62.6], after: [61.1, 60.7, 61.2] }
        - { name: "the foreground's get p99 while the resident busy scan ran, µs", key: "sparse-scan-foreground-p99-resident-busy", unit: "µs", better: lower, before: [63.5, 63.4, 64.0], after: [67.1, 65.5, 71.0] }
        - { name: "the resident busy scan's own cpu on its shard, ms", key: "sparse-scan-cpu-ms-resident-busy", unit: "ms", better: lower, before: [2.26, 2.16, 2.33], after: [1.0, 0.95, 1.01] }
        - { name: "a resident busy scan's capture step's own cpu, µs", key: "sparse-scan-capture-step-cpu-us-resident-busy", unit: "µs", better: lower, before: [13.2, 9.9, 14.0], after: [18.2, 16.1, 18.6] }
      note: "`what_a_sparse_scan_costs` (shoal/tests/scan_pages.rs, ignored): an unsorted table of one row in each of 256 tablets, scanned whole in partitions, resident then archived, on an idle loop and beside a busy one (`faults::force_idle_steps` beside four gets in flight). In process on europa, release, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. e6589754 (code a2d4aa46) against 4c19c07c, four rounds a side A B B A B A A B, a round's figure its median of three runs; each figure [median, lo, hi] over the rounds, at the workspace's codegen units but the one-unit key, from a second set of the same sides built at CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1, where the resident busy scan took 0.1506 s against 2.7140 and the window p99 59.9 µs against 61.0. No step or poll past 100 µs on either side in either set."
    acceptance:
      - unit: { text: "In a capture step's encodes every key, its first among them, is taken whole into the step's room or left, never cut into a piece, and each call says what it held and counted, so the room carries from one tablet to the next", test: "shoal-core/src/server/tables/walk.rs::batch_tests::a_capture_steps_encodes_take_each_partition_whole_or_leave_it", status: met }
      - unit: { text: "A warmed run of AHEAD_TABLETS + 1 tablets' encoded answers takes every deque from room its thread keeps", test: "shoal-core/src/server/tables/walk.rs::capture_tests::a_warmed_run_of_encoded_tablets_takes_kept_deques", status: met }
      - integration: { text: "A resident scan of 200 one-row tablets, in partitions and in rows with a spec (unsorted) and in partitions (sorted), hands out every row once in key order, with at most a quarter as many capture steps and a quarter as many encode steps as tablets, its partitions counted as encoded by its capture steps", test: "shoal/tests/scan_pages.rs::small_resident_tablets_are_encoded_in_their_capture_step", status: met }
      - integration: { text: "Every draw a capture step makes for its encodes is given back once its page is answered or lets its tablets go; a page that ends a few tablets in and a whole scan each leave the scan budget at zero", test: "shoal/tests/scan_pages.rs::a_capture_steps_encodes_give_their_draws_back", status: met }
      - performance: { text: "In process, a resident scan of the sparse table beside a busy loop is faster than the commit before, the ranges disjoint: at most side A's least (sparse-scan-seconds-resident-busy)", metric: "sparse-scan-seconds-resident-busy", at-most: 2.714 }
      - performance: { text: "No scan on an idle loop is slower than the commit before beyond its range: at most side A's greatest. The resident idle scan ran 0.697 times (sparse-scan-seconds-resident-idle); the archived one, on a path O205 returns from at its first check, 1.036 times at the workspace's codegen units, disjoint, so failing as written (sparse-scan-seconds-archived-idle), and 1.010 times at one codegen unit, overlapping, where it was judged as decided with the user (sparse-scan-seconds-archived-idle-one-unit)", metric: "sparse-scan-seconds-archived-idle-one-unit", at-most: 0.00241 }
      - performance: { text: "No more capture steps or polls past 100 µs than the commit before (none on either side), and the foreground's get p99 over the 6 s window holding the busy scan no worse than the commit before beyond its ranges: at most side A's greatest (sparse-scan-foreground-p99-window-resident-busy)", metric: "sparse-scan-foreground-p99-window-resident-busy", at-most: 62.6 }
  - id: "O206"
    title: "O206 A scan in partitions costs its shard more than in rows"
    status: done
    optional: true
    needs: ["O175"]
    docs: ["../../../appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part"]
    description:
      why: "After O175 a resident scan in partitions still costs its shard 1.12 times a kibibyte row's cpu in rows and 1.08 a 64 B row's, the excess all outside the parts the scan class counts: its writer, its sends and its drops."
      what: "A body in partitions lays each root of at most 2 KiB into its own 64 KiB buffers behind its head, a part a buffer as a rows body is, so its writer and the kernel step over few parts and a resident copy goes back to its thread's room; a scan in partitions then costs its shard within 1% of one in rows but a resident kibibyte row's largest page (O232)."
      details: "Found by O175's in-process A/B (2026-12-03), its figures in `shoal-spike-scan/results/o175/README.md`. Decided with the user (2026-12-14): profiled first, in process on europa as O175 was, under both allocators, and the placement brought to the user before any candidate was chosen; every A/B round on mimalloc and the system's malloc in turn, judged on mimalloc; applied if a resident scan in partitions at the largest page costs its shard less a row, disjoint, at 64 B and a kibibyte, and no way is slower beyond its ranges; any gap left to rows filed as its own O node. **Placed** (2026-12-14): against rows the writer cost 74 to 107 ns a row more (the kernel copying ~3,000 iovecs a frame one by one, the window stepping two parts a partition), the range's building 33 to 36, and a resident kibibyte row's encode steps 38 in allocations and 25 in cold copies, since each copy left its thread's room (O202). The user chose small roots laid into the body's own buffers. **Applied** (2026-12-14, `41533423`): clause 1 held (0.926 and 0.972, disjoint) and every scan in partitions spent 2.3 to 8.6% less on either allocator; clause 2 failed by its letter on one figure on mimalloc, the archived 64 B scan in rows, a path the change does not touch, 1.010 disjoint by 0.1 ns, every part overlapping and 1.002 on the system's malloc, and the user decided to apply it as built. What a resident kibibyte scan in partitions at the largest page still costs is O232. The record is `shoal-spike-scan/results/o206/README.md`."
    performance:
      labels: ["The commit before (0d56a4e3)", "O206 (41533423)"]
      metrics:
        - { name: "a resident scan in partitions of 64 B one-row partitions at the largest page, the shard's cpu, ns a row, mimalloc", key: "body-partitions-cpu-small-resident-max-mimalloc", unit: "ns", better: lower, before: [919.5, 917.7, 921.7], after: [851.3, 848.8, 852.6] }
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, ns a row, mimalloc", key: "body-partitions-cpu-kib-resident-max-mimalloc", unit: "ns", better: lower, before: [1251.5, 1241.0, 1262.7], after: [1216.5, 1171.5, 1239.2] }
        - { name: "the same of 64 B at a page's default bounds, ns a row, mimalloc", key: "body-partitions-cpu-small-resident-default-mimalloc", unit: "ns", better: lower, before: [976.8, 975.2, 978.1], after: [918.5, 913.0, 920.6] }
        - { name: "the same of a kibibyte at a page's default bounds, ns a row, mimalloc", key: "body-partitions-cpu-kib-resident-default-mimalloc", unit: "ns", better: lower, before: [1262.1, 1260.8, 1267.2], after: [1181.1, 1170.7, 1188.6] }
        - { name: "an archived scan in partitions of 64 B one-row partitions at the largest page, ns a row, mimalloc", key: "body-partitions-cpu-small-archived-max-mimalloc", unit: "ns", better: lower, before: [1163.5, 1159.0, 1173.4], after: [1093.3, 1083.9, 1097.1] }
        - { name: "an archived scan in partitions of kibibyte one-row partitions at the largest page, ns a row, mimalloc", key: "body-partitions-cpu-kib-archived-max-mimalloc", unit: "ns", better: lower, before: [2101.7, 2087.1, 2134.6], after: [2031.1, 2016.8, 2062.3] }
        - { name: "the control that failed clause 2 by its letter, an archived scan in rows of 64 B rows at the largest page, ns a row, mimalloc", key: "body-rows-cpu-small-archived-max-mimalloc", unit: "ns", better: lower, before: [1085.6, 1079.5, 1089.4], after: [1096.6, 1089.5, 1100.6] }
        - { name: "a resident scan in partitions of 64 B one-row partitions at the largest page, ns a row, the system's malloc", key: "body-partitions-cpu-small-resident-max", unit: "ns", better: lower, before: [932.0, 926.3, 938.5], after: [851.6, 846.5, 854.3] }
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, ns a row, the system's malloc", key: "body-partitions-cpu-kib-resident-max", unit: "ns", better: lower, before: [1248.8, 1246.0, 1255.8], after: [1170.0, 1159.4, 1200.0] }
        - { name: "a resident kibibyte scan in partitions at the largest page against the same in rows, medians, mimalloc", key: "body-partitions-over-rows-kib-resident-max-mimalloc", better: lower, before: 1.068, after: 1.034 }
        - { name: "a resident 64 B scan in partitions at the largest page against the same in rows, medians, mimalloc", key: "body-partitions-over-rows-small-resident-max-mimalloc", better: lower, before: 1.077, after: 1.008 }
      note: "`what_a_body_in_partitions_costs` (shoal/tests/scan_cpu.rs, ignored): 200,000 unsorted items one a partition, of a kibibyte and of 64 bytes, each scanned whole through the client in rows at the largest page (10,000 rows, 4 MiB) and in partitions at the default and the largest, resident then archived. The shard's cpu is its thread's, its connection's writer's included. In process on europa, release at one codegen unit, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. 0d56a4e3 against 41533423, four rounds a side A B B A B A A B, each round on mimalloc and the system's malloc in turn, a round's figure its median of three runs by the shard's cpu; each figure [median, lo, hi] over the rounds (2026-12-14). The keys without -mimalloc are O175's, on the system's malloc, though O175 built at the workspace's codegen units."
    acceptance:
      - performance: { text: "The excess is placed: a profile of the shard's cycles, user and kernel, under mimalloc and the system's malloc, splits what a resident scan in partitions at the largest page spends outside its counted parts against the same scan in rows, ns a row by group (the writer, the sends and the kernel's copy and loopback, the drops, the allocations), at 64 B and at a kibibyte", test: "shoal/tests/scan_cpu.rs::what_a_body_in_partitions_costs", status: "met" }
      - unit: { text: "A body's roots of at most LAID_ROOT_MOST are laid into its own buffers, a part a 64 KiB buffer however many partitions it holds, every encode step's copy laid given back to its thread's room, and a root past the bound a part of its own where it lay; on the tree before, 1,000 small partitions were 2,001 parts and no copy was kept", test: "shoal-core/src/server/tables/walk/body.rs::tests::a_bodys_small_roots_are_laid_and_their_copies_kept", status: "met" }
      - performance: { text: "In process, on mimalloc, the shard's cpu a row of a resident scan in partitions of 64 B one-row partitions at the largest page is lower than the commit before, the ranges disjoint: at most side A's least (body-partitions-cpu-small-resident-max-mimalloc)", metric: "body-partitions-cpu-small-resident-max-mimalloc", at-most: 917.7 }
      - performance: { text: "The same of kibibyte one-row partitions: at most side A's least (body-partitions-cpu-kib-resident-max-mimalloc)", metric: "body-partitions-cpu-kib-resident-max-mimalloc", at-most: 1241.0 }
      - performance: { text: "No way of the harness, rows or partitions, resident or archived, is slower than the commit before beyond its ranges, by its shard's cpu a row or its wall time, on either allocator. Failed by its letter on one figure on mimalloc, the archived 64 B scan in rows (a path the change does not touch, 1.010, disjoint by 0.1 ns, every part overlapping, 1.002 on the system's malloc); held on the system's malloc; applied as decided with the user", test: "shoal/tests/scan_cpu.rs::what_a_body_in_partitions_costs", status: "unmet" }
      - feature: { text: "Whatever gap remains between a scan in partitions and the same scan in rows is placed and filed as an O node of its own", status: "met" }
  - id: "O207"
    title: "O207 A filter of many values searched in a line for every row"
    optional: true
    needs: ["O176"]
    docs: ["../../../appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row"]
    description:
      why: "A table's filter matches each row against each field's values by a linear search (`iter().any`, `shoal-derive/src/tables.rs`), so a scan whose filter names thousands of values compares every row it reads against every one."
      what: "A filter's long fields are looked up in a set built once, a page for a scan and a shard for a get, rather than searched, so a long filter costs a row about what a short one does."
      details: "Found by reading while building O176's harness (2026-12-03). Decided with the user (2026-12-14): scans, gets and conditions are in scope, a condition (and an unsorted exists, and a get of one row) judging one row through the line search, since a lookup built for one row never pays; the A/B in process on mimalloc alone, as O176's was (`what_a_spec_costs`, `shoal/tests/scan_cpu.rs`), with ways of titles alone (3, 30, 300, 3,000), of 10,000 kinds and of a get of 10,000 items by 3 and 3,000 titles, by a rule written before either side ran (`shoal-spike-scan/results/o207/predictions.md`). **Applied** (2026-12-14): the derive's `{Row}FilterSet` holds a `Lookup` (`shoal-proto/src/shared/filters.rs`) for each `String` or integer filter field past its measured cut-over (4 strings, 2 integers); 3,000 titles alone cost a scan's page 0.152 times, disjoint, and no way was slower. Found on the way: O233 (a parked get copies its filter for each partition it reads) and O234 (in place a title's lookup costs a resident row 29 to 42 ns, not the 10 measured in isolation). The record is `shoal-spike-scan/results/o207/README.md`."
    status: done
    performance:
      labels: ["The commit before", "O207"]
      metrics:
        - { name: "a resident scan of 200,000 64 B items by 3,000 titles alone, the shard's cpu, ms a page", key: "spec-titles-3000-cpu-page", unit: "ms", better: lower, before: [102.683, 100.783, 105.031], after: [15.612, 15.57, 15.662] }
        - { name: "the same by 300 titles alone, ms a page", key: "spec-titles-300-cpu-page", unit: "ms", better: lower, before: [23.034, 22.753, 23.364], after: [15.293, 15.237, 15.357] }
        - { name: "the same by 30 titles alone, ms a page", key: "spec-titles-30-cpu-page", unit: "ms", better: lower, before: [15.73, 15.687, 16.149], after: [15.529, 15.501, 15.951] }
        - { name: "the same by 3 titles alone, searched in a line on both sides, ms a page", key: "spec-titles-3-cpu-page", unit: "ms", better: lower, before: [14.793, 14.752, 14.827], after: [14.559, 14.507, 14.603] }
        - { name: "the same by 10,000 kinds, ms a page", key: "spec-kinds-10000-cpu-page", unit: "ms", better: lower, before: [67.897, 67.804, 67.998], after: [14.838, 14.737, 14.969] }
        - { name: "the same by one kind and 3,000 titles (O176's way), one codegen unit and mimalloc, ms a page", key: "spec-filter-cpu-page-cgu1-mimalloc", unit: "ms", better: lower, before: [15.633, 15.581, 15.644], after: [14.797, 14.742, 14.906] }
        - { name: "a get of 10,000 items by 3,000 titles alone, the shard's cpu, ms a get", key: "get-titles-3000-cpu", unit: "ms", better: lower, before: [10.556, 10.526, 10.578], after: [4.074, 4.032, 4.106] }
        - { name: "a get of 10,000 items by 3 titles alone, ms a get", key: "get-titles-3-cpu", unit: "ms", better: lower, before: [3.919, 3.909, 3.932], after: [3.737, 3.727, 3.859] }
        - { name: "3,000 titles alone against 3 titles alone, the shard's cpu a page, medians", key: "spec-titles-3000-over-3", better: lower, before: 6.941, after: 1.072 }
        - { name: "10,000 kinds against one kind, the shard's cpu a page, medians", key: "spec-kinds-10000-over-one-kind", better: lower, before: 4.518, after: 1.006 }
      note: "`what_a_spec_costs` (shoal/tests/scan_cpu.rs, ignored): 200,000 64 B items, one a partition, over every tablet of one shard, resident, scanned whole through the client in rows at a page's default bounds (a filtered scan is 8 pages), by O176's ways and O207's: titles alone at 3, 30, 300 and 3,000, each keeping the same three rows, 10,000 kinds keeping the one kind's rows, and twenty gets of the first 10,000 items by 3 and by 3,000 titles. In process on europa, release, one codegen unit, mimalloc, the shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped; eae75aec against bf6f1e9b, four rounds a side A B B A B A A B, each the median of three runs, 2026-12-14. Figures are [median, least, greatest] over the rounds. About 1.5 to 2% of every way is the build (no filter 0.983)."
    acceptance:
      - unit: { text: "A filter field's lookup holds exactly what a line search of its values holds: strings and integers, owned and archived rows, duplicate values, an empty list and values that collide", test: "shoal-proto/src/shared/filters.rs::tests::a_lookup_holds_what_a_line_search_holds", status: "met" }
      - unit: { text: "The derive holds a filter field's values for lookup only past its type's measured cut-over, and never a type it does not know by name (a bool, an alias of a String)", test: "shoal/tests/filter_lookups.rs::a_filter_is_looked_up_only_past_its_cut_over", status: "met" }
      - integration: { text: "A scan in rows and an aggregate under a filter of 3,000 titles keep exactly the rows the titles name, resident and archived", test: "shoal/tests/filter_lookups.rs::a_scan_of_thousands_of_titles_keeps_what_they_name", status: "met" }
      - integration: { text: "A sorted and an unsorted get, and a sorted exists, under a filter of 3,000 values keep exactly what the values name, resident and archived", test: "shoal/tests/filter_lookups.rs::a_get_of_thousands_of_values_keeps_what_they_name", status: "met" }
      - integration: { text: "A conditional write whose condition names 3,000 values judges its one row as one naming a few does, by the line search", test: "shoal/tests/conditional_writes.rs::a_condition_of_thousands_of_values_judges_its_row", status: "met" }
      - performance: { text: "In process, a resident scan in rows of 200,000 64 B items filtered by 3,000 titles alone costs its shard less cpu a page than the commit before, the ranges disjoint: at most side A's least (spec-titles-3000-cpu-page)", metric: "spec-titles-3000-cpu-page", at-most: 100.783 }
      - performance: { text: "On side B, the 3,000-titles-alone way costs its shard at most 1.1 times what the 3-titles-alone way does a page, medians (1.072), and the 10,000-kinds way at most 1.1 times the one-kind way (1.006)", metric: "spec-titles-3000-over-3", at-most: 1.1 }
      - performance: { text: "No way of the harness, scan or get, is slower than the commit before beyond its ranges, by its shard's cpu or its wall time", test: "shoal/tests/scan_cpu.rs::what_a_spec_costs", status: "met" }
      - performance: { text: "The cut-over is measured: what_a_lookup_costs prints a line search's and a lookup's ns a row by the values a filter names, for strings and integers, and each type's LISTED_MOST is set from it (in isolation; in place a title's lookup costs a resident row more, O234)", test: "shoal-proto/src/shared/filters.rs::tests::what_a_lookup_costs", status: "met" }
  - id: "O208"
    title: "O208 A device's scan byte ceiling is one figure whatever the device"
    optional: true
    docs: ["../../../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device"]
    description:
      why: "`scans.ceiling` is 100 MiB a second for every device unless named, so europa's Optane is held at it whenever it reads a scan, its device busy 60 of its 75 ms share, while the 970 EVOs never reach it."
      what: "A device's scan byte ceiling follows what the kernel says of its disk unless one is named for every device, 256 MiB a solid state one and 100 MiB a rotational one, so a fast device's scans are held by their share of its time rather than one figure for every device."
      details: "Found by O187 (2026-12-03), read from O182's captures: europa paced at 99.9 MiB a second within a 2 s sample of Big alone, 84,000 to 87,000 partitions a second, its takes waiting on the ceiling 361 to 382 times a second. Decided with the user (2026-12-14): the ceiling by the kernel's rotational fact (`DeviceSpec::recovery_rate`'s way), a named `scans.ceiling` still holding for every device; a ceiling learned from the cost a byte rejected, since a cost learned wrongly low would lift the share and its bound together. Measured first on the lab, one build, 100 MiB against 256 MiB a side, A B B A A B B A, by a rule written before the rounds (`shoal-spike-scan/results/o208/predictions.md`). **Applied** (2026-12-14), every clause of the rule holding: Big alone 1.130 times the partitions a second over its arm and the whole scan beside the cell 0.920 times as long, both disjoint, the cell's p99s beside it overlapping. Europa read at its share, 117 MiB a second, its Optane busy 74 ms a second against 63, its cost a byte unmoved. `scans.ceiling` is optional (`conf::scan_ceiling`, `SSD_SCAN_CEILING`, `HDD_SCAN_CEILING`), and `Paces::made` gives each device's pace its disk's ceiling. The record is `shoal-spike-scan/results/o208/README.md`."
    status: done
    performance:
      labels: ["100 MiB a device", "256 MiB a solid state device"]
      metrics:
        - { name: "Big alone, partitions a second over its arm", key: "big-alone-partitions-s", better: higher, before: [118644.27, 118462.5, 119050.0], after: [134062.5, 133456.25, 134543.75] }
        - { name: "the whole scan of Big beside the cell, s", key: "whole-scan-beside-s", unit: "s", better: lower, before: [28.05, 27.8, 28.3], after: [25.8, 25.6, 25.9] }
        - { name: "europa's paced MiB a second while it reads Big alone", key: "europa-paced-mib-s", better: higher, before: [99.18, 98.93, 133.6], after: [117.07, 116.26, 117.51] }
        - { name: "europa's scans' busy ms a second over Big alone's arm, against a share of 75", key: "europa-busy-ms-s", unit: "ms", better: higher, before: [63.17, 62.78, 63.28], after: [74.14, 73.76, 74.27] }
        - { name: "europa's busy ms a MiB, Big alone", key: "europa-busy-ms-mib", unit: "ms", better: lower, before: [0.638, 0.6372, 0.6386], after: [0.6328, 0.631, 0.6366] }
        - { name: "europa's share of Big alone's pages", key: "europa-share-big-alone", better: higher, before: [0.7081, 0.7075, 0.7102], after: [0.7455, 0.744, 0.7467] }
        - { name: "the cell's read p99 beside the scan, ms", key: "cell-read-p99-beside-ms", unit: "ms", better: lower, before: [1.6025, 1.57, 1.796], after: [1.655, 1.592, 1.72] }
        - { name: "the cell's insert p99 beside the scan, ms", key: "cell-insert-p99-beside-ms", unit: "ms", better: lower, before: [17.511, 17.247, 17.823], after: [17.623, 17.519, 17.823] }
        - { name: "the Zen1 members' partitions a second, Big alone", key: "zen1-partitions-s", better: higher, before: [34972.97, 34851.32, 35045.19], after: [34851.91, 34804.98, 34938.49] }
        - { name: "node cpu ms a 1,000 partitions over Big alone's arm", key: "node-cpu-ms-k-partitions", unit: "ms", better: lower, before: [16.198, 16.15, 16.338], after: [14.683, 14.539, 14.784] }
      note: "M23's Big rounds on the lab's cluster (`m23-lab.sh`, `BIG_ONLY=1 AB_SIDES=1`), one build (69e70d88, znver1, one codegen unit) for both sides, every member's `scans.ceiling` at 100 MiB (A) or 256 MiB (B) through `AB_A_SCANS` and `AB_B_SCANS`, A B B A A B B A, a fresh cluster a round, the hosts under `performance`, 2026-12-14. Figures are [median, least, greatest] over four rounds a side, from `ab-report.py big` and `pace`. Side A's 133.6 MiB a second is round 8's, one dry 2 s sample undercounting the seconds it read; its busy time is side A's. The node cpu a partition fell since each node's cpu over the arm is mostly a fixed cost a second."
    acceptance:
      - performance: { text: "On the lab's cluster, Big alone reads more partitions a second over its arm at a 256 MiB ceiling than at 100 MiB, the ranges disjoint: at least side A's greatest (big-alone-partitions-s)", metric: "big-alone-partitions-s", at-least: 119050 }
      - performance: { text: "Europa's paced MiB a second while it reads Big alone passes 100 at 256 MiB, held by its share rather than its ceiling (europa-paced-mib-s; its busy time 74 ms a second of a share of 75, europa-busy-ms-s)", metric: "europa-paced-mib-s", at-least: 100 }
      - performance: { text: "The cell's read and insert p99 beside the scan are not higher at 256 MiB than at 100 MiB by disjoint ranges (cell-read-p99-beside-ms, cell-insert-p99-beside-ms)", test: "shoal-spike-scan/results/o208/cluster-report.md", status: "met" }
      - unit: { text: "A solid state device's pace takes the solid state default ceiling and a rotational disk's the disk's, and a named `scans.ceiling` holds for both", test: "shoal-core/src/server/scans.rs::tests::a_devices_ceiling_follows_what_the_kernel_says_of_it", status: "met" }
      - unit: { text: "An unset ceiling parses and round-trips, a named one parses as before, and `check` refuses a zero ceiling or a trickle past the smallest ceiling a device could get", test: "shoal-core/src/server/conf.rs::tests::a_scans_pace_is_read_as_sizes_and_refused_where_it_reads_nothing", status: "met" }
  - id: "O209"
    title: "O209 A page's map reads ahead only through its batch, which O187 made a few tablets"
    optional: true
    docs: ["../../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets"]
    description:
      why: "Since O181 a scan page reads its map ahead only through its own tablets, and since O187 a cluster scan's page asks four to six of them, so a 970 EVO's map reads fell from 30.3 KB to 21.7 and its share bought 2.2% fewer partitions a second."
      what: "A cluster stream takes its batch past its first tablet nearest in key order within its own lane, so a page's few tablets lie together and a node's reads of its map and records run on into the next."
      details: "Found by O187's A/B on the lab (2026-12-03): the Zen1 members read 35,200 partitions a second against 35,980, disjoint, their device's time a MiB 3.60 to 3.67 ms against 3.50 to 3.55. Decided with the user (2026-12-15): the client alone, a stream's batch taken from its own lane nearest in key order to its first tablet, steals unchanged; the page naming its stream's next tablets on the wire (every hello capability bit spent) and a floor of map pages (O181's waste) rejected. **Applied** (2026-12-15) by the rule written before the rounds (`shoal-spike-scan/results/o209/predictions.md`), every clause holding: the Zen1 members read Big alone 1.070 times as fast and Big alone over its arm went 1.044 times as fast, both disjoint, the whole scan beside the cell and the cell's p99s overlapping. Most of the gain was records read on into a page's next tablets (O191), 4.8 times as many; Keyword alone read 1.25 times as fast. The code is `take_near` (ad7a8ca8), the record [batch-near-in-key](../batch-near-in-key.md)."
    status: done
    performance:
      labels: ["A stream's batch from its lane's front", "Its batch nearest in key order"]
      metrics:
        - { name: "the Zen1 members' partitions a second, Big alone", key: "zen1-partitions-s", better: higher, before: [35450, 35030, 35720], after: [37940, 37710, 38150] }
        - { name: "Big alone, partitions a second over its arm", key: "big-alone-partitions-s", better: higher, before: [135500, 134300, 136500], after: [141500, 141100, 142400] }
        - { name: "the whole scan of Big beside the cell, s", key: "whole-scan-beside-s", unit: "s", better: lower, before: [33.45, 32.0, 34.0], after: [31.7, 30.7, 32.4] }
        - { name: "the cell's read p99 beside the scan, ms", key: "cell-read-p99-beside-ms", unit: "ms", better: lower, before: [2.906, 2.483, 2.921], after: [2.9, 2.875, 2.931] }
        - { name: "the cell's insert p99 beside the scan, ms", key: "cell-insert-p99-beside-ms", unit: "ms", better: lower, before: [31.76, 28.5, 32.38], after: [32.2, 31.12, 32.73] }
        - { name: "the Zen1 members' map bytes a read, Big alone", key: "zen1-map-bytes-read", better: higher, before: [24720, 24460, 24990], after: [38240, 38180, 38520] }
        - { name: "the Zen1 members' map reads a 1,000 partitions, Big alone", key: "zen1-map-reads-k-partitions", better: lower, before: [2.094, 2.076, 2.111], after: [1.505, 1.501, 1.532] }
        - { name: "the Zen1 members' map pages from the scans' cache a page read, Big alone", key: "zen1-map-cached-page-read", better: higher, before: [0.1351, 0.1329, 0.1383], after: [0.2962, 0.2859, 0.2975] }
        - { name: "the Zen1 members' records read on and kept a 1,000 partitions, Big alone", key: "zen1-read-on-kept-k-partitions", better: higher, before: [27.52, 26.27, 29.6], after: [131.61, 123.59, 137.23] }
        - { name: "the Zen1 members' data reads a 1,000 partitions, Big alone", key: "zen1-data-reads-k-partitions", better: lower, before: [40.67, 40.53, 40.69], after: [37.13, 36.94, 37.42] }
        - { name: "the Zen1 members' device busy ms a MiB, Big alone", key: "zen1-busy-ms-mib", unit: "ms", better: lower, before: [3.496, 3.472, 3.555], after: [3.301, 3.262, 3.328] }
        - { name: "europa's paced MiB a second while it reads Big alone", key: "europa-paced-mib-s", better: higher, before: [117.9, 117.1, 118.5], after: [121.1, 120.8, 122.3] }
        - { name: "Keyword alone, partitions a second over its arm", key: "keyword-alone-partitions-s", better: higher, before: [429900, 392500, 438000], after: [535900, 494400, 546500] }
        - { name: "node cpu ms a 1,000 partitions over Big alone's arm", key: "node-cpu-ms-k-partitions", unit: "ms", better: lower, before: [14.52, 14.38, 14.65], after: [14.06, 13.85, 14.21] }
      note: "M23's Big rounds on the lab's cluster (`m23-lab.sh`, `BIG_ONLY=1 AB_SIDES=1`), the commit before (c5b2dc45) against O209's (386f6565, its code ad7a8ca8), each built for znver1 with one codegen unit, A B B A A B B A, a fresh cluster a round, the hosts under `performance`, every scan setting the product's default, 2026-12-15. Figures are [median, least, greatest] over four rounds a side, from `ab-report.py big` and `pace`; the records read on and the data reads from each Zen1 node's own `scan.read_on`, `scan.kept`, `scan.reads` and `scan.map_reads` over Big alone's arm. The cell ran at its loaded rate on both sides, about 1,740 inserts a second beside the scan, the 970 EVOs settled by the quick run before."
    acceptance:
      - unit: { text: "A stream's page takes its own lane's tablets on its slot nearest above its first in key order, and below it once none is left above", test: "shoal-client/src/client/scans/cluster/tests.rs::a_streams_page_takes_its_lanes_tablets_nearest_in_key", status: "met" }
      - unit: { text: "A stream left with nothing of its own still takes from the back of another member's lane, and O187's tail stays in every stealer's reach (a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches)", test: "shoal-client/src/client/scans/cluster/tests.rs::a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane", status: "met" }
      - performance: { text: "On the lab's cluster the Zen1 members read more partitions a second over Big alone than at the commit before, the ranges disjoint: at least side A's greatest (zen1-partitions-s)", metric: "zen1-partitions-s", at-least: 35720 }
      - performance: { text: "Big alone reads no fewer partitions a second over its arm, and the whole scan of Big beside the cell takes no longer, by disjoint ranges (big-alone-partitions-s, whole-scan-beside-s)", test: "shoal-spike-scan/results/o209/cluster-report.md", status: "met" }
      - performance: { text: "The cell's read and insert p99 beside the scan are not higher by disjoint ranges (cell-read-p99-beside-ms, cell-insert-p99-beside-ms)", test: "shoal-spike-scan/results/o209/cluster-report.md", status: "met" }
  - id: "O210"
    title: "O210 A sorted partition written fresh stays an overlay after its merge"
    optional: true
    docs: ["../../../appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive"]
    description:
      why: "A sorted partition written to a key not resident keeps check_disk after its merge archives it, so a scan of resident partitions folds each over a paced read of its archive, 1,946 reads for 2,000 partitions."
      what: "A write that makes a sorted partition where the archive map rules its key out makes it whole, so a scan of freshly written sorted partitions reads no archive once they are merged."
      details: "Found by O188's harness (2026-12-03): 200,000 sorted events a hundred a partition, every one resident, took 1.91 to 2.01 s against 0.29 to 0.32 s of its shard's cpu, on europa in process. Cause by reading: SortedPartition::new assumes disk, and only a get that finds nothing clears it (Resolved #80). Decided with the user (2026-12-15): made whole at creation, not cleared at merge. Item 453's judge already probes the archive map for a key nothing resident holds, and where the probe rules it out the copy the insert makes is whole, by Resolved #80's argument, with no new state or work. The entry's merge-time clear was rejected: O159 marks a large merge's keys in idle steps and a load sends a mark of its own, so a copy can be evicted and rebuilt blind before its clear runs, which only a birth generation on every resident copy and a guard after evict_tablets would make safe. Left as overlays: copies made blind (wire below 26, faults::blind_sorted_inserts), a start's replay, and a probe's false positive. Criteria 5 and 6 were added once the fix made Resolved #80's lookup test see none: it now arms faults::sorted_partitions_over_disk. Built in 1acb8836. Measured 2026-12-15: the record is shoal-spike-scan/results/o210/README.md."
    status: done
    performance:
      labels: ["A new partition over the disk", "Whole where the map rules its key out"]
      note: "what_an_encode_step_costs (shoal/tests/scan_cpu.rs) in process on europa, one shard on cpu 8 under powersave, the client on cpus 12 to 14, the data on the Optane, mimalloc; side A built at abcf1b45 and side B at 1acb8836, each in release as one codegen unit, four rounds a side in the order A B B A A B B A, europa's tmdb node stopped for the run, 2026-12-15. A round's figure is the median of its three runs; [median, least, greatest] over a side's rounds. The 200,000 resident sorted events, a kibibyte each, a hundred a partition; the kibibyte items' rows as the check that nothing else moved."
      metrics:
        - { name: "the events' archive reads, a scan in rows", key: "events-scan-reads", better: lower, before: [1946, 1946, 1946], after: [7, 7, 7] }
        - { name: "the events' scan in rows, s", key: "events-scan-s", unit: "s", better: lower, before: [1.88, 1.7845, 1.8853], after: [0.1669, 0.1654, 0.168] }
        - { name: "the events' scan filtered to one kind in a hundred, s", key: "events-filtered-scan-s", unit: "s", better: lower, before: [1.8543, 1.7547, 1.8685], after: [0.0991, 0.0989, 0.1006] }
        - { name: "the shard's cpu over the events' scan in rows, ms", key: "events-scan-shard-cpu-ms", unit: "ms", better: lower, before: [293.3, 287.4, 299.1], after: [151.9, 150.4, 152.9] }
        - { name: "the client's cpu over the events' scan in rows, ms", key: "events-scan-client-cpu-ms", unit: "ms", better: lower, before: [67.88, 67.17, 68.77], after: [44.42, 43.99, 44.86] }
        - { name: "the kibibyte items' scan in rows, s", key: "items-kib-scan-s", unit: "s", better: lower, before: [0.2771, 0.2624, 0.2956], after: [0.2664, 0.2661, 0.2691] }
    acceptance:
      - integration: { text: "A sorted partition first written where the archive map rules its key out is whole: once every rotated log is merged, a walk of sixty such groups hands each out from memory and issues no archive read", test: "shoal/tests/tablet_walk.rs::fresh_sorted_partitions_walk_from_memory_once_merged", status: "met" }
      - integration: { text: "The same, its pages asked as a scan's", test: "shoal/tests/tablet_walk.rs::fresh_sorted_partitions_walk_from_memory_once_merged_as_a_scan", status: "met" }
      - integration: { text: "New rows written blind over an archived sorted partition stay an overlay, which a walk merges over its archive", test: "shoal/tests/tablet_walk.rs::resident_changes_shadow_their_archives", status: "met" }
      - integration: { text: "A partly read sorted partition is still digested whole, its overlay folded over its archive", test: "shoal/tests/tablet_walk.rs::a_partly_read_sorted_partition_is_digested_whole", status: "met" }
      - integration: { text: "No write or get of a partition written fresh asks storage about it, persistent or ephemeral", test: "shoal/tests/disk_lookups.rs::a_partition_written_fresh_is_never_looked_up", status: "met" }
      - integration: { text: "A partition started over the disk, as every one was before O210, is still asked about once and then answered from memory (Resolved #80)", test: "shoal/tests/disk_lookups.rs::a_partition_that_was_never_on_disk_is_looked_up_once", status: "met" }
      - performance: { text: "In process on europa (what_an_encode_step_costs, mimalloc, one shard), a scan of the 200,000 resident sorted events in rows issues at most 1% of side A's archive reads (events-scan-reads)", metric: "events-scan-reads", at-most: 19.46 }
      - performance: { text: "And takes at most half side A's seconds, the ranges disjoint (events-scan-s)", metric: "events-scan-s", at-most: 0.94 }
  - id: "O211"
    title: "O211 A walk of archived one-row partitions reads a run a merge job, a tablet at a time"
    optional: true
    docs: ["../../../appendix/optimizations.md#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time"]
    description:
      why: "A scan's walk of one tablet reads one short run in each merge job that wrote it, 19 device reads for 48 kibibyte records, so an archived scan's shard spends most of its cycles in the kernel's reads."
      what: "A scan reads an archived table's records in fewer, larger runs, several small tablets' records a run, so its shard spends less of its cpu a row on reads."
      details: "Found by O189's profile (2026-12-05), filed by the user's choice rather than built in O189. In process on europa, one shard, the Optane 900P unpolled, mimalloc, 200,000 kibibyte one-row partitions archived: 0.4 device reads a row, the shard 5,012 ns a row (2,650 in the kernel), 55% of its cycles the reactor's. A merge job writes partitions in key order and a tablet is a key's top twelve bits, so the next tablets' records lie right after a tablet's in each job. The record is `shoal-spike-scan/results/o189/README.md`."
  - id: "O212"
    title: "O212 A scan page's every poll reads its thread's cpu clock by syscall, twice"
    optional: true
    docs: ["../../../appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice"]
    description:
      why: "F157 reads CLOCK_THREAD_CPUTIME_ID, a syscall on Linux, at both ends of every poll of a page's merge, readers and task, and F130 at every loop step, about 4% of a resident scan's shard cycles and 5% of an archived one's."
      what: "A page's parts are timed with fewer thread-cpu syscalls, a short poll counted by its wall or the task clock read from a mapped perf event, F157's figures kept."
      details: "Found by O189's profile (2026-12-05), in process on europa, user and kernel cycles. The record is `shoal-spike-scan/results/o189/README.md`."
  - id: "ab-one-codegen-unit"
    title: "An in-process A/B built with one codegen unit"
    optional: true
    docs: ["../../../appendix/todos.md#an-in-process-ab-built-with-one-codegen-unit"]
    description:
      why: "Under the workspace's default release profile, 16 codegen units and no LTO, two builds a change apart inline differently in code the change never touches; O176's A/B missed its rule by 2% that way and passed built as one unit a side."
      what: "Every A/B, in process and the lab's before and after, builds both sides as one codegen unit and judges its rule there; a few-percent miss in a way the change does no more work in is still read against the workspace's 16 units."
      details: "Decided with the user (2026-12-14), from the four A/Bs run at both builds: O176 (1.020 at 16 units, disjoint; 1.000 at one), O203 (its sorted gets 1.008 and 0.993, but its unsorted filter count 1.021 and then 1.029, disjoint, at one), O204 (0.980 and 0.997) and O205 (1.036 and 1.010). The recipe is [Before and after in process](../../../performance/benchmarking.md#before-and-after-in-process) and its [One codegen unit a side](../../../performance/benchmarking.md#one-codegen-unit-a-side), with the lab's step 1 after it. A recipe only: lab scripts (`m23-lab.sh`'s build and build-drivers) take it when next used for an A/B. Item 66, the workspace's release profile, stays open. Found by O176's A/B (2026-12-03); the record is `shoal-spike-scan/results/o176/README.md`."
    status: done
    acceptance:
      - feature: { text: "The in-process before and after is written as a recipe, both sides built as one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`), each in a target dir of its own", test: "docs/src/performance/benchmarking.md", status: "met" }
      - feature: { text: "The lab's before and after builds both sides as one codegen unit, in the book's recipe, the reference and CLAUDE.md", test: "docs/src/performance/benchmarking.md", status: "met" }
      - feature: { text: "A disjoint miss of a few percent in a way the change does no more work in is read against a build at the workspace's 16 codegen units before it is called the change's", test: "docs/src/performance/benchmarking.md", status: "met" }
      - feature: { text: "The todos entry and item 66 say what was decided, and link the recipe", test: "docs/src/appendix/todos.md", status: "met" }
  - id: "o190-beside-the-cell"
    title: "A listing of recently read rows beside the cell"
    status: done
    optional: true
    needs: ["O190", "F171"]
    docs: ["../../../appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell"]
    description:
      why: "No lab run has put a listing that captures resident rows as their fields on the shard's loop beside the reference cell; M26's exit listed Inline after a restart, from its devices."
      what: "The cell's budget is judged on the lab beside a listing of Inline whose every object was got after the restart, before and after O190."
      details: "Left by O190 (2026-12-06), as decided with the user, which was measured in process alone, the loop's encode-step cpu and steps past 100 µs among its figures. Decided with the user (2026-12-17): every copy of every row got after the restart through each member at `One` (F171's `--get-buckets`), nodes at 10 GiB since every copy resident does not fit M26's 6; side A the same binary with `faults::capture_resident_whole` armed by an environment variable at the node's start; the listing repeated (F171's `--event-repeat`) so its window holds enough of the cell's reads for a p99. The harness is `shoal-spike-scan/results/o190-lab.sh`. Run 2026-12-17 (four rounds, 50 listings a window): W7 held after O190 at the medians, the read p99 at 0.916 of its budget and the insert at 0.845, against 1.01 and 0.977 shared whole, the ranges overlapping and the read p99 during the listings the same; the cluster listed 0.711 times as fast with O190 (O236), and three capture steps passed 1 ms on their own cpu with it, none without (I495). The record is `shoal-spike-scan/results/o190/README.md`."
    performance:
      labels: ["Shared whole", "Fields"]
      note: "On the lab (2026-12-17): M26's side cluster `m26`, europa (Ryzen 9 7945HX, Optane, 6 shards) and titan and hyperion (Ryzen Embedded V1756B, Zen1, 970 EVO, 1 GbE, 5 each), 10 GiB a node, governors `performance`, tmdb nodes stopped. One znver1 build of `a3a12065` as one codegen unit, side A with `M26_RESIDENT_WHOLE=1` arming `faults::capture_resident_whole`. Four rounds ABBA by round, each arm after a restart and a get pass of every Inline object through each member at `One`, then the cell (rw50) warmed 100 s beside 50 whole listings of Inline (262,144 objects of 16 KiB) back to back. Medians and ranges over the four rounds, `shoal-spike-scan/results/o190/lab-report.py`."
      metrics:
        - name: Cell read p99's share of W7's budget beside the listings
          key: w7-read-budget-share
          better: lower
          before: [1.0134, 0.9589, 1.137]
          after: [0.9164, 0.7531, 1.0685]
        - name: Cell insert p99's share of W7's budget beside the listings
          key: w7-insert-budget-share
          better: lower
          before: [0.9772, 0.9381, 1.015]
          after: [0.8454, 0.7118, 0.9977]
        - name: Cell read p99 during the listings, ms
          better: lower
          before: [4.121, 3.829, 4.439]
          after: [4.028, 3.661, 4.327]
        - name: Listing of recently read rows beside the cell, entries a second
          key: listing-entries-a-second-recently-read
          better: higher
          before: [249084, 241630, 263668]
          after: [177029, 155345, 198495]
        - name: Seconds a whole listing beside the cell
          better: lower
          before: [1.0524, 0.9942, 1.0849]
          after: [1.4816, 1.3207, 1.6875]
        - name: Zen1 hosts' loop ns an entry
          better: lower
          before: [1458.6, 1374.9, 1539.1]
          after: [1701.3, 1684.4, 1725.2]
        - name: europa's loop ns an entry
          better: lower
          before: [600.8, 571.0, 630.9]
          after: [675.3, 660.8, 738.4]
        - name: Page merge polls past 100 µs an arm
          better: lower
          before: [365.5, 354, 401]
          after: [187.5, 178, 198]
        - name: Scan steps past 100 µs by the wall since the restart
          better: lower
          before: [85, 60, 218]
          after: [59, 44, 77]
    acceptance:
      - feature: { text: "Every whole listing beside the cell lists every object of Inline once, on both sides in every round", test: "shoal-spike-scan/results/o190/README.md", status: met }
      - feature: { text: "Every member reads at least 99% of the listing's entries from memory on both sides, with no Resident or budget eviction pass in an arm, so the listing is of rows read since the restart", test: "shoal-spike-scan/results/o190/README.md", status: met }
      - perf: { text: "After O190, W7's read clause holds at the median beside a listing of recently read Inline: the cell's read p99 during at most max(1.10 × before, before + 0.1 ms), its share of that budget at most 1.0", metric: w7-read-budget-share, at-most: 1.0 }
      - perf: { text: "After O190, W7's insert clause holds at the median likewise, its share of the budget at most 1.0", metric: w7-insert-budget-share, at-most: 1.0 }
      - feature: { text: "Both sides are judged in the same rounds, ABBA, each figure's median, range, B/A and disjointness recorded, and any W7 miss filed as an item or an optimization", test: "shoal-spike-scan/results/o190/README.md", status: met }
  - id: "F171"
    title: "F171 The bench gets every described object through each member, and repeats its scan event"
    status: done
    optional: true
    docs: ["../../../features/bench-get-pass-and-event-repeat.md"]
    description:
      why: "The bench could not leave a bucket's rows resident as read since a restart: its object mixes draw at random and re-put their preload, and a default get warms only the leader's copy while a listing reads followers. A listing of resident rows also ends in a second or two, too short a window for the cell's p99."
      what: "`--get-buckets` gets every described object of a bucket once through each member at `One`, after the preload and putting nothing, so every copy is resident; `--event-repeat N` runs the scan event's whole scan or listing N times back to back inside one during window."
      details: "Built 2026-12-17 for o190-beside-the-cell, as decided with the user."
    acceptance:
      - unit: { text: "A spec naming neither a get pass nor a repeat digests as before and reads `event_repeat` as 1 from a file without it; each named moves the digest, leaving the arms the same", test: "shoal-loadgen/src/spec.rs::a_spec_naming_no_get_pass_or_repeat_keeps_its_digest", status: met }
      - unit: { text: "`--get-buckets` reaches the spec and chooses no workload; an empty name or one with a slash is refused", test: "shoaladm/src/bench/args.rs::the_get_buckets_flag_names_buckets_got_before_the_arms", status: met }
      - unit: { text: "`--event-repeat` reaches the spec, defaults to 1, and refuses 0 or a repeat with no scan event", test: "shoaladm/src/bench/args.rs::the_event_repeat_flag_repeats_the_scan_event", status: met }
      - unit: { text: "A get pass asks every described index once through each endpoint at `One`, and puts nothing", test: "shoal-loadgen/src/objects.rs::a_get_pass_gets_every_described_object_through_each_endpoint", status: met }
      - integration: { text: "A whole `bench run` with `--get-buckets` against a node in process gets every described object once, records it in the capture, and puts none", test: "examples/bench_dataset/tests/objects.rs::a_get_pass_run_gets_every_described_object_and_puts_none", status: met }
      - integration: { text: "After two restarts, a run's get pass leaves every row its listing then lists resident: none read from its archive", test: "examples/bench_dataset/tests/objects.rs::a_get_pass_leaves_every_listed_row_resident", status: met }
      - integration: { text: "A scan event repeated twice lists its bucket whole twice inside one during window, with one request and one done mark; once, as before", test: "examples/bench_dataset/tests/scans.rs::a_repeated_scan_event_lists_twice_inside_one_during_window", status: met }
  - id: "I495"
    title: "Item 495: a listing of recently read rows holds a capture step past 1 ms on its own cpu a few times an arm since O190"
    optional: true
    docs: ["../../../appendix/known-issues.md#495-a-listing-of-recently-read-rows-holds-a-capture-step-past-1-ms-on-its-own-cpu-a-few-times-an-arm-since-o190"]
    description:
      why: "With a recently read row captured as its fields (O190), four of twelve member-arms on the lab had a capture step held 0.56 to 2.78 ms on its own cpu, three past 1 ms, against W7's 100 µs step clause; shared whole, no capture step passed 148 µs. Each counted keys and no rows, no fault and no switch, held by its view's or its step's rest."
      what: "What holds such a capture step is attributed on the Zen1 hosts, and no capture step of a listing of recently read rows passes 1 ms on its own cpu."
      details: "Found by o190-beside-the-cell's lab run (2026-12-17, shoal-spike-scan/results/o190/README.md), four rounds a side of one build. Not established what held them: the captures keep each member's longest step whole only. By reading, mimalloc's purge fits (1 to 2.5 ms of madvise calls counted as the thread's own cpu, note allocator-bursts-are-runs-of-calls, O230): side B's encode steps allocate and free each row's fields on the loop. First step: o180-alloc.bt or o180-steps.bt beside o190-lab.sh's side B. Three steps in four arms against none in four is few."
    acceptance:
      - perf: "On o190-lab.sh's harness with O190, no capture step of the listings passes 1 ms on its own cpu in four rounds, and what held the steps that did is named, by a trace on the Zen1 hosts"
  - id: "O236"
    title: "O236 A listing of recently read rows lists about 29% slower beside the cell since O190"
    optional: true
    docs: ["../../../appendix/optimizations.md#o236-a-listing-of-recently-read-rows-lists-about-29-slower-beside-the-cell-since-o190"]
    description:
      why: "With a recently read row captured as its fields (O190), the lab's cluster listed 177,029 entries a second beside the cell against 249,084 with it shared whole, the ranges apart, where in process O190 listed 1.41 times as fast; its loop costs only 12% more an entry on europa, which answered 85 to 90% of the entries."
      what: "What paces a listing of recently read rows' pages beside the cell is attributed, and taken out where it is worth it, so it lists at least as fast as with the row shared whole without bringing back the whole-row copies at its pages' merges."
      details: "Found by o190-beside-the-cell's lab run (2026-12-17, shoal-spike-scan/results/o190/README.md): M26's side cluster at 10 GiB a node, the cell beside 50 listings of Inline back to back, four rounds ABBA of one build. Side B's pages hold 673 to 693 entries to side A's 88 or 89, two in flight a shard, so a europa shard handed out about 26,000 entries a second on side B and 37,000 on side A. The captures count each part's cpu and polls, not a page's time from ask to answer nor where it waited."
    acceptance:
      - perf: "On o190-lab.sh's harness a listing of recently read rows with O190 lists at least as many entries a second beside the cell as with the row shared whole, the ranges overlapping or better (listing-entries-a-second-recently-read), its merges' polls past 100 µs no more than O190's 188 an arm"
  - id: "O214"
    title: "O214 A map commit writes and opens a large run's footer in one poll"
    status: "done"
    optional: true
    needs: ["O219"]
    helps: ["O192"]
    docs: ["../../../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll"]
    description:
      why: "After O192 every loop of a merge's map commit steps, yet its settle phase still held a shard past 1 ms of its own cpu 20 to 91 times a 30 s window, the longest 2.7 ms: a flush took its 16,384 entries out of the delta in one loop, and a run's footer was serialized and read back whole, each in one poll."
      what: "A flush takes its entries out of the delta 64 a step; a run's directory and filter are written and read, and a merge's filter zeroed, a 64 KiB block a step (SHOALRN2, wire 28), the run built from its writer; at a node's allocator setting settle's polls past 1 ms fell from 83 a run to 0.5, and with O219's budget to 0."
      details: "Decided with the user on 2026-12-18: a paged run format whose filter and page keys are sections of their own, written only once wire 28 (PAGED_FOOTER_WIRE_VERSION) is activated, and a run built from its writer, so a footer stored wrongly is found at the next open. Built at cff99370; since 2e7a704d a long poll names its longest item by its steps. Its A/B (shoal-spike-scan/results/o214/README.md) first ran at mimalloc's default heap collection, as O192's harness did and no deployed node does (O194), whose collections held most of every phase's long polls; at the node's ceiling three settle polls were left in four runs, each a poll with no step in it, 1.1 to 1.3 ms. Chased at the user's call the same day, every await of the commit marked and each long poll's user and system time and minor faults kept: 6 of 17 settle polls past 1 ms in eight runs were a merge's writer zeroing its filter whole, which is zeroed 64 KiB a step since; the rest, and all 18 of eight runs with the filter in steps, landed wherever the allocator returned memory (O195's purge; with it off, a diagnostic's setting, 5 were left) or first touched it (O218), none of them the commit's own work. O219 is the lever for the purge. ~~The criterion is unmet, and the user kept O214 open, blocked on O219~~ The user kept O214 open on O219 (2026-12-18): once O219 lands, o214/inproc.sh runs on again at the node's setting, eight rounds at 256, and the criterion is judged on that run. O219 landed on 2026-12-19, every unit's purge spent from a 50 µs budget, and on that run (916ea7e0) settle polls past 1 ms were 0 [0, 10] a run on on against mapheld's 90.5 [58, 107]: none in rounds 2 to 8, and 10 in round 1, the session's first run, slow in every phase (912 read polls past 1 ms against 12 to 40 in the others), mostly system time."
    acceptance:
      - kind: "performance"
        text: "In process on europa (what_a_merge_holds, 256 in flight, o214/inproc.sh at a node's allocator setting), no settle-phase poll past 1 ms of its own cpu that one item held (settle-polls-past-1ms)"
        metric: "settle-polls-past-1ms"
        at-most: 0
    performance:
      labels: ["mapheld, the commit as before", "on"]
      note: "In process on europa, what_a_merge_holds through o214/inproc.sh: four shards, new 1 KiB partitions, a 30 s window, both sides one binary; medians and ranges a run. At a node's allocator setting (MIMALLOC_GENERIC_COLLECT=1000000, O194): four rounds at 256 at 2e7a704d. At mimalloc's default collection, as O192's harness ran: eight rounds of both depths at dcaaff56. With O219's budget (MIMALLOC_PURGE_BUDGET=50, every unit's since 2026-12-19): eight rounds at 256 at 916ea7e0, the figures settle-polls-past-1ms and merge-polls-past-1ms-256-budget, round 1 the session's first run and slow in every phase; settle-polls-past-1ms-ceiling is the four rounds at 2e7a704d before it."
      metrics:
        - name: "settle polls past 1 ms a run, 256 in flight, a node's allocator setting with O219's budget"
          key: "settle-polls-past-1ms"
          before: [90.5, 58, 107]
          after: [0, 0, 10]
        - name: "settle polls past 1 ms a run, 256 in flight, the collection's ceiling before O219"
          key: "settle-polls-past-1ms-ceiling"
          before: [83, 63, 101]
          after: [0.5, 0, 2]
        - name: "merge polls past 1 ms a run, 256 in flight, a node's allocator setting with O219's budget"
          key: "merge-polls-past-1ms-256-budget"
          before: [129.5, 95, 194]
          after: [28, 21, 1103]
        - name: "merge polls past 1 ms a run, 256 in flight, a node's allocator setting"
          key: "merge-polls-past-1ms-256"
          before: [96.5, 74, 109]
          after: [13.5, 11, 24]
        - name: "inserts a second, 256 in flight, a node's allocator setting"
          key: "merge-holds-inserts-256"
          better: "higher"
          before: [114965, 112305, 117369]
          after: [118133, 114982, 121583]
        - name: "a merge job, 256 in flight, a node's allocator setting"
          key: "merge-job-ms-256"
          unit: "ms"
          before: [294.2, 287.3, 300.2]
          after: [289.1, 283.4, 299.1]
        - name: "settle polls past 1 ms a run, 256 in flight, mimalloc's default collection"
          key: "settle-polls-past-1ms-default-collect"
          before: [89, 42, 112]
          after: [11, 7, 19]
        - name: "settle polls past 1 ms a run, 32 in flight, mimalloc's default collection"
          key: "settle-polls-past-1ms-32-default-collect"
          before: [5.5, 1, 15]
          after: [0.5, 0, 2]
  - id: "O215"
    title: "O215 A merge's step sees its goal's timer up to a millisecond late on a saturated shard"
    status: "done"
    optional: true
    helps: ["O192"]
    docs: ["../../../appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard"]
    description:
      why: "With a step after every item, a merge's polls still ran 1.0 to 1.5 ms of their own cpu at 256 in flight in every phase, each one item past the goal on the thread's clock; most were mimalloc's heap collection at its default (O194), which the harness ran and no node does."
      what: "Measured at a node's allocator setting: a merge's polls past 1 ms are 34 a run at 256 in flight against held's 647.5, and each left is one item made long by what ran inside it, a huge-page fault's compaction, mimalloc's collection or a map's doubling, which no step can split."
      details: "Found by O192's in-process A/B on europa (2026-12-07), whose harness set MIMALLOC_PURGE_DELAY but not MIMALLOC_GENERIC_COLLECT. O214's runs (2026-12-18) named each long poll's longest item by its steps: one item past the goal on the thread's own clock, never a step run on past a late timer. Measured on 2026-12-19 at d244f07a (shoal-spike-scan/results/o215/README.md), O192's sides in one binary at a node's allocator setting with O219's budget, eight rounds at 32 and 256: a merge's polls past 1 ms were 34 [18, 436] a run at 256 against held's 647.5 [582, 724], and 1.5 [0, 138] at 32 against 232 [222, 249]. Attributed by eight rounds at 256, each poll past 1 ms kept whole (faults::merge_long_polls) and joined by its thread and monotonic end to o215-polls.bt's trace of the shards' cpus, all 278 joined: round 1's 163 were 155 huge-page faults, 79% of their cpu direct compaction (O218); of rounds 2 to 8's 115, 58 were huge-page faults while the host compacted (none from round 6), 30 mimalloc's collection at its ceiling (0.9 to 1.4 ms each, O194) and 27 the merge's own work; interrupts and softirqs were 1 to 2% of their cpu. The own work is one apply item a shard a run, the compactor's map of a job's partitions doubling, named by a uprobe on reserve_rehash and perf's samples by thread and interval, filed as O238; the same probe found a shard's eviction list and a tablet's map doubling in one foreground poll of up to 136 and 62 ms, filed as O239. Decided with the user (2026-12-19): a stretch of the merge's own work is filed as a node, not stepped here."
    acceptance:
      - kind: "performance"
        text: "In process on europa (what_a_merge_holds, 256 in flight), a merge's polls past 1 ms of their own cpu under a tenth of O192's (merge-polls-past-1ms)"
        metric: "merge-polls-past-1ms"
        at-most: 67.9
    performance:
      labels: ["held, the merges' steps held", "on"]
      note: "In process on europa, what_a_merge_holds through o215/inproc.sh at d244f07a (2026-12-19): four shards, new 1 KiB partitions, a 10 s warmup and a 30 s window, held (faults::hold_merge_yields, the tree before O192) and on alternating in one binary, eight rounds at each depth, a node's allocator setting (MIMALLOC_GENERIC_COLLECT=1000000, MIMALLOC_PURGE_DELAY=100, MIMALLOC_PURGE_BUDGET=50); medians and ranges a run. merge-polls-past-1ms is at 256 in flight, its target a tenth of O192's on, 679."
      metrics:
        - name: "merge polls past 1 ms a run, 256 in flight, a node's allocator setting"
          key: "merge-polls-past-1ms"
          before: [647.5, 582, 724]
          after: [34, 18, 436]
        - name: "merge polls past 1 ms a run at 32 in flight"
          key: "merge-polls-past-1ms-32"
          before: [232, 222, 249]
          after: [1.5, 0, 138]
        - name: "longest merge poll at 256 in flight, µs of its own cpu"
          key: "merge-poll-longest-us-256"
          before: [95287, 23125, 149029]
          after: [52456, 44847, 94601]
        - name: "longest merge poll at 32 in flight, µs of its own cpu"
          key: "merge-poll-longest-us-32"
          before: [19179, 16602, 37459]
          after: [2434, 622, 41052]
        - name: "inserts a second at 256 in flight"
          key: "inserts-per-sec-256"
          better: "higher"
          before: [111129, 104456, 118450]
          after: [115704, 101038, 118334]
        - name: "inserts a second at 32 in flight"
          key: "inserts-per-sec-32"
          better: "higher"
          before: [51360, 50058, 52876]
          after: [53235, 51072, 54109]
        - name: "insert p99.9 at 256 in flight, ms"
          key: "insert-p999-ms-256"
          unit: "ms"
          before: [40.62, 37.98, 45.08]
          after: [12.22, 11.69, 40.83]
        - name: "insert p99.9 at 32 in flight, ms"
          key: "insert-p999-ms-32"
          unit: "ms"
          before: [12.27, 11.59, 18.56]
          after: [5.921, 5.635, 6.799]
        - name: "a merge job at 256 in flight, ms"
          key: "merge-job-ms-256"
          unit: "ms"
          before: [199.2, 192.2, 206.4]
          after: [293.9, 283.4, 334.9]
        - name: "a merge job at 32 in flight, ms"
          key: "merge-job-ms-32"
          unit: "ms"
          before: [132.7, 129.6, 137.7]
          after: [164.9, 162.4, 182.7]
  - id: "O238"
    title: "O238 A merge's map of a job's partitions grows by doubling inside one item"
    optional: true
    helps: ["O192"]
    docs: ["../../../appendix/optimizations.md#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item"]
    description:
      why: "At a node's allocator setting every merge poll past 1 ms in the apply phase, one a shard a run at 256 in flight, is the compactor's map of a job's partitions rehashing all it holds as a job outgrows it, 1.2 to 5.2 ms in one item."
      what: "A job's map of partitions has room for the job before its apply inserts into it, so no apply item rehashes it and apply keeps no poll past 1 ms."
      details: "Found by O215's attribution (2026-12-19, shoal-spike-scan/results/o215/README.md): in each of 16 runs at 256 the apply phase's polls past 1 ms were four, one a shard, each one item between two of apply's steps (compactor.rs:1905), mostly user time. A uprobe on hashbrown's reserve_rehash (o215-rehash.bt) found a rehash in each, returning 9 or 10 µs before the poll ended on its thread, and perf's samples inside each named HashMap<u64, UnsortedPartition<_>>::insert and its rehash. The map, the compactor's loaded, is made with room for 1,000 partitions (fs.rs:404) and keeps what it grows to, so its largest doubling lands once a table a shard after a start; the linker folds its rehash with a HashMap<u64, HashSet<_>>'s, which both tools name."
    acceptance:
      - performance: { text: "In process on europa (what_a_merge_holds, 256 in flight, o215/inproc.sh at a node's allocator setting), the apply phase's polls past 1 ms of their own cpu 0 a run at the median, where O215 found 4, one a shard (merge-apply-polls-past-1ms)" }
      - performance: { text: "A merge job's wall at 256 in flight within 5% of before's (merge-job-ms-256)" }
  - id: "O239"
    title: "O239 A shard's eviction list and resident maps grow by doubling in one poll"
    optional: true
    docs: ["../../../appendix/optimizations.md#o239-a-shards-eviction-list-and-resident-maps-grow-by-doubling-in-one-poll"]
    description:
      why: "On a shard's thread its eviction list rehashed 27.8 to 135.7 ms in one call at a doubling near a million partitions, and a tablet's resident map 13.7 to 61.6 ms, each in one poll of whatever inserted, beside an insert's longest of 146.8 ms."
      what: "A shard's eviction list and its tablets' maps grow without holding a poll past 1 ms, so no write waits behind a doubling."
      details: "Found by O215's probe of hashbrown's growth (2026-12-19, one round of what_a_merge_holds at 256 in flight with o215-rehash.bt, shoal-spike-scan/results/o215/README.md): the eviction list is memory::EvictionList's LruCache keyed by table and partition, a tablet's map its MaybeLoaded partitions by key, 19 and 10 rehashes past 1 ms in the run. In O215's A/B the inserts' longest at 256 was 59.9 to 148.4 ms on on, which these likely are, joined in the one run only. O109 priced a tablet's map doubling against a load's rate."
    acceptance:
      - performance: { text: "In process on europa (what_a_merge_holds, 256 in flight, o215-rehash.bt on its binary), no rehash of a shard's eviction list or a tablet's map past 1 ms in one call (shard-map-rehashes-past-1ms)" }
      - performance: { text: "The inserts' longest at 256 in flight below before's, the ranges apart (insert-max-ms-256)" }
  - id: "O218"
    title: "O218 A shard's poll faults in huge pages for tens of milliseconds"
    status: "done"
    optional: true
    helps: ["O214"]
    docs: ["../../../appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds"]
    description:
      why: "In process on europa a merge poll held its shard 45 to 151 ms, nearly all the kernel's with hundreds to thousands of faults inside, in 16 of 20 runs on mimalloc's huge-page arenas, and none past 3.8 ms without them."
      what: "What holds those polls is attributed, a huge-page fault compacting the host's page cache on a host with no free 2 MiB block, and the lever that ends them in process while keeping huge pages, the host's THP defrag at defer, is named; its measure beside the cell's tails is O240."
      details: "Found by O195's sweep (2026-12-10, `shoal-spike-scan/results/o195/README.md`), each run a process of its own, so its heap started cold. In the same run as a 70 ms merge poll an arena's reservation, `madvise(MADV_HUGEPAGE)` of 1 GiB, took 66.9 ms on a shard's cpu, likely waiting for the mmap lock behind the same fault. europa runs THP `madvise` with `defrag` at `madvise`. Bears on O157 (huge pages measured and kept, 2026-11-06, since without them the foreground's tails lost on the lab). O214's last settle polls are among those it raises: with mimalloc's purge off, one 64 KiB step of a merge's filter zeroed held 7.0 ms of mostly system time with 64 faults (2026-12-18). Attributed by O215's trace (2026-12-19, shoal-spike-scan/results/o215/README.md) at a node's allocator setting: in a session's first run 155 of 163 merge polls past 1 ms at 256 in flight were huge-page faults, 79% of their cpu direct compaction (try_to_compact_pages) and 19% direct reclaim; in the seven runs after, 58 of 115, while the host compacted, the longest a settle poll of 137 ms with one fault. Measured with and without huge pages (2026-12-19, shoal-spike-scan/results/o218/README.md): o218/inproc.sh runs a process a side of three runs, huge as deployed, small with MIMALLOC_ALLOW_LARGE_OS_PAGES=0 and defer with the host's defrag at defer, every run's line carrying /proc/vmstat's counters across its warmup and window and the host's free 2 MiB blocks, and o218-polls.bt sampling the kernel's stack in every long poll. The first A/B let the host drift to about 4,000 free blocks after a defer process's fallbacks woke kswapd and kcompactd, after which no side compacted, so each process was then begun on a host whose page cache was filled to 800 free blocks (FILL_BLOCKS). Filled, in a first run: merge polls past 1 ms 643 [560, 955] on huge, 11.5 on small and 11.5 on defer, polls past 10 ms 50 against none, the longest 55.9 against 3.4 and 1.7 ms, insert p99.9 27.1 against 11.0 and 11.5 ms, compaction stalls 4,928 a window against none, every range apart; in the runs after 52 against 10 and 10. 89.5% of huge's stack samples were in try_to_compact_pages under do_huge_pmd_anonymous_page, mostly migrating page-cache folios, 4.6% direct reclaim; 88% of its compactions failed, so defer ended a first run with more huge pages (2,387 against 1,365 MiB). defer+madvise is no lever: a MADV_HUGEPAGE range compacts in the fault under it."
    acceptance:
      - feature: { text: "The long polls are attributed: `/proc/vmstat`'s compaction and THP fault counters around each run and a long poll's kernel stack, in the same harness at 100 ms with and without huge pages", test: "shoal-spike-scan/results/o218/README.md", status: met }
    performance:
      labels: ["huge pages, defrag at madvise", "defrag at defer"]
      note: "In process on europa (what_a_merge_holds through shoal-spike-scan/results/o218/inproc.sh at b1227899 with FILL_BLOCKS=800, on at 256 in flight, a node's allocator setting, the performance governor), 2026-12-19: medians and ranges over each of four processes' first run, its heap cold, each process begun on a host whose page cache was filled to 800 free 2 MiB blocks. Before is huge pages as deployed under the host's defrag at madvise, after the host's defrag at defer. Without huge pages (MIMALLOC_ALLOW_LARGE_OS_PAGES=0) the same runs gave 11.5 [10, 15] polls past 1 ms, a longest of 3.38 ms, an insert p99.9 of 11.0 ms and no compaction stall."
      metrics:
        - { name: "merge polls past 1 ms a run", key: "o218-merge-polls-past-1ms", before: [643, 560, 955], after: [11.5, 7, 16] }
        - { name: "longest merge poll, ms", key: "o218-longest-merge-poll-ms", unit: "ms", before: [55.94, 38.21, 73.0], after: [1.692, 1.542, 3.087] }
        - { name: "insert p99.9, ms", key: "o218-insert-p999-ms", unit: "ms", before: [27.13, 22.1, 35.15], after: [11.54, 10.8, 12.17] }
        - { name: "compaction stalls in a window", key: "o218-compaction-stalls", before: [4928, 3698, 5932], after: 0 }
        - { name: "the process's huge pages at a first run's end, MiB", key: "o218-huge-pages-mib", unit: "MiB", better: "higher", before: [1365, 1152, 2126], after: [2387, 2334, 2454] }
        - { name: "inserts a second", key: "o218-inserts", better: "higher", before: [117475, 100169, 120404], after: [118874, 109108, 123376] }
  - id: "O240"
    title: "O240 The hosts' THP defrag at defer, beside the cell's tails"
    optional: true
    needs: ["O218"]
    helps: ["O222"]
    docs: ["../../../appendix/optimizations.md#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails"]
    description:
      why: "In process on europa a shard's huge-page fault compacted the host's page cache inside its poll, 643 merge polls past 1 ms a run against 11.5 with the host's THP defrag at defer, but no node's foreground has been read under defer."
      what: "The lab's reference cell is measured with every cell host's THP defrag at defer against madvise, so the hosts take defer if the cell's tails hold, or O157's huge pages keep their compaction."
      details: "Filed by O218 (2026-12-19, shoal-spike-scan/results/o218/README.md), whose filled in-process A/B (each process begun on a host whose page cache was filled to 800 free 2 MiB blocks) found defer took a merge's polls past 1 ms from 643 to 11.5 a run in a cold heap's first run, its longest from 55.9 to 1.7 ms and the insert p99.9 from 27.1 to 11.5 ms, every range apart, and left the process 2,387 MiB in huge pages against 1,365 as deployed. defer+madvise is no lever: a MADV_HUGEPAGE range compacts in the fault under it as under madvise. The cell's hosts are where the stall lives: on the evening of 2026-12-19 titan and hyperion each held about 10.3 of its 14.1 GiB in cache, and one free 2 MiB block or none in its Normal zone. Not measured: the cell's get and insert tails under defer, where O157 found huge pages win them (a read beside the cell's inserts 1.44 times slower at the p999 without them), and what khugepaged's collapses and kswapd's and kcompactd's work behind each fallback cost a 4-core Zen1 host."
    acceptance:
      - performance: { text: "On the lab's reference cell (m23-lab.sh, CELL_ONLY=1, rw50,insert100 and read100, eight side-rounds A B B A A B B A at 6 GiB and at 1350 MiB a node, side B every cell host's defrag at defer, each host's page cache filled before each round), side B's get and insert p99 and p99.9 within max(1.05 ×, + 0.1 ms) of side A's or better at the medians (o240-cell-tails)" }
      - performance: { text: "On the cell, side B's members' compaction stalls none at the median and their huge pages at least 0.9 of side A's once loaded (o240-compaction-stalls, o240-huge-pages)" }
  - id: "O219"
    title: "O219 A thread's purge spends from a budget"
    status: "done"
    optional: true
    docs: ["../../../appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget"]
    description:
      why: "mimalloc v2 returns every expired range of a due segment at once inside whatever allocation or free touches it, so a shard's polls carry bursts of returns of 1 to 2.5 ms, and no setting of mimalloc's bounds them (O195)."
      what: "Each thread's purge spends from a budget renewed with time, 50 µs in every unit shoaladm renders, and a shard past its node's memory pays what is left owed a piece a poll before it evicts, so no poll carries more than one return."
      details: "Filed by O195 (2026-12-10), closed as measured and not taken, as what is left of it; its record is shoal-spike-scan/results/o219/README.md. A fork of `libmimalloc-sys` beside the repo (`../libmimalloc-sys`, 0.1.44 as published, then `a3dc725` and `996af4d`) through `[patch.crates-io]`, as the glommio, openraft and base2histogram forks are. A cap on one segment's purge would not bound a poll, which purges every due segment it touches; the budget has to return memory as fast as eviction frees it, or a node past its memory evicts again before its last eviction shows, as the purge off did. O214's criterion waits on it, kept open with the user (2026-12-18) and measured again once it lands. As built (2026-12-18): the budget is a thread's time, `MIMALLOC_PURGE_BUDGET` µs (unset or 0, mimalloc's own purge unchanged), renewed at `MIMALLOC_PURGE_BUDGET_SHARE` percent of the thread's time (25 unless set); a thread returns in episodes, each starting only once its budget is whole and spending it in one go; a due segment is returned in pieces of at most 2 MiB, none crossing a huge page's boundary, each sized to what is left of the budget; what is left stays due on its segment, which goes on the thread's list, paid by its later page frees and allocations as the budget renews; an arena's purge pass runs as mimalloc makes it, its time spent from the budget. Measured in process (2026-12-18): a 50 µs budget meets the burst gate by a wide margin; at a node memory of 4 GiB, over ten rounds a side, it evicted 1.058 times 100 ms's median with the ranges wholly overlapping, no check past the floor on either side. Nothing is deployed yet. The user chose (2026-12-18) to take the 50 µs budget at the default share to the lab's reference cell, O194's (`m23-lab.sh`, the cell alone, `rw50,insert100`, eight side-rounds at 6 GiB and eight at 1350 MiB a node, a quick pass first so the drives start loaded): one build both sides, side A today's unit, side B given the budget through the lab's drop-in, every node traced by O195's `ALLOCTRACE=1`. Its predictions are `shoal-spike-scan/results/o219/lab-predictions.md`. Measured on the cell (2026-12-18, one build at `7a3c3559`): bursts past 100 µs fell to 0.000 to 0.240 of 100 ms's on every host in both legs, the Zen1 shards' runs of 3.5 to 6.5 ms gone; but on titan and hyperion the budget held 11 to 12% more resident at 6 GiB and evicted 12 to 25% more under pressure, both disjoint, so the cell did not agree and no unit sets it. The cause: a Zen1 return costs 20 to 25 µs a call and about 1 µs a 64 KiB unit, and the fork learns one cost a unit from its own small pieces (about 11 µs), so it returns about 100 KiB a call and 0.51 to 0.83 of 100 ms's MiB a second. The user chose to fix the price (2026-12-18): the fork's `51a7662` learns a return's cost per call and per 64 KiB unit apart, by a fit over about the thread's last 32 returns (seeded at 15 µs and 1 µs, a return taken at most at twice its price), and sizes a piece as what is left of the budget past one call at a unit's part each. In process, beside the old price in one session at 6 GiB, it kept the same bursts (0.110 and 0.105 of 100 ms's past 100 µs, none past 500 µs) with 0.74 of the old price's returns and TLB shootdowns and 0.94 of its resident set; at 4 GiB it evicted 0.984 of 100 ms's, its returns 0.95 of 100 ms's. The lab's second cell (2026-12-19, the same cell at `63329833`, its predictions the second section of lab-predictions.md) did not agree either: on titan and hyperion side B held 13 to 14% more resident at 6 GiB and evicted 15 to 23% more under pressure, and kept 0.30 to 0.39 of 100 ms's bursts past 100 µs, past criterion 10's quarter, though every burst it left past 500 µs was a single return. A Zen1 return was 246 KiB at the mean, 2.4 times the first cell's and 0.55 of 100 ms's, and 61% of side B's single returns past 50 µs there were one 64 KiB unit. The likely cause is a price whose call's part reaches the budget on a Zen1 host, so a whole budget buys one unit and returns of one unit cannot split the cost again; it is read from the traces' sizes, not yet from a node's figures. No unit sets the budget. The user chose to read the price first (2026-12-19): side B alone with the second cell's node, every node traced by `o219-price.bt` (`m23-lab.sh`'s `PRICETRACE=1`), which uprobes the fork's exported `mi_purge_piece_units`; its predictions are the last section of lab-predictions.md. It found the trap: on titan and hyperion the call's part read 77 µs at the median of each thread's readings, 82 and 90% of them at or past 45 µs, and the unit's part 1 ns, its floor, on every host; 0.84 to 0.93 of whole budgets paid for no unit past the call, and a piece got 1.2 to 1.6 units where its run's rest could give 6.3 to 8.2. On every host a 2 MiB return cost no more than a 64 KiB one (Zen1 24 to 28 µs against 43 to 44), so length costs nothing and a price per unit can only cut a piece short of its run. The probes' own time, about 20 µs a return, raised the price further while they read, so the read overstates the untraced cell's trap, whose call part would sit near the budget. The user chose a whole run a whole budget (2026-12-19): the fork's `5a8e0a6` makes each piece its run's whole rest up to the next huge page, never cut short, a whole budget paying for one whatever the price and the price deciding only whether what is left pays for the next (its test `a_thread_priced_past_its_budget_returns_whole_runs`). In process on europa every piece then ended where its run ended. The lab's third cell, the second again with the fork at `5a8e0a6`, is its measure; its predictions are the last section of lab-predictions.md. The third cell (2026-12-19, eight side-rounds a leg) did not agree either: resident at 6 GiB 1.042, 1.044 and 1.059 (europa, hyperion, titan), partitions evicted at 1350 MiB 1.074, 1.187 and 1.177, and on titan and hyperion bursts past 100 µs at 1.29 and 1.19 of side A's at 6 GiB, almost all single returns (5.6% of their returns past 100 µs, against 1.7% in the second cell, most of them runs of 2 to 31 units that split a huge page), though none past 500 µs was more than one return and the longest burst fell from 4.8 and 5.5 ms to 454 and 492 µs. Its Zen1 returns were 394 KiB at the mean, at 0.77 to 0.86 of side A's MiB a second and 0.69 to 0.74 of its faults: it keeps ranges it uses again before returning them. The user chose to return before evicting (2026-12-19): the fork's `0d219d5` adds `mi_thread_purge_owed_whole`, which pays everything the calling thread owes at once, as mimalloc's own purge returns a due segment, outside the budget, and says the bytes; each shard calls it first when its check finds the node past its memory (`memory::return_owed` in `Shard::over_memory`), reads the process again and evicts only if still over, counted as `owed_returns` and `owed_bytes` in its eviction figures and a capture's member memory. In process a short pressed check returned 3.4 MB at 2 of 14 checks in one round of two, so little was owed at a check on europa. The lab's fourth cell, the third again with the fork at `0d219d5`, is its measure; its predictions are the last section of lab-predictions.md. The fourth cell (2026-12-19 at `0b79ade5`, eight side-rounds a leg) closed most of the eviction gap and brought back long bursts under pressure: at 1350 MiB side B's nodes returned what their shards owed at 74, 32 and 28 checks a side-round (europa, hyperion, titan), 1,021, 271 and 311 MiB, and evicted 1.043, 1.046 and 1.071 of side A's partitions over both arms (titan disjoint; the third cell 1.074, 1.187 and 1.177), hyperion checking its floor at none at the median; but each payment is a run of returns of 8 to 14 MiB in one poll, so side B's longest burst there was 1.8, 3.2 and 3.8 ms against side A's 1.5, 2.4 and 2.7, though it made a quarter to two fifths of side A's bursts past 500 µs. At 6 GiB no node was past its memory, so the code ran as the third cell's: resident 1.049, 1.023 and 1.038 (criterion 6 met in this run, the same code having read 1.059 on titan in the third), bursts past 100 µs 0.143, 1.364 and 1.390 of side A's, none past 500 µs. Clients within the criteria. ~~What comes next is the user's to choose.~~ The user chose to pay it in steps (2026-12-19): the fork's `178cf74` adds `mi_thread_purge_owed_piece()`, one return of the first due run on the thread's oldest owed segment up to the next huge page's boundary, outside the budget; a check that finds the node past its memory pays the first piece itself (`Shard::begin_owed_payment`) and a task in the shard's medium queue the rest (`memory::pay_owed`), sleeping after each piece for the rest of the budget's share of its time (three times it at 25%, never under 10 µs), and puts that check's eviction off to the next, never two running, counted as `owed_pieces` and `owed_deferrals`. Measured on the lab's fifth cell (2026-12-19 at `dbdf32d3`), which took the long bursts back out: at 1350 MiB side B's nodes began payments at 82, 22 and 54 checks a side-round, in 2,595, 1,299 and 1,754 pieces, and put 78, 22 and 48 evictions off; no burst passed 500 µs but one round's one on hyperion, against side A's 45 to 58.5, and side B's longest was a single return of 144.5, 406 and 416 µs against side A's 1,780.5 to 3,123.5 (criterion 16 met). Side B evicted what it did in the fourth cell, each host's median within its range, but against this cell's side A that read 1.025, 1.064 and 1.098 (titan disjoint), and titan's floor checks were 368 against side A's 0.5, a titan round reaching its floor whichever side it is (it was side A's in the fourth cell). At 6 GiB nothing differed: resident loaded 1.021, 1.055 and 1.053, so criterion 6 missed by half a point this run where the same code met it in the fourth, and bursts past 100 µs 0.104, 1.143 and 1.208. Clients within the criteria. ~~What comes next is the user's to choose.~~ The user chose to deploy it at 50 µs (2026-12-19): every unit `shoaladm` renders sets `MIMALLOC_PURGE_BUDGET=50` (`ALLOCATOR_PURGE_BUDGET_US`), and criteria 6, 9 and 10 were restated to what the cells measured. Criterion 5 read at the deployed code in process: partitions evicted 0.991 of 100 ms's over two rounds a side at 4 GiB, no floor check on either side."
    acceptance:
      - kind: "unit"
        text: "With no budget set the fork returns a segment's due ranges as mimalloc 2.2.4 does, all at once with nothing left due (the fork's `tests/purge_budget.rs`)"
        status: "met"
        test: "../libmimalloc-sys/tests/purge_budget.rs::an_unset_budget_purges_as_mimalloc_does"
      - kind: "unit"
        text: "A thread whose budget is spent returns no piece past 2 MiB, leaves the rest of a segment's purge due, and its later frees and allocations return all of it; a freed segment and an exiting thread's leave its list, also under mimalloc's own checks (`--features debug`)"
        status: "met"
        test: "../libmimalloc-sys/tests/purge_budget.rs::a_spent_budget_leaves_the_rest_owed_and_paying_returns_it"
      - kind: "performance"
        text: "In process on europa at 256 in flight (O195's `inproc.sh`), bursts of returns past 100 µs a run are at most a quarter of 100 ms's at the medians (235, so at most 58)"
        metric: "purge-bursts-past-100us"
        at-most: 58
      - kind: "performance"
        text: "In process at 256 in flight, every shard's bursts of returns stay under 500 µs in every round"
        metric: "purge-longest-burst-us"
        at-most: 500
      - performance: { text: "In process at a node memory under the run's peak, the partitions evicted for memory are at most 5% above 100 ms's and no check finds the node past its floor that 100 ms's did not: at the deployed code (dbdf32d3, the fork at 178cf74) 0.991 over two rounds a side at 4 GiB, no floor check on either side", test: "shoal-spike-scan/results/o219/steps-check-report.md", status: met }
      - performance: { text: "On the lab's reference cell at 6 GiB a node (`m23-lab.sh`, `CELL_ONLY=1`, `rw50,insert100`, eight side-rounds A B B A A B B A, side A today's unit and side B the budget), each host's resident set loaded and at rest ~~at most 5%~~ at most 6% above side A's at the medians (o219-lab-rss-loaded-<host>, o219-lab-rss-rest-<host>), restated at the deploy (2026-12-19) to what cells 3 to 5 measured: europa 1.029, hyperion 1.114 and titan 1.117, disjoint; on the second cell 1.026, 1.137 and 1.132, disjoint; on the third cell 1.042, 1.044 and 1.059, the last two disjoint; on the fourth cell, whose 6 GiB leg ran the third cell's code, 1.049, 1.023 and 1.038, met in that run; on the fifth cell, the same code at 6 GiB, 1.021, 1.055 and 1.053 loaded and 1.007, 1.056 and 1.055 at rest, the last two disjoint, past 5% by half a point and within 6%", test: "shoal-spike-scan/results/o219/lab5-report.md", status: met }
      - performance: { text: "On the cell at 6 GiB, no node evicts for its memory on side B (o219-lab-evicted-<host>)", test: "shoal-spike-scan/results/o219/lab5-report.md", status: met }
      - performance: { text: "On both legs of the cell, inserts a second within 5% of side A's, and the insert and get p99 within max(1.10 ×, + 0.1 ms) of side A's, at the medians (o219-lab-inserts-<arm>, o219-lab-insert-p99-<arm>, o219-lab-get-p99)", test: "shoal-spike-scan/results/o219/lab5-pressed-report.md", status: met }
      - performance: { text: "On the cell at 1350 MiB a node, each host's partitions evicted for memory over both arms ~~at most 5% above side A's at the medians, and no host checks its floor on side B in an arm in which side A's rounds made no check~~ at most 10% above side A's at the medians (o219-lab-evicted-pressed-<host>), restated at the deploy (2026-12-19) to what cells 4 and 5 measured, a titan round reaching its floor whichever side it is: 1.118, 1.121 and 1.245, and hyperion checked its floor on side B alone; on the second cell 1.048, 1.149 and 1.227, hyperion again; on the third cell 1.074, 1.187 and 1.177, hyperion again; on the fourth cell 1.043, 1.046 and 1.071, titan disjoint, hyperion's floor checks none at the median; on the fifth cell 1.025, 1.064 and 1.098, titan disjoint, side B's own evictions within the fourth cell's ranges, and titan's floor checks 368 against side A's 0.5", test: "shoal-spike-scan/results/o219/lab5-pressed-overhead-report.md", status: met }
      - performance: { text: "On both legs, each host's bursts of returns over a side-round's measured arms (O195's tracer, `ALLOCTRACE=1`) ~~past 100 µs at most a quarter of side A's at the medians~~ none past 500 µs on side B, and past 100 µs at most a quarter of side A's on europa and at most 1.25 and 0.65 of side A's on the Zen1 hosts at 6 GiB and 1350 MiB, at the medians (o219-lab-bursts-<host>, o219-lab-bursts-pressed-<host>), restated at the deploy (2026-12-19) to what cells 4 and 5 measured: 0.000 to 0.240; on the second cell 0.062 to 0.385, past the quarter on titan and hyperion; on the third cell 0.092 to 1.286, titan and hyperion 0.85 to 1.29; on the fourth cell 0.143 to 1.390, titan and hyperion 1.36 and 1.39 at 6 GiB and 0.57 and 0.63 at 1350 MiB; on the fifth cell 0.094 to 1.208, titan and hyperion 1.21 and 1.14 at 6 GiB and 0.60 and 0.57 at 1350 MiB, none past 500 µs on side B", test: "shoal-spike-scan/results/o219/lab5-alloc-report.md", status: met }
      - unit: { text: "Every unit `shoaladm` renders sets `MIMALLOC_PURGE_BUDGET=50` once, in its service before its start, for a node alone, plaintext and colocated", test: "shoaladm/src/deploy/unit.rs::every_unit_spends_its_allocators_purges_from_a_budget", status: met }
      - kind: "unit"
        text: "A whole budget returns a piece of its run's whole rest up to the next huge page whatever the price reads, and tokens short of whole return a whole rest or none, never part of one, so a thread priced past its budget still returns whole 2 MiB pieces (O219's price read)"
        status: "met"
        test: "../libmimalloc-sys/tests/purge_budget.rs::a_thread_priced_past_its_budget_returns_whole_runs"
      - kind: "unit"
        text: "A thread's owed purges paid whole at once return every owed byte, as mimalloc's own purge returns a due segment, whatever is left of its budget, say the bytes returned and leave nothing owed; with nothing owed it returns nothing (the fork's `0d219d5`)"
        status: "met"
        test: "../libmimalloc-sys/tests/purge_budget.rs::paying_whole_returns_everything_owed_at_once"
      - kind: "integration"
        text: "A node past its memory pays what its shard owes before it evicts, a piece a poll, counted under `owed_returns`, `owed_pieces`, `owed_bytes` and `owed_deferrals`; the check that begins a payment puts its eviction off to the next, never two running, so the node still evicts; without a budget nothing is paid nor put off (~~returned whole~~ since the fork's `178cf74`)"
        status: "met"
        test: "shoal/tests/owed_purges.rs::a_node_past_its_memory_pays_what_it_owes_in_pieces_first"
      - kind: "unit"
        text: "A thread's owed purges paid a piece a call return one run a call, of whole units and never past 2 MiB, outside the budget, saying the bytes, until nothing is owed and a call returns nothing (the fork's `178cf74`)"
        status: "met"
        test: "../libmimalloc-sys/tests/purge_budget.rs::paying_a_piece_returns_one_run_to_its_boundary_a_call"
      - performance: { text: "On the cell at 1350 MiB, each host's bursts of returns past 500 µs over a side-round's measured arms at most a third of side A's, and its longest burst under side A's, at the medians (o219-lab5-bursts-500-pressed-<host>, o219-lab5-longest-pressed-<host>): on the fifth cell none past 500 µs but one round's one on hyperion, the longest 0.081, 0.173 and 0.133 of side A's", test: "shoal-spike-scan/results/o219/lab5-pressed-alloc-report.md", status: met }
    performance:
      labels: ["100 ms", "a 50 µs budget"]
      note: "In process on europa (what_a_merge_holds through shoal-spike-scan/results/o219/inproc.sh, four shards, 1 KiB partitions at 256 in flight, a 30 s window), 2026-12-18 at 1fdb7797 with the fork at 996af4d, the performance governor. Medians with each side's range. At a node's 6 GiB, four rounds a side; at 4 GiB, pressed and pressed2 pooled, ten rounds a side. The longest burst is the longest in any round. The o219-lab figures are the lab's reference cell (m23-lab.sh, CELL_ONLY=1, rw50 and insert100, eight side-rounds a leg A B B A A B B A, one build at 7a3c3559, side B the budget through the drop-in, every node traced by ALLOCTRACE=1), 2026-12-18; bursts over a side-round's two measured arms of 120 s, evictions over both arms. The o219-lab2 figures are the lab's second cell, the same at 63329833 with the fork at 51a7662, 2026-12-18 to 19; a return's mean size is over every traced second of the side's rounds on titan and hyperion. The o219-lab3 figures are the third cell, the second again at 9abdad55 with the fork at 5a8e0a6 (a whole run a whole budget), 2026-12-19, eight side-rounds a leg; its slow returns are single returns past 100 µs over every traced second. The o219-lab4 figures are the fourth cell, the third again at 0b79ade5 with the fork at 0d219d5 and the node returning what a shard owes before evicting, 2026-12-19, eight side-rounds a leg; its evictions over both arms are the sum of a round's two arms. The o219-lab5-* figures are the fifth cell, the fourth again at dbdf32d3 with the fork at 178cf74 and the node paying what a shard owes a piece a poll, 2026-12-19, eight side-rounds a leg."
      metrics:
        - name: "bursts of returns past 100 µs a run, 6 GiB"
          key: "purge-bursts-past-100us"
          before: [235, 228, 240]
          after: [2.5, 1, 6]
        - name: "longest burst of returns in any round, µs, 6 GiB"
          key: "purge-longest-burst-us"
          unit: "µs"
          before: 1574
          after: 245
        - name: "bursts of returns past 100 µs a run, 4 GiB"
          key: "purge-bursts-past-100us-pressed"
          before: [347, 292, 400]
          after: [3, 0, 7]
        - name: "partitions evicted for memory a run, 4 GiB"
          key: "evicted-for-memory-pressed"
          before: [2632089, 2138579, 3396479]
          after: [2785157, 2451282, 3263576]
        - name: "inserts a second, 256 in flight, a node's 6 GiB"
          key: "merge-holds-inserts-256"
          better: "higher"
          before: [113536, 109565, 123207]
          after: [115635, 107049, 121248]
        - name: "TLB shootdowns sent a second, 4 GiB"
          key: "tlb-shootdowns-sent-pressed"
          before: [458.1, 366.8, 508.3]
          after: [608.4, 549.1, 682.4]
        - { name: "lab cell, 6 GiB, bursts past 100 µs a side-round, europa", key: "o219-lab-bursts-europa", before: [45, 38, 49], after: [0, 0, 0] }
        - { name: "lab cell, 6 GiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab-bursts-hyperion", before: [253, 244, 261], after: [33.5, 28, 42] }
        - { name: "lab cell, 6 GiB, bursts past 100 µs a side-round, titan", key: "o219-lab-bursts-titan", before: [237.5, 229, 258], after: [37.5, 34, 48] }
        - { name: "lab cell, 1350 MiB, bursts past 100 µs a side-round, europa", key: "o219-lab-bursts-pressed-europa", before: [106, 86, 110], after: [1, 0, 2] }
        - { name: "lab cell, 1350 MiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab-bursts-pressed-hyperion", before: [190.5, 161, 198], after: [35.5, 27, 57] }
        - { name: "lab cell, 1350 MiB, bursts past 100 µs a side-round, titan", key: "o219-lab-bursts-pressed-titan", before: [179, 176, 196], after: [43, 37, 58] }
        - { name: "lab cell, 6 GiB, resident loaded MiB, europa", key: "o219-lab-rss-loaded-europa", unit: "MiB", before: [1864.0, 1788.5, 1914.9], after: [1918.4, 1881.0, 1984.1] }
        - { name: "lab cell, 6 GiB, resident loaded MiB, hyperion", key: "o219-lab-rss-loaded-hyperion", unit: "MiB", before: [1592.4, 1572.8, 1619.4], after: [1773.7, 1758.1, 1795.4] }
        - { name: "lab cell, 6 GiB, resident loaded MiB, titan", key: "o219-lab-rss-loaded-titan", unit: "MiB", before: [1587.9, 1584.5, 1596.5], after: [1773.2, 1757.2, 1790.8] }
        - { name: "lab cell, 1350 MiB, partitions evicted over both arms, europa", key: "o219-lab-evicted-pressed-europa", before: [900766, 894599, 957051], after: [1007146, 918727, 1050642] }
        - { name: "lab cell, 1350 MiB, partitions evicted over both arms, hyperion", key: "o219-lab-evicted-pressed-hyperion", before: [876715, 840318, 916225], after: [983090, 931615, 1011775] }
        - { name: "lab cell, 1350 MiB, partitions evicted over both arms, titan", key: "o219-lab-evicted-pressed-titan", before: [720783, 687995, 789629], after: [897702, 871814, 906256] }
        - { name: "lab cell, 6 GiB, MiB returned a second in insert100, titan", key: "o219-lab-returned-titan", better: "higher", before: [5.8, 5.7, 5.8], after: [3.4, 3.2, 3.8] }
        - { name: "lab cell, 6 GiB, rw50 inserts a second", key: "o219-lab-inserts-rw50", better: "higher", before: [1744.1, 1727.1, 1757.9], after: [1751.2, 1746.3, 1761.5] }
        - { name: "lab cell, 6 GiB, rw50 get p99, ms", key: "o219-lab-get-p99", unit: "ms", before: [0.754, 0.744, 0.788], after: [0.79, 0.738, 0.822] }
        - { name: "lab cell 2, 6 GiB, bursts past 100 µs a side-round, europa", key: "o219-lab2-bursts-europa", before: [48, 45, 51], after: [3, 1, 6] }
        - { name: "lab cell 2, 6 GiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab2-bursts-hyperion", before: [250, 220, 262], after: [79, 72, 96] }
        - { name: "lab cell 2, 6 GiB, bursts past 100 µs a side-round, titan", key: "o219-lab2-bursts-titan", before: [245.5, 233, 263], after: [74, 68, 87] }
        - { name: "lab cell 2, 1350 MiB, bursts past 100 µs a side-round, europa", key: "o219-lab2-bursts-pressed-europa", before: [109, 103, 123], after: [9.5, 9, 10] }
        - { name: "lab cell 2, 1350 MiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab2-bursts-pressed-hyperion", before: [193.5, 182, 200], after: [60, 50, 70] }
        - { name: "lab cell 2, 1350 MiB, bursts past 100 µs a side-round, titan", key: "o219-lab2-bursts-pressed-titan", before: [162.5, 147, 175], after: [62.5, 58, 83] }
        - { name: "lab cell 2, 6 GiB, resident loaded MiB, europa", key: "o219-lab2-rss-loaded-europa", unit: "MiB", before: [1861.4, 1802.8, 1870.4], after: [1910.2, 1895, 2011.9] }
        - { name: "lab cell 2, 6 GiB, resident loaded MiB, hyperion", key: "o219-lab2-rss-loaded-hyperion", unit: "MiB", before: [1583.5, 1572, 1608.3], after: [1799.8, 1778.8, 1813.4] }
        - { name: "lab cell 2, 6 GiB, resident loaded MiB, titan", key: "o219-lab2-rss-loaded-titan", unit: "MiB", before: [1583.5, 1572.3, 1598], after: [1792.5, 1764.5, 1802.9] }
        - { name: "lab cell 2, 1350 MiB, partitions evicted over both arms, europa", key: "o219-lab2-evicted-pressed-europa", before: [946928, 923628, 968222], after: [992610, 907183, 1028375] }
        - { name: "lab cell 2, 1350 MiB, partitions evicted over both arms, hyperion", key: "o219-lab2-evicted-pressed-hyperion", before: [872334, 851193, 918967], after: [1002714, 913530, 1032295] }
        - { name: "lab cell 2, 1350 MiB, partitions evicted over both arms, titan", key: "o219-lab2-evicted-pressed-titan", before: [738210, 729004, 776762], after: [905936, 851149, 934312] }
        - { name: "lab cell 2, 6 GiB, MiB returned a second in insert100, titan", key: "o219-lab2-returned-titan", better: "higher", before: [5.9, 5.8, 6.2], after: [3.6, 3.1, 3.6] }
        - { name: "lab cell 2, 6 GiB, a Zen1 return's mean size over every traced second, KiB", key: "o219-lab2-return-kib-zen1", unit: "KiB", better: "higher", before: 451, after: 246 }
        - { name: "lab cell 2, 6 GiB, rw50 inserts a second", key: "o219-lab2-inserts-rw50", better: "higher", before: [1762.5, 1748.3, 1765.2], after: [1766, 1751.9, 1781.3] }
        - { name: "lab cell 2, 6 GiB, rw50 get p99, ms", key: "o219-lab2-get-p99", unit: "ms", before: [0.752, 0.739, 0.788], after: [0.773, 0.746, 0.803] }
        - { name: "lab cell 3, 6 GiB, bursts past 100 µs a side-round, europa", key: "o219-lab3-bursts-europa", before: [47.5, 42, 61], after: [5.5, 4, 8] }
        - { name: "lab cell 3, 6 GiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab3-bursts-hyperion", before: [231, 206, 244], after: [297, 269, 335] }
        - { name: "lab cell 3, 6 GiB, bursts past 100 µs a side-round, titan", key: "o219-lab3-bursts-titan", before: [239.5, 218, 246], after: [284.5, 236, 334] }
        - { name: "lab cell 3, 1350 MiB, bursts past 100 µs a side-round, europa", key: "o219-lab3-bursts-pressed-europa", before: [119.5, 93, 129], after: [11, 9, 18] }
        - { name: "lab cell 3, 1350 MiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab3-bursts-pressed-hyperion", before: [171, 163, 200], after: [157, 125, 170] }
        - { name: "lab cell 3, 1350 MiB, bursts past 100 µs a side-round, titan", key: "o219-lab3-bursts-pressed-titan", before: [171, 146, 186], after: [146, 135, 176] }
        - { name: "lab cell 3, 6 GiB, longest burst, µs, hyperion", key: "o219-lab3-longest-hyperion", unit: "µs", before: [4799.5, 3771, 5860], after: [454, 302, 464] }
        - { name: "lab cell 3, 6 GiB, longest burst, µs, titan", key: "o219-lab3-longest-titan", unit: "µs", before: [5473.5, 3737, 7029], after: [491.5, 307, 661] }
        - { name: "lab cell 3, 6 GiB, resident loaded, MiB, europa", key: "o219-lab3-rss-loaded-europa", unit: "MiB", before: [1866.2, 1743.2, 1906.4], after: [1945, 1832.2, 2042.1] }
        - { name: "lab cell 3, 6 GiB, resident loaded, MiB, hyperion", key: "o219-lab3-rss-loaded-hyperion", unit: "MiB", before: [1588.5, 1582, 1592.5], after: [1659.1, 1623.4, 1660.2] }
        - { name: "lab cell 3, 6 GiB, resident loaded, MiB, titan", key: "o219-lab3-rss-loaded-titan", unit: "MiB", before: [1584.1, 1577.4, 1608.5], after: [1677.8, 1668.5, 1707.4] }
        - { name: "lab cell 3, 1350 MiB, partitions evicted over both arms, europa", key: "o219-lab3-evicted-pressed-europa", before: [946097, 898313, 1002860], after: [1015641, 873358, 1072632] }
        - { name: "lab cell 3, 1350 MiB, partitions evicted over both arms, hyperion", key: "o219-lab3-evicted-pressed-hyperion", before: [851254, 821278, 868040], after: [1010520, 964556, 1030547] }
        - { name: "lab cell 3, 1350 MiB, partitions evicted over both arms, titan", key: "o219-lab3-evicted-pressed-titan", before: [755056, 691913, 764586], after: [888746, 859128, 937365] }
        - { name: "lab cell 3, 6 GiB, a Zen1 return, KiB, every traced second", key: "o219-lab3-return-kib-zen1", unit: "KiB", before: 436, after: 394 }
        - { name: "lab cell 3, 6 GiB, Zen1 single returns past 100 µs, % of returns", key: "o219-lab3-slow-returns-zen1", unit: "%", before: 1, after: 5.6 }
        - { name: "lab cell 3, 6 GiB, insert100 inserts a second", key: "o219-lab3-inserts-insert100", better: "higher", before: [1768, 1749.2, 1779.5], after: [1779.8, 1761.2, 1799.1] }
        - { name: "lab cell 3, 6 GiB, rw50 get p99, ms", key: "o219-lab3-get-p99", unit: "ms", before: [0.788, 0.734, 0.795], after: [0.766, 0.754, 0.812] }
        - { name: "lab cell 4, 6 GiB, bursts past 100 µs a side-round, europa", key: "o219-lab4-bursts-europa", before: [49, 44, 51], after: [7, 2, 10] }
        - { name: "lab cell 4, 6 GiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab4-bursts-hyperion", before: [236, 214, 250], after: [322, 269, 344] }
        - { name: "lab cell 4, 6 GiB, bursts past 100 µs a side-round, titan", key: "o219-lab4-bursts-titan", before: [250, 239, 258], after: [347.5, 277, 394] }
        - { name: "lab cell 4, 1350 MiB, bursts past 100 µs a side-round, europa", key: "o219-lab4-bursts-pressed-europa", before: [111, 96, 119], after: [33.5, 33, 45] }
        - { name: "lab cell 4, 1350 MiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab4-bursts-pressed-hyperion", before: [185.5, 179, 206], after: [105.5, 99, 123] }
        - { name: "lab cell 4, 1350 MiB, bursts past 100 µs a side-round, titan", key: "o219-lab4-bursts-pressed-titan", before: [150.5, 147, 169], after: [94.5, 80, 128] }
        - { name: "lab cell 4, 1350 MiB, longest burst, µs, europa", key: "o219-lab4-longest-pressed-europa", unit: "µs", before: [1530.5, 1410, 1757], after: [1818, 1241, 2135] }
        - { name: "lab cell 4, 1350 MiB, longest burst, µs, hyperion", key: "o219-lab4-longest-pressed-hyperion", unit: "µs", before: [2415.5, 2187, 3148], after: [3184.5, 2854, 3654] }
        - { name: "lab cell 4, 1350 MiB, longest burst, µs, titan", key: "o219-lab4-longest-pressed-titan", unit: "µs", before: [2691.5, 1806, 3590], after: [3762.5, 2789, 5694] }
        - { name: "lab cell 4, 6 GiB, resident loaded, MiB, europa", key: "o219-lab4-rss-loaded-europa", unit: "MiB", before: [1818.6, 1805.5, 1840.6], after: [1907, 1785.7, 2000.3] }
        - { name: "lab cell 4, 6 GiB, resident loaded, MiB, hyperion", key: "o219-lab4-rss-loaded-hyperion", unit: "MiB", before: [1593.1, 1587, 1607.1], after: [1629.8, 1609.1, 1639.6] }
        - { name: "lab cell 4, 6 GiB, resident loaded, MiB, titan", key: "o219-lab4-rss-loaded-titan", unit: "MiB", before: [1584, 1571.7, 1597], after: [1644.1, 1623.2, 1658.7] }
        - { name: "lab cell 4, 1350 MiB, partitions evicted over both arms, europa", key: "o219-lab4-evicted-pressed-europa", before: [940524, 907184, 983775], after: [980537, 943432, 1005615] }
        - { name: "lab cell 4, 1350 MiB, partitions evicted over both arms, hyperion", key: "o219-lab4-evicted-pressed-hyperion", before: [881672, 809875, 956813], after: [922198, 823698, 1030945] }
        - { name: "lab cell 4, 1350 MiB, partitions evicted over both arms, titan", key: "o219-lab4-evicted-pressed-titan", before: [744128, 673900, 764775], after: [796852, 780989, 841333] }
        - { name: "lab cell 4, 6 GiB, insert100 inserts a second", key: "o219-lab4-inserts-insert100", better: "higher", before: [1774.2, 1769.3, 1782.3], after: [1775.9, 1751.3, 1802.4] }
        - { name: "lab cell 4, 1350 MiB, rw50 get p99, ms", key: "o219-lab4-get-p99-pressed", unit: "ms", before: [4.217, 3.959, 4.471], after: [4.297, 3.929, 4.723] }
        - { name: "lab cell 5, 6 GiB, bursts past 100 µs a side-round, europa", key: "o219-lab5-bursts-europa", before: [57.5, 47, 59], after: [6, 1, 7] }
        - { name: "lab cell 5, 6 GiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab5-bursts-hyperion", before: [238, 203, 254], after: [272, 232, 324] }
        - { name: "lab cell 5, 6 GiB, bursts past 100 µs a side-round, titan", key: "o219-lab5-bursts-titan", before: [235.5, 223, 251], after: [284.5, 249, 296] }
        - { name: "lab cell 5, 1350 MiB, bursts past 100 µs a side-round, europa", key: "o219-lab5-bursts-pressed-europa", before: [106.5, 90, 117], after: [10, 7, 12] }
        - { name: "lab cell 5, 1350 MiB, bursts past 100 µs a side-round, hyperion", key: "o219-lab5-bursts-pressed-hyperion", before: [197.5, 176, 201], after: [111.5, 106, 115] }
        - { name: "lab cell 5, 1350 MiB, bursts past 100 µs a side-round, titan", key: "o219-lab5-bursts-pressed-titan", before: [174.5, 157, 197], after: [105, 97, 118] }
        - { name: "lab cell 5, 1350 MiB, bursts past 500 µs a side-round, europa", key: "o219-lab5-bursts-500-pressed-europa", before: [45, 35, 48], after: [0, 0, 0] }
        - { name: "lab cell 5, 1350 MiB, bursts past 500 µs a side-round, hyperion", key: "o219-lab5-bursts-500-pressed-hyperion", before: [58.5, 57, 64], after: [0, 0, 1] }
        - { name: "lab cell 5, 1350 MiB, bursts past 500 µs a side-round, titan", key: "o219-lab5-bursts-500-pressed-titan", before: [56.5, 50, 59], after: [0, 0, 0] }
        - { name: "lab cell 5, 1350 MiB, longest burst, µs, europa", key: "o219-lab5-longest-pressed-europa", unit: "µs", before: [1780.5, 1312, 2626], after: [144.5, 129, 158] }
        - { name: "lab cell 5, 1350 MiB, longest burst, µs, hyperion", key: "o219-lab5-longest-pressed-hyperion", unit: "µs", before: [2350, 2083, 2857], after: [406, 319, 605] }
        - { name: "lab cell 5, 1350 MiB, longest burst, µs, titan", key: "o219-lab5-longest-pressed-titan", unit: "µs", before: [3123.5, 2857, 4324], after: [416, 356, 474] }
        - { name: "lab cell 5, 6 GiB, resident loaded, MiB, europa", key: "o219-lab5-rss-loaded-europa", unit: "MiB", before: [1871.8, 1815.1, 1934.6], after: [1910.7, 1874.6, 1940.7] }
        - { name: "lab cell 5, 6 GiB, resident loaded, MiB, hyperion", key: "o219-lab5-rss-loaded-hyperion", unit: "MiB", before: [1581.7, 1572.9, 1585.2], after: [1669.3, 1649.6, 1706.9] }
        - { name: "lab cell 5, 6 GiB, resident loaded, MiB, titan", key: "o219-lab5-rss-loaded-titan", unit: "MiB", before: [1591.1, 1568.7, 1617], after: [1676, 1664.9, 1692.3] }
        - { name: "lab cell 5, 1350 MiB, partitions evicted over both arms, europa", key: "o219-lab5-evicted-pressed-europa", before: [951328, 899654, 987620], after: [974806, 908860, 1022483] }
        - { name: "lab cell 5, 1350 MiB, partitions evicted over both arms, hyperion", key: "o219-lab5-evicted-pressed-hyperion", before: [891379, 767423, 938360], after: [948812, 890104, 956079] }
        - { name: "lab cell 5, 1350 MiB, partitions evicted over both arms, titan", key: "o219-lab5-evicted-pressed-titan", before: [728756, 687536, 762444], after: [799984, 785046, 834328] }
        - { name: "lab cell 5, 6 GiB, insert100 inserts a second", key: "o219-lab5-inserts-insert100", better: "higher", before: [1754.4, 1739.8, 1768], after: [1766.8, 1750.7, 1778.5] }
        - { name: "lab cell 5, 1350 MiB, rw50 get p99, ms", key: "o219-lab5-get-p99-pressed", unit: "ms", before: [4.531, 3.725, 5.047], after: [4.475, 4.239, 4.903] }
  - id: "O222"
    title: "O222 One step of each hand-off holds a Zen1 shard's loop past a quarter of a millisecond"
    status: done
    optional: true
    helps: ["O200"]
    docs: ["../../../appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond"]
    description:
      why: "Since O200 a hand-off holds a Zen1 shard's loop in steps of about 50 µs, but about one step of each hand-off takes far longer, 7 of 1,280 past 256 µs, whatever the step's size, so O200's target is unmet on Zen1."
      what: "Each table's frame list comes from room its shard's thread keeps between hand-offs, so no step faults a huge page in for it, and no step of a hand-off holds a Zen1 shard's loop past 128 µs in the cell's measured windows."
      details: "Found by O200's lab A/B (2026-12-12, `shoal-spike-scan/results/o200/report.md`): 30 steps past 256 µs over the Zen1 hosts' 40 hand-offs at 4,096 entries a step, 33 past 128 µs over 40 at 1,024. Attributed on the lab (2026-12-21, two side-rounds of the cell alone traced by `o222-faults.bt`): every hand-off step past 256 µs on titan and hyperion, 29 of 29, held one 2 MiB page's fault, 28 of them where the step first pushed into a region of the table's fresh frame list; the page's allocation, zeroed by `init_on_alloc`, took 170 to 331 µs, with no compaction or reclaim. Built, the user's choice of lever, as `wal::kept::FrameList`: a list taken from room its shard's thread keeps, at most four lists and 4 MiB, given back emptied when its compactor lets it go on the same thread, and held shared by its compaction job (`HandedFrames`). A shard's first hand-off after its start still faults its lists in; touching them at the start was not taken. Record: `shoal-spike-scan/results/o222/report.md`."
    acceptance:
      - feature: { text: "A step's minor faults and huge-page faults are counted beside its hold on the lab, and the slow step of each hand-off is attributed or another cause named", test: "shoal-spike-scan/results/o222/report.py", status: met }
      - perf: { text: "No step of a hand-off holds a Zen1 shard's loop past a quarter of a millisecond: `step:handoff`'s steps past 256 µs are none on titan and hyperion over four rounds of the cell's `loop-profile` A/B (handoff-hold-top-us)", metric: handoff-hold-top-us, at-most: 256 }
    performance:
      labels: ["A fresh list each hand-off", "A list its shard keeps"]
      note: "The cell alone on the `m23` side cluster (2026-12-21), eight side-rounds A B B A A B B A of `loop-profile` builds with `FAULTTRACE=1`, A at `f3eb9350` (the tree since O200 with O222's instrument) and B at `6bc2a096`; titan and hyperion (Zen1, 7.0.0-48) and europa at `performance`. Each mean is over `rw50`'s and `read100`'s measured windows, the median of a side's four rounds with their range, every shard of a member summed; titan's and europa's ranges are disjoint, hyperion's overlap. The top bucket is the longest `step:handoff` hold of any round on titan and hyperion, 640 steps a host a side. A shard's first hand-off after its start, before the measured windows, still faults its lists in (28 of B's steps over four rounds). The cell's reads and inserts do not separate. Record: `shoal-spike-scan/results/o222/report.md`."
      metrics:
        - name: The longest hand-off step on a Zen1 shard, its top bucket (µs)
          key: handoff-hold-top-us
          unit: µs
          better: lower
          before: 512
          after: 128
        - name: Hand-off steps past 256 µs, titan and hyperion over four rounds
          key: handoff-steps-past-256
          unit: steps
          better: lower
          before: 15
          after: 0
        - name: Hand-off steps that faulted, titan and hyperion over four rounds
          key: handoff-faulted-steps
          unit: steps
          better: lower
          before: 348
          after: 2
        - name: The hand-off's step on a Zen1 shard, titan (µs)
          key: handoff-hold-us
          unit: µs
          better: lower
          before: [45.3, 44.0, 51.5]
          after: [35.1, 34.9, 40.9]
        - name: The hand-off's step on a Zen1 shard, hyperion (µs)
          key: handoff-hold-us-hyperion
          unit: µs
          better: lower
          before: [45.4, 36.5, 52.8]
          after: [36.0, 33.6, 38.2]
        - name: The hand-off's step, europa (µs)
          key: handoff-hold-us-europa
          unit: µs
          better: lower
          before: [28.8, 27.3, 29.9]
          after: [23.1, 22.7, 23.3]
  - id: "O223"
    title: "O223 A client page's cut and its look, and a chunk's rows and its serialize, share one poll"
    status: "done"
    optional: true
    needs: ["O224"]
    docs: ["../../../appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll"]
    description:
      why: "A client page's merge cuts a record (~60 µs) and looks at the piece (~46 µs) with no step between, and a task serializes a chunk (~80 µs) right after its rows, so each poll passes 100 µs though no part does."
      what: "~~A scan page offers a step between its cut and its look and before a chunk's serialize, so a poll O224 ends by its clock never holds two of these parts together.~~ A client page that cuts a partition inside its records takes a step between its cut and its look that reads its clock, so a poll O224 ends by its clock never holds both; a chunk takes no step of its own, since the row step before it reads the clock already."
      details: "Found by I471's attribution (2026-12-12): 432 to 480 merge polls past 100 µs a run in 516 client pages held most by fit, 10 to 61 task polls held most by chunk. A step yields only when a preemption is due, so alone it ~~changes~~ changed nothing until O224. Taken up apart from I471 with the user. Since O224 (2026-12-22, its budget at 40 µs, six runs of `page_holds`): 194 to 679 client merge polls a run past 100 µs, every one held most by fit with the look behind it, 168 to 579 with a get across their end, and a task's none or one, a chunk's serialize alone at 102 to 105 µs. So it carries O224's first criterion, moved here from O224 since the walk's long polls O225 was filed for end at O224's budget on europa. Built at accb3f7a (2026-12-22): `Steps::between`, a step that reads its clock every time where an offer reads it once in sixteen, taken in `split_archived` once a window is read and cut and before its records are looked at. No step before a chunk, decided with the user before the code: the row loop's step that crosses 64 KiB falls on the row that fills a chunk. Measured in process ([the record](../../../../../shoal-spike-scan/results/o223/README.md), eight runs alternating a build at e0ff7dec and one at accb3f7a): no client merge poll passed 100 µs, the longest 82 to 86 µs; what is left of both criteria is one or two task polls a run held by a chunk alone, 97 to 129 µs of it with about a chunk root's pages faulted fresh, every one with a get across its end. So both are unmet and carried by O244, as decided with the user before the runs. Every get's p99 beside the pages rose from 87.5 to 94.5 µs, the ranges apart, inside W7's read clause; a page's cpu did not move."
    acceptance:
      - kind: "performance"
        text: "In page_holds' client path no merge poll held most by fit and no task poll held most by chunk passes 100 µs (client-long-polls)"
        metric: "client-long-polls"
        at-most: 0
        test: "shoal/tests/page_holds.rs::what_a_large_partitions_page_holds_its_shard_for"
      - kind: "performance"
        text: "Beside back-to-back pages of a 64 MiB partition on a core of its own (page_holds), no merge or task poll past 100 µs has a get in flight across its end, O224's budget on (scan-long-polls-with-a-get)"
        metric: "scan-long-polls-with-a-get"
        at-most: 0
        test: "shoal/tests/page_holds.rs::what_a_large_partitions_page_holds_its_shard_for"
    performance:
      labels: ["before O223 (e0ff7dec, O224 at 40 µs)", "O223 (accb3f7a, O224 at 40 µs)"]
      note: "In process on europa (2026-12-22): page_holds with PAGE_HOLD_PATHS=client, one archived 64 MiB partition in records of 1 MiB, the shard on cpu 8 alone, the harness on cpus 9 to 14, storage on the Optane, mimalloc at a purge delay of 100 ms, governor powersave; a release build at e0ff7dec and one at accb3f7a, each from its own tree, both at the default poll budget of 40 µs, eight runs A B B A B A A B; medians and ranges of four runs a side (shoal-spike-scan/results/o223/README.md and page-holds.md)."
      metrics:
        - name: "client pages' merge polls past 100 µs, a run (page_holds)"
          key: "client-long-merge-polls"
          better: "lower"
          before: [302, 211, 569]
          after: [0, 0, 0]
        - name: "client pages' polls past 100 µs held most by fit or by chunk, a run (page_holds)"
          key: "client-long-polls"
          better: "lower"
          before: [249.5, 182, 478]
          after: [1.5, 1, 2]
        - name: "client pages' merge and task polls past 100 µs with a get in flight across their end, a run (page_holds)"
          key: "scan-long-polls-with-a-get"
          better: "lower"
          before: [223, 182, 485]
          after: [1.5, 1, 2]
        - name: "client pages' longest merge poll, µs (page_holds)"
          key: "client-longest-merge-poll"
          better: "lower"
          before: [147, 139, 152]
          after: [83, 82, 86]
        - name: "every get's p99 beside client pages, µs (page_holds)"
          key: "client-get-p99-beside-pages"
          better: "lower"
          before: [87.5, 83, 93]
          after: [94.5, 94, 98]
        - name: "a client page's cost on its shard's cpu, µs (page_holds)"
          key: "client-page-cpu-us"
          better: "lower"
          before: [10486, 10032, 10778]
          after: [10501, 10219, 10786]
  - id: "O224"
    title: "O224 A scan's poll ends only at its queue's preempt timer, which a get's arrival cannot cut short"
    status: "done"
    optional: true
    docs: ["../../../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short"]
    description:
      why: "A get's socket readiness lands on glommio's main ring and never preempts, so a scan poll runs to its first step after the 100 µs timer; 92 to 99.5% of item 471's long polls had a get waiting through nearly all of one."
      what: "A scan step ends its poll by its own clock once its shard's last io poll is `scans.poll_budget` (40 µs) past, so a get waiting on a scan's poll waits no more than that budget and an item; a driver's steps keep the timer alone."
      details: "Found by I471's attribution (2026-12-12, `page_holds` on europa). ~~The likely shape~~ Built at 22e9d4c6 with the glommio fork's ff55577: a preempt request that `need_preempt` honours until the next io poll, asked by `glommio::yield_if_past` from a scan step (`Steps::scan`) once the last io poll is the budget past, at every 64 KiB and every sixteenth offer; `scans.poll_budget` sets it, `null` for the timer alone. Rejected beside it: the scan queue's goal under 100 µs (every queue preempted sooner while a scan runs, O192's cost), and socket reads on the latency ring. Taken up apart from I471 with the user. Measured (shoal-spike-scan/results/o224/README.md): a walk page's long polls, each two looks of about 58 µs and not one, end at the budget; a client page's long polls with a get fell by three quarters, the rest a page's cut and look in one poll; every get's p99 beside client pages rose from 70 to 96 µs, inside W7's read clause. On the lab every member's long scan polls fell and neither a scan's rate nor the cell moved; 20 µs measured as 40 did, so 40 µs stays by the rule written before the rounds. Criterion 1 is unmet, as decided with the user before the runs, and carried by O223, whose cut and look are what is left. Found on the way: O242 (a get waits for two polls) and O243 (a small-row scan's long merge polls rose)."
    acceptance:
      - kind: "performance"
        text: "Beside back-to-back pages of a 64 MiB partition on a core of its own (page_holds), no merge or task poll past 100 µs has a get in flight across its end once O223 and O225 shorten its items (scan-long-polls-with-a-get)"
        metric: "scan-long-polls-with-a-get"
        at-most: 0
      - kind: "performance"
        text: "A full scan's own rate beside the cell on the lab falls no more than a few percent (scan-rate): Big's whole scan beside the cell no more than 3% longer than at the timer alone's median"
        metric: "scan-rate"
        at-most: 27.3
    performance:
      labels: ["the timer alone (poll_budget: null)", "poll_budget 40 µs"]
      note: "In process on europa at 22e9d4c6 (2026-12-22): page_holds, the shard on cpu 8 alone, the harness on cpus 9 to 14, storage on the Optane, governor powersave, four runs alternating the timer alone and 40 µs in one binary; medians and ranges a run. On the lab the same day: m23-lab.sh with BIG_ONLY=1 AB_SIDES=1, one znver1 build at 22e9d4c6 for every side, twelve rounds A B C C B A A B C C B A, A at poll_budget null, B at 40 µs and C at 20 µs, which measured as B and is not charted (shoal-spike-scan/results/o224/README.md); medians and ranges of four rounds."
      metrics:
        - name: "client pages: merge and task polls past 100 µs with a get in flight across their end, a run (page_holds)"
          key: "scan-long-polls-with-a-get"
          better: "lower"
          before: [705, 675, 712]
          after: [173, 168, 579]
        - name: "walk pages: merge polls past 100 µs with a get in flight across their end, a run (page_holds)"
          key: "walk-long-polls-with-a-get"
          better: "lower"
          before: [1258, 1257, 1260]
          after: [0, 0, 0]
        - name: "every get's p99 beside client pages, µs (page_holds)"
          key: "client-get-p99-beside-pages"
          better: "lower"
          before: [70, 70, 71]
          after: [96, 87, 98]
        - name: "Big's whole scan beside the cell on the lab, s"
          key: "scan-rate"
          better: "lower"
          before: [26.55, 25.8, 27.5]
          after: [26.55, 25.7, 26.7]
        - name: "Big alone on the lab, partitions a second over its arm"
          key: "big-alone-partitions-a-second"
          better: "higher"
          before: [150600, 149600, 153600]
          after: [151700, 150100, 152200]
        - name: "the cell's read p99 beside the scan on the lab, ms"
          key: "cell-read-p99-beside-scan"
          better: "lower"
          before: [3.04, 2.845, 3.177]
          after: [2.877, 2.843, 2.953]
        - name: "titan's task polls past 100 µs a 10,000, Big alone on the lab"
          key: "zen1-scan-task-polls-past-100us"
          better: "lower"
          before: [5740, 5628, 5848]
          after: [770, 676, 835]
  - id: "O225"
    title: "O225 A 1 MiB record's look holds its shard about 120 µs in one step"
    status: "done"
    optional: true
    needs: ["O224"]
    docs: ["../../../appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step"]
    description:
      why: "A record's look validates a whole 1 MiB record and counts its live rows in one call, about 58 µs on europa and 221 µs on a Zen1 core, which passes W7's 100 µs step by itself there; europa's long walk polls were two looks each, which O224's budget ends at one."
      what: "~~A record's look holds its shard under 100 µs, by a smaller default record bound or by not validating a record its reader verified by checksum, chosen with the user first.~~ ~~A record's look on the scan path holds its shard under 100 µs, by not validating a record its reader verified by checksum, so a look is its count of live rows; a get still validates what it reads.~~ A walk reads a record its read verified against its format 2 checksum with no validation, so a look is its count of live rows; gets, cuts and format 1 records still validate."
      details: "Found by I471's attribution (2026-12-12): 503 to 504 merge polls past 100 µs in 12 walk pages of a 64 MiB partition, ~~about 100 µs of each look its rkyv validation~~ read then as one look each. Corrected by O224's runs (2026-12-22): each was two looks of about 58 µs, and with O224's budget at 40 µs none passed 100 µs on europa, so it waited on a Zen1 look measured. Measured at `fc1fb7fc` (2026-12-22, `page_holds` in process on titan, four runs, [the record](../../../../../shoal-spike-scan/results/o225/README.md)): a 1 MiB look took about 221 µs on titan, 201 of it validation, so every record a page read was a merge poll past 100 µs at either budget, 2,436 a run. The user chose (2026-12-22) to skip validation of a checksum-verified record on the scan path, with no switch, over a 256 KiB bound, a check in steps by hand, or leaving it open. Applied at `4f3ef30f`: the archive map's shared reads make a format 2 record `RecordBytes::verified`, and its first look keeps it as its type with no validation (`Kept::verified`). Building it found that an archive pass wrote a format 1 record under a fresh checksum unvalidated, which a walk would then trust; the pass now holds such a record to its type first (`decodes_as`), reproduced by `a_pass_holds_a_record_from_before_checksums_to_its_type`. F4's invariant 6 is amended: every checksum must cover bytes the engine serialized or validated. Found on the way: O245 (titan's client page cut alone passes 100 µs 1 to 4 times a run) and I503 (a standalone node never judges the row types its archives were written as). On europa's client path at the timer alone, task polls held by a chunk rose from 20 a run to 82, added to O244."
    acceptance:
      - kind: "performance"
        text: "On a Zen1 host, in page_holds' walk path no merge poll held most by a record's look (`look` or its `validate`) passes 100 µs (walk-long-polls)"
        metric: "walk-long-polls"
        at-most: 0
    performance:
      labels: ["fc1fb7fc", "4f3ef30f"]
      note: "`page_holds::what_a_large_partitions_page_holds_its_shard_for` in process, a standalone node of one shard, one archived 64 MiB partition in 85 records of 1 MiB, its pages back to back for 8 s beside a resident cell's gets on the same shard, mimalloc at a purge delay of 100 ms. titan (Zen1): `host.sh` with `BINS=before,after`, both built for znver1 with one codegen unit, the shard on cpu 4 alone, the harness under `taskset -c 6,7`, storage on /xfs, its tmdb node, timers and governor held (performance) and put back, four rounds, each running both binaries in an order reversed on even rounds, 2026-12-22. europa: `europa.sh`, native builds of the same commits, the shard on cpu 8, the harness under `taskset -c 9-14`, the Optane, powersave and its tmdb node running as O224's runs, four rounds the same way. Every figure is [median, lo, hi] of the four runs a side, at the default poll budget of 40 µs unless it names the timer alone. Runs in ../shoal-benchmarks/shoal-spike-scan/results/o225/titan-fix and europa-fix."
      metrics:
        - name: "titan, walk: merge polls past 100 µs held most by a record's look, a run"
          key: "walk-long-polls"
          better: "lower"
          before: [2436, 2436, 2436]
          after: [0, 0, 0]
        - name: "titan, walk: the longest merge poll"
          key: "walk-longest-merge-poll-us"
          unit: "µs"
          better: "lower"
          before: [315, 298, 367]
          after: [90, 85, 91]
        - name: "titan, walk: every get beside the pages, p99"
          key: "walk-get-p99-beside-pages"
          unit: "µs"
          better: "lower"
          before: [491, 486, 492]
          after: [163, 161, 165]
        - name: "titan, walk: a page's cost on its shard's cpu"
          key: "walk-page-cpu-ms"
          unit: "ms"
          better: "lower"
          before: [239.7, 239.1, 239.9]
          after: [229.8, 221.9, 231.4]
        - name: "titan, walk at the timer alone: a long merge poll's validation"
          key: "zen1-validate-us"
          unit: "µs"
          better: "lower"
          before: [202, 202, 203]
          after: [0, 0, 0]
        - name: "titan, client: merge polls past 100 µs held most by a record's look, a run"
          key: "client-look-long-polls"
          better: "lower"
          before: [376, 168, 588]
          after: [0, 0, 0]
        - name: "europa, walk at the timer alone: merge polls past 100 µs, a run"
          key: "europa-walk-long-polls-timer"
          better: "lower"
          before: [1297, 1293, 1299]
          after: [720, 696, 744]
        - name: "europa, client at the timer alone: task polls past 100 µs held most by a chunk, a run"
          key: "europa-client-chunk-polls-timer"
          better: "lower"
          before: [20, 9, 30]
          after: [82, 36, 104]

  - id: "O242"
    title: "O242 A queue woken while another runs waits for that queue's next poll"
    optional: true
    docs: ["../../../appendix/optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll"]
    description:
      why: "glommio gives a queue that wakes the busy queue's vruntime plus one, so a get reaped at an io poll while a scan runs waits for the scan queue's next whole poll: item 471's two polls a get, halved but not ended by O224's budget."
      what: "A get's queue woken while a scan runs is chosen before the scan queue's next poll, so a get waits for the rest of one poll, with what that costs a scan's share measured."
      details: "Found by O224's in-process runs (2026-12-22), established by reading `ExecutorQueues::maybe_activate` in the glommio fork: beside a walk page at the timer alone 650 to 656 gets were in flight across the ends of 1,257 to 1,260 long polls, 258 to 263 µs at the median. A woken queue given the least vruntime less one, or a bounded credit as CFS gives a sleeper, runs at the next pick; but a queue woken often would then take a busy queue's turns at every wake, on every shard and every queue, so it is a decision with the user first."
    acceptance:
      - perf: "Beside back-to-back client pages of a 64 MiB partition (page_holds), a get across a long poll's end is across one, every get's p99 beside the pages is no higher than at the timer alone, and the pages' rate falls no more than a few percent (gets-across-two-polls)"
  - id: "O243"
    title: "O243 A small-row scan's long merge polls rise about a tenth under O224's budget"
    optional: true
    needs: ["O224"]
    docs: ["../../../appendix/optimizations.md#o243-a-small-row-scans-long-merge-polls-rise-about-a-tenth-under-o224s-budget"]
    description:
      why: "Under O224's budget a Keyword scan's merge polls past 100 µs rose about a tenth on europa and hyperion, every range apart, while its task polls past 100 µs fell by nine tenths; what holds them is not attributed."
      what: "What holds a small-row page's merge poll past 100 µs under the budget is known by its parts, and there are no more of them than at the timer alone."
      details: "Found by O224's lab rounds (2026-12-22, shoal-spike-scan/results/o224/README.md): europa's 405 to 409 a 10,000 at the timer alone against 450 to 472 at 40 µs, hyperion's 1,521 to 1,753 against 1,832 to 1,890; titan's overlapped. Keyword's rate and its cpu a partition did not move. Attributing it takes `page_holds` beside pages of small partitions with `faults::record_long_polls`."
    acceptance:
      - perf: "On the lab, Keyword alone's merge polls past 100 µs a 10,000 are no higher on any member at O224's budget than at the timer alone (keyword-long-merge-polls)"
  - id: "O244"
    title: "O244 A chunk's serialize alone holds a scan's task past 100 µs, about once a run"
    optional: true
    docs: ["../../../appendix/optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run"]
    description:
      why: "Beside client pages at O224's budget, one or two task polls a run pass 100 µs held by a chunk's draw, serialize and place alone, 97 to 129 µs, each with a get waiting across its end."
      what: "A scan page's chunk holds its task's poll under 100 µs, so no task poll past 100 µs has a get waiting across its end."
      details: "Found by O223's in-process runs (2026-12-22, `page_holds` on europa, [the record](../../../../../shoal-spike-scan/results/o223/README.md)), both before O223's step and with it. A run's one such poll took 18 or 19 page faults, and two of them 71 or 72 between them; 19 pages are 76 KiB, about a chunk root's for 64 KiB of rows, so such a chunk is likely one whose root was made in memory the allocator had purged. Not established: a poll under 100 µs is not recorded, and no chunk's faults are counted apart. A step before it ends nothing, since the poll is the chunk. Carries O223's criteria, which these polls alone left unmet, as decided with the user before the runs. Since O225 (2026-12-22, its before and after, [the record](../../../../../shoal-spike-scan/results/o225/README.md#the-fix-before-and-after)): at 40 µs one such poll a run is left on titan and 0 or 1 on europa, as before it. With the scan queue's timer alone europa's rose from 20 a run [9, 30] to 82 [36, 104], disjoint, while titan's did not move (818 to 782). Not attributed; one reading is that a record's validation had warmed its lines before the chunk's copy read them."
    acceptance:
      - perf: "In page_holds' client path, O224's budget on, no task poll held most by chunk passes 100 µs, and so no merge or task poll past 100 µs has a get in flight across its end (client-long-polls)"

  - id: "O245"
    title: "O245 A Zen1 client page's cut alone holds its merge past 100 µs a few times a run"
    optional: true
    docs: ["../../../appendix/optimizations.md#o245-a-zen1-client-pages-cut-alone-holds-its-merge-past-100-µs-a-few-times-a-run"]
    description:
      why: "Beside back-to-back client pages on titan at O224's budget, 1 to 4 merge polls a run pass 100 µs held most by the page's cut (`fit`) alone, 101 to 173 µs, most with a get waiting across their end."
      what: "A client page's cut holds its merge's poll under 100 µs on a Zen1 host, so no merge poll held most by `fit` passes 100 µs there."
      details: "Found by O225's before and after on titan (2026-12-22, `page_holds` in process, four runs a side, [the record](../../../../../shoal-spike-scan/results/o225/README.md#the-fix-before-and-after)), 0 to 2 a run before O225 and 1 to 4 with it; on europa a cut is about 60 µs and none passes 100 µs. Not attributed: a poll under 100 µs is not recorded, so which cuts are long is not known. If a cut's length follows the rows it passes, it can step by rows as a fold does (F127)."
    acceptance:
      - perf: "In page_holds' client path on a Zen1 host, O224's budget at 40 µs, no merge poll held most by `fit` passes 100 µs in a run (zen1-fit-long-polls)"
  - id: "O246"
    title: "O246 A get beside an evicted tree's freeing waits out several of its pieces"
    optional: true
    docs: ["../../../appendix/optimizations.md#o246-a-get-beside-an-evicted-trees-freeing-waits-out-several-of-its-pieces"]
    description:
      why: "With O229 a get beside the task freeing an evicted 64 MiB tree waits 2.1 to 3.5 ms, the shard's samples in its window the task's pieces, where a piece is about 0.1 ms."
      what: "A get beside an evicted tree's freeing waits for at most a piece or two of it."
      details: "Found by O229's runs (2026-12-23, `shoal-spike-scan/results/o227/README.md`). Not attributed - the task's medium queue may be picked again before the queues a get's hops wake, or the sampled runs may hold turns of the loop no sample saw."
    acceptance:
      - perf: "Beside page_holds' merges and inserts of 64 MiB partitions, the cell's longest get is under 1 ms, and the samples of its slowest gets are not mostly the freeing task's"
  - id: "O247"
    title: "O247 A scan's pages in partitions, ordered pages and listings still free their buffers on the connection's shard"
    optional: true
    docs: ["../../../appendix/optimizations.md#o247-a-scans-pages-in-partitions-ordered-pages-and-listings-still-free-their-buffers-on-the-connections-shard"]
    description:
      why: "Since O230 a page in rows keeps its chunk roots in its shard's room, but a page in partitions' laid buffers and an ordered page's or listing's roots are still freed on the connection's shard."
      what: "What those pages hand their range is attributed beside a paced scan, and kept in use between pages where it is worth it, as O230 did for a page in rows."
      details: "Found by O230 (2026-12-24, `shoal-spike-scan/results/o230/README.md`). By reading, not traced: a page in partitions lays its heads, small roots and padding into buffers of a step's bytes (`Laying`, `LAID_BUFFER`, walk/body.rs) and its larger copies leave their thread's keeping (`RecordBytes::into_chunk`); an ordered page's chunk roots (`OrderedChunks`, walk/ordered.rs) and a bucket listing's (walk/listing.rs) are wrapped unkept (`KeptRoot::from`). All are freed where the connection's shard drops the range, after a paced scan's wait. First step: o230-frees.bt beside each kind of page, paced against unpaced."
    acceptance:
      - perf: "A paced resident scan in partitions makes its shards call madvise(MADV_DONTNEED) and fault at most as often as an unpaced one, on titan, by o180-alloc.bt"
  - id: "O248"
    title: "O248 A count's wave looks ahead through every partition its entries count"
    optional: true
    docs: ["../../../appendix/optimizations.md#o248-a-counts-wave-looks-ahead-through-every-partition-its-entries-count"]
    description:
      why: "A count's wave looks ahead through partitions counted from their entries with nothing but the page's limit to stop it, so each 65,536-entry walk grows a VecDeque of about 10 MiB on its shard, which the system's malloc faults in again every walk."
      what: "A count's wave looks through a bounded window of partitions counted from their entries and plans again when its merge reaches the window's end, so a count's walk holds a window of look-ahead, not its whole walk."
      details: "Found by O231 (2026-12-24, `shoal-spike-scan/results/o231/README.md`). A partition counted from its entry (O185, O203) takes `ReadState::Counted` in `PendingWalk::plan_reads` and plans no read, so the wave's `planned` stays at nothing and its bound of a device's second never applies; since O204 only `AGGREGATE_WALK_LIMIT` (65,536) stops it. A frame-pointer profile of every minor fault of O231's fixed side put all its archived-count shard faults, 85,539 of 85,537, in `plan_reads`. On the system's malloc the archived tick count's slowest run stays 1.054 times the commit before O204's, disjoint; on mimalloc nothing faults. Left by O231 under the user's rule to change the engine only for a cost a node's allocator shows."
    acceptance:
      - unit: "A count's walk over more partitions counted from their entries than its window holds no more than the window looked ahead to at once, and counts every one"
      - perf: "In process, on the system's malloc, an archived count of 400,000 ticks has its slowest run of three no slower than the commit before O204's, the ranges overlapping, its shards faulting no page after the first run (tick-count-slowest-seconds-archived)"
  - id: "O226"
    title: "O226 A get of archived partitions loads 2.2 times slower in a debug build than at Resolved #338, about 15% in release"
    status: "done"
    optional: true
    docs: ["../../../appendix/optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release"]
    description:
      why: "A get of 1,000 archived partitions on one shard took 35 to 40 ms in a debug build at Resolved #338's commit and 76 to 81 ms on 2026-12-12, and 7.2 to 8.1 ms in release against 8.9 to 9.1; nothing says which change slowed it."
      what: "~~The change that slowed a get's load of an archived partition since Resolved #338 is named, and its cost taken back or kept with a reason.~~ The change that slowed a get's load of an archived partition since Resolved #338 is named (item 453's `fb0da259`, whose narrowing of a parked partition's names read every name of its get), the narrowing made a search, and what is left over #338, item 453's names themselves, kept with a reason."
      details: "Found by I473's attribution (2026-12-12): `resident_floor`'s first `read_all`, after a restart, timed a get at a time at `9a5fd046` and `8cb6ec87` on the Optane, three rounds a side alternating, europa's tmdb node running. In debug about 40 µs more a partition, which took item 473's read-back past the 250 ms memory check every run; in release about 1.2 µs. ~~Not bisected; a sibling worktree's debug build of the row takes about a minute.~~ Bisected 2026-12-22 in debug (`git bisect run`, nine steps, a harness `archived_gets_timed` built in a sibling worktree, [the record](../../../../../shoal-spike-scan/results/o226/README.md)): `fb0da259` (Resolved #453), 38.8 ms at its parent and 78.2 at it; in release 7.78 against 9.02. A table parks each partition a get reads from disk as a get of that partition alone (`to_blocked`), whose names `KeyEncodings::narrowed` narrowed by reading every name of the get: a million names a get of 1,000. Applied at `57b73769` (a search for each kept identity) and `c12896de` (each search forward from the last, so a share of many keys is one walk), with `narrowing_reads_only_the_names_of_the_identities_kept` counting the names read and `narrowing_keeps_what_a_scan_of_every_name_kept` holding it to the old scan's result. What is left over #338, 0.3 to 0.4 ms a get on europa (about 4%) and 2.1 ms on titan (about 9.5%), is item 453's per-key cost: `fb0da259` with the fix is 8.36 ms against 8.04 at its parent, disjoint, and no later commit adds to it; a profile puts it in a parked get's narrowing (three small buffers and a search), the name check where a partition is read and the client's sort of its names. Kept on purpose, decided with the user (2026-12-22). O217's fanout of 64 evicted keys likely paid the same n² narrowing, argued and not measured."
    acceptance:
      - kind: "performance"
        text: "A get of 1,000 archived partitions in release takes no longer than at Resolved #338's commit, or the cost is attributed and kept on purpose (archived-get-ms)"
        status: "met"
        test: "shoal-proto/src/shared/key_names.rs::narrowing_reads_only_the_names_of_the_identities_kept"
    performance:
      labels: ["7828ae37 (HEAD before)", "c12896de (the fix)"]
      note: "`archived_gets_timed` ([the record](../../../../../shoal-spike-scan/results/o226/README.md)'s harness): a standalone node of one shard, 10,000 rows of 1 KiB written, restarted, ten gets of 1,000 one-row partitions timed a get at a time (phase first), then three more restarts and the same (cold); each run's figure is the median of gets 2 to 10, and each figure here [median, lo, hi] of four runs a side, the sides alternating, the order reversed on even rounds, release with one codegen unit. europa (2026-12-22): the shard on cpu 8, the client under `taskset -c 9-11`, the Optane, its tmdb node running; #338 (`9a5fd046`) beside, 7.85 [7.71, 8.20] first and 7.78 [7.78, 7.80] cold. titan (Zen1, 2026-12-23): `host.sh`, built for znver1, the shard on cpu 4, the client on cpus 6 and 7, data on /xfs, its tmdb node, timers and governor held (performance) and put back; #338 beside, 22.67 [21.84, 22.85] first and 21.63 [21.54, 21.77] cold. Debug on europa: HEAD from the first A/B's four runs, the fix from the second's three; #338 37.13 [37.07, 37.15]. Runs in ../shoal-benchmarks/shoal-spike-scan/results/o226/."
      metrics:
        - name: "europa, release: a get of 1,000 archived partitions, after the restart that merged them"
          key: "archived-get-ms"
          unit: "ms"
          better: "lower"
          before: [9.38, 9.38, 10.03]
          after: [8.21, 8.12, 8.26]
        - name: "europa, release: the same after restarts that merged nothing"
          key: "archived-get-cold-ms"
          unit: "ms"
          better: "lower"
          before: [9.42, 9.33, 9.53]
          after: [8.10, 8.06, 8.13]
        - name: "titan, release: a get of 1,000 archived partitions, after the restart that merged them"
          key: "zen1-archived-get-ms"
          unit: "ms"
          better: "lower"
          before: [26.85, 25.67, 27.22]
          after: [24.74, 24.03, 25.13]
        - name: "titan, release: the same after restarts that merged nothing"
          key: "zen1-archived-get-cold-ms"
          unit: "ms"
          better: "lower"
          before: [25.80, 25.77, 25.83]
          after: [23.69, 23.67, 23.82]
        - name: "europa, debug: a get of 1,000 archived partitions, after the restart that merged them"
          key: "archived-get-debug-ms"
          unit: "ms"
          better: "lower"
          before: [77.90, 77.80, 77.93]
          after: [40.72, 40.43, 41.36]
  - id: "O227"
    title: "O227 A write into a partition held in place deserializes every piece"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call"]
    description:
      why: "A write into a sorted partition held in place in pieces deserializes every piece and joins them on the shard's loop in one call (`deserialize_resident`); since I453 every insert into an evicted large partition takes this path."
      what: "A write into a partition held in place in pieces holds the shard's loop for one piece at a time, its pieces decoded off the loop as O201's merge reads are."
      details: "Found building O201 (2026-12-12) and filed apart as decided with the user. Built (2026-12-23, `e50e6385`) as a write that meets a sorted partition held in place in more than one piece parking while the loader decodes the held pieces by handle, a step each (`park_on_decode`, `Storage::decode_resident`, `LoaderMsg::Decode`, `ValidatedArchive::checked_again`), the decoded copy replacing the held one at its loaded size; a write's read of an evicted partition is asked as a decode, and an apply returns `NeedsLoad` for a held copy. A get or exists behind such writes parks with them, so a bundle reads in order. Taken with O229 in the same change, as decided with the user. Found on the way, I504 (an apply's read left its partition off the eviction list, fixed in the change), I505 and O246. The record is `shoal-spike-scan/results/o227/README.md`."
    acceptance:
      - integration: { text: "A write into a partition held in place in pieces, each piece's decode stretched, leaves its shard answering a resident get between pieces, its longest wait under half the decode's stretched total", test: "shoal/tests/piece_merges.rs::a_write_into_a_partition_held_in_place_holds_its_shard_a_piece_at_a_time", status: met }
      - perf: { text: "Beside one-line inserts into 64 MiB partitions held in place at the 1 MiB bound, the cell's longest get is at most half of before's", metric: longest-get-insert-us, at-most: 25258.25 }
    performance:
      note: "`page_holds` with `PAGE_HOLD_PATHS=insert`, in release, in process on europa, its tmdb node running: four 64 MiB partitions in records at the 1 MiB bound, each round a get of one archived line of the next, which holds it in place in pieces, then an insert of one line into it; beside a resident cell's gets on the same shard on cpu 8, mimalloc at a 100 ms purge delay, the governor at powersave; two rounds a side, before, o227, after, after, o227, before. Before is `8afc7fd8` with the after's harness; after is O227's commit `e50e6385`. Each figure is `[median, lo, hi]` of the two rounds. Before's arm deserialized at 9 of about 6,900 rounds, since its shard's count of its rows drifted (I505) and its partitions stayed loaded, so only its longest get, one deserialize on the loop, compares. O227's longest gets are an eviction's drop, which O229 took to 2.1 and 2.3 ms."
      metrics:
        - name: "64 MiB inserts into copies held in place, the cell's longest get beside them, µs"
          key: longest-get-insert-us
          unit: µs
          better: lower
          before: [50516.5, 48659.0, 52374.0]
          after: [17727.5, 17574.0, 17881.0]
        - name: "64 MiB inserts into copies held in place, the cell's p99 beside them, µs"
          key: get-p99-beside-insert-us
          unit: µs
          better: lower
          before: [1306.5, 1305.0, 1308.0]
          after: [1156.5, 1151.0, 1162.0]
  - id: "O228"
    title: "O228 A get of pieces under a fragment folds the whole partition twice"
    optional: true
    docs: ["../../../appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each"]
    description:
      why: "A get of a partition in pieces with a fragment over it has the loader fold the whole chain in one poll, and the loop validate and deserialize the folded copy whole in one call."
      what: "A get of a partition in pieces with a fragment over it holds the shard's loop and the loader's polls for a piece or a fragment at a time."
      details: "Found building O201 (2026-12-12), whose page_holds overlay path keeps fragments off its partitions so its gets read pieces. Argued from the source (`ArchiveMap::read_loadable`, `join`, `fold_chain`), not measured."
    acceptance:
      - perf: "Beside one-line gets of 64 MiB partitions in pieces with a fragment over each, the cell's longest get is at most half of before's"
  - id: "O229"
    title: "O229 An eviction drops a loaded partition's tree in one call"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop"]
    description:
      why: "An eviction of a loaded partition drops its whole tree on the shard's loop in one call; a deserialized 64 MiB partition held the loop about 30 ms in O201's runs."
      what: "An eviction of a loaded partition holds the shard's loop for a bounded part of its tree at a time."
      details: "Found by O201's runs (2026-12-12). A perf profile of the shard's cpu put 95% of its samples inside the 20 slowest cell gets in dropping one `BTreeMap` (`IntoIter::dying_next`, `mi_free`), from `Shard::evict_data` through `PersistentSortedTable::evict`. Built (2026-12-23, `3f8528f2`) as the eviction handing a loaded tree of more than 1,024 rows to its thread's queue (`free_evicted`, `memory::free_in_pieces`) and the shard freeing it at most 1,024 rows a poll on a task in its medium queue (`Shard::begin_freeing`, `memory::free_queued`), the counter lowered at the eviction as before; a check past the node's memory while a tree is queued puts its eviction off once (`freeing_deferrals`), under O219's rule. Taken with O227 in the same change, as decided with the user. Found on the way, O246. The record is `shoal-spike-scan/results/o227/README.md`."
    acceptance:
      - perf: { text: "In page_holds' overlay path, no cell get waits past 5 ms for an eviction's drop, the longest get beside merges at most half of O201's before", metric: longest-get-merge-us, at-most: 29880.0 }
    performance:
      note: "`page_holds` with `PAGE_HOLD_PATHS=insert,overlay`, in release, in process on europa, its tmdb node running: O201's overlay arm and O227's insert arm over four 64 MiB partitions in records at the 1 MiB bound, each evicted before it comes round again (192 MiB); beside a resident cell's gets on the same shard on cpu 8, mimalloc at a 100 ms purge delay, the governor at powersave; two rounds a side, before, o227, after, after, o227, before. Before is O227's commit `e50e6385` with the after's harness; after is O229's `3f8528f2`, built at `92da16c4`, which adds only page_holds' insert path. Each figure is `[median, lo, hi]` of the two rounds. No get of the after side passed 5 ms in either arm; under perf its 20 slowest beside each were the freeing task's pieces (O246), none a tree dropped whole."
      metrics:
        - name: "64 MiB merges, the cell's longest get beside them, µs"
          key: longest-get-merge-us
          unit: µs
          better: lower
          before: [18555.0, 18292.0, 18818.0]
          after: [2786.5, 2745.0, 2828.0]
        - name: "64 MiB merges, the cell's gets past 5 ms beside them in 8 s"
          key: gets-past-5ms-merge
          better: lower
          before: [42.0, 42.0, 42.0]
          after: [0.0, 0.0, 0.0]
        - name: "64 MiB merges, the cell's p99 beside them, µs"
          key: get-p99-beside-merge-us
          unit: µs
          better: lower
          before: [575.5, 575.0, 576.0]
          after: [603.0, 601.0, 605.0]
        - name: "64 MiB inserts into copies held in place, the cell's longest get beside them, µs"
          key: longest-get-insert-us
          unit: µs
          better: lower
          before: [17727.5, 17574.0, 17881.0]
          after: [2166.0, 2052.0, 2280.0]
        - name: "64 MiB merges made in 8 s"
          key: merges-in-8s
          better: higher
          before: [86.0, 86.0, 86.0]
          after: [88.5, 88.0, 89.0]
  - id: "O230"
    title: "O230 A paced scan's shards still purge what its pages free"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps"]
    description:
      why: "After O202 a paced scan's shards still return memory to the kernel about twice as often as beside an unpaced scan and fault it back, from what its pages free outside their encode steps, its source not traced."
      what: "What a paced scan's pages free outside their encode steps is attributed, and kept in use between pages where it is worth it, so its shards purge and fault no more than beside an unpaced scan."
      details: "Found by O202's run on titan (2026-12-13, shoal-spike-scan/results/o202/README.md): beside a scan paced to 25% its shards called madvise(MADV_DONTNEED) 26.1 [25.0, 28.3] a second against 21.1 [9.0, 23.4] unpaced, and faulted 2,354 against 1,106; its encode steps take none of it any more. **Attributed** (2026-12-23, two rounds on titan at a deployed node's allocator setting, MIMALLOC_PURGE_BUDGET=50 and MIMALLOC_GENERIC_COLLECT=1000000, a frame-pointer build traced by o230-frees.bt, which probes _mi_page_retire and mi_free_block_mt beside _mi_segment_page_free, whose stack is the collector's): the 65,536 B blocks of a page in rows' chunk roots were 83% of what the paced scan's shards emptied back to their segments, and 22.4 of the 24.4 MiB a second freed across threads was the connection's shard dropping a written answer's range (RangeParts in client_tx_relay). **Built** as KeptRoot (walk/kept_roots.rs, 535863a2): a root written into room its shard's thread keeps, O202's size classes, and given back to that room, emptied, by whichever thread drops it, at most 4 MiB a thread; its range holds it as ChunkBytes::Shared(Bytes::from_owner(root)). A traced round of 535863a2 found its roots reserved at their size in line (Gathering::inline_bytes), so rkyv grew a root of rows held out of line a doubling at a time to 64 KiB, which went home under a class no root asked for and filled its room; 44fa9d44 reserves a root at what its rows hold, up to a step's bytes (Gathering::root_room), and takes the smallest kept room that holds it (KeptCopies::take_at_least). **Measured on titan** (four rounds, b682c74d against 44fa9d44, record shoal-spike-scan/results/o230/README.md): beside the paced scan its shards called madvise 6.2 a second against 35.2, under the unpaced scan's 12.6, and faulted 189 against 2,301, under the unpaced 244; no node evicted, the resident set's peak moved 2 MiB and the cell's read p99 did not rise. Found on the way: O247, a page in partitions' laid buffers and an ordered page's and a listing's roots, still freed on the connection's shard. Its entry is docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps, to link once reef follows that commit."
    performance:
      labels: ["Side A, the tree before (b682c74d)", "Side B, O230 (44fa9d44)"]
      metrics:
        - { name: "titan, the shards' madvise(MADV_DONTNEED) calls a second beside a paced resident scan", key: "titan-paced-madvise-per-sec", unit: "a second", better: lower, before: [35.2, 33.1, 37.0], after: [6.2, 5.5, 8.1] }
        - { name: "titan, the shards' faults a second beside a paced resident scan", key: "titan-paced-faults-per-sec", unit: "a second", better: lower, before: [2301.0, 2257.0, 2403.0], after: [189.0, 183.0, 198.0] }
        - { name: "titan, the shards' madvise(MADV_DONTNEED) calls a second beside an unpaced resident scan", key: "titan-unpaced-madvise-per-sec", unit: "a second", better: lower, before: [17.9, 11.4, 35.9], after: [12.6, 9.2, 13.8] }
        - { name: "titan, the shards' faults a second beside an unpaced resident scan", key: "titan-unpaced-faults-per-sec", unit: "a second", better: lower, before: [827.0, 515.0, 1458.0], after: [244.0, 213.0, 275.0] }
        - { name: "titan, the shards' system calls past 100 µs a second beside a paced resident scan", key: "titan-paced-syscalls-past-100us", unit: "a second", better: lower, before: [10.85, 10.28, 11.52], after: [0.05, 0.03, 0.12] }
        - { name: "titan, every encode step's own cpu a row of a resident scan in rows paced to 25% of the link", key: "encode-cpu-per-row", unit: "µs", better: lower, before: [0.625, 0.616, 0.638], after: [0.607, 0.596, 0.616] }
        - { name: "titan, a paced resident scan's encode steps past 100 µs on their own cpu, a 10,000", key: "titan-paced-encode-steps-past-100us", unit: "a 10,000", better: lower, before: [12.9, 10.1, 19.7], after: [15.2, 5.0, 16.7] }
        - { name: "titan, the cell's read p99 beside a paced resident scan", key: "titan-paced-cell-read-p99", unit: "µs", better: lower, before: [1014.0, 961.0, 1343.0], after: [926.0, 876.0, 1325.0] }
        - { name: "titan, the node's resident set's peak beside a paced resident scan", key: "titan-paced-rss-peak", unit: "MiB", better: lower, before: [1992.0, 1987.0, 1998.0], after: [1994.0, 1987.0, 2002.0] }
      note: "Titan: m24-exit-lab.sh with sides (PACE_ONLY=1, AB_ORDER=\"A B\", ALLOC=node: MIMALLOC_PURGE_BUDGET=50 and MIMALLOC_GENERIC_COLLECT=1000000 beside MIMALLOC_PURGE_DELAY=100), the node m24-node (mimalloc, five shards, znver1, one codegen unit, 6 GiB), a million resident tagged rows of about a kibibyte, the cell beside a scan in rows from europa unpaced and at 25% of the link, those arms traced by o180-alloc.bt; four rounds on 2026-12-24, the sides rotated by round, each figure [median, least, greatest] over the rounds (o230/lab-report.py over arms.json). O202's figures for the same keys were at mimalloc's own purge, not this setting."
    acceptance:
      - performance: { text: "A paced resident scan's shards call madvise(MADV_DONTNEED) and fault at most as often beside it as beside an unpaced scan, on titan, by o180-alloc.bt (O202's criterion 1)", test: "shoal-spike-scan/results/o230/lab-report.py", status: met }
      - performance: { text: "A paced resident scan's shards call madvise(MADV_DONTNEED) no more often a second than beside an unpaced scan's median, 12.6 (titan-paced-madvise-per-sec)", metric: "titan-paced-madvise-per-sec", at-most: 12.6 }
      - performance: { text: "A paced resident scan's shards fault no more often a second than beside an unpaced scan's median, 244 (titan-paced-faults-per-sec)", metric: "titan-paced-faults-per-sec", at-most: 244 }
      - integration: { text: "No node evicts beside the scans with the kept room, its peak resident set within side A's and five shards' kept room, and the cell's read p99 beside the paced scan not above side A's", test: "shoal-spike-scan/results/o230/lab-report.py", status: met }
      - unit: { text: "A root dropped on another thread goes back, emptied, to the room of the thread that made it, and that thread's next root takes the same buffer", test: "shoal-core/src/server/tables/walk/kept_roots.rs::tests::a_root_dropped_on_another_thread_goes_home", status: met }
      - unit: { text: "A thread's room keeps roots within 4 MiB and no buffer past a step's largest class", test: "shoal-core/src/server/tables/walk/kept_roots.rs::tests::a_home_keeps_roots_within_its_bounds", status: met }
      - unit: { text: "A root takes the smallest kept room that holds it, of its class or above", test: "shoal-core/src/server/tables/walk/kept_roots.rs::tests::a_root_takes_the_smallest_kept_room_that_holds_it", status: met }
      - unit: { text: "A warmed chunk of rows held in line gathers and serializes asking the allocator for nothing", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_warmed_chunk_allocates_nothing", status: met }
      - unit: { text: "A cold chunk of rows held out of line is written into room reserved at what its rows hold, one allocation and never grown, and again into the same room with none, its bytes an owned GetRows's", test: "shoal-core/src/server/tables/walk/rows.rs::tests::a_chunk_of_rows_held_out_of_line_is_written_into_kept_room_and_never_grown", status: met }
      - integration: { text: "A scan in rows hands out every row once with its chunks' roots kept, a shed page included", test: "shoal/tests/scan_rows.rs", status: met }
  - id: "O231"
    title: "O231 A count's walk of 65,536 small archived partitions now and then runs slow"
    status: "done"
    optional: true
    needs: ["O204"]
    docs: ["../../../appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow"]
    description:
      why: "Since O204 an archived count of ticks walks 65,536 entries at a time and takes its median time in 10 walks for 18, but its slowest run of three takes 1.107 times the commit before's, disjoint, waiting on no device and spending no more shard cpu."
      what: "A count's walk folds each partition it counts at its capture or from its entry as a running count and makes no partition of it, so a count's slow run of small archived partitions is gone on mimalloc; what is left on the system's malloc is O248's."
      details: "Found by O204's in-process A/B (2026-12-14, shoal-spike-scan/results/o204/README.md), filed as decided with the user. In six rounds a side the archived tick count's slowest run took 0.1445 s [0.142, 0.157] against 0.1305 [0.129, 0.132], and in other sets a round's median now and then (0.132, 0.135, 0.158) where every side-A round took 0.120 to 0.123. Ruled out: a wait for its device's pace, which fell to a fifth; a wait for a place among its device's reads in flight, none either side. ~~Its shards' cpu, within 2% over a profiled run a side~~: a profile of the whole harness hid it. Placed (2026-12-24, shoal-spike-scan/results/o231/README.md): the slow run is each round's first, on the shards' cpu; on the system's malloc two allocations of a walk's 65,536 entries, grown on the shard and dropped after it, were faulted in again every walk, about 23,560 pages a run against none on side A: the page's vector of a WalkedPartition for each counted partition (about 8 MiB a walk) and a wave's look-ahead, VecDeque<Ahead> in PendingWalk::plan_reads (about 10 MiB a walk). On mimalloc the vector cost the shards 19% more cpu a run. Applied as decided with the user (9f83a701): a counted partition adds its live rows to the walk's running count (CountedPartitions) and pushes nothing, and the aggregate folds the count (AggregateBody::fold_counted). On mimalloc its slowest run overlaps the commit before O204's and its shards' cpu is that commit's again; on the system's malloc it is 1.054 times, disjoint, every fault left the look-ahead's, filed as O248 under the user's rule to change the engine only for a cost mimalloc shows."
    acceptance:
      - performance: { text: "In process, an archived count of 400,000 ticks has its slowest run of three no slower than the commit before O204's, the ranges overlapping (tick-count-slowest-seconds-archived), on the system's malloc, as O204 measured it; within side A's range, at most 0.131 s", metric: "tick-count-slowest-seconds-archived", at-most: 0.131 }
    performance:
      labels: ["The commit before O204", "O231's fold"]
      note: "In process on europa (`what_a_count_of_small_partitions_costs`, release, 2026-12-24), 400,000 ticks in four tablets on the Optane XFS, two shards on cpus 8 and 9, the client under `taskset -c 12-14`, the tmdb node held, `powersave`. Twelve rounds a side, each three runs a way, of A (032831ad, the commit before O204 with O231's harness), B (1c4bbea0) and C (9f83a701), each side in each place of a three equally often; on the system's malloc, the criterion's set, and again on mimalloc at a node's setting. B, the harness at the tip before the fix, took 0.1425 s [0.140, 0.156] slowest and 152.1 ms [146.8, 173.5] of shard cpu on the system's malloc, and 0.129 [0.127, 0.132] and 124.3 [122.4, 127.6] on mimalloc. C's shards fault 23,560 pages a run after the first on the system's malloc, as B's, against none on A; that is O248's."
      metrics:
        - name: "an archived count of 400,000 ticks, slowest run of three, seconds, system malloc"
          key: tick-count-slowest-seconds-archived
          unit: "s"
          better: lower
          before: [0.129, 0.128, 0.131]
          after: [0.136, 0.135, 0.148]
        - name: "an archived count of 400,000 ticks, median run, seconds, system malloc"
          key: tick-count-seconds-archived
          unit: "s"
          better: lower
          before: [0.121, 0.12, 0.122]
          after: [0.1165, 0.115, 0.13]
        - name: "an archived count of 400,000 ticks, slowest run of three, seconds, mimalloc"
          key: tick-count-slowest-seconds-archived-mimalloc
          unit: "s"
          better: lower
          before: [0.127, 0.125, 0.128]
          after: [0.125, 0.124, 0.127]
        - name: "an archived count of 400,000 ticks, median run, seconds, mimalloc"
          key: tick-count-seconds-archived-mimalloc
          unit: "s"
          better: lower
          before: [0.119, 0.116, 0.12]
          after: [0.114, 0.113, 0.115]
        - name: "an archived count of 400,000 ticks, its shards' cpu in a run after the first, ms, system malloc"
          key: count-shard-cpu-ms-archived
          unit: "ms"
          better: lower
          before: [105.2, 102.2, 107.4]
          after: [136.9, 134.3, 162.3]
        - name: "an archived count of 400,000 ticks, its shards' cpu in a run after the first, ms, mimalloc"
          key: count-shard-cpu-ms-archived-mimalloc
          unit: "ms"
          better: lower
          before: [104.6, 103.2, 110.1]
          after: [107.8, 107.3, 109.7]
  - id: "O232"
    title: "O232 A resident kibibyte scan in partitions at the largest page still costs its encode steps more"
    status: done
    optional: true
    needs: ["O206"]
    docs: ["../../../appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows"]
    description:
      why: "Since O206 a scan in partitions costs its shard within 1% of the same scan in rows but one way, a resident kibibyte row's at the largest page on mimalloc, 1.034 times rows, its loop steps 51 ns a row more (15 at a page's default bounds)."
      what: "The overflow of a largest page's copies past the room their thread keeps was counted and a larger room A/B'd; on today's tree the scan in partitions already costs its shard less than in rows, and the larger room, which moved nothing measurable, was not taken."
      details: "Found by O206's in-process A/B (2026-12-14), filed as decided with the user (any gap left to rows its own O node). Its figures are `shoal-spike-scan/results/o206/README.md#what-a-kibibytes-largest-page-still-costs`. The likely cause, then not measured: a largest page's copies, about 3,900 kibibyte partitions in classes of 1,280 bytes (5.0 MB), pass the 4 MiB a thread keeps (STEP_COPIES_KEPT_BYTES, O202). Decided with the user (2026-12-24): count first, then the candidate if the count confirmed it, judged on stock mimalloc with a node's setting and the system's malloc run beside it; applied only if side B's median is at or under the top of its rows' range and lower than side A, disjoint, and no way is slower. **Counted** (side A, 41f08e92, o232-copies.bt): the largest page's steps made 558 copies a page of 3,846 afresh (29,011 and 29,019 a run), a default page's none, the shard's faults near none. **The candidate** (511feb99): the room at a page's largest answer and a quarter, 5 MiB, roots kept at 4 MiB. **The A/B** (eight rounds, one codegen unit): on today's tree side A already costs 0.967 times rows on stock mimalloc (1,120.4 ns a row against 1,158.1), 0.971 at a node's setting and 0.966 on the system's malloc; the candidate went 1.011, 0.957 and 0.989, every range overlapping. Clause 1 failed (not lower than A) and clause 2 failed by its letter at a node's setting on the resident 64 B scan in rows (1.011, disjoint), a path the change does not touch. **Not applied** (2026-12-24, the user's decision): reverted, the harness's faults column kept, the overflow recorded as an optimization not taken. What closed O206's gap since 41533423 is not placed. The record is `shoal-spike-scan/results/o232/README.md`."
    performance:
      labels: ["Side A, the tree as it stands (41f08e92)", "Side B, the candidate not taken (511feb99)"]
      metrics:
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, ns a row, mimalloc", key: "body-partitions-cpu-kib-resident-max-mimalloc", unit: "ns", better: lower, before: [1120.4, 1116.8, 1220.8], after: [1132.7, 1118.3, 1190.9] }
        - { name: "the same scan in rows at the largest page, ns a row, mimalloc", key: "body-rows-cpu-kib-resident-max-mimalloc", unit: "ns", better: lower, before: [1158.1, 1152.5, 1256.5], after: [1158.6, 1156.7, 1160.9] }
        - { name: "a resident kibibyte scan in partitions at the largest page against the same in rows, medians, mimalloc", key: "body-partitions-over-rows-kib-resident-max-mimalloc", better: lower, before: 0.967, after: 0.978 }
        - { name: "its loop steps, ns a row, mimalloc", key: "body-partitions-steps-kib-resident-max-mimalloc", unit: "ns", better: lower, before: [445.1, 439.0, 465.4], after: [445.8, 438.1, 460.3] }
        - { name: "a resident scan in partitions of kibibyte one-row partitions at the largest page, ns a row, a node's mimalloc setting", key: "body-partitions-cpu-kib-resident-max-node", unit: "ns", better: lower, before: [1124.8, 1081.3, 1157.6], after: [1076.8, 1071.1, 1086.3] }
        - { name: "the same, ns a row, the system's malloc", key: "body-partitions-cpu-kib-resident-max", unit: "ns", better: lower, before: [1127.7, 1117.0, 1135.9], after: [1115.3, 1108.4, 1129.8] }
        - { name: "the control that failed clause 2 by its letter at a node's setting, a resident scan in rows of 64 B rows at the largest page, ns a row", key: "body-rows-cpu-small-resident-max-node", unit: "ns", better: lower, before: [810.0, 805.2, 813.9], after: [819.1, 815.5, 823.3] }
      note: "`what_a_body_in_partitions_costs` (shoal/tests/scan_cpu.rs, ignored), as O206 ran it. In process on europa, release at one codegen unit, one shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. 41f08e92 against 511feb99, four rounds a side A B B A B A A B, each round on stock mimalloc (the keys ending -mimalloc), mimalloc at a node's setting (MIMALLOC_PURGE_DELAY=100, MIMALLOC_GENERIC_COLLECT=1000000, MIMALLOC_PURGE_BUDGET=50; -node) and the system's malloc (no suffix), the order rotating by round; a round's figure its median of three runs by the shard's cpu, each figure [median, lo, hi] over the rounds (2026-12-24). Side B was not applied: side A is the tree as it stands."
    acceptance:
      - performance: { text: "In process, on mimalloc, a resident scan in partitions of kibibyte one-row partitions at the largest page costs its shard no more than the same scan in rows, within its ranges (body-partitions-over-rows-kib-resident-max-mimalloc)", test: "shoal/tests/scan_cpu.rs::what_a_body_in_partitions_costs", status: "met" }
  - id: "O233"
    title: "O233 A get parked on a partition it must read copies its whole filter for that partition"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition"]
    description:
      why: "A get parks once for each partition it must read from disk, and each park's copy of the get (`to_blocked`, through `for_partitions`) clones its whole filter, so a get naming N such partitions under V values clones N × V values: 3,000 titles over 8,000 partitions is 24 million strings a get."
      what: "A parked get's copy shares the filter of the get it came from rather than owning a copy, and its replays read the lookup its first execution built, so a long filter costs a parked get nothing more a partition it reads."
      details: "Found by O207's harness (2026-12-14), by a debug smoke run and then by reading `UnsortedGet::to_blocked` (`shoal-proto/src/shared/queries/unsorted.rs`) and its sorted and exists twins. The same defect as O12, filed first and argued only, which it closes too. In the debug smoke run, twenty gets of 10,000 items of a table holding 2,000 each parked 8,000 times, and took 98 s by 3,000 titles against 70 s by 3, about 175 µs more a park. **The harness** (e6c864aa): `what_a_parked_get_costs`, twenty gets a run of 1,000 archived items each, so 1,000 parks a get, by 3 titles and by 3,000, beside resident gets that never park. **The change** (085e402d): a get's and an exists's filter is an `Arc`, archived inline by rkyv's `Unshare` so the wire form is unchanged (`queries_and_intents_archive_to_frozen_bytes` unchanged), and `PendingGet` and a sorted exists's park (`ParkedExists`) keep the filter's lookup for their replays. **The A/B** (four rounds a side, one codegen unit, mimalloc): an archived get by 3,000 titles cost its shard 46.7 ms before, 37.4 µs a park more than by 3, and 9.24 ms after, 1.015 times one by 3, overlapping; no way slower. **Applied** (2026-12-24), by a rule set with the user before either side ran. The record is `shoal-spike-scan/results/o233/README.md`."
    performance:
      labels: ["Side A, the tree before (e6c864aa)", "Side B, O233 (085e402d)"]
      metrics:
        - { name: "an archived get of 1,000 items by 3,000 titles, the shard's cpu, ms a get", key: "parked-get-cpu-archived-3000-titles", unit: "ms", better: lower, before: [46.728, 46.220, 47.719], after: [9.240, 9.156, 9.276] }
        - { name: "an archived get of 1,000 items by 3 titles, the shard's cpu, ms a get", key: "parked-get-cpu-archived-3-titles", unit: "ms", better: lower, before: [9.306, 9.225, 9.380], after: [9.106, 9.054, 9.173] }
        - { name: "an archived get by 3,000 titles against one by 3, medians", key: "parked-get-long-over-short-archived", better: lower, before: 5.022, after: 1.015 }
        - { name: "a run of twenty archived gets by 3,000 titles, wall time, s", key: "parked-get-wall-archived-3000-titles", unit: "s", better: lower, before: [0.9400, 0.9299, 0.9597], after: [0.1885, 0.1867, 0.1891] }
        - { name: "a resident get of 10,000 items by 3 titles, the shard's cpu, ms a get", key: "parked-get-cpu-resident-3-titles", unit: "ms", better: lower, before: [3.924, 3.903, 3.939], after: [3.830, 3.739, 3.955] }
        - { name: "a resident get of 10,000 items by 3,000 titles, the shard's cpu, ms a get", key: "parked-get-cpu-resident-3000-titles", unit: "ms", better: lower, before: [4.001, 3.859, 4.077], after: [3.878, 3.852, 4.053] }
      note: "`what_a_parked_get_costs` (shoal/tests/scan_cpu.rs, ignored): an unsorted table of 200,000 64 B items on one shard. In process on europa, release at one codegen unit, mimalloc, the shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. e6c864aa against 085e402d, four rounds a side A B B A B A A B; a round's figure its median of three runs by the shard's cpu, each figure [median, lo, hi] over the rounds (2026-12-24)."
    acceptance:
      - performance: { text: "A get naming many partitions its shard must read, under a filter of 3,000 values, costs its shard no more cpu a get than under 3 values, beyond the reads themselves, the ranges overlapping", test: "shoal/tests/scan_cpu.rs::what_a_parked_get_costs", status: "met" }
  - id: "O234"
    title: "O234 A string filter's lookup costs a resident row about four times what it costs in isolation"
    status: done
    optional: true
    needs: ["O207"]
    docs: ["../../../appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation"]
    description:
      why: "In O207's A/B a title's lookup cost a resident scan's row 29 to 42 ns, against the 10 ns `what_a_lookup_costs` measured over archived titles side by side, so a filter of 5 to about 30 strings may cost a resident scan more looked up than it did searched."
      what: "A string's lookup passes over a row of a length none of its values has before hashing it, and String's cut-over, measured again over resident rows, stays 4, so no filter of 5 to 20 titles costs a resident row more looked up than searched in a line, the ranges overlapping."
      details: "Found by O207's in-process A/B (2026-12-14, `shoal-spike-scan/results/o207/README.md#in-place-a-lookup-costs-more-than-in-isolation`). Decided with the user (2026-12-24): a mask of the values' lengths and the cut-over measured again over resident rows; the line search's figure in place from a twin table whose title is an alias of `String`, which the derive never looks up; the arms of the rows' lengths naming absent titles of 10 and 11 bytes in turn. **Placed** (eabed140, `what_a_title_lookup_costs`): by 5 to 30 titles of a length the rows lack the items, looked up, cost 33 to 37 ns a row more than the line items, searched; by 3 titles, both searched, alike. The cost is the read of a resident title, an allocation of its own, about 35 ns a row, which a hash made for every row and a line search only for a value of the row's length. **The change** (df25f986): `Lookup` keeps a mask of its values' lengths and `holds` and `holds_archived` test it before the hash, for `String` alone (`LookedUp::BY_LENGTH`); `what_a_resident_lookup_costs` kept `LISTED_MOST` at 4. **The A/B** (four rounds a side, one codegen unit, mimalloc): the items by 10 and 20 titles of lengths the rows lack 0.940 and 0.941, disjoint; on side B every judged pair overlapping, 1.012 at most by medians. Clause 3 failed as written, four ways the mask does not reach 0.6 to 0.9% slower, disjoint, read as the build's own effect. **Applied** (2026-12-24) by the user's decision. Found on the way: O249. The record is `shoal-spike-scan/results/o234/README.md`."
    performance:
      labels: ["Side A, the harness's commit (eabed140)", "Side B, O234 (df25f986)"]
      metrics:
        - { name: "the worst of the six judged ways (5, 10 and 20 titles of each shape) of the items' least over the line items' greatest, the shard's cpu a page; at most 1 when every pair's ranges overlap or the items' lie below", key: "title-lookup-items-least-over-line-greatest", better: lower, before: 1.052, after: 0.970 }
        - { name: "the worst of the six judged ways of the items over the line items, medians of the shard's cpu a page", key: "title-lookup-items-over-line-medians", better: lower, before: 1.075, after: 1.012 }
        - { name: "a resident scan of 200,000 64 B items by 10 titles of a length the rows lack, looked up, the shard's cpu, ms a page", key: "title-lookup-items-10-lacked-cpu-page", unit: "ms", better: lower, before: [14.391, 14.132, 14.594], after: [13.521, 13.485, 13.890] }
        - { name: "the same by 20 titles of a length the rows lack, ms a page", key: "title-lookup-items-20-lacked-cpu-page", unit: "ms", better: lower, before: [14.383, 14.130, 15.038], after: [13.527, 13.473, 13.878] }
        - { name: "the same by 5 titles of the rows' lengths, looked up, ms a page", key: "title-lookup-items-5-rows-lengths-cpu-page", unit: "ms", better: lower, before: [14.425, 14.160, 15.101], after: [14.502, 14.449, 15.389] }
        - { name: "the line items by 5 titles of the rows' lengths, searched, ms a page", key: "title-lookup-line-5-rows-lengths-cpu-page", unit: "ms", better: lower, before: [14.225, 13.999, 14.793], after: [14.333, 14.317, 15.218] }
        - { name: "the line items by 5 titles of a length the rows lack, searched, a way the mask does not reach, ms a page", key: "title-lookup-line-5-lacked-cpu-page", unit: "ms", better: lower, before: [13.382, 13.217, 13.436], after: [13.459, 13.439, 13.888] }
        - { name: "a resident scan of 200,000 64 B items by 30 titles alone (O207's way), the shard's cpu, ms a page", key: "spec-titles-30-cpu-page", unit: "ms", better: lower, before: [14.231, 14.189, 14.281], after: [13.957, 13.853, 14.103] }
        - { name: "the same by 3,000 titles alone, ms a page", key: "spec-titles-3000-cpu-page", unit: "ms", better: lower, before: [14.368, 14.319, 14.385], after: [14.152, 14.062, 14.574] }
        - { name: "a get of 10,000 items by 3,000 titles alone, the shard's cpu, ms a get", key: "get-titles-3000-cpu", unit: "ms", better: lower, before: [4.042, 4.024, 4.061], after: [3.978, 3.956, 3.984] }
        - { name: "a lookup of 10 titles of a length the rows lack over 200,000 resident rows read scattered (what_a_resident_lookup_costs), ns a row", key: "resident-lookup-10-lacked-ns", unit: "ns", better: lower, before: 13.22, after: 2.86 }
      note: "`what_a_title_lookup_costs` and `what_a_spec_costs` (shoal/tests/scan_cpu.rs, ignored), each round on a node of its own: 200,000 unsorted 64 B items on one shard and the same rows as line items, scanned whole in rows (8 pages). In process on europa, release at one codegen unit, mimalloc, the shard on cpu 8, the client on 12 to 14, storage on the Optane, the tmdb node stopped, governor powersave. eabed140 against df25f986, four rounds a side A B B A B A A B; a round's figure its median of three runs by the shard's cpu, each figure [median, lo, hi] over the rounds (2026-12-24). The resident arm is `what_a_resident_lookup_costs` (shoal-proto, taskset -c 8, the median of five runs)."
    acceptance:
      - unit: { text: "A lookup holds exactly what a line search holds for rows of lengths its values lack, and for values and rows of 63 bytes or more, whose lengths share the mask's top bit", test: "shoal-proto/src/shared/filters.rs::tests::a_lookup_holds_what_a_line_search_holds", status: "met" }
      - performance: { text: "A resident scan by 5, 10 and 20 titles alone, of the rows' lengths and of lengths they lack, costs its shard no more a page looked up than searched in a line, the ranges overlapping or lower (title-lookup-items-least-over-line-greatest)", metric: "title-lookup-items-least-over-line-greatest", at-most: 1.0 }
  - id: "O249"
    title: "O249 A lookup of a power of two values probes a table half full"
    optional: true
    docs: ["../../../appendix/optimizations.md#o249-a-lookup-of-a-power-of-two-values-probes-a-table-half-full"]
    description:
      why: "A `Lookup`'s table is twice its values rounded up to a power of two, so at 4, 8, 16, 32 or 256 values it is half full, and a lookup of titles of the rows' length costs a row 4 to 5 ns more than beside those counts."
      what: "A lookup costs a row about the same whatever the count of its values, so String's cut-over is not set by a half-full table at 4 values."
      details: "Found by O234's cut-over (2026-12-24, `shoal-spike-scan/results/o234/README.md#the-cut-over`). Measured, not placed: resident (`what_a_resident_lookup_costs`) a lookup of titles of the rows' length cost 19.04 ns a row at 4 values against 14.39 at 5, 18.62 at 8 against 13.08 at 10, and 18.03 at 16 against 13.79 at 20; archived (`what_a_lookup_costs`) 13.47 at 4 against 11.52 at 6. A probe that misses passes more held slots in a half-full table, each a value confirmed by `==`. Ways to weigh: a table of at least four times its values, or a slot keeping a few bits of its value's hash."
    acceptance:
      - performance: { text: "what_a_resident_lookup_costs shows a lookup of titles of the rows' length costing a row as much at 4, 8 and 16 values as at 5, 10 and 20, within its runs' spread" }
  - id: "O250"
    title: "O250 A device's learned scan cost counts the flushes its reads wait behind"
    optional: true
    docs: ["../../../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind"]
    description:
      why: "A device's scan cost a byte is the time any scan read was in flight over the bytes read, so a read queued behind a WAL flush charges the flush to the scan, and beside one writer on a 970 EVO F128's share read 0.5 MiB a second."
      what: "A device's learned scan cost leaves out the time a sync was in flight on it, so a paced scan beside a writing foreground reads its share of the device's own read time."
      details: "Found by X43's device leg (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`). Measured in `x43-device`, a copy of `TablePace`'s learning, not in a node: on a 970 EVO beside one WAL writer whose 16 KiB writes and `fdatasync`s ran back to back (282 to 302 syncs a second), the paced reads learned about 156,000 ps a byte against 3,200 with no WAL, so F128's 75 ms a second read 0.47 to 0.62 MiB a second against 21.6. On europa's Optane, whose syncs flush nothing, the WAL left the pace at 103 MiB a second. Likely part of why X44's WAL apart read Big 1.42 times as fast. Ways to weigh: a window that leaves out the time a sync was in flight on the device, or a cost taught only by windows no sync crossed."
    acceptance:
      - performance: { text: "x43-device's s arms at today's pace on a 970 EVO learn a cost a byte within twice what its n1000 arm learns, beside a WAL flushing back to back" }
  - id: "O251"
    title: "O251 A disk's scan reads take the best-effort class, where idle cuts the foreground's tail"
    optional: true
    docs: ["../../../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail"]
    description:
      why: "~~glommio sets no SQE's ioprio~~ A scan's reads carry best effort's lowest level since F176, and mq-deadline reads a priority's class alone, so on a disk they queue beside a get's at best effort, and Bulk at idle took a foreground read's p99 beside an unpaced scan to 0.03 to 0.50 of it."
      what: "A rotational device's Bulk reads take the idle class where that keeps W7's budget, the floor a rebuild and a scrub must keep still served; Q63 (2026-12-25) kept them at best effort until then."
      details: "Found by X43's device leg (2026-12-25, `docs/src/future-work/scans/latency-levels-priced.md`), the surprise its predictions named. On the lab's three disks under `mq-deadline`, Standard 4 KiB reads at 10, 40 and 100 a second: Bulk unpaced at idle took Standard's p99 to 0.28 to 0.50 of best effort's on the Zen1 disks and 0.03 to 0.07 on europa's (1.8 s to 55 to 72 ms), Bulk keeping 0.37 to 0.97 of its rate, still 1.5 to 3.8 times alone. Beside today's pace, idle kept W7's budget on five streams of nine where best effort kept two, Bulk reading a fourteenth to two thirds of its paced rate. On an NVMe switched to `mq-deadline` idle only took Bulk's rate. `mq-deadline` dispatches idle only while no best-effort request waits, or after `prio_aging_expire` (10 s), so idle cannot carry W43's floor. ~~glommio's fork fills a queue's ioprio on X43's lab branch (`spike_queue_ioprio`).~~ Since F176 (2026-12-26) glommio's fork fills a task queue's priority into each read's and write's SQE and has `IoPriority::IDLE`, but a shard's scan queue serves every device it reads, so a node with disks and solid state devices both needs a Bulk queue a kind of device. Q63 (2026-12-25, `docs/src/future-work/scans/contract.md`) did not take it: a disk's Bulk reads stay at best effort, and it stays optional."
    acceptance:
      - performance: { text: "A node's scan reads on a disk at idle keep W7's budget beside a Standard stream where best effort does not, with the floor's reads still served" }
  - id: "O252"
    title: "O252 A solid state device's hold, learned from what an open gate costs its Standard reads"
    optional: true
    needs: ["m40-device"]
    docs: ["../../../appendix/optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads"]
    description:
      why: "Q63 set one hold of 5 ms for every solid state device, since the kernel tells no Optane from a 970 EVO, which keeps a fast device's gate shut ten times longer than it needs."
      what: "A device's hold is learned from its own Standard reads' time with Bulk in flight against without, the shortest that keeps W7's budget, bounded by `levels.bulk.hold`."
      details: "Filed by Q63 (2026-12-25, `docs/src/future-work/scans/contract.md`) and in `docs/src/appendix/optimizations.md` as O252. X43's device leg (`docs/src/future-work/scans/latency-levels-priced.md`): 0.5 ms kept W7's budget on europa's Optane beside every stream and a 970 EVO needed 5 ms, every hold of 2 ms or less breaking it there; beside Standard reads at 1,000 a second with no WAL the Optane's Bulk read 952 MiB a second at 0.5 ms and depth 16, and 118 at 5 ms."
    acceptance:
      - performance: { text: "A learned hold keeps W7's budget on a 970 EVO, and on europa's Optane reads Bulk beside a light Standard stream faster than a 5 ms hold does, by disjoint ranges" }
  - id: "O253"
    title: "O253 A Critical request waits for the busy queue's poll at each wake"
    optional: true
    needs: ["m40-shard"]
    helps: ["m40-exit"]
    docs: ["../../../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake"]
    description:
      why: "A Critical get beside Standard gets at saturation still waits for the busy queues' polls at each wake, so its p99 is 0.77 of the same get named at no level, not m40-shard's half."
      what: "A Critical frame's arrival ends the running poll and Critical's queue runs at its next pick, so a Critical get waits for no busy queue's poll but its own read."
      details: "Filed by F174 (`m40-shard`, 2026-12-26), whose third criterion it missed, as decided with the user before the runs: glommio's wake left as it is and measured first. In process on europa (`shoal-spike-scan/results/m40/levels-report.md`): beside Standard saturation a Critical get's p99 was 800 µs [789, 827] against 1,045 [1,037, 1,064] named at no level, 0.766 [0.742, 0.797] paired by run, disjoint; its p50 636 µs against 680, and 213 alone. By the glommio fork's code it waits three times: its frame's readiness is a `PollAdd` on the main ring, reaped only at the next io poll after the busy queue's preempt timer (500 µs while `HighPriority` is active); a woken queue is given the least vruntime plus one (`maybe_activate`), so each of its reader, read and writer waits one more busy poll (O242); and its read's completion lands on the main ring, which is m40-latency-ring's (X43: 0.60 of the control), taken since F181 (2026-12-27): a Critical get's p99 beside saturation fell from 819 µs on the main ring to 619, 0.602 of the control, its p50 to 391 µs, so two waits are left, about 180 µs at the p50. Two changes, each narrowed to Critical's queue, whose use the `critical` grant bounds: a Critical connection's receive as a `SockRecv` on the latency ring (O224 rejected that for every connection), and a woken urgent queue given the least vruntime less one (O242 for one queue). How much of the 420 µs each takes is unmeasured; a decision with the user first. At M40's exit (2026-12-27, `shoal-spike-scan/results/m40/exit-critical-report.md`, 4 runs at `m40-review`): beside Standard saturation a Critical get's p99 was 631 µs [631, 642], 0.609 [0.588, 0.621] of the control's 1,044, and 250 µs [246, 278] alone, so the exit's row 3 is unmet against its budget of 350 µs; alone Critical is now 1.18 of the control (O254)."
    acceptance:
      - performance: { text: "Beside Standard gets at saturation a Critical get's p99 is at most half the same get's named at no level, with Standard's rate beside it within 2% of the control's (critical-get-p99-ratio)" }
  - id: "O254"
    title: "O254 Alone, a Critical get's p99 is a fifth above the same get at no level"
    optional: true
    helps: ["O253"]
    docs: ["../../../appendix/optimizations.md#o254-alone-a-critical-gets-p99-is-a-fifth-above-the-same-get-at-no-level"]
    description:
      why: "With nothing beside it a Critical get's p99 is 1.18 of the same get at no level since m40-review, where F174's and F181's runs found them level, and row 3 of M40's exit judges a Critical get against Critical alone."
      what: "Which change moved the control alone and not Critical is placed, and a Critical get alone is within the same get's p99 at no level again or the reason it is not is recorded."
      details: "Filed 2026-12-27 by M40's exit, in process on europa at `4a52dd19` (`shoal-spike-scan/results/m40/exit-critical-report.md`, 4 runs): alone a Critical get's p99 was 250 µs [246, 278] against 213 [209, 228] at no level, 1.18 [1.09, 1.32] paired by run, disjoint. In F174's and F181's runs they were 245 against 253 and 248 against 256, neither disjoint, so the control alone got about 40 µs faster between `e7b035e6` and `m40-review` and Critical did not. `m40-review` moved a cancel's bound to its arrival (item 511) and raised a wait to its waiter's level (item 515); a bisect of its commits by `levels_timing`'s alone load says which."
    acceptance:
      - performance: { text: "Alone, a Critical get's p99 is within 1.05 of the same get's at no level, paired by run (critical-alone-p99-ratio)" }
  - id: "O255"
    title: "O255 A shut gate's pace holds a whole scan beside the cell to a seventh of its rate, for no measured gain"
    optional: true
    docs: ["../../../appendix/optimizations.md#o255-a-shut-gates-pace-holds-a-whole-scan-beside-the-cell-to-a-seventh-of-its-rate-for-no-measured-gain"]
    description:
      why: "At the defaults a whole scan of Big beside the reference cell took 24.8 s, and with the device's pace lifted 3.5 s, while the cell's p99s were the same on both, so the shut pace cost the scan its time for nothing W7 measured."
      what: "Whether a solid state device's shut pace can be loosened is measured beside the cell and beside heavier writes, and the default changed or kept with the user's decision."
      details: "Filed 2026-12-27 by M40's exit, four rounds a side on M23's side cluster (`shoal-spike-scan/results/m40/exit-w7-B.md`, `exit-w7-C.md`, `exit-big-BC.md`): the cell's read p99 during a whole scan of Big was 1.02 of before at the defaults and with `device_time: 1s` and the link's quarter kept, its insert p99 1.06 and 1.04, none of the cell's figures disjoint; the whole scan beside it 24.8 s [24.3, 25.2] against 3.5 [3.4, 3.6]. The gate was shut for 0.997 of europa's Bulk takes beside the cell. With the link's quarter lifted too the cell's read p99 rose 1.37, so the link's quarter is what protected the cell here. One cluster, its scan mostly on europa's Optane; writes beside the scan and the 970 EVOs past their change of flush are untested."
    acceptance:
      - performance: { text: "The reference cell within W7's budget beside a whole scan of Big at a looser solid state shut pace, and the whole scan beside it at most half its time at the defaults (whole-scan-beside-cell-s)" }
  - id: "X46"
    title: "X46 A link's gate for a Bulk scan alone, priced"
    optional: true
    needs: ["M40"]
    docs: ["../spikes.md#x46-a-links-gate-for-a-bulk-scan-alone-priced"]
    description:
      why: "F177 takes F147's share of a link whatever competes, so at M40's exit each Zen1 member's part of a whole scan alone read 35 MiB a second over its 1 GbE link, against 131 unpaced."
      what: "A link's gate for Bulk, unpaced while nothing above Bulk is sent on the link, is priced against F147's share, one and two members answering one client, and kept or rejected by its rule."
      details: "Filed 2026-12-27 by the user's decision at M40's delivery: the link's quarter kept for M40, this spike after it (m40-exit.md's decisions). X43's leg 3 rejected a link's gate at 3.7 to 3.8 times the share's Standard p99 where two members answered one client; a scan alone was not its question. Method: X43's link leg at holds from milliseconds to a second, then M23's harness, Big alone and the cell beside a whole scan of Big, the gate against the share."
    acceptance:
      - feature: "The spike's predictions and the rule that would change the design are committed before any run"
      - performance: "A Standard connection's p99 beside a Bulk stream under a link's gate, one member and two answering one client, against F147's share, and a Bulk scan alone's rate under the gate, by hold (link-gate-standard-p99-ratio)"
      - feature: "spikes.md's X46 says Reported, and F177's page carries what it settled"
  - id: "I491"
    title: "Item 491: a scrub is called served from the groups one member counts"
    status: done
    docs: ["../../../appendix/resolved/scrub-served-by-every-group.md"]
    description:
      why: "A `PoolStatus` answer sums each member's scrub gauges over the groups it leads, so a read through a non-leader of the control group, or a lead moved between reports, says served early."
      what: "A scrub is called served only once every stripe group the map places has finished it, whichever member answers."
      details: "Filed on `known-issues.md` as item 491 while working I475 (2026-12-13). Reproduced through a member that does not lead the control group, with the control leader's scrub drivers paused; the reproduction row's text is on Resolved #475's page. The lead-move case failed item 475's row once in 40 after its detector cause was fixed (two of three groups counted, the copy gone 752 ms after the scrub read served), so that row and its sibling wait for every group's cursor (`wait_every_group_scrubbed`) until this is fixed; the other seven callers of `wait_scrubbed` do not. `shoaladm`'s scrub wait reads the same `served`. Fixed 2026-12-23 (Resolved #491): every report carries a tally of the groups its gauges were read from (a count and a wrapping sum of their ids), a pool's answer the tally of the stripe groups the map places, and a scrub is served only once the two agree and none is pending, its gauges read from the members heard from lately; a `local` answer names the control leader. The reproduction row failed against the unfixed tree and passes since; item 475's two rows check every group's cursor once `PoolStatus` reads served (`assert_every_group_scrubbed`)."
    acceptance:
      - integration: { text: "A `PoolStatus` read through any member never calls a light scrub served while groups the control leader leads have not begun it (the reproduction row, kept in the suite)", test: "shoal/tests/cluster_fixture.rs::a_scrubs_end_is_not_read_from_one_members_groups" }
        status: met
      - unit: { text: "Scrub figures that count one group twice and miss another are not served", test: "shoal-proto/src/shared/scrub/tests.rs::a_scrub_is_served_only_once_every_placed_group_is_counted_once" }
        status: met
  - id: "scrub-passed-over-figure"
    title: "A scrub's figures say what its passes passed over"
    status: done
    optional: true
    needs: ["I491"]
    docs: ["../../../features/scrub-shortfall.md", "../../../appendix/todos.md#a-scrubs-figures-say-what-its-passes-passed-over"]
    description:
      why: "A pass judges a placement group without a holder its map has down and steps it as done, and its served state reads the same as a pass that reached every holder."
      what: "An operator's scrub wait can tell a pass served short of a holder from one that reached them all."
      details: "Left out of Resolved #475 on purpose, filed in `todos.md` (*A scrub's figures say what its passes passed over*). Only the pass's INFO line counts them now (`passed_over`, `unlisted`). Its shape waited on item 491, which changed what the gauges count: since Resolved #491 every report counts the groups its gauges were read from (`counted`), and a figure of groups passed over would add up beside it. Built 2026-12-23 as F172, replicated (decided with the user): past wire 29 each `ScrubStep` is tag 9, carrying the holders its placement group was judged without, and every copy's cursor counts the groups each pass judged short (`ScrubShortfall`), carried past the retry sidecar's payload and in a snapshot's section 2, which a build before it reads past. A pool's figures say `light_short`, `deep_short` and `*_uncounted`; a scrub short of a holder is still served, and `shoaladm`'s follow and `pools` say so."
    acceptance:
      - unit: { text: "A step past wire 29 carries the holders its placement group was judged without; every copy keeps the pass's count of placement groups judged short, the retry sidecar and a snapshot's section 2 carry it and a build before them still reads both, and a pass with a step that counted nothing reads uncounted", test: "shoal-proto/src/shared/placement_state/tests.rs::a_scrubs_steps_count_what_they_passed_over" }
        status: met
      - integration: { text: "With a holder's node down, a light scrub is served with every placement group it stepped judged short, in PoolStatus and on every copy including the rejoined node's, and the next pass with every node up reads none short", test: "shoal/tests/cluster_fixture.rs::a_scrub_served_short_of_a_holder_says_so_until_a_pass_reaches_it" }
        status: met
      - integration: { text: "Below wire 29 a pass's steps count nothing and its groups read uncounted; once 29 is activated the next pass counts what it passed over", test: "shoal/tests/cluster_fixture.rs::a_scrub_pass_before_wire_29_does_not_count_what_it_passed_over" }
        status: met
      - unit: { text: "shoaladm's scrub follow and pools line say a served scrub was short of a holder, and how many placement groups, and leave it served", test: "shoaladm/src/cluster/actions.rs::a_scrub_served_short_of_a_holder_is_followed_as_served_and_says_so" }
        status: met
  - id: "scrub-follow-asks-leader"
    title: "A scrub follow reads through the leader a local answer names"
    optional: true
    needs: ["I491"]
    docs: ["../../../appendix/todos.md#a-scrub-follow-reads-through-the-leader-a-local-answer-names"]
    description:
      why: "Since item 491 a `PoolStatus` answer from a member that does not lead the control group counts only its own groups, so a scrub followed through it names the leader but never reads done."
      what: "`shoaladm`'s and `shoalctl`'s scrub follow, answered `local`, dials the leader the answer names and reads through it, as the stats tab does, so a follow through any member ends once the scrub is served."
      details: "Left out of Resolved #491 on purpose, filed in `todos.md` (*A scrub follow reads through the leader a local answer names*). `leader_stats` in `shoaladm/src/cluster/stats.rs` is the shape: the caller's dial, the leader's client cached by its address."
    acceptance:
      - unit: "A follow answered `local` reads the scrub's end through the leader the answer names, and keeps the member's answer with a note when the leader cannot be reached"
  - id: "lone-walk-overlay-since-i453"
    title: "bounded_records' lone-row walk tests no overlay since item 453"
    description:
      why: "Since item 453 a standalone insert into an evicted partition reads it back whole, so `every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads`' two overlay cases walk a resident partition and no longer test a lone row under new rows or new over its archive."
      what: "The walk's overlay cases write their rows blind, under a lock every `bounded_records.rs` test takes, and hold their pages to reading the archive, so the overlay path is tested again."
      details: "Found by I481 (2026-12-15) with a probe of the page: 'an archived lone line under new lines' and 'a new lone line over the archive' read 0 archives, the partition resident (`resident 1`). Its siblings in `scan_edges.rs` (`an_overlaid_row_past_half_the_budget_is_served`) and `scan_pages.rs` (`a_row_past_half_the_budget_is_served_on_split_pages`) lost their overlay the same way and were fixed in I481 by arming `faults::blind_sorted_inserts`; both binaries serialize their tests (`turn()`). `bounded_records.rs` has no lock, and `blind_sorted_inserts` is process wide by table, so its fix needs one every test takes, or the case moved to a binary that has one."
    acceptance:
      - integration: { text: "The lone-row walk's two overlay cases read their partition's archive (a page's reads at least one) and hand out the lines a get reads, each lone line a piece of its own", test: "shoal/tests/bounded_records.rs::every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads" }
---
# Found on the way, any time

Defects and optimizations found on the way that no gate waits on, drawn on [the work beside the gates](../whats-left-todo.md#the-work-beside-the-gates).
