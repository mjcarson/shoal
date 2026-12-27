---
id: "review40"
title: "Found by M40's review"
group: "m40steps"
docs: ["../milestones.md#m40-latency-levels-a-request-names"]
nodes:
  - id: "I511"
    title: "Item 511: a client's cancel cancels the retry sent after it at a higher level"
    status: done
    docs: ["../../../appendix/resolved/cancel-bounded-at-arrival.md"]
    description:
      why: "A client's cancel waited as a fence behind its connection's lowest level and took its bound when handled, so a retry sent after it at a higher level was handled first, minted below the bound, and cancelled."
      what: "Every arrival a cancel may cover is minted its attempt as the shard drains it, and the cancel takes its bound there and waits at System, so a retry sent after it is answered; a forward queued after its cancel was handled is followed by the peer cancel."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/cancel-bounded-at-arrival.md`. The workspace run found the first fix broke F75's forward row, since a cancel written with its bundle was now handled before anything of it was forwarded; `flush_forwards` now reads `CancelBoard::bound` and sends the peer cancel behind a covered forward."
    acceptance:
      - integration: { text: "A Standard retry sent after its cancel is answered", test: "shoal/tests/cancel.rs::a_retry_at_a_higher_level_after_a_cancel_is_answered", status: met }
      - integration: { text: "A page whose cancel was handled while it waited in its shard's queue is never read", test: "shoal/tests/scan_frames.rs::a_page_cancelled_in_its_shards_queue_is_never_read", status: met }
      - integration: { text: "A cancel handled before its bundle still follows the bundle's forward to the node that holds it", test: "shoal/tests/cluster_fixture.rs::a_cancel_follows_a_forward_to_the_node_that_holds_it", status: met }
  - id: "I512"
    title: "Item 512: a client's cancel waits behind every connection's Bulk backlog"
    status: done
    docs: ["../../../appendix/resolved/cancel-bounded-at-arrival.md"]
    description:
      why: "A cancel fenced at Bulk waited in Bulk's queue behind every connection's older Bulk messages, taken one every 10 ms or more while a higher level was busy, though F174's page said otherwise."
      what: "A client's cancel waits at System and is taken ahead of every connection's Bulk backlog."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/cancel-bounded-at-arrival.md`."
    acceptance:
      - integration: { text: "A cancel is taken ahead of another client's three hundred Bulk gets", test: "shoal/tests/cancel.rs::a_cancel_is_taken_ahead_of_every_connections_bulk_backlog", status: met }
  - id: "I513"
    title: "Item 513: a replicated apply parked on a partition read waits at its asker's level"
    status: done
    docs: ["../../../appendix/resolved/waits-raised-to-their-waiters.md"]
    description:
      why: "An apply, System's work, parked on a partition read placed at the level of the get that started it, so a Bulk get's read held the apply, and every write behind it, behind the Bulk backlog."
      what: "A read's answer waits at the highest level parked on it, System for an apply, and is raised in the inbox if it is already held."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/waits-raised-to-their-waiters.md`."
    acceptance:
      - integration: { text: "An apply parked on a Bulk get's read goes on ahead of the Bulk backlog", test: "shoal/tests/levels.rs::an_apply_parked_on_a_bulk_read_is_answered_at_system", status: met }
  - id: "I514"
    title: "Item 514: a Critical get parked on a Bulk get's read waits at Bulk"
    status: done
    docs: ["../../../appendix/resolved/waits-raised-to-their-waiters.md"]
    description:
      why: "A Critical or Standard get parked on a read a Bulk get started waited for its answer in Bulk's queue, three seconds behind a Bulk backlog, which F174 listed as a limitation."
      what: "The read's answer is raised to the highest level parked on it, so the Critical get is answered ahead of the Bulk backlog."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/waits-raised-to-their-waiters.md`."
    acceptance:
      - integration: { text: "A Critical get parked on a Bulk get's read is answered ahead of the Bulk backlog", test: "shoal/tests/levels.rs::a_critical_get_parked_on_a_bulk_read_is_answered_at_critical", status: met }
  - id: "I515"
    title: "Item 515: the log's completions wait at Standard"
    status: done
    docs: ["../../../appendix/resolved/waits-raised-to-their-waiters.md"]
    description:
      why: "`DataFlushed` and `WalSealed` took the default placement, Standard, so a write's completion waited behind every Standard request queued before it."
      what: "The log's completions, `DataFlushed`, `WalSealed`, `SegmentCompacted` and `CheckpointWritten`, wait at System."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/waits-raised-to-their-waiters.md`."
    acceptance:
      - integration: { text: "Each of the log's completions waits at System", test: "shoal/tests/levels.rs::the_logs_completions_wait_at_system", status: met }
  - id: "I516"
    title: "Item 516: a Bulk draw displaced from its turn is shed at once"
    status: done
    docs: ["../../../appendix/resolved/leveled-draws-keep-their-bound.md"]
    description:
      why: "A Bulk draw that had waited past the draw's wait, 250 ms, was shed the moment a Standard draw displaced it from its turn, since its limit fell back to the draw's wait."
      what: "A draw once served next or passed over keeps the turn's wait as its limit, and is not shed for being displaced."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/leveled-draws-keep-their-bound.md`."
    acceptance:
      - unit: { text: "A Bulk draw displaced by a Standard draw waits its turn's wait again", test: "shoal-core/src/server/budget.rs::a_draw_displaced_from_its_turn_waits_its_wait_again", status: met }
  - id: "I517"
    title: "Item 517: one overtake forces a Bulk head, and a forced head with no room holds every level off"
    status: done
    docs: ["../../../appendix/resolved/leveled-draws-keep-their-bound.md"]
    description:
      why: "One Standard take forced the Bulk head of the scan budget's turns, and a forced head with no room held Critical and Standard draws off for up to ten seconds, so they were shed."
      what: "Only overtaking sustained for F174's bound forces a head, a forced head holds the rest off for a draw's wait at most, and no draw is shed for that time."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/leveled-draws-keep-their-bound.md`."
    acceptance:
      - unit: { text: "One overtake forces nothing", test: "shoal-core/src/server/turns.rs::one_overtake_forces_nothing", status: met }
      - unit: { text: "A forced head holds the rest off for its hold at most", test: "shoal-core/src/server/turns.rs::a_forced_turn_holds_the_rest_off_for_its_hold_at_most", status: met }
      - unit: { text: "A Critical draw held off by a forced Bulk draw with no room is not shed", test: "shoal-core/src/server/budget.rs::a_draw_held_off_by_a_forced_draw_is_not_shed", status: met }
  - id: "I518"
    title: "Item 518: Bulk pages waiting on their floors shed a Standard page"
    status: done
    docs: ["../../../appendix/resolved/standard-reads-at-their-level.md"]
    description:
      why: "The cap on a shard's pages waiting for their floors and barriers was one for every level, so Bulk pages that filled it shed a Standard page."
      what: "Each level has its own cap, as its places do, and Bulk pages waiting never shed a Standard one."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/standard-reads-at-their-level.md`."
    acceptance:
      - integration: { text: "A Standard page is answered beside Bulk pages filling their cap", test: "shoal/tests/cluster_fixture.rs::bulk_pages_waiting_on_floors_never_shed_a_standard_page", status: met }
  - id: "I519"
    title: "Item 519: a Standard page's map reads are paced as Bulk"
    status: done
    docs: ["../../../appendix/resolved/standard-reads-at-their-level.md"]
    description:
      why: "`map_pace_beside` dropped the page's level, so where a table's maps and archives sit on different devices a Standard or Critical page's map reads took the maps' device's Bulk share."
      what: "A page's map reads take its level, and a Critical page's take nothing of the maps' device's share."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/standard-reads-at-their-level.md`."
    acceptance:
      - unit: { text: "A Critical page's map reads take nothing of the maps' device's share", test: "shoal-core/src/server/tables/walk/reads.rs::a_critical_pages_map_reads_take_nothing_of_the_maps_device", status: met }
  - id: "I520"
    title: "Item 520: a Standard page's partition reads carry Bulk's I/O priority"
    status: done
    docs: ["../../../appendix/resolved/standard-reads-at-their-level.md"]
    description:
      why: "A page's read wave ran in a task spawned without its level, so a Standard or Critical page's partition reads carried best effort 7, Bulk's."
      what: "The read wave runs at its page's level, and its reads carry that level's I/O priority."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/standard-reads-at-their-level.md`."
    acceptance:
      - unit: { text: "A Critical page's reads carry Critical's I/O priority", test: "shoal-core/src/server/tables/walk/reads.rs::a_pages_reads_carry_its_levels_io_priority", status: met }
  - id: "I521"
    title: "Item 521: the log's segment preparations and seals are never counted as Standard I/O"
    status: done
    docs: ["../../../appendix/resolved/standard-reads-at-their-level.md"]
    description:
      why: "A direct log's segment preparation and seal wrote and synced outside any Standard guard, so a device's gate stayed open to Bulk through them."
      what: "Each is held as Standard I/O on its device's pace; a snapshot cut's reads stay uncounted, on F175's limitations."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/standard-reads-at-their-level.md`."
    acceptance:
      - unit: { text: "A direct log's preparations and seals are counted as Standard I/O", test: "shoal-core/src/server/wal/tests.rs::a_direct_wals_preparations_and_seals_are_standard_io", status: met }
  - id: "I522"
    title: "Item 522: a client's Bulk object read across the lane is refused at a reader's bound"
    status: done
    docs: ["../../../appendix/resolved/object-floor-after-the-draw.md"]
    description:
      why: "A client's Bulk read across the object lane was bounded by `object_read_timeout` while its holder still served it at its floor, so it was refused `Unavailable`."
      what: "A Bulk read takes no reader's bound across the lane, as a rebuild's does not, and is answered."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/object-floor-after-the-draw.md`."
    acceptance:
      - unit: { text: "A Bulk read across the lane is answered past a reader's bound", test: "shoal-core/src/server/objects/lane/tests.rs::a_bulk_read_across_the_lane_is_not_refused_at_a_readers_bound", status: met }
  - id: "I523"
    title: "Item 523: a shed Bulk piece is charged its wait at its floor"
    status: done
    docs: ["../../../appendix/resolved/object-floor-after-the-draw.md"]
    description:
      why: "A Bulk piece's floor clock and permit started before its budget draw, so a piece shed for its buffers was charged up to 250 ms of device time and moved the floor's estimate."
      what: "A piece's clock starts once it holds its buffers, and a shed piece is charged nothing."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/object-floor-after-the-draw.md`."
    acceptance:
      - integration: { text: "A Bulk read shed for its buffers takes nothing of its floor", test: "shoal/tests/device_store.rs::a_bulk_read_shed_for_its_buffers_takes_nothing_of_its_floor", status: met }
  - id: "I524"
    title: "Item 524: Bulk lane requests waiting at their floor hold their bodies outside the budget"
    status: done
    docs: ["../../../appendix/resolved/object-floor-after-the-draw.md"]
    description:
      why: "A Bulk lane request held its body in memory while it waited at its floor, outside the object budget, so many waiting requests held memory the budget never counted."
      what: "A request whose body is in memory draws its size before it waits, and a shed one answers Busy and lets its body go."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/object-floor-after-the-draw.md`."
    acceptance:
      - unit: { text: "A Bulk request's body is drawn before it waits at its floor", test: "shoal-core/src/server/objects/lane/tests.rs::a_bulk_requests_body_is_drawn_before_it_waits_at_its_floor", status: met }
  - id: "I526"
    title: "Item 526: a local rebuild's write piece is counted twice at Bulk"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "A local rebuild's or move's write piece was counted at Bulk by its coordinator and again by its executor, so a device's Bulk count read double."
      what: "It is counted once, as it is across the lane."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - integration: { text: "A local rebuild's write is counted once at Bulk", test: "shoal/tests/device_store.rs::a_local_rebuilds_write_is_counted_once_at_bulk", status: met }
  - id: "I527"
    title: "Item 527: a Bulk discard across the lane waits at its floor where a local one runs as an apply"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "The lane judged a request's floor by its level alone, so a Bulk `Reclaim` or `DiscardThrough` across it waited at the floor and timed out, where locally it ran as an apply."
      what: "The lane asks the executor's `applies`, and such a request runs as an apply either way."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - unit: { text: "A Bulk discard through across the lane runs as an apply", test: "shoal-core/src/server/objects/lane/tests.rs::a_bulk_discard_through_across_the_lane_runs_as_an_apply", status: met }
  - id: "I528"
    title: "Item 528: Standard's held and forced figures count every internal message"
    status: done
    docs: ["../../../appendix/resolved/level-figures-attributed.md"]
    description:
      why: "Every internal message, a scan's steps and the fences among them, was placed and counted at Standard, so Standard's `held` and `forced` counted work no request named."
      what: "Internal messages wait beside Standard, counted at no level, and only what a request's level placed is counted."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/level-figures-attributed.md`."
    acceptance:
      - unit: { text: "Only a request's message is counted at its level", test: "shoal-core/src/server/shard/inbox.rs::only_a_requests_message_is_counted_at_its_level", status: met }
  - id: "I529"
    title: "Item 529: a Critical bundle refused for its grant is counted as a Critical answer"
    status: done
    docs: ["../../../appendix/resolved/level-figures-attributed.md"]
    description:
      why: "A shard metered a bundle at its named level before `authorize` refused it, so a Critical bundle without its grant was counted and timed as a Critical answer."
      what: "A bundle is metered at the level its inbox placed it, Standard where its principal may not name Critical."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/level-figures-attributed.md`."
    acceptance:
      - integration: { text: "A Critical bundle refused for its grant is counted at Standard", test: "shoal/tests/authorization.rs::a_critical_request_without_its_grant_is_refused", status: met }
  - id: "I530"
    title: "Item 530: every activation grants the inventory's scan and critical again"
    status: done
    docs: ["../../../appendix/resolved/seeded-grants-on-crossing.md"]
    description:
      why: "`shoaladm upgrade --activate` granted the inventory's `scan` and `critical` on every activation, undoing any revoke an operator had made since."
      what: "An activation grants only what it crosses or what a bootstrap left unfinished, recorded as the wire the seeded grants reached (`seeded_through`)."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/seeded-grants-on-crossing.md`."
    acceptance:
      - unit: { text: "An activation grants only what it crosses or what is owed", test: "shoaladm/src/deploy/ops.rs::an_activation_grants_only_what_it_crosses", status: met }
  - id: "I531"
    title: "Item 531: a client's Critical bundles wait on each other's connections"
    status: done
    docs: ["../../../appendix/resolved/critical-checkout-in-order.md"]
    description:
      why: "A bundle reaching two nodes checked their pools out in its own order, so bundles in opposite orders each held one node's two Critical connections and waited out a checkout's second."
      what: "A bundle takes its nodes' connections in node order, and no Critical bundle waits on another's."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/critical-checkout-in-order.md`."
    acceptance:
      - integration: { text: "Critical bundles reaching two nodes never wait on each other's connections", test: "shoal/tests/cluster_fixture.rs::critical_bundles_reaching_two_nodes_never_wait_on_each_others_connections", status: met }
  - id: "I532"
    title: "Item 532: an object handle's listing ignores its level"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "`Objects::list()` built its listing without the handle's level, so a listing through a Critical handle ran at Bulk with no grant."
      what: "A handle's listing carries its level, and a Critical one is refused without `critical`."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - integration: { text: "A listing through a Critical handle needs its grant", test: "shoal/tests/listings.rs::a_critical_object_or_listing_needs_its_grant", status: met }
  - id: "I533"
    title: "Item 533: SHQL's completion offers AT again after a level"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "After `AT CRITICAL` completion went back to its first state and offered `AT` again, which the parser then refuses."
      what: "Completion offers `AT` once, and nothing after a level it cannot read."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - unit: { text: "Completion offers AT once", test: "shoal-proto/src/shared/queries/parser/complete/tests.rs::an_at_is_offered_once", status: met }
  - id: "I534"
    title: "Item 534: levels.bulk.hold is never checked"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "A hold of nothing, which opens a device to Bulk the instant Standard I/O ends, or of hours, which pins Bulk to its floor, was taken."
      what: "A hold of nothing or past a second is refused by name at a node's start."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - unit: { text: "A hold of nothing or past a second is refused", test: "shoal-core/src/server/conf.rs::a_bulk_hold_of_none_or_past_a_second_is_refused", status: met }
  - id: "I535"
    title: "Item 535: a look at a device's gate can open it as a Standard I/O ends"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "An I/O's end dropped its in-flight count before it counted its end, so a look between the two, or on another shard, could open the gate with the I/O just ended unseen."
      what: "An I/O's end is counted before its in-flight count drops, and a look orders its reads so it never opens the gate at an end."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - unit: { text: "A look never opens the gate as an I/O ends", test: "shoal-core/src/server/scans.rs::a_look_never_opens_the_gate_as_an_io_ends", status: met }
  - id: "I536"
    title: "Item 536: the bench's scan event level has the wrong default and is refused with the walk for every table"
    status: done
    docs: ["../../../appendix/resolved/m40-review-edges.md"]
    description:
      why: "`--event-level`'s documented default was Bulk though an ordered event's is Standard, and the spec refused it with the admin walk even where the walk never reads the table."
      what: "Its default is the default of what it reads, and the bench refuses it only where the walk would read its table."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/m40-review-edges.md`."
    acceptance:
      - unit: { text: "The event's level is refused only where the walk reads its table", test: "shoaladm/src/bench/orchestrate.rs::a_scan_events_level_is_refused_only_where_the_walk_reads_its_table", status: met }
      - unit: { text: "The spec takes the event's level with the walk", test: "shoal-loadgen/src/spec.rs::a_level_with_the_admin_walk_is_refused", status: met }
  - id: "I546"
    title: "Item 546: a Bulk get of a cold partition over its shard's budget is never answered"
    status: done
    docs: ["../../../appendix/resolved/waits-raised-to-their-waiters.md"]
    description:
      why: "A landed read's marking was taken ahead of the queries it released, so on a shard over its memory budget the partition was evicted before a Bulk get replayed, read again, for good."
      what: "A landed read's `MarkEvictable` is a fence behind the lowest level it released, so every query it released is served first."
      details: "Found by M40's review (2026-12-27), reproduced on the tree before the fix and fixed in m40-review's commit; its page is `docs/src/appendix/resolved/waits-raised-to-their-waiters.md`."
    acceptance:
      - integration: { text: "A Bulk get of a cold partition is answered over the memory budget", test: "shoal/tests/levels.rs::a_bulk_get_of_a_cold_partition_is_answered_over_the_memory_budget", status: met }
      - unit: { text: "A fence at the lowest level before it follows all of them", test: "shoal-core/src/server/shard/inbox.rs::a_fence_at_the_lowest_level_before_it_follows_all_of_them", status: met }
---
# Found by M40's review

What M40's review found (2026-12-27) and fixed in its own change, each reproduced on the tree before its fix: seven
reviewers read M40's whole change, F173 to F181, six by area and one for what a client could reach by naming a level.
What it filed and left open is drawn in [Found on the way](scans-found.md): items 525, 537 to 545 and 547, and Q64.
