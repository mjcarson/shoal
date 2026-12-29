---
id: "scans-finish"
title: "Before the merge"
group: "scans-plan"
collapsed: false
docs: ["../whats-left-todo.md#before-the-merge"]
description:
  why: "ScanSupport merges into the base the filesystem plan builds on, and scans and its latency levels still have defects that lose data, read the wrong type, stall a cluster or let a request escape its level."
  what: "Every High and Medium defect of scans and levels, and the small fixes to levels' grants and wire, are fixed before the merge, so scans ships mostly ready for production."
  details: "Drawn 2026-12-28 with the user, wrapping up the scans plan before the filesystem plan. M27's delivery is the other work left in this plan. Everything else unfinished was carried to the filesystem plan's groups scans-fixes, scans-opts and scans-features, after its gates."
nodes:
  - id: "I506"
    title: "Item 506: a delete of an archived row of a sorted partition in pieces comes back after a restart on XFS"
    status: done
    docs: ["../../../appendix/resolved/tombstones-swept-under-a-read.md"]
    description:
      why: "An acknowledged delete of an archived line of a sorted partition held in pieces came back after a restart when the node's storage was on XFS: every read before the restart found the line gone, and the restarted node served it again until its next start."
      what: "A delete into a sorted partition in pieces holds across a restart on any filesystem, a read in flight across the start's merge landing under the delete's tombstone, and O227's row passes from the workspace's build on the Optane."
      details: "Found by O227's workspace run (2026-12-23). Its `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` fails every time from `/optane/shoal-target` and passes from `target/` on btrfs. The same binary, with its test directory moved by a symlink, fails on XFS and passes on btrfs. Reproduced on the tree before O227 (`8afc7fd8`); the rows and logs are in `../shoal-benchmarks/shoal-spike-scan/results/o227/i506-*`. Kept in the scans plan before the merge, 2026-12-28. ~~It needs the delete's log merged by the node that wrote it~~: corrected by the fix, a stop never rotates its log, so in every variant the restarted node merged it right after its start, and the hold kept the delete only because the restarted node's first read landed before that merge.\n\nFixed 2026-12-28 (Resolved #506, docs/src/appendix/resolved/tombstones-swept-under-a-read.md). Cause: a start replays the delete as a tombstone over the partition's archive and merges the log right after; a get asked at once looks the partition up and reads its pieces, and where the merge landed first, as the Optane's XFS let it in about 2 ms where btrfs took 13.5, its marking (`mark_evictable`) swept the tombstone while the read was in flight (`blocked`), and the read landed with the pre-merge pieces under nothing. The merged pieces were always right: a third start counted 1,999 lines. Fix: a marking passes over a partition a read, decode or parked query is in flight for (`read_in_flight`), neither sweeping nor listing it, and the read's landing marks it; `fail_partition` lists it if evictable. A new fault, `faults::hold_read_landings`, holds a table's reads once read. Reproduced first: the row reading right after the restart failed on the Optane (the deleted line right after a restart) and passed on btrfs; the row holding a read across the merge failed on both (2,000 lines where 1,999). Both pass since, with `piece_merges` whole on XFS and btrfs, `shoal-core`'s tables unit tests (427), `cargo check --workspace --all-targets` and the two recursion-limit checks. Workspace run at six threads in /optane/shoal-target, europa's tmdb node running (23:13:43 to 00:08:15): 4,090 tests, 4,089 passed, 68 ignored; the one failure is item 501's row, failing alone two times in three on the Optane and once in `target/`, as before the change; O227's row passed there."
    acceptance:
      - integration: { text: "A row that deletes an archived line of a sorted partition in pieces, lets its log merge, and stops and starts the node with its directory on XFS finds the line gone and the partition a line shorter, and fails before the fix", test: "shoal/tests/piece_merges.rs::a_delete_merged_into_pieces_holds_across_a_restart" }
        status: met
      - integration: { text: "`writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` passes from a build whose test directory is on the Optane's XFS", test: "shoal/tests/piece_merges.rs::writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy" }
        status: met
  - id: "I503"
    title: "Item 503: a standalone node never judges the row types its archives were written as"
    status: done
    docs: ["../../../appendix/resolved/standalone-table-fingerprints.md"]
    description:
      why: "A standalone node records no table fingerprint beside its data, so a build whose row type changed starts over archives of the old layout, and since O225 a walk reads them as the new type with no validation."
      what: "A standalone node refuses to start a build whose table's row type differs from the one its archives were written as, naming the table, as a cluster refuses a build without its committed schema."
      details: "Filed 2026-12-22 by O225, reading where SCHEMA_FINGERPRINT and table_fingerprints are read (a client's handshake and a cluster's committed schema alone), as item 503 in docs/src/appendix/known-issues.md.\n\nEstablished by reading; not reproduced. Before O225 every read of such an archive was validated, which refused it where its bytes did not hold as the new type; since O225 a walk trusts a verified checksum, so a scan, aggregate, listing or backup reads the old bytes as the new type, while a get still refuses them. Fix direction: keep each table's fingerprint beside its archives and refuse a start whose table's differs, or mark an archive with it in the format 2 header's reserved word.\n\nFixed 2026-12-28 (Resolved #503, docs/src/appendix/resolved/standalone-table-fingerprints.md). Decided with the user: judge by each table's own fingerprint (the cluster's rule), persistent tables only, no override, and migration a later node in shoal/filesystem (`table-row-migration`). The marker records `tables`, each persistent table's fingerprint by name, format still 3. `StorageMeta::record_tables` judges it right after the claim on a standalone start, before the devices, the control plane, a rehome, the sweep or any shard opens a table's file, and `export_standalone` judges it before its target and its fold: a table served at another fingerprint refuses with `TableRowChanged`, naming each; one never served is added; one no longer served is kept; a marker from before the fix adopts. Reproduced first: a build whose row gained a field started over the folded archives and exited cleanly (with the rows still in the intent logs it started and failed at replay). It passes since, beside a row for an appended table and four unit tests in `server::meta`."
    acceptance:
      - integration: { text: "A standalone node whose table's row type changed since its archives were written refuses to start, naming the table, and starts again under the build that wrote them", test: "shoal/tests/storage_meta.rs::a_changed_row_is_refused_and_its_writer_starts_again" }
        status: met
  - id: "I494"
    title: "Item 494: a restarted member handed its leads back while it still applies"
    status: done
    docs: ["../../../appendix/resolved/handback-waits-for-apply.md"]
    description:
      why: "The lead balancer hands a group back to its preferred voter once that voter's matched log is within `BALANCE_LAG` of the leader's, and `MayLead` answers only for the disk and the links, so a member restarted behind is handed its leads while it still applies tens of thousands of entries, and the group's writes, and a closed-loop client's whole load, wait behind its backlog."
      what: "A lead is handed back only to a voter whose copy has applied what it was told committed, within `BALANCE_LAG`, so a returning member takes its leads once it has caught up."
      details: "Found by I483's lab run (2026-12-17), by reading the source (`groups.rs`, the balancer and the `MayLead` answer) and on the lab. In every round that stopped titan 25 to 29 s under rw50 at 16 a bundle, the load fell under 2,000 inserts a second, often to none, for 2 to 23 s, each stall beginning within a second of europa handing titan a lead. Fixed 2026-12-28 (Resolved #494, docs/src/appendix/resolved/handback-waits-for-apply.md): `MayLead` answers no while the copy's applied is more than `BALANCE_LAG` short of the greater of its local and cluster commit, logging the refusal at INFO; an ask never sent or not answered within `MAY_LEAD_TIMEOUT` is a no, an older build's refusal still a yes; a refused group is asked again after `MAY_LEAD_RETRY` (10 s), `handed_back` holding each group's next try. A new fault, `faults::hold_applies` (the fixture's `HOLD_APPLIES on|off`), holds a node's apply batches on openraft's state machine task, so its copies are fed and matched and apply nothing. The fixture row failed against the unfixed tree, node zero naming node one the leader of a group it had applied to 7 of 110, and passes since beside the five balancer rows. Decided with the user: retry 10 s after a refusal, no answer a no, the fixture row the evidence with no lab run."
    acceptance:
      - unit: { text: "A copy whose applied index is more than `BALANCE_LAG` short of what it was told committed answers `MayLead` no; one within it answers yes, as the disk and link rules still decide", test: "shoal-core/src/server/shard/groups.rs::a_copy_still_applying_may_not_lead" }
        status: met
      - unit: { text: "A `MayLead` ask that times out or is never sent is a no; a refusal from the peer, as an older build gives, is a yes", test: "shoal-core/src/server/shard/groups.rs::an_unanswered_may_lead_keeps_the_lead" }
        status: met
      - integration: { text: "A member that holds the log but whose applies are held is handed no group it is still applying, past the settle and two intervals; once it applies, it leads its share again within 60 s", test: "shoal/tests/cluster_fixture.rs::a_lead_is_handed_back_only_once_its_member_has_applied" }
        status: met
      - integration: { text: "The balancer's rows still pass: `a_returning_node_is_handed_back_its_groups`, `leads_follow_the_members_lead_weights`, `a_node_under_the_append_reserve_leads_nothing_and_serves`, `a_node_with_slow_links_hands_its_leads_on`, `a_routed_clients_strong_reads_follow_a_lead_moved_back`", test: "shoal/tests/cluster_fixture.rs::a_returning_node_is_handed_back_its_groups" }
        status: met
  - id: "I502"
    title: "Item 502: an object executor's full mailbox drops a map install in silence"
    status: done
    docs: ["../../../appendix/resolved/map-kept-past-a-full-mailbox.md"]
    description:
      why: "`ObjectStore::install_map` hands each object executor the node's new map with a `let _ = try_send` on its `kanal::bounded(4096)` mailbox, so a full mailbox drops the install and the executor's lanes dial members by the map before it until another is installed."
      what: "An object executor comes to hold the newest map the node installed, whether or not its mailbox had room when it was installed."
      details: "Filed 2026-12-21 by I489, reading the unjudged `try_send`s on bounded channels, as item 502 in `docs/src/appendix/known-issues.md`.\n\nEstablished by reading; not reproduced. `ShrinkCache` is sent the same way and is harmless, since the limit it acts on is an atomic set beside it. Fix direction: keep the newest map where every executor reads it and send the message only as a wake, or judge the send by `Ok(true)` and send a map not taken again.\n\nFixed 2026-12-28 (Resolved #502, docs/src/appendix/resolved/map-kept-past-a-full-mailbox.md), by the first direction. `NewestMap` (`objects/lane.rs`) keeps the newest map the node installed behind a mutex, with a count of the maps kept, and refuses only an older map. `install_map` keeps the map there, then wakes each executor with `Message::NewMap`, judging each send (`Ok(false)` is a full mailbox, whose lanes read the map before their next dial). `Lanes::refresh` takes the newest map whenever the count has moved, on the wake and before every read of the map, in `send` and `classed`. `yield_caches`'s `ShrinkCache` send is judged explicitly, its behaviour unchanged. Reproduced first: with one executor held by a blocking job and its mailbox filled (4,097 messages, since kanal hands one send straight to a waiting receiver), a map installed then was dropped and a request for the slice it named was refused `Unavailable`. It passes since. `shoal-core`'s lib suite: 1,037 passed, 3 ignored. Decided with the user: no lab A/B for the one Relaxed load it adds beside an Arc clone."
    acceptance:
      - unit: { text: "A map installed while an object executor's mailbox is full is the map that executor holds once its mailbox drains", test: "shoal-core/src/server/objects/lane/tests.rs::a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by" }
        status: met
  - id: "I548"
    title: "Item 548: a scrub asked of a pool with nothing placed is never called served"
    status: done
    docs: ["../../../appendix/resolved/empty-pool-scrub-served.md"]
    description:
      why: "A pool's scrub is served once a counted group has reported the request, and a pool no bucket is bound to counts none, so following its scrub never ends and the bench's deep_scrub runs out its timeout."
      what: "A scrub asked of a pool whose map places no group is served at once, and the bench's deep_scrub finishes on a cluster with such a pool."
      details: "Filed 2026-12-27 by M40's exit, whose drivers ran a deep scrub of fast and bulk on the tmdb schema: fast's 90 groups finished in about 100 s beside gets at concurrency 16, and the arm ran out its 1,200 s as unfinished, bulk never served. As old as the object store's follow (deep_against needs a counted group since F68 to F114); M23's exit's unfinished deep scrub had the same bulk. The exit measured its scrub with bulk left out (m23-lab.sh DRIVERS_NO_BULK=1). Fixed 2026-12-28 (Resolved #548, docs/src/appendix/resolved/empty-pool-scrub-served.md), in the admin's judgement alone, with no wire change: ScrubFigures::served holds at once where nothing_to_scrub does (no group placed, none counted, the kind's against None and none pending), and PoolReadiness::scrub_served never reads an answer with no source, one from before item 491, as nothing placed. shoaladm's follow names such a pool \"nothing placed: no bucket is bound to it\". The three rows failed against the unfixed tree and pass since; the fixture row passes alone in 39 s, and the eleven fixture rows that ask or read a scrub pass beside it. Decided with the user: criterion 2 met by the fixture row, which asks a deep scrub of every pool as deep_scrub does and judges each by PoolReadiness::scrub_served as Follow::Scrub does, and the shoaladm follow row, with no lab run of the bench."
    acceptance:
      - unit: { text: "ScrubFigures::served is true for a request of a pool with nothing placed and nothing counted, by a row in shoal-proto's scrub tests", test: "shoal-proto/src/shared/scrub/tests.rs::a_scrub_of_a_pool_with_nothing_placed_is_served_at_once" }
        status: met
      - integration: { text: "The bench's deep_scrub on a cluster with a pool no bucket is bound to finishes once the bound pools' groups are served", test: "shoal/tests/cluster_fixture.rs::a_scrub_of_a_pool_with_nothing_placed_is_served_at_once" }
        status: met
  - id: "I549"
    title: "Item 549: a failed device's rebuild beside light gets halves their rate and raises their p99 four times"
    status: "done"
    docs: ["../../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times", "../../../appendix/resolved/device-gate-by-drive.md"]
    needs: ["i549-cause"]
    description:
      why: "With a pool device failed, the gets beside its moves fall to half their rate and four times their p99 at 2 in flight, and 1.41 times at saturation, past W7's budget, while a scrub of the same pool costs them nothing."
      what: "A solid state device's gate is kept by the drive under its volume, so the Standard I/O of every volume on a drive shuts Bulk on all of them. Measured on i549-cause's harness, it bought the gets beside a failed device's moves nothing measurable, so their cost is drawn again as i549-rest."
      details: "Filed 2026-12-27 by M40's exit on the tmdb schema's side cluster at 4a52dd19, get100 of 1 MiB objects, two rounds (shoal-spike-scan/results/m40/exit-drivers.md): at 2 in flight the gets fell from 242 a second to 130, their p99 from 21.3 ms to 86.9 [76.5, 97.3]; at 16 from 413 to 355, their p99 from 159 ms to 224 [185, 263]. A deep scrub left them at 0.97 and 1.00. Its cause isolated by i549-cause (2026-12-27, four rounds a side, shoal-spike-scan/results/m40/i549-drivers.md): the rebuild's own I/O at its unpaced rate. At the defaults the gets ran at 0.573 of before and their p99 2.79 times; with every gate shut (hold 1s) 0.832 and 1.50; with the rebuild held to 16 MiB a second (recovery_ceiling) 0.803 and 1.57, both disjoint from the defaults. A failed device's copies move by host to the host's other pool volume, whose gate is its own (a filesystem's major:minor) though it shares titan's one 970 EVO with the tables, so it stayed open (0.986) and its writes went unpaced up to the 256 MiB a second ceiling. Decided with the user on 2026-12-28: the fix tried first is a gate kept by the drive under a volume (the probe already finds the disk through sysfs), measured on i549-cause's harness against W7's budget and the rebuild's time; a lower solid state recovery ceiling (16 MiB settled the moves in 302 s against 91) and O252's learned hold, carried to the filesystem plan, are the fallbacks. A floor alone left the moves unfinished at 400 s. Left beside a slowed rebuild: 0.80 to 0.83 of the rate and 1.5 times the p99, the failed device's own gets and the slowed rebuild not told apart. Delivered with M40 as filed, by the user's decision of 2026-12-28. Its page is known-issues.md's item 549. Fixed in part on 2026-12-28 (9c3b3718, docs/src/appendix/resolved/device-gate-by-drive.md): every pace keyed by the whole disk sysfs finds under a volume (probe::drive_of), each volume's drive logged once at INFO; on the lab every node keyed titan's and hyperion's /, /xfs and /xfs2 as 259:0. Its A/B on i549-cause's harness (2026-12-28 06:51 to 08:06, four rounds a side at 2 and 16 in flight, the fix's parent 338166ef against the fix, predictions and their addendum committed first; shoal-spike-scan/results/m40/i549-fix-drivers.md, data ../shoal-benchmarks/shoal-spike-scan/results/i549-fix) found no difference in the gets: 0.575 [0.516, 0.622] of their rate and 3.94 [2.98, 4.86] times their p99 at 2 in flight against 0.579 and 3.53, 0.882 and 1.54 at 16 against 0.855 and 1.96, every pair overlapping and past W7's 1.10 times; only the moves at 16 settled later, 117 s [114, 123] against 103 [91.1, 109]. Titan's gate was shut for 0.028 of the rebuild's takes: its drive carries almost none of the gets' reads (they read from europa's and hyperion's copies), and its Standard I/O is the tables' WAL, much of it the moves' own commits, run in turn with each move's Bulk writes. The predictions' rule that a shut share under 0.5 meant the side did not run was withdrawn by the addendum, every node having logged its volumes by drive. As decided with the user on 2026-12-28 for a miss: the drive's gate ships, the W7 criteria are recorded unmet, and the cost, now all of it, is drawn again as i549-rest with the fallbacks."
    acceptance:
      - performance: { text: "The drivers' device_fail arm at 2 in flight on a side whose gate stays shut between gets against the defaults says which cause it is, its rounds disjoint or not", status: met, test: "shoal-spike-scan/results/m40/i549-drivers.md" }
      - unit: { text: "Two roots on volumes of one drive share one gate, so a Standard read on one shuts Bulk on the other within its hold, and roots on two drives keep a gate each", status: met, test: "shoal-core/src/server/scans.rs::two_volumes_of_one_drive_share_its_gate" }
      - performance: { text: "With the cause fixed, the gets' p99 during a failed device's moves within W7's budget of before at 2 in flight (failure-get-p99-ratio)", metric: "failure-get-p99-ratio", at-most: 1.1, test: "shoal-spike-scan/results/m40/i549-fix-drivers.md" }
      - performance: { text: "With the cause fixed, the gets' p99 during a failed device's moves within W7's budget of before at 16 in flight (failure-get-p99-ratio-16)", metric: "failure-get-p99-ratio-16", at-most: 1.1, test: "shoal-spike-scan/results/m40/i549-fix-drivers.md" }
    performance:
      labels: ["A pace a volume (338166ef)", "A pace a drive (9c3b3718)"]
      note: "m23-lab.sh DRIVERS_ONLY on the tmdb schema's side cluster (europa, titan, hyperion; tmdb held), 2026-12-28 06:51 to 08:06, get100 of 1 MiB objects, titan's /xfs failed 34.8 s into each arm, four rounds a side, each figure [median, lo, hi] paired within its run (shoal-spike-scan/results/m40/i549-fix-drivers.md). Every pair overlaps but the moves at 16 in flight."
      metrics:
        - { name: "The gets' rate during a failed device's moves over before, at 2 in flight", key: "failure-gets-ratio", better: higher, before: [0.579, 0.495, 0.585], after: [0.575, 0.516, 0.622] }
        - { name: "The gets' p99 during a failed device's moves over before, at 2 in flight", key: "failure-get-p99-ratio", better: lower, before: [3.53, 3.17, 5.76], after: [3.94, 2.98, 4.86] }
        - { name: "The gets' rate during a failed device's moves over before, at 16 in flight", key: "failure-gets-ratio-16", better: higher, before: [0.855, 0.823, 0.891], after: [0.882, 0.851, 0.898] }
        - { name: "The gets' p99 during a failed device's moves over before, at 16 in flight", key: "failure-get-p99-ratio-16", better: lower, before: [1.96, 1.2, 2.33], after: [1.54, 1.17, 1.96] }
        - { name: "A failed device's moves settled after, at 16 in flight", key: "failure-moves-s-16", unit: s, better: lower, before: [103, 91.1, 109], after: [117, 114, 123] }
  - id: "Q67"
    title: "Q67 Whether Standard on a kind whose default is Bulk needs a grant"
    docs: ["../contract.md#questions-to-answer", "../latency-levels.md#questions-for-q63"]
    description:
      why: "Q63 took Standard and Bulk without a grant since a client may always ask for less, but for a whole scan, a listing or an aggregate, whose default is Bulk, Standard asks for more (item 537)."
      what: "Settled with the user: whether naming a level above a kind's default takes a grant, or Standard scans are held to a share of their own, recorded on contract.md."
      details: "Opened 2026-12-27 by M40's security review as Q64, with the user, who chose to file item 537 and draw this question rather than change Q63's answer; Q63 stands meanwhile. Renumbered Q67 on 2026-12-28 with the user, since the shoalctl plan's Q64 came first and the filesystem plan holds Q66. contract.md's Q67 row and latency-levels.md's questions name it."
    acceptance:
      - feature: "contract.md's Q67 row says Settled, and its record says what a Standard scan, listing or aggregate needs"
  - id: "I537"
    title: "Item 537: naming Standard on a scan, listing or aggregate needs no grant and escapes every Bulk limit"
    docs: ["../../../appendix/known-issues.md#537-naming-standard-on-a-scan-listing-or-aggregate-needs-no-grant-and-escapes-every-bulk-limit"]
    needs: ["Q67"]
    description:
      why: "A whole scan's, a listing's and an aggregate's default is Bulk, yet naming Standard takes no grant and escapes Bulk's places, every device's gate and F147's link share, and keeps Bulk's gate shut for everyone."
      what: "Q67's answer is built: a grant for a level above a kind's default, or Standard scans held to a share of their own."
      details: "Filed 2026-12-27 by M40's review. Found by M40's security review. Q63 settled that Standard takes no grant since a client may always ask for less, which does not hold where a kind's default is Bulk; Q63 stands until Q67 (filed as Q64, renumbered 2026-12-28) is answered. Its page is known-issues.md's item 537."
    acceptance:
      - integration: "A client naming Standard on a whole scan is served as Q67 decided, by a row beside a Bulk scan of another tenant"
  - id: "I538"
    title: "Item 538: whether a connection may name Critical is judged by its principal once, at its handshake"
    status: done
    docs: ["../../../appendix/resolved/critical-judged-by-table.md"]
    description:
      why: "A principal granted `critical` on any table has its Critical-named messages ordered at Critical whatever table they name, its flagged connections' relays in Critical's queue, and a grant or revoke since the hello half seen."
      what: "Each message naming Critical is judged where its shard drains it, against its own table's or bucket's grant now; a Critical connection carries Critical bundles alone, and is closed at its next frame after a revoke."
      details: "Filed 2026-12-27 by M40's review. A grant or revoke after the hello is seen by `authorize` and a routed query at once, and by the inbox and the relays only once the connection is recycled, 5 minutes idle and 30 at most. Its page was known-issues.md's item 538, in m40-review's commit. Fixed 2026-12-29 (Resolved #538, docs/src/appendix/resolved/critical-judged-by-table.md), as decided with the user that day. A shard judges each message naming Critical as it drains it (`Shard::admits_critical`): a bundle by the tables it names, read only for a principal holding `critical` on some tables and not others and at most 4 KiB of it (`CRITICAL_JUDGED_BUNDLE_BYTES`), a scan's page by its table or a listing's bucket, an object operation by its bucket; the meter judges a bundle the same way. A Critical connection's relays are still judged at the hello, and its read relay ends it on any frame but a Critical bundle, its data or a cancel, and closes it before the frame's body once a recompile of the grants (`grants_compiled`) leaves its principal holding `critical` nowhere. Reproduced at 95659968: a Critical get of a table without the grant was taken first of 1,003, a grant after the hello left the next Critical get last of 1,001, a revoked Critical connection carried the next get on to `authorize`, and a subscription on a Critical connection was answered. No lab A/B, decided with the user: the new work is confined to Critical-named messages of authenticated principals. The criterion is split in its two halves, a test each. Found on the way: item 551, nothing caps the connections a principal holds or how fast it opens them. The workspace run (2026-12-29, its diff over 95659968, in /optane/shoal-target, every tmdb node held together for the tests alone, 01:53:29 to 02:42:18, no Expiry plan added) failed 1 of 4,096: item 501's a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired, which failed alone after once in three; its five new rows passed."
    acceptance:
      - integration: { text: "A Critical get of a table its principal holds no `critical` on waits as Standard", test: "shoal/tests/levels.rs::a_critical_get_of_a_table_without_its_grant_waits_as_standard" }
        status: met
      - integration: { text: "A grant made after the hello is seen at the next message", test: "shoal/tests/levels.rs::a_critical_grant_made_after_the_hello_is_seen_at_the_next_message" }
        status: met
  - id: "I541"
    title: "Item 541: a root whose device the probe cannot read is gated as solid state, with no ceiling"
    docs: ["../../../appendix/known-issues.md#541-a-root-whose-device-the-probe-cannot-read-is-gated-as-solid-state-with-no-ceiling"]
    description:
      why: "A btrfs, ZFS, NFS or overlay root sits on an anonymous device the probe reads as solid state, so a rotational disk under it reads Bulk unpaced while its gate is open, where it kept O208's ceiling before M40."
      what: "A root whose media the probe cannot read keeps a ceiling or is warned of at start, and an inventory can name a root's media."
      details: "Filed 2026-12-27 by M40's review. A root's `media` names it today, but shoaladm renders none. Its page is known-issues.md's item 541, in m40-review's commit."
    acceptance:
      - unit: "`Paces::of` a root whose device the probe cannot read keeps a ceiling, or the node warns that its media is a guess"
  - id: "I547"
    title: "Item 547: a Critical write on a standalone node is answered after every message its loop had queued"
    docs: ["../../../appendix/known-issues.md#547-a-critical-write-on-a-standalone-node-is-answered-after-every-message-its-loop-had-queued"]
    description:
      why: "A write's log I/O is a task in the shard loop's own queue, which glommio runs only when the loop suspends, and the loop never suspends while a message is held, so a Critical write is answered last."
      what: "A write's log I/O is issued as soon as it is spawned, and a Critical write beside a Standard backlog is answered ahead of it."
      details: "Filed 2026-12-27 by M40's review. Older than M40, reproduced by the ignored row `levels::a_critical_writes_answer_is_not_held_behind_the_standard_queue`: the write was handled at about the eightieth message of four thousand and answered last. Either fix moves the loop's share and wants a lab A/B. Its page is known-issues.md's item 547, in m40-review's commit."
    acceptance:
      - integration: { text: "A Critical write's answer is not held behind the Standard queue, by the levels row un-ignored", test: "shoal/tests/levels.rs::a_critical_writes_answer_is_not_held_behind_the_standard_queue" }
  - id: "I540"
    title: "Item 540: below wire 30 a grant naming `critical` beside another privilege drops it in silence"
    status: done
    docs: ["../../../appendix/resolved/grants-refused-below-their-wire.md"]
    description:
      why: "Below wire 30 a grant of `read` and `critical` commits `read` and answers `Applied`, never saying `critical` was held out, and no later activation grants it."
      what: "A grant or revoke naming `critical` below wire 30, or `scan` below 18, beside anything else is refused `WireVersion` by name and commits nothing; `all` below 18 is still committed as reading and writing."
      details: "Filed 2026-12-27 by M40's review. As F151's `scan` was; F173 documents the holding out but not that the operator is never told. Its page was known-issues.md's item 540, in m40-review's commit. Fixed 2026-12-29 (Resolved #540, docs/src/appendix/resolved/grants-refused-below-their-wire.md), as decided with the user that day: refuse both. The proposer judges a grant's or revoke's privileges by `Privileges::committed_at`: one naming `critical` below wire 30 or `scan` below 18 is refused `WireVersion` whole, naming each privilege held out and the version it waits on, and commits nothing, while `all` below 18 still commits reading and writing. `Privileges::GATED` is the one table `held_below` and the refusal's text read; the apply's checks are unchanged. Reproduced at 36721c6b with the two fixture rows rewritten: each row's first grant naming the held privilege was answered Applied. A bootstrap's seeds keep their warned hold-out, out of scope. The workspace run (2026-12-29, its diff over 36721c6b, in /optane/shoal-target, every tmdb node held together for the tests alone, 04:33:36 to 05:22:10, no Expiry plan added) failed 1 of 4,098: item 501's a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired, which failed alone after three times in three; its new and rewritten rows passed."
    acceptance:
      - unit: { text: "A grant of `read` and `critical` at wire 29 is refused, or its reply names `critical` as held out", test: "shoal-proto/src/shared/grants.rs::tests::a_grant_naming_a_privilege_its_wire_holds_out_is_refused_whole" }
        status: met
  - id: "I509"
    title: "Item 509: LatencyLevel::from_byte reads a byte past the three levels as a level, where its doc says none"
    status: done
    docs: ["../../../appendix/resolved/level-byte-past-the-three-levels.md"]
    description:
      why: "LatencyLevel::from_byte reads a byte through the frame header's two level bits, so 5 reads as Critical and 6 as Standard, where its doc promises none for any byte past the three levels."
      what: "Every byte above 3 reads as none, as the doc says, so a later build's new level values are served at a request's default."
      details: "Filed 2026-12-26 by m40-objects (F179), whose object lane head test first asserted the doc's contract for a byte of 9 and failed: left Some(Critical), right None. It costs nothing today: every build writes as_byte, 0 to 3, and the bytes it reads (a forward's preamble, an object lane request's head) come between nodes, judged where the request came in. Fix direction: return none for a byte above 0b11, with a unit test over every byte. Its page was known-issues.md's item 509, in m40-objects' commit. Fixed 2026-12-29 (Resolved #509, docs/src/appendix/resolved/level-byte-past-the-three-levels.md) as filed: from_byte returns none for any byte above 0b11 before it reads the bits through of_flags, still a const fn, its doc unchanged; no byte a build writes changes, so no wire version moves. The unit test over all 256 bytes failed on the unfixed tree at byte 5 (left Some(Critical), right None) and passes since, and the object lane head test asserts again that a level byte of 9 reads as none, as F179 first wrote it. shoal-proto's lib suite 525 passed and 3 ignored, and cargo check --workspace --all-targets is clean; decided with the user: no workspace run, the one new test counted from its diff."
    acceptance:
      - unit: { text: "A byte of every value above 3 reads as none through LatencyLevel::from_byte, by a unit test over all 256", test: "shoal-proto/src/shared/levels.rs::tests::every_byte_past_the_three_levels_reads_as_none" }
        status: met
---
# Before the merge

What ScanSupport fixes before it merges, so scans and its latency levels ship mostly ready for production: the High and Medium defects, and the small fixes to levels' grants and wire. Drawn on [what's left to do](../whats-left-todo.md#before-the-merge). Everything else left open was carried to the filesystem plan on 2026-12-28.
