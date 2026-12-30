---
id: "m27steps"
title: "M27's steps and its exit"
group: "scans-plan"
needs: ["m27-index", "O196", "I434"]
docs: ["../whats-left-todo.md#finishing-m27", "../milestones.md#m27-ordered-scans-by-declared-order", "../declared-order.md"]
nodes:
  - id: "m27-plan"
    title: "The plan's decisions, drawn"
    status: done
    docs: ["../declared-order.md#as-planned-at-m27s-start-2026-11-22"]
    description:
      why: "W8 named a declared order's attributes, index and ordered scan in outline, and left open which tables may declare one, which way a scan reads, how an ordered page rides the wire and what judges the exit."
      what: "Persistent unsorted tables alone declare an order, scans read ascending, an ordered page is a scan of target kind 3 answered in entries of chunk kind 5 behind wire 22 and capability bit 7, and the exit is judged as the first step was."
  - id: "F163"
    title: "F163 A declared order in the schema"
    status: done
    needs: ["m27-plan"]
    docs: ["../../../features/declared-order.md"]
    description:
      why: "A schema cannot say how its partitions should be ordered: every partition's identity is a hash of its whole key, and no type writes bytes that compare as its values do."
      what: "A persistent unsorted table names its placement, order and covered fields and its spread, each refused by name where it breaks a rule; its partitions' identities place one placement value in its tablets on client and node alike, and each row writes its index entry live or archived."
    acceptance:
      - unit: { text: "Every type the derive encodes compares by its bytes as its values do, ascending and descending, alone and composed, and every encoding decodes to its value", test: "shoal-proto/src/shared/traits/ordered_key.rs::every_encoding_compares_as_its_values_do", status: met }
      - unit: { text: "A declared order that names no spread is refused by name where it is declared, and `spread = 1` named is not; each other rule refused by name too", test: "shoal-derive/src/order.rs::a_declaration_without_a_spread_is_refused", status: met }
      - integration: { text: "A declared table's identity is its placement's tablet above its whole key's low bits, the same from a row and from its key, and frozen; every undeclared table's hash is unchanged", test: "shoal/tests/declared_order.rs::a_declared_identity_places_a_value_in_its_tablets", status: met }
      - integration: { text: "Every row's entry reads back as its fields, live and archived alike, and an ordered scan's bounds cover exactly its placement's entries", test: "shoal/tests/declared_order.rs::an_entry_reads_back_as_its_rows_fields", status: met }
      - unit: { text: "A client with no engine compiles a declared table and its ordered scan", test: "shoal-client-check/tests/client_half.rs::a_client_compiles_a_declared_order_and_its_scan", status: met }
  - id: "I435"
    title: "Item 435: a standalone start removed the intent logs a crash left rotated before they were compacted"
    status: done
    needs: ["m27-plan"]
    docs: ["../../../appendix/resolved/replayed-intent-logs-compacted.md"]
    description:
      why: "A start replayed every inactive log into memory and removed it, so its rows were in no archive and no log, and every one was gone at the next start; a standalone index rebuilt from that replay would have been wrong too."
      what: "A start replays each inactive log at its own generation and hands it to the compactor as that generation's job, in order, so only a compaction removes a log."
    acceptance:
      - integration: { text: "Rows replayed from a log a crash left rotated read back after the next start", test: "shoal/tests/persistent_unsorted_table.rs::a_replayed_inactive_log_survives_the_next_restart", status: met }
  - id: "F164"
    title: "F164 The order index kept at apply"
    status: done
    needs: ["F163", "I435"]
    docs: ["../../../features/order-index-at-apply.md"]
    description:
      why: "F162's index is wired to nothing: no apply puts an entry, no compaction commits one, and two keys of one identity in a tablet still share a partition silently."
      what: "A declared table's apply changes its rows and its entries together on every copy, its compactions commit them with the archives, and a key that collides with another in its tablet is refused by name."
    acceptance:
      - integration: { text: "Random inserts, updates and deletes of a declared table leave its index naming exactly its live partitions, resident and archived, through a clean restart", test: "shoal/tests/ordered_index.rs::writes_keep_the_index_naming_its_live_partitions", status: met }
      - integration: { text: "A crash with every write acknowledged leaves no entry without its partition and none missing", test: "shoal/tests/ordered_index.rs::the_index_and_its_rows_change_in_one_apply", status: met }
      - integration: { text: "Two keys with one identity in one tablet: the second is refused `KeyCollision` and its row never reaches an archive", test: "shoal/tests/ordered_index.rs::a_colliding_key_is_refused_by_name", status: met }
      - integration: { text: "Every copy of a declared table keeps its index at apply, refuses a collision and never archives it, and comes back agreeing after a kill", test: "shoal/tests/cluster_fixture.rs::a_declared_tables_copies_keep_their_indexes_at_apply", status: met }
      - perf: "The reference cell of an undeclared table, before and after M27, on titan: no arm's range moved past the other's (taken at M27's exit)"
  - id: "F165"
    title: "F165 The order index carried with its tablet's data"
    status: done
    needs: ["F164"]
    docs: ["../../../features/order-index-carried.md"]
    description:
      why: "An install, a restore, a move, a rehome and a retirement change a tablet's archives without applying its writes, so an index kept only at apply would name partitions its copy no longer holds."
      what: "Every path that changes a tablet's archives makes its entries again from what they hold, crash safely by durable marks, and a scrub finds an index that disagrees with its rows, counts it and marks its tablets for the copy's next start."
    acceptance:
      - integration: { text: "A move's install leaves the spare's index agreeing with what it installed, the copy moved off loses its entries with its records, and a stray entry is found by the group's scrub, counted, marked and mended by the copy's restart (a restore is an install too)", test: "shoal/tests/cluster_fixture.rs::the_index_is_carried_by_an_install_a_drop_and_a_scrub", status: met }
      - integration: { text: "A rehome to fewer executors leaves every executor's index agreeing with its rows", test: "shoal/tests/ordered_index.rs::a_rehome_makes_every_index_again_from_the_archives_it_moved", status: met }
      - integration: { text: "An index whose files are lost, or whose manifest does not check, is made again from its archives at the start", test: "shoal/tests/ordered_index.rs::an_index_lost_or_unreadable_is_made_again_from_its_archives", status: met }
      - unit: { text: "A reconcile puts, removes and corrects a tablet's entries alone, durably, and a later write outranks it", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_reconcile_makes_its_tablets_what_their_archives_hold", status: met }
      - unit: { text: "A tablet's marks survive a reopen until cleared, and a flipped mark refuses the open", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_tablets_marks_survive_a_reopen_until_cleared", status: met }
  - id: "F166"
    title: "F166 An ordered page on the shard"
    status: done
    needs: ["F164"]
    docs: ["../../../features/ordered-pages.md"]
    description:
      why: "No page reads a tablet's partitions in their declared order: a scan page walks a tablet by its keys' hashes."
      what: "A node answers a page of target kind 3 with one placement value's entries in order between its bounds, from the index by default and whole rows on request, paced and budgeted as any scan's page."
    acceptance:
      - unit: { text: "An ordered entry's and its chunk's bytes, the layout and the fingerprint are pinned", test: "shoal-proto/src/shared/ordered.rs::an_ordered_entrys_bytes_are_pinned", status: met }
      - unit: { text: "A page whose tablets, bounds or cursor cannot be right, or that asks partitions or an aggregate, is refused by name", test: "shoal-proto/src/shared/protocol/scan/frame_tests.rs::an_ordered_page_reads_one_tablets_range", status: met }
      - unit: { text: "A body whose entries are out of order, outside their range or under another group hands out nothing", test: "shoal-proto/src/shared/protocol/scan/ordered.rs::an_ordered_page_that_cannot_be_right_hands_out_nothing", status: met }
      - integration: { text: "A placement value's entries are handed out in order between its bounds, a page at a time", test: "shoal/tests/ordered_pages.rs::an_ordered_page_hands_out_a_placement_values_entries_in_order", status: met }
      - integration: { text: "A page of entries reads no partition, resident or after a restart", test: "shoal/tests/ordered_pages.rs::a_covering_page_reads_no_partition", status: met }
      - integration: { text: "A page of whole rows hands its range's rows out in the index's order", test: "shoal/tests/ordered_pages.rs::an_ordered_page_of_whole_rows_reads_them_in_order", status: met }
      - integration: { text: "A page without the table's `scan` grant is refused by name, and one on a connection not granted ordered pages ends it", test: "shoal/tests/ordered_pages.rs::an_ordered_page_on_a_connection_not_granted_one_ends_it", status: met }
  - id: "O197"
    title: "O197 An ordered page of whole rows walks each partition alone"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone"]
    description:
      why: "A page of whole rows walks each entry's partition alone: a message to its shard's loop and a planned walk an entry, beside the read itself. M27's exit measured it: 1,315 rows a second alone after a restart on the side cluster, 12 to 14 partitions a second on a disk in process."
      what: "One walk of a step's partitions, their keys named in the index's order: each looked up alone, its records read in one wave in runs in disk order, and merged and handed out in that order, so a page stopped part way covered a prefix of its step. Applied on 2026-11-23, before M27 is delivered, as the user decided on 2026-11-22."
    acceptance:
      - integration: { text: "A page of whole rows makes one walk a step of its index, never one an entry, and hands its rows out in the index's order", test: "shoal/tests/ordered_pages.rs::an_ordered_page_of_whole_rows_walks_a_step_at_once", status: met }
      - integration: { text: "A page that ends inside a step, by its answer's bytes or a chunk the budget shed, hands every row out once and in order", test: "shoal/tests/ordered_page_sheds.rs::an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row", status: met }
      - unit: { text: "A walk of named keys hands its partitions out in their order, its records in runs, and its capture asks the allocator for nothing", test: "shoal-core/src/server/tables/walk/reads.rs::a_named_walk_hands_out_its_partitions_in_its_order", status: met }
      - perf: { text: "In process, whole rows after a restart read past the before side's fastest read on europa's Optane", metric: ordered-rows-archived, at-least: 3460 }
    performance:
      labels: ["92da10e2", "O197"]
      note: "In process on europa, a standalone node on cpus 12 to 15, every scan setting its default, `what_an_ordered_page_of_whole_rows_costs` (ignored) in each side's release build; four runs a side ABBA over two rounds, every read's median and range, every run's median disjoint. The Optane legs read one sensor's 20,000 rows of about 100 bytes; the disk leg one sensor of 64 written day-major, 1,000 days of about 4 KiB rows (256 MB)."
      metrics:
        - name: Optane, resident whole rows a second
          key: ordered-rows-resident
          better: higher
          before: [24308, 23797, 25148]
          after: [621626, 573898, 640102]
        - name: Optane, whole rows a second after a restart
          key: ordered-rows-archived
          better: higher
          before: [3228, 2827, 3460]
          after: [15022, 13895, 15910]
        - name: Disk, scattered, whole rows a second after a restart
          key: ordered-rows-disk
          better: higher
          before: [231, 150, 332]
          after: [632, 310, 1143]
        - name: Walks a row, Optane
          key: ordered-walks-a-row
          before: 1.0
          after: 0.032
  - id: "I454"
    title: "Item 454: an ordered page shed at a chunk ended by its deadline"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/resolved/ordered-page-shed-ends-by-its-budget.md"]
    description:
      why: "An ordered page of whole rows whose chunk the scan budget shed said it ended `Deadline`, as though its device held it back, so the figures counted a shed as a page out of time."
      what: "A walk refused `Shedding` after the page covered an entry ends it `Budget`, and a shed inside a step's walk ends it at its last whole partition's entry. Found by O197's test on the tree before it, fixed with O197."
    acceptance:
      - integration: { text: "A page of whole rows shed at a chunk ends by its budget, every row once and in order", test: "shoal/tests/ordered_page_sheds.rs::an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row", status: met }
  - id: "F167"
    title: "F167 A client's ordered scan"
    status: done
    needs: ["F166"]
    docs: ["../../../features/client-ordered-scan.md"]
    description:
      why: "A client has no call that reads a placement value's partitions in order, nor one that merges the tablets a spread scatters them over."
      what: "`client.ordered(ReadingScan::under(..))` reads a placement value's partitions in order between bounds, merging its spread's tablets, resumable from its token, on a node or a cluster."
    acceptance:
      - integration: { text: "One value's partitions come out in their encoding's order between bounds, and a limit stops them", test: "shoal/tests/ordered_scans.rs::an_ordered_scan_hands_out_a_placement_values_partitions_in_order", status: met }
      - integration: { text: "N tablets' streams merged hand out one order, each partition once", test: "shoal/tests/ordered_scans.rs::a_spread_scan_merges_its_buckets_in_order", status: met }
      - integration: { text: "Whole rows come out in their order, resident and archived", test: "shoal/tests/ordered_scans.rs::an_ordered_scan_of_whole_rows_reads_them_in_order", status: met }
      - integration: { text: "A checkpoint resumed on a fresh client hands out exactly what was left", test: "shoal/tests/ordered_scans.rs::an_ordered_scan_resumes_from_its_checkpoint", status: met }
      - integration: { text: "A cluster's ordered scan reads every acknowledged write at Quorum and at One, and resumes on a fresh client", test: "shoal/tests/cluster_fixture.rs::an_ordered_scan_reads_a_clusters_placement_value_in_order", status: met }
      - integration: { text: "An ordered scan survives a copy killed part way and a move of its tablet's set", test: "shoal/tests/cluster_fixture.rs::an_ordered_scan_survives_a_move_of_its_tablet", status: met }
      - integration: { text: "A cluster answers no ordered page before wire 22 and answers one after", test: "shoal/tests/cluster_fixture.rs::a_cluster_answers_no_ordered_page_before_its_activation", status: met }
  - id: "F168"
    title: "F168 The bench's ordered kind"
    status: done
    needs: ["F167"]
    docs: ["../../../features/bench-ordered-scans.md"]
    description:
      why: "No bench arm drives an ordered scan, so W7's budget cannot be measured beside one and the exit has nothing to run."
      what: "`shoaladm bench` drives ordered scans of a declared table's placement values as arms of their own and beside another arm by the `scan` event."
    acceptance:
      - integration: { text: "A spec naming no ordered table keeps its digest, and one naming one gains an arm of entries and one of rows", test: "shoal-loadgen/src/spec.rs::a_spec_naming_no_ordered_table_keeps_its_digest", status: met }
      - integration: { text: "An ordered kind reads a placement value the preload wrote a scan, in entries and in rows, and the event's one scan does too", test: "examples/bench_dataset/tests/scans.rs::an_order_kind_reads_placement_values_in_order", status: met }
      - integration: { text: "A run of ordered arms writes a capture of each", test: "examples/bench_dataset/tests/objects.rs::an_ordered_run_writes_a_capture", status: met }
  - id: "F169"
    title: "F169 SHQL's ordered SCAN and shoalctl"
    status: done
    needs: ["F167"]
    docs: ["../../../features/shql-ordered-scan.md"]
    description:
      why: "An operator cannot read a placement value's partitions in order by name: SHQL's `SCAN` walks hash order and shoalctl pages nothing else."
      what: "SHQL's `SCAN <Table> UNDER .. FROM .. TO ..` reads one placement value in order by field names, and shoalctl's query tab pages it."
    acceptance:
      - unit: { text: "An ordered `SCAN` parses its placement, bounds, rows and limit, and a clause that cannot be bound is refused where it is written", test: "shoal-proto/src/shared/queries/parser/tests.rs::an_ordered_scan_names_its_placement_and_bounds", status: met }
      - integration: { text: "SHQL's ordered `SCAN` answers a placement value's entries or rows in order as text, and is refused by name for a field of another role, one left out or a table that declares no order", test: "shoal/tests/ordered_scans.rs::shql_scan_under_reads_a_placement_value_in_order", status: met }
  - id: "I436"
    title: "Item 436: a declared table's order index fell behind its archives across a merge that died, a re-handed segment and a retried refusal"
    status: done
    needs: ["F165"]
    docs: ["../../../appendix/resolved/order-index-follows-its-merges.md"]
    description:
      why: "A merge committed the index after its archives were seen, so a replayed delete found no row to name its entry, and a refusal's repeat reached an archive."
      what: "A merge puts and removes its partitions' entries at its generation and commits them before its archives are seen, every applied write puts its entry, and a refusal's repeat is excluded."
    acceptance:
      - integration: { text: "A merge that dies once its archives are seen leaves an index agreeing with its rows", test: "shoal/tests/ordered_index.rs::a_merge_that_dies_after_its_archives_leaves_the_index_with_them", status: met }
      - integration: { text: "A colliding insert repeated under one identity reaches no copy's archives", test: "shoal/tests/cluster_fixture.rs::a_declared_tables_copies_keep_their_indexes_at_apply", status: met }
  - id: "I437"
    title: "Item 437: an ordered SCAN's keyword after Unicode whitespace panicked its parser"
    status: done
    needs: ["F169"]
    docs: ["../../../appendix/resolved/ordered-scan-keyword-whitespace.md"]
    description:
      why: "A keyword found past Unicode whitespace was sliced past ASCII whitespace alone, inside a character."
      what: "The clause skips what its finder skipped and checks the keyword is there before slicing it."
    acceptance:
      - unit: { text: "A keyword after an ideographic or no-break space is read or refused, never a panic", test: "shoal-proto/src/shared/queries/parser/tests.rs::an_ordered_scans_keyword_after_unicode_whitespace_never_panics", status: met }
  - id: "I438"
    title: "Item 438: an ordered page's removals were no work, and a step read across a mark was handed out"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/resolved/ordered-page-steps-held-to-their-work.md"]
    description:
      why: "A range of removals was read to its end whatever the page's work, offering no core, and a mark set during a step's read let its entries out."
      what: "A removal passed over is 64 bytes of work, every step offers its core, and a step read across a mark is let go."
    acceptance:
      - integration: { text: "A page passing over 2,990 removals ends at its work, and its pages read on to the live entries", test: "shoal/tests/ordered_pages.rs::a_page_passing_over_removals_is_held_to_its_work", status: met }
  - id: "I439"
    title: "Item 439: a client's ordered scan read a failed tablet as finished, dropped a page's entries, read at levels of their own, and sent bounds no node takes"
    status: done
    needs: ["F167"]
    docs: ["../../../appendix/resolved/ordered-stream-edges.md"]
    description:
      why: "The merge read a tablet whose scan failed as finished, a page's error dropped what it gathered, each tablet resolved its own level, and long bounds were refused by every node."
      what: "A tablet's error ends the scan after what a page gathered, the level is resolved once and carried, and bounds are cut to an encoding's most."
    acceptance:
      - integration: { text: "Bounds from a 3,000 byte name are cut to an encoding's most and cover the same entries", test: "shoal/tests/declared_order.rs::an_ordered_scans_long_bounds_are_cut_to_an_encodings_most", status: met }
  - id: "I440"
    title: "Item 440: five edges of the declared order"
    status: done
    needs: ["F169"]
    docs: ["../../../appendix/resolved/ordered-scan-review-edges.md"]
    description:
      why: "An ordered statement read as a table's scan, a u64 past an i64 refused, an SHQL row's group trusted, a field named as the derive's locals, and the pending marks saved out of order."
      what: "Each refused, read, held or renamed, and the marks saved one at a time."
    acceptance:
      - integration: { text: "A table's scan refuses an ordered statement", test: "shoal/tests/ordered_scans.rs::shql_scan_under_reads_a_placement_value_in_order", status: met }
      - unit: { text: "A literal past an i64 that a u64 holds is a value", test: "shoal-proto/src/shared/queries/parser/tests.rs::an_integer_past_an_i64_is_a_u64", status: met }
      - integration: { text: "A table with fields named reader, encoding and cover compiles and reads back", test: "shoal/tests/declared_order.rs::fields_named_as_the_derives_locals_read_back", status: met }
  - id: "I441"
    title: "Item 441: a get, an update or a delete of a key refused as a collision reached the other key's partition"
    status: done
    needs: ["F164"]
    docs: ["../../../appendix/resolved/key-named-beside-its-identity.md"]
    description:
      why: "Those commands carried only a partition's identity, so a key refused as a collision was answered, changed or deleted as the key it collided with: a delete of it removed the other key's row."
      what: "Every query of a declared table names its key's order encoding beside its identity, kept by identity, and every read and apply holds the partition's live row to it: another key's row answers nothing and refuses a write `KeyCollision`, its frame excluded. Undeclared tables' bytes are unchanged; `DECLARED_LAYOUT_VERSION` moved declared fingerprints, the user's choice over a wire version."
    acceptance:
      - integration: { text: "A get, an exists, an update, a delete and a conditional write of a key refused as a collision reach nothing of the other key's row, resident, archived and after a restart", test: "shoal/tests/ordered_index.rs::a_key_refused_as_a_collision_reaches_no_other_keys_row", status: met }
      - integration: { text: "On a cluster a get of the refused key at One and Quorum answers nothing, and its update, delete and conditional delete are refused `KeyCollision` on every copy", test: "shoal/tests/cluster_fixture.rs::a_declared_tables_copies_keep_their_indexes_at_apply", status: met }
      - unit: { text: "A key's name is its row's key encoding, live and archived, ascending and descending, at spreads of one and four", test: "shoal/tests/declared_order.rs::a_key_is_named_as_its_row_encodes_it", status: met }
      - unit: { text: "An undeclared table's queries and intents archive to the bytes frozen before the fix", test: "shoal-core/src/server/tables/partitions.rs::undeclared_queries_and_intents_archive_to_frozen_bytes", status: met }
      - unit: { text: "A declared table's fingerprint is frozen at its layout version", test: "shoal/tests/fingerprint.rs::a_declared_tables_fingerprint_is_frozen_at_its_layout_version", status: met }
  - id: "I442"
    title: "Item 442: a spread's ordered scan held a page's default a tablet"
    status: done
    needs: ["F167"]
    docs: ["../../../appendix/resolved/ordered-spread-shares-its-pages.md"]
    description:
      why: "Every tablet of a spread asked pages of a mebibyte, so a value over 4,096 tablets could hold 8 GiB in its client."
      what: "Pages of entries share 16 MiB between a spread's tablets, at least 16 KiB each."
    acceptance:
      - unit: { text: "A wide spread's tablets ask their share, and a caller's size or whole rows are kept", test: "shoal-client/src/client/scans/ordered.rs::a_spreads_tablets_share_their_pages", status: met }
  - id: "m27-review"
    title: "M27's review and sweep"
    status: done
    needs: ["F165", "F168", "F169", "I436", "I437", "I438", "I439", "I440", "I442"]
    docs: ["../whats-left-todo.md#finishing-m27"]
    description:
      why: "Nothing has read M27's whole change as one, for defects or for what a client or a peer could reach through it."
      what: "A fresh review and a security review of the whole change, every finding reproduced and fixed or filed, and the docs swept."
  - id: "I443"
    title: "Item 443: an ordered page's index reads were paced by its archives' device"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/resolved/ordered-index-paced-by-its-own-device.md"]
    description:
      why: "The index lies beside the maps on the latency root, but its pages took the pace of the device the archives are on, so on a disk's pace an SSD's index read at a disk's cost and a scan of whole rows gave up."
      what: "A table's maps keep the pace of the device they lie on, and the index's reads take it."
    acceptance:
      - integration: { text: "A covering page over archives on another device takes none of their device's pace and its index's own", test: "shoal/tests/ordered_pages.rs::an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on", status: met }
  - id: "I444"
    title: "Item 444: an ordered page of whole rows never ended short for its device"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/resolved/ordered-page-ends-short-when-paced.md"]
    description:
      why: "Each partition is a walk of its own, and no walk of one partition waits a second alone, so a page its device held back read on to its deadline."
      what: "An ordered page sums its walks' and its index's waits and ends short past a second once it covered an entry."
    acceptance:
      - integration: { text: "A page of 24 rows on a ceiling of 32 KiB a second ends short with some of them inside four seconds, and its pages read every row once", test: "shoal/tests/ordered_pages.rs::an_ordered_page_its_device_holds_back_ends_short", status: met }
  - id: "I445"
    title: "Item 445: a scan's reads of its table's map were paced by its archives' device"
    status: done
    needs: ["I392"]
    docs: ["../../../appendix/resolved/scan-map-reads-paced-by-their-device.md"]
    description:
      why: "Found beside item 443: a walk page's map reads took its archives' device's pace and a place among its reads, though the map lies on the latency root."
      what: "A scan's page keeps a second pace for its map's reads where the map lies on another device, so they take that device's share, places and cost, their waits summed with the page's."
    acceptance:
      - integration: { text: "A scan's page over archives on another device takes every byte of its map's reads from its maps' own device's pace, and nothing else of it", test: "shoal/tests/tablet_walk.rs::a_scans_map_reads_are_paced_by_the_device_the_map_lies_on", status: met }
  - id: "I446"
    title: "Item 446: one principal's scans past a shard's places can starve"
    status: done
    needs: ["F148"]
    docs: ["../../../appendix/resolved/scans-served-in-turn.md"]
    description:
      why: "A page that finds its shard's scan places taken is shed at once and its scan waits up to 250 ms, while a scan whose page just ended asks again at once and takes the place back: M27's exit's sixteen ordered scans at once went sixty seconds without a page."
      what: "A freed place is held for the scan of its principal shed longest ago: a scan, known by the identity its pages carry, gives a free place way to another of its principal's waiting with no more places, F148's share a level down, as the user chose on 2026-11-26. Fixed before M27 is delivered, as the user decided on 2026-11-22."
    acceptance:
      - integration: { text: "Six ordered scans of whole rows at once over one place a shard all read every row within a patience of 8 s", test: "shoal/tests/ordered_pages.rs::scans_past_a_shards_places_are_served_in_turn", status: met }
  - id: "I447"
    title: "Item 447: a commit that landed while an order index merged stranded runs"
    status: done
    needs: ["F164"]
    docs: ["../../../appendix/resolved/order-index-merges-strand-no-run.md"]
    description:
      why: "Merges run beside commits, but the rule merged only the newest four runs, so a commit landing under a merge stranded the four it left and levels fell: titan's index on the exit's SSD layout held 51 to 60 runs, and a model passed a manifest's 256 by the 1,016th commit."
      what: "The lowest level that has four adjacent runs merges its oldest four, so levels never fall."
    acceptance:
      - unit: { text: "With each merge landing one to three commits late, 10,000 commits hold three runs a level beside those commits, no level falling", test: "shoal-core/src/server/tables/storage/fs/order_index/merge.rs::commits_landing_during_a_merge_strand_no_run", status: met }
      - unit: { text: "A commit under a merge leaves two runs at rest once every merge due is taken", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_commit_during_a_merge_strands_no_run", status: met }
  - id: "I448"
    title: "Item 448: an order index merged one stretch at a time"
    status: done
    needs: ["I447"]
    docs: ["../../../appendix/resolved/order-index-merges-a-level-at-once.md"]
    description:
      why: "A merge of a high level held every smaller one, so commits piled up behind it past the 256 runs a manifest names, after which every commit was refused and the table's compactor ended on that shard: modelled at the exit's merge speeds within two to thirty hours."
      what: "Merges of different levels run at once, one a level, each a task of its own sharing the queue's time, and a commit at a full manifest merges or waits for one rather than being refused."
    acceptance:
      - unit: { text: "With one merge a level at once and the speed shared, a model of the exit's merge speeds, 16 to 140 commits' entries in a commit's time, holds at most 32 runs over 100,000 commits: 25 to 27", test: "shoal-core/src/server/tables/storage/fs/order_index/merge.rs::one_merge_a_level_holds_the_runs_down", status: met }
      - unit: { text: "A commit landing while a merge of a high level runs is merged with its level's runs, never held behind the large merge", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_commit_under_a_large_merge_is_merged_with_its_level", status: met }
      - integration: { text: "An index committing faster than its merges holds its runs within a manifest and never refuses a commit", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_commit_past_a_full_manifest_waits_for_a_merge", status: met }
      - unit: { text: "A dropped or failed merge gives its stretch back, and a commit with nothing to merge goes on past its hold", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_merge_dropped_or_failed_gives_its_stretch_back", status: met }
      - unit: { text: "Merges of two levels run at once on tasks of their own, and ending the merges waits for both", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::merges_of_two_levels_run_at_once_on_tasks_of_their_own", status: met }
  - id: "I452"
    title: "Item 452: the hotpath build's attribute had moved onto a constant"
    status: done
    needs: ["F165"]
    docs: ["../../../appendix/resolved/hotpath-attribute-on-its-impl.md"]
    description:
      why: "F165 put a constant between `fs.rs`'s `hotpath::measure_all` and the impl block it measures, so no build with `hotpath` had compiled since, and the runbook's check of the engine's future depth could not run."
      what: "The constant sits above the attribute, the `hotpath` builds compile again, and the engine and the bench schema stand within the runbook's depth of 112."
    acceptance:
      - unit: { text: "shoal-core and shoal-bench compile with `hotpath` at a recursion limit of 112, the runbook's two `cargo rustc` lines: shoal-core within 96, the bench schema 105 to 112", status: met }
  - id: "I449"
    title: "Item 449: a device's scan cost a byte taught by a lone small record's read"
    status: done
    needs: ["F128", "F166"]
    docs: ["../../../appendix/resolved/scan-cost-taught-by-device-bytes.md"]
    description:
      why: "An ordered page's index reads never taught its device a cost, so a read of entries alone was held to no share; and a page of whole rows read each partition alone, each read teaching its whole latency over a record of about 150 bytes: the cost climbed from nothing for minutes, the device five times over its share meanwhile, then held every later scan on the device at 3 to 7 µs a byte."
      what: "A read is charged and taught the whole blocks it touches, each the larger of its map's alignment and 4 KiB as decided with the user, a wave's second of pace counted in them, and an index page's read holds a place among its device's scan reads and teaches it."
    acceptance:
      - unit: { text: "A lone record of 150 bytes is charged and teaches a page, on a device of 512-byte sectors too, and a record across a page's end two", test: "shoal-core/src/server/tables/walk.rs::a_read_teaches_the_whole_pages_its_device_read", status: met }
      - integration: { text: "Lone reads of small records teach their device a cost where their records' own bytes fill no window", test: "shoal/tests/ordered_pages.rs::a_lone_small_records_read_teaches_its_device_the_block_it_read", status: met }
      - integration: { text: "An ordered page's index reads take a place among its device's scan reads, teach its cost, and a read of entries alone on a device nothing else scans is held to its share", test: "shoal/tests/ordered_pages.rs::an_ordered_pages_index_reads_take_a_place_and_teach_their_device", status: met }
  - id: "I450"
    title: "Item 450: an ordered page of entries is counted in no scan class's pages or steps"
    status: done
    needs: ["F130", "F166"]
    docs: ["../../../appendix/resolved/ordered-index-steps-counted.md"]
    description:
      why: "Its index's steps run on its page's task timed by no step clock, so a node's figures show no step of it, and M27's exit's step clause held beside entries by default."
      what: "A page of entries is one page of its scan class, and each step of its index is one future whose every poll is a step of a kind of its own (`indexes`), counted on its shard's loop; fixed before M27 is delivered, as the user decided on 2026-11-22."
    acceptance:
      - integration: { text: "An ordered page of entries is counted in its class's pages by its end, and each of its index's steps by a step clock beside captures and encodes, a page of whole rows' index steps beside its walks", test: "shoal/tests/ordered_steps.rs::an_ordered_page_of_entries_is_counted_with_its_index_steps", status: met }
      - integration: { text: "An index step held on its own cpu is past 100 µs both ways, and one held off it by the wall alone", test: "shoal/tests/ordered_steps.rs::an_index_steps_hold_is_timed_on_its_own_cpu", status: met }
      - unit: { text: "A future's work before and after an await that waited is two steps, the wait in neither", test: "shoal-core/src/server/step_clock.rs::each_poll_of_a_future_is_a_step", status: met }
      - unit: { text: "An index step counts among its own kind's and every step's, kept by shard, and figures from before read as none", test: "shoal-proto/src/shared/protocol/stats.rs::an_index_step_is_counted_beside_captures_and_encodes", status: met }
  - id: "I455"
    title: "Item 455: an ordered page of entries' index step that places a chunk can hold its core past 100 µs"
    status: done
    needs: ["F166"]
    docs: ["../../../appendix/resolved/ordered-chunks-placed-apart.md"]
    description:
      why: "A step that fills a 64 KiB chunk of entries serializes and places it before it offers its core up, about 48 µs beside the step's own 50, so resident pages' steps pass W12's 100 µs, which item 450's figures now count."
      what: "Each chunk of an ordered page's entries is placed in a step of its own after the core is offered up, the page's last among them; a chunk is half a step's bytes, its root serialized into a buffer reserved at its size and drawn once; chosen with the user on 2026-11-26."
    acceptance:
      - integration: { text: "An ordered read of resident entries takes no index step past 100 µs on its own cpu for a chunk's placement", test: "shoal/tests/ordered_steps.rs::a_chunks_placement_is_a_step_of_its_own", status: met }
      - unit: { text: "A chunk's root is serialized into the buffer reserved at its size, never grown, its bytes an owned chunk's", test: "shoal-core/src/server/tables/walk/ordered.rs::a_chunks_root_is_never_grown", status: met }
  - id: "I461"
    title: "Item 461: an ordered page of entries' step of 256 entries can hold its core past 100 µs on its own cpu"
    status: done
    needs: ["I455"]
    docs: ["../../../appendix/resolved/ordered-entries-handed-out-in-place.md"]
    description:
      why: "A step's range read and its hand-out of 256 entries, each copied into two owned vectors and cloned twice more, passed 100 µs on its own cpu nine times in 48 reads on europa, placing nothing."
      what: "A step copies its entries back to back into its chunk's buffers, kept from chunk to chunk, archives a chunk's root from them by shapes held to an owned chunk's bytes, and takes the page's place once a step with no clock read an entry: its hand-out asks the allocator for nothing once warm, a sixth of its cpu before."
    acceptance:
      - integration: { text: "An ordered read of entries takes no index step past 100 µs on its own cpu, resident or after a restart", test: "shoal/tests/ordered_steps.rs::what_an_index_step_costs", status: met }
      - unit: { text: "A warmed step's hand-out of 256 entries asks the allocator for nothing", test: "shoal-core/src/server/shard/scan.rs::a_warmed_steps_hand_out_asks_the_allocator_for_nothing", status: met }
      - unit: { text: "A warmed chunk's entries allocate nothing as they are gathered, and its serialization only its root", test: "shoal-core/src/server/tables/walk/ordered.rs::a_warmed_chunk_allocates_only_its_root", status: met }
      - unit: { text: "A chunk's root archived from its buffers is an owned chunk's bytes, reserved exactly and never grown, fresh or reused", test: "shoal-core/src/server/tables/walk/ordered.rs::a_chunks_root_is_never_grown", status: met }
    performance:
      note: "europa, release, `taskset -c 12-15`, powersave, the index on the Optane: item 450's timing `what_an_index_step_costs`, the tree before (`b37d9285`) and after in the order before, after, after, before, twice, each run three reads of 50,000 entries resident and three after a restart. The step means are [median, lo, hi] of the 12 reads a side; the hand-out, placement and past-100 figures are from a throwaway print of every hold in the same order again, 24 reads a side. The two holds still past 100 µs after are a run's first range read, item 462."
      metrics:
        - name: "A resident index step on its own cpu, mean"
          key: "index-step-cpu-us"
          unit: µs
          better: lower
          before: [32.1, 31.4, 33.6]
          after: [17.0, 15.9, 18.4]
        - name: "An index step after a restart on its own cpu, mean"
          key: "index-step-restart-cpu-us"
          unit: µs
          better: lower
          before: [19.9, 11.8, 28.5]
          after: [11.6, 6.8, 18.5]
        - name: "A step's hand-out of 256 entries on its own cpu, mean"
          key: "ordered-hand-out-cpu-us"
          unit: µs
          better: lower
          before: 19.7
          after: 3.2
        - name: "A chunk's placement on its own cpu, mean"
          key: "ordered-placement-cpu-us"
          unit: µs
          better: lower
          before: 21.2
          after: 9.2
        - name: "Index holds past 100 µs on their own cpu, in 24 reads"
          key: "index-steps-past-100-cpu"
          better: lower
          before: 6
          after: 2
  - id: "I462"
    title: "Item 462: a pool's first ordered range read can hold its core past 100 µs on its own cpu"
    status: done
    needs: ["I461"]
    docs: ["../../../appendix/resolved/ordered-range-copy-held-to-its-answer.md"]
    description:
      why: "A pool's first range read of an ordered page, 256 entries of its order index read cold, passed 100 µs on its own cpu twice in 24 reads on europa, at 100.1 and 101.7 µs, once the hand-out was cheap."
      what: "A range copies each delta map only until it has given as many live entries as it answers or removals as it passes over, keeps its run cursors, and a page's range read and chunks are its shard thread's from page to page: a resident range read less than half its cost, and no index hold past 100 µs on its own cpu, a run's first read included."
      details: |
        The range read copied each delta map's share of its limit and its removals together, 1,280 entries a map, to answer
        256, sorting them all, and every page grew those buffers from empty, so a process's first page faulted fresh heap
        pages inside a step. Neither of the item's two directions alone was the cause; the copy was.
    acceptance:
      - integration: { text: "An ordered read of entries takes no index step past 100 µs on its own cpu, a pool's first read included, resident or after a restart", test: "shoal/tests/ordered_steps.rs::what_an_index_step_costs", status: met }
      - unit: { text: "A range of 256 over maps of 2,000 live entries copies no more than 256 of each", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer", status: met }
      - unit: { text: "A range over a run's and an older map's entries that a newer map's removals shadow answers every live entry at any limit, each range moving on", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_range_over_a_newer_maps_removals_answers_the_whole_range", status: met }
      - unit: { text: "A range read into warmed buffers over a map and a run asks the allocator for nothing", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_warmed_range_read_allocates_nothing", status: met }
      - unit: { text: "A shard's next ordered page takes its last page's buffers emptied, fills them asking the allocator for nothing, keeps the larger of two, and lets go of a pair past the bound", test: "shoal-core/src/server/tables/walk/ordered.rs::a_shards_next_ordered_page_takes_the_last_ones_buffers", status: met }
    performance:
      note: "europa, release, `taskset -c 12-15`, powersave, the index on the Optane: item 450's timing `what_an_index_step_costs`, the tree before (`77ff88c0`) and after in the order before, after, after, before, four times, each run three reads of 50,000 entries resident and three after a restart. The step means are [median, lo, hi] of the 24 reads of each kind a side; the range read, longest-hold and past-100 figures are from a throwaway print of every hold in the same order again, 48 reads a side."
      metrics:
        - name: "A resident index step on its own cpu, mean"
          key: "index-step-cpu-us"
          unit: µs
          better: lower
          before: [17.6, 16.2, 26.3]
          after: [11.0, 9.3, 11.9]
        - name: "An index step after a restart on its own cpu, mean"
          key: "index-step-restart-cpu-us"
          unit: µs
          better: lower
          before: [12.6, 6.6, 19.0]
          after: [11.1, 7.0, 14.3]
        - name: "A resident step's range read on its own cpu, mean"
          key: "ordered-range-read-cpu-us"
          unit: µs
          better: lower
          before: 23.8
          after: 11.3
        - name: "A run's first resident read, its longest index hold on its own cpu"
          key: "ordered-first-read-longest-cpu-us"
          unit: µs
          better: lower
          before: 107.2
          after: 51.2
        - name: "Index holds past 100 µs on their own cpu, in 48 reads"
          key: "index-steps-past-100-cpu"
          better: lower
          before: 2
          after: 0
  - id: "I463"
    title: "Item 463: a principal's new scan gives its place way to its own shed scans that never ask again"
    status: done
    needs: ["I446"]
    docs: ["../../../appendix/resolved/scan-turn-after-asking-again.md"]
    description:
      why: "Since Resolved #446 a shed scan keeps its turn for 500 ms after its last shed even if it never asks again, so a principal asking each page under a new scan's identity is shed by its own shed scans for as long as it keeps asking: the #405 fixture row fails 6 of 20 runs alone."
      what: "A scan holds a turn only once it has asked again since it was first shed, so a scan shed once and gone holds none and a principal's new scans are never shed by its own earlier asks; the principal's share is unchanged, as the user chose on 2026-11-26."
      details: "Since O198 (2026-12-10) a freed place goes only to a page waiting in the shard's queue, so no scan holds a turn it is not there to take: `admit`, `asked_again` and the unit row's test `a_scan_shed_once_and_gone_holds_no_turn` are gone. The two integration rows still pass on the queue."
    acceptance:
      - integration: { text: "`one_principals_waits_never_take_every_waiting_place` passes every run alone and at six threads, its bob asking under one scan's identity as a client does", test: "shoal/tests/cluster_fixture.rs::one_principals_waits_never_take_every_waiting_place", status: met }
      - integration: { text: "A principal's one-page scans, each a new scan, are each answered within their patience beside its other waiting scans", test: "shoal/tests/scans.rs::a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again", status: met }
      - unit: { text: "Twenty new scans each shed once while a class of one is held hold no turn: every new scan after the place frees takes it, and a scan that asked again holds its turn", test: "shoal-core/src/server/scan_shares.rs::a_scan_shed_once_and_gone_holds_no_turn", status: met }
  - id: "I451"
    title: "Item 451: the bench records an ordered page with no time, under its client's first member"
    status: done
    needs: ["F168"]
    docs: ["../../../appendix/resolved/ordered-pages-recorded-by-tablet.md"]
    description:
      why: "An ordered arm recorded each take of 256 entries as a page under the driver's first member with a hold, a read, a queue and a pace of 1 µs, and so did every client page of a scan or a listing, so a capture's page times and an ordered read's member shares were not figures."
      what: "The client's ordered stream keeps each tablet's page's facts once asked, and the bench records each under the member that answered it and whether it led, as a scan of rows is, each take's wait one of its scan operations; a page records a time only where its answer carries one, which a client's never does, as the user chose on 2026-11-23."
    acceptance:
      - integration: { text: "A cluster's ordered read of entries and of whole rows records every page its tablets read under the member that answered it, none under the driver's first member, each a leading copy's, and no hold, read, queue or pace", test: "examples/bench_dataset/tests/stats.rs::a_clusters_ordered_scan_is_recorded_by_its_tablets_pages", status: met }
      - integration: { text: "A cluster's scan through client pages records no hold, read, queue or pace a page", test: "examples/bench_dataset/tests/stats.rs::a_clusters_scan_is_read_through_client_pages", status: met }
      - unit: { text: "A page with no times is counted and given none beside a walk's that has them, and a run's line prints no hold for untimed pages", test: "shoal-loadgen/src/window.rs::a_page_with_no_times_is_given_none", status: met }
      - integration: { text: "A spread's ordered scan keeps, once asked, every page its tablets read, each one tablet's, its entries and bytes all of the scan's, and none unasked", test: "shoal/tests/ordered_scans.rs::an_ordered_scan_keeps_each_tablets_pages_facts_once_asked", status: met }
  - id: "m27-exit"
    title: "M27's exit on the lab, first run"
    status: done
    needs: ["m27-review", "I443", "I444", "I447"]
    docs: ["../m27-exit.md", "../milestones.md#m27-ordered-scans-by-declared-order"]
    performance:
      labels: ["after a restart", "after a read of whole rows"]
      note: "The side cluster `m27` (europa and the Zen1 hosts titan and hyperion), four rounds, the ordered kind alone for 120 s over `Series`' 64 streams of 65,536 sequences, after a restart and after each round's read of whole rows beside the cell; medians and ranges ([the record](../m27-exit.md)). Run 2026-11-22; six predictions of fifteen missed, put to the user before M27 is delivered."
      metrics:
        - name: "Ordered scans of entries alone, a second"
          better: higher
          before: [284585, 276378, 299714]
          after: [429, 395, 634]
        - name: "Ordered scans of whole rows alone, a second"
          better: higher
          before: [1315, 1094, 1613]
          after: [2.13, 2.13, 2.13]
    description:
      why: "M27 is not delivered until X21's prices are confirmed on what was built and W7's budget is measured beside ordered scans."
      what: "Run and recorded 2026-11-22: X21's legs in process on europa and titan and the reference cell beside ordered scans on a side cluster. Six of fifteen predictions missed and six items were left open, which the user decided on 2026-11-22 to fix before M27 is delivered, and to run the exit again on them."
    acceptance:
      - perf: { text: "W12's declared-order line held on the index's part on europa and titan, the step clause against the longer of the ALU and memory controls: held but for titan's `rw50` get p99, its range 8 µs above `off`'s", status: unmet }
      - perf: { text: "The reference cell within W7's budget beside an ordered scan of entries and of whole rows: held beside entries; beside whole rows the read p99 rose 1.67 times", status: unmet }
  - id: "m27-exit-again"
    title: "M27's exit again, on its fixes"
    status: done
    needs: ["m27-exit", "I441", "I445", "I446", "I448", "I449", "I450", "I451", "O197"]
    docs: ["../m27-exit-again.md", "../milestones.md#m27-ordered-scans-by-declared-order"]
    performance:
      labels: ["The first run", "This run"]
      note: "M27's exit again (2026-11-27 and 28) beside its first run (2026-11-22). In process, X21's legs on europa and titan, eight rounds of `insert256`, four of the pages leg's layouts, archived pages one in flight; on the side cluster `m27`, four rounds over `Series`' 64 streams of 65,536 sequences, the ordered kind alone 120 s an arm; medians and ranges ([the record](../m27-exit-again.md)). The busiest member's scans are titan's beside the read of whole rows in the first run and beside the read of entries in this one."
      metrics:
        - name: "Ordered whole rows alone after a restart, a second"
          key: "m27-rows-fresh"
          better: higher
          before: [1315, 1094, 1613]
          after: [3513, 2986, 4565]
        - name: "Ordered entries alone after a read of whole rows, a second"
          key: "m27-entries-alone"
          better: higher
          before: [429, 395, 634]
          after: [124393, 123280, 148932]
        - name: "Ordered whole rows alone after a read of whole rows, a second"
          key: "m27-rows-alone"
          better: higher
          before: [2.13, 2.13, 2.13]
          after: [4765, 3973, 6107]
        - name: "The busiest member's scans in an ordered read's first 300 s, ms a second"
          key: "m27-scan-busy-first"
          better: lower
          before: [329, 269, 377]
          after: [62.5, 53.7, 64.6]
        - name: "The cell's read p99 beside a read of whole rows, during ÷ before"
          key: "m27-cell-rows-read"
          better: lower
          before: [1.67, 1.41, 1.70]
          after: [1.19, 1.11, 1.26]
        - name: "Ordered whole rows in process, europa's SSD layout, partitions a second"
          key: "m27-pages-each-europa-ssd"
          better: higher
          before: [2765, 2725, 2799]
          after: [8403, 8338, 8486]
        - name: "Ordered whole rows in process, titan's SSD layout, partitions a second"
          key: "m27-pages-each-titan-ssd"
          better: higher
          before: [476, 473, 484]
          after: [1664, 1624, 1777]
        - name: "europa insert256 inserts a second, on ÷ off"
          key: "m27-europa-insert256-on-off"
          better: higher
          before: 0.907
          after: 0.894
    description:
      why: "The first run missed six predictions and left six items open, which the user decided to fix before M27 is delivered; what the fixes change is measured only by running the exit again."
      what: "Run and recorded 2026-11-27 and 28 on `f364a106`: X21's legs in process on europa and titan, the pages leg on every layout, the side cluster's four rounds and titan's A/B of the reference cell, judged as the first run was and set beside it. Eight of sixteen predictions held, six missed and two held in part, and it filed items 467 and 468; the misses were put to the user, who decided on 2026-12-30 to deliver M27 with each recorded."
      details: |
        Its reports are `shoal-spike-scan/results/m27-exit-again/report.md`, `side-report.md` and `ab/report.md`, and its
        data `../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/`. Titan and hyperion ran 7.0.0-44 where the first
        run's ran 7.0.0-34 (X44), which is not a fix.

        Decided with the user 2026-12-30 (docs/src/future-work/scans/m27-exit-again.md, Decided with the user, 2026-12-30): M27 is delivered, each miss recorded as it is. Predictions 1 to 3, europa's, are to be traced after it as items 553 and 554 in the filesystem plan's scans-fixes; prediction 10 is left to the latency levels, a client naming Bulk beside an ordered read, with ordered-bulk-cell filed in the filesystem plan's scans-opts as optional; items 467 and 468 were fixed on 2026-12-11, and what they left, items 498 to 500, is fixed after it; predictions 7, 8, 13 and 14 are recorded as missed.
    acceptance:
      - perf: { text: "W12's declared-order line held on the index's part on europa and titan, titan's `rw50` get p99 among it, the step clause against the longer of the ALU and memory controls: titan held every clause, its get p99 among them; europa missed depth 256's saturation at 0.894 of `off`, `update100`'s p99 by its ranges and `insert100`'s step by 9 µs", status: unmet, test: "shoal-spike-scan/results/m27-exit-again/report.md (Rule 1, judged)" }
      - perf: { text: "The reference cell within W7's budget beside an ordered scan of entries and of whole rows: beside entries in every round; beside whole rows the read p99 1.19 times its before, within in one round of four", status: unmet, test: "shoal-spike-scan/results/m27-exit-again/side-report.md (predictions 8 to 10)" }
      - perf: { text: "Ordered scans alone read as fast after a read of whole rows as after a restart: entries 0.956 of `fresh`'s rate, whole rows 1.36", status: met, test: "shoal-spike-scan/results/m27-exit-again/side-report.md (ordered scans alone, after a restart)" }
      - kind: performance
        text: "No device's scans busy past their share in an ordered read's first minutes, the busiest member at most 80 ms a second (the share of 75 and a second's burst) over the read's first 120 s and the 180 s after"
        metric: "m27-scan-busy-first"
        at-most: 80
      - kind: performance
        text: "On the side cluster, ordered scans of whole rows alone after a restart read past the first run's 1,315 a second, moved here from O197 on 2026-11-23, as the user decided"
        metric: "m27-rows-fresh"
        at-least: 1315
---
# M27's steps and its exit

M27's plan, approved with the user on 2026-11-22, drawn down to its steps: the declaration, the index at apply, the
index carried with its tablet's data, the page, the client, the bench's kind and SHQL's, a review, and the exit on the
lab. [Finishing M27](../whats-left-todo.md#finishing-m27) says why each sits where it does.
