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
  - id: "I340"
    title: "Item 340: an archive the map forgot is never deleted"
    status: done
    docs: ["../../../appendix/resolved/orphan-archives-swept.md"]
  - id: "I349"
    title: "Item 349: a driver's shed page logged at ERROR"
    status: done
    docs: ["../../../appendix/resolved/shed-pages-logged-quietly.md"]
  - id: "I352"
    title: "Item 352: every core probed after each applied batch"
    status: done
    docs: ["../../../appendix/resolved/core-probes-off-the-loop.md"]
  - id: "I355"
    title: "Item 355: a scan's tablet shed for a minute, given up"
    status: done
    docs: ["../../../appendix/resolved/scan-pages-served-in-turn.md"]
  - id: "I357"
    title: "Item 357: a preload's inserts shed past every retry"
    status: done
    docs: ["../../../appendix/resolved/preload-sheds-waited-out.md"]
  - id: "I358"
    title: "Item 358: no control leader for 15 s under load"
    status: done
    docs: ["../../../appendix/resolved/control-answers-waited-for.md"]
  - id: "I359"
    title: "Item 359: the cell's own climb, not the scan's"
    status: done
    docs: ["../../../appendix/resolved/the-cells-own-climb.md"]
  - id: "I360"
    title: "Item 360: M23's exit row names no function"
    status: done
    docs: ["../../../appendix/resolved/lab-exit-rows.md"]
  - id: "I361"
    title: "Item 361: a missing archive fails every archive pass"
    status: done
    docs: ["../../../appendix/resolved/lost-archive-skipped.md"]
  - id: "I363"
    title: "Item 363: a copy that lost an archive is not repaired"
    docs: ["../../../appendix/known-issues.md#363-a-copy-that-lost-an-archive-is-not-repaired"]
  - id: "I365"
    title: "Item 365: a projection still needs its partition key"
    docs: ["../../../appendix/known-issues.md#365-a-projection-must-still-carry-its-tables-partition-key-which-two-pages-say-it-need-not"]
  - id: "I366"
    title: "Item 366: three wire comments wrong, a head unpinned"
    docs: ["../../../appendix/known-issues.md#366-three-comments-in-the-wires-code-say-what-it-does-not-and-one-head-is-pinned-by-no-test"]
  - id: "I367"
    title: "Item 367: the partitions micro bench does not compile"
    docs: ["../../../appendix/known-issues.md#367-the-partitions-micro-bench-does-not-compile"]
  - id: "I368"
    title: "Item 368: a B-tree's count unchecked by bytecheck"
    docs: ["../../../appendix/known-issues.md#368-an-archived-b-tree-whose-stored-count-is-below-its-entries-passes-bytecheck-and-overflows-rkyvs-iterator"]
  - id: "I364"
    title: "Item 364: a dropped client's last connect logs an ERROR"
    status: done
    docs: ["../../../appendix/resolved/dropped-client-connects-quietly.md"]
  - id: "I362"
    title: "Item 362: a bundle its access check refuses ended its node"
    status: done
    docs: ["../../../appendix/resolved/unreadable-bundle-ends-its-connection.md"]
  - id: "I370"
    title: "Item 370: a partition past half the scan budget shed for ever"
    status: done
    docs: ["../../../appendix/resolved/scan-partition-past-its-budget.md"]
  - id: "I371"
    title: "Item 371: a page over dead partitions never moved"
    status: done
    docs: ["../../../appendix/resolved/scan-page-over-dead-partitions.md"]
  - id: "I372"
    title: "Item 372: a table's encode steps held at a row or two"
    status: done
    docs: ["../../../appendix/resolved/encode-cost-relearned.md"]
  - id: "I374"
    title: "Item 374: pages held a read and waited for its copy"
    status: done
    docs: ["../../../appendix/resolved/scan-draws-held-and-waited.md"]
  - id: "I204"
    title: "Item 204: the stream budget a shard's, not a node's"
    status: done
    docs: ["../../../appendix/resolved/stream-budget-a-nodes.md"]
  - id: "O140"
    title: "O140 A resident read's tail beside inserts"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts"]
  - id: "O156"
    title: "O156 An integer sort key beside a padded string"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string"]
  - id: "O157"
    title: "O157 A node's heap on transparent huge pages"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages"]
  - id: "O158"
    title: "O158 What openraft holds of every node's floor"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o158-what-openraft-holds-of-every-nodes-floor"]
  - id: "O159"
    title: "O159 A segment's checkpoint holds a shard's loop"
    status: done
    docs: ["../../../appendix/optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds"]
  - id: "O160"
    title: "O160 A shard's tick and a sealed segment"
    optional: true
    docs: ["../../../appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds"]
  - id: "O161"
    title: "O161 A WAL batch synced by a flush, not a FUA write"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o161-a-wal-batch-is-made-durable-by-a-flush-where-a-fua-write-would-do"]
  - id: "O163"
    title: "O163 A partition refused only once it is read"
    optional: true
    docs: ["../../../appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused"]
  - id: "I375"
    title: "Item 375: a page of 64 MiB delays a get past 1 ms once a page"
    docs: ["../../../appendix/known-issues.md#375-a-scans-page-of-a-64-mib-partition-still-delays-a-get-on-its-shard-past-a-millisecond-about-once-a-page"]
  - id: "O164"
    title: "O164 A partition past 128 records grows them"
    optional: true
    docs: ["../../../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones"]
  - id: "O165"
    title: "O165 A get validates its pieces in one call"
    optional: true
    docs: ["../../../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call"]
  - id: "O166"
    title: "O166 A snapshot cut folds a partition in pieces"
    optional: true
    docs: ["../../../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record"]
  - id: "O167"
    title: "O167 A merge rewrites every piece"
    optional: true
    docs: ["../../../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole"]
  - id: "I376"
    title: "Item 376: dead archived bytes counted toward no bound"
    status: done
    docs: ["../../../appendix/resolved/dead-archived-bytes-counted.md"]
  - id: "O168"
    title: "O168 A fold over fragments holds every record"
    optional: true
    docs: ["../../../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made"]
  - id: "O169"
    title: "O169 A paced walk's reads take longer in flight"
    optional: true
    docs: ["../../../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight"]
  - id: "O172"
    title: "O172 A split partition under an overlay reads more than its page"
    optional: true
    docs: ["../../../appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page"]
  - id: "I377"
    title: "Item 377: a resident row past half the scan budget refused"
    docs: ["../../../appendix/known-issues.md#377-a-resident-or-overlaid-row-past-half-the-scan-budget-is-refused-by-name"]
  - id: "I378"
    title: "Item 378: a row past its node's body bound refusable"
    docs: ["../../../appendix/known-issues.md#378-a-row-past-its-nodes-request-body-bound-can-still-be-refused-by-a-scan"]
  - id: "I379"
    title: "Item 379: a bench's restart timed on a survivor"
    docs: ["../../../appendix/known-issues.md#379-a-benchs-kill-or-stop-event-times-its-nodes-catch-up-on-a-member-that-stayed-up"]
  - id: "I381"
    title: "Item 381: a get that named no key was never answered"
    status: done
    docs: ["../../../appendix/resolved/empty-get-refused.md"]
  - id: "I382"
    title: "Item 382: a scan in rows held its shard for the rows it dropped"
    status: done
    docs: ["../../../appendix/resolved/dropped-rows-stepped.md"]
  - id: "I383"
    title: "Item 383: a page given up for no progress was never answered"
    status: done
    docs: ["../../../appendix/resolved/stalled-page-answered.md"]
  - id: "I384"
    title: "Item 384: a scan's patience counted its caller's own pauses"
    status: done
    docs: ["../../../appendix/resolved/scan-patience-counts-its-own-wait.md"]
  - id: "I385"
    title: "Item 385: a page looking for its position read past its work"
    status: done
    docs: ["../../../appendix/resolved/position-search-bounded.md"]
  - id: "O173"
    title: "O173 A record validated up to three times on a page that cuts it"
    optional: true
    docs: ["../../../appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it"]
  - id: "O174"
    title: "O174 A loop round trip for every tablet of a page"
    optional: true
    docs: ["../../../appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything"]
  - id: "O175"
    title: "O175 A body in partitions allocates twice a partition"
    optional: true
    docs: ["../../../appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part"]
  - id: "O176"
    title: "O176 A scan's spec copied a page and read again a tablet"
    optional: true
    docs: ["../../../appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet"]
  - id: "O177"
    title: "O177 Small copies a chunk and a row, shoalctl's rows formatted again"
    optional: true
    docs: ["../../../appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page"]
  - id: "O178"
    title: "O178 A client's connection probes small answers for no loss"
    optional: true
    docs: ["../../../appendix/optimizations.md#o178-a-clients-connection-probes-three-in-a-hundred-of-its-small-answers-for-a-loss-that-did-not-happen"]
  - id: "O179"
    title: "O179 A shard holds its cpu through its slice while its fsync waits, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o179-a-shard-holds-its-cpu-through-its-eevdf-slice-while-the-io-wq-worker-running-its-fdatasync-waits"]
  - id: "O180"
    title: "O180 A paced resident scan's encode steps past their bound"
    optional: true
    docs: ["../../../appendix/optimizations.md#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety"]
  - id: "O181"
    title: "O181 A walk of one tablet in no key order reads its map ahead"
    optional: true
    docs: ["../../../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss"]
  - id: "O182"
    title: "O182 A client's default of one scan stream a shard"
    optional: true
    docs: ["../../../appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard"]
  - id: "O183"
    title: "O183 A rows page shed at a chunk cuts back further than it needs"
    optional: true
    docs: ["../../../appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs"]
  - id: "O184"
    title: "O184 A count's resident partitions counted without their copy"
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy"]
  - id: "O185"
    title: "O185 A count from an archive's row counts"
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows"]
  - id: "O186"
    title: "O186 An aggregate's walk past WALK_MAX_LIMIT partitions"
    optional: true
    needs: ["F156"]
    docs: ["../../../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions"]
  - id: "O187"
    title: "O187 What holds europa's share of a scan through client pages"
    optional: true
    docs: ["../../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages"]
  - id: "O188"
    title: "O188 A resident partition's encode step costs its loop half a microsecond"
    optional: true
    needs: ["X42"]
    docs: ["../../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond"]
    description: "A resident partition's encode step made cheaper on its loop, profiled first, so a resident scan, filtered or not, costs its shards less."
  - id: "O189"
    title: "O189 A scan page's merge costs more a partition than its rows' work"
    optional: true
    needs: ["X42"]
    docs: ["../../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows"]
    description: "A scan page's merge made cheaper a partition, resident and archived, profiled first, with the reactor's share of an archived scan's cost read beside it."
  - id: "I416"
    title: "Item 416: a member whose name failed to resolve once routed by endpoints"
    docs: ["../../../appendix/known-issues.md#416-a-member-whose-address-failed-to-resolve-once-is-routed-through-the-endpoints-until-its-address-changes"]
  - id: "I421"
    title: "Item 421: users named, none required: an unauthenticated connection holds all"
    docs: ["../../../appendix/known-issues.md#421-on-a-node-with-users-that-requires-no-authentication-an-unauthenticated-connection-holds-every-privilege"]
  - id: "I422"
    title: "Item 422: the admin walk's refusal names the admins"
    docs: ["../../../appendix/known-issues.md#422-the-admin-walks-refusal-names-the-clusters-admins-to-the-caller-it-refuses"]
  - id: "I431"
    title: "Item 431: a client holds no scanned row or listed entry to where it came from"
    docs: ["../../../appendix/known-issues.md#431-a-client-holds-no-scanned-row-or-listed-entry-to-the-tablet-or-the-row-it-came-under"]
    description:
      why: "A client's reader never holds a page's row to a tablet the page asked, nor a listed entry's path to its row's key, so a hostile node could have a scan hand a row out twice or a listing list an object it invented."
      what: "Every group's key is held to a tablet its page asked, and every listed entry to its row by the route key of its path's hash, before anything of the page is handed out."
  - id: "O190"
    title: "O190 A listing shares a recently read row whole"
    optional: true
    needs: ["F158"]
    docs: ["../../../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page"]
    description:
      why: "A row a get left resident as its archive's bytes is shared whole by a listing's page, so its inline bytes count against the page's work and draw: at 16 KiB 78 pages against 23."
      what: "A listing of recently read rows costs its pages no more than one of rows captured as their fields, by one of three ways measured beside the cell first."
  - id: "I432"
    title: "Item 432: a fixture cluster's initialization finds no control leader under load"
    docs: ["../../../appendix/known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable"]
    description:
      why: "Under a workspace run's load a fixture cluster of two voters, both reachable, elected no control leader for the fifteen seconds its initialization is asked again for, three times in three rows since the last fix of the kind."
      what: "The fixture prints every voter's control metrics when its initialization finds no leader, the rows that met it are looped with their logs kept, and the cause is fixed."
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
      what: "A segment's merge ends each poll at its task queue's 100 µs goal, a yield a partition or a bound on the bytes a poll, measured on X21's writes leg and the cell's inserts first."
  - id: "I428"
    title: "Item 428: a slim capture keeps every member's scan figures"
    docs: ["../../../appendix/known-issues.md#428-a-slim-capture-keeps-every-members-scan-figures-for-every-second"]
  - id: "I433"
    title: "Item 433: a run's trailer whose footer offset and length overflowed was read"
    status: done
    docs: ["../../../appendix/resolved/run-trailer-overflow.md"]
    description:
      why: "F76's run open summed its trailer's footer offset and length unguarded, so a corrupt trailer panicked a debug build and had a release build read past off_t or ask glommio for a terabyte's buffer."
      what: "The sum is checked, and a run whose trailer names a footer past its file is refused as corrupt, never read."
  - id: "I453"
    title: "Item 453: a key of an undeclared table whose whole hash another key's has shares its partition"
    docs: ["../../../appendix/known-issues.md#453-a-key-of-an-undeclared-table-whose-whole-hash-another-keys-has-shares-its-partition-and-its-insert-replaces-it"]
    description:
      why: "A table that declares no order identifies a partition by its whole key's 64-bit hash and refuses no colliding insert, so the second key silently replaces the first's row, and every query of either reaches it."
      what: "Every table's insert refused `KeyCollision` against its partition's live row, and every query naming its key beside its identity, as item 441 did for a declared table: every table's query and intent bytes, `CLIENT_WIRE_VERSION` and fingerprints move."
  - id: "O193"
    title: "O193 An order index's runs grow as the log of its commits"
    optional: true
    needs: ["F162"]
    docs: ["../../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits"]
    description:
      why: "F162 merges by tiering, three runs a level, so a long-lived index holds 14 runs after 1,000 commits and 24 after 100,000, each a covering page's index read and a probe's false positives."
      what: "An index of many commits holds fewer runs, by a log behind its delta or lazy leveling with a size ratio, measured on X21's pages and writes legs first."
  - id: "O194"
    title: "O194 A shard's allocator walks its whole heap every 10,000 slow allocations"
    optional: true
    docs: ["../../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations"]
    description:
      why: "mimalloc collects a thread's whole heap every 10,000 slow-path allocations, which on a loaded lab shard was some thirty walks a second of about 600 µs each, inside whatever poll allocated, the order index's longest among them."
      what: "Every node runs mimalloc's periodic collection at its ceiling, a hundred times rarer, once its memory beside the cell is measured; M27's first step ran its lab that way already."
  - id: "O195"
    title: "O195 A shard returns what it freed to the kernel in bursts of milliseconds"
    optional: true
    docs: ["../../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds"]
    description:
      why: "mimalloc returns a thread's freed memory once its 100 ms delay passes, every range due at once, which on a loaded lab shard was 24 to 55 bursts past 100 µs in 42 s, up to 3.7 ms, inside whatever poll freed, the order index's reap and sync among them."
      what: "A node returns freed memory without holding a shard's poll for milliseconds, by a purge it schedules between polls, smaller bursts, MADV_FREE or mimalloc v3, measured on its resident set beside the cell; M27's first step's last run had it off."
  - id: "O198"
    title: "O198 A page past a shard's scan places waits on the shard"
    optional: true
    needs: ["I446"]
    docs: ["../../../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard"]
    description:
      why: "Since item 446's fix a place freed while one principal's scans outnumber a shard's places is held for the scan shed longest ago, idle until that scan asks again, up to a 250 ms shed wait at every handoff."
      what: "A page that finds its shard's scan class full waits on the shard, its first draw given back, and starts as a place frees, so no place idles between turns; taken only once the idle places are measured costing a scan's rate."
  - id: "I456"
    title: "Item 456: a disk's first apply batch after cheap applies runs many bounds long"
    docs: ["../../../appendix/known-issues.md#456-a-disks-apply-batch-is-sized-by-what-its-last-applies-cost-so-the-first-batch-after-they-cost-more-runs-many-bounds-long"]
    description:
      why: "A rotational slice sizes a batch by what its last applies cost, so after cheap applies its next batch takes up to 128 and runs whole: on the Optane 64 applies ran 658 ms against a 50 ms bound, a read waiting 628 ms."
      what: "A batch of applies is held to its bound however cheap the applies before it were, and the test judges the bound rather than the device under it."
  - id: "I457"
    title: "Item 457: a devices test of a disk whose kernel names no cache reads the host's disk"
    docs: ["../../../appendix/known-issues.md#457-a-devices-test-of-a-disk-whose-kernel-names-no-cache-starts-it-on-a-filesystem-the-claim-probes"]
    description:
      why: "A test's disk facts that name no write cache leave it to the kernel, so on XFS over the Optane, which reports `write through`, the disk meant to be refused as `write cache is unknown` starts."
      what: "A test can say the kernel names no cache, and `rotational_device_with_its_cache_on_is_refused` passes whatever disk its directory is on."
  - id: "I458"
    title: "Item 458: the failed-rotation test finds the start's rotated log gone on XFS"
    docs: ["../../../appendix/known-issues.md#458-the-failed-rotation-test-finds-the-starts-own-rotated-log-gone-between-its-two-reads-on-xfs"]
    description:
      why: "`a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is` reads a rotated log the start left, gone by its second read, on the Optane's XFS, so it fails there and passes on btrfs."
      what: "What took the start's rotated log is known, and the test judges only what its failed rotation left."
  - id: "I459"
    title: "Item 459: a killed member never seen down with the fixture's storage on the Optane"
    docs: ["../../../appendix/known-issues.md#459-maintenance_suspends_automatic_removal-never-sees-its-killed-member-down-with-its-storage-on-the-optane"]
    description:
      why: "`maintenance_suspends_automatic_removal` kills node one and node zero still saw it `up` after 30 s, with the fixture's storage on the Optane's XFS, twice; on btrfs it passes in 17 s. `removal_grace_survives_control_leader_restart` fails there the same way, twice alone."
      what: "Why node zero's detector never judged the killed member down there is known from its children's logs, and fixed or the row made to wait on what it needs."
  - id: "I460"
    title: "Item 460: shoaladm's metadata test assumes a target directory named target"
    docs: ["../../../appendix/known-issues.md#460-shoaladms-metadata-test-assumes-a-target-directory-named-target"]
    description:
      why: "`project::tests::cargo_metadata_is_read` asserts the target directory is named `target`, so it fails under any `CARGO_TARGET_DIR` of another name, such as `/optane/shoal-target`."
      what: "The test asserts the directory `CARGO_TARGET_DIR` names where it is set, and passes under any target directory."
  - id: "I464"
    title: "Item 464: a cut follower's leader holds almost every sealed WAL segment past its budget on the Optane"
    docs: ["../../../appendix/known-issues.md#464-a-cut-followers-leader-holds-almost-every-sealed-wal-segment-past-its-budget-with-the-fixture-on-the-optane"]
    description:
      why: "`retention_and_recovery_memory_are_bounded` cuts a follower and writes 16 MB through its leader under a 4 MiB `retained_bytes`; with the fixture on the Optane's XFS the sealed WAL reached 15 to 16 MB though 18 purges were forced, failing alone 2 of 3 runs and 2 of 4 at the commit before, passing on btrfs."
      what: "Why a forced purge leaves the oldest segments held on the faster device is known from a failing run's child logs, and the bound F43 promises holds there, or the row judges what it is meant to."
    acceptance:
      - integration: "`retention_and_recovery_memory_are_bounded` passes alone on the Optane's XFS as on btrfs, its leader's sealed WAL under three times its budget"
---
# Found on the way, any time

Defects and optimizations found on the way that no gate waits on, drawn on [the work beside the gates](../whats-left-todo.md#the-work-beside-the-gates).
