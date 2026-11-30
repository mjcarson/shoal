# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Central reef runs on europa: never tear down its shoal

europa runs reef's central planner as the system unit `reef.service` (account `reef`, slice
`reef.slice`, config `/etc/reef/config.toml`, API on 127.0.0.1:11180). Its shoal store runs in
that process, its data in `/var/lib/reef/shoal`, and it holds the plans reef and this repo are
worked from. It is not a benchmark, lab or test node, and nothing here made it:

- **Never wipe, move or reuse `/var/lib/reef`.** Never name it, or anything under it, in a
  `shoal.yml`, a bench conf, an inventory, `--force-wipe`, `store-host.sh`, `previous-host.sh`
  or any script that empties the directory it is given. It holds shoal's marker, so shoal-bench's
  wipe would take it as a store's own.
- **Never stop, kill, disable or destroy `reef.service` to clear the machine.** It is not a
  `shoal-*` unit, and the lab's hold (`systemctl stop shoal-tmdb ...timers`) leaves it running.
  Keep it out of every hold, glob and cleanup. Stopping it for a quoted capture is the user's
  call. `sudo systemctl stop reef` keeps its data, and `sudo systemctl start reef` brings it back.
- **Its footprint is one cpu, kept small.** Its one shard and every thread are on cpu 15
  (`exclude_cores` and `AllowedCPUs=`), behind everything else (`CPUWeight=idle` on its
  slice). No tmdb shard nor `shoal.yml` shard is on core 15. Lab drivers pinned to 12-15 and
  28-31 share the core.
- **Don't take port 11180.** reef moved off its default 12180, which is a shoal-bench workload's.
- **Its data is on `/`,** apart from every root benchmarks wipe: `/opt/shoal`,
  `/opt/shoal-deploy`, `/optane*`, `/hdd`, `/var/tmp`, `/srv/stores`, `/dev/shm` and `target/`.
  How reef stays out of a benchmark's way is reef's `docs/src/central/deploy/benchmarks.md`.

## Build Commands

```bash
# You can't build just shoal on its own you can either build an example or the tests
# To build the examples you can use
cargo build --example tmdb
# and the TMDB dataset's deployable pair, a node program and a loader (F54)
cargo build --release -p tmdb-dataset

# the benchmark workloads are the other thing that instantiates a schema
cargo build --release --bin shoal-workload

# Build with release optimizations (recommended for benchmarking)
cargo build --release

# Run tests
cargo test

# Run a specific test
cargo test <test_name>

# a plan drawn in reef (the scans plan since 2026-11-16): every id, arrow and doc link checked without a
# build. `mdbook build docs` runs the same preprocessor, so it needs mdbook-reef on the PATH too
# (`cargo install --path ../reef/crates/mdbook-reef`, or PATH=../reef/target/debug:$PATH)
mdbook-reef check docs

# the client compiles a schema with no engine in its graph. this is D5's regression test: it
# fails to resolve `glommio` if a server path creeps back into the client half of #[shoal::db]
cargo check -p shoal-client-check --no-default-features

# the explorer's native window is behind a non-default feature, so `--workspace --all-targets`
# does not compile it. this is the same idiom as the line above, for the same reason
cargo check -p shoal-top --features native

# and the browser half, which is the target that actually gets used. RUSTFLAGS is set explicitly
# because the shell exports `-C target-cpu=native`, which reaches wasm32 and beats every config file
cd shoal-top && RUSTFLAGS="-C target-cpu=generic" \
    cargo check --target wasm32-unknown-unknown --lib --features web

# the client half of the trace context is behind a feature, so `cargo test -p shoal` compiles
# `trace_propagation.rs` away. a `--workspace` run does build it, because `shoal-bench` enables
# `shoal/otel` and cargo unifies features - this is the form that runs it on its own (F35)
cargo test -p shoal --features otel --test trace_propagation

# and the same property on the two programs somebody runs (F63): the admin tool and the UI
cargo build -p shoaladm -p shoalctl

# the TMDB node on jemalloc with sampled heap profiling built in (round 15 of the cluster testing):
# built by nobody else, and what names a node's memory when `cluster stats` cannot. Dumps land in
# /var/tmp/shoal-heap.*; target/lab/r15/prof/heap.py reads them against the binary
cargo check -p tmdb-dataset --features jemalloc-prof

# the two feature-gated shoal-bench binaries are built by nobody else, and the tests behind a
# feature that start a server run against a scratch copy of shoal.yml (item 97); the hotpath one
# runs a grid arm through the instrumented `shoal-workload` and reads the profile it prints (229)
cargo check -p shoal-bench --features stage-profile,hotpath --all-targets
cargo test -p shoal-bench --features stage-profile --test stage_join
cargo test -p shoal-bench --features hotpath --test hotpath_profile
# and the engine's futures keep four of room under the compiler's query depth of 128 with hotpath
# on: every nested future is four layout frames, `hotpath` adds one future to each method, and
# the hotpath build stopped compiling once F76's index write sat under the map's commit (item
# 229). A chain that creeps back toward 128 fails these two before it fails a build. Run them after
# any change to the engine's storage: they found the hotpath build broken since F165, a constant put
# between `measure_all` and its impl block (Resolved #452), and the bench schema at 105 to 112
cargo rustc -p shoal-core --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
cargo rustc -p shoal-bench --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
# and the device store's load beside a server (F85, which removed X9's `x9` feature it replaces),
# which a default build never compiles
cargo check -p shoal-bench --features object-load --all-targets
# and the micro layer's partition benches, which reach shoal-core's internals through `bench` and so are
# behind `required-features`: no `--workspace --all-targets` run builds them, and they went two months
# uncompiled (Resolved #367). `-- --test` runs each arm once, and `-- --list` must name the same ids
cargo check -p shoal --benches --features bench
cargo bench -p shoal --features bench --bench partitions -- --test

# the protocol model (F36) is pure: no engine, no runtime, no shoal crate in its graph. it tests
# while shoal-core does not compile, and `cargo tree -p shoal-model` must never mention glommio
cargo test -p shoal-model
cargo run -p shoal-model --example regenerate_schedules   # after a model change; tests only load
# and the stripe model beside it (X1): the object store's write protocol, its schedules under
# schedules/stripe/ and regenerated by an example of its own. The search runs seeds at volume on
# every thread and writes one record a host; `report` compares records block by block of 250
# seeds, which is how a znver1 build on the Zen1 hosts was shown to find what europa's did. Since
# the contract was agreed (2026-10-09) `all` includes the small write in its commit, and `small`
# runs alone the rules it depends on; a record of today's search beside X1's own shows every old
# configuration's blocks unchanged. Since M16 (2026-10-14) `all` includes a placement group's state
# and its moves: `group` runs the safe policy taking it and `placement` each rule it depends on,
# moved; records of that search are under target/lab/m16/model/runs/. Since item 250 (2026-10-28) `empty`
# runs the group's safe policy and the two rules an empty group's move depends on in a world whose group
# holds nothing until its late put (one stripe; `--stripes 1` for `show` and `inspect`), and `all` runs it too
cargo test -p shoal-model --test stripe_model
cargo run -p shoal-model --release --example regenerate_stripe_schedules
cargo run -p shoal-model --release --example stripe_search -- all --seeds 2000 --out x1.json
cargo run -p shoal-model --release --example stripe_search -- small --seeds 2000
cargo run -p shoal-model --release --example stripe_search -- empty --seeds 2000
cargo run -p shoal-model --release --example stripe_search -- report x1-*.json
cargo run -p shoal-model --release --example stripe_search -- report target/lab/x1/runs/europa.json x1.json

# the cluster fixture (F36) re-executes this binary as its children, so it is its own test target.
# since F37 its servers are cluster nodes: each child runs a control thread on a core the fixture
# allocates; since F39 they join each other through node zero and the M1, M2 and M3 acceptance
# tests live here; since F40 every tablet is replicated between them and the nine M4 tests too;
# since F42 the thirteen M6 tests kill, stall, isolate and restart them; since F43 the eight M7
# tests leave a node behind the purge point, throttle and cut the snapshot streams that feed it,
# and crash it at every point of an install (CRASH_AT); since F46 the seven M9b tests drain,
# expire, block and rebalance them (DECOMMISSION, REMOVE, MAINTENANCE, REBALANCE, PLAN_STATUS,
# FREE_BYTES); since F47 the two M9c tests restart a node at another core count on its lease and
# crash the rehome at every point (restart_with_cores, ChildOverrides, REHOME, HOSTING,
# SHARD_DIRS), one of them on a standalone child, which answers the command loop too; since F50
# a `.peer_tls()` cluster runs mutual TLS under a fixture authority whose leaves name their
# nodes, RELOAD_TLS reloads one, and the rotation test skips by name without `modprobe tls`;
# since F52 STATS [table] reads every member's figures and every plan's pace, and the two stats
# tests count a cluster's writes and partitions and follow a rebalance through it; since F82 a
# `.split_roots()` cluster gives every child a throughput root of its own (`throughput_dir(i)`),
# which `FAULT_DIR <that path> full <bytes>` fills alone, and the two root tests use it.
# every test allocates whole cores, around the clusters the process already runs since item 328 (the
# cores held least, disjoint while the machine has them, any shared core in the plan's `overlap`), so
# the suite is what a loaded machine makes it. A loop or run in a systemd user unit gets a soft limit
# of 1024 open files and fails on *Too many open files*: give it `-p LimitNOFILE=524288`. A failure that
# passes alone is never put down to a timeout: it goes on docs/src/appendix/flaky-tests.md with its
# message and its kind, an assertion of what the system answered or holds is filed as a possible
# defect at once and anything else at its second run (most of item 142's "deadlines" were
# defects, one an acknowledged write lost). The child logs are under SHOAL_CHILD_LOG=<dir> (one file
# per child, DEBUG, hundreds of MB each - point it under target/, never at a tmpfs). run it at
# six threads: at the default thirty-two the children die at glommio's io_uring probe on the
# development host (the fencing failure filed as item 100 was a race of the clone's own, since
# resolved). Every glommio process a user runs shares that user's 8 MiB of locked memory, which
# io_uring charges each ring and registered buffer to: never run two glommio test binaries at once,
# and kill a hung one before the next run, or a store's start is refused *Cannot allocate memory*
# (since glommio 25d2c35 the refusal names RLIMIT_MEMLOCK and how to raise it, as getting-started/building.md does;
# europa's logins have it unlimited since 2026-11-23, /etc/security/limits.d/90-shoal-memlock.conf). The
# object lane's tests register 64 KiB a store for it, since six of them at once spent 8 MiB alone SHOAL_CHILD_LOG wants an absolute path - a child runs in its own directory, and an empty value logs nothing since M23 (before, it logged into `shoal/`) - and a
# targeted run: one suite run under it wrote 54 GB and failed twenty-two tests on the I/O
cargo test -p shoal --test cluster_fixture -- --test-threads 6
SHOAL_CHILD_LOG=$PWD/target/child-logs cargo test -p shoal --test cluster_fixture -- <one test>
# or a loaded run that keeps logs for some rows' children alone (item 142): SHOAL_CHILD_LOG_TESTS names them,
# matched by the test thread a child is spawned from; target/lab/flaky/loop.sh passes its LOG_TESTS on as it
SHOAL_CHILD_LOG=$PWD/target/child-logs SHOAL_CHILD_LOG_TESTS=<row>,<row> cargo test -p shoal --test cluster_fixture -- --test-threads 6
# SHOAL_CHILD_LOG_LEVEL=info logs less than the DEBUG default, which slows a logged row enough to hide a race (LOG_LEVEL in loop.sh)

# objects in a bucket (F80, M13): the object frames, inline objects and S12's, S3's and S4's
# acceptance rows against a standalone node; the bootstrapper's committed pool policy, which a
# joiner's own copy never replaces; and the bench's object arms and read-back against a node in
# process. a cluster refuses an object write until `activate 7`, which shoaladm's bootstrap sends
cargo test -p shoal --test objects
cargo test -p shoal --test cluster_fixture -- --test-threads 6 pool_policy
cargo test -p bench-dataset --test objects
# a late retry of an inline put whose object was replaced or deleted since is refused `Gone`, and an inline delete retires
# its id as a striped one does (Resolved #424); an inline write in place or append says where its bytes went (Resolved
# #425); and a node of no object store forgets its inline objects' retired ids and removes their deleted entries (Resolved
# #426), leaving striped retirements to a leader with a store (item 427)
cargo test -p shoal --test objects -- a_late_retry_of_a_replaced_put_is_refused an_inline_write_says_where_its_bytes_went \
    a_node_without_a_store_reclaims_its_inline_objects
# a listing's fields kept apart from inline bytes (F155): a merge writes beside each `ObjectMeta` row of inline objects past
# twice its fields a fields record, the row with its objects' bytes left out, after its job's whole records in key order; a
# pass and an install make them, a rehome carries them, a walk of fields alone (`WalkAsk::fields_only`, the admin walk's
# `fields`) reads them and falls back to the whole record, and a cluster writes none until `activate 19`. The in-process
# rows, the map's and the page's pins, the walk's reads, the fixture's gate through `FIELDS_RECORDS <table>`, and the ignored
# measurement, whose storage wants a filesystem that reads directly (`SHOAL_FIELDS_DIR`); one test at a time in its binary,
# since `faults::hold_fields_records` is process wide
cargo test -p shoal --test fields_records
cargo test -p shoal-core --lib -- fs::map::tests fs::index::page::tests fs::sweep walk::reads::tests::a_fields_page \
    walk::reads::tests::a_lost_or_corrupt
cargo test -p shoal --test buckets an_object_rows_fields_are_kept_apart_from_its_inline_bytes
cargo test -p shoal --test cluster_fixture -- --test-threads 6 fields_records_follow_wire_19
SHOAL_FIELDS_DIR=/optane/f155 taskset -c 12-15 cargo test --release -p shoal --test fields_records -- --ignored --nocapture \
    what_a_listing_reads_an_entry
# and F155 on the lab (2026-11-17): X19's listing again on F155's code with X19's driver carried over (branch
# listing-fields-lab in target/lab/listing-fields/wt, never merged), every tablet of L1k, L16k and L64k walked a page a
# tablet, whole and of fields alone, on titan and europa at the pace, four rounds in about half an hour; and a put's cost,
# Shoal alone before (fb530c89) and after (344533aa) on the SSD leg, about an hour and three quarters. F155's page has both
sh shoal-spike-scan/results/listing-fields-lab.sh snapshot && sh shoal-spike-scan/results/listing-fields-lab.sh build && sh shoal-spike-scan/results/listing-fields-lab.sh check
QUICK=1 sh shoal-spike-scan/results/listing-fields-lab.sh start   # one round, a tenth of each bucket: every leg runs
sh shoal-spike-scan/results/listing-fields-lab.sh start           # then status, fetch, verify
AB_before=<wt> AB_after=<wt> AB_ORDER="before after after before" AB_before_INLINE=16KiB AB_after_INLINE=16KiB \
    FLAGS="--dataset shoal-spike/results/stores-objects --objects put100,get100 --object-sizes 1KiB,16KiB --concurrency 1,16 \
    --only put100/,get100/ --preload 1024 --duration 30 --warmup 5 --runs 4 --drop-caches --max-used 80" \
    sh shoal-spike/results/stores-lab.sh ab-start ssd rep3 f155-ssd-rep3
# a query released by a partition no archive holds, which a paged map learns by reading a page, logs no
# warning (item 318): its own binary, since the subscriber that counts the events is process wide
cargo test -p shoal --test absent_partition_logs
# a driver's shed walk page is logged at DEBUG and a page given up after its tries at WARN once, never at ERROR
# (Resolved #349): `TabletWalk::next` over a loop that sheds every page, its own binary for the same reason
cargo test -p shoal --test shed_page_logs
cargo test -p shoal-core --lib a_walks_refusal_is_never_an_error
# item 228: rows whose u128 sits behind a pointer, replayed from an intent log and loaded from an
# archive; every record of both starts at a sixteen byte boundary
cargo test -p shoal --test aligned_records
# an archive file no map names is removed by a start's sweep, after the rehome and before any shard opens a table (Resolved
# #340): every map on disk read as far as its manifest and its log to choose the candidates, and only one no map replayed and
# no index names removed; `faults::leave_archive_unlinks` stops a pass where a crash between its settle and its unlinks would.
# Its own binary, since the fault is process wide
cargo test -p shoal --test orphan_archives
cargo test -p shoal-core --lib sweep::
# an archive whose file is gone while the map's counters name it is skipped by an archive pass, counted
# (`IntegrityStats::archives_missing`) and warned of once, never deleted, and the pass goes on (Resolved #361);
# replay names an archive only once its file is there
cargo test -p shoal --test missing_archive_pass
cargo test -p shoal-core --lib an_archive_missing_from_disk_is_not_known_after_replay
# and a cluster copy that lost an archive is quarantined `Unreadable` by the read, pass, merge or cut that meets it and
# repaired from its peers with no operator, a leader handing its lead on first, and a scrub's cut holds a lost archive on its
# last try and counts its records, resident ones too, as failures (Resolved #363); `LOSE <table> <key-hex> [kept]` loses
# the archive a partition's record is in, and `.archive_pass_interval(d)` sets how far apart a node's passes are
cargo test -p shoal-core --lib -- a_cut_of_a_lost_archive_counts_its_records_as_failures \
    a_cut_never_takes_an_archive_a_pass_removed_for_a_loss
cargo test -p shoal --test cluster_fixture -- --test-threads 6 lost_an_archive
# sort keys of any type (Resolved #42, #207): every key shape a sorted table may order by - integers, a uuid, an
# option, a tuple of fields, a schema's own type - resident, archived and over a restart, a partition walked in
# pieces by an integer key, and SHQL naming a composite key by a point on every field; `SortKey`'s archived order
# held by `check_sort_key_order`. chrono's times are `shoal::time` behind `shoal`'s `chrono` feature (F131), which
# `shoal`'s tests take through a dev-dependency and `shoal-client-check` takes for a time key in a client-only build
cargo test -p shoal --test sort_key_types --test sort_key_times --test shql
cargo test -p shoal-proto --lib --features chrono -- sort_key time::
# a projection may leave its table's partition key out (Resolved #365): one of a payload alone and one of a sort key
# alone answer gets in their partitions' order across shards, out of an archive and through SHQL. A projection that
# marks its key is held to its row's by type, and `ShoalProjection` does not require `PartitionKeySupport`
cargo test -p shoal --test persistent_unsorted_table --test persistent_sorted_table a_projection_without_its_partition_key

# devices and pools on one node (F85, M14): the claim, the device store and the object executors
# in process; the crash, device-loss, report and readiness rows through the fixture, two of them on
# a standalone child F70's tear ends; and the shared flush's evidence, a dm-log-writes log replayed
# to every flush on XFS and ext4, which needs passwordless sudo and the dm-log-writes module and is
# ignored. A cluster commits no device until `activate 8`, which shoaladm's bootstrap sends
cargo test -p shoal --test devices --test device_store
cargo test -p shoal --test cluster_fixture -- --test-threads 6 device staged_write torn_apply pool_readiness
cargo test -p shoal --test shared_flush -- --ignored --nocapture
# X6's figures retaken from the store as built: a small write staged and applied, whole chunks
# beside one file, a placement group listed (cold only as root). Refuses tmpfs and btrfs.
# results/store-host.sh is the lab's run on one host: its node stopped and its governor at
# performance for three rounds and a listing, both put back on exit; records in results/store/
cargo run -p shoal-spike --release -- store quick --dir /optane/f85q --core 8

# replicated pools across nodes (F86, M15): a stripe row's next states held to X1's model over
# every saved and generated schedule; the object lane between two stores in process; the standalone
# path; and M15's acceptance rows through the fixture, whose clusters serve `ObjectDb` (a table and
# the bucket `Reels`) when their pools bind that bucket. A cluster writes no stripe and pins no pool
# until `activate 9`, which shoaladm's bootstrap sends. Every row allocates three whole cores a
# node and S4's five nodes; at six threads the M15 rows run in about twenty minutes
cargo test -p shoal-proto --test stripe_model_conformance
cargo test -p shoal-core --lib objects::
cargo test -p shoal --test objects
cargo test -p shoal --test cluster_fixture -- --test-threads 6 stripe_write_is_atomic_at_every_crash_point stale_stager \
    uncommitted_bytes staged_bytes_outlive retried_write_is_the_same ack_requires_k_plus_f whole_object_replace \
    append_race pending_bytes_leave one_reads_never_mix strong_read_observes stale_chunk_is_never read_overlays \
    stalled_object_lane pool_short_of_failure_domains pool_map_holds_nothing object_writes_survive \
    full_restart_decides metadata_cost a_striped_object_round_trips_across_nodes a_holder_behind_its_folds
# what keeping a chunk's previous state costs an apply, kept and not, a unit and a whole chunk
cargo run -p shoal-spike --release -- store quick --dir /optane/f86q --core 8 --only previous
# the loopback leg: three nodes on europa over 127.0.0.11-13, the tmdb node stopped for the run
cd examples/tmdb_dataset && ../../target/debug/shoaladm bench run -i ../../shoaladm/inventories/loopback.yml \
    --dataset <folder> --objects put100,get100,patch100 --object-sizes 1MiB --stop-unit shoal-tmdb

# the walk of one tablet's rows (F87): every table kind of a standalone node walked in process, a
# bucket's stripe rows by placement group, and a cluster's copies through the fixture's WALK verb.
# The lab's check walks every tablet of every table on every member and compares them with the csv
# `load` read
cargo test -p shoal --test tablet_walk
# a sorted partition a write started before its archive was read is an overlay over it, and the digest
# and a scrub's canonical cut fold it over its archived rows (Resolved #241): the same rows hash the same
# held as overlays, merged by a read and archived, the cut taken on a standalone node by `ReplicationVerb::Cut`
cargo test -p shoal --test tablet_walk partly_read
cargo test -p shoal-core --lib an_overlay_without_an_archived_record_is_hashed_alone
cargo test -p shoal --test objects a_walked_stripe
# a walk's reads of its table's archive map (Resolved #392): its cursors read sixteen pages ahead, past its tablet, into a
# scans' cache of the map's own (`scan_cache_bytes`), each page read once a walk, every read of a scan's page drawn from
# its budget and paced by its device through the `RunReads` its page hands down, and counted (`map_reads`)
cargo test -p shoal-core --lib -- index::tests::a_walks index::tests::a_merged_away_run index::tests::no_room_for_the_scans \
    walk::reads::tests::a_scan_pages_reads_of_its_map walk::reads::tests::a_scan_page_with_no_room_for_a_read
cargo test -p shoal-proto --lib a_classs_map_reads_are_its_shards_summed
cargo test -p shoal --test tablet_walk a_walk_reads_its_tables_map_ahead_and_counts_it
cargo test -p shoal --test cluster_fixture -- --test-threads 6 walk
target/release/tmdb-dataset-loader walk -i tmdb_cluster.yaml --dataset ~/datasets/TMDB_movie_dataset_v11.csv --limit 100000

# recovery and moves (F88, M16): a placement group's state, its missed record, rebuilds, backfill
# and moves between pool map generations, held to X1's extended model by the conformance test; the
# idle gate on one node's store; and S10's and S5's rows through the fixture, whose clusters move
# and rebuild only past `activate 10`, which shoaladm's bootstrap sends. `RECOVERY off|on` pauses
# every driver, `HOLD_REBUILD <ms>` holds a rebuild before its commit, `PLACEMENT [begin|switch|
# abort ...]` reads a node's groups or drives a move by hand, and `.recovery(false)` builds a
# cluster whose stale holders stay stale, which four M15 rows use
cargo test -p shoal-model --test stripe_model every_placement_rule
cargo test -p shoal-proto --test stripe_model_conformance the_missed_record_follows_the_model
cargo test -p shoal --test device_store rebuild_waits_for_the_slices_idle_time
cargo test -p shoal --test cluster_fixture -- --test-threads 6 returning_device_rebuilds missed_record_survives \
    overflowed_record_falls_back rebuild_never_overwrites move_serves_reads node_down_inside_its_grace \
    commit_names_the_generation map_change_cannot_make an_operator_fails_a_device a_move_waits_out_an_arrival
# the bench's device events, an object arm's alone: an operator's `fail-device` of the victim's
# first device, and a device added to it (failed and moved off before the preload, its directory
# emptied at the event as a new disk's is, its node started again); each done once moves settle
cd examples/tmdb_dataset && ../../target/debug/shoaladm bench run -i <side inventory> --dataset <folder> \
    --objects put100,get100 --object-sizes 1MiB --events none,device_fail,device_add --preload 0%
# F88's lab figures (2026-10-15): the second devices results/m16-lab.sh made, a copy of
# tmdb_cluster.yaml under another name, the seeded posters in results/m16-objects, every host's
# counters a second beside a run (m16-sample.sh, read by m16-rate.py) and each node's moves from its
# journal (m16-moves.py). Never let a device arm run past ten minutes at rw50: the 40 GiB second
# device fills, since nothing is reclaimed before M20 (item 247)
cd examples/tmdb_dataset && ../../target/deploy/release/tmdb-dataset-loader bench run -i <copy> \
    --dataset ../../shoal-spike/results/m16-objects --objects rw50 --object-sizes 1MiB --concurrency 2 \
    --events none,kill,device_fail,device_add --duration 90 --warmup 5 --runs 3 --event-timeout 600 \
    --governor performance --basic --stop-unit shoal-tmdb
ssh titan sh -s < shoal-spike/results/m16-sample.sh > titan.log &
python3 shoal-spike/results/m16-rate.py titan.log dm-2 enp3s0 <from> <to>

# scrubs (F89, M17): a chunk that fails its own checksum is set aside on its slice and rebuilt from a
# copy that verifies, a read's failure is reported, and each stripe group's leader drives a light and
# a deep scrub from a cursor committed in its placement state. The slice's verification, quarantine
# and pacing in process; the read, rebuild, stale and resume rows through the fixture, whose clusters
# scrub only past `activate 11`, which shoaladm's bootstrap sends. `SCRUBS on|off` pauses every scrub
# driver on a node (`SCRUB` is F44's), `HOLD_SCRUB <ms>` holds a pass after each placement group, and
# `flip_unit` flips a bit of a unit of a running node's chunk. A deep pass over a pool's 4,096
# placement groups takes about seventy seconds in the fixture
cargo test -p shoal --test device_store scrub
cargo test -p shoal --test cluster_fixture -- --test-threads 6 flipped_bit_is_found corrupt_chunk_is_never_a_source \
    stale_is_not_reported_as_corrupt scrub_resumes_from_its_cursor
# a placement group with a stripe whose query was refused for now is not stepped, and is scrubbed again from the cursor
# (item 330); `REFUSE_SCRUB_OWNER_READS <n>` refuses a node's next scrub reads of a chunk's owner for now
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scrub_refused_for_now unexplained_chunk_is_found
# the bench's deep scrub event, an object arm's: every pool asked for a deep scrub at --event-at, done
# once no group of any is pending; `scrub <pool> [light|deep]` asks one through `shoaladm admin`
cd examples/tmdb_dataset && ../../target/debug/shoaladm bench run -i <side inventory> --dataset <folder> \
    --objects rw50 --object-sizes 1MiB --events none,deep_scrub --preload 0%

# erasure coded pools (F90, M18): k+m stripes on rusty_erasure (ISA-L's Cauchy matrix, XOR at one
# parity), pinned =0.4.1 with its -core and -accel. The code over every loss pattern and the frozen
# digests a build must reproduce (run it on titan from a znver1 build too); the coordinator's rules
# that need no holder; a parity holder's fold; S8's standalone rows against a node in process; and
# the cluster rows through the fixture, whose clusters write to an erasure coded pool only past
# `activate 12`, which shoaladm's bootstrap sends
cargo test -p shoal-core --lib codec
cargo test -p shoal-core --lib shard::objects::erasure
cargo test -p shoal --test device_store a_parity_stage
cargo test -p shoal --test objects
cargo test -p shoal --test cluster_fixture -- --test-threads 6 erasure_coded degraded_read_decodes \
    parity_check_finds_wrong_parity

# rotational devices (F91, M19): a disk's rules at the claim, its journal on an SSD, its executor apart
# from an SSD's, its applies a batch at a time and a range read in one span, a rotational pool's
# geometry and exposure, and a lost journal scrubbed at once. SHOAL_TEST_ROTATIONAL=1 runs every
# M14-M18 device test again with every device a disk (rotational, cache writing through, its journal
# in a directory beside it); a test's multi-slice part is skipped there and says so. `.disks()` makes one
# fixture cluster's devices disks and `SLOW_ARM <ms>` stands one arm in for a node's disks. Wire 13
cargo test -p shoal --test devices --test device_store --test objects rotational
cargo test -p shoal --test cluster_fixture -- --test-threads 6 rotational_stage_is_acknowledged a_lost_journal_serves
SHOAL_TEST_ROTATIONAL=1 cargo test -p shoal --test devices --test device_store --test objects
SHOAL_TEST_ROTATIONAL=1 cargo test -p shoal --test cluster_fixture -- --test-threads 6 device staged_write torn_apply \
    pool_readiness stripe stale uncommitted staged_bytes retried ack_requires whole_object append_race pending_bytes \
    one_reads strong_read read_overlays stalled_object pool_map_holds object_writes full_restart metadata_cost \
    returning_device move_serves commit_names rebuild_never node_down overflowed map_change an_operator missed_record \
    flipped_bit corrupt_chunk scrub_resumes erasure degraded_read parity_check
# a disk's figures from the store as built, its journal on the host's SSD (a scratch dir on each)
cargo run -p shoal-spike --release -- store quick --dir /hdd/f91q --journal-dir /optane/f91q-journal --core 8 --only small,whole
# F91's lab figures (2026-10-16): m19-lab.sh makes the disk pool's directories on every host, owned by
# the node's user (setup, status, teardown, verify, restore-cache), and status reads each disk's cache
# and the udev rule deploy installed; store-host.sh takes a disk's journal on the host's SSD as a
# fourth argument, the node stopped and the governor at performance for its rounds
sh shoal-spike/results/m19-lab.sh setup
SPIKE=/var/tmp/f91 LISTING=0 sh /var/tmp/f91/store-host.sh /hdd/f91-store 2 titan-hdd /xfs/f91-store-journal   # on the host

# reclamation and a device's life (F92, M20): seals, a slice's removal and its released group in process;
# the standalone reclaimer of a retired object and a floor; the floors and released slices held to X1's
# model; and S10's, S11's and S14's rows through the fixture, whose clusters reclaim, release and take a
# device verb only past `activate 14`, which shoaladm's bootstrap sends. `.reclaim(grace, poll)` shortens
# the grace, `RECLAIM on|off|now` pauses or asks a pass past the grace, `HOLD_RECLAIM <ms>` holds a
# reclamation or a release between its seal and its read, `HOLD_READ <ms>` holds a read between its entry
# and its stripes, and `HOLD_STAGER` holds a put before its commit too. The drain and removal rows move
# about two thousand empty placement groups each, a minute or two at three threads
cargo test -p shoal --test device_store -- seal released lists_its_groups
cargo test -p shoal --test objects reclaimed
cargo test -p shoal-proto --test stripe_model_conformance floors_and_released_slices_follow_the_model
cargo test -p shoal-model --test stripe_model reclamation
cargo test -p shoal --test cluster_fixture -- --test-threads 6 retired_object_is_reclaimed discard_requires_a_committed_fact \
    unexplained_chunk_is_found_and_reclaimed drained_device_leaves_only removed_device_id_is_never \
    a_device_past_its_checksum_drain a_put_through_a_stale_placement a_chunk_left_where_its_group \
    a_put_refused_by_a_moved_group
SHOAL_TEST_ROTATIONAL=1 cargo test -p shoal --test cluster_fixture -- --test-threads 6 retired_object discard_requires \
    unexplained_chunk drained_device removed_device_id a_device_past_its_checksum_drain
# the lab's evidence: posters filled, deleted and churned through every member, every device's chunk
# bytes printed; `wait` returns once they are within --margin. The bench's `device_drain` event drains
# one of the victim's placing devices and is done once its moves settled and it holds nothing
target/release/tmdb-dataset-loader reclaim fill -i examples/tmdb_dataset/inventory.yml --objects 2000 --size 1048576
target/release/tmdb-dataset-loader reclaim delete -i examples/tmdb_dataset/inventory.yml --objects 2000
target/release/tmdb-dataset-loader reclaim wait -i examples/tmdb_dataset/inventory.yml --margin 0
target/release/tmdb-dataset-loader reclaim churn -i examples/tmdb_dataset/inventory.yml --duration 1800 --concurrency 2
cd examples/tmdb_dataset && ../../target/debug/shoaladm bench run -i <side inventory> --dataset <folder> \
    --objects rw50 --object-sizes 1MiB --concurrency 2 --events none,device_drain --preload 0%
# the lab's inventories name `server: target/deploy/release/tmdb-dataset-node`, which a bench and a
# bootstrap install as it is: rebuild it at the commit first, from the bench's worktree, and check the
# capture's program_sha256 against it (item 254: a capture names the worktree's commit regardless)
cd <worktree> && CARGO_TARGET_DIR=<repo>/target/deploy RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p tmdb-dataset

# operations and the real cluster (F93, M21): a schema's lineage and the fixture's four builds of
# `ObjectDb` (`schema.rs`: v0 without its bucket, v1 the bucket appended, v2 a table and a bucket
# appended, v3 a row changed), which `.schema("v1")` serves and `restage` rolls a node between;
# `EXTEND_SCHEMA` commits the child's own build with the pools its file names. The appended
# fingerprints and bundles; the committed schema, the table judge and the archive in process; and
# S14's rows, the activation by an append, the busy restore and the narrowed scrub through the
# fixture, whose clusters extend a schema only past `activate 15`, which shoaladm's bootstrap sends.
# rows_older_than_chunks recovers a survivor with force_recover and takes three and a half minutes
cargo test -p shoal --test fingerprint
cargo test -p shoal-core --lib -- control::schema control::types::tests::a_schema_extends objects::archive \
    control::store::tests::a_recovery_of_a_log_applied map::tests::a_map_names_the_tables_a_build_appends
cargo test -p shoal --test cluster_fixture -- --test-threads 6 objects_activate_by_an_append \
    an_appended_table_rolls pool_admin_is_authorized a_restore_judges_each_table objects_survive_a_backup \
    rows_older_than_chunks a_narrowed_scrub a_restore_waits_out an_idle_tables_backup
# a restore judges a bucket's archives whole, every tablet in exactly one, so a group whose archive
# failed is refused by name, never restored without its objects (item 315); the fixture's restore
# rows require a backup that wrote every group (`wait_backup_written`)
cargo test -p shoal-core --lib a_buckets_archives_are_judged_whole
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_restore_refuses_a_bucket_missing_an_archive
# a group's archive whose read was refused for now (a code a client retries) is driven again after five seconds, up
# to twelve tries (item 322, in part); `REFUSE_ARCHIVE_READS <n>` refuses a node's next archive reads
cargo test -p shoal-core --lib a_refusal_for_now_is_marked_so
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_backup_rides_out_a_refused_archive_read
# a backup's group queued behind a move or a repair of its set is released when that ends, behind whatever
# else still holds the set (item 323)
cargo test -p shoal-core --lib a_backup_queued_behind_a_move_or_a_repair
# and a repair or a backup not done is never forgotten past its bound of 64, only those done (item 324)
cargo test -p shoal-core --lib a_repair_or_a_backup_not_done
# a backup's record of every group's outcome beside its files, which a restore reads first and refuses a
# backup without, and a table group tried again on a refusal for now (item 322); `REFUSE_BACKUP_CUTS <n>` and
# `FAIL_BACKUP_CUTS <n>` refuse a node's next cuts of a table group for now or for good
cargo test -p shoal-core --lib -- a_record_ a_backup_without_its_record
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_restore_refuses_a_table_every_group \
    a_restore_refuses_a_backup_not_gathered a_restore_refuses_a_backup_without_its_record a_table_groups_backup_rides_out
# a group's restore finished by a drive that never installed it reports the file installed (item 327), and a restore
# rides out a verifying scrub's late report or stopped handle and an install met by one under way, its attempts kept
# between drives (item 297); `HAND_BACK_RESTORES <n>`, `FAIL_VERIFYING_SCRUBS <n> report|handle` and
# `FIND_INSTALLS_BUSY <n>` arm them on a node
cargo test -p shoal-core --lib a_restores_installed_file_is_kept
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_restore_resumed_at_verifying a_restore_rides_out_what_passes
# a restore's drives fenced one from another under wire 17 (item 336): each progress carries its group lead's term, an
# older lead's or a retried try's is refused, no phase moves back, and a drive behind the record is answered with it;
# `HOLD_MAPS_PAST_RESTORE on|off` holds a node's maps once they carry a restore, as a node catching up on the control log;
# a shard whose drive was taken over drives the group again only under a newer lead
cargo test -p shoal-core --lib -- a_restores_drives_are_fenced a_taken_over_drive_waits
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_restore_rides_out_a_drive_behind_its_record
# a cluster's first initialization rides out a moment with no control leader (item 337): the fixture's child asks an
# admin verb answered `NotLeader` again under the same operation for 15 s, inside its 30 s wait for a reply, and
# shoaladm's bootstrap initialization, activation and schema extension ride out an election for 60 s
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_initialization_rides_out_a_moment
# a control append waits for its answer at least `CONTROL_APPEND_FLOOR` (1 s), not openraft's 50 ms budget, and a
# control connection answers a membership request off its loop, so a forwarded proposal holds no vote behind it
# (Resolved #358); `SLOW_CONTROL_ANSWERS <ms>` delays a node's answers to the control appends it sends
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_control_leader_hearing_its_appends_late \
    a_forwarded_proposal_holds_no_ping_behind_it
# a shard probes its groups' cores at most once a second, on a task of its own, never after each applied batch on
# its loop (Resolved #352)
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_shard_probes_its_cores_at_most_once_a_second
# one stream budget a node, every shard's snapshot streams drawing on it (Resolved #204)
cargo test -p shoal-core --lib a_nodes_stream_budget_is_one_for_every_shard
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_nodes_streams_share_one_budget node_transfer_budgets
# a bundle that does not validate ends only its connection, answered `InvalidRequest`, and a forward that does not
# validate is dropped whole by the node it landed on, which lives (Resolved #362); `CORRUPT_FORWARDS <n>` corrupts a
# node's next forwards' bodies
cargo test -p shoal --test framing a_bundle_that_does_not_validate_closes_one_connection
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_forward_that_does_not_validate_ends_no_node
cargo test -p shoaladm --lib a_deploy_step_rides_out_a_control_election

# a chunk's file sized to its class (F96): the class; a slice's class files, fresh files and what a
# start leaves of them; growth by appends on copies and on 4+2, read back; the erasure coded rewrite;
# the wire 16 gate through the fixture; and X1's model with writes staged whole, which `whole`
# searches. A cluster sizes no chunk's file by its class until `activate 16`, which shoaladm's
# bootstrap sends, and its node's executors not before their first map. The dm-log-writes test runs
# short chunks grown whole too, and starts a slice on every state it replays (sudo, as F85's). The
# store's short section counts the device's bytes beside each chunk
cargo test -p shoal-proto --lib objects::tests::a_chunks_file_is_its_class
cargo test -p shoal-core --lib -- objects::store::slice shard::objects::erasure objects::lane::tests::a_cluster_node
cargo test -p shoal --test shared_flush -- --ignored --nocapture short_chunks
cargo test -p shoal --test objects -- climbs_its_classes short_stripe_stores_no_padding
cargo test -p shoal --test device_store apply_needs_no_space
cargo test -p shoal --test cluster_fixture -- --test-threads 6 chunk_files_take_their_class
cargo test -p shoal-model --test stripe_model writes_staged_whole
cargo run -p shoal-model --release --example stripe_search -- whole --seeds 2000
cargo run -p shoal-spike --release -- store quick --dir /optane/f96q --core 8 --only short
# reads from copies on disks by their queues (F97): a pool of copies on `.disks()`, a lone read off
# its coordinator's disk and reads queued behind a slowed arm (`SLOW_ARM`) spread to every holder
cargo test -p shoal --test cluster_fixture -- --test-threads 6 copies_on_disks_are_read_by_queue
# and a local read counted in its disk's queue from its choice, its executor held busy (item 314); the row
# says node zero's queue as its reads ran, read through the fixture's `WORK`, which asks no executor
cargo test -p shoal-core --lib a_local_read_counts_in_its_queue_from_its_choice
# a commit delay bounded by the sync (F98): the WAL writer waits after a sync no longer than its last
# batch took to write and sync, `wal_commit_delay` the most; a test stands a slow device in with
# `ShardWal::set_sync_hold`
cargo test -p shoal-core --lib -- a_commit_delay_waits_no_longer_than_the_batch_took a_commit_delay_groups_appends_into_fewer_syncs
# a WAL written into segments zero filled ahead, a batch's sync the device's flush alone, and in `shared` one flush a device for
# a node's shards, begun after the writes it covers completed (F138, `cluster.replication.wal_mode`, buffered unless named):
# openraft's suite in both modes, recovery across rotations and without a close, the refusal off XFS and ext4, and a cluster
# killed and started again in each; `faults::share_wal_flushes_anywhere` lets a test share flushes on the repository's btrfs
cargo test -p shoal-core --lib -- wal::flush wal::tests::a_directly_written wal::tests::direct_segments wal::tests::a_direct_wal \
    wal::tests::a_shared_wal
cargo test -p shoal --test cluster_fixture -- --test-threads 6 every_acknowledged_write_survives_a_kill_on_directly_written_wals
# a WAL segment 40 MiB unless named (O149), or half of retained_bytes in whole MiB where that cannot hold two, so a budget set
# for the old 10 MiB segments still starts; every path that opens a WAL reads `Replication::segment_bytes()`
cargo test -p shoal-core --lib -- an_unnamed_segment_fits_its_retention_budget the_replication_block_parses_with_its_defaults
# every shard's io_uring workers and its blocking thread where `resources.io_worker_cpus` names (F139, O147, O170): own, control,
# spare or a list, a shard's cpu refused by name since Linux 7.0 leaves a worker on its executor's cpu when the set holds it,
# proved on a probe ring at the start and registered by the glommio fork as each shard's main ring is made. The fork's rows
# sync a file and read its worker's affinity from /proc; the binary's rows read every shard's threads, one test at a time
cd ../glommio/glommio && cargo test --lib -- --test-threads 4 io_worker
cargo test -p shoal-core --lib io_workers
cargo test -p shoal --test io_workers
cargo test -p shoaladm --lib -- io_workers_on_a_shared_machine a_draft_round_trips_an_inventory
cargo test -p shoal-bench --test deploy_render a_rendered_io_worker_setting_reaches_the_engine
# a margin before a read of copies on disks leaves its local disk (F101): F97's choice by queue once
# a remote holder's queue carries `storage.object_timings.disk_read_margin`, four by default, and the
# local copy first where it is null (the fixture's `.local_disk_reads()`). The order alone, the
# setting, and both ways through the fixture
cargo test -p shoal-core --lib -- a_read_leaves_its_local_disk_only_past_the_margin a_disk_read_margin_is_four_unless_named
cargo test -p shoal --test cluster_fixture -- --test-threads 6 copies_on_disks_are_read
# a cache of the units reads verified (F102): `resources.object_cache`, an eighth of node_memory unless set since F107, shared out
# over a node's object executors by the slices each owns; a reader's read answered from it at a
# label it asks for, every change a slice makes to a chunk dropping its units. SHOAL_TEST_OBJECT_CACHE
# runs the object suites again with every node keeping one, as SHOAL_TEST_ROTATIONAL runs them on disks
cargo test -p shoal-core --lib -- objects::store::cache a_read_of_units_read_before every_change_to_a_chunk_drops \
    an_object_cache_comes_out_of_node_memory
# the cache's default (F107): an eighth of node_memory on a node that claims devices, settled at its
# start, a named size or 0 kept; and a node past its memory has its caches give units back before any
# shard evicts a row, each bound only lowered, the checks counted as `cache_yields`
cargo test -p shoal-core --lib -- --test-threads 6 a_nodes_cache_is_an_eighth_of_its_memory_unless_named \
    a_lowered_bound_gives_units_back the_caches_give_their_units_back_before_rows
cargo test -p shoal-proto --lib a_cache_yield_is_counted_apart_from_evictions
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_repeated_get_is_answered_from_its_holders_cache
# a node past its memory by more than eviction could free is past its floor (item 338): the eviction list keeps what it
# names summed (`server/memory.rs`, `EvictionList`), each shard publishes that and its rows (`NodeRows`), such a check is
# counted (`floor_checks`) and warned of every ten seconds at most, and each shard holds its evictable rows to a reserve
# of an eighth of its budget rather than evicting at every check; a node whose resident set at ready, less its rows and
# with object work and scans carved out, reaches node_memory is refused by name. Its rows are a binary of their own,
# since `faults::override_node_memory` is process wide
cargo test -p shoal --test resident_floor
cargo test -p shoal-core --lib -- server::memory:: a_floor_that_leaves_the_rows_nothing_is_refused
cargo test -p shoal-proto --lib a_floor_check_is_counted_apart_from_its_passes
# a node's heap by allocation site: a jemalloc-prof node's dump (`prof_final:true` dumps at a clean stop) symbolized with
# addr2line, which replaces round 15's lost scratch script (item 338)
python3 -I shoal-spike/results/heap.py /var/tmp/shoal-heap.<pid>.<n>.f.heap target/prof/release/tmdb-dataset-node 3
# a gated request keeps its class through the executor's dispatch and the lane's (item 299): a
# rebuild's read leaves the cache as it was, and a scrub's listing keeps to its device's ceiling
cargo test -p shoal-core --lib -- a_background_read_leaves_the_cache a_scrub_listing_draws_on_its_devices_ceiling
SHOAL_TEST_OBJECT_CACHE=64MiB cargo test -p shoal --test objects
SHOAL_TEST_OBJECT_CACHE=64MiB cargo test -p shoal --test cluster_fixture -- --test-threads 6 stripe stale uncommitted \
    staged_bytes retried ack_requires whole_object append_race pending_bytes one_reads strong_read read_overlays \
    returning_device move_serves rebuild_never flipped_bit corrupt_chunk erasure degraded_read retired_object \
    discard_requires unexplained_chunk a_holder_behind_its_folds a_repeated_get
# a strong read's round in a capture (F99): each shard counts its strong reads' barrier waits and the
# empty appends it sent and answered, by bucket (`RoundStats`, the `Replication` report's `rounds`),
# and since item 302 each barrier it obtained as a leader by lease and by round (`by_lease`, `by_round`,
# which a capture does not keep yet); the fixture reads them with `ROUNDS`, `shoaladm bench` keeps what
# each member's gained over a run in the run's `rounds`, and `stores-ab-report.py --rounds` prints them
cargo test -p shoal-core --lib replication::report
cargo test -p shoaladm --lib bench::rounds
# and a committed write's wait for its coordinator's own copy, by bucket and by how it ended (`ApplyWaits`,
# item 291), which the fixture reads with `APPLY_WAITS` and the lagging-copy row judges in place of its round trip
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_write_through_a_lagging_copy
# memory in a capture (F104): each shard counts its eviction passes by what began them (its rows past
# its budget, or the process past `node_memory`), a node's figures sum them and carry its cache of
# read units, a capture keeps both for each member, and `stores-ab-report.py --memory` reads them;
# `--preload-file <table or bucket>=<rows or percent>` preloads one file of a dataset to its own amount
cargo test -p shoal-proto --lib evictions_are_counted_by_what_began_them
cargo test -p shoal-core --lib a_nodes_evictions_and_cache_are_its_shards
cargo test -p shoal-loadgen --lib a_file_names_its_own_preload
cargo test -p shoaladm --lib a_file_is_preloaded_by_its_own_flag
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_strong_reads_round_is_counted
# strong reads inside a leader's lease, as a setting (F100): `cluster.replication.lease_reads`, off by
# default, takes a barrier as openraft's `LeaseRead` while a quorum acknowledged the leader within half
# its lease (`Lease::holds_for_reads`) and a round otherwise; the fixture's `.lease_reads()`, an
# inventory's `replication: {lease_reads: true}`, and `AB_<side>_LEASE=true` in `stores-lab.sh ab`
cargo test -p shoal --test cluster_fixture -- --test-threads 6 lease_reads_send_no_round a_lease_read_refuses \
    strong_read_refuses_isolated_old_primary
# plaintext peer lanes, a deployment's choice (F103): an inventory's `plaintext_lanes: true` renders
# no `cluster.tls`, issues no leaf, loads no kernel tls module, and is fixed at bootstrap, every later
# command refusing an inventory that names the other kind; the engine runs plaintext without
# `cluster.tls` as it always did, and says so at a cluster node's start. `AB_<side>_PLAIN=true` in
# `stores-lab.sh ab`
cargo test -p shoaladm --lib -- peer_lanes_are_tls_unless_named_plaintext a_cluster_keeps_the_peer_lanes \
    plaintext_lanes_render_no_tls a_plaintext_unit_loads_no_tls_module
cargo test -p shoal-bench --test deploy_render a_rendered_plaintext_node_starts_without_certificates
# a range read as one run of whole-unit pieces on SSDs as on disks, each unit verified where the
# device put it and answered from there, a span holding its read's draw (F105)
cargo test -p shoal-core --lib -- a_range_is_read_as_one_run a_span_is_answered_where_the_device_put_it \
    a_run_of_several_pieces_is_answered_whole a_held_span_keeps_its_draw
# a read's bytes across the lane uncopied (F106): the fork's vectored write, a read's head and bytes
# against its body and decoded in place, a body read unzeroed, a read kept in its frame, a peer that
# reads no answers holding a bounded budget, and a 2+1 object across lanes under kTLS
cd ../glommio/glommio && cargo test --lib -- --test-threads 4 vectored
cargo test -p shoal-proto --lib peer::chunk    # every_requests_parts_are_its_body among them
cargo test -p shoal-core --lib -- --test-threads 6 a_body_is_every_byte_its_peer_sent a_read_across_the_lane_stays_in_its_frame \
    a_peer_that_reads_no_answers_holds_a_bounded_budget
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_object_crosses_its_lanes_under_ktls
# a served lane whose answer cannot be written ends, its asker's requests refused by name (item 307)
cargo test -p shoal-core --lib a_lane_whose_answers_cannot_be_written_ends
# a reader's read over a lane whose answer does not come is refused by name at `cluster.transport.object_read_timeout`
# (10 s), its link and socket logged, and a rebuild's read is not bounded (item 316, in part)
cargo test -p shoal-core --lib a_read_whose_answer_does_not_come_is_refused_at_its_bound
# and the socket's view it logs says whether the kernel has anything for the link to read, which under kernel
# TLS sees a record its layer holds where the queue count does not; a late answer is logged at WARN (item 316)
cargo test -p shoal-core --lib a_sockets_view_says_whether_it_is_readable
# an object attempt that makes no progress for `Deadlines::object_attempt` gives up by name, OutcomeUnknown
# for a write and Timeout for a read, and is retried under its identity (item 308)
cargo test -p shoal --test objects an_object_attempt_that_makes_no_progress_gives_up
# a put whose task takes none of its bytes within the query deadline is given up and its connection read on,
# so the operations behind it on that connection are answered (item 309); `faults::hold_feed` holds a path's
# puts' bytes unread
cargo test -p shoal --test objects a_put_whose_task_takes_nothing_leaves_its_connection_read
# every peer lane probes its peer after `cluster.transport.keepalive` (10 s) and a client's connection after a
# minute at both ends (item 310): the options read back, and every connection of a cluster node read with `ss -o`
cargo test -p shoal-proto --lib keepalive_is_set_on_the_socket
cargo test -p shoal --test objects both_ends_of_a_clients_connection_are_kept_alive
cargo test -p shoal --test cluster_fixture -- --test-threads 6 every_lane_and_client_connection_is_kept_alive
# a lane of rounds' minimum RTO (item 304): a frame is one segment since the vectored write, and the kernel
# probes a lone segment's loss after its minimum RTO, so the replication and control lanes set one
# (`cluster.transport.rto_min`, 5 ms); ~~a client's connections and~~ the lanes of bytes keep the kernel's,
# as a client's connection does once it carries an object (below), a short timeout restarting an idle
# connection's window. The fixture row reads each node's sockets with
# `ss`, told apart by their ports, and skips by name without it
cargo test -p shoal-core --lib -- rto_min_is_set_on_the_socket a_minimum_rto_is_five_milliseconds_unless_named \
    only_the_lanes_of_rounds_take_the_minimum_rto
cargo test -p shoal --test cluster_fixture -- --test-threads 6 lanes_of_rounds_retransmit_on_the_minimum_rto
# and a client's connection holds `networking.rto_min` until it carries an object, read through this process's
# own descriptors against a node in process
cargo test -p shoal --test objects a_connection_holds_the_minimum_rto_until_it_carries_an_object
# a node's object work in flight (F108): each executor's lanes count into atomics the store reads without
# its mailbox (`objects/inflight.rs`), a node's figures carry them (`NodeStats::objects`, the pools tab of
# the stats view, a capture's `objects`), the refusals that end a wait log a WARN every ten seconds at
# most, and the fixture's `OBJECTS` answers `work` from the atomics, its mailbox half bounded at 10 s
cargo test -p shoal-proto --lib object_work_from_a_build_before_it_reads_as_none
cargo test -p shoal-core --lib objects::inflight
cargo test -p shoal-loadgen --lib a_samples_object_work_round_trips
cargo test -p shoal --test cluster_fixture -- --test-threads 6 object_work_in_flight_is_read_while_held
# a get answered from its stripes' buffers (F109): a read's range is the parts its stripes were read in
# (`objects/range.rs`), its frames written from them and its checksum folded from them, a hole's from its
# length (`checksum::zeros`); a client refuses a read whose bytes do not hold its checksum
cargo test -p shoal-proto --lib the_checksum_of_zeros_needs_no_pass
cargo test -p shoal-core --lib -- objects::range what_a_query_carries_between_shards_is_send
cargo test -p shoal-client --lib a_read_whose_bytes_do_not_match_its_checksum_is_refused
cargo test -p shoal --test objects a_hole_reads_as_zeros
# the store's checks in place and a local read handed over whole (F110): the fork's read into a caller's
# heap buffer and `OwnedDmaBuffer`, a local read's bytes crossing in the buffer it filled with its draw,
# a header's checksum fed where its block lies, and the store's suites on SSDs and disks
cd ../glommio/glommio && cargo test --lib -- --test-threads 4 read_into a_hook_fails
cargo test -p shoal-core --lib -- --test-threads 6 objects::
cargo test -p shoal --test device_store --test devices --test objects
SHOAL_TEST_ROTATIONAL=1 cargo test -p shoal --test device_store --test objects
# what each always-on figure costs a call, on one pinned core (O153): a step's clock reads, a wall read, a counter, the
# object figures it fixed as they were and as they are; `served_on` is kept only while `faults::track_served_on` asks
cargo run -p shoal-spike --release -- figures --core 8 --out <json>
# no walk of a chunk's records nests a call for each (item 313): nine hundred records over one chunk, read at
# its top and applied, where a call nested for each overflowed the executor's stack and ended the process
cargo test -p shoal-core --lib a_long_chain_of_records_applies_in_order
# a write in place tries its stripes again for its query's time, never a count of rounds, paced once it lost
# eight in a row, and a refusal names its rounds (item 312); `faults::refuse_stripe_commits` refuses a path's
# next commits as another writer's would be
cargo test -p shoal --test objects -- a_write_that_keeps_losing_its_stripe small_writes_from_eight_writers
cargo test -p shoal-core --lib a_losing_write_paces_its_rounds
# an executor never parks while a task queue is active (item 249): a run of its queues that found a
# preemption due before any ran answered that nothing ran, and the executor slept with them queued.
# The fork's test, then the lane tests at six threads, which hung about one run in thirty before it.
# GLOMMIO_SLEEP_PROBE=<file> has an executor about to sleep with work it never ran say so there
cd ../glommio/glommio && cargo test --lib -- --test-threads 4 a_preemption_due
cargo test -p shoal-core --lib objects::lane::tests -- --test-threads 6
# the lane's buffers (F111): a served lane's ready answers in one call within 64 and 4 MiB, a cache hit as
# slices of its units, a piece's units read straight into its device's buffer, other bodies in an arena
cargo test -p shoal-core --lib -- answers_ready_together a_whole_chunk_across_the_lane a_hit_is_slices an_arena
cargo test -p shoal-proto --lib peer::chunk
# BBR on the object sockets (F112): the option set and read back, the lane it belongs to, both keys,
# a client's connection at both ends once it carries an object (reno, which any process may take),
# both ends of the object lanes in a cluster read with `ss`, and shoaladm's key, render and unit
cargo test -p shoal-proto --lib sockets
cargo test -p shoal-core --lib -- only_the_object_lane_takes an_object_connections_congestion_control
cargo test -p shoal --test objects a_connection_takes_its_congestion_control
cargo test -p shoal --test cluster_fixture -- --test-threads 6 object_lanes_run_under_the_named_congestion_control
cargo test -p shoaladm --lib -- object_congestion a_unit_loads_the_congestion_control the_unit_runs_the_deployed
cargo test -p shoal-bench --test deploy_render a_rendered_object_congestion_reaches_the_engine
# idle connections keep their window on every node's host (F113), and F112's BBR opt-in: an inventory's
# key, false unless named; each unit's file under /etc/sysctl.d, the host's own value carried in it and
# put back by the last unit's removal, the scripts run for real under sh and zsh against a directory
# of their own; and the congestion keys the host's unless named in the engine, shoaladm and the render
cargo test -p shoaladm --lib -- slow_start_after_idle idle_connections_keep_their_window object_congestion
cargo test -p shoal-core --lib an_object_connections_congestion_control_is_the_hosts_unless_named
# an inventory's `scans:` rendered into every node's file as written and judged by its start, a key the engine does
# not read refusing it by name, and kept by the wizard (F116, F119's settings on a deployed node)
cargo test -p shoaladm --lib -- a_node_file_carries_the_inventorys_scans a_draft_round_trips_an_inventory
cargo test -p shoal-bench --test deploy_render a_rendered_scans_section_reaches_the_engine

# a burst of writes on a leader leaves its replication running (item 284): its shard loop yields between
# messages, a link's answers reach the network from the link's own task, and a member's unanswered requests
# are its silence only while it sends nothing; `SLOW_MESSAGES <n> <us>` holds a node's loops over a burst
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_burst_on_a_leader_leaves_its_hops_answered \
    an_overloaded_group_sheds a_write_to_a_silently_cut_leader a_silent_partitions_first_seconds
# a row that needs one member to win an election arranges it: `ELECT <group hex> on|off` sets a node's copy's own
# campaigns through openraft's switch (item 142's move resume row), and records a hold every place that turns a copy's
# elections on reads first (`faults::hold_elections`), so the shard's own rule for standing - links back, a reserve
# lifted, a head start ended - never lets a held copy stand; each shard's groups view says whether it stands (`stands`),
# and `LINKS` answers whether a node judges its links slow, which hands its leads on, and how often it has
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_source_resuming_a_move_hands_the_lead_on a_held_copy_stays_held
cargo test -p shoal-core --lib a_group_held_from_standing_is_held_until_let_go
# and a hop written before its leader died is unknown by name, which the dead primary row allows alone (item 289)
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_hop_written_before_its_leader_died a_dead_primary_fails
# an empty placement group moves off a failed device with no admission, and a put held across its move is made whole
# (item 250): `ADMIT on|off` holds a node's move drivers from asking for admission, `HOLD_FEED <prefix> <ms>|clear`
# holds its puts after placing and `FEEDS_HELD` counts them; and a slice on a device removed as lost is released
# without a seal (item 333)
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_empty_group_moves_off an_empty_erasure_coded_group \
    a_put_held_across_its_empty_groups_move a_slice_on_a_device_removed_as_lost
# a plan's move that loses every try to the topology version leaves its step pending for the next pass, never failed (item
# 331): `STALE_PLAN_MOVES <n>` makes a node's next proposals of a plan's move stale, as a busy control log does
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_plan_move_that_loses_every_try_stays_pending

# conditional writes on every table kind of a standalone server (F68); the replicated half - a
# race through three nodes, a refused retry, a compaction and restart, the wire 7 gate - is four
# `conditional` tests in the fixture. a cluster refuses one until `activate 7`
cargo test -p shoal --test conditional_writes
cargo test -p shoal --test cluster_fixture -- --test-threads 6 conditional

# a client cancelling a bundle it stops reading (F75): raw sockets and the client against a held
# shard, and the peer cancel through two nodes. the lab's run of it is `tmdb-dataset-loader
# abandon -i <inventory> --cancel true|false`, which prints what the members wrote and were spared
cargo test -p shoal --test cancel
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_cancel_follows
# and a stream already begun cut as its read relay reads the cancel (F114): a shard held while its client
# cancels and reads at memory speed, and a cut bundle's other streams held until the acknowledgement
cargo test -p shoal --test cancel -- a_cancel_cuts_a_stream_its_shard_has_not_handed_on an_early_cut_opens_no_other_stream
cargo test -p shoal-core --lib outbox::
# a write that stops part way through a frame, dropped or failed, tears its connection: nothing more is written on it and
# the pool never hands it out again (Resolved #403)
cargo test -p shoal-client --lib a_write_dropped_part_way_leaves_its_connection_torn
# a link whose peer refuses every dial warns of it once a run, then every ten seconds, and a dial that never
# connected is not logged as a link that went down (item 319)
cargo test -p shoal-core --lib a_refused_peer_is_warned_of_once_not_at_every_dial
# a connection past its pool's lifetime keeps the answers it owes (item 317): a get on an old pooled
# connection, held three seconds on its node by `faults::hold_read`, answered whole
cargo test -p shoal --test objects a_connection_past_its_lifetime_keeps_the_answers_it_owes
# a dropped client's pool opens no connection (item 303): its dials counted through a forwarder
# between the client and a node in process, after a query had the pool replace broken ones
cargo test -p shoal --test pool a_dropped_client_dials_nothing
# and a connection in flight at the drop is refused outside `connect_to`'s logged span, with no ERROR (Resolved #364): its
# own binary, since the subscriber that counts the client's ERRORs is process wide
cargo test -p shoal --test dropped_client_logs

# the fixture's storage faults (F70): `FAULT_DIR <dir> torn <bytes> | full <bytes> | lost | clear`
# arms one in a child, through the I/O hook the glommio fork gained for it. Their match to a real
# device behind device-mapper needs passwordless sudo, losetup, dmsetup and mkfs.ext4, and is ignored
cargo test -p shoal --test cluster_fixture -- --test-threads 6 device_faults
cargo test -p shoal --test kernel_faults -- --ignored --nocapture

# item 33's reproduction (F41): a standalone two shard get whose shares are held expires at the
# bundle deadline. run against the tree with the gather sweep disabled it never returns
cargo test -p shoal --test gather_expiry

# the tablet groups' WAL under openraft's storage suite, plus the rotation, stream and checkpoint
# tests (F40). the memory log the ephemeral tables replicate through runs the same suite
cargo test -p shoal-core wal
# a checkpoint write captures and encodes its groups a step at a time on a task of its own, the sidecar byte for byte the
# whole encoding's, and a compacted segment's partitions are marked evictable 256 a step from the second inbox (O159)
cargo test -p shoal-core --lib -- the_sidecar_encoded_in_steps one_walk_takes_what_two_walks_took
cargo test -p shoal --test resident_floor a_compacted_segment_past_a_step_is_marked_whole

# the control plane's two conformance suites and its crash test (F37): the glommio runtime under
# openraft's own suite, the control store under openraft's storage suite, and a torn append
cargo test -p shoal-core control

# the Q1/Q13 spike (F37): not a benchmark and never a capture. prints the idle and durable tables
# the decision record in docs/src/distributed/protocol.md carries, labelled by host and governor
cargo run -p shoal-spike --release
# and its second question (F39): what a topology push and the members' status reports cost as
# the cluster grows, which is the Q13-at-M3 record on the same page
cargo run -p shoal-spike --release -- fanout

# the X4 spike: erasure coding crates fed the same buffers, checked and timed on one core. NOT a
# workspace member - it is its own workspace with its own Cargo.lock, so its six candidates stay out
# of the workspace's lockfile and no workspace build needs a C toolchain. The chosen one,
# rusty_erasure, entered the workspace's lockfile ahead of M18 with X9, ~~behind shoal-core's `x9`
# feature and nothing else~~ through shoal-spike alone since F85 removed that feature. isa-l
# builds the ISA-L it bundles, which needs `sudo apt install nasm autoconf automake libtool
# pkgconf`. Build it for the lab's Zen1 hosts in a target dir of its own, and natively for europa
# with the C kernels of reed-solomon-erasure native too (from a clean target dir: its build script
# does not rerun when that variable changes). The tables are on
# docs/src/object-storage/erasure-coding-crates.md
cd shoal-spike-erasure && CARGO_TARGET_DIR=../target/lab/x4/znver1 RUSTFLAGS="-C target-cpu=znver1" \
    cargo build --release
cd shoal-spike-erasure && RUST_REED_SOLOMON_ERASURE_ARCH=native CARGO_TARGET_DIR=../target/lab/x4/native \
    cargo build --release
target/lab/x4/native/release/shoal-spike-erasure --quick --core 8          # proves every adapter runs
target/lab/x4/znver1/release/shoal-spike-erasure all --core 2 --out titan-znver1.json   # on the host
target/lab/x4/native/release/shoal-spike-erasure report *.json            # the page's summaries

# the X5 spike: every checksum candidate fed the same buffers, held to published check values,
# compared across hosts, builds and ways of feeding it, and timed on one pinned core. NOT a
# workspace member, for X4's reason: no candidate reaches the workspace's lockfile before M13 adds
# the chosen one. An x86-64 level build needs `+aes`: the levels do not carry it and gxhash 3
# refuses to compile without it. `--features gxhash3-hybrid` builds for znver1 and dies of SIGILL
# on the Zen1 hosts, which is one of its findings. The tables are on
# docs/src/object-storage/checksums.md
cd shoal-spike-checksum && CARGO_TARGET_DIR=../target/lab/x5/znver1 RUSTFLAGS="-C target-cpu=znver1" \
    cargo build --release
cd shoal-spike-checksum && CARGO_TARGET_DIR=../target/lab/x5/x86-64-v3 \
    RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+aes" cargo build --release
target/lab/x5/znver1/release/shoal-spike-checksum --quick --core 8          # proves every adapter runs
target/lab/x5/znver1/release/shoal-spike-checksum all --core 2 --out titan-znver1.json   # on the host
target/lab/x5/znver1/release/shoal-spike-checksum report *.json            # the page's summaries

# the X2 spike: S5's placement candidates simulated over generated pool maps, from the lab's three
# hosts to fifty of twenty-four, for fill, movement, feasibility and exceptions. Pure and seeded, so
# `placement` prints the same tables on every host (75 seconds on europa's 32 threads); `lookups`
# times one answer a candidate on a pinned core, the only host-dependent figure, and `fanout` sizes
# the pool map's frame beside the tablet map's. A subcommand of shoal-spike, so it builds the engine:
# for the Zen1 hosts in a target dir of its own. The tables are on
# docs/src/object-storage/placement-simulation.md, the raw ones in shoal-spike/results/
cargo run -p shoal-spike --release -- placement > shoal-spike/results/x2-placement.md
cargo run -p shoal-spike --release -- placement --only lab --per-tablet 1,4   # a quick look
CARGO_TARGET_DIR=target/lab/x2/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
target/lab/x2/znver1/release/shoal-spike placement lookups --core 2 --label znver1   # on the host
target/lab/x2/znver1/release/shoal-spike fanout                                      # on the host

# the X21 simulation: a declared order's placement values, uniform and Zipf 0.9, 1.1 and 1.3, spread 1 to 4096 a
# value, over the lab's three nodes and larger, each value's writes split evenly over its buckets and the tablets
# dealt to groups by the product's `owner_of`. Pure and seeded like X2's (35 seconds on europa's 32 threads, the
# same bytes on any count of them); its tables are in shoal-spike/results/x21-spread.md and on
# docs/src/future-work/scans/declared-order-priced.md
cargo test -p shoal-spike order::
cargo run -p shoal-spike --release -- order > shoal-spike/results/x21-spread.md
# and X21's spike build (branch x21-spike in target/lab/x21/wt-spike, never merged, its glommio, openraft and
# base2histogram linked beside it): an order index kept at a declared-order table's apply and committed by
# generation with each segment's merge, and `x21`, whose legs run a cluster of one in process. x21-host.sh is
# copied to europa or titan and run in a unit there (writes on four sides, rw50 and update100, an entry timed,
# ordered pages over four layouts), the tmdb node, timers and governor held and put back; `start cluster` runs
# the side cluster `x21`'s side-rounds, the index switched by a drop-in (SHOAL_SPIKE_ORDER), ABBA twice.
# x21-report.py slims the captures and prints the record's tables, docs/src/future-work/scans/declared-order-priced.md
sh shoal-spike-scan/results/x21-lab.sh snapshot && sh shoal-spike-scan/results/x21-lab.sh build && sh shoal-spike-scan/results/x21-lab.sh check
QUICK=1 sh shoal-spike-scan/results/x21-lab.sh start-host europa   # every in-process leg once; then titan
sh shoal-spike-scan/results/x21-lab.sh start-host europa && sh shoal-spike-scan/results/x21-lab.sh start-host titan
sh shoal-spike-scan/results/x21-lab.sh data && sh shoal-spike-scan/results/x21-lab.sh start cluster   # once both are done
sh shoal-spike-scan/results/x21-lab.sh fetch-host titan && sh shoal-spike-scan/results/x21-lab.sh fetch && sh shoal-spike-scan/results/x21-lab.sh verify
python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/x21 > shoal-spike-scan/results/x21/report.md
# the order index's storage (F162, M27's first step): a delta map a generation, slotted pages walked in place, runs merged by
# tiering, every step yielding within 20 µs of the wall; nothing calls it until the rest of M27. Its timing commits a million
# entries and merges them, each poll's own cpu read, its files where SHOAL_ORDER_INDEX_DIR names (an XFS, as a node's map root
# is: the repository's btrfs closes a file far more dearly); titan's figures came from a znver1 build of the same test binary
# run in a unit with LimitMEMLOCK=infinity, as the lab's legs run
cargo test -p shoal-core --lib order_index::
SHOAL_ORDER_INDEX_DIR=/optane/f162 taskset -c 12 cargo test --release -p shoal-core --lib -- --ignored --nocapture \
    the_longest_poll_of_a_merge
# a run of the paged map whose trailer's footer offset and length overflow when summed is refused, never read (Resolved #433)
cargo test -p shoal-core --lib a_trailer_whose_footer_overflows_is_refused
# an order index's step planned by its units (O196): a run of entries, a page, a merge's page or block, a chunk begun only where
# what its kind has cost leaves the step room for it, the costs learned by the wall (up at most a doubling, down an eighth of the
# gap, never past the step) and kept on the index; the rules, a step whose units each fill it taking one a poll, and the costs
# learned. The timing runs a control task of 20 µs of fixed work polled in turn with the index and fails if a poll's median
# passes the step by half a microsecond or its 99th percentile passes the control's
cargo test -p shoal-core --lib -- order_index::merge::tests order_index::tests::a_unit_its_step_has_no_room \
    order_index::tests::an_index_learns_its_units_costs
# and M27's first step judged on X21's in-process legs (2026-11-20): the lab branch m27-index-lab (never merged) in
# target/lab/m27-index/wt puts X21's harness on F162, its commit once a job and its merges after; x21-lab.sh runs every leg on
# europa and titan as X21's did, HDIR keeping their records apart from X21's, and x21-report.py sets the indexed side beside
# the spike's own records. The predictions are shoal-spike-scan/results/m27-index/predictions.md
LAB=$PWD/target/lab/m27-index SPIKE=$PWD/target/lab/m27-index/wt OUT=shoal-spike-scan/results/m27-index HDIR=/var/tmp/m27-index \
    sh shoal-spike-scan/results/x21-lab.sh build      # and snapshot, check; QUICK=1 start-host europa | titan first
LAB=$PWD/target/lab/m27-index SPIKE=$PWD/target/lab/m27-index/wt OUT=shoal-spike-scan/results/m27-index HDIR=/var/tmp/m27-index \
    sh shoal-spike-scan/results/x21-lab.sh start-host europa   # and titan at once; then status-host, fetch-host, verify
python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/m27-index/x21 \
    --spike shoal-spike-scan/results/x21 > shoal-spike-scan/results/m27-index/report.md
# and its writes and mixes legs again (2026-11-20, 2026-11-21): x21-host.sh runs every side with mimalloc's periodic
# collection at its ceiling (GENERIC_COLLECT, O194) and its purge off (PURGE_DELAY, O195), lab settings no deployed node
# takes, and the lab branch runs a control task, a fixed 20 µs of work in the compactor's queue every millisecond, whose
# longest stretch over an arm's rounds is the host's floor the step clause is judged against. SHOAL_SPIKE_LONGPOLL_NS has
# the driver log a poll past it to stderr with its thread and monotonic times, for bpftrace's timer samples (profile:hz)
# or its kernel events lined up beside it: perf's hardware sampling hid the allocator's walks, and a timer sample can
# never land inside a hard interrupt. The record is docs/src/future-work/scans/m27-index-lab.md
LEGS="writes mixes" LAB=$PWD/target/lab/m27-index SPIKE=$PWD/target/lab/m27-index/wt \
    OUT=shoal-spike-scan/results/m27-index/purge-off HDIR=/var/tmp/m27-index-purge-off sh shoal-spike-scan/results/x21-lab.sh start-host europa
python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/m27-index/purge-off/x21 \
    --spike shoal-spike-scan/results/x21 > shoal-spike-scan/results/m27-index/purge-off/report.md
# and O196 on the lab (2026-11-21): the same legs on both hosts at once on m27-index-lab-o196 (never merged,
# target/lab/m27-o196/wt), the lab branch with O196's planned steps cherry-picked and its phase marks kept, so a record
# names the phase that held each index poll past 100 µs (`long_by_phase`, `long_stretch_max_ns`) beside the control's
# stretches; its predictions are shoal-spike-scan/results/m27-index/o196/predictions.md
LEGS="writes mixes" LAB=$PWD/target/lab/m27-o196 SPIKE=$PWD/target/lab/m27-o196/wt \
    OUT=shoal-spike-scan/results/m27-index/o196 HDIR=/var/tmp/m27-index-o196 sh shoal-spike-scan/results/x21-lab.sh start-host europa
python3 -I shoal-spike-scan/results/x21-report.py report shoal-spike-scan/results/m27-index/o196/x21 \
    --spike shoal-spike-scan/results/x21 > shoal-spike-scan/results/m27-index/o196/report.md
# and item 434 traced (2026-11-22, Resolved #434): europa's index polls past 100 µs are its memory system's stalls,
# memory-wide under X21's load, so M27's exit judges the step clause against a memory control beside the ALU one. The lab
# branch m27-index-lab-i434 (target/lab/i434/wt, never merged) runs it on every shard (`mem_control` in a record: 160
# dependent loads through a 64 MiB ring a millisecond) and logs every long poll's gap and long control stretch with its cpu
# and monotonic window (LONGPOLL_NS, 100 µs). LEGS=trace runs insert256 on and off beside a tracer as TRACE_PLAN says:
# events (bpftrace's interrupts, vectors, timers, task work and syscalls on the shards' cpus, SMIs counted), probes
# (results/i434/probe.c on spare cpus of both CCDs, built there), samples, none. LEGS=pin runs a pin against none:
# latency (/dev/cpu_dma_latency held at PIN_LATENCY_US) or dpm:<level>. Every change is put back on every way out, and
# the APU's DPM level is in verify's snapshot; fetch-host copies the traces to $LAB/trace-europa, about a GB
LEGS=trace LAB=target/lab/i434 SPIKE=target/lab/i434/wt OUT=shoal-spike-scan/results/i434 HDIR=/var/tmp/i434 \
    sh shoal-spike-scan/results/x21-lab.sh start-host europa   # then fetch-host europa
LEGS=pin PIN_ROUNDS=6 LAB=target/lab/i434 SPIKE=target/lab/i434/wt OUT=shoal-spike-scan/results/i434/pin HDIR=/var/tmp/i434-pin \
    sh shoal-spike-scan/results/x21-lab.sh start-host europa
python3 -I shoal-spike-scan/results/i434-report.py --records shoal-spike-scan/results/i434/x21/europa \
    --trace target/lab/i434/trace-europa --binary target/lab/i434/deploy/release/x21 > shoal-spike-scan/results/i434/report.md

# the X6 spike: S6's device store measured on a filesystem as a slice's executor drives it - a
# whole chunk against a slot of a shared file, the journal, a partial write journalled against
# cloned (FICLONERANGE), removing, listing a placement group cold, a unit read cold, fragmentation
# after clones, and one device under one to eight executors. A subcommand of shoal-spike. It runs
# as root (it drops caches and locks memory), refuses tmpfs and the root filesystem, and writes
# records that `report` merges across rounds and judges against the four triggers. The lab's run
# is shoal-spike/results/x6-lab.sh: four rounds, the filesystems' order alternating, seven hours on
# titan for three filesystems and forty minutes more for `--only chunk-recycle`. The 970 EVO's
# flush has two regimes (0.9 ms rested, 3 ms after synced writes), so a figure that involves a
# sync depends on what ran before it: x6-order.sh is the check. /xfs on titan and hyperion is the
# lab's fitted XFS, an LV beside the root; europa's Optane at /optane is XFS since 2026-10-03.
# The tables are on docs/src/object-storage/device-store-ssd.md
CARGO_TARGET_DIR=target/lab/x6/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
sudo target/lab/x6/znver1/release/shoal-spike device quick --dir /optane/x6/quick   # proves every measurement runs
sudo /var/tmp/x6/shoal-spike device all --dir /xfs/x6 --round 1 --out titan-xfs.json   # on the host
target/lab/x6/znver1/release/shoal-spike device report shoal-spike/results/x6-*.json   # intervals and verdicts

# the X7 spike: X6's harness (`shoal-spike device`) on the lab's rotational disks, a WD140EDFZ in
# titan and hyperion (14 TB; it reports 5400 rpm and turns at 7200) and a WD6001FZWX in europa
# (6 TB, 7200 rpm), each /dev/sda with one partition spanning it. Every leg makes XFS or ext4 over
# the whole disk for itself, the order alternating by round, and --ssd-dir names the host's SSD for
# the sides that journal or keep a slice there (/xfs/x7 on titan and hyperion, /optane/x7 on
# europa). Its own measurements: seq (sequential and random by size and depth), sync, contend (a
# read and a stage while applies run), scrub (a foreground under a scrub's budget), shared (one
# executor driving an SSD's slice and the disk's), and wcoff, which x7-lab.sh runs after each XFS
# leg with the disk's write cache off (hdparm -W0 and a rescan, so the kernel stops flushing) and
# turns it on again. `cache` is the supplement that runs contend and scrub with the cache on and
# off, and fio's reads beside synced writes. Each host runs as a systemd unit, x7-lab: about nine
# hours for titan's full set and six for hyperion's core, the hosts at once. Never point it at a
# disk with data: setup wipes /dev/sda, and finish leaves an empty XFS at /hdd for X12 and M19.
# Never build on europa while its unit runs. The tables are on
# docs/src/object-storage/device-store-hdd.md
CARGO_TARGET_DIR=target/lab/x7/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
sudo target/lab/x7/znver1/release/shoal-spike device quick --dir /hdd/x7/quick --ssd-dir /optane/x7/quick   # proves every measurement runs
sh shoal-spike/results/x7-lab.sh setup europa titan hyperion          # once: wipe and partition each disk
sh shoal-spike/results/x7-lab.sh start titan full                      # and hyperion core, europa full
sh shoal-spike/results/x7-lab.sh status titan                          # then extra (hyperion), cache, fetch, finish
target/lab/x7/znver1/release/shoal-spike device report shoal-spike/results/x7-*-hdd-*.json   # intervals and verdicts

# the X10 spike: rows shaped like the object store's two generated rows (S3's ObjectMeta and
# StripeMeta) through today's persistent unsorted tables on the lab's cluster - rows a second a
# group, bytes a row on disk and in memory cold and resident, a commit to a row a restart left
# cold, and an object held inline from 1 KiB to 1 MiB. Its own workspace crate, shoal-spike-rows
# (a schema, a node program and `x10`, the driver with every shoaladm command flattened in), since
# the cold commit is an update shoaladm bench cannot drive. Its inventory is tmdb_cluster.yaml
# renamed x10 with its own ports and roots (titan and hyperion on /xfs). results/x10-lab.sh runs
# four rounds of three legs (rate, rows, size), each on a cluster bootstrapped for it, under the
# performance governor, the driver pinned clear of europa's node; about three and a half hours.
# LEGS=remedy runs the supplement on the read before a commit, about an hour. The tables are on
# docs/src/object-storage/stripe-row-costs.md. Since M12 (F79) the schema declares a bucket and the
# driver writes its generated rows, which the front door refuses to any client: the node is built
# with `--features generated` (shoal's open-generated-tables, never a default), and M12's run of
# the rate and rows legs went to OUT=shoal-spike-rows/results/m12 beside X10's own record
CARGO_TARGET_DIR=target/lab/x10/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-rows --features generated
QUICK=1 ROUNDS=1 OUT=target/lab/x10/quick sh shoal-spike-rows/results/x10-lab.sh   # proves every leg runs
sh shoal-spike-rows/results/x10-lab.sh                                              # the four rounds
LEGS="rate rows" OUT=shoal-spike-rows/results/m12 sh shoal-spike-rows/results/x10-lab.sh   # M12's exit
LEGS=remedy sh shoal-spike-rows/results/x10-lab.sh                                  # the supplement
target/lab/x10/znver1/release/x10 report shoal-spike-rows/results/x10.json         # intervals and verdicts

# buckets in a schema (F79, M12): the acceptance rows, against a running standalone node, and the
# client half with a bucket, whose graph `cargo check -p shoal-client-check --no-default-features`
# holds. a client's query of a bucket's generated tables is refused at the front door; only a
# build with `open-generated-tables` (X10's spike) routes one
cargo test -p shoal --test buckets
cargo test -p shoal-client-check --test client_half

# the X3 spike: candidate A of the write path, a stripe's bytes as a row (a u64 key and 64 KiB to
# 4 MiB of SplitMix64 bytes made on the sending stream), through today's persistent unsorted table,
# with a small table beside it paced at 50 operations a second on connections of its own. Its own
# workspace crate, shoal-spike-bytes (a schema, a node program and `x3`, the driver with every
# shoaladm command flattened in), whose arms run shoal-loadgen's own Driver handed supplied kinds;
# not `shoaladm bench`, which cannot put three nodes on one host and reads rows only from a file.
# Four legs: `lab` (inventory.yml, the three hosts at factor 3), `loopback` (three nodes on europa
# over 127.0.0.11-13, which `x3 local up` renders with shoaladm's own renderer and runs in
# transient units: no inventory can deploy them), `titan` and `europa` (one node each). titan's
# and hyperion's archive root is an XFS LV of its own beside /xfs on the 970 EVO, which
# `x3-lab.sh setup` makes and `teardown` removes, so the device counters split WAL from archives.
# Every leg's cell settles every merge before it reads the counters. results/x3-lab.sh runs fio,
# then each leg at each size on a cluster of its own, four rounds, the order reversing by round;
# about eight hours. The tables are on docs/src/object-storage/bytes-through-groups.md
CARGO_TARGET_DIR=target/lab/x3/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-bytes
sh shoal-spike-bytes/results/x3-lab.sh setup                                        # the archive LVs, once
QUICK=1 ROUNDS=1 OUT=target/lab/x3/quick sh shoal-spike-bytes/results/x3-lab.sh   # proves every leg runs
sh shoal-spike-bytes/results/x3-lab.sh                                              # the four rounds
LEGS=loopback SIZES=1048576 START=2 ROUNDS=2 sh shoal-spike-bytes/results/x3-lab.sh  # one cell again
sh shoal-spike-bytes/results/x3-lab.sh teardown                                     # every cluster down, the LVs gone
target/lab/x3/znver1/release/x3 report shoal-spike-bytes/results/x3.json           # intervals and verdicts
# the supplement: pidstat and perf around the put arm, loopback at 1 MiB and europa at 1 and 4 MiB,
# on europa only and with the lab free; its summaries are committed beside the rounds' (O95)
sh shoal-spike-bytes/results/x3-supplement.sh

# the X8 spike: one small write in place, 4 KiB to 256 KiB at depth 1 and 32, three ways: `row` (the
# bytes as a row of their own), `staged` (S7's B: a Quorum read of the stripe row through its
# leader, a stage to a holder on every host, a conditional commit once two of three staged, an
# apply after) and `inline` (the same read, the commit carrying the bytes, a fold after). Its own
# workspace crate, shoal-spike-small: a schema (StripeRow, StripeMeta with `pending` and the
# StripeHead projection, Filler), `x8-node`, `x8-holder` (one glommio executor on the sibling of its
# node's control cpu: X6's ring journal and group commit, a chunk file a slot written ahead, lanes
# under the product's mutual kTLS on port 13300) and `x8`, the driver with every shoaladm command
# flattened in, `x8 holders up|check|down` and `x8 local up|down`. Every cell seals each shard's WAL
# with filler before it reads its counters, waits for every apply and fold, and reads every key's
# last write back. results/x8-lab.sh runs the lab leg (inventory.yml, keys in groups europa leads)
# and the loopback leg (three nodes on europa), four rounds, about eight hours; never edit it while
# it runs, since sh reads it as it goes. IN_PLACE_SYNC=batch is the supplement: one flush covering
# every apply and fold that completed, where S6 syncs each. The tables are on
# docs/src/object-storage/small-writes.md
CARGO_TARGET_DIR=target/lab/x8/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-small
target/lab/x8/znver1/release/x8 holders check -i shoal-spike-small/inventory-loopback.yml   # a stage, apply, fold, probe each
QUICK=1 ROUNDS=1 OUT=target/lab/x8/quick sh shoal-spike-small/results/x8-lab.sh   # proves every leg runs
sh shoal-spike-small/results/x8-lab.sh                                              # the four rounds
IN_PLACE_SYNC=batch LEGS=lab DEPTHS=32 OUT=shoal-spike-small/results/supplement sh shoal-spike-small/results/x8-lab.sh
sh shoal-spike-small/results/x8-lab.sh teardown                                     # every cluster and holder down
target/lab/x8/znver1/release/x8 report shoal-spike-small/results/x8.json           # intervals and verdicts

# the X16 spike: the walk beside the foreground, and W1's four engine rows before and after (F115's walk
# as it stands against F119's), on a side cluster `x16` of the lab's hosts at 4 GiB a node. Its own
# workspace crate, shoal-spike-scan: a schema of Cell (the reference cell's kibibyte rows), Big (three
# million of them, read from their archives after every restart) and Keyword (the TMDB csv's keyword
# rows, overlaid by a paced stream of inserts), its node `x16-node`, its admin program `x16` and its
# dataset writer `x16-data`. Two worktrees under target/lab/x16, `wt-before` (branch x16-before: F115
# with the crate cherry-picked) and `wt-after`, built one after the other by target/lab/x16/build.sh.
# results/x16-lab.sh runs a side round as one cluster driven attached (a cluster of the bench's own is
# reset and preloaded again after every arm that writes), restarted and settled before each capture,
# the sides ABBA over four rounds, the tmdb node, the maintenance timers and the governors held and put
# back; about two and a half hours. The tables are on docs/src/future-work/scans/walk-beside-the-foreground.md
sh target/lab/x16/build.sh $PWD
sh shoal-spike-scan/results/x16-lab.sh snapshot && sh shoal-spike-scan/results/x16-lab.sh check
sh shoal-spike-scan/results/x16-lab.sh data                     # the dataset folder, once
QUICK=1 sh shoal-spike-scan/results/x16-lab.sh start            # one side, short arms: every arm runs
sh shoal-spike-scan/results/x16-lab.sh start                    # then status, stop, verify
python3 -I shoal-spike-scan/results/x16-report.py target/lab/x16/captures   # medians, ranges, disjoint

# the X17 spike's reads half and X37 (2026-10-30): a page's archive reads in flight and in runs in disk
# order, one operation a record against three, and a merge's order, over Big loaded fresh in a hash map's
# order and in key order on a side cluster `x17` of the lab's hosts at 4 GiB a node. One spike build,
# branch x17-spike in target/lab/x17/wt-spike (never merged), built for znver1 into its target/deploy;
# its switches are env read once at a node's start, from a drop-in on its unit the script writes
# (SHOAL_SPIKE_MERGE_ORDER hash|key, _RECORD_OPS three|one, _READS <n>, _RUN_GAP <bytes>|none) and
# SHOAL_SPIKE_SHED_STAY=1 on the driver for O139's before. Every scan alone reads under a pace lifted to
# 4 GiB a second (the default pace binds: X17's record says so), the cell's arms at the product's; each
# arm sets its pace through the inventory's `scans:` and `reconfigure --force`. Round one churns Big
# twenty minutes from target/lab/x17/churn (its README says how it was written), and CHURN_ONLY=1
# ROUND_FROM=5 runs that churn again with runs scanned after it. Four rounds are about five hours; the
# records are docs/src/future-work/scans/page-rebuilt.md and tablet-records-together.md
sh shoal-spike-scan/results/x17-lab.sh snapshot && sh shoal-spike-scan/results/x17-lab.sh check
QUICK=1 sh shoal-spike-scan/results/x17-lab.sh start   # one round, a tenth of Big: every arm runs
sh shoal-spike-scan/results/x17-lab.sh start           # then status, stop, fetch, verify
CHURN_ONLY=1 ROUND_FROM=5 ROUNDS=2 sh shoal-spike-scan/results/x17-lab.sh start   # the churn's supplement
# X17's second half (spike build 8a8a2247): SHOAL_SPIKE_PAGE=plan plans a scan page's resident partitions
# and encodes each in a step of the loop's second inbox; PLAN_ONLY=1 runs capture against plan on Keyword
# (written into by X16's paced stream) and Big, and `encode` runs x17-encode (built --features encode) on one
# core of europa and of titan, rows encoded on the shard against walked partitions (Q35)
PLAN_ONLY=1 ROUND_FROM=9 ROUNDS=4 sh shoal-spike-scan/results/x17-lab.sh start
sh shoal-spike-scan/results/x17-lab.sh encode
python3 -I shoal-spike-scan/results/x17-report.py shoal-spike-scan/results/x17 > shoal-spike-scan/results/x17-report.md

# the X18 spike (2026-10-30): the cell beside a scan of Big at eight paces of F119 (ceilings of 32 to
# 256 MiB a second a device, trickles of 1 to 4 MiB, two with idle gating off), on the SSDs and with
# the archives' root on each host's disk (/hdd, Big at a twentieth), on X17's build at its best walk
# (WALK_READS 16, WALK_GAP 4096), the pace set through the inventory's `scans:` and `reconfigure
# --force`; and DEPTH_ONLY=1 ROUND_FROM=5, the depth supplement: two paces at two and sixteen runs in
# flight a page. Four rounds are about four and a half hours, the supplement about seventy minutes;
# the record is docs/src/future-work/scans/table-reads-paced.md
sh shoal-spike-scan/results/x18-lab.sh snapshot && sh shoal-spike-scan/results/x18-lab.sh check
QUICK=1 sh shoal-spike-scan/results/x18-lab.sh start   # one round, Big at a tenth: every pace runs
sh shoal-spike-scan/results/x18-lab.sh start           # then status, stop, fetch, verify
DEPTH_ONLY=1 ROUND_FROM=5 sh shoal-spike-scan/results/x18-lab.sh start
python3 -I shoal-spike-scan/results/x18-report.py shoal-spike-scan/results/x18 > shoal-spike-scan/results/x18-report.md

# the X19 spike (2026-11-07): a scan at its edges - E1 4096 empty tablets, E2 one sorted partition past a page and E4 a
# filter that keeps nothing (its pages ended by a bound on work), each in process on europa (the Optane, and the disk
# for E4's second half), and E3 a listing of buckets of inline objects of 1 KiB to 16 MiB on a side cluster `x19` of
# the lab's hosts. One spike build, branch x19-spike in target/lab/x19/wt-spike (never merged), its switches atomics a
# scan page reads as it begins (`shoal-core/src/server/spike.rs`: EMPTY=skip, DROP=all, WORK=<bytes>). `start inproc`
# and `start cluster` run in the same unit, one after the other; LEGS and TAG run some in-process legs again under a
# name of their own. About 70 minutes in process and 50 on the cluster; the record is
# docs/src/future-work/scans/the-edges.md, and the defects it found are scan_edges' rows above
sh shoal-spike-scan/results/x19-lab.sh snapshot && sh shoal-spike-scan/results/x19-lab.sh build && sh shoal-spike-scan/results/x19-lab.sh check
QUICK=1 sh shoal-spike-scan/results/x19-lab.sh start inproc   # one round, short legs: every leg runs
sh shoal-spike-scan/results/x19-lab.sh start inproc           # four rounds; then status, and `start cluster` once inactive
LEGS="wide wide256" TAG=-again sh shoal-spike-scan/results/x19-lab.sh start inproc   # some legs again
TAG=-after374 sh shoal-spike-scan/results/x19-lab.sh fetch && sh shoal-spike-scan/results/x19-lab.sh verify   # one tag's records
python3 -I shoal-spike-scan/results/x19-report.py slim target/lab/x19/report shoal-spike-scan/results/x19/before374   # a set kept beside
python3 -I shoal-spike-scan/results/x19-report.py shoal-spike-scan/results/x19 > shoal-spike-scan/results/x19-report.md

# M23's exit (2026-10-31): the product's walk at the exit's commit on a side cluster `m23` of the lab's hosts at 4 GiB a
# node, every scan setting its default: eight rounds of the cell beside a full scan of Big after a restart and of Keyword
# (MovieByKeyword's stand-in, written into by X16's paced stream), Big and Keyword scanned alone beside that stream; the
# churn at 10 and 40 MiB segments, Big loaded once and scanned truly alone, an hour of X17's churn, and scanned again,
# each scan beside a sample of the idle cluster's cpu; the drivers before (wt-before, bbdbd1ed) and after, the
# bench's copy of tmdb_cluster.yaml, ABBA; and a control, the cell alone after a round's Big capture.
# `SCANS="device_reads: 16"` moves one scan setting for a trial pass. The worktree is target/lab/m23/wt-m23, rebuilt
# at a commit by `build`; target/lab/m23/m23-chain.sh runs the first three in turn. About six hours and half an hour
# for the control; `fetch` keeps the cell's series the report cuts at its feed's wrap. The record is
# docs/src/future-work/scans/m23-exit.md
sh shoal-spike-scan/results/m23-lab.sh snapshot && sh shoal-spike-scan/results/m23-lab.sh build && sh shoal-spike-scan/results/m23-lab.sh check
QUICK=1 sh shoal-spike-scan/results/m23-lab.sh start          # one round, Big at a tenth: every arm runs
sh shoal-spike-scan/results/m23-lab.sh start                  # the eight rounds, then CHURN_ONLY=1, build-drivers, DRIVERS_ONLY=1
CONTROL_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start   # the cell alone where a round's Keyword capture scans, two rounds
sh shoal-spike-scan/results/m23-lab.sh fetch && sh shoal-spike-scan/results/m23-lab.sh verify
python3 -I shoal-spike-scan/results/m23-report.py shoal-spike-scan/results/m23 > shoal-spike-scan/results/m23-report.md
# the rounds again, once item 350 is fixed: a cell of CELL_ROWS (1,100,000) rows whose feed never wraps inside an arm, at
# NODE_MEMORY (6Gi) a node, since a cell that never wraps keeps every row it inserts (about 4 KB of a Zen1 node's memory
# each). `data` writes the cell into target/lab/m23/dataset beside X16's own Big and Keyword, linked and never copied, and
# a capture whose cell's feed wrapped stops the run by name. DATASET=target/lab/x16/dataset NODE_MEMORY=4Gi runs the
# first exit's rounds; the new cell's check round is shoal-spike-scan/results/m23-cell
sh shoal-spike-scan/results/m23-lab.sh build && sh shoal-spike-scan/results/m23-lab.sh data && sh shoal-spike-scan/results/m23-lab.sh check
# item 351 (2026-11-01): the cell's inserts fell about 75 s into every arm because the lab's 970 EVOs flush three times
# slower after about 75 s of synced writes, so every cell arm of the rounds again warms 100 s before it measures. Its run
# drives the cell truly alone for two arms of 200 s a rest apart, every host's whole NVMe, cpu and node threads sampled
# each second (m23-fall-sample.sh) beside every member's WAL figures, then fio alone replaying each host's flushes. The
# report reads it, and `falls <captures>` prints where any capture's inserts fell beside its event's marks
FALL_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-fall-report.py target/lab/m23-fall/captures --csv shoal-spike-scan/results/m23-fall/seconds.csv > shoal-spike-scan/results/m23-fall/report.md
python3 -I shoal-spike-scan/results/m23-fall-report.py falls target/lab/x16/captures
# item 353 (2026-11-01): the exit's rounds with every host's cpus, interrupts and node threads sampled each second
# (m23-cpu-sample.sh, pinned to cpu 7) beside each shard's scan steps and its cpu, and in NIC_ROUNDS the Zen1 hosts' NIC
# interrupt moved from cpu 5, a shard's, to NIC_CPU (7), put back exactly (the old effective cpu, then the old list),
# recorded and in the snapshot `verify` diffs. The report reads each shard's long steps beside its cpu's interrupts, and
# the predictions were written first (shoal-spike-scan/results/m23-i353/predictions.md)
CPU_SAMPLE=1 NIC_ROUNDS="3 6" ROUNDS=6 LAB=target/lab/m23-i353 OUT=shoal-spike-scan/results/m23-i353 \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-i353-report.py target/lab/m23-i353/captures \
    --csv shoal-spike-scan/results/m23-i353/shards.csv > shoal-spike-scan/results/m23-i353/report.md
# item 353's fix (2026-11-02): six rounds of captures timed by their parts named no part (results/m23-i353f), and two with
# the allocator's purge off halved them; NODE_ENV runs every node with variables of its own, a drop-in on its unit removed
# on every way out, each node's environment read back into the round's captures (env.txt). BUILD names the worktree,
# which is $LAB/wt-m23 unless set
NODE_ENV="MIMALLOC_PURGE_DELAY=-1" ROUNDS=2 LAB=target/lab/m23-i353f-purge OUT=shoal-spike-scan/results/m23-i353f-purge \
    BUILD=$PWD/target/lab/m23/wt-m23 sh shoal-spike-scan/results/m23-lab.sh start
# and its confirmation (Resolved #353): six rounds on the shipped fix, every node's unit at a purge delay of 100 ms and a
# capture allocating once, Big's long captures 21.8 -> 11.4 a 10,000 on the Zen1 hosts (results/m23-i353f-fixed)
ROUNDS=6 LAB=target/lab/m23-i353f-fixed OUT=shoal-spike-scan/results/m23-i353f-fixed BUILD=$PWD/target/lab/m23/wt-m23 \
    sh shoal-spike-scan/results/m23-lab.sh start
# item 357 (2026-11-02): the rounds' preload alone, each on a cluster of its own, LOAD_ROUNDS times (4), every capture keeping
# each member's write sheds by cause (`preload_sheds`) and the preload's retries by code, which m23-preload-report.py prints
LOAD_ONLY=1 LAB=target/lab/m23-i357 OUT=shoal-spike-scan/results/m23-i357 BUILD=$PWD/target/lab/m23/wt-m23 \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-preload-report.py shoal-spike-scan/results/m23-i357/m23 > shoal-spike-scan/results/m23-i357/report.md
# item 355 (2026-11-03): a round's preload and its Keyword capture alone, the cell beside a full scan of Keyword, KEYWORD_ROUNDS
# times (4), each on a cluster of its own, named as a round's are; m23-i355-report.py reads each beside the corpus of every
# Keyword capture before it: timeouts, tablets given up, sheds, page tails, the longest a tablet went unanswered, pages let go
KEYWORD_ONLY=1 LAB=target/lab/m23-i355 OUT=shoal-spike-scan/results/m23-i355 BUILD=$PWD/target/lab/m23/wt-m23 \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-i355-report.py --run 'target/lab/m23-i355/captures' \
    --corpus 'target/lab/m23*/captures' > shoal-spike-scan/results/m23-i355/report.md
# the rounds again (2026-11-03), which M23's insert and step clauses are read on: eight rounds on the build with every fix,
# and a control round after every two (CONTROL_EVERY), the cell alone CONTROL_SECS (270) where a round's Keyword capture
# scans, after the same Big capture; m23-report.py cuts each control at each table's scans and prints it beside W7's lines.
# QUICK=1 CONTROL_EVERY=1 runs one of each on short arms, every arm proved
CONTROL_EVERY=2 LAB=target/lab/m23-again OUT=shoal-spike-scan/results/m23-again BUILD=$PWD/target/lab/m23/wt-m23 \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-report.py shoal-spike-scan/results/m23-again/m23 > shoal-spike-scan/results/m23-again/report.md
# item 359 (2026-11-04): a round's preload and its Big capture alone, BIG_ROUNDS (6) times, every host's disk and node
# threads sampled each second pinned to cpu 7 and every member's own figures read each second (`stats --json --watch 1`),
# the rounds in ALT_ROUNDS bootstrapped with SCANS_ALT's scan settings; m23-i359-report.py reads each member's get p99
# beside its disk's time a read and queue and its shards' cores, by side (the predictions were written first)
BIG_ONLY=1 SCANS_ALT="device_reads: 2" ALT_ROUNDS="2 3 6" LAB=target/lab/m23-i359 OUT=shoal-spike-scan/results/m23-i359 \
    BUILD=$PWD/target/lab/m23/wt-m23 sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-i359-report.py target/lab/m23-i359/captures \
    --csv shoal-spike-scan/results/m23-i359/seconds.csv > shoal-spike-scan/results/m23-i359/report.md
# and its replay (REPLAY_ONLY=1), since two scan reads a device cut a scan's rate ninefold and could not tell the drive
# from the loop: no scan, the cell alone after the Big capture's first arms, and fio on titan and hyperion reading a file
# of its own on the node's 970 EVO as a scan of Big read it (REPLAY_IOPS 585 a second, REPLAY_BSSPLIT averaging 10.5 KiB,
# Poisson, 16 deep, REPLAY_SECS 223) from about where a scan is asked; REPLAY_OFF_ROUNDS ("2 3") keep the times and run
# no fio. Its file is written once in /xfs/shoal-m23-replay, removed on every way out; the report reads both runs
REPLAY_ONLY=1 LAB=target/lab/m23-i359r OUT=shoal-spike-scan/results/m23-i359r BUILD=$PWD/target/lab/m23/wt-m23 \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-i359-report.py target/lab/m23-i359/captures target/lab/m23-i359r/captures
# and its twin, since neither control so far was the scan arm's: the Big capture alone, its alternate rounds' scan paced to a
# seventy-fifth of the default share and its event cut at a whole scan's length (ALT_EVENT_TIMEOUT), so their fourth arm is
# the scan arm with almost nothing read beside the cell
BIG_ONLY=1 SCANS_ALT="device_time: 1ms" ALT_EVENT_TIMEOUT=225 ALT_ROUNDS="2 3 6" LAB=target/lab/m23-i359t \
    OUT=shoal-spike-scan/results/m23-i359t BUILD=$PWD/target/lab/m23/wt-m23 sh shoal-spike-scan/results/m23-lab.sh start
# the cell alone side against side (CELL_ONLY, 2026-11-05, items 352, O140, O157, O158 and O159): each side a worktree
# built as BUILD is and an environment its nodes run with (AB_A_ENV, AB_B_ENV), side-rounds in AB_ORDER (A B B A A B B A),
# each a cluster bootstrapped fresh, the cell's first 100,000 rows preloaded and CELL_ARMS run alone warmed 100 s, every
# member's figures read each second and each node's resident set read at ready, loaded and at rest; cell-ab-report.py
# prints each figure's sides, their ranges and whether they are disjoint. A node built with `shoal-spike-scan`'s
# `loop-profile` (`shoal-core`'s, never a default) counts what held each shard's loop by message kind and what waited
# for it, which loop-profile-report.py reads from the same captures
CELL_ONLY=1 AB_A=<wt> AB_B=<wt> LAB=target/lab/<x> OUT=shoal-spike-scan/results/<x> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/cell-ab-report.py shoal-spike-scan/results/<x>/cell
python3 -I shoal-spike-scan/results/loop-profile-report.py target/lab/<x>/captures
# the scans plan's After M23 optional box on the lab (2026-11-08): KEYWORD_ONLY's and BIG_ONLY's rounds side against side
# (AB_SIDES=1, a round a side of AB_ORDER, its side in m23-r<n>-side.txt), O150's rounds of the cell overwriting rows
# archived before a restart (`rewrite-data` once, then REWRITE_ONLY=1), and ab-report.py reading each kind side by side;
# `pace` reads O155's settings, a LAB each, every scan event cut at EVENT_TIMEOUT (1,200 s unless set) so a slow scan never
# outlasts the cell's feed. O151's flush probe runs on titan in a unit of its own, its node and governor put back on every
# way out
KEYWORD_ONLY=1 AB_SIDES=1 AB_A=<wt> AB_B=<wt> LAB=target/lab/<x> OUT=shoal-spike-scan/results/<x> sh shoal-spike-scan/results/m23-lab.sh start
sh shoal-spike-scan/results/m23-lab.sh rewrite-data && REWRITE_ONLY=1 AB_A=<wt> AB_B=<wt> LAB=target/lab/<x> OUT=<out> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/ab-report.py rewrite|keyword|big <out>/m23
python3 -I shoal-spike-scan/results/ab-report.py pace <out-n2>/m23 <out-n4>/m23 <out-n8>/m23 <out-n16>/m23
sh shoal-spike/results/o151-lab.sh start && sh shoal-spike/results/o151-lab.sh status   # then fetch, report
# O147's probe (2026-11-10): o151-flushprobe.py's buffered way alone (`--ways buffered`), five writers syncing each from a cpu
# of its own or all from two (`--cpus 0+1,0+1,...`), so through five of a 970 EVO's hardware queues or two, on titan, its node
# and governor put back on every way out; its records under shoal-spike-scan/results/o147/probe/
sh shoal-spike/results/o147-lab.sh start && sh shoal-spike/results/o147-lab.sh status   # then fetch, report
# and F138's: the cell alone with each side's WALs in a mode of its own (AB_A_WAL, AB_B_WAL, rendered as its inventory's
# `replication.wal_mode`), every host's whole NVMe sampled each second for its flushes, which cell-ab-report.py reads
CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_A=<wt> AB_B=<wt> AB_A_WAL=buffered AB_B_WAL=shared LAB=target/lab/<x> OUT=<out> \
    sh shoal-spike-scan/results/m23-lab.sh start
# and round 14's mixed bench, which F60 lost on (MIXED_ONLY, O151): a side-round a TMDB side cluster `o151mix` bootstrapped
# fresh in its side's WAL mode, the whole csv loaded and timed and 120 s of the loader's `drive`, each side's tmdb programs
# built in its worktree, a pool device a host made for the run and removed after it; mixed-ab-report.py reads the sides
MIXED_ONLY=1 AB_A=<wt> AB_B=<wt> AB_A_WAL=buffered AB_B_WAL=shared LAB=target/lab/<x> OUT=<out> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/mixed-ab-report.py <out>/mixed
# and O149's (2026-11-09): every one of those modes with each side's WAL segment named (AB_A_SEGMENT, AB_B_SEGMENT, rendered as
# its inventory's `replication.segment_bytes`), the cell's side-rounds with a third capture of rw50 that restarts hyperion by
# `reconfigure --force` inside its measured window, timed to the node itself caught up (CELL_RESTART=1, restart.txt), and a Big
# round's restart before its capture timed (restart.txt beside its samples); cell-ab-report.py and ab-report.py big read both
CELL_ONLY=1 CELL_ARMS=rw50,insert100 CELL_RESTART=1 AB_A_SEGMENT=10MiB AB_B_SEGMENT=40MiB LAB=target/lab/<x> OUT=<out> \
    sh shoal-spike-scan/results/m23-lab.sh start
# and O147's (2026-11-09): a third side, C, beside A and B (AB_C, its worktree AB_A's unless named, and AB_C_ENV, AB_C_WAL,
# AB_C_SEGMENT), AB_ORDER of three letters, and each side's `resources.io_worker_cpus` (AB_A_IOWQ, AB_B_IOWQ, AB_C_IOWQ)
# rendered into every group of both inventories. Every capture and every mixed bench reads each node's threads at its start
# and end (`node_threads`: name, cpus, schedstat and switches), which o147-threads-report.py reads by side, and the three A/B
# reports compare any two sides with `--pair X,Y`
CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_ORDER="A B C C B A A B C C B A" AB_A_IOWQ=own AB_B_IOWQ=control AB_C_IOWQ=spare \
    LAB=target/lab/<x> OUT=<out> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o147-threads-report.py <out>
python3 -I shoal-spike-scan/results/cell-ab-report.py <out>/cell --pair A,C
# X44 (2026-11-27): a side's hosts moved, its build not. BIGCELL_ONLY=1 runs each side-round of AB_ORDER as a Big round then
# a cell round. AB_<side>_POLL=<n> gives every archive drive n polled NVMe queues, which a drive takes up only when its
# driver probes it (a live reset keeps the queue count it was probed at), so the Zen1 hosts boot again with
# `nvme.poll_queues` in a GRUB drop-in, every boot pinned to the kernel they ran at the run's start, and europa's Optane, never
# its root's drive, is unbound and bound again with /optane and /optane2 unmounted around it. Every host is booted (or bound)
# once into the run's state first, a host moves only where its side changes, a boot that polls nothing or leaves a drive fewer
# interrupt-driven queues stops the run (POLL_FEWER_OK=1 lets the second pass), and the trap boots everything back and removes
# the drop-in. AB_<side>_WALDEV=null puts the Zen1 hosts' latency root (WAL, control log, maps) on a memory-backed null_blk
# (NULL_GB, 6) with XFS under discard, made fresh a cluster, their archives left on /xfs. m23-dev-snap.sh reads every drive's
# counters, interrupts, queues by type and io_poll at a round's start, capture and end, which x44-report.py reads by side.
# RUN_KERNEL pins every boot to a kernel (7.0.0-44 for X44: a polled read through device-mapper oopsed 7.0.0-34, item 465),
# every round's end checks each host's kernel log and keeps any oops under $OUT/kernel, and CELL_RATES offers every side's
# cell one load (F170's `--rate`), each capture its own workloads' rates, since a closed loop's cell on side C ran twice
# side A's load and through its feed
BIGCELL_ONLY=1 AB_ORDER="A C B B C A A C B B C A" AB_B_POLL=4 AB_C_WALDEV=null RUN_KERNEL=7.0.0-44-generic \
    CELL_ARMS=rw50,insert100 CELL_RATES=rw50=5800,insert100=2500 LAB=target/lab/x44-rounds OUT=../shoal-benchmarks/shoal-spike-scan/results/x44 \
    BUILD=$PWD/target/lab/x44/wt sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/x44-report.py ../shoal-benchmarks/shoal-spike-scan/results/x44 > shoal-spike-scan/results/x44/devices-report.md
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/x44/m23 --pair A,B   # and A,C
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/x44/cell --pair A,C   # and A,B
cargo test -p shoal-core --lib --features loop-profile loop_profile
# and a shard's tick and a sealed segment's sweep timed by their parts in that build (O160): the tick a kind of its own
# (`message:Tick`) and each of its steps a `tick:*` part, a sweep's parts named by whoever asked, `sealed:*` for a sealed
# segment's message and `sweep:*` for every other
cargo test -p shoal --features loop-profile --test cluster_fixture -- --test-threads 6 a_ticks_and_a_sealed
# O156 (2026-11-05): a sorted table's reads keyed by a padded string and by an integer, twelve arms
# `macro/sort_key/{padded,u64}/{get,range,walk}/{resident,evicted}`, run on a Zen1 host as "Before and after on the lab"
# has it by o156-host.sh copied there beside the znver1 shoal-workload and its scratch conf, read by o156-report.py
cargo test -p shoal-bench --lib sort_key
python3 -I shoal-spike/results/o156-report.py shoal-spike/results/o156/runs

# the X20 spike: ScyllaDB's scan path read at scylla-2026.3.4 (daef9dad), every W3 claim confirmed or
# corrected by file and line, the predictions in shoal-spike/results/x20-predictions.md written first.
# Read only: nothing is built from the clone. The record is docs/src/future-work/scans/scylladb-scan-sources.md
git clone --depth 1 --branch scylla-2026.3.4 --filter=blob:none --sparse https://github.com/scylladb/scylladb target/lab/x20/scylladb
# and its run: three nodes of that release in containers on europa (docker), titan and hyperion (podman,
# installed by setup-tools and purged by teardown; hyperion is given the image titan pulled), X16's cell
# beside a tablet-era full scan, both from results/x20/x20_client.py in a docker image of its own on
# europa, the scan in four processes apart from the foreground's. The tmdb node, the timers and the
# governors are held from `up` to `down`, every host change goes in x20-host-changes.txt, and `verify`
# diffs each host against its snapshot (titan's etcd, which restarts every 100 s on its own, aside).
# About 45 minutes from setup-image to verify; a round already in target/lab/x20/runs needs OVERWRITE=1
sh shoal-spike/results/x20-lab.sh snapshot && sh shoal-spike/results/x20-lab.sh setup-tools
sh shoal-spike/results/x20-lab.sh setup-image && sh shoal-spike/results/x20-lab.sh up && sh shoal-spike/results/x20-lab.sh load
sh shoal-spike/results/x20-lab.sh run                          # four rounds, the scan carrying its keys
SELECT=rows ROUNDS=2 sh shoal-spike/results/x20-lab.sh run     # two more, every row to the client
sh shoal-spike/results/x20-lab.sh down && sh shoal-spike/results/x20-lab.sh teardown && sh shoal-spike/results/x20-lab.sh verify
python3 -I shoal-spike/results/x20-report.py shoal-spike/results/x20-runs   # the page's tables
# and every step again with each node's commit log synced before a write is answered, as Shoal's are (O140): SYNC=batch,
# a LAB of its own, its rounds named `-batch`, each node's setting read back from its API at `up` and every host's whole
# NVMe flushes counted around each round
SYNC=batch LAB=$PWD/target/lab/x20-batch sh shoal-spike/results/x20-lab.sh up
# O161's first look (2026-11-06): a lab host's drive's FUA write beside a flush, 4 KiB direct writes into written extents
# made durable `O_DSYNC` and by `fdatasync`, the whole NVMe's flushes counted around each; copied to the host and run there,
# its tmdb node stopped for the run and started again on every way out
sh o161-fua.sh /xfs 20

# the X9 spike's code is gone (F85): `server/x9.rs` and the `x9` feature were thrown away when M14
# built object work for real, and results/x9-lab.sh, which no longer builds, is X9's record. Its
# question is asked again of the store as built by shoal-bench's `object-load` feature: the
# workload's server is given a device, a 4+2 pool of 64 KiB units and 1 MiB chunks and an object
# executor on SHOAL_OBJECT_LOAD_CPU, and whole chunks are staged and applied there at
# SHOAL_OBJECT_LOAD_RATE_MIB, their bytes made on SHOAL_OBJECT_LOAD_DRIVER_CPU, the measured window
# reported apart. results/object-load-lab.sh runs from europa: setup loads a memory-backed null_blk
# on titan with XFS on it, and the rounds run the cell alone, beside an idle executor and beside
# the load, on that device (judged at 1.25x) and on the 970 EVO the tables are on (labelled), under
# the performance governor with locked memory unlimited. Never point it at the tmdb cluster's
# roots or devices. The tables are on docs/src/features/devices-and-pools.md
cargo test -p shoal-bench --features object-load --test object_load_report
CARGO_TARGET_DIR=target/lab/f85/znver1 RUSTFLAGS="-C target-cpu=znver1" \
    cargo build --release -p shoal-bench --bin shoal-workload --features object-load
sh shoal-spike/results/object-load-lab.sh setup             # null_blk with XFS, the dirs
QUICK=1 sh shoal-spike/results/object-load-lab.sh           # one round of every side, and where threads ran
sh shoal-spike/results/object-load-lab.sh                   # eight rounds, then object-load-report.md
sh shoal-spike/results/object-load-lab.sh teardown && sh shoal-spike/results/object-load-lab.sh verify

# the X11 spike: frames of plain bytes between a glommio server and a tokio client, plaintext and
# under the product's own kTLS, into direct I/O buffers and a file and back - MiB/s a connection and
# cpu a GiB by frame, the window, a small request's tail on the stream's connection and beside it,
# and a connection handed between executors against its bytes hopping. A subcommand of shoal-spike
# (`stream`), whose server listens on a port an executor (13100 up, 13116 up for TLS). `stream all`
# runs both ends over loopback, `stream serve` and `stream drive --addr` across hosts.
# results/x11-lab.sh runs four rounds: `tloop` (titan and hyperion over loopback), `eloop`
# (europa's), `net-et` (europa driving titan) and `net-th` (titan driving hyperion), about two and
# a half hours a loopback host and an hour a network pair, under the performance governor. Never
# edit the script while it runs: sh reads it as it goes. The tables are on
# docs/src/object-storage/streamed-bodies.md
CARGO_TARGET_DIR=target/lab/x11/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
target/lab/x11/znver1/release/shoal-spike stream quick --dir /optane/x11            # proves every section runs
QUICK=1 ROUNDS=1 OUT=target/lab/x11/quick sh shoal-spike/results/x11-lab.sh       # every placement, quickly
sh shoal-spike/results/x11-lab.sh                                                   # the four rounds
target/lab/x11/znver1/release/shoal-spike stream report shoal-spike/results/x11-*.json   # intervals and verdicts
# part of a run again, in a directory and a remote of its own so no old record is appended to: how
# item 213 repeated section 3's reads once the server wrote small frames first as it was asked
ONLY="--sections tail --streams read" OUT=target/lab/x11/rerun REMOTE=/var/tmp/x11-rerun \
    PHASES="tloop net-th" sh shoal-spike/results/x11-lab.sh

# the X12 spike: a rebuild and a deep scrub on real stripes (4 MiB chunks of 64 KiB units, each
# unit's CRC-64/NVME in the chunk's header, parity by rusty_erasure), each at four paces - none, a
# fixed budget, the arm's idle time with and without a ceiling, no bound - beside X7's foreground
# (on a disk its journal on the host's SSD, as Q23 has it). X6's harness (`shoal-spike device`),
# whose X12 measurements run only when named: codec (a core's cpu, and the planted faults found),
# granularity (Q17: one missed unit rebuilt as its chunk and alone), deep (and the summary check of
# parity), rebuild (as a destination, judged, and the whole pipeline on one device, reported), and
# rebuild-net, a destination fetching survivors over 1 GbE from hosts running `device serve`. The
# background runs in a task queue of its own at a latency goal (--goal-us, 100 by default, X9's).
# rusty_erasure is a dependency of shoal-spike since X12, an edge in the lockfile and no crate. A
# disk is measured only with its write cache off, which results/x12-lab.sh sets and puts back.
# The run is the three hosts at once, about 1 h 45 a host, then `net` from europa; never build on
# europa while its unit runs. The tables are on docs/src/object-storage/recovery-scrub-rates.md
cargo test -p shoal-spike device::
CARGO_TARGET_DIR=target/lab/x12/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
target/release/shoal-spike device quick --only codec,granularity,deep,rebuild --dir /optane/x12q   # proves every side runs
sh shoal-spike/results/x12-lab.sh setup europa titan hyperion       # the directories, checked
sh shoal-spike/results/x12-lab.sh start titan                        # and hyperion, europa: quick pass, four rounds
sh shoal-spike/results/x12-lab.sh net                                # after them: europa rebuilds from titan and hyperion
sh shoal-spike/results/x12-lab.sh fetch titan                        # each host, then `report`, `finish`, `verify`
target/lab/x12/znver1/release/shoal-spike device report shoal-spike/results/x12/*.json   # intervals and verdicts

# the X13 spike: the bench driver alone - seeded bytes made and checksummed (CRC-64/NVME, crc-fast)
# by five generators on one core and on several, a put and a get of 1 MiB frames through X11's
# server where it discards them or answers from memory, from one client core and from several, a
# folder of real files read cold and hot, and the dataset's two shapes as types. A subcommand of
# shoal-spike (`driver`), whose server is X11's on ports 13200 up (13216 up for TLS). The only
# subcommand that adds crates to the workspace's lockfile: crc-fast and spin 0.10, ahead of M13.
# results/x13-lab.sh runs four rounds: `zen1` (titan and hyperion at once), `europa` (its native
# build, which the bench's admin program is there, and the znver1 build every node runs) and
# `net` (europa driving titan), about two and a quarter hours: forty minutes for the Zen1 hosts,
# seventy for europa and twenty for the network. Build the two binaries one after the
# other. The tables are on docs/src/object-storage/benchmark-shape.md
CARGO_TARGET_DIR=target/lab/x13/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
CARGO_TARGET_DIR=target/lab/x13/native RUSTFLAGS="-C target-cpu=native" cargo build --release -p shoal-spike
target/lab/x13/native/release/shoal-spike driver quick --dir /optane/x13           # proves every section runs
QUICK=1 ROUNDS=1 OUT=target/lab/x13/quick sh shoal-spike/results/x13-lab.sh       # every host, quickly
sh shoal-spike/results/x13-lab.sh                                                   # the four rounds
target/lab/x13/znver1/release/shoal-spike driver report shoal-spike/results/x13-*.json   # intervals and verdicts

# the X14 spike: Ceph and S3 read at the source, and a Ceph v20.2.0 on the lab to watch what the
# reading claims. No Rust: the sources are pinned and read, and the lab half is shell and python
# around cephadm. Fetch the pins into target/lab/x14/ (gitignored), sparse, and check the commit:
#   Ceph v20.2.0 = 69f84cc2651aa259a15bc192ddaabd3baba07489, AWS's S3 model = a0767ac42e27.
# The lab half stands a cluster up and takes it down again, recording every host change in
# shoal-spike/results/x14-host-changes.txt; `verify` diffs each host against its snapshot. europa
# runs the mon, mgr and RGW in docker; titan and hyperion three OSDs each on 20 GiB LVs in
# ubuntu-vg, in podman. Never `--all-available-devices`, never `--zap-osds` (the LVs share a PV
# with the root filesystem), and leave titan's kubelet, etcd and containerd alone. Two things it
# met: Ubuntu 26.04's uutils install(1) refuses cephadm's numeric owner 167 until a user has that
# uid, and hyperion has no route to the internet, so it gets titan's saved image under the tag.
# Predictions go in x14-predictions.md before a run; the record is
# docs/src/object-storage/ceph-and-s3-sources.md
git clone --depth 1 --branch v20.2.0 --filter=blob:none --sparse https://github.com/ceph/ceph target/lab/x14/ceph
sh shoal-spike/results/x14-lab.sh snapshot          # every host's state, before anything
sh shoal-spike/results/x14-lab.sh setup-tools       # cephadm, podman, the uid 167 user, host checks
sh shoal-spike/results/x14-lab.sh setup-image       # the pinned image on every host
sh shoal-spike/results/x14-lab.sh setup-bootstrap   # mon and mgr on europa
sh shoal-spike/results/x14-lab.sh setup-hosts       # titan and hyperion, LVs, an OSD spec a host, RGW
sh shoal-spike/results/x14-lab.sh setup-pools       # one PG a pool: 4+2 and 2+1 plain, legacy, optimized; rep3
sh shoal-spike/results/x14-lab.sh e1                # and e2 .. e5, one at a time
sh shoal-spike/results/x14-crush.sh                 # E6, offline: Ceph's CRUSH on X2's shapes
sh shoal-spike/results/x14-lab.sh teardown && sh shoal-spike/results/x14-lab.sh verify

# the X15 spike: a short stripe chunk's file, once F96 sizes it to its units, made fresh and synced
# by itself or taken from a pool of its length written ahead, beside the store as built. X6's
# harness, `shoal-spike device short`, run only when named: a put's chunk placed three ways at 64 KiB
# to 4 MiB, one and eight in flight, each pool refilled behind it and the device counted until the
# pool is full again. results/x15-lab.sh runs four rounds on every host's SSD and disk (write cache
# off), the tmdb node stopped and the governor at performance, both put back on exit. The tables
# are on docs/src/object-storage/short-chunk-files.md
CARGO_TARGET_DIR=target/lab/x15/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike
sudo target/lab/x15/znver1/release/shoal-spike device quick --only short --dir /optane/x15/quick   # proves it runs
sh shoal-spike/results/x15-lab.sh setup europa titan hyperion       # the directories, checked
sh shoal-spike/results/x15-lab.sh start titan                        # and hyperion, europa: quick pass, four rounds
sh shoal-spike/results/x15-lab.sh fetch titan                        # each host, then `report`, `finish`, `verify`
target/lab/x15/znver1/release/shoal-spike device report shoal-spike/results/x15/*.json   # intervals and verdicts

# a cluster on real hosts from a project (F63): run in the project that defines the schema,
# shoaladm finds the #[shoal::db] struct, probes every host's cpu over ssh, builds the node once
# per cpu class and the schema's admin program, installs them under ~/.local/shoal/bin, and
# bootstraps the cluster - or upgrades one that exists. no cargo line to remember; the first
# run compiles the engine once per program and class (3m19s on europa for the tmdb example
# against the lab's two classes), later runs are incremental. shoalctl does the same for the UI
cargo build --release -p shoaladm -p shoalctl
cd examples/tmdb_dataset && ../../target/release/shoaladm new -o inventory.yml   # leave Server program blank
../../target/release/shoaladm deploy
../../target/release/shoaladm status
../../target/release/shoalctl
# the inventory every command reads when given none lives in ~/.config/shoal/config.yaml
../../target/release/shoaladm config default-inventory inventory.yml
# the bench schema lives in a module of a workspace crate, so its pair is written by hand and
# its inventory names a `server:` built for the oldest cpu among the hosts - never native, which
# the shell exports and which dies of SIGILL on the Zen1 hosts. its own target dir, so the
# native build is left alone
CARGO_TARGET_DIR=target/deploy RUSTFLAGS="-C target-cpu=znver1" \
    cargo build --release -p shoal-bench --bin shoal-node --bin shoal-benchctl
# an inventory is written in a form (F53) that judges it as you type; --from edits one. a node's
# storage directories can be set per deployment, per named group of nodes, or per node
target/deploy/release/shoal-benchctl new -o target/wizard/my.yml --from shoaladm/inventories/lab.yml
target/deploy/release/shoal-benchctl bootstrap -i shoaladm/inventories/lab.yml
target/deploy/release/shoal-benchctl status -i shoaladm/inventories/lab.yml
# a rebuilt node program onto a running cluster, one node at a time and the leader last (F55);
# --activate ends the rolling window, --rollback swaps every node back onto its .prev before it
target/deploy/release/shoal-benchctl upgrade -i shoaladm/inventories/lab.yml
target/deploy/release/shoal-benchctl destroy -i shoaladm/inventories/lab.yml --yes
# the rendered shoal.yml parsed and validated as a Conf, claimed, started and initialized
cargo test -p shoal-bench --test deploy_render
# and against the hosts: bootstrap, rows through every node, add --rebalance, destroy. a
# rebalance step takes at least the inventory's retire_after (15s on the lab, five minutes by
# default). the lab's nodes run as the system user `shoal`: a node running as you on europa
# spends your io_uring locked-memory budget and every glommio test here dies at its probe
SHOAL_DEPLOY_INVENTORY=$PWD/shoaladm/inventories/lab-add.yml \
    cargo test --release -p shoal-bench --test deploy_smoke -- --nocapture

# Run with hotpath profiling enabled (attribution only, never a baseline number)
cargo build --release --bin shoal-workload --features hotpath

# Run the TMDB example. Needs no config, no dataset and no flags - it starts its own
# server against a temp dir under target/ and reads the rows back four ways.
cargo run --example tmdb

# The real dataset as a deployed database (F54): examples/tmdb_dataset is a crate with the
# node program and a loader that is also this schema's admin program and UI. It needs
# TMDB_movie_dataset_v11.csv (538MB, from kaggle, not in this repo) and a deployed cluster
# (`shoaladm deploy` in that directory, above); --addr loads a node started by hand instead.
# The rows/sec it prints is not a measurement.
cargo build --release -p tmdb-dataset
target/release/tmdb-dataset-loader load -i examples/tmdb_dataset/inventory.yml --dataset ~/datasets/TMDB_movie_dataset_v11.csv --limit 10000
# conditional writes raced through every member, judged against the committed order (F68)
target/release/tmdb-dataset-loader contend -i examples/tmdb_dataset/inventory.yml --keys 16 --workers 24

# benchmark any schema against a dataset folder (F66): one <Table>.csv/.json/.jsonl a table, the
# table opted in with #[shoal_table(db = "...", dataset)] and serde::Deserialize. Run in the
# schema's project, it copies the inventory into a cluster of its own (<name>-bench, every root,
# port and directory moved), runs every workload at every bundle size, and tears it down again. Proving
# a change on the lab: isolate it the way a side cluster is, and never point it at tmdb without
# --attach (read-only unless --yes-write)
cd examples/tmdb_dataset && SHOAL_BIN_DIR=$PWD/../../target/lab/<f>/bin SHOAL_DEPLOY_HOME=$PWD/../../target/lab/<f>/state \
    ../../target/debug/shoaladm bench run -i <side inventory> --dataset <folder> --workloads read100,rw50 \
    --bundles 1,16 --runs 2 --duration 10 --allow-neighbours        # --dry-run prints the plan first
# leave --workloads out on a terminal and a wizard chooses the whole run, explaining each choice;
# ctrl-s saves it as a spec that `--spec` runs again (F67). With no terminal the four defaults run
../../target/debug/shoaladm bench list | show <label> | compare <baseline> <candidate>
# a run's clients route by topology unless `--routing endpoints` (F74); a spec that names none,
# every one from before F74, reads back as endpoints. every run of a capture keeps each host's
# device counters (/proc/diskstats before and after, by
# the device each root and, since F86, each pool device is on) and each member's memory (F71); `--paced <table> --paced-rate <N>`
# drives one table at an offered rate beside the main load, with windows of its own (F72). The
# script runs under `sh -c`: a login shell of zsh, europa's, ties `path` to PATH
cd examples/bench_dataset && ../../target/debug/shoaladm bench run -i <inventory> --dataset dataset \
    --workloads read100,insert100 --paced Review --paced-rate 50 --stop-unit shoal-tmdb
# and a workload's main arms offered at a rate on the same schedule rather than as a closed loop (F170): `--rate
# rw50=5800,insert100=2500`, each such arm a second of each worker's share in flight, its latency from each slot, a bundle
# of one; a spec naming none digests as before, and `compare` tells the two apart by the spec's digest
cargo test -p shoal-loadgen --lib a_spec_naming_no_rate_keeps_its_digest
cargo test -p shoaladm --lib a_rate_flag_offers_the_workloads_it_names
cargo test -p bench-dataset --test offered_rate
# the driver, the dataset, the capture and compare, engine-free like shoaladm
cargo test -p shoal-loadgen
# a preload and a read back send a shed query again for a minute from its first send (`SHED_PATIENCE`), retries kept by
# code, and every node counts the writes it sheds by cause (`NodeStats::write_sheds`) and warns of the first of a cause
# in ten seconds (Resolved #357): the preload row is its own binary, since `faults::shed_writes` is process wide, and
# the overload row reads its leader's gate sheds through `STATS`
cargo test -p bench-dataset --test preload_sheds
cargo test -p shoal-core --lib -- server::sheds a_nodes_write_sheds_are_its_shards
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_overloaded_group_sheds
# a table scanned whole through every member's admin walk (F115): `--scan-tables` arms of whole scans back to back,
# `scan/{Table}[/c{n}]/none`, and the `scan` event beside a table arm (`rw50/b1/scan`), followers first, each tablet's
# pages never below the boundary its earlier pages were read at, two pages a shard by default (`--scan-streams`)
cargo test -p shoal-loadgen --lib -- an_arm_beside_a_scan_keeps_its_id scan_pages_add_and_summarize_by_member
cargo test -p shoaladm --lib a_scan_event_is_cut_at_its_marks
cargo test -p bench-dataset --test scans
# a shed stream puts its tablet back on the scan's queue, cursor and floor with it, and takes the next (O139); shed twice in a
# row with nothing answered between, it waits 2 ms first, each shed after that doubling it up to 64 ms (O148). The bench's
# scan tests hold scan reads (`faults::hold_walk_reads`)
# and so take one serial lock a binary
cargo test -p shoal-loadgen --lib scans::
# a walk page admitted by its class (F116): a scan's pages (`class: scan` on the admin walk, `WalkAsk::as_scan`, the
# fixture's `WALK ... class=scan`) count by `scans.pages_in_flight` apart from the drivers' PAGES_IN_FLIGHT, a page naming
# none is a driver's, `scans.enabled: false` refuses a scan's page by name; `faults::hold_walk_reads` holds a class's reads
cargo test -p shoal --test scan_admission
cargo test -p shoal-core --lib -- shard::walk::tests
# a scan class on every table shard (F117): a scan's page reads in the ScanPriority queue (100 shares, 100 us) in 64 KiB
# steps (`server/steps.rs`), and is captured from the loop's second inbox (`shard/idle.rs`), run only while no message
# waits or once a forced step is due; every in-process walk test runs again as a scan's, and `HOLD_IDLE on|off|status`
# holds a child's second inbox so a page reports its capture's boundary
cargo test -p shoal-core --lib -- steps::tests idle::tests
cargo test -p shoal --test tablet_walk
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scan_page_reports_the_boundary_of_its_capture
# a budget for transient read buffers (F118): every buffer a scan's page holds drawn from `resources.scan_memory` (8 MiB a
# shard unless set since F125, none with scans off) before it is allocated - the bound off the loop, the capture's excess, each
# archived record (`PageDraws`) - shed `Shedding` after 250 ms or refused `ResponseTooLarge`; the object store's budget
# is the same kind (`server/budget.rs`), and the admission binary's tests take one turn each
cargo test -p shoal-core --lib -- budget conf::tests draws_tests
# a partition no scan budget holds beside its read is refused `ResponseTooLarge` by its key at once, a draw judged by what
# the page would hold, and a wave reads no further ahead than the budget holds (Resolved #370); a page over partitions with
# no live row ends at its bound past them, every key it covers moving it (Resolved #371); and a wave draws its partitions'
# copies with its reads, so a page waits for a partition's whole need before it reads and holds no read while it waits
# (Resolved #374). Its own binary, its rows one at a time, since `faults::hold_page_reads` is process wide
cargo test -p shoal --test scan_edges
# a scan's archived reads paced by their device's idle time (F119): one `TablePace` a device the node's tables' archives
# are on (`server/scans.rs`), every scan byte drawn from its ceiling (`scans.ceiling`, 100 MiB/s) and from its trickle
# (`scans.trickle`, 2 MiB/s) too while any shard has a get's or a write's partition read in flight on the device, counted
# on its shard's slot; `faults::hold_partition_reads` holds a table's reads in flight so a test keeps a device busy
cargo test -p shoal-core --lib -- scans::tests a_ceiling_ a_scans_pace
cargo test -p shoal --test scan_admission a_scan_reads_only_in_idle_time_or_its_trickle
# one operation a record read (F120): every holder of an archive shares its open file (`OpenArchive`, an `Rc<DmaFile>`
# beside its format) and lets it go with `release`, `close_rc` closing it for the last; a handle held past its archive's
# removal still verifies (item 341), and a removed archive is never kept open again by a read that opened it (item 342)
cargo test -p shoal-core --lib -- a_walked_record_borrows_its_archive a_held_handle_reads_a_removed_archive_verified \
    a_removed_archive_is_never_cached_again removing_an_archive_does_not_hold
# and every read of a partition by its key follows it to where an archive pass moved it under the read, or finds it pruned
# (item 343): `ArchiveMap::read_current`, which the loader, a direct read and a walk's page take; `faults::hold_resolved_reads`
# holds a table's reads between finding a partition's records and reading them
cargo test -p shoal-core --lib -- a_read_follows_a_partition_a_pass_moved_under_it a_read_of_a_partition_pruned_under_it \
    an_archive_missing_under_a_standing_entry_is_refused a_moved_record_is_read_where_it_moved
# merges written in key order (F121): `write_partition` sorts a job's whole records and fragments by key together, so a
# tablet's records of a merge are one stretch of its block; the row reads a single shard's map back after a start's merge
cargo test -p shoal --test paged_archive_map a_merge_writes_its_partitions_in_key_order
# a merge reads an unsorted partition's archived copy only when the first intent it folds for it needs it (O150): every fold
# that begins with an insert or a delete ends the same over the copy as over none, an insert over a corrupt record merges
# without meeting it, and item 166's row reaches a merge's read with an update over a copy `CORRUPT <table> <key> kept` leaves
# resident
cargo test -p shoal-core --lib an_unsorted_fold_from_an_insert_or_delete_needs_no_archive_copy
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_plain_insert_over_a_corrupt_record a_segment_merge_onto_a_corrupt_record
# M22 (F122): the scan oracle in shoal-model, P20 to P22 for each group alone and nothing across groups; the fixture's
# `SCAN <table> tablets=<a>,<b>,... [limit=<n>] [pause=<ms>]` verb, one page at a time at each group's floor, a value
# read after its marker; a scan beside writes held to the oracle; and the scans plan's tables in the book's check
cargo test -p shoal-model --lib scan::
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scan_beside_writes_is_held_to_the_oracle
cargo test -p shoal-bench --test acceptance_tables
# a row marked `**Lab exit**` is held to the page that records its run, not to a function (Resolved #360)
cargo test -p shoal-bench --test acceptance_tables a_lab_exit_row_is_held_to_its_record
# M23's first step (F123): a node's walk and scan counters, a driver's pages and a scan's apart, in NodeStats.scans,
# summed from every shard's report with the node's scan budget and pace; the fixture row walks a tablet both ways
cargo test -p shoal-proto --lib a_nodes_scan_figures_are_its_shards_summed
cargo test -p shoal-core --lib a_nodes_walk_figures_are_its_shards
cargo test -p shoal-loadgen --lib a_samples_walk_figures_round_trip
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_nodes_walk_pages_are_counted_by_class
# M23's second step (F124): a scan's page planned on the loop, copying nothing, each resident partition encoded in a
# step of the loop's second inbox over a fresh lookup of its key (`ServerMsg::EncodeStep`), an overlay folded over the
# map as it is after its step; every `_as_a_scan` twin of the walk tests runs the planned path
cargo test -p shoal --test tablet_walk a_planned_page_serializes_nothing_on_the_loop
# M23's third step (F125): a scan's page reads its archives in waves ahead of its merge, runs across 4 KiB and spans of a
# mebibyte read sixteen at once in the order the merge needs them, each wave drawn whole and each read paced before it is
# issued, a record of a run verified as a read of it alone is; `faults::hold_page_reads` holds a table's page reads once
# drawn and paced, and the scan budget's default is 8 MiB a shard
cargo test -p shoal-core --lib tables::walk::reads::
# M23's fourth step (F126): a planned partition encoded a step at a time, at most 64 KiB of it a step, a sorted partition's
# rows past the last piece's, an accessible one's bytes shared; an overlay's pieces folded over its archive after the last
# step. Its own binary, since `faults::hold_encode_steps`, `hold_evictions` and `tombstones_swept` are process wide.
# Since item 347 a step takes at most the rows 50 µs holds at what its table's steps on the shard have shown a row costs
# (`EncodeCosts`), 32 before they have; `faults::fix_encode_row_cost` says a row's cost for a test
cargo test -p shoal --test scan_encodes
cargo test -p shoal-core --lib an_encode_steps_rows_are_learned_from_its_tables_steps
# and a step of fewer than eight rows that took every row its table's cost allowed teaches the cost too, so one slow
# first step never holds a table's steps at a row or two for its shard's life (Resolved #372)
cargo test -p shoal-core --lib a_tables_steps_are_taught_again_when_their_cost_holds_them_few
# small planned partitions several to an encode step (F137): each after the first taken whole into the step's bytes and
# rows or left, never cut, none started past the copy's deadline, and a batch its rows ended teaching however few it took;
# `faults::fix_encode_copy_time` sets the deadline so a build's speed decides nothing the integration rows count
cargo test -p shoal-core --lib -- batch_tests a_batch_its_rows_ended_teaches_however_few_it_took
cargo test -p shoal --test scan_encodes -- small_planned_partitions_are_encoded a_large_partition_among_small_ones
# and since item 350 a piece's copy ends once it has held its loop 25 µs (`ENCODE_COPY_TIME`, the clock read every fourth
# row), a partition is taken whole and uncopied only within 64 rows, and a row's cost is learned from a step's own cpu;
# `faults::slow_piece_rows` makes every row a piece copies cost a time on its thread's cpu
cargo test -p shoal --test scan_encodes an_encode_step_ends_once_its_rows_have_held_the_loop
cargo test -p shoal-core --lib -- a_piece_ends_at_its_deadline_on_every_fourth_row a_pieces_size_is_its_rows_recount
# M23's fifth step (F127): a planned partition that needs a fold folded over its archive in archived form a step of the
# scan queue at a time, handed out in pieces of at most 64 KiB (`WalkedPartition::more`, read whole by `walked_rows`); a
# page's copy checked before what its reads found, and nothing a scan reads made resident. `WALK_START`/`WALK_WAIT` ask a
# page and wait for it later, `HOLD_WALK_READS <table> scan|driver on|off|status` holds a class's reads
cargo test -p shoal --test scan_encodes -- a_folded_partition_is_handed_out_in_pieces nothing_a_scan_reads_becomes_resident
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_install_under_a_page_refuses_it
# M23's sixth step (F128): a share of each device's busy time a second (`scans.device_time`, 75 ms), its cost a byte
# learned from the scans' own reads in windows of a mebibyte, the byte ceiling its bound, sixteen scan reads in flight
# a device (`scans.device_reads`, four until O146), a read taken in chunks each bucket holds whole and waited for exactly (O143); a wave a
# second of its device's pace, a page that waited a second for its device ended short, and its waiter giving up only
# after 11 s without progress. `ReadVerb::Evictions` and `faults::override_node_memory` serve the resident row. Since item
# 346 a wave's reads are paced a group at a time, as many as the device holds in flight within one take, so they overlap
cargo test -p shoal-core --lib -- scans::tests a_page_its_device_holds_back a_waiter_gives_up a_scans_share_of_a_device \
    a_paced_pages_reads_go_to_their_device_together
# and since item 355 a device's waiting takes and reads for a place are served in turn, the head alone asking, and a page its
# waiter gave up (no progress for 11 s) stops where it waits, counted as given up (`WalkClassFigures::abandoned`); a test's
# hold of a page's reads lets a given-up page go too
cargo test -p shoal-core --lib -- a_large_take_is_never_starved_by_smaller_ones a_read_waits_its_turn_for_a_slot
# and a device counts the scan reads that waited for a place and the pages' takes that waited for it, with how long,
# which a node's scan figures carry beside its dearest device's cost a byte (O155)
cargo test -p shoal-core --lib a_device_counts_the_reads_and_takes_that_waited_for_it
# and never fewer than four scan reads in flight a device: a number named under it is raised at a node's start with one
# warning, since at two a 970 EVO's share charged each read its whole latency and bought the foreground nothing (O155)
cargo test -p shoal-core --lib a_scans_reads_on_a_device_are_raised_to_their_floor
cargo test -p shoal --test scan_admission an_abandoned_page_reads_nothing_and_frees_its_slot
cargo test -p shoal --test scan_admission -- a_scan_reads_only_in_idle_time_or_its_trickle a_scans_buffers_are_drawn
cargo test -p shoal --test scan_encodes a_scan_never_causes_a_resident_eviction
# M23's seventh step (F129): every walk page planned unless it asks to be captured (`WalkAsk::captured`, a backup
# archive's alone), so the object store's drivers and an operator's walk read on the rebuilt walk, unpaced and
# unbudgeted, their encode steps taken in order with the loop's messages; F87's tests run on it and their
# `_captured_whole` twins on the capture; and every driver asks a shed page again through `TabletWalk` (Resolved #345)
cargo test -p shoal --test tablet_walk
cargo test -p shoal-core --lib a_shed_page_is_asked_again_within_its_tries
cargo tree -p shoal-loadgen | grep -c glommio     # 0
# a loop's steps counted by kind (F130): a page's capture apart from an encode step, each with its wall and its thread's
# own cpu (`StepClock`, `CLOCK_THREAD_CPUTIME_ID`), the keys it looked at and the rows and bytes it copied; a step past
# 100 us by the wall alone was preempted, O147's. `faults::stretch_steps` holds a kind's steps on their cpu or off it,
# and `ReadVerb::Walks` reads a standalone shard's figures
cargo test -p shoal-proto --lib a_step_is_counted_by_its_kind_wall_and_own_cpu
cargo test -p shoal-core --lib a_threads_own_cpu_leaves_out_its_sleep
cargo test -p shoal --test scan_encodes a_step_is_counted_by_its_kind_with_its_own_cpu
# and since item 353 a long step's own page faults and switches (`getrusage(RUSAGE_THREAD)` before a step and, past 100 us
# by the wall, after it: `past_kernel`, `past_cpu_faulted`, `past_switched`), and a node's scan steps by shard beside each
# shard's pinned cpu (`NodeStats::scan_steps_by_shard`, a capture's `scan_shards`); `faults::Stretch::Touch` faults fresh
# pages inside a step
cargo test -p shoal-proto --lib a_long_steps_kernel_events_are_counted
cargo test -p shoal-core --lib -- a_steps_page_faults_are_counted_past_its_bound a_pinned_thread_names_its_cpu \
    a_nodes_scan_steps_are_kept_by_shard
cargo test -p shoal --test scan_encodes a_long_steps_faults_are_counted_by_kind
cargo test -p shoal-loadgen --lib a_samples_shard_steps_round_trip
# and since item 353's fix a capture timed by its parts by the wall (`CaptureClock`): its keys, its plan, its
# archive's view and its rest, each class's long captures counted by the part that held them
# (`capture_parts.held_by`) with the delta entries and runs its view took; `faults::stretch_capture_part` holds a part
cargo test -p shoal-proto --lib a_captures_parts_are_counted_by_the_part_that_held_it
cargo test -p shoal-core --lib a_captures_parts_are_timed_where_they_end
cargo test -p shoal --test scan_encodes a_capture_is_timed_by_its_parts
# and its view's parts, the map's scan timing its delta's copy and its run cursors (`Scan::took_ns`), and every node's
# unit running its allocator at a purge delay of 100 ms (`MIMALLOC_PURGE_DELAY`, never -1: Resolved #149's budget)
cargo test -p shoal-core --lib a_scan_counts_and_times_what_its_view_took
cargo test -p shoaladm --lib every_unit_runs_its_allocator_at_a_longer_purge_delay
# and a capture's step allocating as often whatever its keys, runs and delta entries, held by the unit tests' counting
# allocator (`server/alloc_count.rs`, `allocations_of`), which no program links
cargo test -p shoal-core --lib -- a_capture_allocates_alike_whatever_its_keys a_scans_start_allocates_alike
# and since F136 a warmed capture asks the allocator for nothing: its pools' bounds, and a scan's cursors made at its first
# read over the runs as they stood at its start, a run a commit merged away between them still read
cargo test -p shoal-core --lib -- an_ended_pages_resident_deque an_ended_scans_delta_copy a_range_scan_is_the_map_as_it_stood
# a scan's answer in partitions (F132), below M24's frames: the engine's partitions archive as shoal-proto's layouts
# (`#[rkyv(as)]`), their bytes on disk pinned from the tree before the move; PARTITION_LAYOUT's golden bytes; the chunk
# head and the client's reader, every check broken alone and every byte of a body flipped (which found item 368); the
# shard's writer, its page's draw held until dropped; the whole path from real walks of a node in process, resident,
# archived and overlaid; and the reader in a build with no engine. The reader's cost a row is an ignored timing
cargo test -p shoal-proto --lib -- partitions:: protocol::scan::
cargo test -p shoal-core --lib -- engine_partitions_archive the_engines_partitions_archive tables::walk::body
cargo test -p shoal --test partition_bodies
cargo test -p shoal-client-check --test client_half a_client_reads_its_tables_partitions
taskset -c 12 cargo test --release -p shoal --test partition_bodies -- --ignored --nocapture the_readers_cost_a_row
# large sorted partitions as bounded records (F133): a merge writes a sorted partition past `max_record_bytes` (1 MiB)
# as a base and the pieces its rows continue in, a page folds one record a step, a get reads the pieces in place.
# The index page's slot and the map's intents, a `Chain` intent's bytes pinned; cutting and reading in place;
# a server's round trip, an archive pass and a scan's page; and the ignored timing of item 373 before and after, ~~in
# bounded_records~~ since Resolved #375 `page_holds`, a binary that picks its allocator at its first allocation
# (SHOAL_PAGE_HOLD_ALLOCATOR=system|mimalloc), places its shard (PAGE_HOLD_EXCLUDE_CORES: a `taskset` places only the
# test's own threads, and a one-shard node on europa lands on cpu 16, beside the tmdb node's object executor, item 472)
# and sets every get past 1 ms beside what the shard's thread did over it: on its cpu, waiting for it or asleep, its
# faults, and under PAGE_HOLD_TRACE the thread that held its cpu, from `sudo -n bpftrace` probes naming the shard alone.
# PAGE_HOLD_PATHS (walk,client), PAGE_HOLD_SIZES, PAGE_HOLD_BOUNDS (KiB) and PAGE_HOLD_KEEP name its arms
cargo test -p shoal-core --lib -- fs::index::page:: a_logged_chain_is_the_bytes a_partition_in_pieces \
    a_partition_is_cut_into_records a_partition_is_archived_in_bounded_records an_archive_only_the_log_names_is_kept
cargo test -p shoal --test bounded_records
# and since O164 a partition past 128 records keeps its bound: a slot whose pieces it cannot name a cell each packs them
# in runs, each a head cell and its records' sizes, their offsets where `write_record` lays each after the one before
# (`index::page::next_offset`), up to 945 records with sixteen fragments over them; a cluster cuts past 128 only once
# wire 23 is activated (`ArchiveMap::base_records`). The page's rows, the gate's, the cut's, and two rows of their own
cargo test -p shoal-core --lib -- fs::index::page:: a_map_packs_pieces_only_once_its_gate_allows a_partition_is_archived_in_bounded_records
cargo test -p shoal --test bounded_records -- a_partition_past_128_records_keeps_its_bound a_cluster_packs_pieces_only_once_its_wire_is_activated
# and a merge folds a chain's records over its base in one pass (`IntentReadSupport::fold_all`), and a join builds its
# tree once: a fold a record walked the whole partition at each, about 470 times for 945 records (Resolved #474)
cargo test -p shoal-core --lib -- a_merges_fold_of_its_pieces_walks_its_rows_once a_chain_folded_in_one_pass
PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/i375 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
    taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
# and a get's load of a partition in pieces checks each piece in the loader's task, a sleep between two, the loop making
# each an archive by `ValidatedArchive::from_checked` (O165): a resident get beside a load whose checks
# `faults::stretch_piece_checks` holds waits a few pieces, never the load, in a binary of its own since the fault is
# process wide; a piece that verifies and fails its check is refused by name; and `PAGE_HOLD_PATHS=get` times gets of
# one line of four partitions in turn on a shard whose rows hold one, each loading every piece again
cargo test -p shoal --test piece_checks
cargo test -p shoal --test bounded_records a_piece_that_fails_its_check_is_refused_by_name
cargo test -p shoal-core --lib a_checked_record_becomes_an_archive_only_of_its_own_type
PAGE_HOLD_PATHS=get PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o165 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
    MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
# and a snapshot carries a partition in pieces as its records, several of one key in a row (O166): file format 4, which a
# cluster cuts once wire 24 is activated (`SNAPSHOT_PIECES_WIRE_VERSION`) and an export always, read back a partition at a
# time (`SnapshotReader::next_partition`); an install holds a sender's pieces to their order (`check_pieces`) and writes
# them as they came, a backup cut past the wire restores into a cluster below it refused by name, and one cut before it
# is folded and cut again. `PAGE_HOLD_PATHS=cut` times a resident get beside a cluster of one's backups, each cutting
# four large partitions afresh, at each wire `PAGE_HOLD_CUT_WIRES` names (23,24,24,23)
cargo test -p shoal-core --lib -- a_version_4_file_reads_a_partitions_pieces_together a_partitions_pieces_are_judged_by_their_order
cargo test -p shoal --test bounded_records -- a_backup_carries_a_partition_in_pieces_and_its_restore_keeps_them \
    a_backup_below_wire_24_folds_and_its_restore_cuts_again an_export_carries_a_partition_in_pieces
PAGE_HOLD_PATHS=cut PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o166 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
    MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
# and a merge rewrites only the pieces its batch and its fragments land in, keeping the rest where they lie (O167): a write
# lands in the last piece whose first key is at or before its own, found by a search that reads a piece only where its places
# span it (`fs/pieces.rs`), and a chain that would not hold (`pieces_hold`) is rewritten whole; an archive pass moves only a
# chain's pieces in the archives it empties. The fixture's `FieldsRecords` answers `most_runs`, and `faults::rewrite_pieces_whole`
# forces the old path, which `PAGE_HOLD_PATHS=merge` measures beside the new one (PAGE_HOLD_MERGE_SIDES, whole,pieces,pieces,whole)
cargo test -p shoal-core --lib -- pieces:: a_batch_applied_piece_by_piece a_records_first_key_and_a_cut_at_keys
cargo test -p shoal --test bounded_records -- a_merge_rewrites_only a_full_chain_over_pieces a_merge_drops_emptied \
    a_conditional_write_is_judged a_partition_over_several_archives a_pass_moves_only
PAGE_HOLD_PATHS=merge PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o167 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
    MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
# and a fold over a partition's fragments reads its base a record at a time, letting each record go and giving its read's
# room back once it has read past it, the fragments alone held to its end, so its page draws its read and one record's room
# (`fold_room`) where it drew a copy of the whole (O168): **a fold's pieces are drawn through its `FoldRoom` as each is
# made, and a record is given back only once the fold has read past its last row**. The room's accounting, the row that
# was refused for twice its bytes, and the ignored measurement, its storage where SHOAL_FRAGMENT_DIR names
cargo test -p shoal-core --lib draws_tests::a_fold_room_gives_each_record_back_as_it_passes_it
cargo test -p shoal --test scan_edges -- --test-threads 1 a_partition_with_a_fragment_over_it_is_held_about_once
SHOAL_FRAGMENT_DIR=/optane/o168 taskset -c 9-14 cargo test --release -p shoal --test scan_edges -- --ignored --nocapture \
    what_a_fragmented_partition_draws
# a walked record handed out from its read buffer (F134, O162): every walk reads its archives into heap buffers its page
# carries across threads (`read_run_shared`, `read_record_shared`, the fork's `read_into_at`), a record whose every row is
# live handed out where its read put it (`RecordBytes`), and a page drawing its reads in whole blocks and copy room only
# for the pieces a fold over fragments makes; and item 376, a dead archived partition's bytes counted toward its page's
# bound again. The scan_edges binary holds a process-wide fault, so its rows run one at a time
cargo test -p shoal-core --lib -- walk::reads::tests a_record_off_a_boundary what_a_query_carries
cargo test -p shoal --test scan_edges -- --test-threads 1
# and what a paced walk's archive reads fault by where their buffers are freed (O169): E4's million archived kibibyte
# partitions read four ways, an in-process walk dropping its pages on the test's thread, a client's scan keeping no row, one
# in partitions and one in partitions on a one-shard node, every thread's faults and the device's scan busy time a MiB, and
# `SHOAL_READ_FAULTS_TRACE` has `sudo -n bpftrace` count every fault in `handle_mm_fault`, a pin apart from a touch. Its
# binary picks its allocator at its first allocation, mimalloc unless `SHOAL_READ_FAULTS_ALLOCATOR=system`. o169-lab.sh
# runs it on europa in a unit, tmdb's node, the timers and the governor held and put back and reef.service never touched:
# four rounds of mimalloc at its default purge delay against 100 ms, then a traced round of each
SHOAL_READ_FAULTS_DIR=/optane/o169 SHOAL_READ_FAULTS_DEVICE=nvme1n1 SHOAL_READ_FAULTS_EXCLUDE_CORES=0,1,2,3,4,5,6,7,12,13,14,15 \
    taskset -c 4-7,20-23 cargo test --release -p shoal --test read_faults -- --ignored --nocapture
sh shoal-spike-scan/results/o169-lab.sh snapshot && sh shoal-spike-scan/results/o169-lab.sh build && sh shoal-spike-scan/results/o169-lab.sh check
QUICK=1 sh shoal-spike-scan/results/o169-lab.sh start   # one round of each side at a tenth, and a traced one; then start, status, verify
python3 -I shoal-spike-scan/results/o169-report.py ../shoal-benchmarks/shoal-spike-scan/results/o169 > shoal-spike-scan/results/o169/report.md
# and its control, which attributed F134's gap (2026-11-30): X19's E4 from F134's own binaries (target/lab/o162-before,
# -after) ABBA, then once each with every fault counted a second; `placed` runs today's build with its shards on X19's
# cores 1 to 4. The report's parts and what each found are shoal-spike-scan/results/o169/report.md
RUN=control sh shoal-spike-scan/results/o169-lab.sh start   # then RUN=control-traced, RUN=placed; verify after each
python3 -I shoal-spike-scan/results/o169-report.py control ../shoal-benchmarks/shoal-spike-scan/results/o169
# a scan budget of at least the largest row a node admits (F135): the floor its request body bound and a row's slack of
# 64 KiB (`Conf::scan_floor`), a default or a named budget under it raised, and the scan budget's waiting draws served in
# turn, its head waiting past 250 ms up to `TURN_WAIT` (10 s) or until its page is given up (`Budget::in_turn`, item
# 355's `Turns` shared from `server/turns.rs`). The rows of scan_edges and scan_admission that name a small budget name a
# small frame too, so the floor stays under it
cargo test -p shoal-core --lib -- budget:: turns:: a_scan_budget_is_at_least_the_largest_row a_scan_floor_past_node_memory
cargo test -p shoal --test scan_admission a_scans_buffers_are_drawn_from_its_budget
# scans on one node (M24, F140-F146): the frames, the resume token and the `scan` privilege in shoal-proto; a page over
# one executor's tablets, its bounds and a sorted partition split across pages, in process; the answer in rows; the page
# on the wire against raw sockets; the client's driver; SHQL's `SCAN`; and the client half with no engine. scan_pages,
# scan_frames and scans hold process-wide faults behind a lock of their own. A standalone node alone grants
# `CLIENT_CAP_SCANS`; a cluster node grants none before M25, ~~and `shoaladm bench` on a cluster stays on the admin walk~~
# and `shoaladm bench` scans through client pages since F154 (`--scan-path walk` for the admin walk)
cargo test -p shoal-proto --lib -- protocol::scan grants queries::scan
cargo test -p shoal --test scan_pages --test scan_rows --test scan_frames --test scans
cargo test -p shoal --test shql scan
cargo test -p shoal-client-check --test client_half scan
cargo test -p bench-dataset --test scans
cargo run --example tmdb          # scans its rows back since F146
# M24's exit review (2026-11-12): a row held to a filter is a step's work kept or not (Resolved #382), a page given up
# for no progress is answered `Timeout` (#383), a scan's patience counts its own wait (#384), and a page looking for its
# position ends at its work with where it got to (#385)
cargo test -p shoal --test scan_rows a_filter_that_keeps_nothing_still_moves_its_scan
cargo test -p shoal --test scan_frames a_page_given_up_for_no_progress_is_answered_a_timeout
cargo test -p shoal --test scans a_callers_pause_is_not_counted_against_a_scans_patience
cargo test -p shoal --test scan_pages a_search_for_a_position_is_held_to_its_pages_work
# a page cut inside a sorted partition under an overlay reads a window of its archive and the overlay's rows within it, its
# chain taken again after the overlay's last step, and only the fragments that meet the window, their spans kept on the map
# by where each lies (O172); a planned overlay is judged by its rows and its archive together (Resolved #476). Each row
# prints its pages, cuts, largest page and the bytes its reads took of the pace under `--nocapture`
cargo test -p shoal --test scan_pages -- --nocapture a_partition_under_a_small_overlay_is_cut_by_its_archive \
    a_partition_under_an_overlay_past_half_the_budget_is_served a_partition_under_a_dense_overlay_reads_its_archive_about_once \
    a_split_partition_reads_only_the_fragments_over_its_window
cargo test -p shoal-core --lib -- split_tests fragment_span_tests
# M24's query path before and after on a Zen1 host (2026-11-12): the reference cell, the same cell reading alone and the
# storage-free control, each side a znver1 `shoal-workload` in a worktree of its own built one after the other, copied
# to the host as `before` and `after` beside m24-ab-host.sh as host.sh and o156-conf.yml as conf.yml, and run in a user
# unit there; ROUNDS, FROM and ARMS run some arms again under later round numbers. The table is on F144's page
ssh titan 'systemd-run --user --unit m24-ab -p LimitNOFILE=524288 --collect sh -c "sh /var/tmp/m24-ab/host.sh > /var/tmp/m24-ab/host.log 2>&1"'
python3 -I shoal-spike-scan/results/m24-ab-report.py shoal-spike-scan/results/m24-ab/runs
# M24's exit on the lab (2026-11-12): a client's scan over the wire to a standalone node, the reference cell on the scan's
# own client and link. `m24-node` (titan, a transient unit as uid shoal, a principal required, its own scan, step and
# eviction figures written each second, since a standalone node answers no stats remotely) and `m24-exit` (europa: `load`,
# `run --way cell|rows|partitions|filtered|projected [--alone] [--streams n]`, `refused`), one znver1 build in
# target/lab/m24-exit/wt. Eight rounds: the cell beside a scan of resident rows, of archived rows each way after a
# restart, the cell alone (the control), and each scan alone; both hosts' cpus, NICs and TCP counters sampled each second.
# About six hours; the tmdb node, timers and governors held and put back. The predictions were written first
# (shoal-spike-scan/results/m24-exit/predictions.md); the record is docs/src/future-work/scans/m24-exit.md
cargo test -p shoal-spike-scan
sh shoal-spike-scan/results/m24-exit-lab.sh snapshot && sh shoal-spike-scan/results/m24-exit-lab.sh build && sh shoal-spike-scan/results/m24-exit-lab.sh check
QUICK=1 sh shoal-spike-scan/results/m24-exit-lab.sh start     # one round, short windows: every arm runs
sh shoal-spike-scan/results/m24-exit-lab.sh start             # then status, stop, fetch, verify
python3 -I shoal-spike-scan/results/m24-exit-report.py target/lab/m24-exit/captures > shoal-spike-scan/results/m24-exit/report.md
# a scan's answers paced by a share of their link (F147, Resolved #390): the socket options, a node's links read at its start
# and a connection's pace by its rules, the conf, and a resident scan held to its share on loopback paced as a link (its own
# binary, since `faults::pace_loopback` is process wide); a client's scans ride connections of their own; and a client
# on the node's own host that reaches it at the host's network address rides loopback, paced on nothing (Resolved #423):
# its row skips by name on a host with no route off it
cargo test -p shoal-proto --lib sockets
cargo test -p shoal-core --lib -- link_pace:: a_link_share_and_speed
cargo test -p shoal --test scan_link_pace
cargo test -p shoal --test scans a_scan_takes_connections_of_its_own
# and its sweep on the lab (2026-11-13): PACE_ONLY=1 runs, a round each, a node made fresh at each of SHARES' link_share with
# the cell beside a scan of its resident rows, the cell from OTHER_HOST (hyperion) beside a scan from europa (`other25`),
# scans that send almost nothing repeated for a 25% scan's time (`projected`, `filtered`, the driver's --repeat-for) and a
# freshly loaded control; an item's `,purge=<ms>`, `,iowq=<cpus>` and `,page=<rows>/<bytes>` move one arm by one thing
# (item 391's diagnostic). The record is docs/src/future-work/scans/link-pace.md
PACE_ONLY=1 ROUNDS=4 LAB=target/lab/link-pace-sweep OUT=shoal-spike-scan/results/link-pace/sweep BUILD=$PWD/target/lab/m24-exit/wt \
    sh shoal-spike-scan/results/m24-exit-lab.sh start
# and M24's confirmation (2026-11-14, Resolved #391): CONFIRM=1 runs the exit's resident half again at the default share,
# eight rounds, another client's cell from OTHER_HOST and in every round the scan's twin, the cell alone beside CONFIRM_BULK
# bytes a second from titan with no Shoal in it, which W7's read clause beside a resident scan is judged against; rounds 1 to
# 4 run the archived arms too, and the report sets each resident arm beside the twin
CONFIRM=1 LAB=target/lab/link-pace-confirm OUT=shoal-spike-scan/results/link-pace/confirm BUILD=$PWD/target/lab/m24-exit/wt \
    sh shoal-spike-scan/results/m24-exit-lab.sh start
# X38 (2026-11-14): Q38's copy choice. The bench's scan driver deals every tablet once to a member's lane and its
# streams take from the others' what their member holds a copy of: `--scan-copies followers` (a follower's copy,
# and a leader's only once no tablet the member follows waits) against `voters` (any copy); `rotated`, one shared
# queue read from a follower rotated by the tablet, stays the default and is left out of a spec. M23's harness's
# Big and Keyword rounds side against side by AB_A_BENCH and AB_B_BENCH from one worktree, run in turn by
# target/lab/x38/run/chain.sh; ab-report.py reads who answered the pages. Its control, the rotated driver against
# followers at the same commit (AB_ORDER="A B B A"), is target/lab/x38/run/control.sh. Followers then leaders won
# the tie, and is M25's driver's rule. Its record is docs/src/future-work/scans/copies-two-ways.md
cargo test -p shoal-loadgen --lib -- scans:: spec::tests::a_spec_naming_no_copies_keeps_its_digest
# and since M25 the dealing and taking are one pure rule, `shoal::shared::scan_lanes`, the bench's and the client's
# driver's: followers, leaders or voters first, a caller's draw for ties, a stream narrowed to what it may read
cargo test -p shoal-proto --lib scan_lanes::
cargo test -p shoaladm --lib a_scan_reads_the_copies_its_flag_names
BIG_ONLY=1 AB_SIDES=1 AB_A=<wt> AB_B=<wt> AB_A_BENCH="--scan-copies followers" AB_B_BENCH="--scan-copies voters" \
    LAB=target/lab/x38-big OUT=shoal-spike-scan/results/x38/big BUILD=<wt> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/ab-report.py big shoal-spike-scan/results/x38/big/m23
# After M24 (2026-11-15): a scan's body held to its page's bound before it is allocated and an answer of another kind
# under a page's id refused unassembled (Resolved #388), a client's scan pages held to its node's eight a connection
# (Resolved #386), a page's progress never landing in a tablet it refused (Resolved #387), a page in rows shed at a chunk
# answering what it covered (Resolved #389), a connection owing at most eight pages until their answers are written, a
# stalled one ended at `scans.stall_after` and an ended one holding nothing (Resolved #380), and a scan's share a principal
# (F148); `faults::refuse_walk_tablet` and `faults::shed_row_chunk` arm two of them
cargo test -p shoal --test scans -- a_body_past_its_pages_bound an_answer_of_another_kind a_scan_asks_no_more_pages \
    a_paused_scan_holds_no_places a_page_that_refuses_a_tablet a_page_in_rows_shed_at_a_chunk two_principals_share
cargo test -p shoal --test scan_frames -- a_connection_owes_no_more_than_eight a_cancelled_unwritten_page \
    a_client_that_reads_nothing a_connection_its_node_ended a_stalled_connection a_principals_unwritten_answers
cargo test -p shoal-core --lib -- scan_shares a_pages_progress_never_lands
cargo test -p shoal-client --lib page_reader_tests
# keys a caller names stepped through as pipelined gets (F149), the helper in a build with no engine, and its timing
cargo test -p shoal --test key_steps
cargo test -p shoal-client --lib steps::
cargo test -p shoal-client-check --test client_half a_client_steps_through_keys
cargo test --release -p shoal --test key_steps -- --ignored --nocapture the_helpers_cost
# saved positions between a scan's pages of one tablet (F150, X40): a deep tablet passed over once and a key added mid
# scan moving its tablet's stamp; X40's timing in release, K_max measured from a shard's own count of its rows
cargo test -p shoal --test scan_depth
cargo test -p shoal-core --lib tables::saved
cargo test --release -p shoal --test scan_depth -- --ignored --nocapture
# X39, the next cursor sent ahead, measured, not taken (d18d8ca9): its pre-check, a scan alone at one and two streams a
# shard on M24's exit harness, and its A/B (AHEAD_ONLY=1), which runs only on a build of ab7b334f, its client half reverted
STREAMS_ONLY=1 ROUNDS=6 LAB=target/lab/x39 OUT=shoal-spike-scan/results/x39 sh shoal-spike-scan/results/m24-exit-lab.sh start
python3 -I shoal-spike-scan/results/x39-report.py shoal-spike-scan/results/x39/precheck
python3 -I shoal-spike-scan/results/x39-report.py ab shoal-spike-scan/results/x39/ab
# X41, a scan answer's hop between shards, measured, not taken: two pinned executors in process, and the same built for
# znver1 on a Zen1 host, its node stopped and its governor at performance for the run
cargo run -p shoal-spike --release -- hop --host 10 --writer 11 --sink 14
ssh titan sh -s < shoal-spike/results/x41-host.sh > shoal-spike/results/x41/titan.md
# the After M24 exit's review (Resolved #394 to #400): a paused scan holding no other's places, its page's whole front a
# task of its own, a far start on a saved position found at once, a principal's burst held to its share, a connection blocked on another frame or trickling held
# to the stall bound, a body grown no further than its length, and a reused channel drained
cargo test -p shoal --test scans a_paused_scan_holds_no_other
cargo test -p shoal --test scan_frames -- a_principals_burst a_connection_blocked_on_another_kind a_client_that_trickles
cargo test -p shoal-core --lib a_far_start_on_a_deep_tablet
cargo test -p shoal-client --lib -- a_pages_body_grows reused_pair
# scans across a cluster (M25): the scans' wire version, 18 (F151): a cluster's node grants a connection scans once it is
# activated, judged at the connection's accept, and refuses a page below it `WireVersion`; `scan` is committed in a grant
# only from 18, held out at the proposal and refused at every replica's apply, and a bootstrap's seeded grants are held to
# the same, shoaladm's bootstrap granting again what it held out (Resolved #404)
cargo test -p shoal --test cluster_fixture -- --test-threads 6 scan_is_grantable_only_after_activation \
    a_bootstraps_seeded_grants_hold_no_scan_before_activation
cargo test -p shoal-core --lib a_scan_grant_is_refused_at_apply_below_its_wire_version
cargo test -p shoal-proto --lib scan_held_out_of_a_catalog_names_every_grant_it_changed
# a cluster node's page (F152): every tablet's copy judged by its group before an empty one is finished, a voter's alone
# by its map and its applied membership, each group read at or past its floor and at Quorum past a barrier, the waits
# off the loop before the page takes a place (FLOOR_WAIT 250 ms; frozen or far short refused at once), the groups and
# their boundaries in the answer; `Shoal::ask_scan_page`, hidden, asks one page as written
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_cluster_answers_no_scan_before_its_activation \
    a_learners_copy_refuses_a_scan_page a_page_waits_briefly_for_its_floor_then_refuses \
    a_failed_barrier_refuses_its_groups_tablets_for_now
cargo test -p shoal-core --lib a_copy_is_a_voter_only_by_its_map_and_its_applied_membership
# a get at One never reads a copy its map marks a move's learner, `Unavailable` to a client and `StaleTopology` to a peer
# (Resolved #393); `READ_LEARNERS on|off` has a node's read ring send a learner's tablets to its own shard, as no route does
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_get_at_one_never_reads_a_learners_copy
# F152's review (Resolved #405 to #407): a principal holds half a shard's waiting places at most and a gone page's waits
# end at once; a page's copy is waited for at most FLOOR_WAIT once its need is known, a barrier's too
# (`scan_wait_on_group`); a tablet read at or past its group's boundary, a moved one refused, a waited page's deadline its
# first admission's
cargo test -p shoal --test cluster_fixture -- --test-threads 6 one_principals_waits_never_take_every_waiting_place \
    a_quorum_pages_apply_wait_is_bounded_after_its_barrier
# a client's scan of a cluster (F153): its tablets dealt once to voter copies' lanes, followers first, each member's
# executors read by streams that take from their own lane before any steals, a floor a group, a page below the floor held
# at its ask dropped, one barrier a group at Quorum, refusals routed around and a member whose connections are lost
# suspended; the state machine over synthetic routes, then the driver through the fixture, a routed client's
cargo test -p shoal-client --lib scans::cluster
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scan_reads_every_tablet_once_from_followers_spread_over_nodes \
    a_quorum_scan_takes_one_barrier_a_group a_session_token_is_its_groups_floor \
    a_scan_at_one_never_shows_an_uncommitted_write a_scans_level_is_resolved_once_at_its_start
# on a node that authenticates nobody what a connection's scan pages hold, and wait for, is counted by the connection
# (Resolved #401, `ScanPrincipal::holder`), and a client that sends no cancels leaves an abandoned page's place to its
# reader (Resolved #402); F148's share rows run as one named principal across raw SCRAM connections (`raw_with`)
cargo test -p shoal --test scan_frames -- a_slow_reader_on_a_node_that_authenticates_nobody a_principals_
cargo test -p shoal --test scans a_client_sending_no_cancels_keeps_a_pages_place_until_its_answer
# F153's review (Resolved #408 to #411), its rows in `scans::cluster` above: nothing past wakes a cluster's scan, every
# refusal held to its tablet's patience and none counted as progress, a tablet's group asked again after a placement
# change, a stale refusal or a drop, an answer raising only its page's groups' floors, a lone tablet held to its group's
# barrier, a page timed where its floors are held, and at most eight streams an executor
# and M25's failure rows, each held to M22's oracle from the driver's page facts (`scan_history`): a copy killed under a
# page (`HOLD_WALK_READS` holds it there), a move of the tablets' set, a copy left behind its floor, a move's learner, and
# a resume on a fresh client
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scan_survives_a_copy_killed_under_a_page \
    a_scan_survives_a_move_of_its_tablets a_scan_never_reads_below_its_groups_floor a_scan_never_reads_a_learner \
    a_scan_resumes_from_its_token_after_the_client_restarts
# the bench scans through client pages (F154) unless `--scan-path walk` names the admin walk, a cluster's through a
# client routed by topology, a spec naming no path read back as the walk; `--scan-copies leaders` beside followers and
# voters; every page recorded under the member that answered it and whether it led
cargo test -p shoal-loadgen --lib a_spec_naming_no_scan_path_reads_as_the_walk
cargo test -p shoaladm --lib -- a_scan_reads_through_client_pages_unless_named a_scan_reads_the_copies_its_flag_names
cargo test -p bench-dataset --test scans --test stats
# and M25's failure rows, each held to M22's oracle from the driver's page facts (`scan_history`): a copy killed under a
# page (`HOLD_WALK_READS` holds it there), a move of the tablets' set, a copy left behind its floor, a move's learner, and
# a resume on a fresh client; and the exit's scan through a rebalance onto a spare
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_scan_survives_a_copy_killed_under_a_page \
    a_scan_survives_a_move_of_its_tablets a_scan_never_reads_below_its_groups_floor a_scan_never_reads_a_learner \
    a_scan_resumes_from_its_token_after_the_client_restarts a_scan_survives_a_rebalance
# M25's security review (Resolved #412 to #415, #417 to #420): a page left to a connection that ended forgotten with it, a
# scan ended by another cluster's map and judged by every group it read, a member on an older wire routed around (their
# rows in `scans::cluster` above), a floor past what its copy has heard of waited a round (`FLOOR_UNHEARD_WAIT`, F152's
# floor row), a page's barriers capped at 64, `upgrade --activate` granting the inventory's `scan` again, and the holds
# swept as their map doubles
cargo test -p shoal --test scans a_client_sending_no_cancels_forgets_a_left_page_when_its_connection_ends
cargo test -p shoal-core --lib holders_that_come_and_go_are_swept_as_the_map_doubles
# the bench scans through client pages (F154) unless `--scan-path walk` names the admin walk, a cluster's through a
# client routed by topology, a spec naming no path read back as the walk; `--scan-copies leaders` beside followers and
# voters; every page recorded under the member that answered it and whether it led
cargo test -p shoal-loadgen --lib a_spec_naming_no_scan_path_reads_as_the_walk
cargo test -p shoaladm --lib -- a_scan_reads_through_client_pages_unless_named a_scan_reads_the_copies_its_flag_names
cargo test -p bench-dataset --test scans --test stats
# and its reference cell before and after on a Zen1 host, as M24's was (m24-ab-host.sh as host.sh beside both znver1
# builds), as a system unit under the user: titan keeps no user manager once the ssh session that started one closes
ssh titan 'sudo systemd-run --unit=after24-ab --collect -p User=$(id -un) -p LimitNOFILE=524288 --setenv=DIR=/var/tmp/after24-ab sh -c "sh /var/tmp/after24-ab/host.sh > /var/tmp/after24-ab/host.log 2>&1"'
python3 -I shoal-spike-scan/results/m24-ab-report.py shoal-spike-scan/results/after24-ab/b07a2b9d/runs
# and M25's, with the cluster overhead arm after the three: its control thread needs cpu 0, so it runs under CPUS=0,1,6,7
ssh titan 'sudo systemd-run --unit=m25-ab --collect -p User=$(id -un) -p LimitNOFILE=524288 --setenv=DIR=/var/tmp/m25-ab sh -c "sh /var/tmp/m25-ab/host.sh > /var/tmp/m25-ab/host.log 2>&1; CPUS=0,1,6,7 ARMS=macro/cluster/overhead/nodes/1 sh /var/tmp/m25-ab/host.sh >> /var/tmp/m25-ab/host.log 2>&1"'
python3 -I shoal-spike-scan/results/m24-ab-report.py shoal-spike-scan/results/m25-ab/4c4c34a5/runs
# M25's exit on the lab (2026-11-16): M23's rounds again through a client's pages (F154's default), a control after every two,
# then the copies, followers (A) against leaders (B), in Big's and Keyword's side-rounds, one worktree at the commit. A
# control's CONTROL_SECS past its 100 s warmup stays short of the cell's million inserts (330 s wrapped it), and ROUND_FROM
# with CONTROL_FIRST resumes a stopped run at the control after its last whole round. About eight hours; the record is
# docs/src/future-work/scans/m25-exit.md, the predictions shoal-spike-scan/results/m25-exit/predictions.md
CONTROL_EVERY=2 CONTROL_SECS=200 LAB=target/lab/m25-exit/rounds OUT=shoal-spike-scan/results/m25-exit/rounds BUILD=<wt> \
    sh shoal-spike-scan/results/m23-lab.sh start
CONTROL_EVERY=2 CONTROL_SECS=200 ROUND_FROM=3 CONTROL_FIRST=1 LAB=target/lab/m25-exit/rounds \
    OUT=shoal-spike-scan/results/m25-exit/rounds BUILD=<wt> sh shoal-spike-scan/results/m23-lab.sh start
BIG_ONLY=1 AB_SIDES=1 AB_A=<wt> AB_B=<wt> AB_A_BENCH="--scan-copies followers" AB_B_BENCH="--scan-copies leaders" \
    LAB=target/lab/m25-exit/copies-big OUT=shoal-spike-scan/results/m25-exit/copies/big BUILD=<wt> sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m23-report.py shoal-spike-scan/results/m25-exit/rounds/m23 > shoal-spike-scan/results/m25-exit/rounds/report.md
python3 -I shoal-spike-scan/results/ab-report.py big shoal-spike-scan/results/m25-exit/copies/big/m23   # and keyword
# and the rounds again on Resolved #423's fix (2026-11-16), which the user asked for before M25 was delivered: the same
# rounds and controls from a worktree at the fix's commit, into a LAB and an OUT of their own
CONTROL_EVERY=2 CONTROL_SECS=200 LAB=target/lab/m25-exit/rounds-423 OUT=shoal-spike-scan/results/m25-exit/rounds-423 \
    BUILD=<wt> sh shoal-spike-scan/results/m23-lab.sh start
# aggregates pushed to the shards (F156): a page answered as an aggregate's partial, its count and terms in its frame
# and no body; the frames, the fold, a hostile node's partial and SHQL's `SCAN COUNT(*), SUM(f) ... FROM` in shoal-proto;
# `#[shoal(aggregate)]` moving no fingerprint; raw-socket rows of every refusal, a client that reads nothing and a
# connection not granted aggregates; the client's totals resident, archived, overlaid, split, resumed and beside another
# principal's scan; a cluster's every row once, a copy killed under a page, and wire 20's gate; and the bench's
# `--scan-path count`. `faults::refuse_walk_tablet_after` refuses a tablet's copy after some of its checks
cargo test -p shoal-proto --lib -- aggregates frame_tests parser::tests::a_scan_names_its_aggregates \
    parser::tests::an_aggregate_list_that_cannot_be_read_says_where
cargo test -p shoal --test fingerprint marking_a_field_to_aggregate_moves_no_fingerprint
cargo test -p shoal --test scan_aggregates
cargo test -p shoal --test scan_frames -- aggregate an_empty_answer_holds_its_place
cargo test -p shoal --test scans -- an_aggregate_is_held_to_its_principals_share shql_aggregates
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_aggregate aggregates_are_answered_only_once
cargo test -p bench-dataset --test scans a_clients_scan_is_driven_and_recorded_a_page_at_a_time
SHOAL_AGGREGATE_DIR=/optane/f156 taskset -c 12-15 cargo test --release -p shoal --test scan_aggregates -- --ignored \
    --nocapture what_an_aggregate_costs_beside_a_scan_of_rows
# a tablet's walk that stops at its own bound reads on in the same page (Resolved #429), its progress moved first, so a
# later walk's refusal ends the page at the last key it covered; and an answer with no body holds its connection's place
# until it is written (Resolved #430)
cargo test -p shoal --test scan_rows -- a_filtered_page_reads_its_tablet_to_its_work a_later_walk_refused
# and F156 on the lab (2026-11-17): Big's rounds side against side on M23's harness, a scan of rows through client pages
# (A, `--scan-path pages`) against a count of the same (B, `--scan-path count`), one worktree at the commit, eight
# side-rounds ABBA twice, run from copies of the scripts in a unit of its own (sudo systemd-run, RefuseManualStop)
sh target/lab/f156-lab/run/chain.sh
python3 -I shoal-spike-scan/results/ab-report.py big shoal-spike-scan/results/f156-lab/big/m23
# a scan's cpu by its part (F157): a future's own cpu read across its polls alone (`PolledCpu`, `CountedCpu`), a page's
# merge and wave readers and a scan page's task counted as each class's `merge_cpu_ns` and `task_cpu_ns`; and X42's
# measurement, which settled Q37 on the shards (a page's task 3 to 11% of a scan's cost to them): each part's cpu a row
# beside every shard thread's time on its cpu, resident and archived, four ways
cargo test -p shoal-core --lib step_clock
cargo test -p shoal-proto --lib a_pages_own_cpu_is_its_shards_summed
cargo test -p shoal --test scans a_scans_pages_count_their_merges_and_tasks_own_cpu
# and since Resolved #375 each poll's wall too, read where its cpu always was: a class's `polls` counts, by part (`merges`,
# `readers`, `tasks`), the polls past 100 µs, 1 ms and 10 ms and the longest; `faults::stretch_page_polls` lengthens a
# merge's or a reader's poll, process wide, so the row is in scan_encodes' serial binary
cargo test -p shoal-proto --lib a_pages_long_polls_are_counted_by_the_wall
cargo test -p shoal --test scan_encodes a_pages_long_polls_off_its_loop_are_counted
SHOAL_SCAN_CPU_DIR=/optane/f157 taskset -c 12-15 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture \
    where_a_scans_cpu_lands
# a bucket's listing (M26: F158, F159): a scan page of kind 2 naming a bucket's id, admitted by `scan` on the bucket, its
# fingerprint its `ObjectMeta` table's mixed with `LISTING_LAYOUT`, read by fields records and answered in entries of kind 4
# (`ListedObject`), a cluster's past wire 21; `client.bucket::<M>().list()` and `Shoal::listing(id)`. The entry, the frames and
# the reader in shoal-proto, the node's rows and the client's against a node in process, the client half with no engine, and
# the ignored timing, which sets resident rows captured as their fields beside whole (`faults::capture_resident_whole`)
cargo test -p shoal-proto --lib -- listing a_listings_page_takes_no_spec a_nodes_listings_are_its_shards_summed
cargo test -p shoal --test listings
cargo test -p shoal-client-check --test client_half a_client_lists_a_bucket
SHOAL_LISTING_DIR=/optane/f158 taskset -c 12-15 cargo test --release -p shoal --test listings -- --ignored --nocapture \
    what_a_listing_costs_an_entry
# and a cluster's listing of Reels: S3's promise at `Quorum` beside a writer, the wire 21 gate, a copy killed under a page
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_quorum_listing a_cluster_answers_no_listing a_listing_survives
# and SHQL's `LIST <Bucket> [LIMIT n]` (F160), which shoalctl's query tab pages through as it pages a `SCAN`
cargo test -p shoal-proto --lib a_list_names_its_bucket_and_limit
cargo test -p shoal --test listings shql_list_lists_a_bucket_as_text
# and the bench's list kind (F161): `--list-buckets` arms `list/{Bucket}` of whole listings through a client's pages, the
# `scan` event listing a bucket `--event-table` names, the bucket's dataset objects put first; a spec naming none keeps
# its digest
cargo test -p shoal-loadgen --lib a_spec_naming_no_listing_keeps_its_digest
cargo test -p bench-dataset --test scans a_list_kind_drives_a_buckets_listing
cargo test -p bench-dataset --test objects a_listing_run_writes_a_capture
# M26's exit on the lab (2026-11-18): the reference cell beside a listing of a bucket of inline objects and of one of
# striped objects on a side cluster `m26` (shoal-spike-scan's ListLab, its `m26-node` and `m26`), each listed alone, four
# rounds, a pool device a host made for the run and removed after it; the tmdb node, timers and governors held and put
# back. Its worktree is target/lab/m26-exit/wt, its glommio, openraft and base2histogram linked beside it. The record is
# docs/src/future-work/scans/m26-exit.md, the predictions shoal-spike-scan/results/m26-exit/predictions.md
sh shoal-spike-scan/results/m26-exit-lab.sh snapshot && sh shoal-spike-scan/results/m26-exit-lab.sh build \
    && sh shoal-spike-scan/results/m26-exit-lab.sh data && sh shoal-spike-scan/results/m26-exit-lab.sh check
QUICK=1 sh shoal-spike-scan/results/m26-exit-lab.sh start   # one round, short arms, a tenth of each bucket
sh shoal-spike-scan/results/m26-exit-lab.sh start           # then status, stop, fetch, verify
python3 -I shoal-spike-scan/results/m26-exit-report.py shoal-spike-scan/results/m26-exit/captures > shoal-spike-scan/results/m26-exit/report.md
# a declared order in the schema (F163, M27): `#[shoal(partition, place)]`, `order`/`order = desc`, `cover` and a table's
# `spread = N`, each rule refused by name with its span (a sorted or ephemeral table among them); a declared identity is
# its placement's tablet over its whole key's hash. The encodings held to their values' order, the derive's rules, the
# identity frozen, each entry live and archived, an ordered scan's bounds, and all of it in a client with no engine
cargo test -p shoal-proto --lib -- ordered_key cover:: shared::order::
cargo test -p shoal-derive
cargo test -p shoal --test declared_order
cargo test -p shoal-client-check
# a standalone start hands every intent log a crash left rotated to the compactor at its own generation, in order, and never
# removes one itself (Resolved #435): a child killed with its rows logged, its log renamed as a rotation's, then two starts
cargo test -p shoal --test persistent_unsorted_table a_replayed_inactive_log_survives_the_next_restart
# the order index kept at apply (F164): a declared table's rows and entries changed in one apply, standalone and on every
# copy, a collision refused `KeyCollision` and its frame kept out of every archive, a row or update past an entry's bound
# refused `OrderEntry`, jobs committing the index before they mark anything evictable, merges on a task of their own, and
# a declared group never checkpointing past its applied index. `ReplicationVerb::OrderCheck` (the fixture's
# `ORDER_CHECK <table>`, a cluster built `.schema("ordered")` to serve `OrderDb`) holds a shard's index to its rows; the
# collision row's pair of keys was found once by the ignored search and frozen. **A merge puts and removes its partitions'
# entries at its generation and commits them before its archives are synced and its map repointed** (Resolved #436: after,
# a replayed delete finds no row to name its entry), reading the old copy of every partition it deletes; every applied
# write puts its entry, and a refusal's repeat is excluded as the refusal was. The crash point `merge_synced` dies past a
# merge's sync
cargo test -p shoal --test ordered_index
cargo test --release -p shoal --test ordered_index a_search_for_two_colliding_days -- --ignored --nocapture
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_declared_tables_copies_keep_their_indexes_at_apply
# the order index carried with its tablet's data (F165): an install and a drop make their tablets' entries again from what
# the archives hold (a reconcile: every map committed, the difference put and removed at generation zero, committed), a
# start makes a marked tablet's or a lost or unreadable index's entries again before its logs replay, a rehome removes
# every index for its start to make again, and a scrub's cut holds a copy's index to its rows, a mismatch counted
# (`OrderStats::mismatches`) and its tablets marked for the next start. **A path that changes a tablet's archives without
# applying its writes marks the tablet durably first and clears it only once its entries are committed**, and a reconcile
# holds its tablets' writes back. `ORDER_STRAY <table> <tablet>` puts a stray entry, `ORDER_STATS <table>` reads figures
cargo test -p shoal-core --lib -- order_index::pending order_index::tests::a_reconcile order_index::tests::a_tablets_marks \
    order_index::tests::a_snapshot
cargo test -p shoal --test ordered_index -- an_index_lost_or_unreadable a_rehome_makes_every_index
cargo test -p shoal --test cluster_fixture -- --test-threads 6 the_index_is_carried_by_an_install_a_drop_and_a_scrub
# an ordered page on the shard (F166): a scan page of target kind 3 naming a declared table and one tablet, its spec an
# `OrderedSpec` (bounds, encodings of the tablet, and a row spec for whole rows), answered in entries (chunk kind 5,
# `GetRows<OrderedEntry>`, a group an entry) or whole rows in the index's order, each partition walked alone (O197); its
# position the last encoding it covered. The entry, the spec and the layout pinned, the frame's rules, the client's
# readers (`OrderedPage::read`, `RowsPage::read_ordered`), and the pages raw against a node in process
cargo test -p shoal-proto --lib -- shared::ordered:: scan::ordered:: an_ordered_page_reads_one_tablets_range
cargo test -p shoal --test ordered_pages
# a client's ordered scan (F167): `client.ordered(ReadingScan::under(..))` and `client.ordered_rows(scan.rows())`, a scan
# of each tablet the value spreads over through the scan driver, merged by encoding with every tablet not finished holding
# its next in hand; its checkpoint a token of kind 3 whose cursors hold each tablet's bytes and the last encoding's rest
cargo test -p shoal --test ordered_scans
# and SHQL's ordered SCAN (F169), `SCAN <table> UNDER <placement> [FROM ..] [TO ..] [ROWS] [LIMIT n]`: parsed into
# `ParsedScan::ordered`, bound by the row derive's `OrderedTable::shql_bind` through `ShoalUnsortedTable::shql_ordered`
# (refusing an undeclared table) and `QuerySupport::parse_ordered`, read by `Shoal::ordered_text`; shoalctl pages it
cargo test -p shoal-proto --lib an_ordered_scan
cargo test -p shoal --test ordered_scans shql_scan_under
# M27's review (Resolved #436 to #440, #442): a page's removals are its work, a spread's pages of entries share 16 MiB, and
# SHQL's edges; ~~a key refused as a collision is still answered as the other by a get, an update or a delete (item 441)~~
cargo test -p shoal --test ordered_pages a_page_passing_over_removals_is_held_to_its_work
cargo test -p shoal --test declared_order
cargo test -p shoal-client --lib a_spreads_tablets_share_their_pages
# and a key refused as a collision held to its own key by every other query (Resolved #441): a declared table's get,
# exists, update and delete name the key's order encoding beside its identity (`KeyNames`, `KeyEncodings` kept by
# identity), every read and apply holds the partition's live row to it (`MaybeLoaded::is_named`), a write of another
# key's row refused `KeyCollision` and its frame excluded; an undeclared table's names are `()`, its queries' and
# intents' bytes frozen, and `DECLARED_LAYOUT_VERSION` moves a declared row's fingerprint alone
cargo test -p shoal --test ordered_index a_key_refused_as_a_collision_reaches_no_other_keys_row
cargo test -p shoal --test declared_order a_key_is_named_as_its_row_encodes_it
cargo test -p shoal --test fingerprint a_declared_tables_fingerprint_is_frozen_at_its_layout_version
cargo test -p shoal-proto --lib key_names
cargo test -p shoal-core --lib undeclared_queries_and_intents_archive_to_frozen_bytes
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_declared_tables_copies_keep_their_indexes_at_apply
# and what M27's exit found (Resolved #443, #444): an ordered page's index reads paced by the device its table's maps lie
# on, never its archives', the archives on a second device (`/dev/shm` unless SHOAL_SECOND_DEVICE_DIR names one; the row
# skips by name without one), and a page of whole rows its device holds back ending short past a second; ~~item 445, a
# scan's reads of its map paced by its archives' device, is the same mistake left open~~ and a scan's reads of its map
# paced by the device the map lies on too, a second pace a page keeps where it is another than its archives' (Resolved
# #445, `PendingWalk::map_pace_beside`)
cargo test -p shoal --test ordered_pages -- an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on \
    an_ordered_page_its_device_holds_back_ends_short
cargo test -p shoal --test tablet_walk a_scans_map_reads_are_paced_by_the_device_the_map_lies_on
# and one principal's scans past a shard's places served in turn (Resolved #446): a scan, known by the identity its pages
# carry, gives a free place way to another of its principal's waiting with no more places, F148's share a level down, a
# shed for it counted as `shed_turn`; the share's model, and six ordered scans of whole rows over one place a shard
cargo test -p shoal-core --lib scan_shares
cargo test -p shoal --test ordered_pages scans_past_a_shards_places_are_served_in_turn
# and a scan's turn held only once it asked again since it was first shed (Resolved #463): a scan shed once and gone holds
# none, so a principal asking each page under a new scan's identity is never shed by its own earlier asks; the share's
# model, one-page scans each a new scan beside a driven one on one place, and #405's row asking again under one scan
cargo test -p shoal-core --lib scan_shares::tests::a_scan_shed_once_and_gone_holds_no_turn
cargo test -p shoal --test scans a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again
cargo test -p shoal --test cluster_fixture -- --test-threads 6 one_principals_waits_never_take_every_waiting_place
# and what a device's scans teach it (Resolved #449): every scan read charged to its pace and taught by the whole blocks
# it touches, each the larger of its map's alignment and 4 KiB (`DEVICE_BLOCK`), a wave's second of pace counted in
# them, and an ordered page's index reads holding places among its device's scan reads (`RangeRead::read_through`).
# The lone-records row needs a second device, as item 443's does
cargo test -p shoal-core --lib a_read_teaches_the_whole_pages_its_device_read
cargo test -p shoal --test ordered_pages -- a_lone_small_records_read_teaches_its_device_the_block_it_read \
    an_ordered_pages_index_reads_take_a_place_and_teach_their_device
# and an order index's merges beside its commits (Resolved #447): the lowest level that has four adjacent runs merges
# its oldest four, so a commit landing under a merge strands no run and levels never fall; ~~item 448, one merge at a
# time letting commits pile up past a manifest's 256 runs behind a large one, is open~~
cargo test -p shoal-core --lib -- order_index::merge::tests::commits_landing_during_a_merge_strand_no_run \
    order_index::tests::a_commit_during_a_merge_strands_no_run
# and merges of different levels at once (Resolved #448): one a level, a level a merge reads passed over whole, each a
# task of its own (`OrderIndex::start_merges`, `end_merges`), its stretch reserved and given back on every way out; a
# commit at a full manifest merges or waits for one before it seals anything (`hold_for_room`), and goes on when
# nothing can lower its runs. A test's gate holds a merge of a level before its install (`gate_merges`)
cargo test -p shoal-core --lib -- order_index::merge::tests::one_merge_a_level_holds_the_runs_down \
    order_index::tests::a_commit_under_a_large_merge order_index::tests::a_commit_past_a_full_manifest \
    order_index::tests::a_commit_with_nothing_to_merge order_index::tests::a_merge_dropped_or_failed \
    order_index::tests::merges_of_two_levels_run_at_once
# and an ordered page of whole rows walks a step of its index's partitions at once (O197): a walk of named keys
# (`NamedKeys`, at most 256, riding `WalkCall` beside a position), each looked up alone in its tablet's map and in its
# archive map's index (`PagedIndex::scan_points`, a run's filter asked first), merged in the order they were named
# (`walk_before`) so a page stopped part way covered a prefix of its step; a chunk shed inside its rows ends the page at
# the last whole partition's entry. The shed row is its own binary, since `faults::shed_row_chunk` is process wide, and
# the timing is ignored: `SHOAL_ORDERED_DIR` names its storage, `DAYS` and `ROUNDS` its size, and `SENSORS` and `NOTE`
# scatter the read sensor's records day-major over 4 KiB rows, as M27's exit's layouts did
cargo test -p shoal-core --lib -- named_keys a_named_walk a_scan_of_points a_walk_of_named_keys
cargo test -p shoal --test ordered_pages -- an_ordered_page_of_whole_rows_walks_a_step_at_once \
    an_ordered_page_ending_inside_a_step_hands_out_each_row_once
cargo test -p shoal --test ordered_page_sheds
SHOAL_ORDERED_DIR=/optane/o197 taskset -c 12-15 cargo test --release -p shoal --test ordered_pages -- --ignored \
    --nocapture what_an_ordered_page_of_whole_rows_costs
# and the bench's ordered kind (F168): `--order-tables <Table>` arms `order/{Table}[/rows][/c{n}]/none` of ordered scans of
# one placement value after another, drawn from the preload's rows (`DatasetRow::placement_clause`, `ShqlLiteral`,
# `TableSource::placements`), `--order-rows` for whole rows; the `scan` event reads a declared table in order. bench-dataset's
# declared `Reading` loads from `dataset-ordered/`
cargo test -p shoal-loadgen --lib a_spec_naming_no_ordered_table_keeps_its_digest
cargo test -p bench-dataset --test scans an_order_kind_reads_placement_values_in_order
cargo test -p bench-dataset --test objects an_ordered_run_writes_a_capture
cargo test -p shoal --test cluster_fixture -- --test-threads 6 an_ordered_scan a_cluster_answers_no_ordered_page
# since M27's exit the `scan` event reads a declared table's every placement value the preload wrote in turn
# (`ScanDriver::order_every_client`), its entries or, with `--order-rows` and an event table alone, its whole rows
# and since Resolved #451 an ordered read's pages are its tablets' own, each recorded under the member that answered it
# and whether it led, from the facts the client's ordered stream keeps once asked (`OrderedStream::keep_page_facts`),
# and no client page is given a hold, read, queue or pace, which its answer does not carry (`PageFigures::times`)
cargo test -p bench-dataset --test stats -- a_clusters
cargo test -p shoal --test ordered_scans an_ordered_scan_keeps_each_tablets_pages_facts_once_asked
cargo test -p shoal-loadgen --lib a_page_with_no_times_is_given_none
# an ordered page of entries one page of its node's scan class, and each hold of its core by a step of its index a step of a
# kind of its own, `indexes`, timed a poll at a time (`StepPolls`, Resolved #450): its own binary, since a row stretches the
# index's steps through `faults::stretch_steps`, which is process wide; the ignored timing reads a sensor's 50,000 entries
# resident and after a restart, its storage where SHOAL_ORDERED_DIR names
cargo test -p shoal --test ordered_steps
cargo test -p shoal-core --lib -- each_poll_of_a_future_is_a_step a_nodes_scan_steps_are_kept_by_shard
cargo test -p shoal-proto --lib -- an_index_step_is_counted_beside_captures_and_encodes an_ordered_page_is_counted_by_its_end
SHOAL_ORDERED_DIR=/optane/i450 taskset -c 12-15 cargo test --release -p shoal --test ordered_steps -- --ignored --nocapture \
    what_an_index_step_costs
# and each chunk of an ordered page's entries placed in a step of its own after the core is offered up, its root serialized
# into a buffer reserved at its size and drawn once (Resolved #455): `faults::stretch_chunk_places` holds every placement as
# `stretch_steps` holds a step's range read, and no index step holds both
cargo test -p shoal --test ordered_steps a_chunks_placement_is_a_step_of_its_own
cargo test -p shoal-core --lib a_chunks_root_is_never_grown
# and a step's entries copied back to back into its chunk's buffers, kept from chunk to chunk, its root archived from
# there by shapes that archive as `OrderedEntry` and its `GetRows` do, and the page's place taken once a step with no
# clock read an entry (Resolved #461): a warmed step's hand-out asks the allocator for nothing, a warmed chunk its root alone
cargo test -p shoal-core --lib -- a_warmed_steps_hand_out_asks_the_allocator_for_nothing a_warmed_chunk_allocates_only_its_root
# and a range's copy of each delta map held to what it can answer, as many live entries as it hands back or removals as it
# passes over, and an ordered page's range read and chunks kept by its shard's thread from page to page (Resolved #462): a
# warmed range read asks the allocator for nothing, and a shard's next page takes its last page's buffers emptied
cargo test -p shoal-core --lib -- a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer \
    a_range_over_a_newer_maps_removals_answers_the_whole_range a_warmed_range_read_allocates_nothing \
    a_shards_next_ordered_page_takes_the_last_ones_buffers
# M27's exit on the lab (2026-11-22): X21's legs in process again on the product's index, its lab branch m27-exit-lab in
# target/lab/m27-exit/wt (never merged: spike.rs's switches, controls and poll figures, the `off` side leaving the index
# unopened, X21's driver on the product's ordered scan), made at the exit's commit by its apply script, sides placed, off
# and on; a side cluster `m27` of the reference cell beside an ordered read of every stream of SeriesLab's `Series`, its
# entries and its whole rows, and the ordered kind alone (`m27-node`, `m27`); and titan's A/B of the reference cell before
# M27 (a26fb208) and at its exit. The predictions are shoal-spike-scan/results/m27-exit/predictions.md, the record
# docs/src/future-work/scans/m27-exit.md
LAB=$PWD/target/lab/m27-exit SPIKE=$PWD/target/lab/m27-exit/wt OUT=shoal-spike-scan/results/m27-exit HDIR=/var/tmp/m27-exit \
    SIDES="placed off on" TIMED_SIDES=on sh shoal-spike-scan/results/x21-lab.sh start-host europa   # and titan at once
sh shoal-spike-scan/results/m27-exit-lab.sh snapshot && sh shoal-spike-scan/results/m27-exit-lab.sh build \
    && sh shoal-spike-scan/results/m27-exit-lab.sh data && sh shoal-spike-scan/results/m27-exit-lab.sh check
QUICK=1 sh shoal-spike-scan/results/m27-exit-lab.sh start   # one round, short arms; then start, status, fetch, verify
# a round's `fresh` step restarts every node and reads the ordered kind alone again, so each device's scan cost a byte is
# its own scans' and not what the rows' walks taught it (item 449); the report sets each node's learned cost, its
# device's scan busy time and its pages' waits beside every capture
python3 -I shoal-spike-scan/results/m27-exit-report.py shoal-spike-scan/results/m27-exit/captures > shoal-spike-scan/results/m27-exit/side-report.md
# and one pages layout again (PAGE_LAYOUTS names layouts by their place, 0 day ssd; PAGE_ROUNDS), as the SSD layout was
# on Resolved #447's fix, into an OUT and an HDIR of its own
LEGS=pages PAGE_LAYOUTS=0 LAB=$PWD/target/lab/m27-exit SPIKE=$PWD/target/lab/m27-exit/wt OUT=target/lab/m27-exit/pages-ssd \
    HDIR=/var/tmp/m27-exit-pages3 sh shoal-spike-scan/results/x21-lab.sh start-host europa   # and titan
# and M27's exit again, on its fixes (2026-11-27): every leg of the first run on one commit, the lab branch
# m27-exit-again-lab in target/lab/m27-again/wt (never merged: the first run's two lab commits, the merge hook in each
# merge's own task since Resolved #448, every timed future keeping its own phase), the side cluster from a clean worktree
# at the commit, and titan's A/B of the reference cell at the first exit's last commit (eb629510) against it. The reports
# read this run beside the first's: x21-report.py's --before takes a comma's list of the first run's folders, and
# m27-exit-report.py's --again reads each member's scan busy time, the pages by member and the steps by kind. The
# predictions are shoal-spike-scan/results/m27-exit-again/predictions.md, the record docs/src/future-work/scans/m27-exit-again.md
LAB=$PWD/target/lab/m27-again SPIKE=$PWD/target/lab/m27-again/wt OUT=../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again \
    HDIR=/var/tmp/m27-again SIDES="placed off on" TIMED_SIDES=on sh shoal-spike-scan/results/x21-lab.sh start-host europa   # and titan
LAB=$PWD/target/lab/m27-again/side BUILD=$PWD/target/lab/m27-again/side/wt DATASET=$PWD/target/lab/m27-exit/side/dataset \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again sh shoal-spike-scan/results/m27-exit-lab.sh start   # once both hosts are done
ssh titan 'sudo systemd-run --unit=m27-again-ab --collect -p User=$(id -un) -p LimitNOFILE=524288 --setenv=DIR=/var/tmp/m27-again-ab sh -c "sh /var/tmp/m27-again-ab/host.sh > /var/tmp/m27-again-ab/host.log 2>&1"'
python3 -I shoal-spike-scan/results/x21-report.py report ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/x21 \
    --before ../shoal-benchmarks/shoal-spike-scan/results/m27-exit/x21,../shoal-benchmarks/shoal-spike-scan/results/m27-exit/pages-ssd/x21 \
    > shoal-spike-scan/results/m27-exit-again/report.md
python3 -I shoal-spike-scan/results/m27-exit-report.py ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures --again \
    --before ../shoal-benchmarks/shoal-spike-scan/results/m27-exit/captures > shoal-spike-scan/results/m27-exit-again/side-report.md
python3 -I shoal-spike-scan/results/m24-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/ab/runs \
    > shoal-spike-scan/results/m27-exit-again/ab/report.md
# another store's S3 endpoints through the same object driver (F94): the endpoint trait, the SigV4
# signer held to AWS's documented example and to botocore's own signer
# (shoal-spike/results/stores-sigv4-vectors.py), the S3 endpoint against a store in memory, and
# `shoaladm bench s3` end to end against it. Both crates' `s3` feature is off by default, so no
# schema's admin program compiles an HTTP client; it adds no package to the lockfile
cargo test -p shoal-loadgen --features s3
cargo test -p shoaladm --features s3 --lib bench::
cargo tree -p shoal-loadgen --features s3 | grep -c glommio     # 0
# an object arm's gets and stats at the spec's `--read-level` (F95), the read back at the default:
# the driver's levels, gets and stats at One against a node in process, and S3 refusing a level
cargo test -p shoal-loadgen --lib arms_read_at_the_drivers_level
cargo test -p bench-dataset --test objects object_reads_at_one
# Shoal beside Ceph, MinIO, RustFS and SeaweedFS on the lab (docs/src/object-storage/store-comparison.md):
# every store deployed fresh on the same devices and driven by the same spec, Shoal first and last
# in each redundancy group. A leg runs in a user unit from a clean worktree of the commit, with
# shoaladm (--features s3) and tmdb-dataset (znver1, target/deploy) built in it; `fetch` slims its
# captures into shoal-spike/results/stores/<leg>/. ssd is about 17 h, loop 7 h and hdd 16 h; the
# tmdb node is stopped for a leg. Never point it at the tmdb cluster's roots or devices
sh shoal-spike/results/stores-lab.sh snapshot && sh shoal-spike/results/stores-lab.sh stage
sh shoal-spike/results/stores-lab.sh devices ssd                 # and ceph-tools, once
ALLOW_DIRTY=1 ADM=target/release/shoaladm sh shoal-spike/results/stores-lab.sh capture ssd minio ec21   # one store, quickly
WT=target/lab/stores/wt sh shoal-spike/results/stores-lab.sh start ssd    # then status, fetch ssd
# Shoal's settle between arms reads every device's chunk bytes until they hold steady (item 301), with the
# repository's own target/deploy loader (`reclaim wait --steady`), so build it at HEAD before a leg or an A/B
# a leg ends early by `stop`, never `systemctl stop`: the script's trap, which puts the hosts back,
# runs only once the bench it waits on exits, and `stop` interrupts that bench. RESUME=1 keeps every
# capture that finished, in its place in the order, and runs the rest. Since item 306 a leg's unit
# refuses a manual stop and a restart outright (needrestart restarted one after an unattended upgrade:
# its bench was killed with no trap, and the run started again discarded the devices under the
# cluster it left), a hold keeps the upgrades' timers off, and nothing is made fresh while a host
# mounts it or runs a cluster the bench made. A chain of runs in a unit of its own takes
# `-p RefuseManualStop=yes` too
sh shoal-spike/results/stores-lab.sh stop ssd && RESUME=1 WT=target/lab/stores/wt sh shoal-spike/results/stores-lab.sh start ssd
# the script's guards, each against scratch devices on europa (sudo; never beside a leg); an older
# copy of the script fails them. GUARDS_WT names a clean worktree for the before and after's check
GUARDS_WT=<clean worktree> sh shoal-spike/results/stores-lab-guards.sh [<copy of stores-lab.sh>]
sh shoal-spike/results/stores-lab.sh devices-down ssd && sh shoal-spike/results/stores-lab.sh verify
# an optimization it filed, Shoal alone before and after (store-optimizations.md): each side a clean
# worktree at its commit with tmdb-dataset built in it (znver1, target/deploy), captured in AB_ORDER on
# devices made fresh, about 37 minutes a capture of ten arms. AB_<side>_FLAGS, _INLINE, _DELAY, _LEASE,
# _MARGIN, _CACHE, _PLAIN and _MEMORY move a side's read level, inline threshold, WAL commit delay, lease
# reads, read margin on disks, cache of read units, plaintext peer lanes or node memory, and _SYSCTL every
# host's kernel settings for its captures, each put back after it (O131). A tag whose capture is there
# already is refused unless AB_OVERWRITE=1 (item 306). Several in a row run as one unit, from a
# copy of the script; never build on europa while one runs. The report prints each arm's sides, the
# ratio, whether the ranges are disjoint and the device bytes a byte; --beside sets each side beside
# the comparison's own captures of other stores, which ran on another day: a guide, never a verdict
AB_before=<wt> AB_after=<wt> AB_ORDER="before after after before" FLAGS="<spec and arms>" \
    sh shoal-spike/results/stores-lab.sh ab-start ssd rep3 <tag>
ADM=target/release/shoaladm sh shoal-spike/results/stores-lab.sh ab-fetch <tag>
python3 -I shoal-spike/results/stores-ab-report.py shoal-spike/results/stores-ab/<tag> \
    --beside shoal-spike/results/stores/ssd ceph-rep3,seaweedfs-rep3
# each node's threads beside an arm of the loop leg, whose nodes are all europa's (O104's diagnosis):
# every active task sampled, never with -C, which filters threads by their own names, and read against
# each run's measured window; and a perf report of some threads' symbols sorted by kind of work
S_TIME_FORMAT=ISO TZ=UTC taskset -c 0,16 pidstat -h -t -u 1 > <samples> &
python3 -I shoal-spike/results/stores-ab-threads.py <samples> <date> target/lab/stores/captures/loop/<capture>
python3 -I shoal-spike/results/stores-ab-perf.py <perf report --comms <threads> --sort dso,symbol --stdio, in a file>
# and the cpu-seconds each GiB an arm moved cost the nodes, their object executors and their shards,
# two sides beside each other from the same samples (F103's plaintext lanes against TLS)
python3 -I shoal-spike/results/stores-ab-cpu.py <samples> <date> <slim dir> target/lab/stores/captures/loop <tag> <side> <side>
# every bench connection's kernel state and each host's TCP counters each second beside an A/B
# (O131's diagnosis): a sampler a host into a samples dir of its own, then each arm's retransmissions
# and loss probes by kind of connection, and its senders idle past their RTO with their windows
ssh titan sh -s -- 1 <deadline, unix seconds> 12500 12501 12502 < shoal-spike/results/stores-sample.sh > <samples>/titan.log &
python3 -I shoal-spike/results/stores-ab-sockets.py <samples> target/lab/stores/captures/ssd/<capture>...
python3 -I shoal-spike/results/stores-ab-idle.py <samples> put100/s64k/c1/ target/lab/stores/captures/ssd/<capture>...
# the comparison's charts and tables, a fixed set of fragments the page includes, drawn from the
# slim captures under ../shoal-benchmarks/shoal-spike/results/stores/; --check, and `cargo test -p shoal-bench --test
# store_comparison`, refuse a stale fragment or a page that includes another set; without the sibling repository
# render-stores refuses by name and the test skips
cargo run -p shoal-bench --release -- render-stores
cargo run -p shoal-bench --release -- render-stores --check
# the whole path against a node in process, nothing schema specific in it, and a real profile build.
# its `stats` test starts a cluster of one node and holds every metric of the stats view that
# says it moves (`Metric::under_load`) to a real run (F67)
cargo test -p bench-dataset
cargo test -p bench-dataset --test profile_build -- --ignored
```

## Benchmarking

**A schema's own workload on its own cluster is `shoaladm bench`** ([F66](docs/src/features/dataset-benchmarks.md)),
above under the build commands; it is meant to replace `shoal-bench`, which stays until it is
retired (`docs/src/appendix/todos.md#retiring-shoal-bench`). Everything else in this section is
`shoal-bench`, the workspace crate that runs the engine's benchmarks, stores the results with their
provenance, compares them, and generates the book's results page.

```bash
# capture a full run: micro + macro + hotpath + stages, into docs/perf/runs/
cargo run -p shoal-bench --release -- run --label <label>

# a subset while iterating, filtered the way `cargo test` filters tests
cargo run -p shoal-bench --release -- list get_key
cargo run -p shoal-bench --release -- run --label <label> --layer micro get_key

# the named groups, what each answers, and what a capture of it would cost
cargo run -p shoal-bench --release -- list --groups

# one question rather than the whole suite. --group combines with or, and intersects
# with --layer and the filters. it selects only: nothing runs concurrently, ever
cargo run -p shoal-bench --release -- run --label <label> --group conf/storage

# a whole capture at a fraction of the data, for checking a workload runs at all
cargo run -p shoal-bench --release -- run --label <label> --scale smoke --runs 2

# what workloads exist, and what each one isolates
./target/release/shoal-workload list

# compare against the frozen baseline and the trailing one, which is the default pair
cargo run -p shoal-bench --release -- compare <label>

# what has been captured, and whether it still describes the current code
cargo run -p shoal-bench --release -- status

# regenerate the results pages, or check that the committed ones are current
cargo run -p shoal-bench --release -- render
cargo run -p shoal-bench --release -- render --check

# the interactive explorer (F29). unlike `render`, this draws any number of captures on one chart,
# against either a swept fact or the capture timeline. a native window needs a display, so on a
# machine reached over ssh the second form is the one that works
cargo run -p shoal-bench --release -- explore
cargo run -p shoal-bench --release -- explore --serve      # http://127.0.0.1:8321
cargo run -p shoal-bench --release -- explore --index-only  # target/explore/index.json
```

`--serve` needs `wasm-bindgen` at **exactly** the version the lockfile resolved; it refuses to build
with the `cargo install` line to run rather than producing a bundle that fails in the browser. The
index is written to `target/explore/` and must never be committed - `gather` computes `Page::dirty`
from every uncommitted path outside `docs/src/performance/`, so a committed index would break
`render --check` permanently.

`docs/perf/baselines/B1-performance.json` is frozen and never overwritten — `promote` refuses it
with no override. `shoal.yml` is the benchmark config and is committed — changing it invalidates
the baseline. The benchmarks assume the CPU governor is `performance`. `run` refuses a dirty tree
unless given `--allow-dirty`, because a measurement of bytes that exist in no commit cannot be
located in history afterwards.

### Benchmark data lives in ../shoal-benchmarks

**Every capture, sample, log, host-change record and other file a lab run writes is kept in the sibling git repository
`../shoal-benchmarks`, at the path it would have here, and committed there**, never in this repository. So a run's
`shoal-spike-scan/results/x44/m23/m23-r1-big.json` is `../shoal-benchmarks/shoal-spike-scan/results/x44/m23/m23-r1-big.json`.
Decided with the user on 2026-11-27, once the results directories had reached 2.2 GB of this repository.

- **What stays here** is what a person writes: the lab scripts and reports' programs, and each run's markdown
  records (reports, predictions, READMEs). By extension that is `.md`, `.sh`, `.py`, `.bt`, `.c`, `.yml` and
  `.yaml`. Each `*/results/.gitignore` ignores everything else, so a data file is never committed here by accident.
- **Every lab script writes its data there by default.** Its `OUT`, or for the older scripts its `DATA`, names the
  sibling path; set `OUT` only to move a run elsewhere again.
  - A report a script writes into `OUT` lands beside its data.
  - The report a record quotes is copied back here at the same path and committed with the record.
- **Read a run's captures at the sibling path.** The command lines in this file name each run's results directory as
  this repository spells it, so a report over captures reads `../shoal-benchmarks/<that path>`, and its markdown
  output is written here at `<that path>`. A book page links a data file at its sibling path,
  `../shoal-benchmarks/...` past the climb to this repository's root; a data path a page names in prose keeps
  this repository's spelling and is read at the sibling path too.
- **One program reads data from there**: `shoal-bench render-stores` and its `store_comparison` test take the store
  comparison's slim captures from `../shoal-benchmarks/shoal-spike/results/stores` (`stores::RESULTS_DIR`). Without
  the sibling it refuses by name and the test skips. A generated fragment shows the commit each capture recorded, a
  hash from before the rewrite, which the map translates.
- **Commit the data in the sibling repository in the same session as the record here**, its message naming the
  shoal commit the record is in (`Shoal-Commit: <hash>`).
- **`docs/perf/runs/` and `docs/perf/baselines/` stay here.** They are shoal-bench's corpus and frozen baseline,
  which `render` reads to make the book's performance pages.
- **This repository's history was rewritten** on 2026-11-27 to drop the data from every commit (`git filter-repo`).
  - *What changed.* Every commit from the first that held data on, 2026-10-29's "feat(objects): object storage, buckets of objects on devices across nodes (F68 to F114)", on `ScanSupport`,
    `ObjectStore` and the lab branches, has a new hash. `main` and the other branches are unchanged.
  - *The map.* `../shoal-benchmarks/shoal-commit-map.txt` maps each old hash to its new one, and a cited hash in the
    docs was rewritten through it. A hash older than the rewrite, in a capture or a record, is translated there.
  - *reef still names old hashes.* Its service recorded six nodes' work records (start, pin, captures) and eight
    nodes' text before the rewrite, and has no command that rewrites a recorded hash. `../shoal-benchmarks/reef-pin-map.md`
    (and `.json`) lists every one with its new commit or tree, for fixing reef later. The checkout's
    `refs/reef/start/scans/*` already point at the new pins.

### Commit first, then capture

**A capture taken on a dirty tree is marked `uncommitted` in its provenance and stays that way
forever.** There is no fixing it up afterwards: the label records the commit it ran against, and if
that commit does not contain the bytes that were measured, the number can never be located in
history. So the order is always:

1. **Commit the change.** All of it — a capture against a half-committed tree is the same problem.
2. **Capture**, on a clean tree, with the `performance` governor.
3. **`render`**, and commit the regenerated pages under `docs/src/performance/` as a follow-up.

`--allow-dirty` exists for throwaway captures while iterating on a workload, never for one whose
numbers are going to be committed or quoted. A capture taken that way should be deleted from
`docs/perf/runs/` rather than left in the corpus, because everything in that directory appears on
the freshness table as though it were a real measurement.

### When a capture is needed

Not on every change. Take one when:

- **A workload was added, removed or changed.** Its own source fingerprint moved, so every existing
  capture is correctly reported as no longer describing it.
- **`shoal.yml`, the seed, or anything in `shoal-bench/src/workloads/` changed.** Same reason, and
  this includes adding a field to `ScaleFacts` or a row type to the shared schema — both change the
  fingerprint of *every* workload.
- **A change claims a performance effect.** `docs/src/appendix/optimizations.md` will not accept an
  entry as acted on until a benchmark exists that would show the difference, and names it.

Do **not** take one for a docs-only change, a renderer change, or a test-only change. For a renderer
change, `render` and `render --check` are the verification; the artifacts underneath are untouched.

### Before and after on the lab

**Benchmarks run on the lab nodes**, hyperion or titan (Zen1, 4 cores and 8 threads, no cargo),
since 2026-09-30. The committed captures and the frozen baseline came from another host, so a
lab number is an A/B, not a capture. Any change that adds work to a node's query path gets one,
before and after, and a figure that costs too much is sampled or moved behind a profiling
feature. The procedure is in `docs/src/performance/benchmarking.md#before-and-after-on-the-lab`,
and F65's page is the worked example:

1. **Commit the change.** Build `shoal-workload` at it and at the commit before it, each in a
   worktree beside the repo (glommio is a sibling path dependency), with
   `RUSTFLAGS="-C target-cpu=znver1"` and its own `CARGO_TARGET_DIR`, **one after the other**:
   glommio's build script runs liburing's `configure` in the shared checkout, and two builds at
   once corrupt its `compat.h`. `scp` both to the host.
2. **Use a scratch conf** under `target/lab/<feature>/`, sized for four cores: 2 shards,
   ~~`exclude_cores: [3]`~~ `exclude_cores: [0, 3]`, storage on `/opt/shoal`, tracing at `Warn`,
   no remote sink. The Zen1 hosts' SMT siblings are adjacent cpus (0-1, 2-3, 4-5, 6-7), so this
   puts the shards on cpus 2 and 4 and the client goes under `taskset -c 6,7`; the old layout put
   the client on a shard's other thread (Resolved #218).
3. **Prepare the host**:
   - `sudo systemctl stop shoal-tmdb` on it;
   - `sudo cpupower frequency-set -g performance`;
   - afterwards, restore `schedutil`, start the node, and check `status` shows 3 of 3.
4. **Run the sides back to back**, the first alternating by round, for four rounds or more, and
   wipe `/opt/shoal` before each run, from a shell whose locked memory is unlimited as a deployed
   node's is (`sudo prlimit --pid $$ --memlock=unlimited:unlimited`): under a login's 8 MiB no shard
   registers its buffers, and the log says so only as a warning. A difference is a result only when
   the two sides' run intervals are disjoint; repeat a suspicious one with more rounds. A run that
   syncs for more than about a minute on a 970 EVO crosses the drive's change of flush, about 0.8 ms
   to 2.8 (Resolved #351): keep every run short of it or warm each past it, and say which.
5. **Quote the numbers on the feature's page**, labelled by host, cpu and governor. Nothing goes
   into `docs/perf/runs/` unless the user asks for a lab corpus.

A full capture was **seventy-five minutes**, measured by `F20-conf` on 2026-08-22 — the first one
anybody timed. This file said four to five hours until then, and that figure was never a
measurement. [F22](docs/src/features/row-size-benchmarks.md) then added 165 macro arms, so the
projection is now **about two hours** — and that figure is a projection again, scaled from the
measured one by arm count, until somebody times a capture of the current set. While iterating, `--scale smoke --runs 2` runs the whole set at a hundredth of the
data and proves every workload still runs — which is what you want before spending the hour on the
real one. Budget twenty minutes for a macro-only smoke pass; the criterion layer is what makes a
full smoke run take longer than you expect.

The macro layer is four hundred and eleven **workloads** living in `shoal-bench/src/workloads/`,
each generating its own rows from `--seed` — there is no dataset to fetch
([F8](docs/src/features/purpose-built-workloads.md)). They come in three kinds and the differences
matter:

- **Isolating workloads** drive one path each, so a difference between two captures can be
  attributed to something. Eight of them are storage-free controls over ephemeral tables, each
  paired with a persistent workload it is read against
  ([F9](docs/src/features/ephemeral-tables.md)) — a pair differs in the storage engine and in
  nothing else, and each pair has a test asserting that, so a constant changed in one half has to
  change in the other.
- **The grid** is two hundred and twenty-nine workloads driving a *mixture* of reads and writes,
  swept across row width, read share, key distribution and load depth
  ([F17](docs/src/features/workload-grid.md), extended by
  [F22](docs/src/features/row-size-benchmarks.md)). It answers what a caller's workload costs. The
  width axis is sixteen widths against all four tables at three mixtures, plus a rung at each width
  with one query outstanding.
  **A regression is never attributed to a grid arm** — the grid says a mixture got slower, the
  isolating pairs say which half.
- **The cluster overhead arm** is one workload, `macro/cluster/overhead/nodes/1`: the grid's
  reference cell served by a server with a `cluster:` block ([F37](docs/src/features/node-identity-control-plane.md)).
  It is read beside `macro/grid/unsorted/r50/1024` and nowhere else; `--group cluster` selects the pair.
- **The replication arms** are three workloads ([F40](docs/src/features/replication.md)):
  `macro/cluster/overhead/nodes/3`, the reference mixture on three nodes of three shards
  replicating to nobody, and `macro/cluster/replication/{durable,volatile}`, the same placement
  at a factor of three on the persistent and the ephemeral table. They are read against each
  other and never against `nodes/1`, whose shard count they do not share. An arm asking for more
  copies than it places nodes is refused before a server starts.
- **The read arms** are seven workloads ([F41](docs/src/features/read-consistency.md)):
  `macro/cluster/reads/{one,barrier,session}`, one get at the reference depth on the replication
  arms' placement differing only in what the read asks for, and
  `macro/cluster/fanout/{get,filter,limit,empty}`, a six key get split over the same three nodes
  at a factor of one in four shapes. Every read arm's capture carries `cluster.reads` - the
  barrier and application waits apart from the round trip - and `empty` reads keys it never
  wrote on purpose (`Workload::expects_rows`). The cluster arms' port blocks are numbered among
  the cluster arms and stay under 32768; one numbered among every workload sat in the ephemeral
  range and lost its control port to a `TIME_WAIT`.
- **The failover arm** is one workload ([F42](docs/src/features/primary-failover.md)):
  `macro/cluster/failover/kill`, the durable replication cell driven for a fixed time by a
  client that does not retry, with node one killed a third of the way through and started
  again two thirds through by the harness (`Workload::fault`). Its capture carries
  `cluster.fault` - the marks, the client's first failure and recovery, three windows with a
  distribution each and a per second series - so the outage is never averaged into the run.
  Node zero is the driver's own process and is never the one killed.
- **The rebalance arms** are four workloads ([F46](docs/src/features/capacity-rebalancing.md)):
  `macro/cluster/rebalance/{add,decommission,remove,capacity_blocked}`, the kill arm's
  placement and mixture with a plan the control leader drives from a third of the way through -
  a `Rebalance` onto a spare, a `Decommission` onto it, an expiry after node one is killed for
  good (`FaultSpec::restart: false`) under a five second grace, and a `Decommission` with no
  spare that stays blocked by name. Each carries `cluster.rebalance` with `p99_ratio_permille`,
  the number M9b's two-times budget is judged on; the blocked arm's `outcome` is `unfinished`
  by construction.
- **The rehome arm** is one workload ([F47](docs/src/features/local-rehome.md)):
  `macro/rehome/shrink`, the `nodes/1` arm seeded at twelve executors and started again at
  eight (`ConfOverrides.restart_shards`, applied by the harness to the server that comes back),
  so the start between runs a rehome of four executors' files; its capture carries
  `cluster.rehome`, the pool's report with `millis` for the hold. It is read on its own, never
  against the reference cell: eight executors hosting twelve slots is another server.
- **The background arms** are two workloads ([F44](docs/src/features/repair.md),
  [F49](docs/src/features/backup-and-recovery.md)): `macro/cluster/background/repair`, the
  kill arm's placement and mixture with nothing killed and a `Repair` of the reference table
  in verify mode asked for a third of the way through (`Workload::background`), whose capture
  carries `cluster.background` - the marks, the groups, what the scrubs hashed and read, three
  windows and a per second series - so a scrub's cost to the foreground is `during` read
  against `before`; and `macro/cluster/background/backup`, the same with the wire version
  activated and a `Backup` of the table asked for instead, whose capture carries
  `cluster.backup` - the marks, the files' counts, bytes and records, the same windows and
  series. The backup's files go under the workload's own storage root, which the next run wipes.
- **The configuration sweep** is fifty-eight workloads under `macro/conf/`, each one the grid's
  reference cell `macro/grid/unsorted/r50/1024` with **exactly one field** of the server
  configuration moved ([F20](docs/src/features/configuration-sweeps.md)). It answers what a setting
  in `shoal.yml` is worth. Every sweep contains the value the committed `shoal.yml` resolves to, and
  a test fails if one stops bracketing it — so retuning that file is a test failure rather than a
  sweep that quietly stops covering the configuration everything else is measured under.

They are compiled into a second binary of that crate, `shoal-workload`, which the runner builds and
spawns; the runner half still builds with `--no-default-features` and no engine at all, which is
what lets a capture be judged while `shoal-core` will not compile. **A workload's identifier is the
key every comparison joins on, so renaming one orphans every capture taken before the rename.** Add
and deprecate instead — and **append**, never interleave: a workload's position in
`workload_ids::IDS` decides the TCP port a capture gives it. Adding a workload means one file, one
line in `workloads::all()`, one line in `workload_ids::IDS`, and a family in
`shoal-bench/src/render/family.rs` — a test fails if you forget any of the last three.

A full capture is about two hours and its macro layer is most of it, so **use a group**
rather than a prefix ([F21](docs/src/features/benchmark-groups.md)) when a question is narrower than
the whole set. `list --groups` prints the fourteen declared sets, what each answers, and what a
capture of it would cost — projected onto `FULL_MACRO_CAPTURE_SECS`, which is hand-maintained and
has not been re-measured since the macro layer grew by 165 arms, so every projection it prints is
currently low; `--group grid` is the grid alone, `--group
isolating` is everything that drives one path, `--group conf/storage` is the writer knobs. A group
**selects and never schedules** — a capture still runs one `shoal-workload` process at a time, and
must, because two servers at once share a page cache, a device queue and a set of cores. `--scale
smoke` runs anything at a hundredth of the data.

**Everything under `docs/src/performance/` except `benchmarking.md` and `baseline.md` is
generated** — never edit those pages by hand, run `shoal-bench render`, which writes all eleven or
none. Each page opens with four mandatory blocks (what it measures, how to read it, what would make
it wrong, what it cannot tell you) that come from its family
([F18](docs/src/features/results-pages.md)). See `docs/src/performance/benchmarking.md` for the
runbook, `docs/src/performance/baseline.md` for the frozen numbers and hardware, and
`docs/src/features/bench-runner.md` for how the tool is put together.

## Fixing a Bug

**Every bug fix updates the docs in `docs/src/`, in the same change as the code.** The reasoning
behind a fix is worth more than the fix, and a page that still describes the broken behaviour is
worse than no page. This is not optional and does not need to be asked for.

1. **Find the item.** Open `docs/src/appendix/known-issues.md` and locate the defect. Keep its
   number — numbers are shared between the known and resolved pages and are **never reused**, so a
   number appears on exactly one of them. A defect that is not filed yet gets the next free number.
2. **Reproduce before fixing.** Write the test first, run it against the unfixed tree, and keep the
   actual failure output. That output goes into the **Evidence** section, which always states
   whether the defect was established by reading the source or by reproducing it. A test written
   after the fix and assumed to cover it is not evidence.
3. **Fix it**, then move the item:
   - delete it from `known-issues.md` — or, if only part of it was fixed, leave the open remainder
     there and say so on both pages, as items 9, 20, and 24 do;
   - add a row to `docs/src/appendix/resolved-issues.md`;
   - write `docs/src/appendix/resolved/<slug>.md`.
4. **The resolved page always uses the same sections**, in this order: **Symptom, Cause, Evidence,
   The fix, Alternatives rejected, Invariants to uphold, Still open, Tests, Related.** Two of these
   carry most of the value. *Alternatives rejected* — a fix is only understandable next to what it
   is not. *Invariants to uphold* — this is the section someone reads before changing that code
   again, so state what the fix depends on, not what it does. The *Tests* table names what breaks
   if the fix is reverted, one row per test.
5. **Register the page** in `docs/src/SUMMARY.md`, in item-number order.
6. **Sweep the rest of the docs for anything the fix just made false.** `grep -rn "<feature>"
   docs/src` and read every hit. The pages that go stale most often are
   `tables/query-execution.md` (its Limitations list), `tables/table-types.md`,
   `tables/partitions.md`, `api/shql.md`, `api/derive-macros.md`, `appendix/glossary.md`,
   `appendix/todos.md`, `appendix/optimizations.md`, and `appendix/test-coverage.md`. Check the
   "Still open" sections of other resolved pages too — a follow-up one of them called for may be
   what you just did.
7. **File what you found on the way.** New defects go to `known-issues.md` at the next free number;
   performance findings go to `optimizations.md` as a new `O` number; work that is a missing
   feature rather than a defect goes to `todos.md`. An optimization you deliberately did not take
   is recorded, not dropped.
8. **Re-run and re-count.** `cargo check --workspace --all-targets` and `cargo test --workspace`,
   then update the baseline counts in the headers of `known-issues.md` and `test-coverage.md`, and
   the per-binary counts in `test-coverage.md`. Every test that failed and passed when run again
   goes on `docs/src/appendix/flaky-tests.md` with its message, in the same change.

Code style for the fix itself follows the rest of the repo: a docstring on every function, struct,
enum, and method, and an inline comment for each step inside them.

## Adding a Feature

**Every feature updates the docs in `docs/src/`, in the same change as the code.** A bug fix earns
a page when it had a wrong mental model behind it; a feature earns one when it introduces a model
that was not there before, because the next person to touch that code will reason from the model
rather than from the diff. This is not optional and does not need to be asked for.

1. **Find what it was filed as.** Most features are already described in
   `docs/src/appendix/todos.md`, often with a design sketch. Read it first — it is usually right
   about the hard part, and where it is wrong that is worth saying on the page you write.
2. **Take the next free `F` number.** They are shared across
   `docs/src/features/delivered-features.md` and never reused, the same rule issue and `O` numbers
   follow.
3. **Build it**, then write `docs/src/features/<slug>.md`. **The page always uses the same
   sections**, in this order: **Context, What it does, Design choices, Alternatives rejected,
   Limitations, Invariants to uphold, Performance, Tests, Related.** Three of these carry most of
   the value. *Alternatives rejected* — a design is only understandable next to what it is not.
   *Limitations* — the gap between what a feature looks like and what it does, written down rather
   than discovered. *Invariants to uphold* — what the feature depends on, not what it does. The
   *Tests* table names what breaks if the feature is reverted, one row per test.
4. **Add a row to `delivered-features.md`** and register the page in `docs/src/SUMMARY.md`, in
   `F` number order.
5. **Sweep the rest of the docs for anything the feature just made false.** `grep -rn "<feature>"
   docs/src` and read every hit. A feature makes *more* pages stale than a fix does, because it
   changes what the system can do rather than what it does correctly. The pages that go stale most
   often are `api/shql.md`, `api/derive-macros.md`, `tables/query-execution.md`,
   `tables/table-types.md`, `tables/partitions.md`, `appendix/glossary.md`, `introduction.md`, and
   `operations/shoalctl.md`. Check the "Still open" sections of the `resolved/` pages and the
   entries in `optimizations.md` too — a feature often closes one.
6. **Say so where the old claim was.** A rule the feature changed is struck through and kept with
   what replaced it, not deleted: `resolved/sort-keys.md` and `optimizations.md` both do this. A
   reader who learned the old rule needs to find out it moved.
7. **File what you found on the way**, the same way a fix does: `known-issues.md`,
   `optimizations.md`, `todos.md`. A piece of the feature you deliberately did not build is
   recorded in `todos.md` with the reason, not dropped.
8. **Re-run and re-count.** `cargo check --workspace --all-targets` and `cargo test --workspace`,
   then update the baseline counts in the headers of `known-issues.md` and `test-coverage.md`, and
   the per-binary counts in `test-coverage.md`. Every test that failed and passed when run again
   goes on `docs/src/appendix/flaky-tests.md` with its message, in the same change.

Code style is the same as for a fix.

## Planning Docs

**Every planning doc draws the order of its work** ~~as a mermaid diagram~~, in the same change that
writes the plan. A plan is a chapter or page that lays out work not yet done: prerequisites,
spikes, milestones. It ends with a page that draws all of it, so a reader can see what can start
now, what waits on what, and what is already done, without reading every page.
[What's left to do](docs/src/object-storage/whats-left-todo.md) is the worked example. **That page
ends with one diagram of the whole feature** (rule 11), however many diagrams of its parts come
before it.

**Since 2026-11-16 the scans plan is drawn in reef**, and a plan moved to reef follows *Plans in reef*
below; the plans not yet moved (object storage, volumes, filesystem) keep mermaid and *Plans still in
mermaid*. A plan moves whole, never box by box: `mdbook-reef import <its What's left to do> --out
<its dir>/plan --root <plan id>` begins it, and the scans plan's move is the example.

### Plans in reef

The `reef` skill (`.claude/skills/reef/`) has every key; these are the book's rules on top of it.
[Scans' What's left to do](docs/src/future-work/scans/whats-left-todo.md) is the worked example, its
nodes under `docs/src/future-work/scans/plan/`.

1. **Every piece of work is a node**: prerequisites, spikes, lab work, the questions each gate is
   closed by, the gates, each gate's steps and exit, the work beside the gates. A node is an entry
   in its group's `nodes:` list; a group is a file of its own under the plan's `plan/` with `group:`
   (a gate's steps, the work after a gate, a review's findings). Split work where only part of it
   waits on something.
2. **Ids are the book's numbers**, unique across every plan in the book: `F125`, `O146`, `X17`,
   `M23`, `Q38`, `I346` for item 346; work with no number gets a kebab id naming its gate
   (`m24-exit`). A title opens with its number (`F147 A scan's answers paced by its link`,
   `Item 350: ...`).
3. **`needs` lists only what directly requires it.** Naming a group needs all of it; never name a
   node's own group, nor an arrow a longer path implies. An order of building that is not a need is
   not an arrow.
4. **Mark what is done**: `status: done` on the node in the change that finishes the work, never on a
   group (a group's status, progress and "ready" are derived), and never delete a finished node.
   `in-progress` while it is built, `blocked` with the reason in its body.
5. **Mark what is optional**: `optional: true`, and `helps` (a dashed arrow) for what it feeds, the
   reason on the page that lists it. Optional work that feeds nothing goes in an "Optional, any
   time" group.
6. **Every node links its page** (`docs`, relative to its file): its feature page, its resolved page
   or its `known-issues.md` or `optimizations.md` entry, its spike's record, its milestone's or
   question's heading; work with no page of its own links the plan's section that says what it is.
   Groups too, the root group the chapter's overview and its What's left to do.
7. **A larger feature is drawn down to its steps**, a group of its steps, its exit and what is left
   before it closes. A decision that adds, moves or drops work changes the nodes in the same change
   that records it.
8. **Every bug and optimization found on the way is a node**, in the change that files it on
   `known-issues.md` or `optimizations.md`, in the group it blocks or builds on, or in "Found on the
   way, any time" when no gate waits on it; a defect plain, an unscheduled optimization optional.
   One that belongs to another plan's work is that plan's node. When it is fixed or applied it is
   `status: done`; it is never taken off.
9. **Each part of a What's left to do page is a view**: a ```` ```reef ```` fence with `focus =
   "<group>"`, or `root` with `expand`. The page ends with the whole plan, `root = "<plan id>"`, in a
   section of its own before *Keeping it current*, and SUMMARY.md registers a full-width page under
   it (`layout = "page"`) that every view names as its `page`. A view draws and never defines: a box
   is written once.
10. **Acceptance and figures as the skill says**: new work gets `acceptance` before its code, and
    measured figures go in `performance`, never invented.
11. **Check it.** `mdbook-reef check docs` after every plan edit and before committing: it fails on
    an unknown id, a cycle, a duplicate, and a doc link to a missing file or heading. `mdbook build
    docs` needs `mdbook-reef` on the PATH (`cargo install --path ../reef/crates/mdbook-reef`, or
    `PATH=../reef/target/debug:$PATH`). Look at a changed view rendered with `mdbook serve docs`, in
    the navy and the light theme.

### Plans still in mermaid

1. **Draw every piece of work, spikes included.** That means prerequisites, the lab or hardware
   a step needs fitted, each spike, the decisions or gates, and the milestones. Split a spike
   where only part of it waits on something, as X6's XFS leg and X12's rotational half are split.
2. **An arrow points from a piece of work to what requires it.** Work with no arrow between it is
   parallel and sits on one level. Draw an arrow only where no longer path already implies it,
   and say on the page where the full list of requirements lives.
3. **Keep the levels honest.** Mermaid's layout pulls a box with no inputs down beside the first
   thing it feeds, which reads as "later". Hold a box that can start now on the first level with
   the link's length: `X2 ---> Gate` spans two levels, and each extra dash is one more.
4. **Mark what is done.** A done box is green with a ✅ at the start of its label:
   `classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff` and
   `F69["✅ F69 Operation kinds"]:::done`. **Whoever finishes a piece of work turns its box green
   in the same change that finishes it**, the way a finished row on a prerequisites page gets
   its ✅ and its old text struck through.
5. **Mark what is optional.** An optional box says `(optional)` in its title and has a dashed
   border: `classDef optional stroke-dasharray: 5 5` and `:::optional`. Its arrows are dashed too
   (`-.->`), meaning *helps* rather than *requires*. Whether something is required or optional
   follows the same rule as prerequisites, and the reason is written on the page that lists it.
   Optional work that feeds nothing goes in a subgraph of its own, "Optional, any time".
6. **Keep it readable at book width.** A level wider than about six boxes does not fit a top to
   bottom diagram. Draw that part left to right (`flowchart LR`), or split the page into two
   diagrams at a gate both share, rather than let one shrink. Keep labels short and wrap them
   with `<br>`.
7. **Never put `#` in a label.** Mermaid reads `#…;` as an entity: write "Item 202", not "#202".
8. **Look at it rendered.** Run `mdbook build docs` and open the page in a browser. mdbook-mermaid
   renders the fences there (`docs/mermaid.min.js`), so it is the only place a fence that does
   not parse, or a layout that does not read, shows. Check the navy and the light theme; the
   done colour is chosen to read in both.
9. **A larger feature is drawn down to its steps.** A milestone or a feature built in several
   steps draws its steps, its exit and whatever is left before it closes, in the order they are
   done, on its plan's diagram page, as [Finishing M23](docs/src/future-work/scans/whats-left-todo.md#finishing-m23)
   ~~draws~~ drew M23's before the scans plan moved to reef. A step finished turns green as rule 4 says; a decision that adds, moves or drops
   work moves its box in the same change that records the decision.
10. **Every bug and optimization found on the way goes on that diagram**, and on the whole one, in
    the same change that files it on `known-issues.md` or `optimizations.md`, with its number (`Item 350: ...`,
    `O147 ...`), never `#`, by rule 7. It goes where it belongs: before the step or gate it blocks,
    after the gate it builds on or is scheduled after, or, when no gate waits on it and none is
    named, in a subgraph of its own, "Found on the way, any time". A defect is a plain box, since
    it is to be fixed; an optimization nobody has scheduled is optional, by rule 5. One that belongs
    to another plan's work goes on that plan's diagram. When it is fixed or applied its box turns
    green; it is never taken off.
11. **The whole feature in one diagram, at the end of its What's left to do page**, in a section of
    its own before *Keeping it current*, as [The whole plan](docs/src/future-work/scans/whats-left-todo.md#the-whole-plan)
    ~~is~~ was before the scans plan moved to reef. Every piece of work in the feature is on it, done or not: prerequisites, optional rows,
    spikes, the questions each gate is closed by, the gates, each gate's steps and exit, the work
    beside the gates, and everything found on the way. Every box of the page's other diagrams, and
    of any diagram elsewhere in the plan, is on it too, and a change to a box is made on both in the
    same change. It grows down, never sideways, so rule 6's split does not apply to it: draw it
    `flowchart TB`, and hold boxes with no order among them in a titled subgraph with
    `direction LR`, which mermaid stacks as one column. A subgraph keeps its own direction only
    while no box inside it links outside it, so link to the subgraph's id, not to its boxes.

## Architecture Overview

Shoal is a high-performance, distributed database with persistence, built on three crates:

### Crate Structure

Seven implementation crates plus a facade, a spike and a deployable example. The split is
[F15](docs/src/features/client-server-split.md) and the rule it enforces is simple: **nothing
outside `shoal-proto`, `shoal-client`, `shoal-core` and `shoal-derive` names any of them — callers
go through `shoal`.**

- **shoal-proto** - The wire format and everything both peers agree about: `shared/protocol/`
  (framing, handshake, auth frames), `shared/queries/` (including the SHQL parser),
  `shared/responses.rs`, `shared/traits.rs`, `shared/auth/` (SCRAM), `shared/tls.rs` (rustls
  config, no I/O), `client/errors.rs`, `stamps.rs`, and since F74 `shared/placement.rs` (the
  tablet and placement rule, and the preferred leader) and `shared/routes.rs` (a client's route
  table), and since M25 `shared/scan_lanes.rs` (a scan's tablets dealt to a lane a member and taken from the
  others', X38's rule, pure and seeded by its caller), and since [Resolved #441](docs/src/appendix/resolved/key-named-beside-its-identity.md)
  `shared/key_names.rs` (what a declared table's queries name their keys by beside their identities: **names kept by
  identity, never by a query's position, `()` for an undeclared table so its queries' and intents' bytes never move,
  every read and apply of a declared partition held to them, and `DECLARED_LAYOUT_VERSION` moved with any change to
  what a declared table's queries or intents archive as**), and since F85 `shared/devices.rs` (a device's spec and report), `shared/poolmap.rs` (the
  pool map, its eras and seats), `shared/pool_placement.rs` (placement, readiness, fitted weights
  and exceptions) and `shared/rendezvous.rs` (the frozen log2 table every weighted choice reads,
  the lead score's too), and since F86 `shared/stripes.rs` (a stripe row's next states, labels and
  their marks, tags and commit identities, holes and floors), held to X1's model by
  `tests/stripe_model_conformance.rs` through a dev-dependency on `shoal-model`, and
  `shared/protocol/peer/chunk.rs` (the object lane's frames, a stage's bytes `bytes::Bytes` since F106). Since
  [F132](docs/src/features/whole-partitions-in-answers.md) `shared/partitions.rs` is what a table's partition archives
  as, which the engine's `SortedPartition` and `UnsortedPartition` archive *as* through rkyv's `as`: **never give the
  engine's partitions an `archived =`, `derive(..)` or `bytecheck(..)`, keep the layouts' fields theirs in their order,
  and move `PARTITION_LAYOUT_VERSION` with any change to those bytes**, which is an archive format change too; and
  `shared/protocol/scan.rs` is a scan answer's chunk head and the client's reader of a body in partitions, which hands
  out no row until every chunk of its page validated. Since [F140](docs/src/features/scan-frames.md)
  `shared/protocol/scan/frames.rs` is `ScanPage` (type 32) and `ScanAnswer` (33), fixed little-endian heads and never
  archives, and `token.rs` the resume token (`SHSC`, a CRC, unsigned: every page is authorized on its own): **every
  count is capped before anything is sized by it, sections fill their frame exactly, a new field takes reserved bytes**,
  and `shared/grants.rs` has `scan` as a privilege **`read` never implies**, `all` holding it. **Links no async runtime.** Do not add tokio,
  glommio or kanal here
- **shoal-channel** - `KeptReceiver`, a kanal receiver whose receive in progress survives the
  future that waited on it ([Resolved #152](docs/src/appendix/resolved/kanal-receive-races.md)).
  **Never race a bare kanal `recv()`** (`select!`, `timeout`, `race`): a dropped receive loses a
  value already handed to it. Race a kept receiver's `next`; `tests/no_raced_receives.rs` scans
  the workspace for the bare form. Depends on kanal alone
- **shoal-client** - The tokio client: `Shoal<S>`, the three streaming modes, the `bb8` pool.
  Links no storage engine
- **shoal-core** - The database engine:
  - `server/` - Shard management, query handling, TCP listener
  - `server/database.rs` - `ShoalDatabase`, the trait a schema implements to be served
  - `server/routing.rs` - `ShardRouting`, which splits a query across the shards owning its keys
  - `server/tables/storage/` - Filesystem storage with DMA (glommio-based). Since
    [F120](docs/src/features/one-operation-a-record-read.md) an archive a map holds open is one `OpenArchive`
    shared by its cache and every read in flight: **every holder releases its share** (`OpenArchive::release`),
    **a record is verified by the format its handle carries**, never by a lookup at the read, **never
    `DmaFile::clone()` an archive's file** (its close is refused while a clone lives), and **the cache keeps an
    archive only while `all_archives` names it**, which `remove_archive` takes it out of before it awaits.
    Since [Resolved #340](docs/src/appendix/resolved/orphan-archives-swept.md) a start sweeps every table's
    `archives/` of the files no map names (`fs/sweep.rs`), after the rehome and before any shard opens a table:
    **a file is removed only once no map on disk names it, its log replayed and its index read, and never while
    a shard runs**, since a fresh active archive is created before `all_archives` names it.
    Since [F155](docs/src/features/listing-fields-apart.md) a bucket's `ObjectMeta` partition of one record may have a
    **fields record** beside it (`ChainEntry::fields`), the row without its inline bytes: **the base is always the whole
    partition**, so `records()`, `is_single()` and `bytes()` never name it and every get, load, merge, cut, digest,
    snapshot and backup reads the base; **whatever counts, names or moves an archive's records takes `held_records()`**
    (the replay, the counters, the gather, the sweep, a rehome); a fields record is made only from the base beside it
    and dropped by any new base or fragment; only a walk of fields alone reads one, falling back to the base, and its rows
    reach the object layer only as `ListedEntry`s, which no commit takes; and **no cluster node writes one before wire 19
    is activated**, gated before a shard makes its tables (`FieldsGate`), a standalone node always.
    Since [F133](docs/src/features/bounded-records.md) a sorted partition past `max_record_bytes` is a base and
    the pieces its rows continue in (`ChainEntry::pieces`): **every reader of a chain reads its pieces** -
    "no fragments" is not "one record", which is `is_single()` - above all the counters and the sweep, or an
    archive holding pieces alone is deleted as empty; **`MapIntent` is append only and no larger than it was**
    (`Pieces` is boxed: a reader finds an old frame's root by the enum's size), `LoggedChain`'s bytes are
    pinned, and a slot's flags keep bit 0 for `REMOVED` and bits 1-7 for its piece count. Since
    [O165](docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)
    a get's pieces are checked in the loader's task through the check the table gives its map (`set_checker`, beside
    `set_folder`), a sleep between two, and made archives on the loop by `ValidatedArchive::from_checked`: **every
    `ValidatedArchive` was validated as its own type, by `new` or by the `CheckedRecord::check::<P>` it was made
    from**, whose `TypeId` it holds to its own, and **the loader never checks two pieces in one poll**, nor yields
    between them by its queue alone, which leaves the reactor waiting for the queue's 100 ms preemption. Since
    [O164](docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)
    bits 1-7 count runs where bit 14 of the slot's first-fragment index says its pieces are **packed**, each run a head
    cell and its records' sizes four a cell: **a packed run's records lie where `write_record` lays each after the one
    before** (`index::page::next_offset`), so never write anything between two pieces of a partition nor change
    `ARCHIVE_RECORD_ALIGN` or `RECORD_PREFIX_LEN` without a page format of its own, and **no cluster node cuts a
    partition past 128 records before wire 23 is activated** (`ArchiveMap::base_records`). Since
    [O167](docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)
    a merge rewrites only the pieces its batch and its fragments land in and keeps the rest where they lie, and a pass
    moves only a chain's pieces in the archives it empties: **a write lands in the last piece whose first key is at or
    before its own**, so **a piece's rows stay between its first key and the next piece's and a kept piece is never
    changed**, and **a chain is named in its pieces' order whatever archives and offsets they lie at**, which every
    reader takes it in, never sorted by offset. A condition judged in its piece is judged on the whole only while a
    condition reads its own row and no other. Since
    [Resolved #392](docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md) a walk page's view is
    `ArchiveMap::scan_walk`, whose cursors read the map's runs sixteen pages ahead into a scans' cache of the index's
    own (`PagedIndex::scan_cache`, `scan_cache_bytes`), apart from the point lookups' cache: **every read a scan's page
    makes of its map is admitted through the `RunReads` its page hands down** (`PageMapReads`: its draws, **the pace
    and read slot of the device the map lies on**, never its archives' since Resolved #445), **never `Unpaced` but for
    a driver's page, a merge or a whole scan**, and **a merge forgets a
    retired run's pages from the scans' cache**, which holds pages and never a run's handle
  - `server/devices/` - A node's devices ([F85](docs/src/features/devices-and-pools.md)): the
    claim (`claim.rs`, three outcomes, a path never created), the probe (`probe.rs`, tmpfs and btrfs
    refused, a test's facts through `SHOAL_TEST_DEVICE_FACTS`), and `NodeDevices`, what was claimed,
    shared by the control thread that reports it and the executors that serve it. Since
    [F91](docs/src/features/rotational-devices.md) a disk the kernel calls rotational keeps a disk's
    rules at the claim, each refusing the node's start by name: XFS, one slice, a journal on an SSD
    (`journal: <dir>`, claimed and marked as a device is, `<journal>/<device>/slice-N/`, one a
    filesystem, never created), and a cache writing through unless `write_cache: on`. **A journal is
    never made again over a record**, and a slice reads only its own journal directory
  - `server/objects/` - Object work: executors of their own on `resources.object_cpus`
    (`executor.rs`, `ObjectStore` the handle), the budget every object buffer is drawn from
    (`budget.rs`), and the device store (`store/`: the chunk and its header, the journal of free
    segments and its seeded records, the free pool, the committer, the slice), and since
    [F90](docs/src/features/erasure-coded-pools.md) the code (`codec.rs`: one `matrix_of(k, m)`
    fixed forever, coders kept by thread, figures by node), run only on an object executor through
    `ObjectStore::compute` in steps of at most 64 KiB, never on a shard. **Every file the
    store is done with is closed explicitly** (`store::close`): glommio closes a dropped file on its
    next I/O cycle, and never when its executor stops. Since [F86](docs/src/features/replicated-pools.md)
    `serve.rs` answers a chunk request on a slice's owner (a whole chunk's pieces by one task a
    stream), `put.rs` is a put's pipeline (unit CRCs computed once, `k + f` a stripe), `lane.rs` the
    object lane (a link a remote slice an executor, a served lane handed in by a shard), and
    `faults.rs` the fixture's crash points, held stager and forced ids, and since
    [F108](docs/src/features/object-work-in-flight.md) `inflight.rs`, what each executor has in flight in
    atomics the store reads without its mailbox: **a gauge is held by a guard its work's end drops,
    never by a pair of calls**, and since [F109](docs/src/features/reads-from-stripe-buffers.md)
    `range.rs`, a read's range as the parts its stripes were read in (`RangeParts`, a reply's
    `range`): **a stripe answers exactly what was asked of it, or the read fails**, and a part is
    never changed once it is in a range. **Every chunk request is
    answered once**, and a dropped link answers every request it carried; **a reader's read is refused
    by its link's sweep once its answer has not come within `object_read_timeout`**, and nothing else
    is bounded there (item 316). **A served lane reads only
    while its writer writes**: an answer it cannot frame or write ends the lane, so its asker's link
    refuses what it carried (item 307). Since [F111](docs/src/features/lane-buffers.md) its writer
    takes every answer ready, in order, into one call (at most 64 answers and 4 MiB), and its reader
    reads a piece's units straight into a buffer its device writes from: **a frame's bytes are never
    read past what its head says**. **A full lane holds its
    sender while it writes** and refuses only once it wrote nothing for `STALL_AFTER` (item 238):
    never refuse a request because a queue is full, or a put that outruns 1 GbE loses live holders.
    **A staged record keeps every label it may be laid over** (`Record::also`) and an apply drops every
    record at or below the sequence it applied (item 239): a record that kept one could not apply once
    a fold moved its chunk, and writes in place stuck. **No walk of a chunk's records nests a call for each**: the
    apply and the chain keep their path in a vector (item 313), since a chain a disk's batched applies left
    a few hundred deep overflowed an executor's stack and ended its node. **Never `glommio::spawn_local` under a live `RefCell` borrow**:
    glommio polls the task it spawns before the call returns, so the task runs under the spawner's
    borrows (item 242: a stream's task panicked its executor on a failed slice's first piece)
  - `server/shard/objects/` - The coordinator of an object operation, on the shard it reached (F86):
    `place.rs` (a pool's pin, readiness and each stripe's holders), `put.rs` (inline, or registered,
    striped and made current), `write.rs` (read, stage, conditional commit; the small write in its
    commit, its fold and clear; extend and append), `read.rs`, `truncate.rs` (fence, then the
    entry), `decide.rs` (a stage its stager left, settled by its row from shard zero), and since F89
    `scrub.rs` (a light and a deep scrub of every placement group a shard leads, from a cursor
    committed in its placement state), and since F90 `erasure.rs` (an erasure coded stripe's
    gather, read, and write: whole, parity delta when `2d < k`, else reconstruct-write). **A stage
    is discarded only on a definite refusal or a committed fact, never after a timeout**, and
    **a record another record of its chunk stands on is decided with that one, never alone**: it
    is committed, and its row may have cleared past it while a disk's apply waits (item 283)
  - `server/tables/walk.rs`, `server/shard/walk.rs` - The walk of one tablet's rows
    ([F87](docs/src/features/tablet-walk.md)): a page's resident partitions and the archive map's
    view of its range captured on the loop in one step, read and merged off it, the copy checked
    before and after; `TabletWalk` keeps a driver's cursor and floor, and asks a shed page again for
    every driver (Resolved #345). A table's resident partitions are held by tablet
    (`server/tables/resident.rs`). **Never await between a page's capture and its archive view**, and
    a sorted partition with `check_disk` is merged over its archive, never taken whole. Since
    [F129](docs/src/features/drivers-on-the-rebuilt-walk.md) every page is planned on the loop and read
    on the rebuilt walk unless it asks to be captured (`WalkAsk::captured`, a backup archive's alone):
    **a driver's page is never paced by the scans' share nor drawn from the scan budget, and its encode
    steps are taken in order with its loop's messages, never from the second inbox**. Since
    [O197](docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone) a walk
    may name its partitions (`NamedKeys`, an ordered page of whole rows' step): **a walk of named keys hands them out
    in the order they were named, every comparison its merge, its reads ahead and its encode answers make going
    through `walk_before`**, and **captures every key it names, never a saved position**, so a page stopped part way
    covered a prefix in that order and a tombstone always shadows its archived copy. Since
    [F130](docs/src/features/loop-steps-by-kind.md) every step a page holds its loop for is counted by
    its kind, its thread's own cpu beside its wall (`server/step_clock.rs`): **a step's clock is
    started and stopped on its loop's thread with nothing awaited between**, and `steps`,
    `steps_past` and `longest_step_us` keep counting every step by the wall. **Every step's own cpu is read at its
    stop**: [O152](docs/src/appendix/optimizations.md#o152-a-steps-own-cpu-read-only-past-its-bound)'s read only past
    100 µs, sampled or teaching, was measured on the lab and not taken. Since
    [Resolved #450](docs/src/appendix/resolved/ordered-index-steps-counted.md) an ordered page's steps of its index,
    on its page's task, are a third kind (`indexes`): **each step is one future each of whose polls is a step
    (`StepPolls`), its clock started and stopped inside the poll, and everything the step does but a page of whole
    rows' walks is inside it, ~~a page of entries' last chunk placed in the step that ends it~~ every chunk of entries,
    the page's last among them, placed in a step of its own after the core is offered up, never beside a range's read**
    ([Resolved #455](docs/src/appendix/resolved/ordered-chunks-placed-apart.md)); a page of entries is one
    of its class's `pages`, which no walk counts. Since item 353 a long
    step's page faults and switches are read from its thread's counters outside its clock, **the
    stop's read only past 100 µs by the wall**, and a node keeps its scan steps by shard beside each
    shard's pinned cpu (`pinned_cpu`, `NodeStats::scan_steps_by_shard`). Since item 353's fix a capture
    is timed by its parts, by the wall alone (`CaptureClock`): **its parts lie inside its step's clock**,
    so its rest, the step's wall less its parts, is never below zero, and ~~**a capture's step allocates a fixed
    number of times whatever its tablet's keys, its map's runs and its delta's entries**~~ since
    [F136](docs/src/features/capture-allocates-nothing.md) **a warmed capture's step allocates nothing within its
    thread's pools' bounds, and past them at most once a collection**: its keys, its captured partitions and its
    view's delta copy go into buffers its thread kept (`KeyScratch`, `Resident`, `DeltaCopy`), emptied and kept again
    as its page ends, the delta's values are `Rc<Change>` a copy shares, and **a scan's start copies the delta and
    takes the runs, its cursors made at its first read over the runs as they stood at its start**, never later.
    Since [F134](docs/src/features/walked-records-uncopied.md) every walk's archive read fills a buffer of the
    heap's (`read_run_shared`, `read_record_shared`) and a record whose every row is live is handed out where
    its read put it (`RecordBytes`): **a walk's record never leaves its executor as a glommio `ReadResult`**,
    since a page's answer crosses threads and `ServerMsg`'s `unsafe impl Send` checks none of it, **a walked
    partition's bytes are held no longer than its page's draw**, and a wave draws its reads in whole blocks at
    its map's read alignment and copy room only where a fold will make bytes
  - `server/shard/scan.rs`, `server/tables/walk/rows.rs` - A client's scan page (M24): a task over the walk of one
    tablet, admitted once ([F141](docs/src/features/scan-pages-over-tablets.md)), its tablets read in ascending order
    until its rows, its answer bytes, its work or its deadline, **no executor reading a tablet it does not host**
    (`HostedElsewhere`), and **a page that covered a key answering with it**. A sorted partition that fits no page is
    handed out part way ([F142](docs/src/features/split-partitions.md)): **a position's sort key is the last row
    handed out, a hint is trusted only by its archive's stamp, and a hint marked `Position::SEARCHING` is where to
    look on from, never the record after the position**, a page reading no more than its work looking (Resolved
    #385). In rows ([F143](docs/src/features/scan-rows.md)) **every row read is a step's work, kept or not, and a row
    held to a filter offers the core up after it** (`Steps::offer`, Resolved #382), a chunk drawn before it is made.
    On the wire ([F144](docs/src/features/scan-pages-on-the-wire.md)) the refusals keep their order (a generated
    table, an uncommitted one, the `scan` grant, the fingerprint, the layout, the bounds), **a page is answered once**
    (its answer, one error frame, or its cancel's), every root of its body holds its draw, and at most
    `SCAN_PAGES_A_CONNECTION` (8) are in flight a connection. **Only a cancel and an ended connection
    `PageWatch::unask` a page**: one its waiter gave up is abandoned and still answered `Timeout` (Resolved #383).
    On a cluster ([F152](docs/src/features/cluster-scan-pages.md)) **every tablet's copy is judged by its group before an
    empty one is finished, a client's page reads a voter's copy alone** (`not_a_voter`: its map's spec and its applied
    membership; a driver's walk still reads a learner's), each group at or past its floor and at `Quorum` past a barrier
    (`page_copies`), and **what is waited for is waited for off the loop before the page takes a place**, every group at
    once and never twice (`wait_for_copies`, `Waited`), four pages waiting a place at most. Since
    [F156](docs/src/features/shard-aggregates.md) a page may be answered as an aggregate's partial
    (`tables/walk/aggregate.rs`): its walks read as a page in rows reads and **every live row it keeps is counted
    once and folded into each term where it lies**, a count alone of a scan that keeps every row taking each
    partition's live rows as the walk counted them; its answer has no body and **holds its connection's place until
    it is written** (Resolved #430). And since Resolved #429 **a page reads a tablet on, a walk at a time, while each
    walk stops at its own bound and the page meets none of its own, its progress moved before each walk**, so a later
    walk's refusal ends the page at the last key it covered and never names a tablet it read part of
  - `pub use shoal_proto::shared` - so the whole of `server/` names the protocol unchanged.
    Depends on `shoal-proto`, and **never** on `shoal-client`
- **shoal-derive** - Procedural macros. Emits `::shoal::` paths only and depends on no shoal crate
- **shoal** - The facade. `default-features = false` drops `shoal-core` and leaves a client
- **shoal-client-check** - A schema that compiles against the client alone. Not a library: it
  exists to fail if a server path creeps back into the client half of `#[shoal::db]`
- **shoal-top** - The benchmark explorer ([F29](docs/src/features/benchmark-explorer.md)):
  `index.rs` holds the portable index types and depends on `serde` alone, and everything behind the
  `ui` feature draws them with `egui`/`egui_plot`. **`shoal-bench` enters it with
  `default-features = false`**, which is what keeps egui out of `cargo tree -p shoal-bench
  --no-default-features`. It must never depend on `shoal-bench`: that crate pulls `walkdir`, which
  does not build for `wasm32-unknown-unknown`, and the explorer's primary target is a browser
- **shoal-spike** - The Q1/Q13 spike ([F37](docs/src/features/node-identity-control-plane.md)): a
  binary, `publish = false`, that drives N openraft groups on one pinned glommio executor through
  a counting loopback network and prints what they cost; `fanout`
  ([F39](docs/src/features/membership.md)) prices the topology push and the status reports
  instead, and since X2 the pool map's frame beside it; `placement`
  ([X2](docs/src/object-storage/placement-simulation.md)) simulates S5's placement candidates in
  `src/placement/`, which is pure and names no engine type; `device`
  ([X6](docs/src/object-storage/device-store-ssd.md)) drives S6's device store in `src/device/`,
  where [X12](docs/src/object-storage/recovery-scrub-rates.md) adds real stripes, a rebuild and a
  deep scrub at four paces, and a chunk server (`stripes.rs`, `rebuild.rs`, `deep.rs`, `net.rs`),
  decoding with `rusty_erasure`, an edge the lockfile already held;
  `stream` ([X11](docs/src/object-storage/streamed-bodies.md)) drives frames between glommio
  executors and a tokio client in `src/stream/`, with the product's kTLS; `driver`
  ([X13](docs/src/object-storage/benchmark-shape.md)) measures the bench driver alone in
  `src/driver/` - seeded bytes made and checksummed, streamed to X11's server, a folder read -
  with the one dependency a spike here adds to the lockfile, crc-fast; `store`
  ([F85](docs/src/features/devices-and-pools.md)) retakes X6's figures from the product's store in
  `src/store.rs`, and `fanout` sizes the real pool map beside X2's model. Depends on `shoal` with
  the engine, and is the one place the control store is driven with three members in a group
- **shoal-spike-erasure** - The X4 spike ([erasure coding crates](docs/src/object-storage/erasure-coding-crates.md)):
  every erasure coding candidate S18 pinned behind one trait, checked against every loss pattern
  and timed on one pinned core. **Not a workspace member**: its manifest carries an empty
  `[workspace]`, so it has its own `Cargo.lock`, the erasure crates stay out of the workspace's
  ~~until M18 adds the chosen one~~ (the chosen one, `rusty_erasure`, entered it ahead of M18 with
  X9, ~~behind shoal-core's `x9` feature~~ through shoal-spike alone since F85), and `isa-l`'s C build (nasm, autotools, a `pkg-config` pinned at
  0.3.22 so libisal-sys's source fallback is reachable) never touches a workspace build. Deleted
  when M18 lands
- **shoal-spike-checksum** - The X5 spike ([checksums](docs/src/object-storage/checksums.md)):
  every checksum candidate S18 pinned behind one trait, held to published check values, compared
  across hosts, builds and ways of feeding it, and timed on one pinned core, with a CRC combine of
  its own written from zlib's method. **Not a workspace member**, for X4's reason: no candidate
  reaches the workspace's lockfile until M13 adds the chosen one. Deleted when M13 lands
- **shoal-spike-rows** - The X10 spike ([what a stripe row costs](docs/src/object-storage/stripe-row-costs.md)):
  ~~a schema of four persistent unsorted tables shaped like S3's generated rows (`ObjectMeta`,
  `StripeMeta`, a `StripeMeta` with a digest a chunk, and filler)~~ since M12 a schema of a bucket,
  `spike: Bucket<Spike>`, whose generated rows it drives, and filler, with a `generated` feature that
  opens the front door to them ([F79](docs/src/features/bucket-schema.md)); its node program `x10-node`, and
  `x10`, a driver that aims writes at one tablet group's tablets and at its leader, reads every
  member's `Replication` and `Stats` and every host's device and network counters around each cell,
  and carries every `shoaladm` command. A workspace member, since it adds no crate to the lockfile;
  thrown away like every spike's code
- **shoal-spike-small** - The X8 spike ([one small write, three ways](docs/src/object-storage/small-writes.md)):
  a schema of a row of bytes, X10's `StripeMeta` with a `pending` field and its `StripeHead`
  projection, and filler; its node program `x8-node`; `x8-holder`, S6's holder of a stripe chunk on
  one glommio executor (X6's ring journal and committer copied, a chunk file a slot, lanes under
  the product's mutual kTLS); and `x8`, a driver that writes one small write by a row, by S7's B
  and with its bytes in the commit, times each part, bounds the work a write leaves behind with a
  gate a holder, counts every member's WAL syncs and every holder's, and carries every `shoaladm`
  command. The holder's frames (`src/wire.rs`) are the spike's, not the product's. A workspace
  member, since it adds no crate to the lockfile; thrown away like every spike's code
- **shoal-spike-scan** - The X16 spike ([the walk beside the foreground](docs/src/future-work/scans/walk-beside-the-foreground.md)):
  a schema of Cell, Big and Keyword, every table `dataset` so `shoaladm bench` drives them with its
  scan kind and `scan` event; its node program `x16-node`, its admin program `x16` (every `shoaladm`
  command) and `x16-data`, which writes Cell and Big from a seed and Keyword from the TMDB csv through
  the TMDB loader's own rows. A workspace member, since it adds no crate to the lockfile; thrown away
  once the scans spikes are done with it. Since [M24's exit](docs/src/future-work/scans/m24-exit.md) it has
  `Tagged`, a table with a filterable tag and a projection, appended to the schema, `m24-node`, a standalone
  node that writes its own figures to a file each second, and `m24-exit`, a driver of the reference cell's
  mixture and a typed `client.scan(..)` on one client (`src/exit.rs` its captures). Since M27's exit it has
  `SeriesLab` (`src/serieslab.rs`), the cell beside `Series`, a declared order of streams' sequences spread over four
  tablets a stream, served by `m27-node` and driven by `m27`, every `shoaladm` command
- **shoal-model** - The deterministic protocol model ([F36](docs/src/features/cluster-harness.md)):
  the contract P1–P6 as executable checks over a Raft-shaped tablet group, with saved schedules
  under `shoal-model/schedules/`. Since [X1](docs/src/object-storage/stripe-model.md) a second
  model beside it, `src/stripe/`: the object store's stripe protocol held to P7–P13 and P15–P17,
  its schedules under `schedules/stripe/`, kept as M11's acceptance tests; since the contract was
  agreed (2026-10-09) it runs X8's small write in its commit both ways at r3, with a setting for
  each rule that path depends on. A new field anywhere in a saved schedule (a knob, a weight, a row,
  a message) is `#[serde(default, skip_serializing_if = ...)]` at today's behaviour, and the
  generator draws nothing new for an old configuration, so every saved file and every block digest
  in X1's records stays the same - `stripe_search report` against `target/lab/x1/runs/` proves it.
  Depends on `serde` and
  `serde_json` alone and names no shoal crate; keep it that way, since a schedule that needs the
  engine to replay is worth nothing
- **tmdb-dataset** - The TMDB dataset as a deployable database ([F54](docs/src/features/tmdb-dataset-deployment.md)),
  under `examples/tmdb_dataset/`: the library is the schema, `tmdb-dataset-node` is its
  `node::main`, and `tmdb-dataset-loader` is `load -i <inventory>` beside every shoaladm command
  and the UI as `tui`. Both binaries use the one `Tmdb` type, so they cannot disagree about the
  fingerprint. `shoaladm deploy` run in its directory finds `Tmdb` in the library and builds the
  same node itself
- **shoal-loadgen** - The schema generic benchmark ([F66](docs/src/features/dataset-benchmarks.md)):
  the dataset folder and its streaming readers, the preload and insert pool, the spec and its arm
  matrix, the seeded picker, per-second hdrhistogram windows, the driver, event window cutting,
  the capture and compare. Generic over `S: DatasetSupport`; the per-table pieces come from the
  table derives. **Links no engine** - `cargo tree -p shoal-loadgen | grep -c glommio` is 0. Since
  [F94](docs/src/features/bench-object-endpoints.md) its object driver runs over an
  `ObjectEndpoint`, a Shoal member's client or, behind `s3`, another store's S3 endpoint (SigV4,
  `UNSIGNED-PAYLOAD`, path style): **the time of an operation is the same span through either**, and
  `shoaladm bench s3` drives the others with the spec, arms and capture `bench run` uses
- **bench-dataset** - `examples/bench_dataset/`, a small catalog schema with a committed dataset
  (and a `dataset-bad/` refused by name) that the whole `shoaladm bench` path is tested against
- **shoaladm** - Deploying and operating a cluster over ssh ([F51](docs/src/features/cluster-deployment.md)),
  the inventory wizard ([F53](docs/src/features/inventory-wizard.md)), the cluster tab's model,
  and since [F63](docs/src/features/shoaladm.md) building a schema's programs from its project:
  `project` scans `src/main.rs` then `src/lib.rs` for `#[shoal::db]`, `build` generates a wrapper
  crate under the project's `target/shoal-build/` and runs cargo, `cpu` probes a host and names
  its `-C target-cpu`, `config` reads `~/.config/shoal/config.yaml` and installs programs under
  `~/.local/shoal/bin`. The binary knows no schema: for a command that connects it builds the
  schema's admin program and `exec`s it. Since F66 `bench/` is `shoaladm bench`: the bench's own
  cluster (`owned.rs`, every root moved and checked disjoint), host changes undone on every way out
  (`hosts.rs`), events, `--profile` builds (a wrapper of their own, `build::Flavor`), and the run on
  a thread of its own drawn in the stats view. **Links no engine** - `cargo tree -p shoaladm | grep -c glommio`
  is 0 - and every dependency is one the lockfile already resolves. Since F86 nodes may share a
  machine (`deploy/machines.rs`): behind one ssh target each gets a unit `shoal-<cluster>-<node>`,
  a directory of its own and listeners on its own address, refused by name if their cpus, roots or
  devices overlap; a node alone keeps `shoal-<cluster>`. Since item 353's fix every unit runs its allocator at
  `MIMALLOC_PURGE_DELAY=100` (`ALLOCATOR_PURGE_DELAY_MS`): **never `-1`**, since a node's budget is judged on its
  resident memory every 250 ms, and a delay past that check would let a node evict again before its last eviction showed
- **shoalctl** - The terminal UI, a library entered by `shoalctl::cli::main_blocking::<DbClient>()`
  and a binary that builds that program for the project's schema and runs it (F63). Depends on
  `shoaladm` for the cluster tab's model and for connecting to a deployed cluster; links no engine

### Key Abstractions

**Table Types:**
- `Bucket<Marker, Db, TableNames>` - Not a table: the two persistent unsorted tables a bucket's
  metadata lives in, generated by `#[shoal::db]` and held by its field ([F79](docs/src/features/bucket-schema.md)).
  No `Drop` impl, since the generated `shutdown` moves its tables out
- `PersistentSortedTable<T, Storage, TableNames>` - Partitioned + sorted with disk persistence
- `PersistentUnsortedTable<T, Storage, TableNames>` - Partitioned only with disk persistence
- `EphemeralSortedTable<T>` / `EphemeralUnsortedTable<T>` - In-memory only. **Aliases**, not
  implementations: the same two tables with `NoStorage` as the engine, so they cannot drift from
  the persistent pair ([F9](docs/src/features/ephemeral-tables.md)). A schema writes one generic
  and the macro fills the rest in. Nothing they hold is ever evicted, and nothing survives a
  restart.

**Macros:**
- `#[derive(ShoalSortedTable)]` - Generates query structs (Get, Insert, Update, Delete) and trait impl for sorted tables
- `#[derive(ShoalUnsortedTable)]` - Same for unsorted tables
- `#[shoal::db]` (`#[shoal::db(client)]` for the client half alone; there is no `shoal_db`) - Attribute macro that rewrites table field types (adds `<Self>` to storage and `TableNames`; for an ephemeral table there is no storage generic to add it to, so `Self` is pushed as one) and generates `TableNames` enum, `*Client` struct, `QueryKinds`/`ResponseKinds` enums. It classifies a field by looking for `Sorted`/`Unsorted`/`Persistent`/`Ephemeral`/`Bucket` in the first segment of the type name, so a table type named anything else is a compile error with a span. Since [F79](docs/src/features/bucket-schema.md) a field `posters: Bucket<Posters>` (a unit struct marker) is a bucket: it generates two persistent unsorted tables, `PostersObjectMeta` and `PostersStripeMeta`, whose rows' content is `shoal::shared::objects`, a `{Db}Buckets` enum and the marker's `BucketRows`. The fields are read once into a model (`shoal-derive/src/schema.rs`) every generator reads; a table is reached through its access path (`self.posters.objects`). **A client's query of a generated table is refused `GeneratedTable` at the front door whoever asks** (`refuse_generated`, before `authorize`), and no table grant reaches one

**Field Attributes:**
- `#[shoal_table(db = "DbName", dataset)]` - `dataset` lets the table be loaded from a dataset file
  and benchmarked by name (F66); the row must also derive `serde::Deserialize`
- `#[shoal(partition)]` - Partition key (required)
- `#[shoal(sort)]` - Sort key (sorted tables only): any `SortKey`, several fields making a tuple, whose archived
  form orders as it does (Resolved #42, #207); chrono's times through `shoal::time` (F131)
- `#[shoal(filter)]` - Filterable field
- `#[shoal(aggregate)]` - A field a scan's aggregate may sum, or take the least or greatest of: an integer of up to
  64 bits, a float, an option of one or an alias of either, named on the wire by its position, so it moves no
  fingerprint ([F156](docs/src/features/shard-aggregates.md))
- `#[shoal(update)]` - Updatable field
- `#[shoal_table(db = "DbName")]` - Links table to database schema

### Server Model

- One shard per CPU core (cpu 0 reserved for coordination; a cluster node also reserves the
  control core's whole physical core for its control thread unless `cluster.control_core_shared`)
- Since [F139](docs/src/features/io-workers-off-the-shards.md) `resources.io_worker_cpus` places every shard's io_uring
  workers, which run what its rings cannot complete inline (each WAL batch's `fdatasync`), and its glommio blocking thread:
  `own` (each on its shard's cpu, as before), `control`, `spare` or a list, resolved at the start (`server/io_workers.rs`) and
  registered by the glommio fork as each shard's main ring is created (`LocalExecutorPoolBuilder::io_worker_cpus`). **The set
  never holds a shard's cpu**, since Linux 7.0 leaves a worker on its executor's cpu when the set holds it; **the registration
  comes before an executor's first request**, since a worker started before it keeps its cpu; and **every cpu is judged online
  here**, since the kernel takes an offline one without a word
  **`own` is the default, and is never moved off without a node's syncs measured where they are sent from**: a sync
  goes through the hardware queue of the cpu that sends it, and on the lab (O147's A/B, 2026-11-10) five shards' syncs
  sent from two cpus went through two of a 970 EVO's per-cpu queues, and the cell lost a quarter of its inserts (O171)
- Since [F47](docs/src/features/local-rehome.md) a shard is two things: an *executor*, one per
  core, that owns the `Shard-N` files, and a *slot*, the shard a peer names. A cluster node's
  slots (`cluster.slots`, one per core by default) are claimed once into the marker's `shards`
  and never move - every group identity is hashed from them - and `shoal-hosting.json` says
  which executor hosts each slot and owns each tablet (`server/hosting.rs`); a standalone node
  hosts per tablet. Changing `resources.cores` is a rehome (`server/rehome/`) run before any
  shard starts under `shoal-rehome.json`, a manifest resumed at its step: fold, copy the moving
  archived records, move the moving groups' WAL entries and sidecars through `GroupStore`,
  reclaim, finalize. A peer never learns an executor number: `peer::listener::dispatch_target`
  is the one place a slot becomes one, and a group's address on this node is `spec.me(node)`,
  never the executor id. More cores than slots is refused; grow past them with a `Replace`.
- Since [F44](docs/src/features/repair.md) every archive record is `[size][gxhash64][payload]`
  behind a format 2 header, written by `write_record` and verified by `ArchiveMap::read_record`
  and nowhere else; a scrub is `Command::scrub`, a command whose tablet is `SCRUB_TABLET`,
  applied in committed order and never handed to a compactor; a quarantine is
  `MachineState::quarantined`, persisted under `wal/Shard-N/quarantine/`, decided locally and
  committed through the node's report; `Repair` is driven by the group's leader in
  `shard/repair.rs` with every phase committed before the step it names, and a durable copy is
  repaired by restarting its group from its held checkpoint with the received file pending
- A `cluster:` block makes the node a cluster member ([F37](docs/src/features/node-identity-control-plane.md)):
  `server/meta.rs` mints a `NodeId` and a `ClusterId` into a format 3 marker, `server/control/`
  runs an embedded `openraft 0.10.0-alpha.34` group on a glommio `AsyncRuntime` written there, and
  `ShoalPool::topology()` reports what it committed. Absent, none of that exists
- Since [F39](docs/src/features/membership.md) the group is the cluster's membership: a node with
  `seeds` joins through them as a learner, the leader promotes voters up to `control_voters`, a
  `TabletMap` built from the committed state is pushed whole to every shard (`server/map.rs`)
  and to every subscribed client, admin operations ride the client connection, writes are
  admitted against the write quorum, and the leader's phi-accrual detector (`control/detector.rs`)
  commits a silent member `Down`. Never hold a `RefCell` borrow across an `.await` on the control
  core, and never retry a proposal on a metrics change without a backoff - both starve the one
  executor RaftCore, the links and the loop share. The control store is no exception: a log
  rewrite that held its state across its file writes met a replication stream's read (item 245).
  **A control append waits for its answer at least `CONTROL_APPEND_FLOOR` (1 s)**, never openraft's
  heartbeat-long budget, which dropped every late answer and left a leader without a lease; votes keep
  openraft's (Resolved #358). The control listener answers a `Join`, a `StatusReport` or a forwarded
  `Propose` off its loop, so the appends and votes behind one on its connection are never held
- Since [F46](docs/src/features/capacity-rebalancing.md) a member has a `phase` beside its
  `health` - `Member`, `Leaving`, `Removing`, `Removed` - and `is_placeable` is the one
  placement check; a `Down` verdict under `auto_remove_after` opens a grace the leader counts
  in committed eighths (`GraceElapsed`) and expires into a removal plan; `Decommission`,
  `Remove`, `Maintenance` and `Rebalance` are operations recording plans (`control/plan.rs`)
  whose steps the pure planner (`control/planner.rs`) derives from the sets as served, the
  members' weights and the archived bytes and free bytes they report - kept in the leader's
  memory, never committed - and the leader issues as ordinary moves; a drained member is
  tombstoned before it leaves the control group and its identity is refused at every door.
  Every stream a node sends draws on one token bucket (`stream_bytes_per_sec`, one `StreamBudget`
  a node handed to every shard since Resolved #204; a bucket a shard before it), a shard
  installs `concurrent_streams` at once, and `disk_reserve` is checked by the planner and again
  by the receiver at the begin. Since [F82](docs/src/features/root-capacity.md) a node reports
  every storage root (`StatusReport::roots`: size, free bytes, device, uses) and both checks judge
  every root a move writes by one rule, `shoal::shared::capacity::RootCapacity::need`: every root
  keeps the reserve, and the primary or a throughput root keeps the move's bytes too. The append
  reserve reads the WAL's root alone
- Since [F41](docs/src/features/read-consistency.md) a read is served at `One` or `Quorum`: a
  `Quorum` read obtains a `ReadIndex` barrier from its group's leader - its own handle when it
  leads, `ReplicateKind::ReadBarrier` over the lane when not - and waits for its own apply
  through it on a spawned task that posts `ServerMsg::ReadReady`; a committed write's answer
  carries a `SessionToken` a later read is served past. Every gather (`server/shard/gather.rs`)
  has a slot per share, an attempt per bundle and a deadline (`networking.query_deadline`), the
  sweeper runs on every node, and a read refusal is answered as a response, never through the
  metadata's carried failure, which cannot reach a sealed answer. The read options and token
  sections ride the wire only between peers that granted `CLIENT_CAP_READ_OPTIONS` at the hello.
  Since [F100](docs/src/features/lease-reads.md) a node with `cluster.replication.lease_reads` takes a
  barrier on a group it leads as openraft's `LeaseRead` while a quorum acknowledged it within half
  its lease, and a round otherwise; off by default. **Never call `ReadPolicy::LeaseRead` without
  `Lease::holds_for_reads` first**
- Since [F40](docs/src/features/replication.md) every tablet is replicated: a shard hosts one
  `openraft` group per table and replica set the map derives (`server/map.rs`, `GroupSpec`),
  its log is the shard's shared format 2 WAL (`server/wal/`, one fsync per batch across groups),
  a write is a `Command` proposed through the local replica and applied in committed order by
  `apply` on every replica (`server/shard/groups.rs`), and a cluster node writes no intent log.
  Never await a group's `apply` on the shard loop - `Raft::new` re-applies the checkpoint on the
  caller's task, so groups start on spawned tasks and the loop only receives; only the placement
  primary initializes a fresh group; and a sealed WAL segment is handed to a compactor only once
  every group applied past it and deleted only once every group purged past it. Since
  [F138](docs/src/features/wal-segments-written-ahead.md) a node may write its WALs `direct` or `shared`
  (`cluster.replication.wal_mode`, `wal/direct.rs`, `wal/flush.rs`): **a direct segment is zero filled and
  synced with its directory before its first batch and never reused, a recovered segment with frames is
  never written directly, a write is durable only through a flush begun after it completed, a failed
  shared flush poisons its device's group for good, and `shared` is refused off XFS and ext4**, where an
  overwrite is not in place. **A checkpoint write's
  capture and its sidecar's encoding are its task's, a group a step** (O159): a group's checkpoint and
  entries are read in one borrow, and the capture whole is what a group started from reads
  (`KeptCheckpoint`); taken whole on the loop they held a Zen1 shard 16 ms at every compacted segment. **The shard loop
  yields between messages, and a replication link's answers reach the network from the link's own
  task, never through the loop's queue** (item 284): a burst of client queries otherwise held a
  leader's cores, links and answers until its lease lapsed. A member's unanswered requests are its
  silence only while it sends nothing (`member_quiet_for`, by member). **A shard's loop never awaits a
  core**: its groups' cores are probed at most once a second on a task of its own, which posts the dead
  back (`ServerMsg::CoresProbed`, Resolved #352)
- Since [F85](docs/src/features/devices-and-pools.md) a node claims the devices in
  `storage.devices` and serves their slices on object executors of its own, one a cpu in
  `resources.object_cpus`, taken off the shards one thread at a time and started in `ready` after
  the shards answer; **object work never runs on a table shard**. Each executor has three queues at
  a 100 µs goal and a budget carved from `node_memory` before the rows'. A device's identity is
  committed by `ObserveDevices` and its failure by `ReportDevices` (`seq` ordered), both behind wire
  8; the pool map rides `ControlState` and the shard-only half of `TabletMap`, and its generation
  never moves on health. Placement is weighted rendezvous on `rendezvous::LOG2_TABLE`, integers
  throughout; never take a weight as a float or a logarithm from libm. Under `apply_sync: shared` an
  apply is durable by a sync of the slice's `flush` file, correct only while a chunk is overwritten
  within written extents: ~~never fallocate,~~ never extend or leave an unwritten extent in a chunk
  or a pool file, and since F96 never name a fresh file before every byte of it is written and it is
  synced by itself. ~~No client's byte reaches a device until M15~~
- Since [F86](docs/src/features/replicated-pools.md) a replicated pool's objects past the inline
  threshold are stripes on devices across nodes: a pool is pinned by the control leader's `PinPool`
  at the generation it was first ready at and places there until M16; a stripe's commit is F68's
  conditional write on its row's sequence, its bundle id the write's, the stripe's and the try's,
  and a reused identity on a generated table is answered `IdentityReused` "applied" or "refused";
  a missed position is the write's label with its tag's top bit set; a write under the pool's
  `small_writes` rides its commit as the row's pending bytes. Bytes between nodes ride
  `Lane::Object` (wire 9, `CAP_OBJECT_LANE_V1`), whose hello names a slice and whose connection is
  handed to the object executor that owns it. A slice keeps a chunk's previous state until its next
  apply. **Nothing is decided by a time a row carries**
- Since [F88](docs/src/features/recovery-and-moves.md) a placement group's state is its tablet
  group's (`MachineState::placement`, `shoal-proto/src/shared/placement_state.rs`): an epoch, its
  generation and positions, a move in flight, and the missed record derived at apply from committed
  rows; persisted as of the checkpoint inside the retry table's sidecar and carried in a snapshot's
  tagged trailer (format 3), a copy that cannot know it stalling. Every stripe commit claims the
  epoch it was staged under and is refused `Placement` at any other, its frame excluded from
  compaction (`ShardWal::exclude`); placement commands ride `PLACEMENT_TABLET` and never reach a
  compactor. Each shard runs a rebuild task and a move task over the stripe groups it leads
  (`shard/objects/recover.rs`, `moves.rs`), every request they make a background one that waits
  for its slice's foreground and its device's `recovery_ceiling`, but a confirmation and a listing.
  **A move's slot moves no topology version and is read from the control thread, never from a
  shard's map** (item 243). **A rebuild is never staged and left, and no slice applies a whole
  chunk older than its own**; **a moving position counts as
  holding a label only where both its slices hold it**; a pool's groups move to its `target`, a
  failed device on a live node is retired, and a down node is held through its grace. **A slot
  bounds bytes, never safety** (item 250): a group whose old holders list nothing of it moves with
  no admission, ahead of the rest, and its copier takes a slot before its first byte arrives. A
  device serves nothing once it failed, was retired or was removed (`DeviceRecord::serves_nothing`,
  item 333): a removal never fails it. Wire 10
- Since [F89](docs/src/features/scrub-and-repair.md) a chunk that fails its own checksum, found by a
  read, an apply, a listing or a deep scrub's `Verify`, is **set aside** in its slice's `quarantine/`
  (`Slice::quarantine`), missing to every path from then on, counted against its device - ten in ten
  minutes fail it - and removed only once a whole chunk placed at its id verifies. A read's failure
  marks its position missed (`Meta::mark_missed`), and a rebuild marks a corrupt source in the commit
  that makes its target current and reports a stripe no copy verifies as lost. Each shard drives a
  light and a deep scrub over the stripe groups it leads (`shard/objects/scrub.rs`), one placement
  group at a time from a cursor in the group's `PlacementState::scrub`, moved by `ScrubBegin`,
  `ScrubStep` and `ScrubEnd`, which **move no epoch**; a step from anywhere but where the cursor was
  read is refused. A scrub's request (`ChunkRequest::Scrub`) waits for its slice's foreground **and
  recovery**, holds the slice's one scrub permit and draws on the device's ceiling. **A scrub never
  makes a position current: it marks, and F88's rebuild mends.** A rebuild and a scrub of one shard
  hold a stripe's row (`MetaClient::hold_row`) from their read to their commit. Wire 11
- Since [F91](docs/src/features/rotational-devices.md) a disk's slice is on an object executor no
  SSD's shares (the last; jobs and remote sends are dealt round the others), and **every slice's
  applies run on the apply queue, counted as `applying`, never as foreground**: a rebuild, a move and a
  scrub wait for every apply in flight. A rotational slice's applies wait for a batch
  (`store/applier.rs`) issued whole once its foreground is done or one bound (`apply_batch`, 100 ms)
  has passed; a range of its chunk is read in one span, and since [F105](docs/src/features/store-reads-in-place.md)
  every slice's is, each unit verified in the buffer the device put it in and a range the file gives
  whole answered from those buffers (`Span`, `!Send`, holding its read's draw); **a cache never holds
  a device's buffer**. Since [F110](docs/src/features/store-checks-in-place.md) a read whose answer
  crosses to a shard (the store's `serve`, never a lane's `answer`) reads its run in one read into a
  buffer of the heap's (`read_run`, the fork's `read_into_at` into an `OwnedDmaBuffer`) and hands it
  over as `ChunkBytes::Shared`, its draw inside: **a buffer handed to another thread is always the
  heap's**, and shared bytes are copied before they change. The store's checks read in place
  (`read_in_place`), and an apply writes a record's units from the journal's buffers. A whole stage beside a journal elsewhere joins
  its own device's flush before its record is synced. Devices sharing a journal are one `device`
  domain (`journal:<id>`). A pool that says `media: rotational` cuts `k` chunks of 4 MiB or more and
  survives two losses unless `accept_rebuild_exposure`. A lost journal's disk serves with a fresh one
  and its node asks a light scrub at once. Wire 13
- Since [F90](docs/src/features/erasure-coded-pools.md) an erasure coded pool stores a 4 MiB stripe
  as `k` contiguous data chunks and `m` parity chunks as long as the first; a data chunk past a short
  stripe's end is never stored and its position is current by definition. A chunk's header, a
  piece and a listed entry carry the stripe's length, which a rowless stripe is judged by. **A
  decode takes only bytes at the label the row names** (`erasure::take`): never a chunk of a write
  ahead or behind. Every erasure coded write is staged, never ridden in its commit; a parity holder
  stages the new values a change folds to (`StageParity`), never the change, and reads its own
  parity at the label it expects; a commit's `ChangedUnits` names only the touched positions. An
  erasure coded position's missed record is always whole and is rebuilt by decode from `k` that
  verify; a move copies the same position or decodes. A deep pass checks one placement group in
  `parity_every` against its data by 4 KiB summaries (`VerifySummary`), and counts a mismatch
  without mending it. Wire 12
- Since [F92](docs/src/features/reclamation-and-device-lifecycle.md) what nothing refers to is removed
  on the committed fact that frees it. Every chunk names its **owner**, the consumer's key for its
  entry (`path_key` for a bucket), in its header's bytes 112 to 120, its pieces, its listing and its
  row, and an entry keeps a retired object's `extent`. **A holder removes a retired object's chunks or
  a released group only under a seal** (`ChunkRequest::Seal`, `store/slice/reclaim.rs`) set before the
  driver's strong read of the fact; a sealed request waits, never refused, and a removal under a seal
  that lapsed or was replaced is refused `NotSealed`; **a slice refuses a write of what it removed
  for a seal's lapse after** (`refuse_removed`, `Removed`), so a late piece never brings it back, and
  a put removes what a stale placement made it write on a holder its group moved off **on every
  way out of its check, refused or committed** (Resolved #253). **Shard zero of every node sweeps its slices of stray groups** (`Reclaimer::sweep`): a
  group whose state neither places on a slice nor names it left, and is not moving, is removed under
  a seal set before the read that found it so; one the pool's target places there is never read, and
  a release takes its group's emptied directory, or every pass finds it again. Each shard's
  reclaimer (`shard/objects/reclaim.rs`) walks the object entries it leads every `reclaim_poll` and
  takes a retired object past `reclaim_grace` on its own clock - chunks, rows tombstoned then
  deleted, id - and a live object's oldest floor by X1's `Reclaim`; the move driver releases every
  slice a switch or an abort names in `PgState::left`; a light scrub asks a row-less chunk's owner
  and removes what its entry names nowhere.
  **Registration never brings a retired id back**: a try given up after writing answers `Abandoned`,
  which a client that minted its identity puts again under a new one. **`PgState::left` and
  `PgView::left` are always written**: the sidecar and a placement answer are postcard, which skips no
  field safely. A device is drained, removed and tombstoned, reweighted, and drained past
  `checksum_drain` failures; **a drained, retired or removed device never begins an era again**, its
  node refuses to serve it by name, and a removal is admitted on committed facts alone
  (`ReportDevices::empty`). A pinned pool is fitted again at every generation. Wire 14
- Since [F93](docs/src/features/operations-and-the-real-cluster.md) a schema has a **lineage**, its
  id after every field (`SCHEMA_LINEAGE`, and `FINGERPRINT_LINEAGE` with the client wire mixed in),
  which a hello, a join and a client are judged by, and each table a **fingerprint** of its own that
  stands wherever a schema id stood for one table. The cluster's schema is committed
  (`ControlState.schema`) and moves only by `ExtendSchema`, once every member's committed record
  holds it; a query of a table not committed is refused `UncommittedTable`, and a build below the
  committed schema stops. **Every `QueryKinds` payload is boxed** (`AsBox`, held by a const assert
  to `QueryShape`): an inline payload changes every bundle's stride with the next append. A restore
  judges each file by its table's fingerprint, never a schema id; a bucket is backed up as its
  objects, `<path>/<op>/<Bucket>/<group>.objects`, each at one state, and never as its rows, and
  **a restore judges every bucket's archives whole at the scan, each tablet in exactly one**, from
  the tablets each manifest names (item 315). **Every node writes an ended backup's record beside its
  files** (`<path>/<op>/backup.json`, `ControlPlane::record_backups`, from committed state alone, the
  same bytes on each), and **a restore reads it before any file and refuses a backup without one**,
  a failed group, a written file not gathered and a file it does not name (item 322); a group's table
  and tablets are kept at the request (`BackupRecord.placed`), since its identity cannot name them. A
  stripe whose holders are past its row (`Label::ahead_of`) and whose row a second `Quorum` read
  leaves unchanged is refused `Behind` by name and kept for `ResolveStripe`. **A group's checkpoint
  moves for every segment it is done with**, its table merged anything there or not (item 258). Wire 15
- Since [F96](docs/src/features/chunk-file-classes.md) a stripe chunk's file is the **class** of
  units it holds (`class_units`: the fewest, a power of two, capped at the chunk's), and nothing is
  written ahead: a whole chunk takes a file of its class a removed chunk gave back, or makes one as
  `free/<len>/<n>.tmp`, allocated, its units, zeros to its class and header written, and synced by
  itself, then renamed over its chunk or into the pool under its record. The pool keeps at most
  `free_files` a length. **A chunk is never extended in place**: a write that takes a chunk past
  its class (`Geometry::outgrows`) reads the units it does not carry and is staged whole, an erasure
  coded one rewritten whole (`plan_write`), and a holder refuses a stage of units past its file's
  real room `Invalid`, which a rebuild answers with a whole copy. A small write rides its commit
  only inside its class. **A holder sizes a file by class only once wire 16 is activated**
  (`CLASS_WIRE_VERSION`, `Lanes::classed`); no frame moved. Wire 16
- Since [Resolved #336](docs/src/appendix/resolved/restore-drives-fenced.md) a restore's group is driven by
  one drive at a time once wire 17 is activated (`RESTORE_FENCE_WIRE_VERSION`): every progress carries the
  term of the group's lead its drive drives under (`GroupRestore::term`, read again after the install's
  restart), `apply_restore_progress` refuses an older term or a retried try `Superseded`, **never moves a
  group's phase back**, and answers a drive behind the record `RestoreAhead` with it, which its loop drives
  again from. **A drive learns where its group stands from the answer to its commit, never from its map**;
  below 17 the term is set aside as a build before it drops it. No frame moved. Wire 17
- Since [F151](docs/src/features/scan-wire-version.md) a cluster answers a client's scan only once wire 18 is activated
  (`SCAN_WIRE_VERSION`): **a connection's grant of `CLIENT_CAP_SCANS` is judged once, at its accept, from its shard's
  map** (`StreamSettings::answers_scans`), and **no committed grant names `scan` below 18**, held out at the proposal,
  refused at every replica's apply (`change_grants`) and held out of a bootstrap's seed (`seeded_grants`, Resolved #404),
  which `shoaladm`'s bootstrap grants again once it activated 18. Every node with scans on paces a scan's answers to its
  link's share (F147), a cluster's too. No frame moved. Wire 18
- Since [F155](docs/src/features/listing-fields-apart.md) a cluster's merges, passes and installs write a bucket's fields
  records only once wire 19 is activated (`FIELDS_WIRE_VERSION`): a build before it ends its intent log at a `Fields`
  frame and cannot follow an index slot's fields bit, so a node rolled back before activation meets none. No frame moved.
  Wire 19
- Since [F156](docs/src/features/shard-aggregates.md) a cluster answers a page as an aggregate's partial only once wire 20
  is activated (`AGGREGATE_WIRE_VERSION`): **a connection's grant of `CLIENT_CAP_SCAN_AGGREGATES` is judged once, at its
  accept, beside scans** (`ScanAnswers`), a standalone node granting it always, and the read relay ends a connection
  that sends an aggregate's page it was not granted, since a build before it ends one for that body. Wire 20
- Since [F158](docs/src/features/bucket-listing-on-the-shard.md) a cluster lists a bucket only once wire 21 is activated
  (`LISTING_WIRE_VERSION`), a standalone node always. A listing is a scan page of kind 2: **its target is the bucket's
  `BucketId`, never its generated table** (`judge_listing` maps it, a page of kind 1 naming the table still refused
  `GeneratedTable`), **it is admitted by `scan` on the bucket**, which `read` never grants, and its fingerprint is
  `listing_fingerprint` of its `ObjectMeta` table's. Its walks read fields alone, a resident row captured as its fields
  (`EncodeAsk::fields`), and **only `ListedObject::from_archived` makes an entry**, of a live one's fields and never its
  bytes, metadata or tags, in chunks of kind 4 riding the rows body (`RowsBody::place`). **`LISTING_LAYOUT_VERSION` moves
  with any change to a `ListedObject`'s archived bytes.** No capability bit: an older build refuses a page of kind 2 by
  name and keeps its connection. Wire 21
- Since [F166](docs/src/features/ordered-pages.md) a cluster answers an ordered page only once wire 22 is activated
  (`ORDERED_WIRE_VERSION`), a standalone node always: **a connection's grant of `CLIENT_CAP_ORDERED_SCANS` (bit 7, the
  hello's last) is judged once, at its accept, beside scans**, and the read relay ends a connection that sends kind 3
  ungranted, since a build before it ends one that names it. An ordered page reads **one tablet's range of its table's
  order index**, between encodings of that tablet, **never a tablet marked for its entries to be made again** (F165,
  refused `Unavailable`), its index's pages paced by ~~the archive map's device~~ **the device its maps lie on, never its
  archives'** (`ArchiveMap::maps_pace`, Resolved #443) after each step, **its waits summed across its walks and its
  index** and the page ended short past a second (Resolved #444), and its position the
  last encoding it covered. **`ORDERED_LAYOUT_VERSION` moves with any change to an `OrderedEntry`'s archived bytes.**
  Since [Resolved #461](docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md) a chunk keeps its entries
  back to back in buffers it never gives up and archives its root from them (`tables/walk/ordered.rs`): **`EntryRef` and
  `ChunkRef` keep an `OrderedEntry`'s and a `GetRows`'s fields in their order**, so a field added to either is added to
  its shape, and `a_chunks_root_is_never_grown` holds the bytes to an owned chunk's. Since
  [Resolved #462](docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md) **a range copies of each delta
  map at most as many live entries as it hands back and as many removals as it passes over**, a map stopped short
  bounding what it answers, and **a page's `RangeRead` and `OrderedChunks` are its shard thread's** (`OrderedScratch`),
  **given back with no run, page, pace or place of the page's in them**.
  Wire 22
- Since [O164](docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)
  a cluster's merges, passes and installs cut a sorted partition into more than 128 records, its pieces packed in its
  index slot, only once wire 23 is activated (`PACKED_PIECES_WIRE_VERSION`), a standalone node always: a build before
  it reads a packed slot's runs as an index past its page and panics. No frame moved. Wire 23
- Since [O166](docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)
  a snapshot file of format 4 carries a partition in pieces as its records, its base and each piece in sort order under
  its key, in a row, where a cut folded it into one and an install cut it again: **a cluster cuts format 4 only once wire
  24 is activated** (`SNAPSHOT_PIECES_WIRE_VERSION`, `SNAPSHOT_V4_FROM_WIRE`), since a build before it installs each
  later record of a key over the one before, and an export always writes it. **Every reader of a snapshot takes a
  partition through `SnapshotReader::next_partition`**, never assuming a record is a partition; **an install holds a
  partition's records to `IntentReadSupport::check_pieces` before it writes them as they came** (each holds a row, each
  begins past the last row of the one before; an unsorted partition is never more than one), and refuses a key the file
  names twice; and **a restore file is never written past its cluster's activated format**: below 24 a backup holding
  pieces is refused by name (`in_pieces_past`). A partition with fragments over it is still folded. No frame moved. Wire 24
- Since [F97](docs/src/features/disk-reads-by-queue.md) a read from a pool of copies on disks
  (`PoolSpec::is_rotational`) asks the current holder with the fewest reads queued first
  (`ObjectStore::queue_of`: a local slice's foreground in flight and never fewer than the reads this
  node chose it for, `SliceState::chosen` since item 314, a remote slice's reads this node has
  outstanding, each counted by `read_from` under a guard from the choice), a local copy on a tie and
  remote ties in turn; a pool on SSDs reads its local copy first. **Count a read only through
  `read_from`'s guard**, never by a pair of calls a cancelled read could leave half done.
  Since [F101](docs/src/features/disk-read-margin.md) each remote holder's queue carries the node's
  `storage.object_timings.disk_read_margin` (`order_by_queue`), four by default; `null`, the local
  copy first
- Since [F102](docs/src/features/read-unit-cache.md) a node may keep `resources.object_cache` (~~none unless
  set~~ an eighth of `node_memory` unless set on a node that claims devices since
  [F107](docs/src/features/cache-default-share.md), settled at its start, carved out of `node_memory`
  beside `object_memory`) of the units its object reads verified:
  each object executor keeps a `UnitCache` (`server/objects/store/cache.rs`), shared out by the
  slices it owns and given to each as it opens. A reader's read takes a range from it only when
  every unit is held at a label it asked for, and fills it under the chunk's read lock. **A unit is
  put in only once a read verified it, at the label the read made**, **every change a slice makes
  to a chunk drops its units** (`Slice::uncache`, beside `drop_previous` and `keep_previous`), and
  **a background or scrub request neither takes from it nor fills it** (`serve_as`, which `gate`
  hands it in its class since item 299: only a whole chunk's pieces are unwrapped)
- Since [item 338](docs/src/appendix/resolved/resident-floor-reserve.md) a node's **floor**, what it holds resident
  that eviction cannot free, is judged: the eviction list keeps the charge of what it names summed (`EvictionList`,
  `server/memory.rs`; **change it only through its methods**), every shard publishes that and its rows at each memory
  check (`NodeRows`), and a check past `node_memory` by more than the node's evictable rows hold is past the floor.
  **Judge it by what eviction could free, never by every row**: a row past its last archive is in no list, and judged
  as a row it had every check evict what the foreground read back. **Never evict at every check there**: the check is
  counted (`floor_checks`) and warned of, and each shard holds its evictable rows to a reserve,
  `memory_budget / ROW_RESERVE_SHARE`, a pass above it (`MemoryPressure::Floor`) leaving three fifths of it. A pass
  past `node_memory` by no more than the evictable rows hold runs as #149's did. A node whose resident set at ready,
  less its rows and with object work and scans carved out, reaches `node_memory` is refused by name
  (`Resources::check_floor`, before the object executors start)
- Since [F117](docs/src/features/scan-class.md) a table shard has a third queue, the scan queue (100 shares, 100 us),
  where a scan's walk page reads in 64 KiB steps, and its loop a second inbox (`shard/idle.rs`) whose steps run only
  while no message waits, or one at most every 10 ms and fifty of its holds. **A scan page's copy, boundary and
  installs are read at its capture from the second inbox, never carried from its admission**, and a driver's page
  is captured at its admission, as it always was (F116's class decides which), and since F129 planned there, its
  encode steps taken from the main inbox in order. Since [F124](docs/src/features/scan-page-planned.md) a scan's page is
  planned there (`WalkBounds::plan`), copying nothing, and **every planned partition is encoded in a step of the second inbox
  over a fresh lookup of its key, an overlay folded only over the map as it is after that step, never the plan's view**.
  Since [F125](docs/src/features/page-reads-in-runs.md) it reads its archives in waves ahead of its merge
  (`tables/walk/reads.rs`): **a wave is drawn whole before any read is issued and each read paced before it is, a record
  of a run is verified as a read of it alone is, and a run that cannot be read whole is read again a record at a time**.
  Since [F126](docs/src/features/encodes-in-steps.md) **no encode step takes more than 64 KiB of a partition and a row**,
  **nor more rows than its table's steps on the shard have shown 50 µs holds** (item 347, `EncodeCosts`),
  **nor more than its copy takes in 25 µs of its loop, and a partition is taken whole and uncopied only within 64 rows**
  (item 350, `ENCODE_COPY_TIME`, `ENCODE_ROWS_WHOLE`):
  a sorted partition's rows past the last piece's a step, an accessible one's bytes shared. Since
  [F137](docs/src/features/encode-steps-together.md) a partition's first step takes the small planned partitions after
  it too (`ENCODE_KEYS`, 64, one `encode_tablet` call a step): **those bounds are the step's sum, every partition after
  its first is taken whole or left, never cut, none starts past the copy's deadline**, a continued partition is asked
  alone, and **a step its rows allowance ended teaches however few rows it took** (`EncodeTook::held_by_rows`). And
  **every piece of an
  overlay folded over its archive as the map holds it after the last step, never before any piece's**; since
  [O172](docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page)
  a page cut inside an overlaid partition reads a window of its archive before the later steps, so **its chain is
  taken again after the last step and the window read again if it moved**, and **an overlay's parts are clamped at
  the page's cut before they are folded**; a fragment's span is kept on its map by where the fragment lies alone. Since
  [F127](docs/src/features/folds-in-steps.md) **a fold of a scan's page yields after every 64 KiB of rows**, a partition
  handed out in pieces (`WalkedPartition::more`: **a reader of a sorted walked partition reads every piece**), and **a
  page's copy is checked before what its reads found**, so a page read across an install quarantines nothing.
  Since [F119](docs/src/features/scan-pacing.md) a scan page's
  archived reads take their bytes from their device's pace (`server/scans.rs`, set on each table's `ArchiveMap`): its
  ceiling always and its trickle too while any shard has a foreground read in flight there. **A foreground read is
  counted from before it asks its device until its last byte is read, on its own shard's cache line, and never while
  its outcome waits to be sent**. Since [F128](docs/src/features/device-time-pace.md) its device time too, from a share
  of the device's busy time a second at what the scans' own reads have shown a byte costs (**every scan read charged
  and taught the whole blocks it touches, each at least 4 KiB, an index page's read among them**, since Resolved #449:
  a lone small record taught its latency over its own bytes), at most sixteen scan reads in
  flight a device, and a page that has waited a second for its device ends short between waves. **Never cut a read to
  the pace**: a disk's cost a byte rises as its reads shrink, which would cut them to single records. **A chunk and its
  time are sized from one reading of the cost, again at every ask, and no take holds more than a bucket's burst**; **a
  page's waiter gives it up only after a whole deadline without progress**. Since item 346 **a wave's reads are paced a
  group at a time, as many as the device holds in flight within one take, and go out together**: a read paced alone goes
  out alone once the share binds, and the device's time a byte is then learned as one read's whole latency. Since item
  355 **a device serves its scans' waiting takes, and their reads waiting for a place, in the order they came**, the head
  alone asking and keeping its turn through its own waits, its place left on every way out (a bucket grants a take only
  whole, so a page asking a burst starved behind pages taking less), and **a page its waiter gave up takes and reads
  nothing more** (`PageWatch`): its waits end, its merge ends at its next step, and it is counted as given up.
  Since [F135](docs/src/features/scan-budget-floor.md) **a node's scan budget is never less than the largest row it
  admits** (`Conf::scan_floor`: its request body bound and 64 KiB), and **the scan budget serves its waiting draws in
  turn** (`Budget::in_turn`): a draw that does not wait is refused while one waits, and only the head waits past its
  own bound. **Never let a draw behind the head wait past its own bound**, or the head waits on room a draw queued
  behind it holds; **never await a draw on a shard's loop**, and **never make the object store's budget `in_turn`**
  until its draws are shown to need it
- Uses `glommio` LocalExecutor for thread-per-core async I/O
- `kanal` channels for lock-free inter-shard communication
- Consistent hash ring for partition routing

### Client Model

- `Shoal<S>` wraps TCP connection pool (min 10, max 50 connections)
- Three streaming modes: `send()`, `stream()`, `stream_unordered()`
- UUID-based query tracking for response routing
- Since [F74](docs/src/features/client-routing.md) a client routes by topology by default: a
  `RouteTable` built from every pushed frame (`shoal-proto/src/shared/routes.rs`) sends a write and
  a strong read to its group's preferred leader and a read at `One` to a holder, a bundle bound for
  several nodes goes as runs under its own id and indexes, and a pool to each node opens on first
  use. **A test, arm or tool that means to reach one node pins `Routing::Endpoints`** - the
  fixture's `pinned()`, shoal-bench's `Context::client()`, `contend` - or it stops exercising the
  forward path it is about. The placement rule lives once, in `shoal-proto/src/shared/placement.rs`
- Since [F80](docs/src/features/object-wire.md) `client.bucket::<M>()` is a bucket's handle: `put`,
  `get`, `read_at`, `stat`, `delete` and `open` (an `ObjectFile` that reads and seeks), each one
  object frame on a connection set apart for long streams, retried under the same identity, a
  read's CRC-64/NVME ~~checked as it arrives~~ checked over its whole range once it is in (`client/objects.rs`,
  `judge`; [Resolved #366](docs/src/appendix/resolved/wire-comments-and-answer-head.md)). ~~Every object is held in its
  path's `ObjectMeta` entry until M14 gives a pool a device; writing in place is M15's~~ Since
  [F86](docs/src/features/replicated-pools.md) it writes in place, appends and truncates, reads in
  ranges of at most `max_read` restarting if the object changes under it, and `ObjectFile` writes
  as `AsyncWrite`
- Since [F145](docs/src/features/scan-driver.md) `client.scan(MovieScan::new())` reads a table whole from a standalone
  node (`client/scans.rs`): a stream an executor learned from the pages' own `HostedElsewhere` refusals, **no row of a
  page handed on until its whole answer is in, held to the page that asked it, and every chunk validated**, **every ask
  under a fresh page id**, a checkpoint over exactly the pages handed out whole, and `split(n)`. **A short or empty page
  never ends a scan**, and **its patience counts what the scan waits, never what its caller takes between pages**
  (Resolved #384). SHQL's `SCAN` and shoalctl's paging share the driver ([F146](docs/src/features/shql-scan.md));
  `SELECT` never scans. Since [F153](docs/src/features/cluster-scan-driver.md) a client routing by topology scans a
  cluster by a state of its own (`client/scans/cluster.rs`, synchronous and tested apart): **every unfinished tablet is
  in exactly one place**, a lane, one page in flight or resting; **a page is judged against the floors held at its ask**
  and dropped whole below one; **a floor never lowers** and comes from answers and tokens alone, sent under the group an
  answer named or the route table guesses; **at `Quorum` one page in flight takes a group's barrier**; and **every
  stream takes from its own lane before any steals**. A client pinned to its endpoints is refused a cluster's scan
- Since [F156](docs/src/features/shard-aggregates.md) `client.aggregate(MovieScan::new(), Aggregates::new().sum(..))` asks
  a scan whose pages answer partials, `aggregate_shql`/`aggregate_text` SHQL's `SCAN COUNT(*), SUM(f) ... FROM`: **each
  partial is held to its page's terms and its table's field kinds before anything is folded** (`Partial::from_answer`),
  **and handed out once, where a scan of rows hands a page out**, so a checkpoint covers exactly what was folded and a
  caller that resumes keeps its total beside it; `Scan::total` folds every page left
- Since [F167](docs/src/features/client-ordered-scan.md) `client.ordered(ReadingScan::under(placement).from(..).to(..))`
  reads one placement value of a declared table in its declared order (`client/scans/ordered.rs`), its entries or, by
  `ordered_rows`, its whole rows: **a scan of each tablet the value spreads over, one tablet a scan, through the scan
  driver**, so routing, floors, barriers and refusals are a scan's; **no entry is handed out while a tablet not finished
  has none in hand**, and one at or before the last handed out ends the scan; its checkpoint's cursors are **each its
  own tablet's bytes and the last encoding's rest**
- Since [F75](docs/src/features/client-cancel.md) a result stream that ends before its answers
  are all in - dropped, timed out, or failed - cancels what it is still owed on every connection
  that owes it (`client/cancel.rs`, `cancel_owed`). A pooled connection's write half is shared
  (`ConnShared`) so a cancel can reach it after the send returned it to the pool. **Every frame a
  client writes on a pooled connection goes through `ConnShared::write`**, which writes queued
  cancels first; that ordering is what keeps a retry behind its cancel

### Wire Protocol

Every frame begins with an eight byte header - version, message type, two flag bytes and a
32-bit length that counts every byte after it - and a connection opens with a handshake that
carries the schema fingerprint ([F10](docs/src/features/framing-and-protocol-evolution.md),
`docs/src/architecture/wire-protocol.md`).

- Client→Server: `[8-byte header][26-byte trace context, if flagged][rkyv-serialized Queries]`
- Server→Client: `[8-byte header][16-byte query id][48-byte session token, if flagged][16-byte leader hint, if flagged][rkyv-serialized ResponseKinds]`
- Since [F73](docs/src/features/bodies-across-frames.md) a body longer than a frame is a stream,
  between peers that agreed to `CLIENT_CAP_STREAMS` at the hello: an opener (`Queries` or
  `Response` with `Flags::STREAMED`, declaring the length), then `Data` frames
  `[8-byte header][16-byte id][8-byte offset][bytes]` with `Flags::LAST` on the final one. Every
  frame is judged by `stream::Inbound` in `shoal-proto`, and one that breaks its stream ends the
  connection. A bundle that fits the server's frame is framed exactly as before, the server
  routes a streamed bundle only once `BodyAssembly` holds all of it, and `shard/outbox.rs` writes
  whole frames between a long answer's data frames. The client keeps
  `StreamConfig::dedicated_connections` apart for long streams; never send one on the shared pool
- Since [F80](docs/src/features/object-wire.md) an object operation is `ObjectOp` (type 28), a
  fixed little-endian head of 56 bytes then the path and a put's attributes, answered by one
  `ObjectAnswer` (type 29), an 80 byte head and a tail; a put's bytes and a read's range are F73's
  `Data` frames under the operation's id. Sent only on a connection granted `CLIENT_CAP_OBJECTS`
  (bit 4), which a server grants only beside streams. **Neither head is an archive**, a frame that
  cannot be right ends its connection, and a request a bucket does not serve is answered by name.
  On a server an operation is a task on the coordinating shard that sends ordinary queries of the
  bucket's `ObjectMeta` row through the shard's ~~object lane~~ metadata client (`MetaClient`,
  `server/shard/objects/`, `ServerMsg::Internal`, `Front::Internal`); **every internal bundle has a
  fresh v7 id and no meter**, and **an object reply is never passed through `answered`**. Since
  [F86](docs/src/features/replicated-pools.md) the object lane is the peer lane of chunk bytes:
  `ChunkRequest` (type 30) and `ChunkResponse` (31), fixed little-endian heads, never archives.
  Since [F106](docs/src/features/lane-copies.md) a holder writes a read's answer as its head
  (`ChunkReply::bytes_head`) and the buffers its store read it into, one vectored frame, and the
  asker keeps the bytes in the body its link read (`decode_owned`, `ChunkBytes`); **a served answer
  holds its buffers, their draw and its request's room until it is written**, and the glommio fork's
  streams write a vector as one `sendmsg` of at most 1,024 buffers, never with `MSG_ZEROCOPY`. A
  piece's and a unit's bytes are `bytes::Bytes`, shared by every holder's request, sent as parts
  (`encode_parts`) and sliced from the serving lane's body (`decode_shared`): **a request's carried
  bytes are never changed once shared**. A small frame is one segment since, and the kernel probes
  a lone segment's loss only after its minimum RTO, so **the replication and control lanes set
  `TCP_RTO_MIN_US`** (`cluster.transport.rto_min`, 5 ms; `peer::lane_takes_rto_min`): at the kernel's
  200 ms a table's strong reads across hosts had a 110 ms tail beside a full link. **A client's
  connection holds `networking.rto_min` until its first object operation** (`ClientRto`), and **a
  lane of bytes keeps the kernel's**: a connection idle past its timeout restarts its window, which
  at 5 ms on every connection made gets at one in flight 0.61 times as fast
  ([Resolved #304](docs/src/appendix/resolved/lone-frame-loss-probe.md)). Since
  [F112](docs/src/features/object-congestion.md) **an object lane, and a client's connection from its
  first object operation, may run under a named congestion control at both ends**
  (`cluster.transport.object_congestion`, `networking.object_congestion`,
  `ShoalBuilder::object_congestion`; ~~`bbr` unless named~~ the host's unless named since
  [F113](docs/src/features/slow-start-after-idle.md)): a host that refuses it keeps the host's, said
  once, and **its name is judged a word before a unit, run as root, writes it**
  (`sockets::is_congestion_name`). **Never default it to BBR without its retransmissions read**:
  where gets met at one link it resent 15 to 29 times the segments cubic did. Since F113 shoaladm
  keeps every window through an idle with each node's host's `net.ipv4.tcp_slow_start_after_idle =
  0`, in `/etc/sysctl.d/60-<unit>.conf`; **a unit's file carries the host's own value from before any
  Shoal unit set it, and `destroy` puts it back only once no Shoal unit's file remains**
- Since [F144](docs/src/features/scan-pages-on-the-wire.md) a scan's page is `ScanPage` (type 32), answered by one
  `ScanAnswer` (33) under the page's id and its body in F73's `Data` frames of at most `SCAN_DATA_FRAME_BYTES`
  (256 KiB), sent only on a connection granted `CLIENT_CAP_SCANS` (bit 5), which **a node grants only where it answers
  scans, a standalone node before M25, and only beside streams and cancels**. A page's frame is held to
  `MAX_SCAN_PAGE_FRAME` before anything is allocated for it, a frame that cannot be right ends its connection, and a
  page the node will not serve is answered by name. A `Cancel` of a page's id stops it at its next step.
  Since [F147](docs/src/features/scan-link-pace.md) a node reads its interfaces' speeds at its start and every connection
  writing a scan's answer is paced by the kernel (`SO_MAX_PACING_RATE`) to its part of `scans.link_share` (25%) of the
  link it leaves by, the link's rate shared out among the connections streaming one there, at most a data frame unsent
  (`server/link_pace.rs`, `ConnPace` in `write_replies`): **only a connection's own write relay sets its socket's pace**,
  since a descriptor is reused once closed, **a connection counts on its link through a guard**, a whole frame asks the
  pace nothing, and loopback is never paced, **nor a connection whose peer is one of the host's own addresses**, which
  rides loopback whichever of them it reached (Resolved #423). A client's scans ride `scan_pool`, apart from the connections its objects use
- Since [F156](docs/src/features/shard-aggregates.md) a page's body byte may be 2, an aggregate's: its terms (4 bytes each,
  counted at the head's 66..68) between the positions and the spec, and an answer with **no body, never `STREAMED`**, its
  count `rows_out` and each term's value (32 bytes, counted at 76..78) between the map and the position, sent only on a
  connection granted `CLIENT_CAP_SCAN_AGGREGATES` (bit 6). **A term names a field by its position, and every count is
  capped at sixteen before anything is sized by it**
- Since [F75](docs/src/features/client-cancel.md) `Cancel` (type 12) is `[8-byte header][16-byte
  bundle id]`, sent only on a connection granted `CLIENT_CAP_CANCEL` and answered with exactly one
  `Error` frame of code `Cancelled` (33). It covers the arrivals of the bundle on its connection
  before it, bounded by the coordinating shard's attempt counter: the read relay hands it to that
  shard's own queue behind the bundles it read. Every shard reads the node's `CancelBoard`
  (`server/cancel.rs`) before it runs a query and answers a covered one `Cancelled` - **refused,
  never dropped** - and only a read: **a cancel never stops a write**, whose answer alone is
  dropped. `Outbox::cancel` takes back what the relay owes, and every answer carries the
  coordinator's attempt, the flushed path's too.
  **Keep `CancelBoard::covers` one atomic load while the board is empty**; it is on every query's
  path. A `PeerCancel` follows forwards only down a data lane that negotiated `CAP_CANCEL_V1`
  Since [F114](docs/src/features/early-cancel-cut.md) the read relay leaves a cancel for the write
  relay as it reads it (`ReplyBacklog::note_cancel`), which cuts a stream of the bundle already begun
  before its next frame; **no stream of a cancelled bundle opens between its cut and its
  acknowledgement** (`Outbox::hold`), since a client ends its connection on a second opener under an
  id it is still assembling, and the write relay yields between stream frames so the read relay runs

## Configuration (shoal.yml)

```yaml
resources:
  cores: 12                    # Number of cores for shards
  exclude_cores: [12, 13, 14, 15]  # Physical cores to exclude, both SMT threads of each
  memory: "4Gi"                # Memory limit; exceeding it evicts 40% of current usage
  object_cpus: [1]             # F85: one object executor a cpu, needed by any device
  object_memory: 256MiB        # F85: the object budget, carved out of memory before the rows'
  object_cache: 2GiB           # F102: the units reads verified, answered again without a device; F107: an eighth of memory unless set, 0 for none
  scan_memory: 64MiB           # F118: a scan page's buffers, drawn before allocated; 8 MiB a shard unless set (F125), none with scans off; never under the largest row admitted and 64 KiB (F135)
storage:
  default:
    filesystem:
      latency_sensitive:
        path: "/opt/shoal"
      throughput_sensitive:
        path: "/opt/shoal"
  devices:                     # F85: a pool's disks, each a mounted directory, never created
    - {path: /mnt/nvme1/shoal, class: ssd}    # slices, weight, reserve, apply_sync, journal_size, free_files
    - {path: /mnt/hdd0/shoal, class: hdd, journal: /mnt/nvme1/shoal-journal}   # F91: a disk's journal on an SSD
  pools:                       # F80: a bucket's storage, committed at bootstrap
    fast: {class: ssd, redundancy: {replicas: 3}, inline: 16KiB}   # F85: placement_groups; F86: small_writes
    bulk: {class: hdd, media: rotational, redundancy: {replicas: 3}}   # F91: 4 MiB chunks, two losses survived
  buckets:
    Posters: {pool: fast}      # every declared bucket bound, or the start is refused
tracing:
  level: Info                  # Trace/Debug/Info/Warn/Error/Off
scans:                         # F116: a scan's walk pages, admitted apart from the drivers'
  enabled: true
  pages_in_flight: 2
  ceiling: 100MiB              # F119: a second, every shard's scans of one device together
  trickle: 2MiB                # F119: a second, while a foreground read is in flight on the device
  device_time: 75ms            # F128: a device's busy time a second its scans take, at what their reads show a byte costs
  device_reads: 16             # F128: scan reads in flight on a device at once (O146); never under 4 (O155)
  link_share: 25%              # F147: of each link's speed, every scan answer leaving by it together; null for none
```

## Usage Pattern

```rust
// 1. Define table with derive macros
#[derive(ShoalUnsortedTable)]
#[shoal_table(db = "MyDb")]
pub struct MyTable {
    #[shoal(partition)]
    pub id: u64,
    #[shoal(filter)]
    pub name: String,
}

// 2. Define database schema
#[shoal::db]
pub struct MyDb {
    pub my_table: PersistentUnsortedTable<MyTable, FileSystem>,
}

// 3. Start server
let conf = Conf::from_file("shoal.yml")?;
let pool = ShoalPool::<MyDb>::start(conf)?;

// 4. Create client and send queries
let client = Shoal::<MyDbClient>::new("127.0.0.1:12000").await?;
let mut results = client.send(queries).await?;
```

## Key Dependencies

- `rkyv` - Zero-copy serialization (all data types must derive rkyv traits). **0.8.18 at least**: before it,
  its check never held an archived B-tree's or hash table's stored count to what it holds, and both iterators
  trust that count (Resolved #368, #470). Never lower the floor; `shoal-proto`'s `traits::tests` fail on 0.8.12
- `glommio` - Thread-per-core async runtime with DMA filesystem support
- `gxhash` - Fast hashing for partition keys
- `kanal` - Lock-free channels
- `bb8` - Connection pooling
- `openraft` and `base2histogram` - forks beside the repository (`../openraft`, `../base2histogram`), each the
  published crate in its first commit and Shoal's patches after it, entered through the workspace's
  `[patch.crates-io]` as glommio's fork is (O158). Commit a change there on its current branch; never push
