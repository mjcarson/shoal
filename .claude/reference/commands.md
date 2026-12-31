# Build, test and lab commands

Moved verbatim from CLAUDE.md on 2026-11-30 (from 0b94f94d), which now keeps only what every session needs.
Paths are from the repository's root. Add a new command here under its area, never back into CLAUDE.md. Find one by grepping for its F, O, X, M or item number, its test's name or its fixture verb.

## Contents

1. Builds, feature-gated checks and the models
2. The cluster fixture
3. Objects, buckets, archives and sort keys
4. Devices, pools and the object store (F85 to F93)
5. Object reads, lanes, WAL modes and sockets (F96 to F113)
6. Conditional writes, cancels, connections, storage faults, the WAL and the control plane
7. Spikes: Q1/Q13, X4, X5, X2, X21 and M27's order index
8. Spikes: X6, X7, X10, M12's buckets, X3, X8, X24 and X25
9. Scans spikes and lab runs: X16 to X19, M23's exit and its items, X44, O156, X20 and O161
10. Spikes: the object load (X9's successor) and X11 to X15
11. Deploying, the TMDB example and shoaladm bench
12. Scans (F115 to F169) and their lab exits (M24 to M27)
13. Other stores' S3 endpoints and the store comparison
14. bench-dataset

## 1. Builds, feature-gated checks and the models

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
# and the volume model beside them (X23, x23-actors, 2026-12-30): the writer lane's actors in src/volume/, a
# generator and a builder. A seed replays to the same history, every coverage count fires across 16 seeds a
# configuration, and the crate depends on serde and serde_json alone; its saved schedules
# (schedules/volume/) and search are x23-schedules' and x23-search's
cargo test -p shoal-model --test volume_model
cargo test -p shoal-model --lib volume::
# its oracles (x23-oracles, 2026-12-31): each of P27 to P34 and the progress check failing a history written
# by hand to break it, and the safe seeds breaking exactly what volume_model.rs's KNOWN list holds by found node.
# A KNOWN entry leaves in the change that fixes its hole; the test names any break nobody filed
cargo test -p shoal-model --test volume_oracles
cargo test -p shoal-model --test volume_model the_oracles_pass_the_safe_policys_seeds

```

### Where an in-process timing's shards run (item 472)

A `taskset` around a timing places only the test's own threads: every executor pins itself to the cpu its conf chose
from every online cpu, which put a one-shard node on europa's cpu 16, beside the tmdb node's object executor. Every
node-starting timing in `shoal/tests/` places its conf with `utils::place_timing` and prints where its shards ran with
`utils::report_placement` (`placement:` lines). Its shards keep off, in order: the cores the timing's own variable
names (`SHOAL_O173_EXCLUDE_CORES`, `PAGE_HOLD_EXCLUDE_CORES`, ...); else those `SHOAL_TEST_EXCLUDE_CORES` names (`0-7`
or `0,1,2,3`); else core 0, every core another process's user thread is pinned to, and the run's own `taskset`'s cores.
So the `taskset` places the client and the helper the shards: under `taskset -c 12-14` on europa, with the tmdb node and
reef up, a one-shard timing runs on cpu 8. Never call `place_timing` in a conf builder ordinary tests share.

```bash
# the helper's own rows: a core another process pins, and the client's cores, are kept off
cargo test -p shoal --test timing_placement
# a timing run so, its placement printed (F155's, release, europa)
SHOAL_FIELDS_DIR=/optane/f155 taskset -c 12-14 cargo test --release -p shoal --test fields_records -- --ignored --nocapture \
    what_a_listing_reads_an_entry
# its shards' cores named instead of found
SHOAL_TEST_EXCLUDE_CORES=0-7 taskset -c 12-14 cargo test --release -p shoal --test fields_records -- --ignored --nocapture \
    what_a_listing_reads_an_entry
```

## 2. The cluster fixture

```bash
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
# SHOAL_CHILD_LOG_LEVEL=info logs less than the DEBUG default, which slows a logged row enough to hide a race (LOG_LEVEL in loop.sh);
# INFO everywhere hid item 475's race too (0 in 62, 1 in 20 without logs), so a value that is not a level is taken as a
# tracing filter's directives, logging the modules a row needs and hardly anything else (Resolved #475), e.g.
#   SHOAL_CHILD_LOG_LEVEL=warn,shoal_core::server::shard::objects::scrub=info,shoal_core::server::control::plane=info
# item 432: a start's initialization refused or past 2 s takes every node's CONTROL_METRICS (its standing, its changes of
# standing with their times, its consensus answers' times on both ends, its vote saves) into its failure, printed whole
# on stderr; SHOAL_FIXTURE_STARTS=<absolute file> appends one JSON line a start (test, elapsed_ms, tries, and those
# metrics when slow or refused), so a loop counts the near misses of rounds that pass. A NotLeader names how its
# proposal's search ended, and the child's admin helper lists each try's length and end
SHOAL_FIXTURE_STARTS=$PWD/target/lab/<x>/starts.jsonl cargo test -p shoal --test cluster_fixture -- --test-threads 6 <rows>
cargo test -p shoal --test cluster_fixture an_initialization_without_a_leader_names_every_nodes_control_metrics

```

## 3. Objects, buckets, archives and sort keys

```bash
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
SHOAL_FIELDS_DIR=/optane/f155 taskset -c 12-14 cargo test --release -p shoal --test fields_records -- --ignored --nocapture \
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
# a shard leading several groups whose copies stalled at once asks for one repair at a time and reads each answer, an
# ask refused stale asked again once its map moves past that version: node zero's lead weight puts every Note group's
# lead on it, and node one's copies of two stall together and are both lifted in seconds, where the second waited out
# the 30 s retry (Resolved #469)
cargo test -p shoal --test cluster_fixture -- --test-threads 6 stalled_copies_of_two_groups
# sort keys of any type (Resolved #42, #207): every key shape a sorted table may order by - integers, a uuid, an
# option, a tuple of fields, a schema's own type - resident, archived and over a restart, a partition walked in
# pieces by an integer key, and SHQL naming a composite key by a point on every field; `SortKey`'s archived order
# held by `check_sort_key_order`. chrono's times are `shoal::time` behind `shoal`'s `chrono` feature (F131), which
# `shoal`'s tests take through a dev-dependency and `shoal-client-check` takes for a time key in a client-only build
cargo test -p shoal --test sort_key_types --test sort_key_times --test shql
cargo test -p shoal-proto --lib --features chrono -- sort_key time::
# a composite partition key named by SHQL (Resolved #41): the parsed get held to the typed get's bytes with no engine, a key
# in part refused by name, and the same rows off a live node of both table kinds
cargo test -p shoal-client-check --no-default-features --test client_half -- composite
cargo test -p shoal --test composite_partition_keys
# a projection may leave its table's partition key out (Resolved #365): one of a payload alone and one of a sort key
# alone answer gets in their partitions' order across shards, out of an archive and through SHQL. A projection that
# marks its key is held to its row's by type, and `ShoalProjection` does not require `PartitionKeySupport`
cargo test -p shoal --test persistent_unsorted_table --test persistent_sorted_table a_projection_without_its_partition_key

```

## 4. Devices, pools and the object store (F85 to F93)

```bash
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
# (item 330); `REFUSE_SCRUB_OWNER_READS <n>` refuses a node's next scrub reads of a chunk's owner for now, and answers
# `left`, how many of those asked before were left: none taken says no scrub judged an orphan there (Resolved #475);
# every pass's *a scrub pass finished* line counts the holders it `passed_over` (down in its map) and left `unlisted`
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

```

## 5. Object reads, lanes, WAL modes and sockets (F96 to F113)

```bash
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
# a lead is handed back only to a copy that has applied what it was told committed (item 494): `HOLD_APPLIES on|off`
# holds every batch a node's group machines are handed on openraft's state machine task, off the loop, so its copies
# are fed and matched and apply nothing (`faults::hold_applies`); the row pauses node one with its applies held, writes
# past it, and judges by nodes zero's and two's views that no group it still applies is handed to it, then that it
# leads its share once let go; `MayLead`'s rule and the handback's reading of an unanswered ask are unit tests
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_lead_is_handed_back_only_once_its_member_has_applied \
    a_returning_node_is_handed_back_its_groups leads_follow_the_members_lead_weights \
    a_node_under_the_append_reserve_leads_nothing_and_serves a_node_with_slow_links_hands_its_leads_on \
    a_routed_clients_strong_reads_follow_a_lead_moved_back
cargo test -p shoal-core --lib a_copy_still_applying_may_not_lead an_unanswered_may_lead_keeps_the_lead
# a row that acts on a move at a phase holds it there, never reads the phase once and acts after it (item 490):
# `MOVE_HOLD_BEFORE <phase> [group hex] | none | status` holds a node's move drivers - of one group, or of any - before
# they commit the phase, and answers `held` and how many wait (`waiting`), as `MOVE_CRASH_AT` dies just after one; the
# learner rows hold the write's group before `reconfiguring` across their cut and judge that group alone
cargo test -p shoal --test cluster_fixture -- --test-threads 6 learner_never_counts_before_configuration_commit \
    a_learners_copy_refuses_a_scan_page a_get_at_one_never_reads_a_learners_copy a_scan_never_reads_a_learner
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

```

## 6. Conditional writes, cancels, connections, storage faults, the WAL and the control plane

```bash
# conditional writes on every table kind of a standalone server (F68); the replicated half - a
# race through three nodes, a refused retry, a compaction and restart, the wire 7 gate - is four
# `conditional` tests in the fixture. a cluster refuses one until `activate 7`. one held to any field
# (F190, `if_holds`) needs `activate 32`: `held_write` in the fixture, and `frozen_bytes` after any
# change to `WriteCondition`. one held to a `NaN` (F185) needs `activate 39`: its gate is `shoalctl_nonfinite_floats`'s, on a
# cluster of one (ports 24825 and 24826), and what is the same is `held::tests` in shoal-proto
cargo test -p shoal-proto --lib held::
cargo test -p shoal-client-check --test nonfinite_floats
cargo test -p tmdb-dataset --test shoalctl_nonfinite_floats
cargo test -p shoal --test conditional_writes
cargo test -p shoal --test cluster_fixture -- --test-threads 6 conditional held_write
cargo test -p shoal-core --lib frozen_bytes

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
# a cut member held its leader's forced purge through openraft's backoff (item 464): the row, the network's pace (a
# heartbeat while its group is forced, openraft's otherwise) and the fork's pick of a command before a commit sync
cargo test -p shoal --test cluster_fixture -- retention_and_recovery_memory_are_bounded
cargo test -p shoal-core --lib a_failing_members_appends_are_tried_every_heartbeat_while_forced
(cd ../openraft && cargo test --lib a_pending_command_goes_before_a_commit)
# and a retry to a member that does not answer reads nothing (O221): while a backoff holds the fork's stream sends the
# member's matching point alone, and reads its batch once an answer clears it. The row counts the appends nodes zero and
# one send a cut node two from their `GROUPS` answers' per-shard `appends`, and prints them as `o221:` with --nocapture.
# A run in the fork dirties its tracked target/: `git checkout -- target/ && git clean -fdq -- target/debug/incremental/`
cargo test -p shoal --test cluster_fixture -- a_cut_member_is_sent_no_entries_until_it_answers --nocapture
(cd ../openraft && cargo test --lib a_retry_backing_off_reads_no_entries_until_answered)

# the control plane's two conformance suites and its crash test (F37): the glommio runtime under
# openraft's own suite, the control store under openraft's storage suite, and a torn append
cargo test -p shoal-core control

```

## 7. Spikes: Q1/Q13, X4, X5, X2, X21 and M27's order index

```bash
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

# the X45 spike: an image drawn by ratatui-image in seven terminals, plain, in tmux and zellij and over
# ssh, a screenshot a stage. NOT a workspace member, for X4's reason. Its record is reef's page
# future-work/shoalctl/images.md. The matrix needs docker and the host's zellij, builds a 2 GB image
# the first time, and runs two containers a terminal at two cpus each; judge it by the sheets it draws
# in target/matrix/<terminal>/sheet.png, never by the protocol it prints
cd shoal-spike-images && cargo test --release
cd shoal-spike-images && cargo build --release && target/release/shoal-spike-images gen target/images
shoal-spike-images/target/release/shoal-spike-images show shoal-spike-images/target/images/photo.png --named   # here, a key a stage
shoal-spike-images/target/release/shoal-spike-images time shoal-spike-images/target/images/photo.png           # the page's costs
shoal-spike-images/lab/matrix.sh                                             # the crate's own detection
ARGS=--named OUT=target/named TERMS="kitty wezterm xterm-ops" WAYS="ssh ssh-tmux zellij-ssh" \
    shoal-spike-images/lab/matrix.sh                                         # by the terminal's name
shoal-spike-images/lab/matrix.sh clean                                       # removes the lab's image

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

```

## 8. Spikes: X6, X7, X10, M12's buckets, X3, X8, X24 and X25

```bash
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

# the X24 spike's holder (x24-holder, 2026-12-30): one glommio executor a host that journals W17/W19 lane
# records with X8's ring journal and group commit, answers each write-through (FUA, once its journal
# syncs) or write-back (at once), syncs every write answered before a Flush, applies in the background
# into lane chunks by block label (--in-place-sync each|batch, as X8's supplement) and serves reads,
# stats and X8's sync-floor probe. Its own workspace crate, shoal-spike-lane, on port 13500: the
# product's mutual kTLS with --cert, --key and --ca, plain TCP without. It refuses a --dir that holds
# anything, so it never wipes one. A Forward (2026-12-31) is a write and up to seven peers: the holder
# journals it and sends it on to each peer on lanes of its own (its own leaf under kTLS, so a peer's
# leaf names the address it is dialled at), answering each position written, refused or unreachable
# with its time from the last payload byte. The writer (x24-writer, 2026-12-31) runs --depth
# closed-loop workers, write numbers under one writer number (the Unix ms unless --writer-number),
# a write's stripe and first block from its number alone (--stripes, --blocks 1-256, --seed); --send
# fan to every --holder name=addr at once, or --send forward through --via (default the first),
# whose two copies go on the via holder's link; --mode through (FUA) or back with --flush-every N
# (every holder flushed directly, timed apart). Latencies inside --window after --warmup (or to
# --writes N), each holder's counters before and after (device bytes a byte; ring_waits warned on,
# so size --ring-bytes well past depth by the largest write), --iface's tx/rx bytes, then every
# stripe touched read whole from every holder against the run replayed (--skip-read-back skips it);
# a miss or a mismatch exits non-zero after the report (stderr, and JSON at --out). The lab run is
# x24-run (below); the design is docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways
CARGO_TARGET_DIR=target/lab/x24/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-lane --bins --examples
reef test -p shoal-spike-lane                                    # ~~34~~ 44 tests (X25), every holder in process under target/
target/lab/x24/znver1/release/x24-holder --listen 127.0.0.1:13500 --dir /optane/x24-holder-<date> \
    --ring-bytes 67108864 --io-memory 16777216               # add --in-place-sync batch, or --cert --key --ca
target/lab/x24/znver1/release/examples/holder_check --addr 127.0.0.1:13500   # a write, flush and read back
# the smoke run: three holders on 127.0.0.1:13500-13502 (dirs under target/lab/x24/smoke/, removed after),
# then both ways, through and back, at depths 1 and 32; read back passes and ring_waits is 0
target/lab/x24/znver1/release/x24-writer --holder h0=127.0.0.1:13500 --holder h1=127.0.0.1:13501 \
    --holder h2=127.0.0.1:13502 --send forward --via h0 --mode back --flush-every 64 --depth 32 \
    --blocks 1 --stripes 64 --warmup 1 --window 2 --iface lo --out target/lab/x24/smoke/fwd.json
# the lab run (x24-run, 2026-12-31): shoal-spike-lane/results/x24-lab.sh, predictions first in
# x24-predictions.md. Three legs a round: lab (the writer on europa, holders on europa's Optane and
# titan's and hyperion's 970 EVO over 1 GbE), loop (three holders on europa's loopback, on the
# Optane), each with five arms at 4 KiB and depths 1 and 32 (the object store's patch100 into 1 MiB
# objects at small_writes 64KiB and 0, on a bench cluster deployed fresh for each from
# examples/tmdb_dataset with SHOAL_BIN_DIR/SHOAL_DEPLOY_HOME under target/lab/x24, ports 13600-13602
# moved to 13700-13702; lane write-through; write-back with a flush every 32, and with none), and fwd
# (the writer on titan, holders hyperion and two on europa's Optane, write-through fanned out against
# forwarded through hyperion, 4 KiB to 1 MiB). Mutual kTLS everywhere (examples/x24_certs mints a
# leaf a name=ip). Holders are system units x24-holder-<name> on fresh directories under /optane/x24
# and /xfs/x24, primed with 4096 writes so every chunk exists before a cell is timed. Every cell
# writes its JSON, log and a facts JSON (each host's drive, data device and link counters) to
# ../shoal-benchmarks/shoal-spike-lane/results/x24, and x24-cells.txt marks ring waits, misses and
# mismatches. It holds every host's tmdb node, e2scrub, fstrim and apt timers and the governor, and
# puts them back on every way out; never reef.service, cpu 15/31 or port 11180. About 50 minutes a round
sh shoal-spike-lane/results/x24-lab.sh snapshot && sh shoal-spike-lane/results/x24-lab.sh build
sh shoal-spike-lane/results/x24-lab.sh certs && sh shoal-spike-lane/results/x24-lab.sh stage
sh shoal-spike-lane/results/x24-lab.sh check
QUICK=1 ROUNDS=1 OUT=target/lab/x24/quick sh shoal-spike-lane/results/x24-lab.sh start   # every cell once, short
sh shoal-spike-lane/results/x24-lab.sh start          # the four rounds, in the unit x24-lab; then status
sh shoal-spike-lane/results/x24-lab.sh stop           # ends it early, the hosts put back; RESUME=1 start carries on
sh shoal-spike-lane/results/x24-lab.sh fetch          # x24-report.md, copied into shoal-spike-lane/results
sh shoal-spike-lane/results/x24-lab.sh teardown && sh shoal-spike-lane/results/x24-lab.sh verify
python3 -I shoal-spike-lane/results/x24-report.py ../shoal-benchmarks/shoal-spike-lane/results/x24   # medians, ranges, verdicts

# the X25 spike (a volume pool's geometry, 2026-12-31) on the same crate: x24-holder --geometry 1m4k
# (X24's, the default: 1 MiB stripes of 4 KiB units, two entry blocks), 4m64k (4 MiB stripes of
# 64 KiB units, a label a block and a crc64 a unit, five entry blocks; an apply reads each unit it
# lays a block into and does not lay whole once another of its blocks was written, and a read reads
# and verifies whole units) or 4m4k (4 MiB stripes of 4 KiB units, seven entry blocks). A run still
# names at most 256 blocks (MAX_FRAME unchanged), so a 4 MiB stripe is read in four; a holder refuses
# a run past its own stripe and a chunk of another geometry. Its stats name its geometry and count
# apply_reads, apply_read_bytes and device_read_bytes. x24-writer --geometry must match every holder's
# (refused before anything is sent); --place fill writes the volume in order, every block once (whole
# stripes, so --blocks divides the stripe: precondition with --blocks 256); --op read times random
# --blocks reads at --depth, each block's label set and bytes its label's (a filled volume only;
# fan alone, never fill). x25-list times a chunks directory's listing as W20's rebuild, backfill and
# light scrub read it: each chunk's header and entry blocks in one O_DIRECT read, --depth at a time on
# one executor (--cpu), seconds a stripe and a TiB, bytes read, labels found and st_blocks against
# length; run it on a directory no holder writes, after drop_caches, for a cold listing. The design is
# docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry
target/lab/x25/znver1/release/x24-holder --listen 127.0.0.1:13510 --dir /optane/x25/4m64k --geometry 4m64k \
    --ring-bytes 67108864 --io-memory 16777216
target/lab/x25/znver1/release/x24-writer --holder g=127.0.0.1:13510 --geometry 4m64k --place fill \
    --blocks 256 --stripes 2048 --mode back --depth 8 --writes 8192 --skip-read-back   # 8 GiB, every block once
target/lab/x25/znver1/release/x24-writer --holder g=127.0.0.1:13510 --geometry 4m64k --op read \
    --blocks 1 --stripes 2048 --depth 32 --warmup 5 --window 20 --out read.json
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches
target/lab/x25/znver1/release/x25-list --dir /optane/x25/4m64k/chunks --geometry 4m64k --depth 32 --cpu 17 --out list.json
# the lab run (X25, 2026-12-31): shoal-spike-lane/results/x25-lab.sh, predictions first in
# x25-predictions.md. Two legs side by side: evo (titan's 970 EVO, /xfs/x25, holders at cpu 1, the writer
# on 2-7) and optane (europa's Optane, /optane/x25, holders at cpu 17, the writer on 13,14,29,30), three
# holders a host on 127.0.0.1:13510-13512, one a geometry, under mutual kTLS (examples/x24_certs). Each
# holder is filled whole (8 GiB), then four rounds of write-through, write-back and reads at depths 1
# and 32, then cold listings after the holders stop. 77 minutes; never build on europa while it runs.
# Data in ../shoal-benchmarks/shoal-spike-lane/results/x25, the report written by fetch
sh shoal-spike-lane/results/x25-lab.sh snapshot && sh shoal-spike-lane/results/x25-lab.sh build
sh shoal-spike-lane/results/x25-lab.sh certs && sh shoal-spike-lane/results/x25-lab.sh stage && sh shoal-spike-lane/results/x25-lab.sh check
QUICK=1 ROUNDS=1 OUT=target/lab/x25/quick sh shoal-spike-lane/results/x25-lab.sh start   # about 4 minutes
sh shoal-spike-lane/results/x25-lab.sh start && sh shoal-spike-lane/results/x25-lab.sh status
sh shoal-spike-lane/results/x25-lab.sh fetch && sh shoal-spike-lane/results/x25-lab.sh teardown && sh shoal-spike-lane/results/x25-lab.sh verify

```

## 9. Scans spikes and lab runs: X16 to X19, M23's exit and its items, X44, O156, X20 and O161

```bash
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
# O181 (2026-11-30): a scan's map read ahead only through its own page's tablets, M23's Big rounds through client pages, the
# commit before (wt-before) against O181's (wt-after), ABBA twice. Both worktrees sit in target/lab/o181-ab beside links to
# glommio, openraft and base2histogram, each built by `build` one after the other. `ab-report.py big` reads the Zen1
# members' map figures since O181; the predictions are shoal-spike-scan/results/o181/predictions.md and the record
# docs/src/future-work/scans/map-ahead-own-tablets.md
# `build` looks for its glommio link in $LAB, and `start` checks $BUILD before a round's side sets it, so both are named
LAB=target/lab/o181-ab BUILD=$PWD/target/lab/o181-ab/wt-before sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o181-ab BUILD=$PWD/target/lab/o181-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o181 sh shoal-spike-scan/results/m23-lab.sh snapshot
QUICK=1 BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o181-ab/wt-before AB_B=$PWD/target/lab/o181-ab/wt-after \
    BUILD=$PWD/target/lab/o181-ab/wt-after LAB=target/lab/o181-quick OUT=target/lab/o181-quick/out \
    sh shoal-spike-scan/results/m23-lab.sh start
BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o181-ab/wt-before AB_B=$PWD/target/lab/o181-ab/wt-after \
    BUILD=$PWD/target/lab/o181-ab/wt-after LAB=target/lab/o181 OUT=../shoal-benchmarks/shoal-spike-scan/results/o181 \
    sh shoal-spike-scan/results/m23-lab.sh start
LAB=target/lab/o181 OUT=../shoal-benchmarks/shoal-spike-scan/results/o181 BUILD=$PWD/target/lab/o181-ab/wt-after \
    sh shoal-spike-scan/results/m23-lab.sh fetch
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o181/m23 > shoal-spike-scan/results/o181/report.md
# O194 (2026-12-09): every unit at mimalloc's periodic collection's ceiling (MIMALLOC_GENERIC_COLLECT=1000000), judged on
# each node's resident set and evictions beside the cell. One build at the change, both sides: side A takes mimalloc's
# 10,000 back through the drop-in NODE_ENV writes, whose Environment= overrides the unit's, and every node's env.txt shows
# which ran. Run once at the cell's 6 GiB and once pressed (NODE_MEMORY under the cell's peak, a LAB of its own), each with
# a quick pass first, its captures moved aside after its fetch. LAB and BUILD absolute (`build` cds into BUILD). The
# predictions are shoal-spike-scan/results/o194/predictions.md and the record shoal-spike-scan/results/o194/README.md
L=$PWD/target/lab/o194
LAB=$L BUILD=$L/wt sh shoal-spike-scan/results/m23-lab.sh build      # and snapshot, check
LAB=$L BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_A=$L/wt AB_B=$L/wt AB_A_ENV="MIMALLOC_GENERIC_COLLECT=10000" \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o194/lab sh shoal-spike-scan/results/m23-lab.sh start   # QUICK=1 first
LAB=$PWD/target/lab/o194-pressed NODE_MEMORY=<MiB> BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_A=$L/wt AB_B=$L/wt \
    AB_A_ENV="MIMALLOC_GENERIC_COLLECT=10000" OUT=../shoal-benchmarks/shoal-spike-scan/results/o194/lab-pressed \
    sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o194/lab/cell \
    > shoal-spike-scan/results/o194/lab-report.md                       # and lab-pressed into lab-pressed-report.md
cargo test -p shoal-core --lib --features loop-profile loop_profile
# and a shard's tick and a sealed segment's sweep timed by their parts in that build (O160): the tick a kind of its own
# (`message:Tick`) and each of its steps a `tick:*` part, a sweep's parts named by whoever asked, `sealed:*` for a sealed
# segment's message and `sweep:*` for every other
cargo test -p shoal --features loop-profile --test cluster_fixture -- --test-threads 6 a_ticks_and_a_sealed
# O199 (2026-12-12): the tick's replication report timed by its `report:*` parts in that build and built a step at a time on
# the loop's second inbox, each step's parts and its whole hold (`step:report`) held to the steps' counts by the same row;
# the report built in place and sent behind an `Arc`, the control thread's view held to each shard's own report (any
# build), the two counters it reads in place of a copy or a walk, and the usage version a group's sum is kept against
cargo test -p shoal --test cluster_fixture -- --test-threads 6 a_replication_view_holds_each_shards_own_groups
cargo test -p shoal-core --lib -- a_groups_usage_summed_in_place the_delta_heap_kept a_maps_usage_version control::stats::
# and its lab A/B (2026-12-12): the cell alone side against side, both sides `loop-profile` builds (`cargo build --release -p
# shoal-spike-scan --features loop-profile` in each worktree, znver1, into its own target/deploy, one after the other), A at the
# parts alone (e9248cb2) and B at the steps (c866ad9d); o199-report.py prints each member's report hold (A's tick:report, B's
# step:report), its parts and the tick, side against side. A quick pass of each B first (QUICK=1), its captures moved aside
L=$PWD/target/lab/o199
LAB=$L BUILD=$L/wt-a CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-b AB_ORDER="A B B A A B B A" \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o199/lab sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o199-report.py target/lab/o199/captures
# O222 (2026-12-21): a hand-off's steps counted in that build by what they did (`handoff:finish`, `handoff:faulted`,
# `handoff:clean`), their faults and the 2 MiB regions of a list their pushes reached first, each step past 128 µs logged
# whole (`O222STEP` at WARN); and a hand-off's frame lists taken from room its shard's thread keeps (`wal::kept`)
cargo test -p shoal-core --lib -- wal::kept shard::handoff
# its attribution, side A alone traced on every host by o222-faults.bt (FAULTTRACE=1: the node's huge-page faults with
# their allocation, its direct compactions and reclaims, each host's free 2 MiB blocks around each round, and its
# O222STEP lines from its journal), then its A/B, the attribution's captures moved aside first; FEATURES reaches the
# script's cargo build
L=$PWD/target/lab/o222
LAB=$L BUILD=$L/wt-a FEATURES=loop-profile sh shoal-spike-scan/results/m23-lab.sh build    # and wt-b, after it
LAB=$L BUILD=$L/wt-a CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-a AB_ORDER="A A" FAULTTRACE=1 \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o222/attribution sh shoal-spike-scan/results/m23-lab.sh start
LAB=$L BUILD=$L/wt-b CELL_ONLY=1 AB_A=$L/wt-a AB_B=$L/wt-b AB_ORDER="A B B A A B B A" FAULTTRACE=1 \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o222/lab sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/o222/report.py target/lab/o222/captures   # captures-attribution for the first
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

```

## 10. Spikes: the object load (X9's successor) and X11 to X15

```bash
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

```

## 11. Deploying, the TMDB example and shoaladm bench

```bash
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
```

## 12. Scans (F115 to F169) and their lab exits (M24 to M27)

```bash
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
cargo test -p shoal-core --lib a_bulk_depth_on_a_device_is_raised_to_its_floor   # a_scans_reads_on_a_device_are_raised_to_their_floor before F175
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
# and a get of a partition in pieces with a fragment over it decodes each piece and then folds each fragment over the
# decoded copy in the loader's task, a step a record (O228): `ArchiveMap::read_loadable` hands the chain on as its records
# (`Loadable::Chain`) where the table gave the map its decode and its fold, and `SortedPartition::fold_counted` keeps the
# copy's size by each row's delta. `piece_merges`' two rows stretch each record's decode (`fold_chain`'s too, so the tree
# before fails them), and `PAGE_HOLD_PATHS=chain` times the `get` path's partitions, each with one line merged as a
# fragment over its pieces before the run; `shoal-spike-scan/results/o228/run.sh` runs its two sides
cargo test -p shoal-core --lib fragments_folded_one_at_a_time_count_what_a_fold_does
cargo test -p shoal --test piece_merges -- --nocapture a_get_of_pieces_under_a_fragment a_gets_merge_of_pieces_under_a_fragment
PAGE_HOLD_PATHS=chain PAGE_HOLD_SIZES=64 PAGE_HOLD_BOUNDS=1024 PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o228 \
    SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
# and a page's merge and task polls past 100 µs are recorded by their parts while a test records them (item 471):
# `faults::record_long_polls` keeps each as a `LongPoll` (its kind, its start on the monotonic clock, its wall split by
# `step_clock::enter_poll_part` into heads, answers, fit, resident, read, look, strip, fold, hand-out for a merge and walk,
# validate, count, rows, chunk, release for a task), one load a poll and an entry while none does; `PolledCpu::of` polls
# the two. Every `page_holds` arm records over its window beside the pages and prints the long polls by the part that held
# each, and each beside the get in flight across its end: whether a get waited for it, and how long
cargo test -p shoal --test scan_encodes a_long_polls_parts_are_recorded
PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/i471 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
    taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture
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
# and O178 (2026-11-30, measured and not taken): the cell alone at a client's minimum RTO, an item's `,rto=<duration>`
# rendering `networking.rto_min` (`0ms` the kernel's) and `,quickack=1` giving europa a host route to the node set
# `quickack 1` for the arm, removed after it and on every way out; the report's O178 table reads both hosts' probes,
# DSACKs and segments and every connection's `rto` and `ato`. The record is link-pace.md's "The client's minimum (O178)"
PACE_ONLY=1 ROUNDS=4 LAB=target/lab/o178 SHARES="rto20=cell,rto=20ms rto50=cell,rto=50ms kernel=cell,rto=0ms quick=cell,quickack=1" \
    sh shoal-spike-scan/results/m24-exit-lab.sh start    # snapshot, build, check and QUICK=1 first; then fetch, verify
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
# O182 (2026-12-01), a client's default of one scan stream a shard: on M24's exit harness at HEAD, a scan alone at one
# and two streams a shard resident and archived, and the cell beside a resident scan at each and alone, six rounds.
# Every arm names its streams. The rule and predictions are shoal-spike-scan/results/o182/predictions.md; `x39-report.py
# o182` prints the verdict. If it takes O182, M23's Big rounds run the commit before against O182's as O181's did.
LAB=target/lab/o182 OUT=../shoal-benchmarks/shoal-spike-scan/results/o182/standalone sh shoal-spike-scan/results/m24-exit-lab.sh snapshot
LAB=target/lab/o182 OUT=../shoal-benchmarks/shoal-spike-scan/results/o182/standalone sh shoal-spike-scan/results/m24-exit-lab.sh build
# the quick round in a LAB of its own, its own snapshot, the build's worktree named, and verify after it
LAB=target/lab/o182-quick OUT=target/lab/o182-quick/out BUILD=$PWD/target/lab/o182/wt sh shoal-spike-scan/results/m24-exit-lab.sh snapshot
QUICK=1 ONE_STREAM_ONLY=1 LAB=target/lab/o182-quick OUT=target/lab/o182-quick/out BUILD=$PWD/target/lab/o182/wt \
    sh shoal-spike-scan/results/m24-exit-lab.sh start
ONE_STREAM_ONLY=1 ROUNDS=6 LAB=target/lab/o182 OUT=../shoal-benchmarks/shoal-spike-scan/results/o182/standalone \
    sh shoal-spike-scan/results/m24-exit-lab.sh start     # then status, fetch, verify with the same LAB and OUT
python3 -I shoal-spike-scan/results/x39-report.py o182 ../shoal-benchmarks/shoal-spike-scan/results/o182/standalone/captures \
    > shoal-spike-scan/results/o182/standalone-report.md
# and O182's cluster A/B: the commit before (wt-before, 0e7d0c1b) against O182's (wt-after, 629be441), both in
# target/lab/o182-ab beside links to glommio, openraft and base2histogram, built one after the other
LAB=target/lab/o182-ab BUILD=$PWD/target/lab/o182-ab/wt-before sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o182-ab BUILD=$PWD/target/lab/o182-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o182-cluster BUILD=$PWD/target/lab/o182-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh snapshot
BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o182-ab/wt-before AB_B=$PWD/target/lab/o182-ab/wt-after \
    BUILD=$PWD/target/lab/o182-ab/wt-after LAB=target/lab/o182-cluster OUT=../shoal-benchmarks/shoal-spike-scan/results/o182/cluster \
    sh shoal-spike-scan/results/m23-lab.sh start          # QUICK=1 first in a LAB of its own; then fetch, verify
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o182/cluster/m23 \
    > shoal-spike-scan/results/o182/cluster-report.md
# O187's cluster A/B, as O182's: the commit before with O187's figures (wt-before, d699fb57) against O187's batch by
# reach (wt-after, 771bfc28), in target/lab/o187-ab; BUILD names a side's worktree, or the run stops at its first check.
# Every host's root under 85% or the run refuses (free / first: the weekly cargo-target-sweep, incremental)
LAB=target/lab/o187-ab BUILD=$PWD/target/lab/o187-ab/wt-before sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o187-ab BUILD=$PWD/target/lab/o187-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh build
BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o187-ab/wt-before AB_B=$PWD/target/lab/o187-ab/wt-after \
    BUILD=$PWD/target/lab/o187-ab/wt-before LAB=target/lab/o187-cluster OUT=../shoal-benchmarks/shoal-spike-scan/results/o187/cluster \
    sh shoal-spike-scan/results/m23-lab.sh start          # snapshot first; QUICK=1 in a LAB of its own; then fetch, verify
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o187/cluster/m23 \
    > shoal-spike-scan/results/o187/cluster-report.md   # each member's dry seconds, paced MiB/s while reading, tablets taken
python3 -I shoal-spike-scan/results/ab-report.py pace ../shoal-benchmarks/shoal-spike-scan/results/o187/cluster/m23 \
    > shoal-spike-scan/results/o187/pace.md             # every member's pace, europa's since O187
# O209's cluster A/B, as O187's: the commit before (wt-before, c5b2dc45) against a stream's batch taken nearest in key
# order (wt-after, the predictions' commit 386f6565, its code ad7a8ca8), in target/lab/o209-ab beside the three links.
# The rule and predictions are shoal-spike-scan/results/o209/predictions.md, committed before any round
reef test -p shoal-client --lib -- scans::cluster                      # the driver's tests, O209's two among them
LAB=target/lab/o209-ab BUILD=$PWD/target/lab/o209-ab/wt-before sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o209-ab BUILD=$PWD/target/lab/o209-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh build
BIG_ONLY=1 AB_SIDES=1 AB_ORDER="A B B A A B B A" AB_A=$PWD/target/lab/o209-ab/wt-before AB_B=$PWD/target/lab/o209-ab/wt-after \
    BUILD=$PWD/target/lab/o209-ab/wt-before LAB=target/lab/o209-cluster OUT=../shoal-benchmarks/shoal-spike-scan/results/o209/cluster \
    sh shoal-spike-scan/results/m23-lab.sh start          # snapshot first; QUICK=1 in a LAB of its own; then fetch, verify
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o209/cluster/m23 \
    > shoal-spike-scan/results/o209/cluster-report.md   # the Zen1 members' map bytes a read and a partition, cached pages
python3 -I shoal-spike-scan/results/ab-report.py pace ../shoal-benchmarks/shoal-spike-scan/results/o209/cluster/m23 \
    > shoal-spike-scan/results/o209/pace.md             # each device's busy ms a MiB and KiB a read
# O210 (2026-12-15): a sorted partition a write starts where the archive map rules its key out is whole, so a walk or
# scan of it reads no archive once merged; and the test of Resolved #80 arms faults::sorted_partitions_over_disk to
# start its partitions as every one started before. tablet_walk's rows and their scan twins, and disk_lookups' two,
# which run one at a time in their binary
reef test -p shoal --test tablet_walk -- fresh_sorted_partitions_walk_from_memory_once_merged
reef test -p shoal --test disk_lookups
# O210's A/B in process on europa: side A the commit before (abcf1b45, worktree ../shoal-o210-a) and side B O210's code
# commit, each what_an_encode_step_costs (scan_cpu) built in release as one codegen unit into target/lab/o210/<side>,
# one after the other, each build's log at target/lab/o210/build-<side>.log where inproc.sh finds its binary
(cd ../shoal-o210-a && CARGO_TARGET_DIR=$PWD/../shoal/target/lab/o210/a CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    cargo test --release -p shoal --test scan_cpu --no-run > ../shoal/target/lab/o210/build-a.log 2>&1)
CARGO_TARGET_DIR=$PWD/target/lab/o210/b CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    cargo test --release -p shoal --test scan_cpu --no-run > target/lab/o210/build-b.log 2>&1
# four rounds a side, A B B A A B B A, on mimalloc, europa's tmdb node stopped and started again by its trap, never
# reef.service; then each way's sides beside each other and O210's two performance criteria judged
systemd-run --user --unit o210-inproc -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
    sh $PWD/shoal-spike-scan/results/o210/inproc.sh
python3 -I shoal-spike-scan/results/o210/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o210/inproc \
    > shoal-spike-scan/results/o210/inproc-report.md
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
SHOAL_AGGREGATE_DIR=/optane/f156 taskset -c 12-14 cargo test --release -p shoal --test scan_aggregates -- --ignored \
    --nocapture what_an_aggregate_costs_beside_a_scan_of_rows
# counts by group, distinct counts and a field's count (F191): the fold, the sketch and the ask's bytes in shoal-proto; a
# standalone node's groups held to the test's own arithmetic; wire 33's gate; and shoalctl's running and final draws
cargo test -p shoal-proto --lib -- groups frame_tests::a_grouped parser::tests::a_scan_counts_fields_and_groups_by_one
cargo test -p shoal-core --lib a_grouped_walk_is_sized_by_what_its_rows_could_add
cargo test -p shoal --test scan_groups
cargo test -p shoal --test cluster_fixture -- --test-threads 6 grouped_aggregate_refused_below_wire_33
cargo test -p shoalctl --test scan_pages --test grid -- group
# a group by several fields (F194): the pair's fold and the ask's second version; each pair's rows; wire 36's gate; shoalctl's keys
cargo test -p shoal-proto --lib -- groups
cargo test -p shoal --test scan_groups a_count_by_two_fields_is_each_pairs_rows
cargo test -p shoal --test cluster_fixture -- --test-threads 6 group_by_several_refused_below_wire_36
cargo test -p shoalctl --test drill several_columns_are_counted_by_together
# what F191 and F194 cost, on titan (2026-12-25, group-counts-lab), from jove: neither titan nor hyperion resolves there, and europa answers as
# europa2, so each is reached by a jump. A worktree a side beside the repo (shoal-gc-f175-a and so on), the timing patched onto F194's two; build.sh
# gives each a target dir of its own, since in a shared one cargo takes the last side's crates as fresh. lab.sh stops titan's tmdb node, and its
# unit puts it back however it ends
bash shoal-spike-scan/results/group-counts/build.sh   # four binaries, their digests all different
scp -o ProxyJump=europa2 target/lab/group-counts/bin/* titan:/var/tmp/group-counts/bin/   # and inproc.sh and lab.sh beside bin
ssh -J europa2 titan 'cd /var/tmp/group-counts && sh lab.sh quick "f175 f178" "A B"'   # then: lab.sh runs "f175 f178" "A B B A A B B A A B B A"
python3 -I shoal-spike-scan/results/group-counts/inproc-report.py <the runs fetched>
# a partition's totals (F195): the terms and the answer; each total held to a fold of its get's rows; wire 37's gate; shoalctl's f c
cargo test -p shoal-proto --lib -- totals
cargo test -p shoal --test partition_totals
cargo test -p shoal --test cluster_fixture -- --test-threads 6 partition_totals_refused_below_wire_37
cargo test -p shoalctl --test drill a_partition_is_counted
cargo test -p tmdb-dataset --test shoalctl_partitions --test shoalctl_scripts --test shoalctl_exports
# a scan's null tests (F196): the trailer's bytes, the statement and its completion; rows, counts, sums and groups held to the test's
# own arithmetic; an older build's check refusing one; wire 38's gate; shoalctl's f f and f c on an empty cell
cargo test -p shoal-proto --lib -- nulls null_test
cargo test -p shoal --test scan_nulls
cargo test -p shoal-client-check --test client_half a_scans_null_tests_are_refused_by_a_build_that_knows_none
cargo test -p shoal --test cluster_fixture -- --test-threads 6 null_tests_refused_below_wire_38
cargo test -p shoalctl --test drill an_empty_cell_is_tested_for_no_value
cargo test -p shoalctl --test completion_statements a_scan_offers_null_tests_of_optional_fields
# what a cluster is running, listed and stopped (F192): the board of scans and the bundle a stop takes in shoal-core; a standalone
# node's scans and split reads stopped from another client; a scan of three members stopped on all, and wire 34's gate; shoalctl's
# tab over a stub node, and one shoalctl's scan stopped from another's. a dropped client's scan connection closes (Resolved #565)
cargo test -p shoal-core --lib -- server::running a_stop_is_told_from_a_cancel a_bundle_is_taken_whole_and_once
cargo test -p shoal --test running
cargo test -p shoal --test cluster_fixture -- --test-threads 6 from_another_client its_wire_version_is_activated
cargo test -p shoalctl --test running
cargo test -p tmdb-dataset --test shoalctl_running
cargo test -p shoal --test scans a_dropped_client_closes_its_scans_connections
# a standalone node's figures (F182): what its tables and bucket hold once compacted and after a restart, narrowed, and its rates; the
# tracker over shards with no groups; and a bench by `--addr` that reads them
cargo test -p shoal --test standalone_stats
cargo test -p shoal-core --lib stats
cargo test -p bench-dataset --test bench_run
# a table's largest and busiest partitions (F193): the sketch and the folds; a standalone node's, in memory, archived and restarted;
# three members' put together, and wire 35's gate; the statement in shoalctl's menu, and its rows over a real node
cargo test -p shoal-core --lib -- server::partitions server::shard::partitions
cargo test -p shoal-client --lib partitions
cargo test -p shoal --test partitions
cargo test -p shoal --test cluster_fixture -- --test-threads 6 clusters_partitions_are_put_together tables_partitions_are_said
cargo test -p shoalctl --test completion_statements a_show_offers
cargo test -p tmdb-dataset --test shoalctl_partitions
# a tablet's walk that stops at its own bound reads on in the same page (Resolved #429), its progress moved first, so a
# later walk's refusal ends the page at the last key it covered; and an answer with no body holds its connection's place
# until it is written (Resolved #430)
cargo test -p shoal --test scan_rows -- a_filtered_page_reads_its_tablet_to_its_work a_later_walk_refused
# and F156 on the lab (2026-11-17): Big's rounds side against side on M23's harness, a scan of rows through client pages
# (A, `--scan-path pages`) against a count of the same (B, `--scan-path count`), one worktree at the commit, eight
# side-rounds ABBA twice, run from copies of the scripts in a unit of its own (sudo systemd-run, RefuseManualStop)
sh target/lab/f156-lab/run/chain.sh
python3 -I shoal-spike-scan/results/ab-report.py big shoal-spike-scan/results/f156-lab/big/m23
# O231 (2026-12-24): a count's walk folds each partition it counts at its capture or from its entry as a running count
# (`CountedPartitions`, `AggregateBody::fold_counted`), no `WalkedPartition` made for it; the look-ahead it left is O248
cargo test -p shoal-core --lib -- a_counts_walk_counts_its_counted_partitions_and_hands_none_out a_count_folds_its_walks
# its measurement in process (shoal-spike-scan/results/o231/README.md): the count harness prints every run with its
# shards' cpu, run-queue wait and faults; SHOAL_AGGREGATE_ALLOCATOR=system|mimalloc picks the binary's allocator and
# SHOAL_AGGREGATE_RUNS its runs a way. Each side is a release test binary in a worktree under target/lab/o231-ab/
# (A wt-before, B wt-head, C wt-fix), built one after the other into its own target dir and its log named for inproc.sh:
#   cargo test --release -p shoal --test scan_aggregates --no-run > target/lab/o231-ab/build-<side>.log 2>&1
# The rounds hold europa's tmdb node and start it again on every way out, never reef.service
bash shoal-spike-scan/results/o231/run-inproc.sh > target/lab/o231-ab/inproc.log 2>&1        # A and B, both allocators
ABC=1 bash shoal-spike-scan/results/o231/run-inproc.sh > target/lab/o231-ab/abc.log 2>&1      # A, B and C
QUICK=1 SETS=system bash shoal-spike-scan/results/o231/run-inproc.sh                          # each side once
python3 -I shoal-spike-scan/results/o231/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o231/abc-system \
    > shoal-spike-scan/results/o231/abc-system-report.md
# every minor fault with its stack, one round of a frame-pointer build of a side; the script's text runs to 600 MB, so
# aggregate it by its shard threads' first engine frame, never read it whole
cd target/lab/o231-ab/wt-fix && CARGO_TARGET_DIR=../target-fp RUSTFLAGS="-C target-cpu=native -C force-frame-pointers=yes" \
    cargo test --release -p shoal --test scan_aggregates --no-run
sudo -n perf record -e minor-faults -c 1 -g -o target/lab/o231-ab/perf/faults-C.data -- sudo -n -u mcarson env \
    SHOAL_AGGREGATE_ALLOCATOR=system SHOAL_AGGREGATE_DIR=/optane/o231 SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 \
    taskset -c 12-14 <the frame-pointer binary> --ignored --nocapture --exact what_a_count_of_small_partitions_costs
sudo -n perf script -i target/lab/o231-ab/perf/faults-C.data -F comm,tid,ip,sym > target/lab/o231-ab/perf/faults-C.script
python3 -I shoal-spike-scan/results/o231/faults-by-frame.py target/lab/o231-ab/perf/faults-C.script 20
python3 -I shoal-spike-scan/results/o231/faults-by-frame.py target/lab/o231-ab/perf/faults-C.script --callers '<frame>'
# O185 (2026-12-02): a count of an unsorted table takes each archived partition's one row from its index entry
# (`EntryRows`, `ReadState::Counted`), never reading, drawing or pacing its record; reproduced first on the tree before it
# (1,249 archive reads for 1,500 archived sales). The sorted half is O203, filed and not built
cargo test -p shoal-core --lib -- an_archived_partition a_counted_
cargo test -p shoal --test scan_aggregates a_count_of_archived_unsorted_rows_reads_no_record
# its measurement in process: the commit before (wt-before, d9295008, the benchmark's archive and map reads already
# printed) against O185's (wt-after), each a release test binary built one after the other, four rounds a side alternating,
# the dir wiped before each, europa's tmdb node stopped and never reef.service
SHOAL_AGGREGATE_DIR=/optane/o185 SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 <wt>/target/release/deps/scan_aggregates-<hash> \
    --ignored --nocapture what_an_aggregate_costs_beside_a_scan_of_rows
# and on the lab, O181's runbook with both sides counting Big (`--scan-path count`), from copies of the scripts in a unit
# of its own (F156's chain.sh); the predictions are shoal-spike-scan/results/o185/predictions.md
LAB=target/lab/o185-ab BUILD=$PWD/target/lab/o185-ab/wt-before sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/o185-ab BUILD=$PWD/target/lab/o185-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh build
QUICK=1 BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o185-ab/wt-before AB_B=$PWD/target/lab/o185-ab/wt-after \
    AB_A_BENCH="--scan-path count" AB_B_BENCH="--scan-path count" BUILD=$PWD/target/lab/o185-ab/wt-after \
    LAB=target/lab/o185-quick OUT=target/lab/o185-quick/out sh shoal-spike-scan/results/m23-lab.sh start
LAB=target/lab/o185 BUILD=$PWD/target/lab/o185-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh snapshot
BIG_ONLY=1 AB_SIDES=1 AB_A=$PWD/target/lab/o185-ab/wt-before AB_B=$PWD/target/lab/o185-ab/wt-after \
    AB_A_BENCH="--scan-path count" AB_B_BENCH="--scan-path count" BUILD=$PWD/target/lab/o185-ab/wt-after \
    LAB=target/lab/o185 OUT=../shoal-benchmarks/shoal-spike-scan/results/o185 sh shoal-spike-scan/results/m23-lab.sh start
LAB=target/lab/o185 OUT=../shoal-benchmarks/shoal-spike-scan/results/o185 BUILD=$PWD/target/lab/o185-ab/wt-after \
    sh shoal-spike-scan/results/m23-lab.sh fetch
LAB=target/lab/o185 BUILD=$PWD/target/lab/o185-ab/wt-after sh shoal-spike-scan/results/m23-lab.sh verify
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o185/m23 > shoal-spike-scan/results/o185/report.md
# the in-process rounds (target/lab/o185-ab/inproc.sh, kept beside its runs in ../shoal-benchmarks) read side by side
python3 -I shoal-spike-scan/results/o185/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o185/inproc > shoal-spike-scan/results/o185/inproc-report.md
# O173 (2026-12-02): each record a page that cuts a sorted partition reads, validated once. Its figures came first: every
# validation on a walk's path (its looks, its tables' folds, its pages' encoders) is counted on its shard's thread and
# reported as `ScanFigures::validated` and `validated_bytes`; the predictions are shoal-spike-scan/results/o173/predictions.md.
# The change: a record keeps what its first look found (`RecordBytes::check`, `Look`, `SharedRecord`,
# `ValidatedArchive::from_record`), `walk_edge` gone for a span learned once; reproduced first on the tree before it (an
# archived cut partition validated 14 records for the 10 it read, a resident one 18 where it need validate none)
cargo test -p shoal-core --lib -- a_record_validated_once_is_read_as_its_type_without_validating a_shared_or_kept_record_is_never_validated_again
cargo test -p shoal --test scan_pages -- a_cut_partition_validates_no_record_its_reads_verified a_resident_cut_partition_is_validated_only_as_its_copies   # renamed by O225, which validates none of a verified read
# Its measurement in process: a 64 MiB sorted partition cut at every page, archived then resident, in rows and in
# partitions, a JSON line a run; and F157's harness, placed and with each way's validated bytes a row
SHOAL_O173_DIR=/optane/o173 SHOAL_O173_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_pages -- --ignored --nocapture --exact what_a_cut_partition_costs
SHOAL_SCAN_CPU_DIR=/optane/o173 SHOAL_SCAN_CPU_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture where_a_scans_cpu_lands
# the A/B: the commit before (eb9815ee) against O173 (ff4de637), release test binaries built one after the other in
# target/lab/o173-ab/wt-before and wt-after, four rounds a side by target/lab/o173-ab/inproc.sh (kept beside its runs in
# ../shoal-benchmarks), europa's tmdb node stopped and never reef.service; then side by side
python3 -I shoal-spike-scan/results/o173/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o173/inproc > shoal-spike-scan/results/o173/inproc-report.md
# O174 (2026-12-02): several small tablets of a scan's page captured in one step. Its harness came first: a table of one
# row in each of 256 tablets scanned whole, resident and archived, on an idle loop and on a busy one, a JSON line a run.
# A busy loop is `faults::force_idle_steps`, every second-inbox step taken only once due as a never-idle loop takes it (one
# every 10 ms), beside four tasks keeping gets of an empty table in flight; the predictions are
# shoal-spike-scan/results/o174/predictions.md. `SHOAL_O174_TABLETS` sets the tablets (64 for a quick debug run)
SHOAL_O174_DIR=/optane/o174 SHOAL_O174_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_pages -- --ignored --nocapture --exact what_a_sparse_scan_costs
# The change (13e7d83d): a capture step takes its page's next small tablets ahead of their walks; its rows
cargo test -p shoal --test scan_pages -- small_tablets_are_captured_several_to_a_step a_page_leaves_no_capture_ahead_once_answered a_refused_tablet_is_never_captured_ahead
cargo test -p shoal --test scan_frames a_cancelled_page_leaves_no_capture_ahead
cargo test -p shoal-core --lib -- a_capture_ahead_answers_only_the_walk_it_was_taken_for a_lowered_page_ends_at_its_lower_bound_and_is_never_raised a_warmed_run_of_small_captures_allocates_nothing an_ended_pages_resident_deque_is_kept_within_its_bounds
# the A/B: the commit before (6813df03) against O174 (13e7d83d), release scan_pages binaries built one after the other in
# target/lab/o174-ab/wt-before and wt-after, four rounds a side by target/lab/o174-ab/inproc.sh (kept beside its runs in
# ../shoal-benchmarks), europa's tmdb node stopped and never reef.service. Its foreground's p99 clause failed, so a
# second A/B with the harness's diagnosis (b030d78b, cherry-picked onto both sides) placed it, its runs in inproc-diag/
OUT=../shoal-benchmarks/shoal-spike-scan/results/o174/inproc-diag sh target/lab/o174-ab/inproc.sh
python3 -I shoal-spike-scan/results/o174/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o174/inproc > shoal-spike-scan/results/o174/inproc-report.md
python3 -I shoal-spike-scan/results/o174/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o174/inproc-diag > shoal-spike-scan/results/o174/inproc-diag-report.md
# O175 (2026-12-03): a page's body in partitions with no allocation a partition, cut into frames in linear time. Its
# harness came first: unsorted items of a kibibyte and of 64 bytes, one a partition, scanned whole through the client in
# rows at the largest page and in partitions at the default and the largest, resident and archived, a JSON line a run
# with the shard thread's cpu (its connection's writer's too); the predictions are
# shoal-spike-scan/results/o175/predictions.md. `SHOAL_O175_ROWS` sets each table's rows (200,000; 20,000 for a debug run)
SHOAL_O175_DIR=/optane/o175 SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture --exact what_a_body_in_partitions_costs
# The change (67f1ed0a): heads and padding in one buffer, roots as they lie with no owner, the range holding the page's
# holds, a cursor across a range's windows; its rows (the first failing on the tree before, 2,012 allocations for 1,000)
cargo test -p shoal-core --lib -- a_bodys_range_allocates_nothing_a_partition a_bodys_range_is_its_bytes_and_holds_its_draw windows_in_order_step_over_each_part_once
# the A/B: the commit before (3bdfb1bf) against O175 (67f1ed0a), release scan_cpu binaries built one after the other in
# target/lab/o175-ab/wt-before and wt-after, four rounds a side by target/lab/o175-ab/inproc.sh (kept beside its runs in
# ../shoal-benchmarks), europa's tmdb node stopped and never reef.service; then side by side
python3 -I shoal-spike-scan/results/o175/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o175/inproc > shoal-spike-scan/results/o175/inproc-report.md
# O176 (2026-12-03): a scan's spec read once a page and carried typed into its task, and sent uncopied. Its harness
# came first: 200,000 64 B items over every tablet of one shard, scanned whole in rows at a page's default bounds with
# no filter, one kind, that kind and 300 and 3,000 titles, and as a sum under the largest, a JSON line a run with the
# specs its node read (`ScanFigures::specs_read`); the predictions are shoal-spike-scan/results/o176/predictions.md.
# `SHOAL_O176_ROWS` sets the table's rows (200,000; 20,000 for a debug run)
SHOAL_O176_DIR=/optane/o176 SHOAL_O176_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture --exact what_a_spec_costs
# The change (21a1a71e): a ReadSpec read once at a page's first admission and carried through its route, wait and task;
# a page's spec Bytes, a slice of the frame the node read, written by the client as its frame's second part. Its rows
# (the three counts failing on the tree before, 2,121, 2,124 and 11 reads for 2 pages)
cargo test -p shoal --test scan_rows -- --exact a_page_in_rows_reads_its_spec_once
cargo test -p shoal --test scan_aggregates -- --exact an_aggregates_page_reads_its_spec_once
cargo test -p shoal --test ordered_pages -- --exact an_ordered_page_of_whole_rows_reads_its_row_spec_once
cargo test -p shoal-proto --lib -- a_pages_spec_is_its_frames_last_part a_frames_spec_is_a_slice_of_its_body
# the A/B: the commit before (eaa9fbb6) against O176 (21a1a71e), release scan_cpu binaries built one after the other in
# target/lab/o176-ab/wt-before and wt-after, four rounds a side by target/lab/o176-ab/inproc.sh (kept beside its runs in
# ../shoal-benchmarks), europa's tmdb node stopped and never reef.service; then side by side
python3 -I shoal-spike-scan/results/o176/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o176/inproc > shoal-spike-scan/results/o176/inproc-report.md
# its rule's second clause missed by 2% on one way: profiled by perf.sh (sudo perf record, cycles and instructions of the
# shard thread `unnamed-1`, A B B A), compared by symbol
python3 -I shoal-spike-scan/results/o176/perf-symbols.py ../shoal-benchmarks/shoal-spike-scan/results/o176/perf
# and run again with both sides built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1
# in each worktree, one after the other), by inproc-cgu1.sh, where both clauses held
python3 -I shoal-spike-scan/results/o176/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o176/inproc-cgu1 > shoal-spike-scan/results/o176/inproc-cgu1-report.md
# O177 (2026-12-03): one copy a chunk of rows on the shard and one copy a row read in partitions on the client. Its
# harness came first: unsorted items of 64 bytes and of a kibibyte, one a partition, resident, scanned whole through the
# client in rows and in partitions at the default page and the largest, a JSON line a run with the shard thread's cpu
# and the client's (every other thread of the process, `threads_cpu_ns` by name); the predictions are
# shoal-spike-scan/results/o177/predictions.md. `SHOAL_O177_ROWS` sets each table's rows (200,000; 3,000 for a debug run)
SHOAL_O177_DIR=/optane/o177 SHOAL_O177_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture --exact what_small_copies_cost
# The change: a chunk of rows serialized where it lies (RowsRef) into a root reserved at its size in line, the next
# chunk gathering into the vectors the last left; a page in partitions read into rows once (into_projected); shoalctl's
# scan view kept to 10,000 rows (a Grid's since 2026-12-22, which formats only the rows on screen). Its rows (scan_copies failing on the tree
# before, 4.01 allocations a row in partitions against 2.01 in rows; --nocapture prints both)
cargo test -p shoal-core --lib -- a_chunks_root_is_a_gets_answer_of_its_rows a_warmed_chunk_allocates_nothing   # a_warmed_chunk_allocates_only_its_root until O230
cargo test -p shoal --test scan_copies -- --nocapture
cargo test -p shoalctl --test scan_view
# item 480 (2026-12-03): a tab's view past 65,535 lines scrolled back and never reached its end; its row, failing on
# the tree before ("the view moved back from line 59980 to line 4444 of 70000")
cargo test -p shoalctl --test scan_view -- --exact a_view_past_65535_lines_scrolls_to_its_end
# shoalctl's grid of cells (2026-12-22): its cursor, selections and keys, what a frame formats, and each kind of
# answer drawn, with no server
cargo test -p shoalctl --test grid
# a row shown whole beside the grid, and every row so (2026-12-23): each field's roles and type, a value of 64 KiB read to its
# end, what a frame lays out, and edits and deletes seen in both, the last over `shoalctl/tests/films/mod.rs`
cargo test -p shoalctl --test detail
cargo test -p shoalctl --lib laid
# shoalctl's keymap (2026-12-22): what each key does where, a user's own bindings, what the overlay lists, and that no
# source but `keymap.rs` names a key; item 556's two rows, closing the first tab
cargo test -p shoalctl --test keymap
# shoalctl's settings (2026-12-22): the config file's `shoalctl` section, a cluster's entry laid over it, and what is
# refused by name; and shoaladm's side of the file, its one line edited and the state directory
cargo test -p shoalctl --test settings
# shoalctl's guard on writes (2026-12-22): what a read-only session refuses, the preview and the second enter, and the
# accent; its listener counts admin requests, since the client's pool sends frames of its own on every connection
cargo test -p shoalctl --test guard
# shoalctl's cancel (2026-12-22): what a cancel, a closed tab and a replaced query send the node, the time a running tab
# draws, and that an idle UI is sent no tick; its listener grants cancels and scans and answers the topology's
# subscription, without which a scan waits 5 s before its first page
cargo test -p shoalctl --test cancel
cargo test -p shoaladm --lib config::
# shoalctl's log (2026-12-22): a refused frame in the file and never on the terminal, the log tab, and the file's cap. Its
# first row runs itself again as a child (SHOALCTL_LOG_CHILD), since a process has one subscriber
cargo test -p shoalctl --test log
# SHQL's writes (F188): the statement and its printing, completion, the generated binder with no engine, and each typed in
# shoalctl's query box against a standalone node in process, which lives in tmdb-dataset since shoalctl links no engine;
# and their conditions (F189), each refusal shown by its kind there
cargo test -p shoal-proto --features shql-complete --lib parser
cargo test -p shoal-client-check --test client_half
cargo test -p tmdb-dataset --test shoalctl_writes
# a value edited in its cell (2026-12-23): what is locked, checked, staged, previewed and sent, over a listener that answers
# updates and gets; the same against a cluster of one (ports 24821 and 24822) and a standalone node; and an archived time
# printed as its literal, which only compiles with `chrono`
# a row inserted from a form and rows deleted from the grid (2026-12-23), over the same listener, `shoalctl/tests/films/mod.rs`
cargo test -p shoalctl --test edits
cargo test -p shoalctl --test rows
cargo test -p tmdb-dataset --test shoalctl_edits
# integers past 64 bits in SHQL (F183): a literal read as its JSON is and past it, bound with no engine, an import's digits, and a
# row keyed by one imported, edited and deleted from the grid on a standalone node
cargo test -p shoal-proto --features shql-complete,chrono --lib literal
cargo test -p shoal-client-check --test wide_integers
cargo test -p shoalctl --lib a_wide_integer
cargo test -p tmdb-dataset --test shoalctl_wide_integers
# infinity and NaN in SHQL (F184): each parsed, printed and refused by what is no float, bound with no engine, read by the field's
# type from the grid and from a file, and rows holding them copied, edited, deleted, exported and imported on a standalone node
cargo test -p shoal-proto --features shql-complete,chrono --lib nonfinite
cargo test -p shoal-client-check --test nonfinite_floats
cargo test -p shoalctl --lib nonfinite
cargo test -p tmdb-dataset --test shoalctl_nonfinite_floats
# a row's fields shown as what reads back (F186): each type's text and literal, a read's `WHERE` over lists and maps, a struct
# shown and named with no engine, and a row keyed by one edited, copied, opened and deleted from the grid on a standalone node
cargo test -p shoal-proto --features shql-complete,chrono --lib parser::
cargo test -p shoal-client-check --test typed_values
cargo test -p shoalctl --test drill --test diagnosis
cargo test -p tmdb-dataset --test shoalctl_typed_values
# a bucket browsed as a tree of its paths (2026-12-23): the tree, its orders and its keys over posted pages; 10,000 objects in
# 100 directories walked on a standalone node; and the UI opened by hand on such a node, gone with it
cargo test -p shoalctl --test buckets
cargo test -p tmdb-dataset --test shoalctl_buckets
cargo run -p tmdb-dataset --example bucket_browser
# an object of the tree previewed (2026-12-23): over a stub node that answers object operations and counts what it is asked,
# and an object of each kind on a standalone node; the example above has the same in `samples/` to open by hand,
# a JPEG and a PNG among them. How a terminal draws them is judged by a screenshot, in the X45 lab's image
cargo test -p shoalctl --lib preview
cargo test -p shoalctl --lib images
cargo test -p shoalctl --test preview
cargo test -p tmdb-dataset --test shoalctl_preview
# objects downloaded to files (2026-12-23): over the same stub node, `shoalctl/tests/stub/mod.rs`, its reads held back to look at
# one part way; and a genre and the samples from a standalone node, each file what was put. By hand, `D` in the example above
cargo test -p shoalctl --test downloads
cargo test -p tmdb-dataset --test shoalctl_downloads
# files uploaded into a bucket (2026-12-23): over the same stub node, its writes held back to look at one part way or to cancel it;
# and a gigabyte to a standalone node with a device, in a process of its own so the UI's memory is measured alone (2 GiB of disk
# under `target/tmp`, removed after). By hand, `U` in the example above, or a file dropped on it
cargo test -p shoalctl --test uploads
cargo test -p tmdb-dataset --test shoalctl_uploads
# objects deleted from a bucket (2026-12-23): over the same stub node, its writes held back to look at one part way or to cancel
# it; and on a standalone node a genre downloaded, then deleted, from a tree paused part way. By hand, `d` in the example above
cargo test -p shoalctl --test deletes
cargo test -p shoalctl --lib browser
cargo test -p tmdb-dataset --test shoalctl_deletes
# the schema's sidebar (2026-12-23), and a table counted from it: over a listener that answers nothing, and the TMDB schema's, which needs no node. By hand,
# `space b` in the example above
cargo test -p shoalctl --test sidebar
cargo test -p tmdb-dataset --test shoalctl_sidebar
# what each table and bucket holds, as the sidebar shows it (2026-12-23): its sums are unit tests, and the rest is over stub nodes
# that answer `Stats`. The fixture row holds that the leader is asked signed in (Resolved #562)
cargo test -p shoalctl --lib figures
cargo test -p shoalctl --test figures
cargo test -p shoal --test cluster_fixture -- a_followers_client_reads_the_leaders_figures_signed_in
# the queries a cell implies, a count among them (2026-12-23): what each writes and binds to, its `LIMIT`, the tab it runs in, and which cells the
# overlay offers it on, over a listener that answers nothing
cargo test -p shoalctl --test drill
# a scan's pages over a stub node that answers each with no rows (2026-12-23): when each says it came (item 561), and a
# tab counting them; and a count's ten pages, each answered when the test lets it, for its running total, its cancel, its refusal
# and a UI that is behind it
cargo test -p shoalctl --test scan_pages
# paging a scan in the grid (2026-12-23): when its next page is asked for, `G`, how it ended, and its progress line, whose
# parts are unit tests
cargo test -p shoalctl --test scan_view
cargo test -p shoalctl --lib progress
# a selected column's summary (2026-12-23): its folds, and what the status bar says it is of, over the listener of `edits`
cargo test -p shoalctl --test summary
# a column's histogram (2026-12-23): its buckets and most common values, over loaded rows and a total by group, and its pane
cargo test -p shoalctl --test histogram
# the queries run (2026-12-23): kept over a restart, stepped through and searched, and their file shared by sessions
cargo test -p shoalctl --test history
cargo test --release -p shoalctl --test history the_time -- --ignored --nocapture   # a search's time over 10,000
# a query edited (2026-12-23): in a stub editor and taken back, over several lines, by word, and undone. No test has a real
# terminal, so after a change to what reads or gives up the terminal, drive `EDITOR=vim` by hand in tmux and type fast in it
cargo test -p shoalctl --test editor
# rows exported to files (2026-12-24): the writer of each format, whose rows they are and what is left by one that does not end, over
# `shoalctl/tests/shelf/mod.rs`, a stub node that makes a table's pages; what 100,000 rows hold, in a binary of its own; and on a node
cargo test -p shoalctl --lib exports
cargo test -p shoalctl --test exports
cargo test -p shoalctl --test exports_memory -- --nocapture   # prints the bytes held
cargo test -p tmdb-dataset --test shoalctl_exports
# statements run with no UI, and `SOURCE` (2026-12-24): where a script is split, a table's columns, what a command writes to each stream and
# exits with (the test runs itself again as the command), and the loader's `tui -f` and `-e` on a node
cargo test -p shoalctl --lib script
cargo test -p shoalctl --lib table
cargo test -p shoalctl --test script
cargo test -p tmdb-dataset --test shoalctl_scripts   # and the UI opened in a pty where nothing names an inventory (Resolved #555)
# rows imported (2026-12-24): the readers of CSV and JSON and the refused file; what refuses a file, what is sent again, a cancel and the
# preview, over `shoalctl/tests/films/mod.rs`, whose node fails the inserts a test names; and 100,000 rows and a round trip on a node
cargo test -p shoalctl --lib imports     # `imports::pace` too: how many rows are in flight, over a made-up cluster and its clock
cargo test -p shoalctl --test imports    # a stub that takes a while, or has room for so many rows (`films::Load`)
cargo test -p tmdb-dataset --test shoalctl_imports -- --nocapture   # prints how long the 100,000 took
# an import's pace on the lab (2026-12-25), on side clusters of titan, hyperion and europa with their storage on NVMe and on /hdd, the tmdb
# cluster stopped meanwhile and started again by the unit's ExecStopPost. Build on jove, copy `target/lab/import-pace/bin` and the scripts to
# the same path on europa, and run there; side A keeps 32 bundles in flight (`side-a.patch` on 5fe4f43b). About 30 minutes for six pairs
SIDES=B bash shoalctl/results/import-pace/build.sh <commit>
bash lab.sh 2000000 400000 300000 0 6      # rows: NVMe narrow, NVMe wide, disk narrow, disk wide; pairs. 0 leaves one out
LOG=debug bash lab.sh 0 0 0 100000 6       # each round of the pace in its import's log; disks stall under this one (item 568)
python3 -I report.py captures/*/runs.txt   # `sudo systemctl stop shoal-import-pace` ends a run early and restores the hosts
# how a session reads (2026-12-24): `SET`'s level, page, deadline and node, over stub nodes that keep each query's options and every page; and
# `Shoal::pinned` on a cluster of three
cargo test -p shoalctl --lib session
cargo test -p shoalctl --test session
cargo test -p shoal --test cluster_fixture -- a_client_pinned_from_another
# what a query cost and where it went (2026-12-24): the line under an answer, the route pane and `EXPLAIN`, over three stub nodes; the client's
# `Shoal::route_of` held to the route table; and on a cluster of three, held to the member that answered
cargo test -p shoalctl --lib components::tab::progress
cargo test -p shoalctl --test route
# the floors a scan's pages carry, over the same nodes, and how the oracle judges them (Resolved #563, 2026-12-26); and the fixture's two
# rows that failed while it judged them by when an answer came
cargo test -p shoalctl --test route a_page_carries_the_floors
cargo test -p shoal-model --lib scan
cargo test -p shoal --test cluster_fixture -- a_scan_never_reads_below_its_groups_floor a_scan_survives_a_rebalance
cargo test -p shoal-client --lib routing
cargo test -p shoal --test cluster_fixture -- a_route_names_the_member
# the cluster's figures as a tab (2026-12-24): its cells held to `shoaladm stats`' own, when it is read, and its keys, over
# `shoalctl/tests/stats_node/mod.rs`, a stub node that counts its `Stats` reads
cargo test -p shoalctl --test stats
cargo test -p shoaladm --lib stats
# a login by address, and a connection that comes back (2026-12-24): the bar and the redial over a stub node; the client's `Shoal::link` and
# `Shoal::redial`; and a real node restarted under the UI, with a login over TLS typed at a pty
cargo test -p shoalctl --lib -- link password
cargo test -p shoalctl --test connection
cargo test -p shoal --test auth a_link_names
cargo test -p shoal --test pool a_lost_link
cargo test -p tmdb-dataset --test shoalctl_connection
# saved queries (2026-12-23): a user's own and a project's, run, saved and deleted, those that no longer parse, and their files
cargo test -p shoalctl --test saved
# the palette (2026-12-24): every action from seven places held to what its keys do, and what it opens
cargo test -p shoalctl --test palette
# the mouse (2026-12-24): clicks, the menu, a header's sort and a column's edge; the ignored one times a sort
cargo test -p shoalctl --test mouse
cargo test --release -p shoalctl --test mouse -- --ignored --nocapture
# the keys that work where the cursor is (2026-12-24): the status bar's hints, the overlay after a prefix, and the list of every key.
# By hand, `Space`, `?` and `F1` in the example `bucket_browser`
cargo test -p shoalctl --test hints
# the line that names what a query may say (2026-12-24), held to what the binder refuses. A new statement or clause needs an arm in
# `parser/hint.rs` and a row in `the_hint_agrees_with_the_binder`. By hand, a query typed in the example `bucket_browser`
cargo test -p shoalctl --test schema_hint
# the query coloured by its grammar and its fields' roles (2026-12-25), each cell read back as the theme's role it was drawn in. A new clause is coloured by
# its position in completion's walk, and its words go in `KEYWORDS` (`parser/paint.rs`). By hand, a query typed in the example `bucket_browser`
cargo test -p shoalctl --test highlight
# a mistake marked as a query is typed (2026-12-24). A new statement or clause needs a row in `GOOD`, every beginning of which must be unmarked, and
# its words in `KEYWORDS` (`parser/paint.rs`), or in `OWN_KEYWORDS` (`tab/diagnosis.rs`) for a statement of shoalctl's own. By hand, `SELECT * FROM Moive` typed in the example `bucket_browser`
cargo test -p shoalctl --test diagnosis
# `SCAN`, its aggregates, an ordered scan and `LIST` completed, and the menu kept shut over a statement that runs (2026-12-25). A new clause needs its
# position in `ExpectingScan` (`parser/complete/scan.rs`) and a row in `what_is_offered_is_taken`. By hand, `sc` typed in the example `bucket_browser`
cargo test -p shoalctl --test completion_statements
cargo test -p shoal-proto --features shql-complete --lib complete
# the fix an error offers (2026-12-25): put in by `Tab`, undone, named by its key. A refusal that implies one rewrite attaches it with `with_fix`
# (`parser/fix.rs`), and `shoal/tests/shql.rs` holds that what it makes parses. By hand, `SELECT * FROM Movie ` and `Enter` in the example `bucket_browser`
cargo test -p shoalctl --test fixes
cargo test -p shoal --test shql
# results side by side (2026-12-24): a held copy, two scrolled together aligned by key, and what differs marked, over the stub node of
# `edits`; the ignored one times a match of 10,000 rows. By hand, `Ctrl-w v` then `D` in the example `bucket_browser`
cargo test -p shoalctl --lib compare
cargo test -p shoalctl --test panes
cargo test -p shoalctl --test panes -- --ignored --nocapture
# a query watched on a timer (2026-12-24): what is marked, what no run replaces and what ends it, over the stub nodes of `edits` and
# `exports`; a watched count over the one of `scan_pages`. By hand, `WATCH 1s SELECT ..` in the query box, and rows written with `-e`
cargo test -p shoalctl --lib watching
cargo test -p shoalctl --test watch
cargo test -p shoalctl --test scan_pages watched
# notices of what ended in a tab not shown (2026-12-24): what raises one, what does not, and what puts it away, over the stub nodes of
# `films`, `shelf` and `stub`. By hand, `SCAN COUNT(*)` over 150,000 rows, and another tab clicked before it ends
cargo test -p shoalctl --lib notices
cargo test -p shoalctl --test notices
# a session resumed (2026-12-24): its tabs back and none run, one open elsewhere copied, the oldest let go of. By hand, on a standalone node with
# `XDG_STATE_HOME` and `XDG_CONFIG_HOME` in a scratch directory: quit and `resume`, `kill -9` and `resume <id>`, and one session opened twice
cargo test -p shoalctl --lib resume
cargo test -p shoalctl --test resume
# a tab's name and emoji (F187): named by each kind of statement, by the user and by a saved query, and clicked beside an emoji. By hand, on a
# standalone node: `SCAN Movie`, `space ,`, a double click on a tab, then quit and `resume`
cargo test -p shoalctl --test tab_names
# the theme (2026-12-24): no file that draws names a colour, and 120 screens held to `shoalctl/tests/screens/`. A look changed on purpose
# is written anew by the third, its diff read before it is committed; a number, a time and an id are masked in the files
cargo test -p shoalctl --lib theme
cargo test -p shoalctl --test theme
SHOALCTL_SCREENS=write cargo test -p shoalctl --test theme
# the themes to choose from (2026-12-24): contrast, the nearest of 256 and of sixteen, no colour, and the list. By hand, on a standalone node,
# `--theme <name>` under `COLORTERM=truecolor`, `TERM=xterm-256color`, `TERM=xterm` and `NO_COLOR=1`, and `space a` over rows and the stats tab
cargo test -p shoalctl --lib theme::
cargo test -p shoalctl --test theme theme
# a user's own theme (2026-12-24): its file read, its mistakes said, and a save drawn within a second. By hand, on a standalone node with
# `XDG_CONFIG_HOME` in a scratch directory and `shoal/themes/prod.yaml` in it: `--theme prod`, then save it with a role changed, one misspelt and none
cargo test -p shoalctl --lib theme::own
cargo test -p shoalctl --test theme -- a_saved_theme a_themes_mistakes a_users_theme
# the clipboard (2026-12-24): each format decoded out of the OSC 52 sent, and what is refused. By hand, the example `bucket_browser` in a
# `tmux -L <name>` of its own with `set -s set-clipboard on`, whose `show-buffer` is what was copied
cargo test -p shoalctl --lib clipboard
cargo test -p shoalctl --test clipboard
cargo test -p shoal-proto --features shql-complete,chrono --lib time::types
# O177's A/B: the commit before (3504e64e) against O177 (0ac92531), both built as one codegen unit
# (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 in each worktree, one after the other) in
# target/lab/o177-ab/wt-before and wt-after, four rounds a side by target/lab/o177-ab/inproc-cgu1.sh (kept beside its
# runs in ../shoal-benchmarks), europa's tmdb node stopped and never reef.service; then side by side, each figure the
# median of a round's three runs
python3 -I shoal-spike-scan/results/o177/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o177/inproc-cgu1 > shoal-spike-scan/results/o177/inproc-cgu1-report.md
# O188 (2026-12-03): a resident partition's encode step on its loop, three sides (A the tree before, B the same output
# made cheaper, C the filter and projection on the loop). Its harness came first: unsorted items of 64 B and of a kibibyte,
# one a partition, and sorted events of a kibibyte a hundred a partition, resident, read whole through the client in rows,
# filtered to one kind in a hundred, projected to the title and summed (the events in rows and filtered), a JSON line a run
# with the captures and the encode steps apart (steps, cpu, keys, rows, bytes), keys a step and cpu a key; the predictions
# are shoal-spike-scan/results/o188/predictions.md. `SHOAL_O188_ROWS` sets each table's rows (200,000; 3,000 for a debug
# run, where a step takes 1.4 keys of 4,096 tablets' few rows), and SHOAL_SCAN_CPU_ALLOCATOR=mimalloc runs the binary on a
# node program's allocator (the system's otherwise, which every scan_cpu measurement before O188 ran on)
SHOAL_O188_DIR=/optane/o188 SHOAL_O188_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture --exact what_an_encode_step_costs
# side A's profile (europa, release, one codegen unit, frame pointers: DWARF unwinding left most of a shard's async
# polls with no frame), the shard's cpu at 1 kHz on each allocator, then its samples by part and its encode steps by
# what they did (the libc offsets named by where they lie)
ALLOC=system sh shoal-spike-scan/results/o188/perf.sh; ALLOC=mimalloc sh shoal-spike-scan/results/o188/perf.sh
python3 -I shoal-spike-scan/results/o188/perf-groups.py target/lab/o188-ab/prof-a-mimalloc.data
# side B: a step's serializer (walk/serializer.rs), buffers reserved at their counted size, a sorted piece written where
# its rows lie (PieceRef), the deadline's clock every fourth row; its rows
cargo test -p shoal-core --lib -- a_value_serialized_in_a_step_is_its_to_bytes a_value_reserved_at_its_size_allocates_once \
    a_step_allocates_once_a_row no_later_partition_starts_three_rows_past_the_copys_deadline a_borrowed_piece
# side C: a page in rows that filters or projects has its loaded unsorted rows held to its spec on the loop; its rows,
# in a binary of their own since one holds every encode step
cargo test -p shoal --test scan_loop_spec
# O188's A/B/C in process: A 7c849dcf, B 08bff8ba, C f3a4991b, each built as one codegen unit in
# target/lab/o188-ab/wt-{a,b,c} (target/lab/o188-ab/build-cgu1.sh, one after the other), four rounds a side in the order
# A B C C B A B C A A C B, each round on the system's allocator and mimalloc in turn, europa's tmdb node stopped and never
# reef.service; then side by side, a round's figure the median of its three runs, and the rules judged
sh shoal-spike-scan/results/o188/inproc-cgu1.sh
python3 -I shoal-spike-scan/results/o188/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o188/inproc-cgu1 \
    > shoal-spike-scan/results/o188/inproc-cgu1-report.md
# and on titan, M24's exit harness with sides (AB_ORDER): each side's programs built with znver1 in a worktree of its own
# at its commit, one after the other, then the pace sweep's resident arms at the default share, each side's in turn,
# rotated by round, and the control once a round on side A
for side in a b c; do LAB=target/lab/o188-lab BUILD=$PWD/target/lab/o188-lab/wt-$side BUILD_AT=<commit> \
    sh shoal-spike-scan/results/m24-exit-lab.sh build; done
PACE_ONLY=1 ROUNDS=4 SHARES="p25=25% projected=25% filtered=25%" AB_ORDER="A B C" \
    AB_A=$PWD/target/lab/o188-lab/wt-a AB_B=$PWD/target/lab/o188-lab/wt-b AB_C=$PWD/target/lab/o188-lab/wt-c \
    BUILD=$PWD/target/lab/o188-lab/wt-a LAB=target/lab/o188-lab OUT=../shoal-benchmarks/shoal-spike-scan/results/o188/lab \
    sh shoal-spike-scan/results/m24-exit-lab.sh start    # snapshot and check first, QUICK=1 in a LAB of its own; then fetch, verify
python3 -I shoal-spike-scan/results/o188/lab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o188/lab/arms.json \
    > shoal-spike-scan/results/o188/lab-report.md     # each way's sides beside each other: the cell's read p99, the steps' cpu
# O189 (2026-12-05): a scan page's merge, profiled and made cheaper a partition, as O188 was (side A profiled, the sides'
# designs taken to the user, in process on europa only). Its figures: each part's polls and own cpu apart
# (`PollFigures::polls`, `cpu_ns`, merges, readers and tasks); its harness: one shard, unsorted items of 64 B and a kibibyte
# at 200,000 rows and a kibibyte at 50,000 (about 49 and 12 partitions a tablet's walk), resident then archived (O175's
# sequence), in rows, filtered, projected and summed, a JSON line a run with walks, the map's reads, each part's polls and
# cpu, the shard thread's runs and user and system time, and the run's start and end on CLOCK_MONOTONIC for a profile
# taken with `perf record -k mono`; the predictions are shoal-spike-scan/results/o189/predictions.md. `SHOAL_O189_ROWS`
# sets the full tables' rows (3,000 for a debug run), SHOAL_SCAN_CPU_ALLOCATOR=mimalloc runs it on a node program's allocator
cargo test -p shoal-proto --lib a_parts_polls_and_cpu_are_counted_apart
SHOAL_O189_DIR=/optane/o189 SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test scan_cpu -- --ignored --nocapture --exact what_a_merge_costs
# side A (865b1d26) in a worktree beside the repo (target/lab/o189-ab/wt-a, the forks symlinked beside it), built as one
# codegen unit and again with frame pointers and line tables; its release runs on both allocators and their tables; its
# profile, cycles in user and kernel on the shard's cpu stamped on CLOCK_MONOTONIC (perf record -k mono, under sudo), each
# sample put in its run's window and split by part, the merge's and readers' by what they did and the kernel's by group
sh shoal-spike-scan/results/o189/a-runs.sh
python3 -I shoal-spike-scan/results/o189/a-report.py ../shoal-benchmarks/shoal-spike-scan/results/o189/a-release \
    > shoal-spike-scan/results/o189/a-report.md
ALLOC=system sh shoal-spike-scan/results/o189/perf.sh; ALLOC=mimalloc sh shoal-spike-scan/results/o189/perf.sh
# (the profiles are kept xz-compressed in ../shoal-benchmarks: `xz -dk prof-a-*.data.xz` first)
cd ../shoal-benchmarks/shoal-spike-scan/results/o189/profile && PERF="sudo -n perf" python3 -I \
    ../../../../../shoal/shoal-spike-scan/results/o189/perf-groups.py prof-a-mimalloc.data prof-a-mimalloc-runs.txt
# side B (cf75db4e): page_fit and split, held_capture, Handed, fold_piece; side C (8b59b73d): the map's view stepped with no
# await (RunCursor::ready, MergeCursor::try_next, Scan::try_next, PageReads::head_now); their rows
cargo test -p shoal-core --lib -- fit_tests a_view_stepped_with_no_await_hands_out_what_the_awaited_one_does
# O189's A/B/C in process: each side in target/lab/o189-ab/wt-{a,b,c} built as one codegen unit (build-cgu1.sh builds B and
# C, one after the other), four rounds a side in the order A B C C B A B C A A C B, each round on the system's allocator and
# mimalloc in turn (RESUME=1 keeps the rounds taken), europa's tmdb node stopped and never reef.service; then side by side,
# a round's figure the median of its three runs, and the rules judged
sh shoal-spike-scan/results/o189/build-cgu1.sh
sh shoal-spike-scan/results/o189/inproc-cgu1.sh
python3 -I shoal-spike-scan/results/o189/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o189/inproc-cgu1 \
    > shoal-spike-scan/results/o189/inproc-cgu1-report.md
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
SHOAL_SCAN_CPU_DIR=/optane/f157 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture \
    where_a_scans_cpu_lands
# a bucket's listing (M26: F158, F159): a scan page of kind 2 naming a bucket's id, admitted by `scan` on the bucket, its
# fingerprint its `ObjectMeta` table's mixed with `LISTING_LAYOUT`, read by fields records and answered in entries of kind 4
# (`ListedObject`), a cluster's past wire 21; `client.bucket::<M>().list()` and `Shoal::listing(id)`. The entry, the frames and
# the reader in shoal-proto, the node's rows and the client's against a node in process, the client half with no engine, and
# the ignored timing, which sets resident rows captured as their fields beside whole (`faults::capture_resident_whole`)
cargo test -p shoal-proto --lib -- listing a_listings_page_takes_no_spec a_nodes_listings_are_its_shards_summed
cargo test -p shoal --test listings
cargo test -p shoal-client-check --test client_half a_client_lists_a_bucket
SHOAL_LISTING_DIR=/optane/f158 taskset -c 12-14 cargo test --release -p shoal --test listings -- --ignored --nocapture \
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
# and F171: `--get-buckets` gets every object a bucket describes once through each member at `One`, through a client
# pinned to it, after each preload and putting nothing (each member's gets in the capture's `get_passes`), and
# `--event-repeat N` runs the scan event's whole scan N times back to back between its one `requested` and one `done`;
# a spec naming neither keeps its digest
cargo test -p shoal-loadgen --lib -- a_spec_naming_no_get_pass_or_repeat_keeps_its_digest \
    a_get_pass_gets_every_described_object_through_each_endpoint
cargo test -p shoaladm --lib -- the_get_buckets_flag_names_buckets_got_before_the_arms \
    the_event_repeat_flag_repeats_the_scan_event
cargo test -p bench-dataset --test objects a_get_pass
cargo test -p bench-dataset --test scans a_repeated_scan_event_lists_twice_inside_one_during_window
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
# o190-beside-the-cell on the lab (2026-12-17): M26's side cluster at 10 GiB a node, a round ABBA by side, each arm after a
# restart onto its side's environment (side A: `M26_RESIDENT_WHOLE=1` in a drop-in of shoal-m26.service, which m26-node
# reads to arm `faults::capture_resident_whole`), a get pass of every Inline object through each member at `One`
# (F171), then the cell beside EVENT_REPEAT whole listings of Inline in one window; one build, one codegen unit. The quick
# pass sets EVENT_REPEAT; the report reads `env/` beside the captures to check each arm ran its side
sh shoal-spike-scan/results/o190-lab.sh snapshot && sh shoal-spike-scan/results/o190-lab.sh build \
    && sh shoal-spike-scan/results/o190-lab.sh data && sh shoal-spike-scan/results/o190-lab.sh check
QUICK=1 sh shoal-spike-scan/results/o190-lab.sh start          # one round, A then B, one listing an arm
EVENT_REPEAT=50 sh shoal-spike-scan/results/o190-lab.sh start  # then status, stop, fetch, verify
python3 -I shoal-spike-scan/results/o190/lab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o190/lab/captures \
    > shoal-spike-scan/results/o190/lab-report.md            # --prefix o190q for the quick pass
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
# shed for it counted as `shed_turn` (until O198, below); the share's model, and six ordered scans of whole rows over one
# place a shard, which prints its scans' own time since O198
cargo test -p shoal-core --lib scan_shares
cargo test -p shoal --test ordered_pages scans_past_a_shards_places_are_served_in_turn
# and a scan's turn held only once it asked again since it was first shed (Resolved #463): a scan shed once and gone holds
# none, so a principal asking each page under a new scan's identity is never shed by its own earlier asks; the share's
# model, one-page scans each a new scan beside a driven one on one place, and #405's row asking again under one scan
cargo test -p shoal --test scans a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again
cargo test -p shoal --test cluster_fixture -- --test-threads 6 one_principals_waits_never_take_every_waiting_place
# and a page past a shard's scan places waits on the shard for one (O198), which replaced both: four a place in the shard's
# place queue, its first draw given back, a freed place going to the page whose principal then scan holds the fewest
# (`FairShare::next`), a full queue's door displacing the page ranked last (`FairShare::door`); `admit`, its give-way and
# #463's `asked_again` are gone with `a_scan_shed_once_and_gone_holds_no_turn`. The model (sixteen scans on two places,
# the door, two principals), the queue's rows on one place held, and F148's rows judged by `placed_ahead`
cargo test -p shoal-core --lib scan_shares
cargo test -p shoal --test scans -- a_page_past_its_shards_places_waits_and_starts_as_one_frees \
    a_queued_page_cancelled_holds_no_slot a_page_past_the_queue_is_shed_by_name two_principals_share_a_shards_scan_class \
    an_aggregate_is_held_to_its_principals_share_beside_a_scan
# and its measurement, printed rather than judged: one shard of two places, 1 to 16 fresh ordered scans at once, entries and
# whole rows, resident and after a restart, the shard kept off cores 0-7 and the client on 12-14 (cpu 15 is reef's).
# inproc.sh runs a side's release test binary a process a run, the sides alternating; report.py reads them side by side
SHOAL_ORDERED_DIR=/optane/o198 SHOAL_ORDERED_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal \
    --test ordered_pages -- --ignored --nocapture what_scans_past_a_shards_places_read
SIDES="before=<binary> after=<binary>" RUNS=2 ROUNDS=2 NAME=ab sh shoal-spike-scan/results/o198/inproc.sh
python3 -I shoal-spike-scan/results/o198/report.py ../shoal-benchmarks/shoal-spike-scan/results/o198/inproc/ab
# and the place queue bound by how fast it drains (O220): as many pages as it drains in the client's least shed wait
# (`SCAN_SHED_WAIT_LEAST`), four to 32 a place, the drain the mean time between placements while pages waited
# (`QueueDrain`); its model, a queue taken to drain fast holding six past one place (`faults::set_queue_drain`), and
# O198's row of a sixth shed at four a place with nothing measured
cargo test -p shoal-core --lib place_queue
cargo test -p shoal --test scans -- a_page_past_four_a_place_waits_while_the_queue_drains_fast \
    a_page_past_the_queue_is_shed_by_name
# and its measurement, O198's with an arm at 32 and the queue's figures beside each arm (Queued, Displaced, Queue µs);
# each side's release ordered_pages binary, A B B A, four rounds a side
SIDES="before=<binary> after=<binary>" RUNS=2 NAME=ab sh shoal-spike-scan/results/o220/inproc.sh
python3 -I shoal-spike-scan/results/o220/report.py ../shoal-benchmarks/shoal-spike-scan/results/o220/inproc/ab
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
SHOAL_ORDERED_DIR=/optane/o197 taskset -c 12-14 cargo test --release -p shoal --test ordered_pages -- --ignored \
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
SHOAL_ORDERED_DIR=/optane/i450 taskset -c 12-14 cargo test --release -p shoal --test ordered_steps -- --ignored --nocapture \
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
# and a range's merge searching each run's page once, as its cursor takes it, filling only the cursors that moved, and an
# index step taking the entries 50 µs holds at what a key has cost its index (`KeyCost`, Resolved #468)
cargo test -p shoal-core --lib -- a_ranges_merge_positions_each_page_once an_index_steps_key_cost_is_learned_a_quarter_at_a_time
cargo test -p shoal --test ordered_steps an_index_steps_entries_follow_what_a_key_has_cost
# item 468's timing on a lab host: `what_an_index_step_costs` built for znver1, SHOAL_ORDERED_LOG the intent logs' size
# (a small one gives the index runs: 262144 about three, 16384 five or six), run by shoal-spike-scan/results/i468/host.sh
# in a unit on the host, which holds its tmdb node, timers and governor and puts them back; BINS turns two binaries ABBA
# by round. The throwaway attribution was the lab branch i468-lab in target/lab/i468/wt (never merged): each range's parts
# on the thread's cpu clock and each hold past 100 µs printed (`I468HOLD`). Records go to
# ../shoal-benchmarks/shoal-spike-scan/results/i468/<NAME>/<host>
CARGO_TARGET_DIR=$PWD/target/lab/i468/znver1 RUSTFLAGS="-C target-cpu=znver1" cargo test --release -p shoal --test ordered_steps --no-run
scp <binary> titan:/var/tmp/i468/<name> && scp shoal-spike-scan/results/i468/host.sh titan:/var/tmp/i468/
ssh titan 'sudo systemd-run --unit=i468 --collect -p User=$(id -un) -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
    --setenv=DIR=/var/tmp/i468 --setenv=BINS="before after" --setenv="LOGS=default 262144 16384" --setenv=ROUNDS=4 \
    --setenv=NAME=ab --setenv=DATA=/xfs/i468 sh /var/tmp/i468/host.sh'   # DATA=/optane/i468 on europa
# I468's criterion on M27's exit side cluster (2026-12-11): m27-exit-lab.sh with BUILD a clean worktree at the fix, M27's
# exit's dataset, its own LAB and OUT (snapshot, build, check, QUICK=1 start, start in a unit, status, fetch, verify);
# steps.py reads each arm's index steps by member (the server series are cumulative: an arm's last sample less its first)
LAB=$PWD/target/lab/i468/side BUILD=$PWD/target/lab/i468/after DATASET=$PWD/target/lab/m27-exit/side/dataset \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/i468/side sh shoal-spike-scan/results/m27-exit-lab.sh start
python3 -I shoal-spike-scan/results/i468/steps.py ../shoal-benchmarks/shoal-spike-scan/results/i468/side/captures [--summary]
python3 -I shoal-spike-scan/results/m27-exit-report.py ../shoal-benchmarks/shoal-spike-scan/results/i468/side/captures \
    --again --before ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures   # side-report.md
# I488 on M27's exit side cluster (2026-12-21): a QUICK=1 round at the wake-read figure alone (BUILD target/lab/i488/before,
# OUT .../i488/quick), then four rounds at the fix (BUILD target/lab/i488/after, LAB .../side4, OUT .../i488/side4); costs.py
# prints each device's learned cost a byte at twelve points through every round's rows capture, its busy time, and the
# reads taken for wakes and those taught a second (ScanFigures::wake_reads, wake_reads_taught), any run's rounds beside
LAB=$PWD/target/lab/i488/side4 BUILD=$PWD/target/lab/i488/after DATASET=$PWD/target/lab/m27-exit/side/dataset \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/i488/side4 sh shoal-spike-scan/results/m27-exit-lab.sh start
python3 -I shoal-spike-scan/results/i488/costs.py ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures \
    ../shoal-benchmarks/shoal-spike-scan/results/i487/side4/captures ../shoal-benchmarks/shoal-spike-scan/results/i488/side4/captures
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
# O219, a thread's purge spent from a budget (2026-12-18): the fork ../libmimalloc-sys (0.1.44 as published, then Shoal's
# commits), entered through [patch.crates-io]; MIMALLOC_PURGE_BUDGET (µs, unset or 0 mimalloc's own purge) and
# MIMALLOC_PURGE_BUDGET_SHARE (percent, 25 unless set). Its own tests, in release and under mimalloc's checks; its build
# script reruns on any change under c_src/ (cc alone watches only its environment). A lab worktree under target/lab/<x>/
# needs a libmimalloc-sys link beside it, as it has glommio's, openraft's and base2histogram's
(cd ../libmimalloc-sys && cargo test --release --features extended --test purge_budget)
(cd ../libmimalloc-sys && cargo test --features extended,debug --test purge_budget)
# and in process against 100 ms, O195's harness with the budget's sides (d100, b<N>, b<N>s<P>, off): it holds shoal-tmdb,
# the timers and the governor and puts them back, and never touches reef. The record is shoal-spike-scan/results/o219/README.md
QUICK=1 sh shoal-spike-scan/results/o219/inproc.sh
sh shoal-spike-scan/results/o219/inproc.sh                       # d100,b50,b25, four rounds at 256
MERGE_HOLD_NODE_MEMORY=4GiB NAME=pressed SIDES=d100,b50 sh shoal-spike-scan/results/o219/inproc.sh
python3 -I shoal-spike-scan/results/o219/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/inproc/runs
# and on the lab (2026-12-18, the user's choice): O194's cell alone at 6 GiB and at 1350 MiB a node, one build both sides
# at the predictions' commit, side A today's unit and side B the budget through the drop-in (AB_B_ENV), every node
# traced (ALLOCTRACE=1, o195-bursts.bt), `fetch` copying each host's trace gzipped beside its round. $L holds the
# glommio, openraft, base2histogram and libmimalloc-sys links; LAB and BUILD absolute (`build` cds into BUILD). A quick
# pass first, its captures moved aside after its fetch, so the 6 GiB leg starts on loaded drives; the pressed leg right
# after, in a LAB of its own with its own snapshot. The predictions are shoal-spike-scan/results/o219/lab-predictions.md
L=$PWD/target/lab/o219
git worktree add --detach $L/wt HEAD
for d in glommio openraft base2histogram libmimalloc-sys; do ln -s "$(realpath ../$d)" $L/$d; done
LAB=$L BUILD=$L/wt sh shoal-spike-scan/results/m23-lab.sh build      # and snapshot, check
QUICK=1 LAB=$L BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 ALLOCTRACE=1 AB_A=$L/wt AB_B=$L/wt \
    AB_B_ENV="MIMALLOC_PURGE_BUDGET=50" OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/lab-quick \
    sh shoal-spike-scan/results/m23-lab.sh start                     # then fetch, and mv $L/captures $L/captures-quick
LAB=$L BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 ALLOCTRACE=1 AB_A=$L/wt AB_B=$L/wt \
    AB_B_ENV="MIMALLOC_PURGE_BUDGET=50" OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/lab \
    sh shoal-spike-scan/results/m23-lab.sh start
LAB=$PWD/target/lab/o219-pressed NODE_MEMORY=1350MiB BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 ALLOCTRACE=1 \
    AB_A=$L/wt AB_B=$L/wt AB_B_ENV="MIMALLOC_PURGE_BUDGET=50" \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/lab-pressed sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/lab/cell \
    > shoal-spike-scan/results/o219/lab-report.md                    # and lab-pressed into lab-pressed-report.md
python3 -I shoal-spike-scan/results/o194/overhead-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/lab/cell \
    > shoal-spike-scan/results/o219/lab-overhead-report.md
python3 -I shoal-spike-scan/results/o219/lab-alloc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/lab/cell \
    > shoal-spike-scan/results/o219/lab-alloc-report.md
# the second cell (2026-12-18, the user's "Fix the pricing"): the fork at 51a7662, a return priced per call and per unit.
# In process first, then the old price beside the new in one session: ALT_BIN is a merge_holds built with the fork
# checked out at 996af4d (and back on master after), run by every side named with an x
OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/inproc-priced SIDES=d100,b50 sh shoal-spike-scan/results/o219/inproc.sh
ALT_BIN=../shoal-benchmarks/shoal-spike-scan/results/o219/inproc-priced/bin/merge_holds-fork996af4d NAME=prices \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/inproc-priced SIDES=d100,b50,xb50 sh shoal-spike-scan/results/o219/inproc.sh
# then the cell as above in a worktree of its own at the second predictions' commit, L=$PWD/target/lab/o219b, its OUTs
# o219/lab2-quick, lab2 and lab2-pressed, the pressed leg's LAB $PWD/target/lab/o219b-pressed, its reports lab2-*.md
# O219's price read (2026-12-19): the second cell's node, side B alone, every node traced by o219-price.bt beside
# O195's (PRICETRACE=1): a quick pass, two side-rounds at 6 GiB, two at 1350 MiB; its predictions are the last section
# of o219/lab-predictions.md. The tracer checked in process first, through inproc.sh's TRACE:
TRACE=shoal-spike-scan/results/o219-price.bt SIDES=b50 ROUNDS=1 WARMUP=10 SECS=30 REST=2 NAME=check \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/price-check sh shoal-spike-scan/results/o219/inproc.sh
python3 -I shoal-spike-scan/results/o219/lab-price-report.py \
    ../shoal-benchmarks/shoal-spike-scan/results/o219/price-check/check/b50-r1.trace
# the lab: the second cell's build, a LAB of its own snapshotted first (o219c, the pressed leg's o219c-pressed)
L=$PWD/target/lab/o219b
LAB=$PWD/target/lab/o219c BUILD=$L/wt CELL_ONLY=1 CELL_ARMS=rw50,insert100 ALLOCTRACE=1 PRICETRACE=1 AB_ORDER="B B" \
    AB_A=$L/wt AB_B=$L/wt AB_B_ENV="MIMALLOC_PURGE_BUDGET=50" OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/price \
    sh shoal-spike-scan/results/m23-lab.sh start   # QUICK=1 first (OUT .../price-quick); pressed: NODE_MEMORY=1350MiB, .../price-pressed
python3 -I shoal-spike-scan/results/o219/lab-price-report.py ../shoal-benchmarks/shoal-spike-scan/results/o219/price/cell \
    > shoal-spike-scan/results/o219/price-report.md   # and price-pressed into price-pressed-report.md
# the third cell (2026-12-19, the user's "whole run a budget"): the fork at 5a8e0a6, a piece its run's whole rest. The
# fork's tests first (cd ../libmimalloc-sys && cargo test --features extended --test purge_budget, and with debug), then
# the in-process check as above with OUT .../o219/whole-check, then the second cell's chain at the third predictions'
# commit: L=$PWD/target/lab/o219d, the pressed leg's LAB $PWD/target/lab/o219d-pressed, OUTs o219/lab3-quick, lab3 and
# lab3-pressed, its reports lab3-*.md by cell-ab-report.py, o194/overhead-report.py and o219/lab-alloc-report.py
# the fourth cell (2026-12-19, the user's "return before evicting"): the fork at 0d219d5, a shard past its node's memory
# returning what its thread owes first (memory::return_owed). Its tests: the fork's as above, then
reef test -p shoal --test owed_purges
reef test -p shoal-proto --lib an_owed_return
MERGE_HOLD_NODE_MEMORY=4GiB NAME=pressed SIDES=d100,b50 ROUNDS=2 \
    OUT=../shoal-benchmarks/shoal-spike-scan/results/o219/owed-check sh shoal-spike-scan/results/o219/inproc.sh
# then the third cell's chain at the fourth predictions' commit: L=$PWD/target/lab/o219e, the pressed leg's LAB
# $PWD/target/lab/o219e-pressed, OUTs o219/lab4-quick, lab4 and lab4-pressed, its reports lab4-*.md as the third's;
# each member's owed_returns and owed_bytes are in its captures' memory samples
# the fifth cell (2026-12-19, the user's "pay it in steps"): the fork at 178cf74, a shard past its node's memory
# paying what its thread owes a piece a poll (memory::pay_owed), that check's eviction put off a check. Its tests: the
# fork's as above, owed_purges and an_owed_return as the fourth's, and reef test -p shoal-core --lib server::memory::tests;
# then the in-process check as the fourth's with OUT .../o219/steps-check, then the fourth cell's chain at the fifth
# predictions' commit: L=$PWD/target/lab/o219f, the pressed leg's LAB $PWD/target/lab/o219f-pressed, OUTs o219/lab5-quick,
# lab5 and lab5-pressed, its reports lab5-*.md as the fourth's; lab-owed-report.py adds owed_pieces and owed_deferrals
# since 2026-12-19 every unit shoaladm renders sets MIMALLOC_PURGE_BUDGET=50 (the user's "deploy at 50 µs"), so side A's
# "today's unit" carries the budget: an A/B against none names AB_A_ENV="MIMALLOC_PURGE_BUDGET=0" (0 is mimalloc's own purge)
reef test -p shoaladm --lib deploy::unit   # every_unit_spends_its_allocators_purges_from_a_budget
# O230, a chunk's root written into room its shard's thread keeps (2026-12-24, KeptRoot, walk/kept_roots.rs). Its harness:
# M24's exit harness in its pace sweep at a deployed node's allocator setting (ALLOC=node: MIMALLOC_PURGE_BUDGET=50 and
# MIMALLOC_GENERIC_COLLECT=1000000 beside the purge delay), and an arm traced by o230-frees.bt (freestrace=1): a page
# retired by its own thread's free, a block freed across threads, a page handed back to its segment, each by stack and
# block size, on the shards' cpus. Its stacks need frame pointers (RUSTFLAGS_EXTRA="-C force-frame-pointers=yes" and
# CFLAGS=-fno-omit-frame-pointer); its arm's purge counts are not read. Each lab's settings are a sourced env.sh:
# target/lab/o230 (the attribution at 7aa7b930, two rounds), target/lab/o230-fpb (side B traced, one round) and
# target/lab/o230-ab (A b682c74d, B 44fa9d44, four rounds, one codegen unit), each worktree with glommio, openraft,
# base2histogram and libmimalloc-sys linked beside it. fetch copies JSON alone, so each capture's .alloc, .perf and .frees
# go to OUT/captures by hand; the reports are copied back beside the record. The record is
# shoal-spike-scan/results/o230/README.md, its predictions o230/predictions.md
reef test -p shoal-core --lib -- tables::walk::kept_roots a_warmed_chunk_allocates_nothing a_chunk_of_rows_held_out_of_line
. target/lab/o230-ab/env.sh
sh shoal-spike-scan/results/m24-exit-lab.sh snapshot
BUILD=$AB_A sh shoal-spike-scan/results/m24-exit-lab.sh build; BUILD=$AB_B sh shoal-spike-scan/results/m24-exit-lab.sh build
sh shoal-spike-scan/results/m24-exit-lab.sh check
QUICK=1 sh shoal-spike-scan/results/m24-exit-lab.sh start    # then fetch, and move $LAB/captures aside
sh shoal-spike-scan/results/m24-exit-lab.sh start            # then status, stop, fetch, verify
python3 -I shoal-spike-scan/results/o230/lab-report.py $OUT/arms.json > shoal-spike-scan/results/o230/ab-lab-report.md
python3 -I shoal-spike-scan/results/o230/frees-report.py $OUT/captures p25f none > shoal-spike-scan/results/o230/ab-frees-report.md
# O232 (2026-12-24, not applied): a largest page's encode step copies past the room their thread keeps. what_a_body_in_
# partitions_costs prints each run's shard minor faults (41f08e92). The count: one stock-mimalloc run of side A under
# o232-copies.bt, each mi_malloc_aligned of 1,280 bytes at 16 on the shard's cpu a kibibyte copy made afresh, its counts
# put in runs by the monotonic clock; its timings are the uprobe's and not read. The A/B: side A 41f08e92 against the
# candidate 511feb99 (a 5 MiB room, reverted), each built at one codegen unit into /optane/shoal-target/o232-ab/target-<a|b>
# from target/lab/o232-ab/wt-<a|b>, eight rounds A B B A B A A B, each on stock mimalloc, a node's mimalloc setting and the
# system's malloc. Each script holds europa's tmdb node and never touches reef.service. The record is
# shoal-spike-scan/results/o232/README.md, its rule and predictions o232/predictions.md
sh shoal-spike-scan/results/o232/build-a.sh; sh shoal-spike-scan/results/o232/build-b.sh   # one after the other
bash shoal-spike-scan/results/o232/run-count.sh > target/lab/o232-ab/count.log 2>&1
bash shoal-spike-scan/results/o232/run-inproc.sh > target/lab/o232-ab/inproc.log 2>&1
python3 -I shoal-spike-scan/results/o232/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o232/inproc-cgu1
# O233 (2026-12-24, applied): a get parked on a partition it must read copied its whole filter, and each replay built
# its lookup again. what_a_parked_get_costs (scan_cpu, ignored): 200,000 unsorted 64 B items on one shard, twenty gets a
# run by 3 titles and by 3,000, resident (10,000 items a get) and archived (1,000 items a get, each a park). The A/B:
# side A e6c864aa against side B 085e402d, each built at one codegen unit into /optane/shoal-target/o233-ab/target-<a|b>
# from target/lab/o233-ab/wt-<a|b>, four rounds A B B A B A A B on mimalloc. run-inproc.sh holds europa's tmdb node and
# never touches reef.service. The record is shoal-spike-scan/results/o233/README.md, its rule and predictions
# o233/predictions.md
SHOAL_O233_ROWS=5000 reef test -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_parked_get_costs   # debug smoke
sh shoal-spike-scan/results/o233/build-a.sh; sh shoal-spike-scan/results/o233/build-b.sh   # one after the other
bash shoal-spike-scan/results/o233/run-inproc.sh > target/lab/o233-ab/inproc.log 2>&1
python3 -I shoal-spike-scan/results/o233/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o233/inproc-cgu1
# O234 (2026-12-24, applied): a string filter's lookup read every resident row's title to hash it, where a line search
# compares its length first. what_a_title_lookup_costs (scan_cpu, ignored): 200,000 unsorted 64 B items on one shard and
# the same rows as line items, whose title is an alias of String the derive never looks up, scanned by 3 to 30 titles
# of the rows' lengths and of a length they lack. what_a_resident_lookup_costs (shoal-proto, ignored) sets String's
# cut-over. The A/B: side A eabed140 against side B df25f986, each built at one codegen unit into
# /optane/shoal-target/o234-ab/target-<a|b> from target/lab/o234-ab/wt-<a|b>, four rounds A B B A B A A B on mimalloc,
# what_a_title_lookup_costs then what_a_spec_costs a round. run-inproc.sh holds europa's tmdb node and never touches
# reef.service. The record is shoal-spike-scan/results/o234/README.md, its rule and predictions o234/predictions.md
SHOAL_O234_ROWS=5000 reef test -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_title_lookup_costs   # debug smoke
CARGO_TARGET_DIR=/optane/shoal-target/o234-micro cargo test --release -p shoal-proto --lib --no-run
taskset -c 8 <that binary> --ignored --nocapture --exact shared::filters::tests::what_a_resident_lookup_costs
sh shoal-spike-scan/results/o234/build-a.sh; sh shoal-spike-scan/results/o234/build-b.sh   # one after the other
bash shoal-spike-scan/results/o234/run-inproc.sh > target/lab/o234-ab/inproc.log 2>&1
python3 -I shoal-spike-scan/results/o234/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o234/inproc-cgu1
# m40-shard (F174, 2026-12-26): a shard's inbox by level, a request's reads in its level's queue and a Critical
# connection's relays in Critical's queue. The inbox's order, bounds, fences and held count, the level's queues, who may
# name Critical and the hello's bit; then three rows against a node in process, each failing on d9fc9184: a Critical get
# ahead of a held shard's queue, a Bulk get within its bound under a steady Standard level, and a principal without
# `critical` waiting its turn and refused. Each rank is read on one connection (note answer-order-across-connections)
reef test -p shoal-core --lib -- inbox level_queues authorize
reef test -p shoal-proto --lib -- protocol::tests
reef test -p shoal --test levels
# a node before levels serves a flagged Critical connection as any other: the fixture's row against a build at 22eb36f6
SHOAL_PREVIOUS_TEST_BINARY=<cluster_fixture built at 22eb36f6> <this build's cluster_fixture> a_node_before_levels_runs_a_named_one_at_its_default
# its third criterion on europa (X43's leg 1 ported): release, one shard on cpu 8, the client on 12 to 14, storage on the
# Optane, the governor at performance and the tmdb node held, each put back after; LEVELS_ORDER, LEVELS_SECS,
# LEVELS_RATE and LEVELS_LOADS move it. The record is shoal-spike-scan/results/m40/levels-report.md, F174's Performance
CARGO_TARGET_DIR=/optane/shoal-target cargo test --release -p shoal --test levels --no-run
SHOAL_TEST_EXCLUDE_CORES=0-7 SHOAL_LEVELS_DIR=/optane/shoal-target/m40/levels \
    LEVELS_OUT=../shoal-benchmarks/shoal-spike-scan/results/m40/levels.jsonl \
    taskset -c 12-14 <that binary> levels_timing --ignored --nocapture --test-threads 1
python3 -I shoal-spike-scan/results/m40/levels-report.py > shoal-spike-scan/results/m40/levels-report.md
# m40-latency-ring (F181, 2026-12-27): a Critical queue's file reads on glommio's latency ring. The fork's three tests
# read each ring's counts around a read and a write, on tmpfs and with GLOMMIO_TEST_POLLIO_ROOTDIR on the Optane's XFS,
# where the reads are direct; shoal's mark is level_queues' test, and an object executor's an assertion in the lane's
(cd ../glommio && cargo test -p glommio --lib -- latency_reads)
(cd ../glommio && GLOMMIO_TEST_POLLIO_ROOTDIR=/optane/shoal-target/glommio-tests cargo test -p glommio --lib -- latency_reads)
reef test -p shoal-core --lib -- level_queues an_object_executors_critical_and_bulk_queues_carry_their_io_priority
# its perf criterion, the same timing with a third side: `main` is the get at Critical with its read kept on the main
# ring (faults::keep_critical_reads_on_main_ring); LEVELS_SIDES names the sides, A running them in order and B reversed.
# About 15 minutes for 36 arms, the governor and the tmdb node held and put back by a trap. The record is
# shoal-spike-scan/results/m40/latency-ring-report.md, F181's Performance
SHOAL_TEST_EXCLUDE_CORES=0-7 SHOAL_LEVELS_DIR=/optane/shoal-target/m40/latency-ring \
    LEVELS_SIDES="control main critical" LEVELS_LOADS="alone standard both" \
    LEVELS_OUT=../shoal-benchmarks/shoal-spike-scan/results/m40/latency-ring.jsonl \
    taskset -c 12-14 <that binary> levels_timing --ignored --nocapture --test-threads 1
python3 -I shoal-spike-scan/results/m40/latency-ring-report.py > shoal-spike-scan/results/m40/latency-ring-report.md
# m40-device (F175, 2026-12-26): a device's gate by level. Every I/O counted at its level (a WAL batch's at Standard),
# the gate held shut by a Standard read and open a hold after, a Standard scan read never held, a root's media over the
# probe, the old scans.* pace keys refused by name (null included); then a Bulk scan alone on a solid state root, open and
# unpaced, and beside a get held by hold_partition_reads, shut; a rotational root keeping today's ceiling and trickle;
# and a node refusing each old key at its start. A test of a device's pace names its pages Bulk (ordered pages are
# Standard and never held) and its roots `media: rotational` where a ceiling or a share binds alone (utils::with_media)
reef test -p shoal-core --lib -- scans:: wal::tests::a_wal_batch_is_standard_io_on_its_device conf::
reef test -p shoal --test scan_admission --test ordered_pages
SHOAL_TEST_ROTATIONAL=1 reef test -p shoal --test scan_admission --test ordered_pages --test tablet_walk
reef test -p shoaladm --lib -- render form
reef test -p shoal-bench --test deploy_render
# m40-ioprio (F176, 2026-12-26): each SQE's I/O priority by level. The fork's rows read each SQE filled back from a
# cfg(test) record in fill_sqe: a read in each queue at its priority (and the kernel taking best effort 0 and 7 with no
# privilege), a scope honoured and never reaching a spawned task's first poll, only reads and writes carrying one. Run
# them once more with GLOMMIO_TEST_POLLIO_ROOTDIR on a real device (an Optane's XFS) so the reads are direct; /tmp is a
# tmpfs on europa. Shoal's rows read glommio::executor().io_priority() in each level's queue and under at_level
cd ../glommio/glommio && cargo test --lib -- --test-threads 4 io::priority
mkdir -p /optane/shoal-target/glommio-test && cd ../glommio/glommio && GLOMMIO_TEST_POLLIO_ROOTDIR=/optane/shoal-target/glommio-test cargo test --lib -- --test-threads 4 io::priority
reef test -p shoal-core --lib level_queues
# m40-exit (2026-12-27): M40's exit on the lab, its record docs/src/future-work/scans/m40-exit.md and its predictions
# shoal-spike-scan/results/m40/exit-predictions.md. The worktree target/lab/m40-exit/wt-m23 at the harness commit, with
# links to the sibling forks in target/lab/m40-exit; its three builds one after the other
LAB=target/lab/m40-exit sh shoal-spike-scan/results/m23-lab.sh build
LAB=target/lab/m40-exit DRIVERS_SIDES=after sh shoal-spike-scan/results/m23-lab.sh build-drivers
CARGO_TARGET_DIR=/optane/shoal-target reef test --release -p shoal --test levels --no-run
# row 3, a Critical get beside Standard saturation, in process on europa at levels_timing's defaults (control and
# critical, A B B A, 20 s arms, every load): about 14 minutes, the tmdb node stopped and the governor at performance,
# both put back by a trap however it ends
mkdir -p /optane/shoal-target/m40/exit-critical
SHOAL_TEST_EXCLUDE_CORES=0-7 SHOAL_LEVELS_DIR=/optane/shoal-target/m40/exit-critical LEVELS_OUT=../shoal-benchmarks/shoal-spike-scan/results/m40/exit-critical.jsonl taskset -c 12-14 <that binary> levels_timing --ignored --nocapture --test-threads 1
python3 -I shoal-spike-scan/results/m40/levels-report.py ../shoal-benchmarks/shoal-spike-scan/results/m40/exit-critical.jsonl
# rows 1 and 2, the reference cell beside a whole scan at Bulk and Big alone, on M23's side cluster: three sides, A with
# every Bulk limit lifted, C with the device's alone, B the defaults; a side's levels.bulk is AB_<side>_LEVELS, its keys
# split at semicolons. QUICK=1 first (every arm once, Big at a tenth); the counted twelve side-rounds about 4.8 h
X=m40-exit; E="LAB=target/lab/$X OUT=../shoal-benchmarks/shoal-spike-scan/results/$X BIGCELL_ONLY=1 PACED_RATE=0"
env $E sh shoal-spike-scan/results/m23-lab.sh snapshot && env $E sh shoal-spike-scan/results/m23-lab.sh check
env $E AB_ORDER="A C B B C A A C B B C A" AB_A_LEVELS="device_time: 1s; link_share: null; disk: {ceiling: 64GiB, trickle: 64GiB}" AB_C_LEVELS="device_time: 1s; disk: {ceiling: 64GiB, trickle: 64GiB}" sh shoal-spike-scan/results/m23-lab.sh start
env $E sh shoal-spike-scan/results/m23-lab.sh fetch && env $E sh shoal-spike-scan/results/m23-lab.sh verify
python3 -I shoal-spike-scan/results/m23-report.py <a dir of one side's rounds>
python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/$X/m23 --pair B,C
python3 -I shoal-spike-scan/results/m40/exit-gate.py ../shoal-benchmarks/shoal-spike-scan/results/$X/m23
# row 4, a rebuild and a scrub under get100 at saturation (16 in flight, the least within 5% of the best of 16, 64 and
# 256), on the exit's build alone. DRIVERS_NO_BULK leaves tmdb's bulk pool out of the bench's inventory: a scrub of a
# pool with nothing placed is never called served (item 548), so the bench's deep_scrub, asking every pool, would wait
# out its timeout. Two rounds, about 1.2 h
E="LAB=target/lab/$X BUILD=$PWD/target/lab/$X/wt-m23 DRIVERS_AFTER=$PWD/target/lab/$X/wt-m23 DRIVERS_SIDES=after OBJECTS=$PWD/shoal-spike-scan/results/m40/exit-objects OUT=../shoal-benchmarks/shoal-spike-scan/results/$X DRIVERS_ONLY=1 DRIVERS_NO_BULK=1"
env $E DRIVERS_SPEC="--objects get100 --object-sizes 1MiB --concurrency 2,16 --events none,device_fail,deep_scrub --preload 100% --duration 90 --warmup 5 --runs 1 --event-timeout 1200 --allow-neighbours" sh shoal-spike-scan/results/m23-lab.sh start
python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/$X/m23
# i549-cause (2026-12-27): item 549's cause, isolated before M40 is delivered, its predictions
# shoal-spike-scan/results/m40/i549-predictions.md. The exit's build as three sides told apart by DRIVERS_LEVELS (`side=keys`
# separated by "|", a side's keys by "; "), every side but `before` on DRIVERS_AFTER's worktree: base the defaults, hold a
# 50 ms hold, depth 4. get100 at 2 in flight with a pool device failed, QUICK=1 first. The quick passes found the 50 ms
# hold leaving titan's gate open (its rebuild writes to its other pool device, which takes few Standard I/Os), so the
# counted rounds run base, shut (`hold: 1s`) and ceiling (DRIVERS_DEVICES, `recovery_ceiling: 16MiB` on every ssd
# device), four rounds at --event-timeout 400, about 1.5 h; the quick captures moved to $LAB/quick before them
X=m40-i549; W=$PWD/target/lab/m40-exit/wt-m23
E="LAB=target/lab/$X BUILD=$W DRIVERS_AFTER=$W OBJECTS=$PWD/shoal-spike-scan/results/m40/exit-objects OUT=../shoal-benchmarks/shoal-spike-scan/results/$X DRIVERS_ONLY=1 DRIVERS_NO_BULK=1 DRIVER_ROUNDS=4"
env $E sh shoal-spike-scan/results/m23-lab.sh snapshot
env $E DRIVERS_SIDES="base shut ceiling" DRIVERS_LEVELS="shut=hold: 1s" DRIVERS_DEVICES="ceiling=recovery_ceiling: 16MiB" DRIVERS_SPEC="--objects get100 --object-sizes 1MiB --concurrency 2 --events device_fail --preload 100% --duration 90 --warmup 5 --runs 1 --event-timeout 400 --allow-neighbours" sh shoal-spike-scan/results/m23-lab.sh start
env $E sh shoal-spike-scan/results/m23-lab.sh fetch && env $E sh shoal-spike-scan/results/m23-lab.sh verify
python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/$X/m23
# I549 (2026-12-28): a solid state device's gate kept by the drive under its volume (Resolved #549). The two rows of
# the seam (volumes named by Paces::with_drives) and the probe's on this host's sysfs; then F179's object rows and
# scan_admission in each mode
reef test -p shoal-core --lib -- scans::tests::two_volumes_of_one_drive_share_its_gate scans::tests::roots_on_volumes_of_one_drive_name_one_media devices::probe::tests::a_volumes_drive_is_the_whole_disk_under_it
reef test -p shoal --test scan_admission --test device_store
SHOAL_TEST_ROTATIONAL=1 reef test -p shoal --test scan_admission --test device_store
SHOAL_TEST_OBJECT_CACHE=64MiB reef test -p shoal --test scan_admission --test device_store
reef test -p shoal-core --lib -- objects::lane
# its lab A/B on i549-cause's harness: before (the fix's parent) against after (the fix), get100 at 2 and 16 in flight
# with a pool device failed, the predictions shoal-spike-scan/results/m40/i549-fix-predictions.md. Worktrees
# target/lab/i549-fix/wt-before and wt-after with the sibling forks linked into target/lab/i549-fix, built one after
# the other; QUICK=1 at --event-timeout 1200 first, then four rounds at a timeout the quick pass gives (T). A node logs
# each volume's drive once at INFO ("a volume's I/O is paced by the drive under it"), which titan's side node shows
X=i549-fix; L=$PWD/target/lab/$X
E="LAB=target/lab/$X BUILD=$L/wt-after DRIVERS_BEFORE=$L/wt-before DRIVERS_AFTER=$L/wt-after OBJECTS=$PWD/shoal-spike-scan/results/m40/exit-objects OUT=../shoal-benchmarks/shoal-spike-scan/results/$X DRIVERS_ONLY=1 DRIVERS_NO_BULK=1"
env $E sh shoal-spike-scan/results/m23-lab.sh build-drivers
env $E sh shoal-spike-scan/results/m23-lab.sh build    # x16's programs in BUILD, which start asks for on a drivers-only run too
env $E sh shoal-spike-scan/results/m23-lab.sh snapshot
env $E QUICK=1 DRIVERS_SPEC="--objects get100 --object-sizes 1MiB --concurrency 2,16 --events device_fail --preload 100% --duration 90 --warmup 5 --runs 1 --event-timeout 1200 --allow-neighbours" sh shoal-spike-scan/results/m23-lab.sh start
env $E DRIVER_ROUNDS=4 DRIVERS_SPEC="--objects get100 --object-sizes 1MiB --concurrency 2,16 --events device_fail --preload 100% --duration 90 --warmup 5 --runs 1 --event-timeout T --allow-neighbours" sh shoal-spike-scan/results/m23-lab.sh start
env $E sh shoal-spike-scan/results/m23-lab.sh fetch && env $E sh shoal-spike-scan/results/m23-lab.sh verify
python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/$X/m23
```

## 13. Other stores' S3 endpoints and the store comparison

```bash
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
```

## 14. bench-dataset

```bash
# the whole path against a node in process, nothing schema specific in it, and a real profile build.
# its `stats` test starts a cluster of one node and holds every metric of the stats view that
# says it moves (`Metric::under_load`) to a real run (F67)
cargo test -p bench-dataset
cargo test -p bench-dataset --test profile_build -- --ignored
```
