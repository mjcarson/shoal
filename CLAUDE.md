# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Where the detail lives

This file keeps what every session needs, and must stay under Claude Code's 40,000 character limit. Everything it
held until 2026-11-30 is kept verbatim in `.claude/reference/`, which no session loads by itself. **Read the matching
part before you change that code or run that harness, and add new commands and invariants there, never here:**

- `commands.md`: every build, test and lab command by area, the fixture's verbs, and each spike's and lab exit's
  runbook. Grep it for an F, O, X, M or item number, a test's name or a verb (`HOLD_WALK_READS`, `activate 7`).
- `architecture.md`: every crate, the server and client models and the wire protocol in full, with every invariant.
- `benchmarking.md`: shoal-bench, its workload kinds and the lab's before and after, in full.
- `process.md`: fixing a bug, adding a feature and planning docs, in full.

The old file whole is `~/backups/shoal-CLAUDE.md.2026-11-30`, and `git show 0b94f94d:CLAUDE.md`.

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

## Build and test

```bash
# You can't build just shoal on its own: build an example, the tests, or a crate that instantiates a schema
cargo build --example tmdb
cargo build --release -p tmdb-dataset
cargo build --release --bin shoal-workload
cargo check --workspace --all-targets
cargo test --workspace
cargo test <test_name>
# a plan drawn in reef: every id, arrow and doc link. `mdbook build docs` needs mdbook-reef on the PATH too
# (`cargo install --path ../reef/crates/mdbook-reef`, or PATH=../reef/target/debug:$PATH)
mdbook-reef check docs

# builds no `--workspace --all-targets` run reaches, each the guard of a regression
cargo check -p shoal-client-check --no-default-features      # D5: fails if a server path creeps into the client half
cargo check -p shoal-top --features native
# the shell exports `-C target-cpu=native`, which reaches wasm32 and beats every config file
cd shoal-top && RUSTFLAGS="-C target-cpu=generic" \
    cargo check --target wasm32-unknown-unknown --lib --features web
cargo test -p shoal --features otel --test trace_propagation   # F35
cargo build -p shoaladm -p shoalctl                             # F63
cargo check -p tmdb-dataset --features jemalloc-prof
cargo check -p shoal-bench --features stage-profile,hotpath --all-targets
cargo test -p shoal-bench --features stage-profile --test stage_join
cargo test -p shoal-bench --features hotpath --test hotpath_profile
# after any change to the engine's storage: four of room under the compiler's query depth of 128 (item 229)
cargo rustc -p shoal-core --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
cargo rustc -p shoal-bench --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
cargo check -p shoal-bench --features object-load --all-targets
cargo check -p shoal --benches --features bench                 # Resolved #367
cargo bench -p shoal --features bench --bench partitions -- --test
cargo test -p shoal-model                                       # `cargo tree -p shoal-model` never mentions glommio
cargo run -p shoal-model --example regenerate_schedules         # after a model change; tests only load
cargo tree -p shoal-loadgen | grep -c glommio                   # 0, as for shoaladm
cargo test -p shoal --test cluster_fixture -- --test-threads 6
SHOAL_CHILD_LOG=$PWD/target/child-logs cargo test -p shoal --test cluster_fixture -- <one test>
```

- **Run tests as `reef test <args>`** in place of `cargo test <args>` while a reef node is in progress.
- **The cluster fixture re-executes its binary as its children**, so it is its own test target. Run it at six
  threads: at thirty-two its children die at glommio's io_uring probe. Every test allocates whole cores, so the suite
  is what a loaded machine makes it. Its verbs (`FAULT_DIR`, `HOLD_*`, `ELECT`, `STATS`, ...) are in `commands.md`.
- **Never run two glommio test binaries at once**, and kill a hung one before the next run. Every glommio process a
  user runs shares 8 MiB of locked memory, which io_uring charges each ring and registered buffer to. A store's start
  is then refused *Cannot allocate memory*. europa's logins have it unlimited since 2026-11-23
  (`/etc/security/limits.d/90-shoal-memlock.conf`).
- **A systemd user unit gets 1024 open files** and fails on *Too many open files*: give it `-p LimitNOFILE=524288`.
- **Child logs.** `SHOAL_CHILD_LOG=<absolute dir>` writes one DEBUG file a child, hundreds of MB each. Use it for a
  targeted run only (one suite run wrote 54 GB and failed twenty-two tests on the I/O), under `target/`, never on a
  tmpfs. An empty value logs nothing. `SHOAL_CHILD_LOG_TESTS=<row>,<row>` keeps some rows' logs alone.
  `SHOAL_CHILD_LOG_LEVEL=info` logs less, since DEBUG slows a row enough to hide a race.
- **A failure that passes alone is never put down to a timeout.** It goes on `docs/src/appendix/flaky-tests.md` with
  its message and its kind. An assertion about what the system answered or holds is filed as a possible defect at
  once; anything else at its second run.
- **A test that arms a process-wide fault (`faults::*`) or subscriber gets a binary of its own, or a serial lock.**
  Keep it so when adding one.
- **An object or device change runs its suites twice more**: with `SHOAL_TEST_ROTATIONAL=1` (every device a disk) and
  `SHOAL_TEST_OBJECT_CACHE=64MiB`.
- **A fixture cluster serves a gated feature only past `activate <wire>`**, which shoaladm's bootstrap sends. The
  wires are listed under *Architecture*.
- **A test, arm or tool that means to reach one node pins `Routing::Endpoints`** (the fixture's `pinned()`), or it
  stops exercising the forward path.

## Lab and deploy

- **The lab** is titan and hyperion (Zen1, 4 cores and 8 threads, no cargo, SMT siblings on adjacent cpus), plus
  europa. Benchmarks run on titan or hyperion since 2026-09-30, as an A/B.
- **Build for a lab host with `RUSTFLAGS="-C target-cpu=znver1"`** into a target dir of its own (`target/deploy`,
  `target/lab/<x>/znver1`), never native: native dies of SIGILL on the Zen1 hosts.
- **Run two builds one after the other, never at once.** glommio's build script runs liburing's `configure` in the
  shared checkout, and two at once corrupt its `compat.h`.
- **A worktree sits beside the repo**, for the sibling path dependencies: glommio's fork, and the `openraft`,
  `base2histogram` and `libmimalloc-sys` forks through `[patch.crates-io]`. Commit in a fork on its current branch;
  never push.
- **The lab's inventories name `server: target/deploy/release/tmdb-dataset-node`**, installed as it is. Rebuild it at
  the commit from the bench's worktree (`cd <worktree> && CARGO_TARGET_DIR=<repo>/target/deploy RUSTFLAGS="-C
  target-cpu=znver1" cargo build --release -p tmdb-dataset`), and check the capture's `program_sha256` against it
  (item 254).
- **A lab script** (`*/results/*-lab.sh`) runs `snapshot`, `build`, `check`, `QUICK=1 ... start` (every arm once),
  `start`, `status`, `stop`, `fetch`, `verify`. It holds the tmdb node, the maintenance timers and the governors, and
  puts them back on every way out.
  - **A run ends by the script's `stop`, never `systemctl stop`**: its trap runs only once the bench it waits on exits.
  - `RESUME=1` keeps every capture that finished.
  - A chain of runs goes in a unit with `-p RefuseManualStop=yes`.
  - Never edit a script while it runs, since sh reads it as it goes.
  - Never build on europa while its unit runs.
  - Never point a run at the tmdb cluster's roots or devices.
- **Spikes.** `shoal-spike`, `-rows`, `-small`, `-scan` and `-bytes` are workspace members, thrown away like every
  spike's code. `shoal-spike-erasure`, `-checksum` and `-images` are workspaces of their own, so their candidates
  stay out of the lockfile. A lab branch (`target/lab/<x>/wt`) is never merged.
- **Deploy from a schema's project** (F63): `shoaladm new -o inventory.yml`, `shoaladm deploy`, `shoaladm status`,
  `shoalctl`. `shoaladm config default-inventory <file>` sets the inventory a command reads when given none.
- **The bench schema's pair** is `shoal-node` and `shoal-benchctl`, built `--release -p shoal-bench --bin ...` with
  znver1 into `target/deploy`. Its verbs are `new --from`, `bootstrap`, `status`, `upgrade [--activate|--rollback]` and
  `destroy --yes`.
- **The lab's nodes run as the system user `shoal`.** A node running as you on europa spends your io_uring
  locked-memory budget.
- **`shoaladm bench run`** (F66) benchmarks a schema against a dataset folder on a cluster of its own, every root,
  port and directory moved, and tears that cluster down after.
  - Prove a change on a side cluster isolated by `SHOAL_BIN_DIR` and `SHOAL_DEPLOY_HOME` under `target/lab/<f>/`.
  - **Never point it at tmdb without `--attach`**, which is read-only unless `--yes-write`.
  - `--stop-unit shoal-tmdb` frees the host.
  - `--dry-run` prints the plan.

## Benchmarking

`shoaladm bench` runs a schema's own workload on its own cluster, and is meant to replace `shoal-bench`
(`docs/src/appendix/todos.md#retiring-shoal-bench`). `shoal-bench` runs the engine's benchmarks, stores the results
with their provenance, compares them, and renders the book's results pages.

```bash
cargo run -p shoal-bench --release -- run --label <label>                  # micro + macro + hotpath + stages
cargo run -p shoal-bench --release -- run --label <label> --layer micro get_key
cargo run -p shoal-bench --release -- list --groups
cargo run -p shoal-bench --release -- run --label <label> --group conf/storage
cargo run -p shoal-bench --release -- run --label <label> --scale smoke --runs 2
cargo run -p shoal-bench --release -- compare <label>
cargo run -p shoal-bench --release -- status
cargo run -p shoal-bench --release -- render
cargo run -p shoal-bench --release -- render --check
cargo run -p shoal-bench --release -- explore --serve      # http://127.0.0.1:8321
```

- **`docs/perf/baselines/B1-performance.json` is frozen**, and `promote` refuses it.
- **`shoal.yml` is the benchmark config, and is committed.** Changing it invalidates the baseline.
- The benchmarks assume the `performance` governor.
- `run` refuses a dirty tree unless `--allow-dirty`.
- **Everything under `docs/src/performance/` except `benchmarking.md` and `baseline.md` is generated.** Never edit
  those pages; run `render`, which writes all eleven or none.
- **Never commit `target/explore/`**: it would break `render --check`. `--serve` needs `wasm-bindgen` at exactly the
  lockfile's version.
- **A workload's identifier is the key every comparison joins on.**
  - Never rename one; add and deprecate.
  - Append to `workload_ids::IDS`, whose position decides its port.
  - A new workload is one file, a line in `workloads::all()`, a line in `IDS`, and a family in
    `shoal-bench/src/render/family.rs`.
- **A regression is never attributed to a grid arm.** The grid says a mixture got slower; the isolating pairs say
  which half.
- Use a group rather than a prefix. A group selects, and never schedules.
- A full capture is about two hours, projected.

### Benchmark data lives in ../shoal-benchmarks

- **Every capture, sample, log and host-change record a lab run writes goes in the sibling repository
  `../shoal-benchmarks`**, at the path it would have here, and is committed there, never here (decided 2026-11-27).
- **What stays here** is what a person writes: `.md`, `.sh`, `.py`, `.bt`, `.c`, `.yml` and `.yaml`. Each
  `*/results/.gitignore` ignores the rest.
- **Every lab script writes there by default**, through its `OUT` (or `DATA` for older scripts).
- **A report over captures reads `../shoal-benchmarks/<path>`** and writes its markdown here at `<path>`. A report a
  record quotes is copied back here.
- **Commit the data there in the same session as the record here**, its message naming `Shoal-Commit: <hash>`.
- `docs/perf/runs/` and `docs/perf/baselines/` stay here.
- `shoal-bench render-stores` reads `../shoal-benchmarks/shoal-spike/results/stores`, and refuses by name without it.
- **This repository's history was rewritten on 2026-11-27.** A hash from before the rewrite is translated by
  `../shoal-benchmarks/shoal-commit-map.txt`, and a pin reef recorded by `reef-pin-map.md`.

### Commit first, then capture

A capture taken on a dirty tree is marked `uncommitted` forever. So:

1. **Commit the change**, all of it.
2. **Capture**, on a clean tree, under `performance`.
3. **`render`**, and commit the pages as a follow-up.

`--allow-dirty` is for throwaway captures only, deleted from `docs/perf/runs/` after.

### When a capture is needed

- **A workload was added, removed or changed.**
- **`shoal.yml`, the seed, or anything in `shoal-bench/src/workloads/` changed.** A field in `ScaleFacts` or a shared
  row type moves every workload's fingerprint.
- **A change claims a performance effect.** `optimizations.md` takes no entry as acted on without a benchmark that
  would show it.

None is needed for a docs, renderer or test-only change; `render --check` verifies a renderer change.

### Before and after on the lab

A lab number is an A/B, not a capture. **Any change that adds work to a node's query path gets one**, and a figure
that costs too much is sampled or moved behind a profiling feature
(`docs/src/performance/benchmarking.md#before-and-after-on-the-lab`; F65's page is the example):

1. **Commit the change.** Build `shoal-workload` at it and at the commit before it, each in a worktree beside the
   repo with znver1, one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, as an in-process A/B is too) and its
   own target dir, one after the other. `scp` both to the host.
2. **Write a scratch conf** under `target/lab/<feature>/` for four cores:
   - 2 shards with `exclude_cores: [0, 3]`, which puts the shards on cpus 2 and 4;
   - storage on `/opt/shoal`, tracing at `Warn`, no remote sink;
   - the client under `taskset -c 6,7` (Resolved #218).
3. **Prepare the host.** `sudo systemctl stop shoal-tmdb`, then `sudo cpupower frequency-set -g performance`.
   Afterwards restore `schedutil`, start the node, and check `status` shows 3 of 3.
4. **Run the sides back to back**, the first alternating by round, four rounds or more.
   - Wipe `/opt/shoal` before each run.
   - Run from a shell with `sudo prlimit --pid $$ --memlock=unlimited:unlimited`: under 8 MiB no shard registers its
     buffers.
   - A difference is a result only when the sides' run intervals are disjoint.
   - A run that syncs past about a minute on a 970 EVO crosses its change of flush, 0.8 ms to 2.8 (Resolved #351).
     Keep each run short of it or warm it past it, and say which.
5. **Quote the numbers on the feature's page**, labelled by host, cpu and governor. Nothing goes into
   `docs/perf/runs/` unless the user asks.

## Fixing a bug

**Every bug fix updates the docs in `docs/src/` in the same change as the code**, unasked.

1. **Find the item** in `docs/src/appendix/known-issues.md`. Its number is shared with the resolved page and never
   reused. A defect not yet filed takes the next free number.
2. **Reproduce before fixing.** Write the test first, run it against the unfixed tree, and keep its failure output
   for **Evidence**, which says whether the defect was established by reading the source or by reproducing it.
3. **Fix it, then move the item.**
   - Delete it from `known-issues.md`. If only part was fixed, leave the rest there and say so on both pages.
   - Add a row to `resolved-issues.md`.
   - Write `docs/src/appendix/resolved/<slug>.md`.
4. **The resolved page's sections, in this order:**
   - Symptom, Cause, Evidence, The fix, Alternatives rejected;
   - Invariants to uphold: what the fix depends on;
   - Still open;
   - Tests: what breaks if the fix is reverted, a row a test;
   - Related.
5. **Register it in `docs/src/SUMMARY.md`**, in item-number order.
6. **Sweep the docs for what the fix made false.** Run `grep -rn "<feature>" docs/src` and read every hit.
   - The pages most often stale: `tables/query-execution.md`, `tables/table-types.md`, `tables/partitions.md`,
     `api/shql.md`, `api/derive-macros.md`, `appendix/glossary.md`, `appendix/todos.md`, `appendix/optimizations.md`
     and `appendix/test-coverage.md`.
   - Check other resolved pages' *Still open* too.
7. **File what you found.**
   - A defect goes to `known-issues.md`.
   - A performance finding goes to `optimizations.md` as an `O` number. An optimization deliberately not taken is
     recorded, not dropped.
   - A missing feature goes to `todos.md`.
8. **Re-run and re-count.**
   - Run `cargo check --workspace --all-targets` and `cargo test --workspace`.
   - Update the baseline counts in `known-issues.md`'s and `test-coverage.md`'s headers, and `test-coverage.md`'s
     per-binary counts.
   - Every test that failed and passed again goes on `flaky-tests.md` with its message.

## Adding a feature

**Every feature updates `docs/src/` in the same change as the code**, unasked. It introduces a model the next person
will reason from.

1. **Find what it was filed as**, usually in `docs/src/appendix/todos.md` with a sketch. Where the sketch is wrong,
   say so on the page.
2. **Take the next free `F` number.** It is shared with `delivered-features.md` and never reused.
3. **Build it, then write `docs/src/features/<slug>.md`**, its sections in this order:
   - Context, What it does, Design choices, Alternatives rejected;
   - Limitations;
   - Invariants to uphold;
   - Performance;
   - Tests: what breaks if the feature is reverted, a row a test;
   - Related.
4. **Add a row to `delivered-features.md`**, and register the page in `SUMMARY.md` in `F` order.
5. **Sweep the docs**, as a fix does. A feature makes more pages stale.
   - The pages most often stale: `api/shql.md`, `api/derive-macros.md`, `tables/query-execution.md`,
     `tables/table-types.md`, `tables/partitions.md`, `appendix/glossary.md`, `introduction.md` and
     `operations/shoalctl.md`.
   - Check the `resolved/` pages' *Still open* and `optimizations.md` too.
6. **Say so where the old claim was.** Strike it through and keep it beside what replaced it, as
   `resolved/sort-keys.md` does.
7. **File what you found**, as a fix does. A piece deliberately not built goes in `todos.md` with its reason.
8. **Re-run and re-count**, as a fix does.

Code style for both: a docstring on every function, struct, enum and method, and an inline comment for each step.

## Planning docs

**Every planning doc draws the order of its work, in the same change that writes the plan.** It ends with a page
that draws all of it: what can start now, what waits on what, and what is done.

Since 2026-11-16 **the scans plan is drawn in reef** (`docs/src/future-work/scans/whats-left-todo.md`, its nodes
under `plan/`). Object storage, volumes and filesystem keep mermaid. A plan moves whole, never box by box
(`mdbook-reef import`). The full rules are in `process.md`.

**In reef** (the `reef` skill has every key):

- **Every piece of work is a node**: prerequisites, spikes, lab work, questions, gates, each gate's steps and exit,
  and the work beside the gates. A group is a file under `plan/` with `group:`.
- **Ids are the book's numbers**, unique across every plan: `F125`, `O146`, `X17`, `M23`, `Q38`, and `I346` for item
  346. Anything else gets a kebab id. A title opens with its number.
- **`needs` lists only what directly requires it.** Never the node's own group, nor an arrow a longer path implies.
- **Status.**
  - `status: done` on a node, in the change that finishes it.
  - `in-progress` while it is built.
  - `blocked`, with the reason.
  - Never set a status on a group, and never delete a finished node.
- **Optional work** gets `optional: true` and `helps`. Optional work that feeds nothing goes in "Optional, any time".
- **Every node links its page** (`docs`).
- **A larger feature is drawn down to its steps and exit.**
- **Every bug and optimization found on the way is a node**, in the change that files it.
  - It goes in the group it blocks, or in "Found on the way, any time".
  - It is done when fixed, and never taken off.
- **A What's left to do page is built of ```` ```reef ```` views** (`focus`, or `root` with `expand`).
  - It ends with the whole plan, in a section before *Keeping it current*.
  - A view never defines a node.
- **`acceptance` is written before the code.** Measured figures go in `performance`, never invented.
- **Run `mdbook-reef check docs` after every plan edit and before committing.** Look at a changed view in
  `mdbook serve docs`, in the navy and the light theme.

**In mermaid:**

- **Arrows.** An arrow points from work to what requires it, and only where no longer path implies it.
- **Levels.** Hold a box that can start now on the first level with a longer link (`X2 ---> Gate`).
- **Done is green with a ✅** (`classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff`), turned so by whoever
  finishes the work.
- **Optional** says `(optional)`, with a dashed border and dashed arrows (`classDef optional stroke-dasharray: 5 5`,
  `-.->`).
- **Never put `#` in a label**: write "Item 202".
- **Width.** A level wider than six boxes goes `flowchart LR`, or splits at a gate.
- **Found work.** A bug or optimization found on the way goes on its diagram and on the whole one.
- **The whole plan grows down** (`flowchart TB`, in titled `direction LR` subgraphs linked by their id).
- **Check it rendered** with `mdbook build docs`, in the navy and the light theme.

## Architecture

Shoal is a distributed database with persistence. Its shards are thread-per-core glommio executors, it runs one
`openraft` group per table and replica set, and it keeps objects on devices of its own. The full model, crate by
crate, is `.claude/reference/architecture.md`: **read its section for the code you change.**

### Crates

**Nothing outside `shoal-proto`, `shoal-client`, `shoal-core` and `shoal-derive` names any of them: callers go
through `shoal`** (F15).

- **shoal-proto** is the wire format and everything both peers agree on.
  - It covers framing, queries and SHQL, responses, SCRAM, the rustls config, placement, routes, scan lanes, devices,
    pool maps, rendezvous, stripes, partition layouts, scan frames and tokens, and grants.
  - **It links no async runtime**: no tokio, glommio or kanal.
- **shoal-channel** is `KeptReceiver`, a kanal receive that survives its future (Resolved #152). **Never race a bare
  kanal `recv()`** (`select!`, `timeout`, `race`). `tests/no_raced_receives.rs` scans for it.
- **shoal-client** is the tokio client: `Shoal<S>` and its pool. It links no engine.
- **shoal-core** is the engine.
  - It holds `server/` (shards, queries, the listener, `database.rs`, `routing.rs`) and `server/tables/storage/`.
  - It holds `server/devices/`, `server/objects/` (the object executors and the device store) and
    `server/shard/objects/` (an object operation's coordinator).
  - It holds the walk and scans (`tables/walk*`, `shard/walk.rs`, `shard/scan.rs`), `server/control/` and
    `server/wal/`.
  - It depends on `shoal-proto`, and **never** on `shoal-client`.
- **shoal-derive** is the macros. It emits `::shoal::` paths only, and depends on no shoal crate.
- **shoal** is the facade. `default-features = false` leaves a client.
- **shoal-client-check** is a schema built against the client alone, which fails if a server path creeps in.
- **shoal-top** is the benchmark explorer. `shoal-bench` enters it with `default-features = false`, and it never
  depends on `shoal-bench`, whose `walkdir` does not build for wasm32.
- **shoal-model** is the deterministic protocol models: P1-P6, the stripe model's P7-P13 and P15-P17, and the scan
  oracle.
  - It depends on serde alone and names no shoal crate.
  - A new field in a saved schedule is `#[serde(default, skip_serializing_if = ...)]` at today's behaviour. Every
    saved file and X1's digests stay the same.
- **shoal-loadgen** is the schema-generic benchmark driver (F66). **shoaladm** is deploy, bench and the wizard;
  **shoalctl** is the UI. **All three link no engine.**
- **The rest**: tmdb-dataset (`examples/tmdb_dataset/`), bench-dataset (`examples/bench_dataset/`, the bench path's
  test schema), and the spikes (`shoal-spike*`).

### Key abstractions

- **Persistent tables.** `PersistentSortedTable<T, Storage, TableNames>` is partitioned and sorted.
  `PersistentUnsortedTable<T, Storage, TableNames>` is partitioned only.
- **Ephemeral tables.** `EphemeralSortedTable<T>` and `EphemeralUnsortedTable<T>` are **aliases** of the same two
  with `NoStorage`. Nothing they hold is evicted, and nothing survives a restart.
- **Buckets.** `Bucket<Marker, Db, TableNames>` is a bucket's two generated tables, `{Marker}ObjectMeta` and
  `{Marker}StripeMeta` (F79).
- **`#[derive(ShoalSortedTable)]` and `#[derive(ShoalUnsortedTable)]`** generate a table's query structs and its
  trait impl.
- **`#[shoal::db]`** (`#[shoal::db(client)]` for the client half; there is no `shoal_db`):
  - it rewrites the table field types;
  - it generates `TableNames`, the `*Client` struct, and `QueryKinds` and `ResponseKinds`;
  - it classifies a field by `Sorted`, `Unsorted`, `Persistent`, `Ephemeral` or `Bucket` in its type's first
    segment.
- **A client's query of a generated table is refused `GeneratedTable` at the front door, whoever asks.**
- **Field attributes:**
  - `#[shoal_table(db = "DbName", dataset)]`. With `dataset` the table loads from a dataset file, and its row derives
    `serde::Deserialize`.
  - `#[shoal(partition)]`, required.
  - `#[shoal(sort)]`: any `SortKey`, and several fields make a tuple. Chrono's times go through `shoal::time`.
  - `#[shoal(filter)]` and `#[shoal(update)]`.
  - `#[shoal(aggregate)]`: an integer or float a scan's aggregate may sum, or take the least or greatest of. It is
    named on the wire by its position, so it moves no fingerprint.
  - `#[shoal(partition, place)]`, `order`, `cover` and `spread = N`: a declared order (F163).

### Server and client model

- **Shards.** One shard runs per core, and cpu 0 is kept for coordination. A cluster node also keeps the control
  core's whole physical core for its control thread, unless `cluster.control_core_shared`.
- **Executors and slots.** A shard is an executor, owning `Shard-N`'s files, that hosts slots: the shards a peer
  names (`cluster.slots`), claimed once and never moved.
- **Rehomes.** Changing `resources.cores` is a rehome, run before any shard starts.
- **Routing.** Shards talk over `kanal`, and a consistent hash ring routes partitions.
- **Clusters.** A `cluster:` block makes a node a member.
  - An embedded openraft control group holds the membership, the `TabletMap` pushed to every shard and client, and
    the plans.
  - Every tablet is replicated by a group per table and replica set, on the shard's shared WAL.
- **Object work** runs on object executors of its own on `resources.object_cpus`, **never on a table shard**.
- **Clients** route by topology by default (F74): writes and strong reads go to a group's preferred leader, and reads
  at `One` to a holder. A scan is a stream of pages a tablet, held to its floors.

### Invariants that break things

Each is one line here, with its reasons in `architecture.md`.

**Async and the loops**

- **Never hold a `RefCell` borrow across an `.await`** on the control core or a shard.
- **Never `glommio::spawn_local` under a live borrow**: glommio polls the task before the call returns.
- **Never await a group's `apply` on the shard loop**, and **a shard's loop never awaits a core**.
- A shard's loop yields between messages, and a link's answers reach the network from the link's own task (item 284).
- Never retry a proposal on a metrics change without a backoff.
- A control append waits at least `CONTROL_APPEND_FLOOR` (1 s).

**Files and archives**

- **Every file the object store is done with is closed explicitly** (`store::close`).
- **Never `DmaFile::clone()` an archive's file.** Every `OpenArchive` holder releases its share.
- Whatever counts, names or moves an archive's records takes `held_records()`.
- Every chain reader reads its pieces.
- `MapIntent` is append only, and no larger than it was.
- **Every `QueryKinds` payload is boxed** (`AsBox`), or the next append changes every bundle's stride.

**Walks, scans and buffers**

- Never await between a walk page's capture and its archive view.
- **A buffer handed to another thread is always the heap's.**
- A walk's record never leaves its executor as a glommio `ReadResult`.
- **Never await a draw on a shard's loop.**
- The scan budget serves its draws in turn (`in_turn`), by level first since F178; never make the object store's budget so.
- A driver's page is never paced by the scans' share, nor drawn from the scan budget.

**Objects and placement**

- **A stage is discarded only on a definite refusal or a committed fact, never after a timeout.**
- **Nothing is decided by a time a row carries.**
- Placement is weighted rendezvous on `rendezvous::LOG2_TABLE`, integers throughout: **never take a weight as a float
  or a logarithm from libm**.
- Never call `ReadPolicy::LeaseRead` without `Lease::holds_for_reads` first.
- Count a disk read only through `read_from`'s guard. An in-flight gauge is held by a guard, never by a pair of calls.
- A chunk is never extended in place.
- Under `apply_sync: shared`, never leave an unwritten extent in a chunk or a pool file.

**Connections**

- **Every frame a client writes on a pooled connection goes through `ConnShared::write`**, which writes queued
  cancels first.
- **A cancel never stops a write.** A covered read is refused, never dropped.
- Keep `CancelBoard::covers` one atomic load while the board is empty.
- Only a connection's own write relay sets its socket's pace.
- The replication and control lanes set `TCP_RTO_MIN_US`. Lanes of bytes keep the kernel's.

**Node settings**

- **Never default `object_congestion` to BBR without its retransmissions read.**
- Never move `io_worker_cpus` off `own` without a node's syncs measured where they are sent from (O171).
- **`MIMALLOC_PURGE_DELAY` is 100, never `-1`**: a node's budget is judged on its resident memory every 250 ms.
- Judge a node's floor by what eviction could free, never by every row.
- Change `EvictionList` only through its methods.

**Layouts and the wire**

- `PARTITION_LAYOUT_VERSION`, `LISTING_LAYOUT_VERSION`, `ORDERED_LAYOUT_VERSION` and `DECLARED_LAYOUT_VERSION` move
  with any change to the bytes they name.
- Never give the engine's partitions an `archived =`, a `derive(..)` or a `bytecheck(..)`.
- **On the wire every count is capped before anything is sized by it.**
- A frame that cannot be right ends its connection.
- **No object or scan head is an archive**, and a new field takes reserved bytes.
- `scan` is a privilege `read` never implies.
- A bucket's listing is admitted by `scan` on the bucket, and its target is its `BucketId`, never its generated
  table.

### Wire versions

A cluster takes up a feature only once its wire is activated (`activate <n>`, which shoaladm's bootstrap sends). A
standalone node always has it.

| Wire | What it gates | Wire | What it gates |
|---|---|---|---|
| 7 | conditional and object writes | 16 | chunk files sized by class |
| 8 | devices committed | 17 | restore drives fenced |
| 9 | stripes, pinned pools, the object lane | 18 | scans ([`CLIENT_CAP_SCANS`](code:shoal-proto/src/shared/protocol/scan/frames.rs::CLIENT_CAP_SCANS), the `scan` grant) |
| 10 | moves and rebuilds | 19 | fields records |
| 11 | scrubs | 20 | aggregates |
| 12 | erasure coded pools | 21 | bucket listings |
| 13 | rotational devices | 22 | ordered pages |
| 14 | reclamation and device verbs | 23 | pieces packed past 128 records |
| 15 | schema extension | 24 | snapshot format 4, partitions in pieces |
| | | 25 | updates bounded at apply (`RowTooLarge`) |
| | | 26 | every table's writes named by their key (item 453) |
| | | 27 | a sorted partition's live rows in its map (O203) |
| | | 28 | an archive map's runs paged, a block a step (O214) |
| | | 29 | a scrub's steps count what they passed over (F172) |
| | | 30 | the `critical` grant (F173) |
| | | 31 | the `standard` grant (item 537) |
| | | 32 | a write held to any field of its row (F190) |
| | | 33 | an aggregate by group (F191) |
| | | 34 | what a member runs, listed and stopped (F192) |
| | | 35 | a table's largest and busiest partitions (F193) |
| | | 36 | an aggregate by several fields (F194) |
| | | 37 | a partition's totals (F195) |
| | | 38 | whether a field has a value (F196) |
| | | 39 | a write held to a `NaN` (F185) |

### Wire protocol

Every frame opens with an eight byte header: version, message type, two flag bytes, and a 32-bit length of every
byte after it. A connection opens with a handshake that carries the schema fingerprint (F10,
`docs/src/architecture/wire-protocol.md`).

- **Client to server:** `[8-byte header][26-byte trace context, if flagged][rkyv-serialized Queries]`.
- **Server to client:** `[8-byte header][16-byte query id][48-byte session token, if flagged][16-byte leader hint, if flagged][rkyv-serialized ResponseKinds]`.
- **Streams** (F73, `CLIENT_CAP_STREAMS`). A body longer than a frame is an opener with `Flags::STREAMED`, then
  `Data` frames `[8-byte header][16-byte id][8-byte offset][bytes]`, the last with `Flags::LAST`. A long stream never goes on
  the shared pool.
- **Fixed little-endian heads, never archives:**
  - `Cancel` (12);
  - `ObjectOp` and `ObjectAnswer` (28 and 29, `CLIENT_CAP_OBJECTS`, bit 4);
  - the object lane's `ChunkRequest` and `ChunkResponse` (30 and 31);
  - `ScanPage` and `ScanAnswer` (32 and 33). `CLIENT_CAP_SCANS` is bit 5, aggregates bit 6, and ordered scans bit 7.

## Configuration (shoal.yml)

```yaml
resources:
  cores: 12                    # Number of cores for shards
  exclude_cores: [12, 13, 14, 15]  # Physical cores to exclude, both SMT threads of each
  memory: "4Gi"                # Memory limit; exceeding it evicts 40% of current usage
  object_cpus: [1]             # F85: one object executor a cpu, needed by any device
  object_memory: 256MiB        # F85: carved out of memory before the rows'
  object_cache: 2GiB           # F102: units reads verified; F107: an eighth of memory unless set, 0 for none
  scan_memory: 64MiB           # F118: 8 MiB a shard unless set; never under the largest row admitted and 64 KiB (F135)
storage:
  default:
    filesystem:
      latency_sensitive:
        path: "/opt/shoal"
      throughput_sensitive:
        path: "/opt/shoal"
  devices:                     # F85: a pool's disks, each a mounted directory, never created
    - {path: /mnt/nvme1/shoal, class: ssd}
    - {path: /mnt/hdd0/shoal, class: hdd, journal: /mnt/nvme1/shoal-journal}   # F91: a disk's journal on an SSD
  pools:                       # F80: committed at bootstrap
    fast: {class: ssd, redundancy: {replicas: 3}, inline: 16KiB}
    bulk: {class: hdd, media: rotational, redundancy: {replicas: 3}}   # F91: 4 MiB chunks, two losses survived
  buckets:
    Posters: {pool: fast}      # every declared bucket bound, or the start is refused
tracing:
  level: Info                  # Trace/Debug/Info/Warn/Error/Off
scans:                         # F116
  enabled: true
  pages_in_flight: 2
levels:                        # F175: what Bulk takes of a device and a link; the old scans.* pace keys refused by name
  bulk:
    hold: 5ms                  # a solid state device shut to Bulk this long after Standard I/O, unpaced while open
    device_time: 75ms          # F128's share: Bulk's floor while shut, a rotational device's always; objects' too (F179)
    depth: 16                  # Bulk reads in flight on a device (O146); never under 4 (O155)
    link_share: 25%            # F147: of each link's speed, Bulk's answers alone (F177); null for none
    disk: {ceiling: 100MiB, trickle: 2MiB}   # F119: a rotational device's pace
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

- **`rkyv`** is zero-copy serialization; every data type derives its traits.
  - **It must be 0.8.18 at least.** Before it, rkyv's check never held an archived B-tree's or hash table's stored
    count to what it holds, and both iterators trust that count (Resolved #368, #470).
  - Never lower the floor: `shoal-proto`'s `traits::tests` fail on 0.8.12.
- **`glommio`** is the thread-per-core runtime with DMA files.
- **`gxhash`** hashes partition keys; **`kanal`** is the channels; **`bb8`** is the connection pool.
- **`openraft`, `base2histogram` and `libmimalloc-sys`** are forks beside the repository (`../openraft`,
  `../base2histogram`, `../libmimalloc-sys`), entered through `[patch.crates-io]` as glommio's fork is (O158).
  - `libmimalloc-sys` is O219's purge budget (`MIMALLOC_PURGE_BUDGET`), ~~which every node leaves unset~~ set to 50 µs in
    every unit `shoaladm` renders since 2026-12-19 (`ALLOCATOR_PURGE_BUDGET_US`). A lab A/B against none names
    `MIMALLOC_PURGE_BUDGET=0` on that side.
  - Each holds the published crate in its first commit, and Shoal's patches after it.
  - Commit a change there on its current branch; never push.
