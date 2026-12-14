# Benchmarking in full

Moved verbatim from CLAUDE.md on 2026-11-30 (from 0b94f94d), which now keeps only what every session needs.
Paths are from the repository's root. Add new benchmarking rules here; CLAUDE.md keeps a summary.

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

### Before and after in process

A change to one path of the engine is measured in process on europa before it is applied, its harness an ignored
test in `shoal/tests/` and its record under `shoal-spike-scan/results/<item>/` (O173 to O207). The recipe is
`docs/src/performance/benchmarking.md#before-and-after-in-process`, and O207's `build-a.sh`, `build-b.sh`,
`inproc.sh` and `run-inproc.sh` are its worked example. In short: the rule and the predictions first; each side in a
worktree under `target/lab/<item>-ab/` beside symlinks to the forks; **each side built as one codegen unit**
(`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`) into a target dir of its own, one after the other; the tmdb node held and
`reef.service` never touched; the client under `taskset -c 12-14`, the shards placed by `utils::place_timing`; rounds
A B B A B A A B, each the median of three runs; disjoint ranges or no result.

**One codegen unit a side** (decided with the user 2026-12-14, `ab-one-codegen-unit`, for the lab's A/B too). The
workspace has no release profile (item 66), so its 16 codegen units repartition with a change and move inlining in
code the change never touches: O176, O203, O204 and O205 each moved a way its change does no more work in by 1 to 4%,
disjoint, at 16 units, and three of the four overlapped at one. One unit moves such a miss rather than ending it
(O203's resident filter count went 1.029, disjoint, at one unit), so a disjoint miss of a few percent where the change
does no more work is rebuilt at the workspace's 16 units, both sides, before it is called the change's. One `shoal`
test binary builds in about 4 minutes a side at one unit against 1m 49s at 16. The deployed build keeps the
workspace's profile until item 66 decides one.

### Before and after on the lab

**Benchmarks run on the lab nodes**, hyperion or titan (Zen1, 4 cores and 8 threads, no cargo),
since 2026-09-30. The committed captures and the frozen baseline came from another host, so a
lab number is an A/B, not a capture. Any change that adds work to a node's query path gets one,
before and after, and a figure that costs too much is sampled or moved behind a profiling
feature. The procedure is in `docs/src/performance/benchmarking.md#before-and-after-on-the-lab`,
and F65's page is the worked example:

1. **Commit the change.** Build `shoal-workload` at it and at the commit before it, each in a
   worktree beside the repo (glommio is a sibling path dependency), with
   `RUSTFLAGS="-C target-cpu=znver1"`, **one codegen unit** (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, since
   2026-12-14, as in process above; a lab script that builds at the workspace's profile takes it when next used for
   an A/B) and its own `CARGO_TARGET_DIR`, **one after the other**:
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

