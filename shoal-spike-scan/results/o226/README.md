# O226: a get of archived partitions, 2.2 times slower in debug since Resolved #338

[O226](../../../docs/src/appendix/optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)
was found by item 473's attribution (2026-12-12): `resident_floor`'s first `read_all` after a restart, ten gets of
1,000 one-row partitions of 1 KiB on one shard, took 35 to 40 ms a get in a debug build at Resolved #338's commit
(`9a5fd046`) and 76 to 81 ms at `8cb6ec87`, and 7.2 to 8.1 ms against 8.9 to 9.1 in release. This record bisects it
(2026-12-22) and measures the fix. Raw output is in `../shoal-benchmarks/shoal-spike-scan/results/o226/`.

## The harness

`archived_gets_timed` is `resident_floor`'s setup at #338 with nothing it lacks: its own schema, one shard of a
64 MiB budget, a query deadline of 1 s. It writes 10,000 rows 500 a bundle, exits and starts the node again, and times
`read_all` a get at a time, phase **first** (O226's own figure; the start's merge leaves the rows archived). Then
three times it exits and starts again, a start with nothing to merge, so no row is resident, and times `read_all`,
phase **cold**. A figure is the median of gets 2 to 10 of a phase in one run (the first get of a read pays the node's
warm-up). The shard is placed by `exclude_cores` from `O226_EXCLUDE_CORES` (every europa core but 8 unless set: tmdb
holds 0 to 7, reef 15), since `place_timing` is missing at #338, and the client runs under `taskset -c 9-11`. Data
lies under the binary's target dir on the Optane, or `O226_DIR` on a lab host.

The source is copied into a worktree's `shoal/tests/` at every commit, untracked; it is kept here, since a `.rs` file
is no record of this directory's:

```rust
//! O226's timing: a get of 1,000 archived partitions on one shard, timed a get at a time
//!
//! Scratch, never committed in a worktree: copied into `shoal/tests/` at every commit between
//! Resolved #338's (`9a5fd046`) and today, so it names nothing those commits lack. It is
//! `resident_floor`'s setup at #338 with its first `read_all` timed a get at a time (phase
//! `first`), and then the same read after a restart that has nothing to merge, so no row is
//! resident (phase `cold`). The shard is placed by `exclude_cores` from `O226_EXCLUDE_CORES`,
//! every europa core but 8 unless set, since `place_timing` is missing at #338.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::time::{Duration, Instant};
use tempfile::TempDir;

mod utils;
use utils::TestError;

/// A row of a kibibyte of body, as `resident_floor`'s
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TimingDb")]
pub struct Blob {
    /// The partition key, one row a partition
    #[shoal(partition)]
    pub key: u64,
    /// A kibibyte of bytes, so a row has a size
    pub body: String,
}

/// A schema of one unsorted table
#[db]
pub struct TimingDb {
    /// The rows timed
    pub blobs: PersistentUnsortedTable<Blob, FileSystem>,
}

/// How many rows the node holds, read back a thousand a get
const ROWS: u64 = 10_000;

/// The shard's own budget, which the rows never reach
const SHARD_MEMORY: usize = 64 << 20;

/// How many reads after a restart with nothing to merge
const COLD_ROUNDS: usize = 3;

/// A row and its kibibyte of body
///
/// # Arguments
///
/// * `key` - Its partition key
fn blob(key: u64) -> Blob {
    // a body made from its key, so every row is its own
    let stem = format!("{key}-");
    Blob {
        key,
        body: stem.repeat(1_000 / stem.len() + 1)[..1_000].to_string(),
    }
}

/// Where the node keeps its data: under `O226_DIR` when set, else under the target dir
fn data_dir() -> TempDir {
    match std::env::var("O226_DIR") {
        // a host's fast filesystem, where the binary's own target dir does not exist
        Ok(dir) => {
            std::fs::create_dir_all(&dir).expect("O226_DIR made");
            TempDir::new_in(dir).expect("a temp dir in O226_DIR")
        }
        // the target dir, on europa's Optane
        Err(_) => utils::test_dir(),
    }
}

/// The physical cores the shard keeps off: `O226_EXCLUDE_CORES`, or every europa core but 8
fn excluded_cores() -> Vec<usize> {
    match std::env::var("O226_EXCLUDE_CORES") {
        // the run's own list
        Ok(list) => list
            .split(',')
            .filter(|core| !core.trim().is_empty())
            .map(|core| core.trim().parse().expect("a core number"))
            .collect(),
        // core 8 alone left, off tmdb's 0 to 7 and reef's 15
        Err(_) => (0..16).filter(|core| *core != 8).collect(),
    }
}

/// A single shard's config, placed, whose rows fit its budget
///
/// # Arguments
///
/// * `temp_dir` - Where the node keeps its data
fn conf(temp_dir: &TempDir) -> Conf {
    // one shard, so every row is on it
    let mut conf = utils::build_single_shard_config(temp_dir);
    // a budget the rows never reach
    conf.resources.memory = SHARD_MEMORY;
    // on the one core the run leaves it
    conf.resources.exclude_cores = excluded_cores();
    // and a loop ticked ten times a second, as resident_floor's
    conf.networking = conf.networking.query_deadline(Duration::from_secs(1));
    conf
}

/// Read every row back, a thousand keys a get, timing each get and printing it
///
/// # Arguments
///
/// * `client` - The node's client
/// * `phase` - The phase the read is in, for its lines
/// * `round` - The round of that phase
async fn timed_read_all(client: &Shoal<TimingDbClient>, phase: &str, round: usize) -> Result<(), TestError> {
    // the rows found
    let mut found = 0u64;
    let keys: Vec<u64> = (0..ROWS).collect();
    for (at, chunk) in keys.chunks(1_000).enumerate() {
        // a thousand keys a get, timed from its send to its last answer
        let start = Instant::now();
        let get = BlobGet::new(chunk.to_vec());
        let mut answers = client.send(client.query().add(get)).await?;
        while let Some(answer) = answers.next().await? {
            if let Some(rows) = answer.access::<Blob>()? {
                found += rows.len() as u64;
            }
        }
        // one line a get
        println!("o226 {phase} {round} get {} {}", at + 1, start.elapsed().as_micros());
    }
    assert_eq!(found, ROWS, "a read found {found} of {ROWS} rows");
    Ok(())
}

/// Gets of archived partitions timed after a restart that merged the rows, then after restarts
/// that merged nothing
#[tokio::test(flavor = "multi_thread")]
async fn archived_gets_timed() -> Result<(), TestError> {
    let temp_dir = data_dir();
    // the rows, written and acknowledged
    let (client, pool) = utils::start_with_conf::<TimingDb>(conf(&temp_dir)).await?;
    let keys: Vec<u64> = (0..ROWS).collect();
    for chunk in keys.chunks(500) {
        // five hundred inserts a bundle
        let mut bundle = client.query();
        for key in chunk {
            bundle = bundle.add(blob(*key));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    // archived by a restart, and read back: resident_floor's first read_all, O226's figure
    pool.exit()?;
    drop(client);
    let (mut client, mut pool) = utils::start_with_conf::<TimingDb>(conf(&temp_dir)).await?;
    timed_read_all(&client, "first", 0).await?;
    // then after restarts with nothing to merge, which leave no row resident
    for round in 1..=COLD_ROUNDS {
        pool.exit()?;
        drop(client);
        let (next_client, next_pool) = utils::start_with_conf::<TimingDb>(conf(&temp_dir)).await?;
        client = next_client;
        pool = next_pool;
        timed_read_all(&client, "cold", round).await?;
    }
    pool.exit()?;
    Ok(())
}
```

## Builds and runs

- One sibling worktree, `../shoal-o226`, detached at each commit, its target dir its own (`/optane/o226-target`).
  `build.sh <commit> <debug|release>` builds the harness there (release with one codegen unit) and keeps the binary as
  `<commit>-<profile>`. Every build has the workspace's `-Ctarget-cpu=native` and today's `../glommio`; the commits
  before O158 took openraft and the others from crates.io, as they did then.
- `run.sh <bin> ...` runs the binaries given in turn, a round at a time, the order reversed on even rounds, each alone.
- `step.sh` is one `git bisect run` step: build at the worktree's commit, run once, good under 55 ms (debug).
- `report.py <run dir> ...` prints each run's medians and each binary's median and range over its runs.

europa (Ryzen, 16 cores), governor `schedutil`, its tmdb node and reef's unit running on their own cores, as in O226's
first figures.

## The endpoints (2026-12-22)

Three rounds a side, alternating. Debug:

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 7828ae37-debug | cold | 3 | 77.06 | 76.71 to 77.31 |
| 7828ae37-debug | first | 3 | 77.97 | 77.78 to 78.73 |
| 8cb6ec87-debug | cold | 3 | 77.09 | 76.87 to 77.36 |
| 8cb6ec87-debug | first | 3 | 78.09 | 77.78 to 78.65 |
| 9a5fd046-debug | cold | 3 | 36.61 | 35.69 to 36.70 |
| 9a5fd046-debug | first | 3 | 37.06 | 35.85 to 37.08 |
Release:

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 44a486ae-release | cold | 3 | 7.78 | 7.78 to 7.88 |
| 44a486ae-release | first | 3 | 8.11 | 7.99 to 8.57 |
| 7828ae37-release | cold | 3 | 8.49 | 8.47 to 9.25 |
| 7828ae37-release | first | 3 | 9.30 | 9.29 to 10.28 |
| 8cb6ec87-release | cold | 3 | 8.92 | 8.88 to 8.96 |
| 8cb6ec87-release | first | 3 | 8.93 | 8.84 to 8.95 |
| 9a5fd046-release | cold | 3 | 7.68 | 6.78 to 7.80 |
| 9a5fd046-release | first | 3 | 8.25 | 6.81 to 8.26 |
| fb0da259-release | cold | 3 | 9.02 | 8.95 to 9.09 |
| fb0da259-release | first | 3 | 9.77 | 9.14 to 9.78 |

With today's glommio the gap is as O226 measured it, and HEAD (`7828ae37`) holds it in debug; in release HEAD's cold
read is about half a millisecond below `8cb6ec87`'s, and still above #338's.

## The bisect

`git bisect run` over `9a5fd046..8cb6ec87` (405 commits) in debug, one run a step, good under 55 ms:

| Commit | Phase first, debug | Judged |
| --- | ---: | --- |
| `c94fb56c` fix(bench): a run whose scan event lists a bucket takes no default object mix | 38.45 ms | good |
| `0ac55847` fix(devices): a test can say the kernel names no write cache, so the cache test never reads the host's disk (Resolved #457) | 39.00 ms | good |
| `1304e46f` docs(control): item 432 looped on btrfs without meeting it, its cause left for its next failure | 38.17 ms | good |
| `92bf6b5e` perf(scan): O198: a page past a shard's scan places waits on the shard for one | 78.08 ms | bad |
| `3ee1d5e2` docs(keys): Resolved #453 on the lab, a get pays about 1.5 µs for its names (O217) | 78.17 ms | bad |
| `5f71ec1f` test(scans): O192's harness, every poll of every compaction job timed by its phases | 38.20 ms | good |
| `2c3670b6` fix(bench): a slim drops every member's scan figures when asked (Resolved #428) | 38.90 ms | good |
| `fb0da259` fix(keys): every table's queries name their keys beside their identities (Resolved #453) | 78.23 ms | bad |
| `44a486ae` test(keys): every table's queries and intents frozen before item 453 names their keys | 38.84 ms | good |

**The first bad commit is `fb0da259`**, Resolved #453, every table's queries naming their keys beside their
identities: 38.8 ms at its parent, 78.2 ms at it, the whole of debug's gap in one step. In release (the table above)
its parent `44a486ae` reads cold at 7.78 ms [7.78, 7.88] and it at 9.02 [8.95, 9.09], disjoint: release's step too.

## The cause

A table parks each partition a get must read from disk under a get of that partition alone
([`UnsortedGet::to_blocked`](code:shoal-proto/src/shared/queries/unsorted.rs::UnsortedGet::to_blocked), [`SortedGet::to_blocked`](code:shoal-proto/src/shared/queries/sorted.rs::SortedGet::to_blocked)), which narrows the get's names to the partition's identity
([`KeyEncodings::narrowed`](code:shoal-proto/src/shared/key_names.rs::KeyEncodings::narrowed)). Since `fb0da259` that narrowing read every name of the get, testing each against the
identities kept: a get of 1,000 archived keys read 1,000 names for each of its 1,000 partitions, a million names a get.
That is 40 µs a partition in debug, 40 ns a name, and 1.2 µs in release, about 1.2 ns a name, both as measured. The
names hold together only in order of their identities (`covers`, `in_order`), so the fix finds each kept identity's
names by a search and reads those alone: a partition parked reads its own name. A get split to shards
(`for_partitions`) is narrowed the same way, a share of k keys reading about k log n identities and its k names rather
than all n.

O217 (Resolved #453's lab A/B on titan) put a fanout of 64 evicted keys at about 0.3 µs a key; 64 parked partitions
reading 64 names each is that order of cost, so it is likely the same narrowing. It is not measured here.

## The fix, before and after

Two commits. `57b73769` makes a narrowing find each kept identity's names by a search of the ordered identities, so
a parked partition reads its own name alone. `c12896de` searches forward from the identity before, so a get split to
one shard, narrowed to all 1,000 of its keys, walks the names once where it searched for each; the profile below put
`narrowed` at a third of what a get still had over #338 after the first commit.

### europa (2026-12-22)

Release and debug, HEAD (`7828ae37`) against the first commit and #338, four rounds alternating:

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 57b73769-release | cold | 4 | 8.09 | 7.26 to 8.16 |
| 57b73769-release | first | 4 | 8.22 | 8.14 to 8.34 |
| 7828ae37-release | cold | 4 | 8.85 | 8.42 to 9.37 |
| 7828ae37-release | first | 4 | 9.35 | 9.32 to 10.20 |
| 9a5fd046-release | cold | 4 | 7.68 | 6.87 to 7.83 |
| 9a5fd046-release | first | 4 | 7.67 | 7.60 to 7.76 |

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 57b73769-debug | cold | 4 | 40.50 | 39.72 to 41.09 |
| 57b73769-debug | first | 4 | 41.28 | 40.88 to 41.54 |
| 7828ae37-debug | cold | 4 | 76.84 | 76.79 to 77.50 |
| 7828ae37-debug | first | 4 | 77.90 | 77.80 to 77.93 |
| 9a5fd046-debug | cold | 4 | 36.39 | 36.13 to 36.65 |
| 9a5fd046-debug | first | 4 | 36.37 | 35.93 to 36.96 |

Then against the second commit, four rounds (debug three):

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 57b73769-release | cold | 4 | 8.03 | 7.20 to 8.18 |
| 57b73769-release | first | 4 | 8.33 | 8.27 to 9.04 |
| 7828ae37-release | cold | 4 | 9.42 | 9.33 to 9.53 |
| 7828ae37-release | first | 4 | 9.38 | 9.38 to 10.03 |
| 9a5fd046-release | cold | 4 | 7.78 | 7.78 to 7.80 |
| 9a5fd046-release | first | 4 | 7.85 | 7.71 to 8.20 |
| c12896de-release | cold | 4 | 8.10 | 8.06 to 8.13 |
| c12896de-release | first | 4 | 8.21 | 8.12 to 8.26 |

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 57b73769-debug | cold | 3 | 40.17 | 40.04 to 40.25 |
| 57b73769-debug | first | 3 | 41.08 | 41.03 to 41.28 |
| 9a5fd046-debug | cold | 3 | 36.58 | 36.57 to 36.62 |
| 9a5fd046-debug | first | 3 | 37.13 | 37.07 to 37.15 |
| c12896de-debug | cold | 3 | 40.42 | 40.21 to 40.81 |
| c12896de-debug | first | 3 | 40.72 | 40.43 to 41.36 |

**HEAD to the fix:** release 9.38 to 8.21 ms (phase first) and 9.42 to 8.10 (cold), disjoint, about 1.2 µs a partition;
debug 77.9 to 40.7, 37 µs a partition. The second commit moved neither figure past the noise: it takes a third of what
`narrowed` still held in the profile, a small part of a get.

### What is left: item 453's names

The fix's release get is still about 0.3 ms above #338's: 8.21 against 7.85 in phase first, the ranges overlapping by 0.08 ms, and 8.10 against 7.78 after a second restart, disjoint. Item 453 alone,
with the fix applied to it (`fb0da259` with `c12896de`'s `key_names.rs`, which no commit between changed), against its
parent, four rounds:

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| 44a486ae-release | cold | 4 | 7.80 | 7.40 to 7.91 |
| 44a486ae-release | first | 4 | 8.04 | 7.96 to 8.08 |
| 9a5fd046-release | cold | 4 | 7.51 | 6.79 to 7.77 |
| 9a5fd046-release | first | 4 | 7.73 | 6.78 to 7.94 |
| c12896de-release | cold | 4 | 8.10 | 7.25 to 8.12 |
| c12896de-release | first | 4 | 8.20 | 8.10 to 8.26 |
| fb0da259-release | cold | 4 | 9.06 | 8.52 to 9.18 |
| fb0da259-release | first | 4 | 9.04 | 8.97 to 9.07 |
| fb0da259fix-release | cold | 4 | 8.25 | 8.23 to 8.30 |
| fb0da259fix-release | first | 4 | 8.36 | 8.30 to 8.42 |

`fb0da259` with the fix is 0.3 to 0.45 ms above its parent, disjoint, and HEAD with the fix a little below it: the
whole of what is left is item 453's per-key cost, nothing a later commit added. A profile of the four read phases
(`perf record -e cycles:u -c 50000`, two runs a side, the shard's thread) puts the fix about 600 samples over
`44a486ae`: [`KeyEncodings::narrowed`](code:shoal-proto/src/shared/key_names.rs::KeyEncodings::narrowed) about 210 (a parked get's three small buffers and its search, and a share's
sort and walk), the name check where a partition is read (`is_named`, [`with_scratch`](code:shoal-proto/src/shared/order.rs::with_scratch)) about 60, and more copying and
freeing; on the client the names' encoding and sort (`in_order`) about 70. **Kept on purpose**, decided with the user
(2026-12-22): it is what naming every key costs, and taking more back would change how a parked get carries its names.

### titan (2026-12-23)

Zen1, `performance`, the binaries built for znver1 with one codegen unit, the shard on cpu 4 and the client on 6 and 7,
data on `/xfs`, shoal-tmdb and the timers held (`host.sh`), four rounds, the order reversed on even rounds:

| binary | phase | runs | median of medians (ms) | range (ms) |
| --- | --- | --- | --- | --- |
| fix | cold | 4 | 23.69 | 23.67 to 23.82 |
| fix | first | 4 | 24.74 | 24.03 to 25.13 |
| head | cold | 4 | 25.80 | 25.77 to 25.83 |
| head | first | 4 | 26.85 | 25.67 to 27.22 |
| r338 | cold | 4 | 21.63 | 21.54 to 21.77 |
| r338 | first | 4 | 22.67 | 21.84 to 22.85 |

**HEAD to the fix:** 26.85 to 24.74 ms (first) and 25.80 to 23.69 (cold), disjoint, 2.1 µs a partition, half of titan's
gap to #338 (21.63 cold). The rest, 2.1 ms, 9.5%, is larger than europa's 0.3 ms.

### Against the predictions

| Side | Predicted | Measured | |
| --- | --- | --- | --- |
| HEAD, europa, debug | 76 to 79 ms | 77.9 and 76.8 (first, cold) | held |
| the fix, europa, debug | 36 to 40 ms | 40.7 and 40.4 | missed, just above: what is left of item 453's names is about 4 µs a partition in debug, more than *a few at most* meant |
| HEAD, europa, release | 8.9 to 9.2 ms | 9.38 and 9.42 | missed, a little above |
| the fix, europa, release | within #338's 7.2 to 8.1, below HEAD's, disjoint | 8.21 and 8.10, below HEAD's and disjoint | below HEAD's held; within #338's held for the cold phase alone, where the fix is still disjoint above #338's own runs in this session (its range in phase first overlaps theirs) |
| #338, europa | debug 35 to 38, release 7.2 to 8.1 | debug 37.1 and 36.6, release 7.85 and 7.78 | held |
| the fix against #338, titan, release | within a tenth of #338's, below HEAD's | 9.1% and 9.5% above #338's, below HEAD's, disjoint | held, at the edge: HEAD's gap was wider there (4.2 ms) and the fix took half of it |

## Predictions

[predictions.md](predictions.md), committed with the fix before any run of it.
