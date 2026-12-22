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
(`UnsortedGet::to_blocked`, `SortedGet::to_blocked`), which narrows the get's names to the partition's identity
(`KeyEncodings::narrowed`). Since `fb0da259` that narrowing read every name of the get, testing each against the
identities kept: a get of 1,000 archived keys read 1,000 names for each of its 1,000 partitions, a million names a get.
That is 40 µs a partition in debug, 40 ns a name, and 1.2 µs in release, about 1.2 ns a name, both as measured. The
names hold together only in order of their identities (`covers`, `in_order`), so the fix finds each kept identity's
names by a search and reads those alone: a partition parked reads its own name. A get split to shards
(`for_partitions`) is narrowed the same way, a share of k keys reading about k log n identities and its k names rather
than all n.

O217 (Resolved #453's lab A/B on titan) put a fanout of 64 evicted keys at about 0.3 µs a key; 64 parked partitions
reading 64 names each is that order of cost, so it is likely the same narrowing. It is not measured here.

## Predictions

[predictions.md](predictions.md), committed with the fix before any run of it.
