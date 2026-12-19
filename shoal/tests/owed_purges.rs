//! A node past its memory returns what its allocator's purge budget left owed before it evicts anything
//! ([O219](../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
//!
//! With `MIMALLOC_PURGE_BUDGET` set, a thread's purges are paced: what an episode could not pay stays due on
//! the thread's segments, owed. On the lab's third cell a 50 µs budget held 4 to 6% more resident on Zen1
//! and evicted 7 to 19% more partitions under pressure. So a shard that finds its node past its memory first
//! returns whole what its own thread owes, as mimalloc's own purge would have, and counts it
//! (`owed_returns`, `owed_bytes`). These rows run on mimalloc, whose options and the node's memory
//! override are both the process's, so they have a binary of their own and run one at a time.

use deepsize2::DeepSizeOf;
use libmimalloc_sys::{mi_option_purge_budget, mi_option_purge_budget_share, mi_option_purge_delay, mi_option_purge_extend_delay, mi_option_set};
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::server::replication::ReadVerb;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tempfile::TempDir;

mod utils;
use utils::TestError;

/// The allocator every node program runs with, whose purges the budget paces
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// A row of a kibibyte of body, so ten thousand of them hold about eleven mebibytes
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OwedDb")]
pub struct Blob {
    /// The partition key, one row a partition
    #[shoal(partition)]
    pub key: u64,
    /// A kibibyte of bytes, so a row has a size
    pub body: String,
}

/// A schema of one unsorted table
#[db]
pub struct OwedDb {
    /// The rows the node holds and evicts
    pub blobs: PersistentUnsortedTable<Blob, FileSystem>,
}

/// How many rows the node is given: about eleven mebibytes, whose eviction frees pages on the shard
const ROWS: u64 = 10_000;

/// Held by each row for its whole length: mimalloc's options and the node's memory are the process's
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a row's turn, whichever row before it panicked, with no budget and the node's memory its own
fn turn() -> MutexGuard<'static, ()> {
    // one row at a time
    let turn = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    // and nothing a row before it left behind
    faults::override_node_memory(None);
    set_budget(0);
    turn
}

/// Set the process's purge budget, with a purge delay short enough that freed pages come due at once
///
/// # Arguments
///
/// * `budget_us` - The microseconds a thread may spend returning memory at once, 0 for none
fn set_budget(budget_us: i64) {
    // SAFETY: mimalloc's options are plain integers it reads at each use
    unsafe {
        // a freed range comes due after 10 ms, and each free into a waiting segment puts it off by 1 ms
        mi_option_set(mi_option_purge_delay, 10);
        mi_option_set(mi_option_purge_extend_delay, 1);
        // the budget under test, renewed at a quarter of a thread's time
        mi_option_set(mi_option_purge_budget, budget_us as _);
        mi_option_set(mi_option_purge_budget_share, 25);
    }
}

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

/// A single shard's config whose rows fit its budget, whose memory is checked at every quarter second
///
/// # Arguments
///
/// * `temp_dir` - Where the node keeps its data
fn conf(temp_dir: &TempDir) -> Conf {
    // one shard, so every row and every owed purge is on it
    let mut conf = utils::build_single_shard_config(temp_dir);
    // a budget the rows never reach
    conf.resources.memory = 64 << 20;
    // and a loop ticked ten times a second, so an idle shard meets every check
    conf.networking = conf.networking.query_deadline(Duration::from_secs(1));
    conf
}

/// Read every row back, a thousand keys a get, and count the rows found
///
/// # Arguments
///
/// * `client` - The node's client
async fn read_all(client: &Shoal<OwedDbClient>) -> Result<u64, TestError> {
    // the rows found
    let mut found = 0u64;
    let keys: Vec<u64> = (0..ROWS).collect();
    for chunk in keys.chunks(1_000) {
        // a thousand keys a get
        let get = BlobGet::new(chunk.to_vec());
        let mut answers = client.send(client.query().add(get)).await?;
        while let Some(answer) = answers.next().await? {
            if let Some(rows) = answer.access::<Blob>()? {
                found += rows.len() as u64;
            }
        }
    }
    Ok(found)
}

/// A node holding every row resident, read back from its archives after a restart, so each is evictable
///
/// # Arguments
///
/// * `temp_dir` - Where the node keeps its data
async fn node_holding_rows(temp_dir: &TempDir) -> Result<(Shoal<OwedDbClient>, ShoalPool<OwedDb>), TestError> {
    // the rows, written and acknowledged
    let (client, pool) = utils::start_with_conf::<OwedDb>(conf(temp_dir)).await?;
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
    // archived by a restart
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<OwedDb>(conf(temp_dir)).await?;
    // and every row read back, so each is resident
    assert_eq!(read_all(&client).await?, ROWS, "the node did not hold every row");
    Ok((client, pool))
}

/// One of a node's eviction figures, summed over its shards; zero where a build names none
///
/// # Arguments
///
/// * `pool` - The node
/// * `figure` - The figure, by its name in `EvictionFigures`
fn figure(pool: &ShoalPool<OwedDb>, figure: &str) -> u64 {
    // every shard's figures, as each reports them for a test
    pool.read_verb(None, ReadVerb::Evictions)
        .expect("the shards answered")
        .into_iter()
        .map(|answer| answer.expect("a shard's evictions")[figure].as_u64().unwrap_or(0))
        .sum()
}

/// Run a node holding its rows past its memory for two seconds, its rows evicted and read back between, and
/// say what its shard returned of what it owed and how many passes it evicted in
///
/// # Arguments
///
/// * `budget_us` - The purge budget the node runs at, 0 for none
async fn pressed(budget_us: i64) -> Result<(u64, u64, u64), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = node_holding_rows(&temp_dir).await?;
    // the budget under test, set before any check finds the node past its memory
    set_budget(budget_us);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (returns, bytes, passes) = (figure(&pool, "owed_returns"), figure(&pool, "owed_bytes"), figure(&pool, "resident_passes") + figure(&pool, "floor_passes"));
    // past its memory: every check evicts, and the pages those passes free come due on the shard
    faults::override_node_memory(Some(1 << 20));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // read back, which frees and takes pages again, then a second more of checks
    read_all(&client).await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    faults::override_node_memory(None);
    let figures = (
        figure(&pool, "owed_returns") - returns,
        figure(&pool, "owed_bytes") - bytes,
        figure(&pool, "resident_passes") + figure(&pool, "floor_passes") - passes,
    );
    set_budget(0);
    pool.exit()?;
    drop(client);
    Ok(figures)
}

/// With no purge budget nothing is ever owed, so a node past its memory returns nothing before it evicts
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_no_budget_returns_nothing_owed() -> Result<(), TestError> {
    let _turn = turn();
    let (returns, bytes, passes) = pressed(0).await?;
    // it evicted, as any node past its memory does
    assert!(passes >= 1, "the node never evicted past its memory");
    // and owed nothing to return first
    assert_eq!((returns, bytes), (0, 0), "a node with no budget returned what it owed");
    Ok(())
}

/// With a purge budget of a microsecond nearly everything a shard frees stays owed, and a node past its
/// memory returns it whole before it evicts, counted under `owed_returns` and `owed_bytes`
#[tokio::test(flavor = "multi_thread")]
async fn a_node_past_its_memory_returns_what_it_owes_first() -> Result<(), TestError> {
    let _turn = turn();
    let (returns, bytes, passes) = pressed(1).await?;
    // checks found the node past its memory and its shard owing, and returned what it owed
    assert!(returns >= 1, "no check returned what the shard owed ({passes} passes evicted)");
    assert!(bytes >= 64 << 10, "{returns} returns gave back only {bytes} bytes");
    Ok(())
}
