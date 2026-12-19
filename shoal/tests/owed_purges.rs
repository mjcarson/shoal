//! A node past its memory pays what its allocator's purge budget left owed, a piece a poll, before it evicts
//! anything ([O219](../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
//!
//! With `MIMALLOC_PURGE_BUDGET` set, a thread's purges are paced: what an episode could not pay stays due on
//! the thread's segments, owed. On the lab's third cell a 50 µs budget held 4 to 6% more resident on Zen1
//! and evicted 7 to 19% more partitions under pressure, and on its fourth a whole payment before evicting
//! closed most of that but held a poll for milliseconds. So a shard that finds its node past its memory and
//! its own thread owing pays the first piece at once and the rest on a task, a piece a poll, puts that
//! check's eviction off to the next, and counts it (`owed_returns`, `owed_pieces`, `owed_bytes`,
//! `owed_deferrals`). These rows run on mimalloc, whose options and the node's memory override are both the
//! process's, so they have a binary of their own and run one at a time.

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
    set_budget(0, SHARE);
    turn
}

/// The share of a thread's time its purge budget renews at in the budgeted row: a hundredth, so a 1 µs budget
/// pays one piece every few milliseconds and what a shard frees stays owed long enough for a check to meet it.
/// At a quarter the thread's own frees paid it within microseconds of its falling due, and a check met it by
/// luck: run after the row with no budget, the row met none in three runs of three, and passed alone
const OWING_SHARE: i64 = 1;

/// The share of a thread's time a purge budget renews at unless a row sets another: mimalloc's default
const SHARE: i64 = 25;

/// Set the process's purge budget, with a purge delay short enough that freed pages come due at once
///
/// # Arguments
///
/// * `budget_us` - The microseconds a thread may spend returning memory at once, 0 for none
/// * `share` - The percent of a thread's time the budget renews at
fn set_budget(budget_us: i64, share: i64) {
    // SAFETY: mimalloc's options are plain integers it reads at each use
    unsafe {
        // a freed range comes due after 10 ms, and each free into a waiting segment puts it off by 1 ms
        mi_option_set(mi_option_purge_delay, 10);
        mi_option_set(mi_option_purge_extend_delay, 1);
        // the budget under test, renewed at its share of a thread's time
        mi_option_set(mi_option_purge_budget, budget_us as _);
        mi_option_set(mi_option_purge_budget_share, share as _);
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

/// What a node past its memory did across a pressed run: what its shard paid of what it owed, and its passes
#[derive(Debug, Default, Clone, Copy)]
struct Pressed {
    /// Checks that began paying what the shard owed
    returns: u64,
    /// The pieces those payments returned
    pieces: u64,
    /// The bytes those pieces returned
    bytes: u64,
    /// Checks that put their eviction off to the next for a payment
    deferrals: u64,
    /// The passes of evictions the node's memory began
    passes: u64,
}

impl Pressed {
    /// A node's figures now, summed over its shards
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    fn read(pool: &ShoalPool<OwedDb>) -> Self {
        Pressed {
            returns: figure(pool, "owed_returns"),
            pieces: figure(pool, "owed_pieces"),
            bytes: figure(pool, "owed_bytes"),
            deferrals: figure(pool, "owed_deferrals"),
            passes: figure(pool, "resident_passes") + figure(pool, "floor_passes"),
        }
    }

    /// What these figures moved by since `before`
    ///
    /// # Arguments
    ///
    /// * `before` - The figures at the run's start
    fn since(self, before: Pressed) -> Self {
        Pressed {
            returns: self.returns - before.returns,
            pieces: self.pieces - before.pieces,
            bytes: self.bytes - before.bytes,
            deferrals: self.deferrals - before.deferrals,
            passes: self.passes - before.passes,
        }
    }
}

/// Run a node holding its rows past its memory for two seconds, its rows evicted and read back between, and
/// say what its shard paid of what it owed and how many passes it evicted in
///
/// # Arguments
///
/// * `budget_us` - The purge budget the node runs at, 0 for none
/// * `share` - The percent of a thread's time the budget renews at
async fn pressed(budget_us: i64, share: i64) -> Result<Pressed, TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = node_holding_rows(&temp_dir).await?;
    // the budget under test, set before any check finds the node past its memory
    set_budget(budget_us, share);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = Pressed::read(&pool);
    // past its memory: every check judges it over, and the pages its passes free come due on the shard
    faults::override_node_memory(Some(1 << 20));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // read back, which frees and takes pages again, then a second more of checks
    read_all(&client).await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    faults::override_node_memory(None);
    // and a moment for a payment still running to end, so its pieces are counted
    tokio::time::sleep(Duration::from_millis(500)).await;
    let figures = Pressed::read(&pool).since(before);
    println!("budget {budget_us} µs at {share}%: {figures:?}");
    set_budget(0, SHARE);
    pool.exit()?;
    drop(client);
    Ok(figures)
}

/// With no purge budget nothing is ever owed, so a node past its memory returns nothing before it evicts
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_no_budget_returns_nothing_owed() -> Result<(), TestError> {
    let _turn = turn();
    let pressed = pressed(0, SHARE).await?;
    // it evicted, as any node past its memory does
    assert!(pressed.passes >= 1, "the node never evicted past its memory");
    // and owed nothing to pay first, so it put no eviction off
    assert_eq!(
        (pressed.returns, pressed.pieces, pressed.bytes, pressed.deferrals),
        (0, 0, 0, 0),
        "a node with no budget paid what it owed: {pressed:?}"
    );
    Ok(())
}

/// With a purge budget of a microsecond renewed at a hundredth of a thread's time nearly everything a shard
/// frees stays owed, and a node past its memory pays it a piece a poll before it evicts, putting that check's eviction off to the next but never
/// every eviction, counted under `owed_returns`, `owed_pieces`, `owed_bytes` and `owed_deferrals`
#[tokio::test(flavor = "multi_thread")]
async fn a_node_past_its_memory_pays_what_it_owes_in_pieces_first() -> Result<(), TestError> {
    let _turn = turn();
    let pressed = pressed(1, OWING_SHARE).await?;
    // checks found the node past its memory and its shard owing, and began paying what it owed
    assert!(pressed.returns >= 1, "no check paid what the shard owed: {pressed:?}");
    assert!(pressed.bytes >= 64 << 10, "the payments gave back only {} bytes: {pressed:?}", pressed.bytes);
    // in pieces, every payment at least its first
    assert!(pressed.pieces >= pressed.returns, "no payment paid a piece: {pressed:?}");
    // each check that began one put its eviction off to the next
    assert!(pressed.deferrals >= 1, "no check put its eviction off for a payment: {pressed:?}");
    // and the node still evicted past its memory, since no check puts one off twice running
    assert!(pressed.passes >= 1, "the payments put off every eviction: {pressed:?}");
    Ok(())
}
