//! Integration tests for where a node's shards' io_uring workers and blocking threads run
//!
//! A ring's io-wq worker runs what the kernel cannot complete inline, every intent log and WAL sync
//! among it, and took its shard's own cpu, preempting the shard's loop for as long as it ran
//! ([O147](../../docs/src/appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)).
//! Every shard's blocking thread ran on the first shard's cpu
//! ([O170](../../docs/src/appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu)).
//! `resources.io_worker_cpus` names where both go
//! ([F139](../../docs/src/features/io-workers-off-the-shards.md)).
//!
//! Each test reads every thread of this process from `/proc`, so **its tests run one at a time**,
//! under [`ONE_AT_A_TIME`]: a node another test started beside it would have its own shards read
//! as this one's.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::IoWorkerCpus;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};

mod utils;

use utils::TestError;

/// Held by every test of this binary, so no two nodes' threads are read together
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A row of the table this test writes, whose every insert the shard syncs to its intent log
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SyncDb")]
pub struct Synced {
    /// The partition key
    #[shoal(partition)]
    pub key: String,
    /// The payload
    #[shoal(update)]
    pub data: String,
}

/// The schema these tests run against: one persistent table, so writes reach a sync
#[db]
pub struct SyncDb {
    /// The only table in this schema
    pub synced: PersistentUnsortedTable<Synced, FileSystem>,
}

/// One thread of this process as `/proc` shows it
#[derive(Debug, Clone)]
struct Task {
    /// The thread's id
    tid: i32,
    /// Its name, which a glommio executor's blocking thread shares with its executor
    comm: String,
    /// The cpus it may run on
    cpus: BTreeSet<usize>,
}

/// The cpus a kernel `Cpus_allowed_list` names, such as `0-1,5`
///
/// # Arguments
///
/// * `list` - The list as `/proc` prints it
fn parse_cpu_list(list: &str) -> BTreeSet<usize> {
    // each comma-separated piece is a cpu or an inclusive range of them
    let mut cpus = BTreeSet::new();
    for piece in list.trim().split(',').filter(|piece| !piece.is_empty()) {
        match piece.split_once('-') {
            Some((first, last)) => {
                cpus.extend(first.parse::<usize>().unwrap()..=last.parse::<usize>().unwrap())
            }
            None => {
                cpus.insert(piece.parse::<usize>().unwrap());
            }
        }
    }
    cpus
}

/// Every thread of this process, read from `/proc/self/task`
fn tasks() -> Vec<Task> {
    let mut tasks = Vec::new();
    for entry in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        // a thread that exited between the listing and the read is skipped
        let Ok(tid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let (Ok(comm), Ok(status)) = (
            std::fs::read_to_string(entry.path().join("comm")),
            std::fs::read_to_string(entry.path().join("status")),
        ) else {
            continue;
        };
        let list = status
            .lines()
            .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            .expect("a thread's status names its cpus");
        tasks.push(Task {
            tid,
            comm: comm.trim().to_string(),
            cpus: parse_cpu_list(list),
        });
    }
    tasks
}

/// A shard executor of the node, its io-wq workers and its blocking thread
#[derive(Debug)]
struct ShardThreads {
    /// The cpu the shard runs on
    cpu: usize,
    /// The cpus each of its io-wq workers may run on
    workers: Vec<BTreeSet<usize>>,
    /// The cpus each of its blocking threads may run on
    blocking: Vec<BTreeSet<usize>>,
}

/// Every shard executor of the node, found as the threads pinned to a shard's cpu whose rings
/// started io-wq workers, which no blocking thread has, since it submits nothing to a ring
///
/// # Arguments
///
/// * `shards` - The cpus the node's shards run on
fn shard_threads(shards: &BTreeSet<usize>) -> Vec<ShardThreads> {
    let tasks = tasks();
    // each thread's workers, by the tid the kernel names them after
    let mut workers: BTreeMap<i32, Vec<BTreeSet<usize>>> = BTreeMap::new();
    for task in &tasks {
        if let Some(owner) = task
            .comm
            .strip_prefix("iou-wrk-")
            .and_then(|tid| tid.parse::<i32>().ok())
        {
            workers.entry(owner).or_default().push(task.cpus.clone());
        }
    }
    // a shard is a thread on one shard cpu with workers of its own; its blocking threads share
    // its name and start no worker
    let mut found = Vec::new();
    for task in &tasks {
        let Some(own) = workers.get(&task.tid) else {
            continue;
        };
        if task.cpus.len() != 1 || !task.cpus.iter().all(|cpu| shards.contains(cpu)) {
            continue;
        }
        let blocking = tasks
            .iter()
            .filter(|other| {
                other.comm == task.comm
                    && other.tid != task.tid
                    && !workers.contains_key(&other.tid)
            })
            .map(|other| other.cpus.clone())
            .collect();
        found.push(ShardThreads {
            cpu: *task.cpus.iter().next().unwrap(),
            workers: own.clone(),
            blocking,
        });
    }
    found
}

/// Start a node whose shards run on two cpus, write rows through every shard, and read its threads
///
/// # Arguments
///
/// * `setting` - Where the node's shards' io_uring workers run
async fn threads_after_writes(
    setting: IoWorkerCpus,
) -> Result<(BTreeSet<usize>, Vec<ShardThreads>), TestError> {
    // two shards, a persistent table and the setting under test
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources = conf.resources.io_worker_cpus(setting);
    let shards: BTreeSet<usize> = conf
        .resources
        .cpus()
        .expect("the shards' cpus")
        .iter()
        .map(|location| location.cpu)
        .collect();
    let (client, pool) = utils::start_with_conf::<SyncDb>(conf).await?;
    // rows enough that every shard owns some, each acknowledged once its intent log synced it
    for index in 0..64 {
        client
            .send_one(Synced {
                key: format!("key-{index}"),
                data: "synced".to_string(),
            })
            .await?;
    }
    // every shard's threads while they run, their workers alive past their syncs
    let found = shard_threads(&shards);
    drop(client);
    pool.exit()?;
    Ok((shards, found))
}

/// The highest online cpus, which no test node's two shards take
///
/// # Arguments
///
/// * `count` - How many
fn highest_cpus(count: usize) -> Option<Vec<usize>> {
    // a machine too small to keep them apart from the shards and cpu 0 runs neither test
    let online = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    (online >= 3 + count).then(|| (0..count).map(|index| online - 1 - index).collect())
}

/// Every shard's io-wq workers and blocking thread run on the cpus named, never on a shard's
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shards_io_workers_and_blocking_thread_run_on_the_cpus_named() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(named) = highest_cpus(1) else {
        eprintln!("a_shards_io_workers_and_blocking_thread_run_on_the_cpus_named needs four cpus");
        return Ok(());
    };
    let (shards, found) = threads_after_writes(IoWorkerCpus::Cpus(named.clone())).await?;
    let named: BTreeSet<usize> = named.into_iter().collect();
    // every shard was found, each with workers and a blocking thread
    let cpus: BTreeSet<usize> = found.iter().map(|shard| shard.cpu).collect();
    assert_eq!(cpus, shards, "{found:?}");
    for shard in &found {
        assert!(
            !shard.workers.is_empty(),
            "shard on cpu {} started no worker",
            shard.cpu
        );
        assert!(
            !shard.blocking.is_empty(),
            "shard on cpu {} has no blocking thread",
            shard.cpu
        );
        // and every one of them is on the cpus named
        for worker in &shard.workers {
            assert_eq!(
                worker, &named,
                "a worker of the shard on cpu {} ran elsewhere",
                shard.cpu
            );
        }
        for blocking in &shard.blocking {
            assert_eq!(
                blocking, &named,
                "the blocking thread of the shard on cpu {} ran elsewhere",
                shard.cpu
            );
        }
    }
    Ok(())
}

/// Unless named, every shard's io-wq workers take its own cpu, and every blocking thread one shard
/// cpu, which is what O147 and O170 move
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shards_io_workers_take_its_own_cpu_unless_named() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (shards, found) = threads_after_writes(IoWorkerCpus::Own).await?;
    // every shard was found, each with workers
    let cpus: BTreeSet<usize> = found.iter().map(|shard| shard.cpu).collect();
    assert_eq!(cpus, shards, "{found:?}");
    for shard in &found {
        assert!(
            !shard.workers.is_empty(),
            "shard on cpu {} started no worker",
            shard.cpu
        );
        // every worker on its shard's own cpu
        for worker in &shard.workers {
            assert_eq!(worker, &BTreeSet::from([shard.cpu]), "{found:?}");
        }
        // and every blocking thread on one cpu the shards run on, whichever shard's it is
        for blocking in &shard.blocking {
            assert_eq!(blocking.len(), 1, "{found:?}");
            assert!(blocking.is_subset(&shards), "{found:?}");
        }
    }
    Ok(())
}

/// A named cpu a shard runs on refuses the node's start by name, before any shard starts
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shards_cpu_named_for_io_workers_refuses_the_start() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // the first cpu a shard of the default test node runs on
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let shard = conf
        .resources
        .cpus()
        .expect("the shards' cpus")
        .iter()
        .map(|location| location.cpu)
        .min()
        .unwrap();
    // named for the node's io_uring workers
    conf.resources = conf
        .resources
        .io_worker_cpus(IoWorkerCpus::Cpus(vec![shard]));
    match shoal::ShoalPool::<SyncDb>::start(conf) {
        Err(shoal::server::ServerError::Shoal(
            shoal::server::errors::ShoalError::IoWorkerCpuRefused { cpu, why },
        )) => {
            assert_eq!(cpu, shard);
            assert!(why.contains("a shard runs on it"), "{why}");
        }
        Err(other) => panic!("refused, but not by name: {other:?}"),
        Ok(pool) => {
            let _ = pool.exit();
            panic!("a shard's cpu was taken for its io_uring workers");
        }
    }
    Ok(())
}
