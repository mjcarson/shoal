//! Where an in-process timing's shards run
//! ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md))
//!
//! Every executor pins itself to the cpu its node's conf chose from every online cpu, whatever
//! affinity the process started under, so a `taskset` around a timing places only the test's own
//! threads. On europa a node of one shard ran on cpu 16, where the tmdb node pins its object
//! executor. A timing places its shards with `utils::place_timing`, off every core another process
//! pins and off its own client's, and says where they ran with `utils::report_placement`.
//!
//! Each test reads every thread on the host and pins a process or a thread of its own, so **its
//! tests run one at a time**, under [`ONE_AT_A_TIME`].

use std::collections::BTreeSet;
use std::sync::Mutex;

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};

mod utils;

use utils::TestError;

/// Held by every test of this binary, so no test's pinned process places another's node
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A row of the table the node serves, which these tests never write
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PlacedDb")]
pub struct Placed {
    /// The partition key
    #[shoal(partition)]
    pub key: String,
    /// The payload
    #[shoal(update)]
    pub data: String,
}

/// The schema these tests run against: one table, so the node has a shard to place
#[db]
pub struct PlacedDb {
    /// The only table in this schema
    pub placed: PersistentUnsortedTable<Placed, FileSystem>,
}

/// A mask of these cpus, as `sched_setaffinity` takes one
///
/// # Arguments
///
/// * `cpus` - The cpus the mask allows
fn cpu_set(cpus: &BTreeSet<usize>) -> libc::cpu_set_t {
    // SAFETY: a zeroed `cpu_set_t` is a valid empty set, and `CPU_SET` writes the bit of a cpu within
    // the set's own size
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for cpu in cpus {
        unsafe { libc::CPU_SET(*cpu, &mut set) };
    }
    set
}

/// A process of its own pinned to some cpus for as long as a test holds it, as a deployed node's
/// executor is
struct PinnedProcess {
    /// The pinned `sleep`, killed when this is dropped
    child: std::process::Child,
}

impl PinnedProcess {
    /// Start a `sleep` pinned to these cpus before it runs
    ///
    /// # Arguments
    ///
    /// * `cpus` - The cpus it may run on
    fn start(cpus: &BTreeSet<usize>) -> Self {
        use std::os::unix::process::CommandExt;
        let set = cpu_set(cpus);
        let mut command = std::process::Command::new("sleep");
        command.arg("600");
        // SAFETY: between the fork and the exec the child only sets its own affinity, which is a
        // system call and async signal safe
        unsafe {
            command.pre_exec(move || {
                if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                }
            });
        }
        // `spawn` returns once the exec has happened, so the child is pinned by then
        let child = command.spawn().expect("a pinned sleep");
        PinnedProcess { child }
    }
}

impl Drop for PinnedProcess {
    /// Kill the pinned process and reap it
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The calling thread's affinity narrowed for as long as this is held, then put back, as a
/// `taskset` around a timing narrows its client's
struct NarrowedThread {
    /// The mask the thread had before
    before: BTreeSet<usize>,
}

impl NarrowedThread {
    /// Narrow the calling thread to these cpus
    ///
    /// # Arguments
    ///
    /// * `cpus` - The cpus it may run on
    fn to(cpus: &BTreeSet<usize>) -> Self {
        let before = utils::own_affinity();
        set_own_affinity(cpus);
        NarrowedThread { before }
    }
}

impl Drop for NarrowedThread {
    /// Give the calling thread back the mask it had
    fn drop(&mut self) {
        set_own_affinity(&self.before);
    }
}

/// Set the calling thread's affinity
///
/// # Arguments
///
/// * `cpus` - The cpus it may run on
fn set_own_affinity(cpus: &BTreeSet<usize>) {
    let set = cpu_set(cpus);
    // SAFETY: the set lives across the call, which reads it alone
    let set_to = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };
    assert_eq!(set_to, 0, "the calling thread's affinity: {}", std::io::Error::last_os_error());
}

/// The physical cores of these cpus
///
/// # Arguments
///
/// * `cpus` - The cpus
fn cores_of(cpus: &[usize]) -> BTreeSet<usize> {
    let cores = utils::cores_of_cpus();
    cpus.iter().filter_map(|cpu| cores.get(cpu).copied()).collect()
}

/// The cpus a one-shard timing's conf would run on
///
/// # Arguments
///
/// * `conf` - The conf
fn chosen(conf: &Conf) -> Vec<usize> {
    let mut cpus: Vec<usize> = conf.resources.cpus().expect("a cpuset").iter().map(|location| location.cpu).collect();
    cpus.sort_unstable();
    cpus
}

/// A one-shard timing's conf, placed as every timing's is
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
fn placed(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = utils::build_single_shard_config(temp_dir);
    utils::place_timing(&mut conf);
    conf
}

/// A one-shard timing's node keeps off a core another process pins: the cpu its shard would take is
/// pinned by a process of its own, as europa's cpu 16 is by the tmdb node's object executor, and the
/// node is placed and started as a timing's is
#[tokio::test]
async fn a_timing_keeps_off_a_core_another_process_pins() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // the cpu the timing's shard takes with nothing more pinned
    let taken = chosen(&placed(&temp_dir));
    assert_eq!(taken.len(), 1, "one shard takes one cpu");
    // that cpu pinned by a process of its own
    let _pinned = PinnedProcess::start(&taken.iter().copied().collect());
    // the timing's node, placed and started as a timing's is
    let (client, pool) = utils::start_with_conf::<PlacedDb>(placed(&temp_dir)).await?;
    let shard_cpus = pool.shard_cpus().to_vec();
    let beside = utils::report_placement(&shard_cpus);
    assert!(
        cores_of(&shard_cpus).is_disjoint(&cores_of(&taken)),
        "the shard ran on cpus {shard_cpus:?}, on the core of cpu {taken:?}, which another process pins: {beside:?}"
    );
    // and nothing else is pinned on the core it ran on
    assert!(beside.is_empty(), "the shard ran on cpus {shard_cpus:?}, beside {beside:?}");
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A one-shard timing's node keeps off the cores its client runs on: the calling thread is narrowed,
/// as a `taskset` around a timing narrows it, to three cpus on three cores, the first the cpu the
/// shard would take, and the node is placed and started from it
#[tokio::test]
async fn a_timing_keeps_off_the_cores_its_client_runs_on() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // every cpu a placed timing's shards may take, a core at a time, in the order the node takes them
    let mut every = placed(&temp_dir);
    every.resources.cores = None;
    let mut candidates: Vec<(usize, usize)> = every
        .resources
        .cpus()
        .expect("a cpuset")
        .iter()
        .map(|location| (location.core, location.cpu))
        .collect();
    candidates.sort_unstable();
    candidates.dedup_by_key(|(core, _)| *core);
    assert!(candidates.len() > 3, "a host with room for a client of three cores and a shard: {candidates:?}");
    // the client's three cpus, the first the one the shard would take
    let client_cpus: BTreeSet<usize> = candidates.iter().take(3).map(|(_, cpu)| *cpu).collect();
    assert!(client_cpus.contains(&chosen(&placed(&temp_dir))[0]));
    let _narrowed = NarrowedThread::to(&client_cpus);
    // the timing's node, placed and started from the narrowed thread
    let (client, pool) = utils::start_with_conf::<PlacedDb>(placed(&temp_dir)).await?;
    let shard_cpus = pool.shard_cpus().to_vec();
    utils::report_placement(&shard_cpus);
    let client_cpus: Vec<usize> = client_cpus.into_iter().collect();
    assert!(
        cores_of(&shard_cpus).is_disjoint(&cores_of(&client_cpus)),
        "the shard ran on cpus {shard_cpus:?}, on a core of its client's cpus {client_cpus:?}"
    );
    drop(client);
    pool.exit()?;
    Ok(())
}
