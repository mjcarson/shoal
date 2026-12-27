//! The task queues a shard runs each latency level's partition reads in
//! ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
//!
//! A shard makes Critical's queue beside its others at its start and names them here, on its own thread, so its
//! partition loader spawns a read into its level's queue without the queues passing through every table's
//! constructor and the schema's generated code. A thread with no shard, a unit test's, names none, and every read
//! runs in the queue it was given.
//!
//! Each level's queue carries its level's I/O priority to the kernel in its reads' and writes' SQEs, and a scan's page
//! and walk, which run in the scan queue whatever their level, carry their page's
//! ([F176](../../../docs/src/features/latency-levels-io-priority.md)).
//!
//! Critical's queue reads on glommio's latency ring, so a Critical read's completion ends the poll of whatever runs
//! when it lands rather than waiting for that queue's preempt timer
//! ([F181](../../../docs/src/features/latency-levels-latency-ring.md)).
//!
//! # Invariants
//!
//! **Named once a thread, before its tables are built**, since a table's loader is spawned as the table is.
//!
//! **Every level's priority is a level of best effort** (Q63): never real time, which the kernel refuses a node without
//! `CAP_SYS_ADMIN` or `CAP_SYS_NICE` and which would put a Critical read ahead of System's WAL syncs, and idle on no
//! device, which mq-deadline serves only while no best-effort request waits.
//!
//! **Only Critical's queue reads on the latency ring** (F181), kept rare by the `critical` grant: every completion there
//! preempts, so a ring that completes many reads preempts at every one and stops meaning anything. A Critical scan's
//! page and walk, which run in the scan queue, read on their device's ring.

use std::cell::Cell;
use std::future::Future;

use glommio::io::{with_io_priority, IoPriority, WithIoPriority};
use glommio::{GlommioError, TaskQueueHandle};

use crate::shared::levels::LatencyLevel;

/// The queues a shard runs a Critical and a Bulk read in, Standard's being the caller's own
#[derive(Debug, Clone, Copy)]
pub struct LevelQueues {
    /// Critical's queue, above every other
    pub critical: TaskQueueHandle,
    /// Bulk's: the scan queue, below the others
    pub bulk: TaskQueueHandle,
}

thread_local! {
    /// This thread's shard's queues, once it has made them
    static QUEUES: Cell<Option<LevelQueues>> = const { Cell::new(None) };
}

/// Name this thread's shard's queues, which its partition loader spawns its reads into, each at its level's I/O priority,
/// Critical's reads on the latency ring
///
/// # Arguments
///
/// * `queues` - The queues
///
/// # Errors
///
/// A queue named is not this executor's, which never happens for a shard's own.
pub fn install(queues: LevelQueues) -> Result<(), GlommioError<()>> {
    // Critical's and Bulk's reads carry their level's priority, Standard's queues none of their own (F176)
    let executor = glommio::executor();
    executor.set_io_priority(queues.critical, io_priority(LatencyLevel::Critical))?;
    executor.set_io_priority(queues.bulk, io_priority(LatencyLevel::Bulk))?;
    // Critical's reads on the latency ring, so each one's completion preempts at once, unless a measurement keeps them
    // on their device's ring (F181)
    executor.set_latency_reads(queues.critical, !crate::server::faults::critical_reads_kept_on_main_ring())?;
    // then named, for the loader to spawn each level's reads into
    QUEUES.with(|cell| cell.set(Some(queues)));
    Ok(())
}

/// The I/O priority a level's reads and writes carry in their SQEs, each a level of best effort (Q63)
///
/// Critical's is best effort's highest, level 0. Standard's is none of its own, its thread's, which a node that set none
/// takes from its nice value, best effort's level 4 at nice 0. Bulk's is best effort's lowest, level 7. A device's
/// scheduler orders by it only if it reads a level within its class, as BFQ does: mq-deadline reads the class alone and
/// `none` reads nothing ([F176](../../../docs/src/features/latency-levels-io-priority.md)).
///
/// # Arguments
///
/// * `level` - The level of the request the I/O serves
#[must_use]
pub const fn io_priority(level: LatencyLevel) -> IoPriority {
    match level {
        LatencyLevel::Critical => IoPriority::best_effort(0),
        LatencyLevel::Standard => IoPriority::DEFAULT,
        LatencyLevel::Bulk => IoPriority::best_effort(7),
    }
}

/// A task's future with its reads and writes at a level's I/O priority, whatever queue it runs in
///
/// A scan's page and its walks run in the scan queue whatever their level, since their yields need that queue's goal
/// (F174), and the scan queue's priority is Bulk's, so a Standard or Critical page's reads carry their page's level
/// only through this ([F176](../../../docs/src/features/latency-levels-io-priority.md)). A task the future spawns runs
/// at its own queue's priority.
///
/// # Arguments
///
/// * `level` - The level of the request the task serves
/// * `future` - The task's future
pub fn at_level<F: Future>(level: LatencyLevel, future: F) -> WithIoPriority<F> {
    with_io_priority(io_priority(level), future)
}

/// The queue a task of a level runs in on this thread
///
/// # Arguments
///
/// * `level` - The level of the request the task serves
/// * `standard` - Standard's queue for this kind of task, which every level runs in on a thread with no shard
#[must_use]
pub fn queue_for(level: LatencyLevel, standard: TaskQueueHandle) -> TaskQueueHandle {
    // Critical's and Bulk's queues where this thread's shard named them, and Standard's otherwise
    match (level, QUEUES.with(Cell::get)) {
        (LatencyLevel::Critical, Some(queues)) => queues.critical,
        (LatencyLevel::Bulk, Some(queues)) => queues.bulk,
        _ => standard,
    }
}

#[cfg(test)]
mod tests {
    use super::{at_level, install, io_priority, queue_for, LevelQueues};
    use crate::shared::levels::LatencyLevel;
    use glommio::io::{DmaFile, IoPriority, OpenOptions};
    use glommio::{Latency, LocalExecutorBuilder, Shares};
    use std::path::Path;
    use std::rc::Rc;

    /// A file of one block of the file's alignment, its bytes all 7
    ///
    /// # Arguments
    ///
    /// * `path` - Where to make it
    async fn block_file(path: &Path) -> DmaFile {
        // made and opened for both
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .dma_open(path)
            .await
            .expect("a file in the test's directory");
        // one block of 7s
        let align = file.alignment() as usize;
        let mut buf = file.alloc_dma_buffer(align);
        buf.as_bytes_mut().fill(7);
        assert_eq!(file.write_at(buf, 0).await.expect("the block written"), align);
        file
    }

    /// A thread whose shard named its queues runs each level's tasks in its own, and one that named none runs every
    /// level's in the queue it was given
    #[test]
    fn each_level_runs_in_its_own_queue_once_named() {
        LocalExecutorBuilder::default()
            .spawn(|| async {
                let executor = glommio::executor();
                let queue = |name: &str| executor.create_task_queue(Shares::Static(100), Latency::NotImportant, name);
                let (standard, critical, bulk) = (queue("standard"), queue("critical"), queue("bulk"));
                // nothing named: every level in Standard's
                for level in LatencyLevel::ALL {
                    assert_eq!(queue_for(level, standard), standard);
                }
                // named: each in its own, Standard's still the caller's
                install(LevelQueues { critical, bulk }).expect("this executor's queues");
                assert_eq!(queue_for(LatencyLevel::Critical, standard), critical);
                assert_eq!(queue_for(LatencyLevel::Standard, standard), standard);
                assert_eq!(queue_for(LatencyLevel::Bulk, standard), bulk);
            })
            .expect("an executor for the test")
            .join()
            .expect("the test's executor ran");
    }

    /// Once a shard's queues are installed, a read in each level's queue carries that level's I/O priority, and the
    /// kernel takes each from a node with no privilege
    ///
    /// The priority a request made in a task carries is `glommio::executor().io_priority()`, which glommio's
    /// `io::priority` tests prove reaches its SQE.
    #[test]
    fn a_read_in_each_levels_queue_carries_its_levels_io_priority() {
        // under target/, since /tmp may be a tmpfs, which takes no direct I/O
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../target");
        std::fs::create_dir_all(root).expect("the target directory");
        let dir = tempfile::Builder::new()
            .prefix("level-queues-")
            .tempdir_in(root)
            .expect("a temp dir");
        let path = dir.path().join("file");
        LocalExecutorBuilder::default()
            .spawn(move || async move {
                let executor = glommio::executor();
                let queue = |name: &str| executor.create_task_queue(Shares::Static(100), Latency::NotImportant, name);
                let (standard, critical, bulk) = (queue("standard"), queue("critical"), queue("bulk"));
                install(LevelQueues { critical, bulk }).expect("this executor's queues");
                let file = Rc::new(block_file(&path).await);
                // a read in each level's queue, at its level's priority, answered
                for level in LatencyLevel::ALL {
                    let file = file.clone();
                    let seen = glommio::spawn_local_into(
                        async move {
                            let priority = glommio::executor().io_priority();
                            let read = file.read_at(0, 512).await.expect("the read at its level's priority");
                            assert!(read.iter().all(|byte| *byte == 7), "the read returns the block");
                            priority
                        },
                        queue_for(level, standard),
                    )
                    .expect("a queue just made")
                    .await;
                    assert_eq!(seen, io_priority(level), "{level:?}");
                }
                // each level's value as Q63 settled it: best effort (class 2) at 0, none, and best effort at 7
                assert_eq!(io_priority(LatencyLevel::Critical).raw(), 2 << 13);
                assert_eq!(io_priority(LatencyLevel::Standard), IoPriority::DEFAULT);
                assert_eq!(io_priority(LatencyLevel::Bulk).raw(), (2 << 13) | 7);
                Rc::try_unwrap(file)
                    .expect("every read is done")
                    .close()
                    .await
                    .expect("the file closes");
            })
            .expect("an executor for the test")
            .join()
            .expect("the test's executor ran");
    }

    /// Once a shard's queues are installed, a read in Critical's queue is submitted on glommio's latency ring, so its
    /// completion preempts whatever runs when it lands, and a read in Standard's or Bulk's queue on its device's ring
    /// ([F181](../../../docs/src/features/latency-levels-latency-ring.md))
    #[test]
    fn a_read_in_criticals_queue_is_submitted_on_the_latency_ring() {
        // under target/, since /tmp may be a tmpfs, which takes no direct I/O
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../target");
        std::fs::create_dir_all(root).expect("the target directory");
        let dir = tempfile::Builder::new()
            .prefix("level-ring-")
            .tempdir_in(root)
            .expect("a temp dir");
        let path = dir.path().join("file");
        LocalExecutorBuilder::default()
            .spawn(move || async move {
                let executor = glommio::executor();
                let queue = |name: &str| executor.create_task_queue(Shares::Static(100), Latency::NotImportant, name);
                let (standard, critical, bulk) = (queue("standard"), queue("critical"), queue("bulk"));
                install(LevelQueues { critical, bulk }).expect("this executor's queues");
                let file = Rc::new(block_file(&path).await);
                for level in LatencyLevel::ALL {
                    // what the file's making completed is taken first, so only this level's read counts
                    let _ = executor.io_stats();
                    let file = file.clone();
                    let marked = glommio::spawn_local_into(
                        async move {
                            // the mark the read takes, then the read, its bytes the block's
                            let marked = glommio::executor().latency_reads();
                            let read = file.read_at(0, 512).await.expect("the read is answered");
                            assert!(read.iter().all(|byte| *byte == 7), "the read returns the block");
                            marked
                        },
                        queue_for(level, standard),
                    )
                    .expect("a queue just made")
                    .await;
                    // the read counted on the latency ring, or on the main or poll ring, its device's
                    let stats = executor.io_stats();
                    let reads = |ring: &glommio::RingIoStats| ring.file_reads().0 + ring.file_buffered_reads().0;
                    let rings = (
                        reads(&stats.latency_ring),
                        reads(&stats.main_ring) + reads(&stats.poll_ring),
                    );
                    let on_latency = level == LatencyLevel::Critical;
                    assert_eq!(marked, on_latency, "{level:?}'s queue's mark");
                    assert_eq!(
                        rings,
                        if on_latency { (1, 0) } else { (0, 1) },
                        "{level:?}'s read on the latency ring, and on its device's"
                    );
                }
                Rc::try_unwrap(file)
                    .expect("every read is done")
                    .close()
                    .await
                    .expect("the file closes");
            })
            .expect("an executor for the test")
            .join()
            .expect("the test's executor ran");
    }

    /// A scan's page at a level, in the scan queue whose own priority is Bulk's, reads at its level's priority, and
    /// the queue's holds again outside it
    #[test]
    fn a_scan_page_at_a_level_reads_at_its_level_in_the_scan_queue() {
        LocalExecutorBuilder::default()
            .spawn(|| async {
                let executor = glommio::executor();
                let queue = |name: &str| executor.create_task_queue(Shares::Static(100), Latency::NotImportant, name);
                let (critical, bulk) = (queue("critical"), queue("bulk"));
                install(LevelQueues { critical, bulk }).expect("this executor's queues");
                let (own, seen) = glommio::spawn_local_into(
                    async {
                        // each level's page in the scan queue, then the queue's own
                        let mut seen = Vec::new();
                        for level in LatencyLevel::ALL {
                            seen.push((level, at_level(level, async { glommio::executor().io_priority() }).await));
                        }
                        (glommio::executor().io_priority(), seen)
                    },
                    bulk,
                )
                .expect("a queue just made")
                .await;
                assert_eq!(own, io_priority(LatencyLevel::Bulk));
                for (level, priority) in seen {
                    assert_eq!(priority, io_priority(level), "{level:?}");
                }
            })
            .expect("an executor for the test")
            .join()
            .expect("the test's executor ran");
    }
}
