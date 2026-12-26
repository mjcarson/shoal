//! The task queues a shard runs each latency level's partition reads in
//! ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
//!
//! A shard makes Critical's queue beside its others at its start and names them here, on its own thread, so its
//! partition loader spawns a read into its level's queue without the queues passing through every table's
//! constructor and the schema's generated code. A thread with no shard, a unit test's, names none, and every read
//! runs in the queue it was given.
//!
//! # Invariants
//!
//! **Named once a thread, before its tables are built**, since a table's loader is spawned as the table is.

use std::cell::Cell;

use glommio::TaskQueueHandle;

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

/// Name this thread's shard's queues, which its partition loader spawns its reads into
///
/// # Arguments
///
/// * `queues` - The queues
pub fn install(queues: LevelQueues) {
    QUEUES.with(|cell| cell.set(Some(queues)));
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
    use super::{install, queue_for, LevelQueues};
    use crate::shared::levels::LatencyLevel;
    use glommio::{Latency, LocalExecutorBuilder, Shares};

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
                install(LevelQueues { critical, bulk });
                assert_eq!(queue_for(LatencyLevel::Critical, standard), critical);
                assert_eq!(queue_for(LatencyLevel::Standard, standard), standard);
                assert_eq!(queue_for(LatencyLevel::Bulk, standard), bulk);
            })
            .expect("an executor for the test")
            .join()
            .expect("the test's executor ran");
    }
}
