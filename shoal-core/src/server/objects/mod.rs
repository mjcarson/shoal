//! Object work on a node: its executors, its budget and the device store its slices are kept in
//!
//! Object work runs on executors of its own, each owning some of the node's device slices, and
//! never on a table shard's ([S13](../../../../docs/src/object-storage/isolation.md),
//! [F85](../../../../docs/src/features/devices-and-pools.md)). Since M15 a client's bytes reach a
//! device through them: a coordinating shard hands a put's bytes to a pipeline on one of them, and
//! every stripe chunk request goes to the executor owning its slice, from this node or over the
//! object lane ([F86](../../../../docs/src/features/replicated-pools.md)).

pub mod budget;
pub mod codec;
pub mod cpus;
pub mod executor;
pub mod archive;
pub mod faults;
pub mod inflight;
pub mod lane;
pub mod put;
pub mod range;
pub mod serve;
pub mod store;

use std::collections::BTreeSet;
use std::sync::Arc;

pub use executor::{Holder, ObjectPlan, ObjectStore, Owner, ScrubSlices};
pub use range::{RangePart, RangeParts};

use crate::server::conf::{Conf, OBJECT_IO_MEMORY};
use crate::server::devices::NodeDevices;
use crate::server::scans::Paces;
use store::SliceOptions;

/// What a node's object executors are to be, from its configuration and what it claimed
///
/// ~~Each slice keeps files written ahead for the chunk lengths of the pools its device's class
/// serves, as this node's file defines them; a length a stage asks for is served on demand.~~ Each
/// slice keeps the files removed chunks give back, up to `free_files` a length, and makes a fresh
/// file for a whole chunk its pool has none for ([F96](../../../../docs/src/features/chunk-file-classes.md)).
///
/// # Arguments
///
/// * `conf` - The node's configuration
/// * `devices` - What it claimed
/// * `cpus` - Where its object executors run
/// * `node` - The node, which a holder on it is local to
/// * `lanes` - How its executors dial an object lane, on a cluster node
/// * `paces` - The node's device paces when its scans are on, which its slices' I/O is counted on
///   beside its tables' ([F179](../../../../docs/src/features/latency-levels-in-the-object-store.md))
/// * `shards` - How many shards the node runs, whose slots come before the executors' on a pace
#[must_use]
pub fn plan(
    conf: &Conf,
    devices: &NodeDevices,
    cpus: &[cpus::ObjectCpu],
    node: crate::shared::identity::NodeId,
    lanes: Option<lane::LanePlan>,
    paces: Option<Arc<Paces>>,
    shards: usize,
) -> ObjectPlan {
    let slices = devices
        .devices
        .iter()
        .flat_map(|device| {
            // the chunk lengths of every pool of this device's class
            let lengths: BTreeSet<u64> = conf
                .storage
                .pools
                .values()
                .filter(|pool| pool.class == device.spec.class)
                .map(crate::shared::pools::PoolSpec::chunk_bytes)
                .collect();
            device.slices.iter().map(move |slice| {
                (
                    device.clone(),
                    slice.clone(),
                    SliceOptions {
                        segment_bytes: device.spec.segment_bytes(),
                        free_files: device.spec.free_files_kept(),
                        chunk_lengths: lengths.iter().copied().collect(),
                        budget: None,
                        keep_previous: true,
                        apply_queue: None,
                    },
                )
            })
        })
        .collect();
    // the node's device paces, or with its scans off a set of the object store's own, made as the scans'
    // would be, so every slice is counted and gated by level whatever the node answers (F179)
    let paces = paces.unwrap_or_else(|| Arc::new(own_paces(conf, shards + cpus.len())));
    ObjectPlan {
        cpus: cpus.to_vec(),
        budget: conf.resources.object_budget() as u64,
        cache: conf.resources.object_cache_bytes() as u64,
        io_memory: OBJECT_IO_MEMORY,
        slices,
        node,
        lanes,
        paces,
        pace_slots: shards,
    }
}

/// The object store's own device paces on a node whose scans are off, made from its Bulk level and the
/// media its roots name as the scans' would be (F179)
///
/// Two roots on one device that name different media are refused at the start of a node whose scans
/// are on; here the names are dropped, said once, and each device's claim decides it.
///
/// # Arguments
///
/// * `conf` - The node's configuration
/// * `slots` - Every slot a pace keeps: the shards', then the object executors'
fn own_paces(conf: &Conf, slots: usize) -> Paces {
    // the roots' media where they agree, the claims' otherwise
    match Paces::new(slots, &conf.levels.bulk).with_media(&conf.storage.named_media()) {
        Ok(paces) => paces,
        Err(why) => {
            tracing::event!(
                tracing::Level::WARN,
                msg = "two storage roots on one device name different media; each object device's claim decides its pace",
                why = %why,
            );
            Paces::new(slots, &conf.levels.bulk)
        }
    }
}
