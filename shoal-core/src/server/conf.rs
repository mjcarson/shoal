//! The config for a Shoal database

pub mod cluster;

use byte_unit::Byte;
use config::{Config, ConfigError};
use glommio::CpuSet;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use tracing::level_filters::LevelFilter;

use super::tables::storage::fs::conf::FileSystemTableConf;
use super::{ServerError, ShoalError};
use crate::shared::auth::{CredentialStore, StoredCredential, DEFAULT_ITERATIONS};
use crate::shared::capacity::RootUse;
use crate::shared::grants::{GrantOn, Grants, Privileges, Served};
use crate::shared::devices::DeviceSpec;
use crate::shared::pools::{BindingSpec, PoolSpec, PoolsConf};
use crate::shared::protocol::auth::AuthMechanism;
use crate::shared::protocol::stream;
use crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
use crate::shared::tls::TlsServerOptions;
use crate::utils::{self, IntoStorageSize};
pub use cluster::{Cluster, DurationSpec};

/// The resource settings to use
///
/// Unknown keys are rejected rather than ignored. A misspelled resource setting is not a
/// harmless no-op: it silently gives back a server with a different shape than the one the
/// config describes, and the config file is the only record of what a benchmark measured.
#[derive(Serialize, Deserialize, Default, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    /// Configure the number of cores to use, default to all
    pub cores: Option<usize>,
    /// Any cores to exclude from use
    ///
    /// This filters on the physical core id, so excluding a core removes both of its SMT
    /// threads.
    #[serde(default)]
    pub exclude_cores: Vec<usize>,
    /// The max amount of memory to use in bytes, per shard: each shard evicts past it on its own
    #[serde(deserialize_with = "utils::deserialize_byte_size")]
    pub memory: usize,
    /// The most memory the node's shards hold together, in bytes, divided evenly among them
    ///
    /// Where it is set, a shard's budget is the smaller of `memory` and its share of this. A
    /// deployment names a node's memory, and a node runs as many shards as it has cores, so a
    /// budget written as `memory` alone is multiplied by the core count
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "utils::deserialize_optional_byte_size"
    )]
    pub node_memory: Option<usize>,
    /// The cpus object work runs on, one executor each, which no shard may run on
    ///
    /// Object work runs on executors of its own, never on a table shard's
    /// ([X9](../../../docs/src/object-storage/table-latency.md#recommendation)). A node with
    /// devices names at least one, and a cluster node may name its control core's other thread,
    /// which its control thread leaves idle ([F85](../../../docs/src/features/devices-and-pools.md)).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub object_cpus: Vec<usize>,
    /// The memory object work may hold, in bytes, every buffer drawn from it; 256 MiB unless set
    ///
    /// Carved out of `node_memory` before the shards' budgets are, so object buffers never push
    /// the node past its budget and have every shard evict rows
    /// ([S13](../../../docs/src/object-storage/isolation.md#memory)).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "utils::deserialize_optional_byte_size"
    )]
    pub object_memory: Option<usize>,
    /// The memory the units object reads verified may be held in, across every object executor
    /// that owns a slice: since [F107](../../../docs/src/features/cache-default-share.md) an eighth of `node_memory` unless
    /// set, on a node that claims devices, and none where it names zero, where it was none unless set
    ///
    /// Carved out of `node_memory` beside `object_memory`, so a cache never pushes the node past
    /// its budget. A unit is held by its chunk and the label it was read at, whose bytes never
    /// change, and a read of it again is answered without its device
    /// ([F102](../../../docs/src/features/read-unit-cache.md)). A process past the node's memory
    /// has its caches give units back before any shard evicts a row.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "utils::deserialize_optional_byte_size"
    )]
    pub object_cache: Option<usize>,
    /// The memory a node's scans may hold, in bytes, every scan page's buffers drawn from it:
    /// eight mebibytes a shard unless set, settled at a node's start, and none on a node that
    /// answers no scans ([F118](../../../docs/src/features/scan-budget.md)); since
    /// [F135](../../../docs/src/features/scan-budget-floor.md) never less than the largest row the
    /// node admits and [`ROW_SLACK`], whatever it names, so any row fits a page alone
    ///
    /// Carved out of `node_memory` beside object work's, so a scan's pages never push the node
    /// past its budget and have every shard evict rows for bytes that are not theirs
    /// ([W7](../../../docs/src/future-work/scans/isolation.md#memory)).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "utils::deserialize_optional_byte_size"
    )]
    pub scan_memory: Option<usize>,
    /// The least scan budget the node's start settled, the largest row it admits and its slack,
    /// or none before a start or with scans off (F135); kept so a refusal can say what set it
    #[serde(skip)]
    pub scan_floor: usize,
    /// Where each shard's io_uring workers and its blocking thread run: on its own cpu, the
    /// control core's, the cpus no executor of the node takes, or a list of cpus
    /// ([F139](../../../docs/src/features/io-workers-off-the-shards.md))
    ///
    /// A ring's io-wq worker runs what the kernel cannot complete inline, every WAL batch's
    /// `fdatasync` among it, and takes its executor's cpu unless told otherwise, so it preempts the
    /// shard's loop for as long as it runs
    /// ([O147](../../../docs/src/appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)).
    #[serde(default, skip_serializing_if = "IoWorkerCpus::is_own")]
    pub io_worker_cpus: IoWorkerCpus,
}

/// Where a node's shards' io_uring workers and blocking threads run
/// ([F139](../../../docs/src/features/io-workers-off-the-shards.md))
///
/// Written as `own`, `control`, `spare` or a list of cpus. A set is resolved once, at the node's
/// start, against the cpus its executors took (`server::io_workers::resolve`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum IoWorkerCpus {
    /// On each shard's own cpu, as glommio leaves them
    #[default]
    Own,
    /// On the cpus the node keeps from its shards: the control core's, or cpu 0's on a standalone
    /// node
    Control,
    /// On the cpus no executor of the node runs on, or the control core's where none are left
    Spare,
    /// On the cpus named
    Cpus(Vec<usize>),
}

impl IoWorkerCpus {
    /// Whether this leaves every shard's workers on its own cpu
    #[must_use]
    pub fn is_own(&self) -> bool {
        matches!(self, IoWorkerCpus::Own)
    }
}

/// What a value of `resources.io_worker_cpus` must be, said in every refusal of one
const IO_WORKER_CPUS_FORMS: &str =
    "resources.io_worker_cpus is own, control, spare or a list of cpus";

impl Serialize for IoWorkerCpus {
    /// A word for a policy and a list for named cpus, as the setting is written
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            IoWorkerCpus::Own => serializer.serialize_str("own"),
            IoWorkerCpus::Control => serializer.serialize_str("control"),
            IoWorkerCpus::Spare => serializer.serialize_str("spare"),
            IoWorkerCpus::Cpus(cpus) => cpus.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for IoWorkerCpus {
    /// A word or a list of cpus, anything else refused by name
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// The two shapes the setting may take
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            /// A policy's word
            Word(String),
            /// The cpus named
            Cpus(Vec<usize>),
        }
        // anything neither a word nor a list of cpus says what the setting takes
        let raw = Raw::deserialize(deserializer)
            .map_err(|_| serde::de::Error::custom(IO_WORKER_CPUS_FORMS))?;
        match raw {
            Raw::Word(word) => match word.as_str() {
                "own" => Ok(IoWorkerCpus::Own),
                "control" => Ok(IoWorkerCpus::Control),
                "spare" => Ok(IoWorkerCpus::Spare),
                other => Err(serde::de::Error::custom(format!(
                    "{IO_WORKER_CPUS_FORMS}, not {other}"
                ))),
            },
            Raw::Cpus(cpus) => Ok(IoWorkerCpus::Cpus(cpus)),
        }
    }
}

/// The memory object work holds when a node names none: 256 MiB
pub const DEFAULT_OBJECT_MEMORY: usize = 256 << 20;

/// The registered buffer memory each object executor's ring is given, counted in its budget
pub const OBJECT_IO_MEMORY: usize = 16 << 20;

/// The scan memory a shard gives its node's scan budget unless `scan_memory` names one: room for
/// two pages of the default megabyte, each beside the buffers its archive reads were read into
/// ([F125](../../../docs/src/features/page-reads-in-runs.md)), and what one partition past a page
/// holds ([F118](../../../docs/src/features/scan-budget.md))
pub const DEFAULT_SCAN_MEMORY_A_SHARD: usize = 8 << 20;

/// The room a scan's page needs beside the bytes of the largest row its node admits, which the
/// node's scan budget keeps above that row ([F135](../../../docs/src/features/scan-budget-floor.md))
///
/// A row lone in a page is read as its partition's record: the record's header and its partition's
/// own fields; for an inline object its entry's fields too, a path of at most 1 KiB and attributes
/// of at most 16 KiB; the read rounded out to its device's blocks at both ends, 4 KiB each on the
/// lab's drives; and a run's gap of 4 KiB. Sixty-four kibibytes holds every one of them.
pub const ROW_SLACK: usize = 64 << 10;

/// The share of `node_memory` a node's cache of read units takes unless `object_cache` names one:
/// an eighth, the user's choice with the rows measured under it ([F107](../../../docs/src/features/cache-default-share.md))
pub const DEFAULT_CACHE_SHARE: usize = 8;

impl Resources {
    /// Set the number of cores to use
    pub fn cores(mut self, cores: usize) -> Self {
        self.cores = Some(cores);
        self
    }

    /// Set the cores to exclude from use
    pub fn exclude_cores(mut self, exclude_cores: Vec<usize>) -> Self {
        self.exclude_cores = exclude_cores;
        self
    }

    /// Set the most memory the node's shards hold together, divided evenly among them
    ///
    /// # Arguments
    ///
    /// * `memory` - The node's budget
    ///
    /// # Errors
    ///
    /// When the size cannot be read.
    pub fn node_memory<M: IntoStorageSize>(mut self, memory: M) -> Result<Self, ServerError> {
        self.node_memory = Some(memory.into_bytes()?);
        Ok(self)
    }

    /// The memory one shard may hold before it evicts, for a node running some number of shards
    ///
    /// What object work holds is taken out of the node's budget first
    /// ([`Resources::object_reserved`]), so rows and object buffers together stay inside it.
    ///
    /// # Arguments
    ///
    /// * `shards` - How many shards the node runs
    #[must_use]
    pub fn shard_budget(&self, shards: usize) -> usize {
        // a node's budget less what object work holds is shared evenly, and never raises a shard
        // past its own
        match self.node_memory {
            Some(node) => (node.saturating_sub(self.object_reserved()).saturating_sub(self.scan_budget())
                / shards.max(1))
            .min(self.memory),
            None => self.memory,
        }
    }

    /// Set the cpus object work runs on
    ///
    /// # Arguments
    ///
    /// * `cpus` - The cpus, one object executor each
    #[must_use]
    pub fn object_cpus(mut self, cpus: Vec<usize>) -> Self {
        self.object_cpus = cpus;
        self
    }

    /// Set where each shard's io_uring workers and blocking thread run (F139)
    ///
    /// # Arguments
    ///
    /// * `cpus` - Their own cpus, the control core's, the spare cpus or a list
    #[must_use]
    pub fn io_worker_cpus(mut self, cpus: IoWorkerCpus) -> Self {
        self.io_worker_cpus = cpus;
        self
    }

    /// Set the memory object work may hold
    ///
    /// # Arguments
    ///
    /// * `memory` - The object budget
    ///
    /// # Errors
    ///
    /// When the size cannot be read.
    pub fn object_memory<M: IntoStorageSize>(mut self, memory: M) -> Result<Self, ServerError> {
        self.object_memory = Some(memory.into_bytes()?);
        Ok(self)
    }

    /// Set the memory the units object reads verified may be held in (F102)
    ///
    /// # Arguments
    ///
    /// * `memory` - The cache, across every executor that owns a slice
    ///
    /// # Errors
    ///
    /// When the size cannot be read.
    pub fn object_cache<M: IntoStorageSize>(mut self, memory: M) -> Result<Self, ServerError> {
        self.object_cache = Some(memory.into_bytes()?);
        Ok(self)
    }

    /// Set the memory a node's scans may hold (F118)
    ///
    /// # Arguments
    ///
    /// * `memory` - The scan budget
    ///
    /// # Errors
    ///
    /// When the size cannot be read.
    pub fn scan_memory<M: IntoStorageSize>(mut self, memory: M) -> Result<Self, ServerError> {
        self.scan_memory = Some(memory.into_bytes()?);
        Ok(self)
    }

    /// The memory a node's scans may hold, none until it is set or settled at the node's start
    #[must_use]
    pub fn scan_budget(&self) -> usize {
        self.scan_memory.unwrap_or(0)
    }

    /// Settle the scan budget a node keeps: eight mebibytes a shard where `scan_memory` names none
    /// ([F118](../../../docs/src/features/scan-budget.md)), never less than `floor`, the largest
    /// row the node admits and its slack, whatever it names
    /// ([F135](../../../docs/src/features/scan-budget-floor.md)), and none on a node that answers
    /// no scans, whatever it names, since nothing would draw on it
    ///
    /// A budget named below the floor is raised to it and said once, since a row the node admits
    /// that no page could hold would end every scan of its table by name.
    ///
    /// # Arguments
    ///
    /// * `shards` - How many shards the node runs
    /// * `enabled` - Whether the node answers scans
    /// * `floor` - The least budget the node keeps, [`Conf::scan_floor`], or zero for none
    pub fn settle_scan_memory(&mut self, shards: usize, enabled: bool, floor: usize) {
        // a node that answers no scan holds nothing for them, and keeps no floor
        if !enabled {
            self.scan_memory = Some(0);
            self.scan_floor = 0;
            return;
        }
        self.scan_floor = floor;
        match self.scan_memory {
            // unnamed: eight mebibytes a shard, or the floor where it is more
            None => self.scan_memory = Some(shards.max(1).saturating_mul(DEFAULT_SCAN_MEMORY_A_SHARD).max(floor)),
            // named under the floor: raised to it, and the operator told what set it
            Some(named) if named < floor => {
                tracing::event!(
                    tracing::Level::WARN,
                    named,
                    floor,
                    msg = "resources.scan_memory is raised to the largest row this node admits and its slack, \
                           set by networking.max_frame_bytes and networking.max_request_body_bytes, so every row fits a scan's page"
                );
                self.scan_memory = Some(floor);
            }
            // named at or past it: kept
            Some(_) => {}
        }
    }

    /// What a refusal of the node's reservations says of its scan budget's floor where the floor
    /// set the budget, and nothing otherwise (F135)
    fn scan_floor_note(&self) -> String {
        if self.scan_floor > 0 && self.scan_budget() == self.scan_floor {
            format!(
                ", at least the {} the largest row this node admits needs, set by networking.max_frame_bytes \
                 and networking.max_request_body_bytes",
                self.scan_floor
            )
        } else {
            String::new()
        }
    }

    /// The memory object buffers may hold, across every object executor
    #[must_use]
    pub fn object_budget(&self) -> usize {
        self.object_memory.unwrap_or(DEFAULT_OBJECT_MEMORY)
    }

    /// The memory the units object reads verified may be held in, none unless set or settled at
    /// a node's start (F102, F107)
    #[must_use]
    pub fn object_cache_bytes(&self) -> usize {
        self.object_cache.unwrap_or(0)
    }

    /// Settle the cache of read units a node keeps where `object_cache` names none: an eighth of
    /// `node_memory` on a node that claims devices and runs object executors, and none on any
    /// other, which has no node budget to take a share of or no slice to hold units for
    /// ([F107](../../../docs/src/features/cache-default-share.md))
    ///
    /// A cache that is named, zero included, is left as named.
    ///
    /// # Arguments
    ///
    /// * `claims_devices` - Whether the node claims any device
    pub fn settle_object_cache(&mut self, claims_devices: bool) {
        // one named is the operator's, zero meaning none
        if self.object_cache.is_some() {
            return;
        }
        // an eighth of the node's memory where a slice can hold units, and none anywhere else
        self.object_cache = Some(match self.node_memory {
            Some(node) if claims_devices && !self.object_cpus.is_empty() => node / DEFAULT_CACHE_SHARE,
            _ => 0,
        });
    }

    /// What object work holds of the node's memory: its budget, its cache of read units (F102)
    /// and every executor's ring, or
    /// nothing on a node that runs no object executor
    #[must_use]
    pub fn object_reserved(&self) -> usize {
        if self.object_cpus.is_empty() {
            return 0;
        }
        self.object_budget() + self.object_cache_bytes() + self.object_cpus.len() * OBJECT_IO_MEMORY
    }

    /// Refuse an object budget, a scan budget, or both, that leave the rows nothing of the node's
    /// memory
    ///
    /// # Errors
    ///
    /// Says what object work and scans take of `node_memory`, when they take all of it.
    pub fn check_object_memory(&self) -> Result<(), String> {
        // a node with no budget of its own, or nothing carved out of it, has nothing to share
        let Some(node) = self.node_memory else {
            return Ok(());
        };
        let objects = self.object_reserved();
        let scans = self.scan_budget();
        let reserved = objects.saturating_add(scans);
        if reserved > 0 && reserved >= node {
            // the scan budget's floor named where it set the budget (F135)
            let floor = self.scan_floor_note();
            let lower = if floor.is_empty() {
                "object_memory, object_cache or scan_memory"
            } else {
                "object_memory, object_cache, scan_memory or the largest bundle this node assembles"
            };
            return Err(format!(
                "resources.object_memory, resources.object_cache and the object executors' rings take {objects} bytes \
                 and resources.scan_memory {scans}{floor} of node_memory's {node}, which leaves the rows nothing; lower \
                 {lower}, or raise node_memory"
            ));
        }
        Ok(())
    }

    /// Refuse a node whose floor, what it holds resident before any row, leaves its rows nothing of
    /// the node's memory once object work and scans are carved out of it
    ///
    /// Read once every shard answers and before the object executors start, so their rings are
    /// counted once, in what object work takes. Such a node would find itself past its memory at its
    /// first check with nothing its rows could give back
    /// ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md)).
    ///
    /// # Arguments
    ///
    /// * `resident` - The process's resident bytes at ready
    /// * `rows` - What the node's rows and eviction lists hold at ready, which a restart may have
    ///   read back
    ///
    /// # Errors
    ///
    /// Says what the node holds, what is carved out of `node_memory`, and what to raise it past.
    pub fn check_floor(&self, resident: usize, rows: u64) -> Result<(), String> {
        // a node with no budget of its own judges nothing against its floor
        let Some(node) = self.node_memory else {
            return Ok(());
        };
        // what the node holds that no row does, and what object work and scans will take besides
        let floor = u64::try_from(resident).unwrap_or(u64::MAX).saturating_sub(rows);
        let floor = usize::try_from(floor).unwrap_or(usize::MAX);
        let (objects, scans) = (self.object_reserved(), self.scan_budget());
        let needs = floor.saturating_add(objects).saturating_add(scans);
        if needs >= node {
            // the scan budget's floor named where it set the budget (F135)
            let note = self.scan_floor_note();
            return Err(format!(
                "this node holds {resident} bytes resident at ready, {rows} of them rows, so {floor} before any row; \
                 with object work's {objects} and resources.scan_memory's {scans}{note} that is past node_memory's {node}, \
                 which leaves the rows nothing and the node past its memory for good; raise resources.node_memory \
                 past {needs} with room for the rows"
            ));
        }
        Ok(())
    }

    /// Set the maximum amount of memory to use
    pub fn memory<M: IntoStorageSize>(mut self, memory: M) -> Result<Self, ServerError> {
        self.memory = memory.into_bytes()?;
        Ok(self)
    }

    /// Get the cpuset to run shoal on
    ///
    /// When a core count is set this spreads the shards over distinct physical cores before
    /// it puts two of them on the threads of one core. Both parts of that matter:
    ///
    /// [`CpuSet`] is backed by a [`HashSet`](std::collections::HashSet), whose iteration order
    /// depends on a per process hash seed, so taking cpus straight off it gave a different
    /// core assignment on every start. Runs of the same build were not comparable to each
    /// other, and neither ordering nor pairing was stable enough to reason about.
    ///
    /// Taking them in sorted order alone would fix the churn and keep the worse half of the
    /// problem: cpu `n` and cpu `n + physical_cores` are two threads of one core, so a plain
    /// ascending scan fills both threads of the low cores while the high cores stay idle.
    pub fn cpus(&self) -> Result<CpuSet, ServerError> {
        // standalone reserves nothing beyond cpu 0 itself, which is what every capture ran under
        self.cpus_reserving(&[])
    }

    /// Get the cpuset to run shoal on, keeping off whole physical cores something else owns
    ///
    /// [`Resources::cpus`] with a list of physical core ids removed - both SMT threads of each,
    /// the way `exclude_cores` removes them. This is how a cluster node keeps its shards off the
    /// control thread's core ([F37](../../../docs/src/features/node-identity-control-plane.md)):
    /// cpu 0 alone was never enough, since its sibling thread was always a shard candidate, and
    /// standalone mode has to keep it one because the benchmark layout depends on it.
    ///
    /// # Arguments
    ///
    /// * `reserved` - Physical cores no shard may run on, on top of `exclude_cores`
    pub fn cpus_reserving(&self, reserved: &[usize]) -> Result<CpuSet, ServerError> {
        // get all online cpus
        let online = CpuSet::online()?
            // never run on cpu 0 as that is the coordinator cpu
            .filter(|location| location.cpu != 0)
            // don't run on any excluded cores
            .filter(|location| !self.exclude_cores.contains(&location.core))
            // or on a core reserved for something that is not a shard
            .filter(|location| !reserved.contains(&location.core))
            // or on a cpu object work runs on, one thread at a time so its sibling stays a shard's
            .filter(|location| !self.object_cpus.contains(&location.cpu));
        // hand back everything we may use if no core count was set
        let Some(cores) = self.cores else {
            return Ok(online);
        };
        // sort our candidates into a stable order so the same config picks the same cpus
        let mut candidates = online.into_iter().collect::<Vec<_>>();
        candidates.sort_unstable_by_key(|location| {
            (
                location.numa_node,
                location.package,
                location.core,
                location.cpu,
            )
        });
        // take one cpu from each physical core first
        let mut selected = Vec::with_capacity(cores);
        let mut claimed_cores = HashSet::with_capacity(cores);
        for location in &candidates {
            // stop once we have all the cpus we were asked for
            if selected.len() == cores {
                break;
            }
            // claim this cpu only if nothing else is on its physical core yet
            if claimed_cores.insert(location.core) {
                selected.push(location.clone());
            }
        }
        // only now start doubling up on the sibling threads of cores we already took
        let claimed_cpus = selected
            .iter()
            .map(|location| location.cpu)
            .collect::<HashSet<_>>();
        for location in candidates {
            // stop once we have all the cpus we were asked for
            if selected.len() == cores {
                break;
            }
            // skip any cpu we already claimed in the first pass
            if !claimed_cpus.contains(&location.cpu) {
                selected.push(location);
            }
        }
        Ok(selected.into_iter().collect::<CpuSet>())
    }
}

/// Help serde default interface we should bind to
fn default_interface() -> String {
    "127.0.0.1".to_owned()
}

/// Help serde default interface we should bind to
fn default_port() -> u16 {
    12000
}

/// The default budget a bundle has to complete in
fn default_query_deadline() -> DurationSpec {
    DurationSpec::from(std::time::Duration::from_secs(10))
}

/// Help serde default the largest frame this server will accept
fn default_max_frame_bytes() -> u32 {
    DEFAULT_MAX_FRAME_BYTES
}

/// The default bound on messages queued to one shard before a query to it is shed
fn default_max_queued_queries() -> usize {
    DEFAULT_MAX_QUEUED_QUERIES
}

/// The bound on messages queued to one shard before a query routed to it is shed
///
/// A shard's mesh queue is unbounded, so a shard that falls behind grows it until the process
/// is killed; this is where a client's query is turned away instead, `Shedding` by name, when
/// the shard it would go to already has this many messages waiting
/// ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)). Sixty-four
/// thousand at the frame bound is a few gibibytes of queued queries at most, and nothing a
/// serving shard holds for long.
pub const DEFAULT_MAX_QUEUED_QUERIES: usize = 65_536;

/// The default bound on writes one table on one shard holds waiting to be made durable
fn default_max_pending_writes() -> usize {
    DEFAULT_MAX_PENDING_WRITES
}

/// The default bound on queries one table on one shard holds parked on partition reads
fn default_max_parked_queries() -> usize {
    DEFAULT_MAX_PARKED_QUERIES
}

/// The default bound on answers one client connection holds unwritten before it stops being read
fn default_max_queued_replies() -> usize {
    DEFAULT_MAX_QUEUED_REPLIES
}

/// The bound on writes one table on one shard holds unacknowledged while they wait on the device
///
/// A write leaves the mesh queue the moment it is handled and waits for its fdatasync in the
/// table's pending queue, which the mesh bound never sees; this is where one the device cannot
/// keep up with is shed instead, before it is committed
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
pub const DEFAULT_MAX_PENDING_WRITES: usize = 65_536;

/// The bound on queries one table on one shard holds parked on partition reads
///
/// A query that parks on a read has left the mesh queue too, so a slow read device grew the
/// parked set with nothing counting it; a query that would park past this is shed before it does
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
pub const DEFAULT_MAX_PARKED_QUERIES: usize = 65_536;

/// The bound on answers one client connection holds unwritten before its read relay stops reading
///
/// A client that sends and never reads had every answer held for it until the process was
/// killed; past this many its connection is simply not read until the answers drain, which is
/// what the peer lanes' in-flight bound already did
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)). A count times the
/// frame bound is the byte bound.
pub const DEFAULT_MAX_QUEUED_REPLIES: usize = 8_192;

/// The networking settings for Shoal
///
/// # Invariants
///
/// **Unknown fields are refused.** Every other section of this config already refuses them, and
/// this one is where it matters most: a misspelled `tls:` key under a section that ignored it
/// would produce a server that starts, listens, and serves every query in clear, with nothing
/// anywhere saying so. A typo has to be a startup failure rather than a silent downgrade.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Networking {
    /// The interface to bind too
    #[serde(default = "default_interface")]
    pub interface: String,
    /// The port to bind too
    #[serde(default = "default_port")]
    pub port: u16,
    /// The certificate and key to encrypt client connections with, if this listener should
    ///
    /// Absent means plaintext, which is what every deployment before
    /// [F14](../../../docs/src/features/encryption-in-transit.md) had and what keeps the benchmark
    /// harness comparable against the frozen baseline. The same shape the `auth` section uses:
    /// a server asks for nothing unless a config says otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsServerOptions>,
    /// The largest frame this server will read before it closes the connection that sent it
    ///
    /// A frame's length is used as an allocation size before a byte of its body has arrived, so
    /// without a bound a peer can ask this server to allocate whatever a `u32` can spell. This is
    /// what turns that into a refused connection.
    ///
    /// The client is told this number when it connects, so it can refuse to write a bundle that
    /// would be rejected rather than discovering it as a closed socket.
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: u32,
    /// How long a bundle may take in all before every query still owed in it is answered `Timeout`
    ///
    /// The budget a split query's gather, a forward and a strong read's waits all share, on a
    /// standalone node as on a cluster one; a bundle may name a shorter one of its own and
    /// never a longer one ([F41](../../../docs/src/features/read-consistency.md)). Before this
    /// existed a share that never arrived held its client forever
    /// ([Resolved #33](../../../docs/src/appendix/resolved/gather-expiry.md)).
    #[serde(default = "default_query_deadline")]
    pub query_deadline: DurationSpec,
    /// How many messages may wait on one shard's queue before a query routed to it is shed
    ///
    /// The admission bound on the shard mesh: a client's query bound for a shard whose queue
    /// already holds this many is answered `Shedding` by the shard that accepted it, at once,
    /// and never enqueued. The queue itself stays unbounded, since a send between shards that
    /// blocked would be a deadlock waiting to happen; what this bounds is what clients may put
    /// on it ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)).
    #[serde(default = "default_max_queued_queries")]
    pub max_queued_queries: usize,
    /// How many writes one table on one shard may hold waiting to be made durable
    ///
    /// A write arriving at a table whose pending queue already holds this many is answered
    /// `Shedding` before it is committed, so a device that cannot keep up turns writes away
    /// rather than growing the queue by arrival rate times fsync latency
    /// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)). A cluster
    /// node's writes are bounded by `cluster.replication.pending_bytes` instead.
    #[serde(default = "default_max_pending_writes")]
    pub max_pending_writes: usize,
    /// How many queries one table on one shard may hold parked on partition reads
    ///
    /// A query that would park while this many already are is answered `Shedding` before it
    /// parks; a query already parked in part is never shed, and one answered from memory
    /// never parks ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
    #[serde(default = "default_max_parked_queries")]
    pub max_parked_queries: usize,
    /// How many answers one client connection may hold unwritten before it stops being read
    ///
    /// Nothing is refused: the connection's read relay waits for its write relay to drain, so
    /// a client that stops reading its answers is pushed back on by TCP rather than held for
    /// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
    #[serde(default = "default_max_queued_replies")]
    pub max_queued_replies: usize,
    /// Payload bytes in each data frame of an answer this server streams to a client
    ///
    /// An answer longer than this is written as an opener and data frames of this size, with
    /// every small answer queued on the connection written between two of them, to a client that
    /// asked for streams ([F73](../../../docs/src/features/bodies-across-frames.md)). Absent, it
    /// is [`DEFAULT_STREAM_FRAME_BYTES`], cut to what `max_frame_bytes` leaves after a data
    /// frame's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_frame_bytes: Option<u32>,
    /// The longest bundle this server assembles from a stream
    ///
    /// A bundle longer than `max_frame_bytes` is sent as an opener and data frames by a client
    /// that was granted streams, and assembled here. Absent, it is `max_frame_bytes`, today's
    /// ceiling, since a cluster node cannot take more until item 208 is fixed: one row past a peer
    /// frame is a log entry no append carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_request_body_bytes: Option<u64>,
    /// The bytes every connection of one shard may hold in bundles still being assembled
    ///
    /// A stream reserves its declared length at its opener, and one that would take a shard past
    /// this is answered `Shedding` by name and drained. Absent, it is four bundles at the longest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_assembling_bytes: Option<u64>,
    /// The least a client's connection waits before it sends lost data again (`TCP_RTO_MIN_US`),
    /// until the connection carries an object operation
    ///
    /// An answer is one frame and one segment since the glommio fork's vectored write (F106), and
    /// the kernel probes a lone segment's loss only after two round trips and this minimum: at its
    /// 200 ms, a table read's answer a full link dropped reached its client about that late. A
    /// connection that carries an object operation goes back to the kernel's, since one idle past
    /// a short timeout restarts its window, and an object's answer is bulk
    /// ([Resolved #304](../../../docs/src/appendix/resolved/lone-frame-loss-probe.md)). From 2 ms
    /// to 200 ms; zero leaves the kernel's on every client connection.
    #[serde(default = "cluster::default_rto_min")]
    pub rto_min: DurationSpec,
    /// The congestion control a client's connection runs under once it carries an object
    /// operation (`TCP_CONGESTION`), or null for the host's, which it is unless named
    ///
    /// An object's answers come in bursts with idles between them, and under cubic a connection
    /// idle past its retransmission timeout starts its next burst from a window of ten segments
    /// again; BBR keeps the window it measured. ~~BBR unless named~~ The host's unless named since
    /// [F113](../../../docs/src/features/slow-start-after-idle.md): across hosts BBR resent twenty
    /// times as many segments for a node's gets as cubic did, where a host that keeps every window
    /// through an idle kept the puts' gain with nothing else moved. A node not running as root may
    /// take only what its host loaded and allows, which shoaladm's unit arranges; a host that
    /// refuses it leaves every connection the host's, said once. A connection that carries no
    /// object is never changed, and a client asks for the same on its own end
    /// ([F112](../../../docs/src/features/object-congestion.md)).
    #[serde(default)]
    pub object_congestion: Option<String>,
    /// The most every link but loopback is taken to carry, or none to read each from its interface
    ///
    /// A link is taken at the lesser of this and what its interface reports, and at this where its
    /// interface reports none (`-1`, as a bridge with no port does); unset, an interface that reports
    /// none is taken at [`ASSUMED_LINK_SPEED`]. Bulk's answers leaving by a link take
    /// `levels.bulk.link_share` of its speed together. A cap rather than a stand in, so a speed named
    /// too high never paces Bulk at a share of a speed the link does not have; name the narrowest link
    /// a node's answers cross where it is beyond the node's own, or the truth where an interface
    /// reports more than it carries, as a container's does
    /// ([F147](../../../docs/src/features/scan-link-pace.md),
    /// [F177](../../../docs/src/features/latency-levels-at-a-link.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_speed: Option<LinkSpeed>,
}

/// The payload bytes of a streamed answer's data frames unless a config says otherwise
///
/// The frame X11 chose: the smallest at which one connection's rate and cpu a gibibyte were within
/// a tenth of their best, under kTLS, on the lab's hosts
/// ([X11](../../../docs/src/object-storage/streamed-bodies.md)).
pub const DEFAULT_STREAM_FRAME_BYTES: u32 = 1 << 20;

impl Default for Networking {
    /// Builds a default networking struct
    fn default() -> Self {
        Networking {
            interface: default_interface(),
            port: default_port(),
            tls: None,
            max_frame_bytes: default_max_frame_bytes(),
            query_deadline: default_query_deadline(),
            max_queued_queries: default_max_queued_queries(),
            max_pending_writes: default_max_pending_writes(),
            max_parked_queries: default_max_parked_queries(),
            max_queued_replies: default_max_queued_replies(),
            stream_frame_bytes: None,
            max_request_body_bytes: None,
            max_assembling_bytes: None,
            rto_min: cluster::default_rto_min(),
            object_congestion: None,
            link_speed: None,
        }
    }
}

impl Networking {
    /// Set the interface to bind to
    pub fn interface(mut self, interface: impl Into<String>) -> Self {
        self.interface = interface.into();
        self
    }

    /// Set the most every link but loopback is taken to carry, or read each from its interface (F177)
    ///
    /// # Arguments
    ///
    /// * `speed` - The speed, or `None` to read every link's
    #[must_use]
    pub fn link_speed(mut self, speed: Option<LinkSpeed>) -> Self {
        self.link_speed = speed;
        self
    }

    /// Set how long a bundle may take in all
    ///
    /// # Arguments
    ///
    /// * `deadline` - The budget
    pub fn query_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.query_deadline = DurationSpec::from(deadline);
        self
    }

    /// Set the port to bind to
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set how many messages may wait on one shard's queue before a query to it is shed
    ///
    /// # Arguments
    ///
    /// * `bound` - The bound
    pub fn max_queued_queries(mut self, bound: usize) -> Self {
        self.max_queued_queries = bound;
        self
    }

    /// Set how many writes one table on one shard may hold waiting to be made durable
    ///
    /// # Arguments
    ///
    /// * `bound` - The bound
    pub fn max_pending_writes(mut self, bound: usize) -> Self {
        self.max_pending_writes = bound;
        self
    }

    /// Set how many queries one table on one shard may hold parked on partition reads
    ///
    /// # Arguments
    ///
    /// * `bound` - The bound
    pub fn max_parked_queries(mut self, bound: usize) -> Self {
        self.max_parked_queries = bound;
        self
    }

    /// Set how many answers one client connection may hold unwritten before it stops being read
    ///
    /// # Arguments
    ///
    /// * `bound` - The bound
    pub fn max_queued_replies(mut self, bound: usize) -> Self {
        self.max_queued_replies = bound;
        self
    }

    /// Encrypt client connections to this listener
    ///
    /// # Arguments
    ///
    /// * `cert` - The PEM file holding this server's certificate chain, leaf first
    /// * `key` - The PEM file holding the private key for that chain
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_core::server::conf::Networking;
    ///
    /// let networking = Networking::default().tls("/etc/shoal/server.pem", "/etc/shoal/server.key");
    /// ```
    pub fn tls<C: Into<PathBuf>, K: Into<PathBuf>>(mut self, cert: C, key: K) -> Self {
        self.tls = Some(TlsServerOptions {
            cert: cert.into(),
            key: key.into(),
        });
        self
    }

    /// Set the largest frame this server will accept
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The largest frame to accept
    pub fn max_frame_bytes(mut self, max_frame_bytes: u32) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    /// Set the payload bytes of a streamed answer's data frames
    ///
    /// # Arguments
    ///
    /// * `bytes` - The payload bytes a data frame carries
    pub fn stream_frame_bytes(mut self, bytes: u32) -> Self {
        self.stream_frame_bytes = Some(bytes);
        self
    }

    /// Set the longest bundle this server assembles from a stream
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bound, a power of two no smaller than `max_frame_bytes`
    pub fn max_request_body_bytes(mut self, bytes: u64) -> Self {
        self.max_request_body_bytes = Some(bytes);
        self
    }

    /// Set the bytes one shard's connections may hold in bundles being assembled
    ///
    /// # Arguments
    ///
    /// * `bytes` - The budget
    pub fn max_assembling_bytes(mut self, bytes: u64) -> Self {
        self.max_assembling_bytes = Some(bytes);
        self
    }

    /// The payload bytes of a streamed answer's data frames, as this server writes them
    #[must_use]
    pub fn stream_frame(&self) -> u32 {
        // the configured size, or the default cut to what a frame leaves after a data head
        let room = self
            .max_frame_bytes
            .saturating_sub(stream::DATA_HEAD_LEN as u32);
        self.stream_frame_bytes
            .unwrap_or_else(|| DEFAULT_STREAM_FRAME_BYTES.min(room))
    }

    /// The longest bundle this server assembles from a stream
    #[must_use]
    pub fn request_body_bound(&self) -> u64 {
        // the handshake carries a power of two, so the bound is the largest one not above it
        let bound = self
            .max_request_body_bytes
            .unwrap_or(u64::from(self.max_frame_bytes));
        stream::body_bound(stream::log2_floor(bound))
    }

    /// The bytes one shard's connections may hold in bundles being assembled
    #[must_use]
    pub fn assembling_budget(&self) -> u64 {
        self.max_assembling_bytes
            .unwrap_or_else(|| self.request_body_bound().saturating_mul(4))
    }

    /// Refuse stream settings this build cannot honour, by name
    ///
    /// # Arguments
    ///
    /// * `clustered` - Whether this node is a member of a cluster
    ///
    /// # Errors
    ///
    /// A data frame that does not fit a frame or is smaller than a page, a request body bound that
    /// is not a power of two at least a frame, one past the frame on a cluster node (item 208), or
    /// an assembling budget smaller than one body.
    pub fn validate_streams(&self, clustered: bool) -> Result<(), ServerError> {
        let invalid = |msg: String| Err(ServerError::Shoal(ShoalError::InvalidConfig(msg)));
        // a data frame has to fit a frame with its head, and is never smaller than a page
        if let Some(bytes) = self.stream_frame_bytes {
            let room = self
                .max_frame_bytes
                .saturating_sub(stream::DATA_HEAD_LEN as u32);
            if bytes < stream::MIN_STREAM_FRAME_BYTES || bytes > room {
                return invalid(format!(
                    "networking.stream_frame_bytes is {bytes}; a data frame carries {} to {room} bytes under networking.max_frame_bytes ({})",
                    stream::MIN_STREAM_FRAME_BYTES, self.max_frame_bytes
                ));
            }
        }
        if let Some(bytes) = self.max_request_body_bytes {
            // the handshake can only say a power of two
            if !bytes.is_power_of_two() || bytes < u64::from(self.max_frame_bytes) {
                return invalid(format!(
                    "networking.max_request_body_bytes is {bytes}; it is a power of two no smaller than networking.max_frame_bytes ({})",
                    self.max_frame_bytes
                ));
            }
            // a row past a peer frame is a log entry no append can carry
            if clustered && bytes > u64::from(self.max_frame_bytes) {
                return invalid(format!(
                    "networking.max_request_body_bytes is {bytes}, past networking.max_frame_bytes ({}); a cluster node cannot take a bundle past its frame until item 208 is fixed, since one row past a peer frame is a log entry no append carries",
                    self.max_frame_bytes
                ));
            }
        }
        // a budget smaller than one body would refuse every stream
        if self.assembling_budget() < self.request_body_bound() {
            return invalid(format!(
                "networking.max_assembling_bytes is {}, smaller than one bundle of networking.max_request_body_bytes ({})",
                self.assembling_budget(),
                self.request_body_bound()
            ));
        }
        Ok(())
    }

    /// Build the address to bind too
    pub fn to_addr(&self) -> String {
        format!("{}:{}", self.interface, self.port)
    }
}

/// Refuse a minimum retransmission timeout the kernel would not take, by name
///
/// The kernel takes 2 ms to its own 200 ms, and refuses anything else for every connection
/// (`TCP_RTO_MIN_US`), which would leave each at the 200 ms the setting exists to avoid (item 304).
///
/// # Arguments
///
/// * `name` - The setting, as a config names it
/// * `floor` - Its value; zero leaves the kernel's default
///
/// # Errors
///
/// A value that is not zero and is outside what the kernel takes.
pub fn check_rto_min(name: &str, floor: std::time::Duration) -> Result<(), ServerError> {
    // zero is the kernel's own default, and anything inside its bounds is taken as it is
    let (least, most) = (crate::server::peer::RTO_MIN_FLOOR, crate::server::peer::RTO_MIN_CEILING);
    if floor.is_zero() || (least..=most).contains(&floor) {
        return Ok(());
    }
    Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
        "{name} is {floor:?}; the kernel takes {least:?} to {most:?}, or 0 for its default"
    ))))
}

/// Refuse a congestion control's name no kernel gives one, by the setting's name
/// ([F112](../../../docs/src/features/object-congestion.md))
///
/// # Arguments
///
/// * `name` - The setting, as a config names it
/// * `congestion` - Its value; none leaves the host's
///
/// # Errors
///
/// A name that is not lowercase letters, digits and `_`, at most fifteen of them.
pub fn check_congestion(name: &str, congestion: Option<&str>) -> Result<(), ServerError> {
    // none is the host's own, and a word is asked of the kernel at each connection
    match congestion {
        Some(value) if !crate::shared::sockets::is_congestion_name(value) => {
            Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "{name} is {value:?}; a congestion control is named by lowercase letters, digits and '_', at most {} of them, or null for the host's",
                crate::shared::sockets::CONGESTION_NAME_MAX
            ))))
        }
        _ => Ok(()),
    }
}

/// Help serde default the mechanisms this server accepts
///
/// SCRAM is the only mechanism that can be selected today, so listing it is the only useful
/// default. A deployment that lists nothing and requires authentication refuses every client,
/// which is a legible failure rather than a silently open port.
fn default_mechanisms() -> Vec<AuthMechanism> {
    vec![AuthMechanism::ScramSha256]
}

/// What a config file says about one user
///
/// Two spellings, and the difference between them matters. `password` is derived into a
/// [`StoredCredential`] when the config is read and the password is dropped, which is convenient
/// and puts a password in a file. `scram_sha_256` is the derivation itself, which is what a
/// deployment that does not want a password on disk writes — generate one with
/// `cargo run --example scram_credential`.
///
/// This is two optional fields rather than an enum with two variants, which is what it wants to
/// be. The `config` crate cannot deserialize an externally tagged enum whose variant carries a
/// struct — it reports "does not have variant constructor" for the spelling every YAML example
/// would use — so the shape that reads correctly wins over the shape that models correctly, and
/// [`UserCredential::to_stored`] carries the check the type would otherwise have made impossible.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields)]
pub struct UserCredential {
    /// A password to derive a credential from when this config is read
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// A credential that has already been derived, so no password is on disk
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scram_sha_256: Option<StoredCredential>,
}

impl UserCredential {
    /// Turn this into the credential a server actually checks against
    ///
    /// A derived credential wins over a password when a config names both, since it is the one
    /// that says what the deployment meant to store.
    ///
    /// # Arguments
    ///
    /// * `username` - The name this credential belongs to, for the error if it names nothing
    /// * `iterations` - The number of PBKDF2 rounds to derive a password with
    pub fn to_stored(
        &self,
        username: &str,
        iterations: u32,
    ) -> Result<StoredCredential, ServerError> {
        // a derivation is what the deployment meant to store, so it is preferred over a password
        if let Some(stored) = &self.scram_sha_256 {
            return Ok(stored.clone());
        }
        // otherwise derive the password now, so that nothing past this point holds one
        if let Some(password) = &self.password {
            return Ok(StoredCredential::from_password(password, iterations));
        }
        // a user that named neither is a config that cannot do what it says it does
        Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
            "the user {username} has neither a password nor a derived credential"
        ))))
    }
}

/// The authentication settings for Shoal
///
/// # Invariants
///
/// **The default is off.** A config with no `auth` section produces a server that requires
/// nothing, which is every deployment this database has had. Turning it on refuses every client
/// that has no credentials — including the benchmark harness, which is why the
/// [frozen baseline](../operations/performance-baseline.md) is only comparable against a server
/// with this left alone.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Auth {
    /// Whether a client has to prove who it is before it can send a query
    #[serde(default)]
    pub required: bool,
    /// The mechanisms this server accepts, strongest first
    #[serde(
        default = "default_mechanisms",
        with = "crate::shared::auth::mechanism_names"
    )]
    pub mechanisms: Vec<AuthMechanism>,
    /// The number of PBKDF2 rounds a password in this file is derived with
    #[serde(default = "default_iterations")]
    pub iterations: u32,
    /// The users this server will accept, by name
    #[serde(default)]
    pub users: HashMap<String, UserCredential>,
    /// What each principal may do to each table ([F77](../../../docs/src/features/authorization.md))
    ///
    /// A standalone server holds every principal to these. A cluster holds them to the committed
    /// grants instead, which the bootstrapping node's copy of this seeds once and the `grant` and
    /// `revoke` admin operations change after; a node that joins ignores its own, as it ignores
    /// its own `cluster.admins`. A principal named nowhere here may do nothing, so a server that
    /// requires authentication and grants nothing answers every query `Unauthorized`.
    #[serde(default, skip_serializing_if = "Grants::is_empty")]
    pub grants: Grants,
}

/// Help serde default the number of rounds a password is derived with
fn default_iterations() -> u32 {
    DEFAULT_ITERATIONS
}

impl Default for Auth {
    /// Builds a default auth struct
    ///
    /// This is written out rather than derived because `serde`'s field defaults only fire while a
    /// file is being read. A derived `Default` would hand a builder an empty mechanism list, which
    /// is a server that requires authentication and accepts no way of providing it — the one
    /// configuration that cannot be talked to and does not look wrong.
    fn default() -> Self {
        Auth {
            required: false,
            mechanisms: default_mechanisms(),
            iterations: default_iterations(),
            users: HashMap::default(),
            grants: Grants::default(),
        }
    }
}

impl Auth {
    /// Require every client to prove who it is
    ///
    /// # Arguments
    ///
    /// * `required` - Whether authentication is required
    pub fn required(mut self, required: bool) -> Self {
        self.required = required;
        self
    }

    /// Set the mechanisms this server accepts
    ///
    /// # Arguments
    ///
    /// * `mechanisms` - The mechanisms to accept, strongest first
    pub fn mechanisms(mut self, mechanisms: Vec<AuthMechanism>) -> Self {
        self.mechanisms = mechanisms;
        self
    }

    /// Set the number of PBKDF2 rounds a password in this config is derived with
    ///
    /// # Arguments
    ///
    /// * `iterations` - The number of rounds to derive with
    pub fn iterations(mut self, iterations: u32) -> Self {
        self.iterations = iterations;
        self
    }

    /// Add a user with a password, which is derived when this config is turned into a store
    ///
    /// # Arguments
    ///
    /// * `username` - The name to add
    /// * `password` - The password to derive a credential from
    pub fn user<U: Into<String>, P: Into<String>>(mut self, username: U, password: P) -> Self {
        self.users.insert(
            username.into(),
            UserCredential {
                password: Some(password.into()),
                scram_sha_256: None,
            },
        );
        self
    }

    /// Grant a principal privileges on a table, on top of what this config already grants it
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is granted, by the name it authenticates as
    /// * `table` - The table, by the name the schema spells it, or `*` for every table
    /// * `privileges` - What is granted
    pub fn grant<P: AsRef<str>, T: AsRef<str>>(
        mut self,
        principal: P,
        table: T,
        privileges: Privileges,
    ) -> Self {
        self.grants
            .grant(principal.as_ref(), table.as_ref(), privileges);
        self
    }

    /// Grant a principal privileges on a bucket, on top of what this config already grants it
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is granted, by the name it authenticates as
    /// * `bucket` - The bucket, by its marker's name, or `*` for every bucket
    /// * `privileges` - What is granted
    pub fn grant_bucket<P: AsRef<str>, B: AsRef<str>>(
        mut self,
        principal: P,
        bucket: B,
        privileges: Privileges,
    ) -> Self {
        self.grants.grant_on(
            principal.as_ref(),
            GrantOn::Bucket,
            bucket.as_ref(),
            privileges,
        );
        self
    }

    /// Check every grant in this config names a table or bucket the schema serves, or `*`
    ///
    /// A grant on a misspelled table would otherwise be a grant on nothing, and the principal it
    /// was meant for refused with no word about why, so it refuses the start by name instead. A
    /// grant on a table a bucket generated is refused the same way, naming the bucket to grant on
    /// instead ([F79](../../../docs/src/features/bucket-schema.md)).
    ///
    /// # Arguments
    ///
    /// * `served` - What the schema serves that a grant can name
    ///
    /// # Errors
    ///
    /// The first grant that names nobody, a table or bucket the schema does not serve, or a table
    /// a bucket generated.
    pub fn check_grants(&self, served: &Served<'_>) -> Result<(), ServerError> {
        self.grants
            .check(served)
            .map_err(|error| ServerError::Shoal(ShoalError::InvalidConfig(error.to_string())))
    }

    /// Check this config requires authentication if it names any user
    ///
    /// A server that requires nothing asks no connection to authenticate, a client offering
    /// credentials included, so a user named beside it could never sign in and every connection
    /// would hold every table whatever the grants say. The start is refused by name instead
    /// ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md)).
    /// Grants alone are left alone: they hold nobody on such a server, and a bootstrapping node's
    /// are a cluster's seed whatever it requires ([F77](../../../docs/src/features/authorization.md)).
    ///
    /// # Errors
    ///
    /// Users named while `required` is false, naming every one of them.
    pub fn check_required(&self) -> Result<(), ServerError> {
        // a server that requires authentication, or names nobody to authenticate as, is consistent
        if self.required || self.users.is_empty() {
            return Ok(());
        }
        // name every user, in one order whatever the map's, so the refusal reads the same each time
        let mut users = self.users.keys().map(String::as_str).collect::<Vec<_>>();
        users.sort_unstable();
        Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
            "auth.users names {} but auth.required is false: a server that requires no \
             authentication authenticates nobody, so no connection could sign in as them and every \
             one would hold every table; set auth.required: true, or remove auth.users",
            users.join(", ")
        ))))
    }

    /// Build the store the server checks connections against
    ///
    /// Every password in this config is derived here and is not held past this call, which is the
    /// only reason a `password:` key is an acceptable thing to support at all. That derivation is
    /// the expensive one PBKDF2 exists to be, so this runs once per shard at startup rather than
    /// once per connection.
    ///
    /// # Errors
    ///
    /// Fails if a user in this config named neither a password nor a derived credential.
    pub fn store(&self) -> Result<CredentialStore, ServerError> {
        // derive every user this config named, dropping whatever password it named them with
        let users = self
            .users
            .iter()
            .map(|(name, credential)| {
                Ok((name.clone(), credential.to_stored(name, self.iterations)?))
            })
            .collect::<Result<_, ServerError>>()?;
        Ok(CredentialStore::new(
            users,
            self.mechanisms.clone(),
            self.required,
        ))
    }
}

/// The settings to apply to each storage engine kinds if no specific table settings set
#[derive(Serialize, Deserialize, Clone, Default, Debug)]
pub struct DefaultStorageSettings {
    /// The settings for the filesystem storage engine
    #[serde(default)]
    pub filesystem: FileSystemTableConf,
}

impl DefaultStorageSettings {
    /// Set the filesystem storage settings
    pub fn filesystem(mut self, filesystem: FileSystemTableConf) -> Self {
        self.filesystem = filesystem;
        self
    }
}

/// The different storage engines in Shoal
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum TableSettings {
    /// The filesystem based storage engine config
    FS(FileSystemTableConf),
}

/// Help serde default the longest a shard that never goes idle leaves a staged write unwritten
fn default_flush_interval() -> DurationSpec {
    DurationSpec::from(std::time::Duration::from_millis(1))
}

/// How long a shard whose queue never drains handles messages before it polls its rings, unless set
/// ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
pub const DEFAULT_LOOP_POLL_BUDGET: std::time::Duration = std::time::Duration::from_micros(100);

/// Help serde default how long a shard whose queue never drains handles messages before it polls its rings
fn default_loop_poll_budget() -> Option<DurationSpec> {
    Some(DurationSpec::from(DEFAULT_LOOP_POLL_BUDGET))
}

/// The storage settings for Shoal
///
/// Unknown keys are refused, as a resource setting's are: a misspelled `devices` would otherwise
/// give back a node with no devices and say nothing ([F85](../../../docs/src/features/devices-and-pools.md)).
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Storage {
    /// The default settings to apply to different storage engines
    #[serde(default)]
    pub default: DefaultStorageSettings,
    /// The table specific settings to use
    #[serde(default)]
    pub tables: HashMap<String, TableSettings>,
    /// The longest a shard whose queue never drains leaves a staged intent log write unwritten
    ///
    /// A shard writes out every table's partially filled staging buffer whenever its queue
    /// drains, which batches the writes that arrived together into one DMA write. A shard under
    /// a load that never lets up never drains, so it also writes them out once this long has
    /// passed since it last did; without it a write's answer waited for a lull or a log rotation
    /// ([Resolved #36](../../../docs/src/appendix/resolved/staged-tail-deadline.md)). Zero
    /// writes them out after every message, which gives the batching up.
    #[serde(default = "default_flush_interval")]
    pub flush_interval: DurationSpec,
    /// How long a shard whose queue never drains handles messages before it polls its rings
    ///
    /// A shard's loop takes its next message without suspending while one is held, and the tasks it
    /// hands work to run only once it yields: its intent logs' writes and syncs, which a standalone
    /// write's answer waits on, its connections' relays and its timers. Its own queue's preempt timer is
    /// 100 ms, so in a burst each step of a write's log waited that long, and a Critical write was
    /// answered after every message the loop held. Once this long has passed since the executor last
    /// polled its rings the loop yields between two messages, and the rings are polled before any queue
    /// runs again; [`DEFAULT_LOOP_POLL_BUDGET`] unless set, `null` for the preempt timer alone
    /// ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md)).
    #[serde(default = "default_loop_poll_budget")]
    pub loop_poll_budget: Option<DurationSpec>,
    /// The storage pools this deployment defines, by name
    ///
    /// Cluster policy: read from the bootstrapping node's file and committed by the control group,
    /// and a joining node's copy is ignored, as the replication factor is; a standalone node reads
    /// its own ([S4](../../../docs/src/object-storage/pools-and-devices.md#pools-and-bindings-are-policy),
    /// [F80](../../../docs/src/features/object-wire.md)). A pool's unknown keys are refused.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pools: BTreeMap<String, PoolSpec>,
    /// Which pool each bucket the schema declares stores its objects in, by the bucket's name
    ///
    /// Policy as the pools are. Every declared bucket is bound: there is no default pool.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, BindingSpec>,
    /// Which attached pool each volume set the schema declares stores its volumes in, by the
    /// volume set's name
    ///
    /// Policy as the pools are, and one namespace with `buckets` and `trees`; no schema declares a
    /// volume set until M30 does ([F198](../../../docs/src/features/pool-write-policy.md)).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub volumes: BTreeMap<String, BindingSpec>,
    /// Which attached pool each file tree the schema declares stores its files in, by the tree's
    /// name
    ///
    /// Policy as the pools are; no schema declares a file tree until M36 does
    /// ([F198](../../../docs/src/features/pool-write-policy.md)).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub trees: BTreeMap<String, BindingSpec>,
    /// This node's devices, where a pool's stripe chunks are kept
    ///
    /// A node's own facts and never policy: the node claims each, reports what it claimed, and the
    /// control group commits that into the pool map
    /// ([S4](../../../docs/src/object-storage/pools-and-devices.md#a-device-has-slices),
    /// [F85](../../../docs/src/features/devices-and-pools.md)).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub devices: Vec<DeviceSpec>,
    /// How this node's object operations wait and what they hold, when it coordinates them
    /// ([F86](../../../docs/src/features/replicated-pools.md))
    #[serde(default)]
    pub object_timings: ObjectTimings,
}

/// How a node's object operations wait, and what each holds at once
///
/// A node's own, never policy: each node coordinates the operations its clients send it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ObjectTimings {
    /// How long a stage is left to its stager before the holder's node asks its row to decide it
    ///
    /// A stager that died before proposing leaves its stage undecided; past this, the row is read
    /// and the stage applied, discarded, or excluded by a no-op committed first
    /// ([S7](../../../docs/src/object-storage/write-path.md#the-preferred-direction-step-by-step)).
    #[serde(default = "default_decide_after")]
    pub decide_after: DurationSpec,
    /// How long a small write's writer waits for every holder to fold its bytes before it clears
    /// them from the row with the `k + f` that did
    #[serde(default = "default_clear_wait")]
    pub clear_wait: DurationSpec,
    /// How long a stripe's other holders are waited for once `k + f` hold it, before they are
    /// named missed
    #[serde(default = "default_straggler_wait")]
    pub straggler_wait: DurationSpec,
    /// How many of a put's stripes may await their holders' answers at once
    #[serde(default = "default_inflight_stripes")]
    pub inflight_stripes: usize,
    /// The most bytes one read of an object answers; a longer range is asked for again from where
    /// it stopped
    #[serde(
        default = "default_max_read",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub max_read: usize,
    /// The frames of a put's bytes a connection reads ahead of what its holders have taken
    #[serde(default = "default_put_window_frames")]
    pub put_window_frames: usize,
    /// Whether this node's shards rebuild what the missed record of every stripe group they lead
    /// names; on unless set off, which only a test of a stale holder wants (F88)
    #[serde(default = "default_recovery")]
    pub recovery: bool,
    /// How often a shard reads its led groups' missed records for work
    #[serde(default = "default_recovery_poll")]
    pub recovery_poll: DurationSpec,
    /// How many rebuilds a shard runs at once
    #[serde(default = "default_recovery_inflight")]
    pub recovery_inflight: usize,
    /// How many placement group moves a shard runs at once (F88)
    #[serde(default = "default_moves_inflight")]
    pub moves_inflight: usize,
    /// Whether this node's shards scrub the placement groups of every stripe group they lead, on
    /// the schedule each pool commits; on unless set off (F89)
    #[serde(default = "default_scrub")]
    pub scrub: bool,
    /// How often a shard reads its led groups' scrub cursors for a pass to begin or go on
    #[serde(default = "default_scrub_poll")]
    pub scrub_poll: DurationSpec,
    /// How many tablet groups' passes a shard scrubs at once, one placement group each at a time
    #[serde(default = "default_scrub_inflight")]
    pub scrub_inflight: usize,
    /// Whether this node's shards reclaim what nothing refers to: a retired object's stripes, a
    /// floor's, a moved group's old holders; on unless set off (M20)
    #[serde(default = "default_reclaim")]
    pub reclaim: bool,
    /// How often a shard walks the object entries of the groups it leads for what to reclaim
    #[serde(default = "default_reclaim_poll")]
    pub reclaim_poll: DurationSpec,
    /// How long a retired object's chunks are kept for a reader that began before its replace or
    /// delete, on the reclaimer's own clock: a grace and never a permission, since the committed
    /// retirement is what allows it ([S10](../../../docs/src/object-storage/recovery.md#reclamation))
    #[serde(default = "default_reclaim_grace")]
    pub reclaim_grace: DurationSpec,
    /// On a pool of copies on disks, how many more reads its local copy's queue holds than another
    /// holder's before a read this node coordinates goes to that holder; four unless set, and
    /// `null` reads the local copy first whatever its queue
    ///
    /// A read moved off its local disk crosses a link that a local read does not. On the lab's disk
    /// leg, once F96 had made each object's file its class, a choice by queue alone - a margin of
    /// zero - filled a link and was slower. A margin of four moved few reads, changed no rate and
    /// shortened the tail of large reads at depth ([F101](../../../docs/src/features/disk-read-margin.md))
    #[serde(default = "default_disk_read_margin")]
    pub disk_read_margin: Option<u32>,
}

/// A read of a pool of copies on disks leaves its local copy for a queue shorter by more than four
/// reads, the user's choice of 2026-10-21 with F101's figures
fn default_disk_read_margin() -> Option<u32> {
    Some(4)
}

/// Reclamation on, as M20 asks: bytes nothing refers to come back
fn default_reclaim() -> bool {
    true
}

/// A walk of the object entries a minute
fn default_reclaim_poll() -> DurationSpec {
    DurationSpec(std::time::Duration::from_secs(60))
}

/// Five minutes for a reader of a replaced or deleted object, as F46 gives a retired table copy
fn default_reclaim_grace() -> DurationSpec {
    DurationSpec(std::time::Duration::from_secs(300))
}

/// Scrubs on, as R18 asks: a scrub that is off finds nothing (F89)
fn default_scrub() -> bool {
    true
}

/// A second between reads of the scrub cursors
fn default_scrub_poll() -> DurationSpec {
    DurationSpec(std::time::Duration::from_secs(1))
}

/// Two passes a shard at once
fn default_scrub_inflight() -> usize {
    2
}

/// Sixteen moves a shard at once
fn default_moves_inflight() -> usize {
    16
}

/// A node rebuilds what its groups' records name
fn default_recovery() -> bool {
    true
}

/// A shard reads its records for work every half second
fn default_recovery_poll() -> DurationSpec {
    DurationSpec(std::time::Duration::from_millis(500))
}

/// Four rebuilds a shard at once
fn default_recovery_inflight() -> usize {
    4
}

/// A stage is left to its stager for thirty seconds
fn default_decide_after() -> DurationSpec {
    DurationSpec(std::time::Duration::from_secs(30))
}

/// A small write's holders are waited for two seconds
fn default_clear_wait() -> DurationSpec {
    DurationSpec(std::time::Duration::from_secs(2))
}

/// A stripe's slower holders are waited for a fifth of a second once enough hold it
fn default_straggler_wait() -> DurationSpec {
    DurationSpec(std::time::Duration::from_millis(200))
}

/// Two stripes of a put await their holders at once
fn default_inflight_stripes() -> usize {
    2
}

/// A read answers 4 MiB at most: X11's window of four frames
fn default_max_read() -> usize {
    4 << 20
}

/// A put's connection reads four frames ahead: X11's window
fn default_put_window_frames() -> usize {
    4
}

impl Default for ObjectTimings {
    /// Every wait and bound at its default
    fn default() -> Self {
        ObjectTimings {
            decide_after: default_decide_after(),
            clear_wait: default_clear_wait(),
            straggler_wait: default_straggler_wait(),
            inflight_stripes: default_inflight_stripes(),
            max_read: default_max_read(),
            put_window_frames: default_put_window_frames(),
            recovery: default_recovery(),
            recovery_poll: default_recovery_poll(),
            recovery_inflight: default_recovery_inflight(),
            moves_inflight: default_moves_inflight(),
            scrub: default_scrub(),
            scrub_poll: default_scrub_poll(),
            scrub_inflight: default_scrub_inflight(),
            reclaim: default_reclaim(),
            reclaim_poll: default_reclaim_poll(),
            reclaim_grace: default_reclaim_grace(),
            disk_read_margin: default_disk_read_margin(),
        }
    }
}

impl Default for Storage {
    /// The storage settings with nothing configured
    fn default() -> Self {
        Storage {
            default: DefaultStorageSettings::default(),
            tables: HashMap::default(),
            flush_interval: default_flush_interval(),
            loop_poll_budget: default_loop_poll_budget(),
            pools: BTreeMap::new(),
            buckets: BTreeMap::new(),
            volumes: BTreeMap::new(),
            trees: BTreeMap::new(),
            devices: Vec::new(),
            object_timings: ObjectTimings::default(),
        }
    }
}

impl Storage {
    /// Set the longest a shard that never goes idle leaves a staged write unwritten
    ///
    /// # Arguments
    ///
    /// * `interval` - The bound
    pub fn flush_interval(mut self, interval: std::time::Duration) -> Self {
        self.flush_interval = DurationSpec::from(interval);
        self
    }

    /// Set how long a shard whose queue never drains handles messages before it polls its rings, or none
    /// ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget, or `None` for the loop's queue's preempt timer alone
    #[must_use]
    pub fn loop_poll_budget(mut self, budget: Option<std::time::Duration>) -> Self {
        self.loop_poll_budget = budget.map(DurationSpec::from);
        self
    }

    /// How long a shard whose queue never drains handles messages before it polls its rings, if it
    /// keeps a clock of its own ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
    #[must_use]
    pub fn loop_poll_budget_duration(&self) -> Option<std::time::Duration> {
        // the written form unwrapped
        self.loop_poll_budget.map(|budget| budget.0)
    }

    /// Refuse a storage setting no node can serve by
    ///
    /// # Errors
    ///
    /// When the loop's poll budget is nothing, which would poll a shard's rings between every two messages.
    pub fn check(&self) -> Result<(), String> {
        // a budget of nothing polls the rings after every message; null is how to say the loop yields at its
        // queue's timer alone (Resolved #547)
        if self.loop_poll_budget.is_some_and(|budget| budget.0.is_zero()) {
            return Err(
                "storage.loop_poll_budget is 0us, which would poll a shard's rings between every two messages; set \
                 it above nothing, 100us unless set, or null for a shard's loop yielding at its queue's timer alone"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Set the default storage settings
    pub fn default_settings(mut self, default: DefaultStorageSettings) -> Self {
        self.default = default;
        self
    }

    /// Add table-specific settings
    pub fn table(mut self, name: impl Into<String>, settings: TableSettings) -> Self {
        self.tables.insert(name.into(), settings);
        self
    }

    /// Set all table-specific settings
    pub fn tables(mut self, tables: HashMap<String, TableSettings>) -> Self {
        self.tables = tables;
        self
    }

    /// Define a storage pool
    ///
    /// # Arguments
    ///
    /// * `name` - The pool's name
    /// * `pool` - What it is
    #[must_use]
    pub fn pool(mut self, name: impl Into<String>, pool: PoolSpec) -> Self {
        self.pools.insert(name.into(), pool);
        self
    }

    /// Bind a bucket to a pool
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket's name, its marker's
    /// * `pool` - The pool's name
    #[must_use]
    pub fn bind(mut self, bucket: impl Into<String>, pool: impl Into<String>) -> Self {
        self.buckets
            .insert(bucket.into(), BindingSpec { pool: pool.into() });
        self
    }

    /// Bind a volume set to a pool, which is to be attached
    /// ([F198](../../../docs/src/features/pool-write-policy.md))
    ///
    /// # Arguments
    ///
    /// * `volumes` - The volume set's name, its marker's
    /// * `pool` - The pool's name
    #[must_use]
    pub fn bind_volumes(mut self, volumes: impl Into<String>, pool: impl Into<String>) -> Self {
        self.volumes
            .insert(volumes.into(), BindingSpec { pool: pool.into() });
        self
    }

    /// Bind a file tree to a pool, which is to be attached
    /// ([F198](../../../docs/src/features/pool-write-policy.md))
    ///
    /// # Arguments
    ///
    /// * `tree` - The tree's name, its marker's
    /// * `pool` - The pool's name
    #[must_use]
    pub fn bind_tree(mut self, tree: impl Into<String>, pool: impl Into<String>) -> Self {
        self.trees
            .insert(tree.into(), BindingSpec { pool: pool.into() });
        self
    }

    /// Add a device
    ///
    /// # Arguments
    ///
    /// * `device` - The device
    #[must_use]
    pub fn device(mut self, device: DeviceSpec) -> Self {
        self.devices.push(device);
        self
    }

    /// The pools and bindings this file defines, as one deployment's policy
    #[must_use]
    pub fn objects(&self) -> PoolsConf {
        PoolsConf {
            pools: self.pools.clone(),
            buckets: self.buckets.clone(),
            volumes: self.volumes.clone(),
            trees: self.trees.clone(),
        }
    }

    /// Check the pools and bindings this file defines against what a schema declares
    ///
    /// Every pool's facts are ones a pool can have, every declared bucket is bound to a pool that
    /// is defined, and every binding names a declared bucket; and no pool's inline threshold is
    /// past the longest stream the node assembles, so a put past a threshold is always refused as
    /// too large for its pool and never as too large for the connection.
    ///
    /// # Arguments
    ///
    /// * `served` - What the schema declares
    /// * `assembled` - The longest body a connection's stream may declare
    ///
    /// # Errors
    ///
    /// The first thing that cannot be served, by name.
    pub fn check_objects(&self, served: &Served<'_>, assembled: u64) -> Result<(), ServerError> {
        // the pools and bindings on their own
        self.objects()
            .check(served)
            .map_err(|error| ServerError::Shoal(ShoalError::InvalidConfig(error.to_string())))?;
        // and against the stream a put's bytes arrive in, every pool's warnings named as it starts
        for (name, pool) in &self.pools {
            for warning in pool.warnings() {
                tracing::event!(tracing::Level::WARN, pool = %name, msg = %warning);
            }
            if pool.inline_threshold() > assembled {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "storage pool {name}: its inline threshold of {} bytes is past the {assembled} \
                     bytes a connection's stream assembles (networking.max_request_body_bytes)",
                    pool.inline_threshold()
                ))));
            }
        }
        Ok(())
    }

    /// Every distinct root this configuration writes under, the primary first
    ///
    /// The primary is the default settings' latency path, where the marker, the hosting file
    /// and the rehome manifest live; after it, in a stable order, every other path the
    /// default's throughput writer or any table's own settings name. Each of them is locked
    /// and carries a mirror of the marker, so a directory borrowed from another server is
    /// refused before a shard opens it
    /// ([Resolved #43](../../../docs/src/appendix/resolved/marker-every-root.md)).
    #[must_use]
    pub fn roots(&self) -> Vec<PathBuf> {
        // the primary, which is what everything before this used alone
        let primary = self.default.filesystem.latency_sensitive.path.clone();
        let mut roots = vec![primary];
        // every other path, each once, in a stable order so the locks are taken the same way
        // by every start
        let mut others: Vec<PathBuf> = std::iter::once(&self.default.filesystem)
            .chain(self.tables.values().map(|settings| match settings {
                TableSettings::FS(filesystem) => filesystem,
            }))
            .flat_map(|filesystem| {
                [
                    filesystem.latency_sensitive.path.clone(),
                    filesystem.throughput_sensitive.path.clone(),
                ]
            })
            .filter(|path| !roots.contains(path))
            .collect();
        others.sort();
        others.dedup();
        roots.extend(others);
        roots
    }

    /// The first pair of roots where one is inside the other, if any is
    ///
    /// A root inside another holds the outer one's files, or the outer one holds its directory,
    /// and either way one of them is somebody's data the claim refuses
    /// ([Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md)), so
    /// a configuration that nests them is refused by name before anything is claimed.
    #[must_use]
    pub fn nested_roots(&self) -> Option<(PathBuf, PathBuf)> {
        // every ordered pair of distinct roots, checked component by component
        let roots = self.roots();
        for outer in &roots {
            for inner in &roots {
                if outer != inner && inner.starts_with(outer) {
                    return Some((outer.clone(), inner.clone()));
                }
            }
        }
        None
    }

    /// A table's storage settings by name: its own, or the default's
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name, as `storage.tables` is keyed
    #[must_use]
    pub fn settings_of(&self, table: &str) -> &FileSystemTableConf {
        // the table's own settings if the configuration names it, else the default
        match self.tables.get(table) {
            Some(TableSettings::FS(settings)) => settings,
            None => &self.default.filesystem,
        }
    }

    /// Every root in the claim's order, each with what this node writes under it
    ///
    /// The primary holds the node's own files; a root is a latency root when the default or a
    /// table names it as its latency path, and a throughput root when one names it as its
    /// throughput path ([F82](../../../docs/src/features/root-capacity.md)). The default's
    /// throughput path is claimed whether or not a table uses it, so it is listed the same way.
    #[must_use]
    pub fn root_uses(&self) -> Vec<(PathBuf, Vec<RootUse>)> {
        // every filesystem setting a table can write under: the default's, then each table's own
        let settings: Vec<&FileSystemTableConf> = std::iter::once(&self.default.filesystem)
            .chain(self.tables.values().map(|settings| match settings {
                TableSettings::FS(filesystem) => filesystem,
            }))
            .collect();
        let primary = &self.default.filesystem.latency_sensitive.path;
        self.roots()
            .into_iter()
            .map(|root| {
                // what writes under this root, in a fixed order
                let mut uses = Vec::with_capacity(3);
                if &root == primary {
                    uses.push(RootUse::Primary);
                }
                if settings.iter().any(|fs| fs.latency_sensitive.path == root) {
                    uses.push(RootUse::Latency);
                }
                if settings
                    .iter()
                    .any(|fs| fs.throughput_sensitive.path == root)
                {
                    uses.push(RootUse::Throughput);
                }
                (root, uses)
            })
            .collect()
    }

    /// Every root that names the media of the device under it, with the media it names, the default's
    /// and each table's own, a root named twice listed twice
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[must_use]
    pub fn named_media(&self) -> Vec<(PathBuf, crate::shared::pools::Media)> {
        // every filesystem setting a table can write under: the default's, then each table's own
        let settings = std::iter::once(&self.default.filesystem).chain(self.tables.values().map(|settings| match settings {
            TableSettings::FS(filesystem) => filesystem,
        }));
        // each of its two roots that names one
        settings
            .flat_map(|fs| {
                [
                    fs.latency_sensitive.media.map(|media| (fs.latency_sensitive.path.clone(), media)),
                    fs.throughput_sensitive.media.map(|media| (fs.throughput_sensitive.path.clone(), media)),
                ]
            })
            .flatten()
            .collect()
    }

    /// The roots a snapshot of one table is received into and installed under, with their uses
    ///
    /// A stream is assembled under the primary; a persistent table's install copies its records
    /// into the table's archives and settles its map beside its intent logs, so its own latency
    /// and throughput roots are written too. A volatile table installs into memory, and only the
    /// primary is written. A root two of them share is listed once with both uses.
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name, as `storage.tables` is keyed
    /// * `volatile` - Whether the table keeps its rows in memory alone
    #[must_use]
    pub fn install_roots(&self, table: &str, volatile: bool) -> Vec<(PathBuf, Vec<RootUse>)> {
        // the partial always lands under the primary
        let mut roots = vec![(
            self.default.filesystem.latency_sensitive.path.clone(),
            vec![RootUse::Primary],
        )];
        if volatile {
            return roots;
        }
        // then the table's own pair, each merged into a root already listed
        let settings = self.settings_of(table);
        for (path, root_use) in [
            (&settings.latency_sensitive.path, RootUse::Latency),
            (&settings.throughput_sensitive.path, RootUse::Throughput),
        ] {
            match roots.iter_mut().find(|(root, _)| root == path) {
                Some((_, uses)) => uses.push(root_use),
                None => roots.push((path.clone(), vec![root_use])),
            }
        }
        roots
    }
}

/// The different levels to log tracing info at
#[derive(Serialize, Deserialize, Clone, Default, Debug)]
pub enum TraceLevel {
    /// Log everything include high verbosity low priority info
    Trace,
    /// Log low priority debug infomation and up
    Debug,
    /// Log standard priority information and up
    #[default]
    Info,
    /// Log only warning and Errors
    Warn,
    /// Log only errors
    Error,
    /// Do not log anything
    Off,
}

impl TraceLevel {
    /// Convert this [`TraceLevels`] to a [`LevelFilter`]
    pub fn to_filter(&self) -> LevelFilter {
        match self {
            TraceLevel::Trace => LevelFilter::TRACE,
            TraceLevel::Debug => LevelFilter::DEBUG,
            TraceLevel::Info => LevelFilter::INFO,
            TraceLevel::Warn => LevelFilter::WARN,
            TraceLevel::Error => LevelFilter::ERROR,
            TraceLevel::Off => LevelFilter::OFF,
        }
    }
}

/// The path an OTLP over HTTP collector accepts spans on
///
/// Named so that [`Tracing::metrics_sink`] can recognize a trace endpoint and rewrite it, rather
/// than asking a config to repeat the same host and port twice.
const TRACES_PATH: &str = "/v1/traces";

/// The path an OTLP over HTTP collector accepts metrics on
const METRICS_PATH: &str = "/v1/metrics";

/// The settings for an OTLP trace sink
///
/// Spans are exported as protobuf over HTTP, which is what port 4318 on a collector speaks.
/// There is no gRPC exporter, and never has been, despite what [`RemoteTracing::Grpc`] is called.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields)]
pub struct OtlpTracing {
    /// The full URL to POST spans to, including the `/v1/traces` path
    pub endpoint: String,
    /// Any extra headers to send with every export
    ///
    /// A multi tenant collector reads the tenant out of a header rather than out of the payload,
    /// so this is where `X-Scope-OrgID` belongs. A tenant compiled into the binary is how spans
    /// end up somewhere nobody queries.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// How long a single export may take before it is abandoned, in seconds
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// How often the batch processor ships whatever it has, in milliseconds
    ///
    /// The SDK default is five seconds, which is longer than a short run lives. Anything not
    /// shipped by then leaves only on shutdown.
    #[serde(default)]
    pub batch_delay_ms: Option<u64>,
    /// How many spans may be queued before new ones are dropped
    #[serde(default)]
    pub max_queue_size: Option<usize>,
    /// What fraction of traces to export, between 0.0 and 1.0
    ///
    /// `None` exports every trace, which is what a short run wants. A workload driving millions of
    /// queries wants a small fraction of them instead, because the queue above is finite and a
    /// sink that cannot keep up drops spans rather than choosing which ones to keep.
    ///
    /// **This is the collector's knob, not the cost knob.** A sampler decides after `tracing` has
    /// already built the span, so it bounds what is exported and not what is spent building it.
    /// [`Tracing::level`] is what bounds the latter.
    #[serde(default)]
    pub sample_ratio: Option<f64>,
}

impl OtlpTracing {
    /// Creates a new OTLP trace sink pointed at an endpoint
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The full URL to POST spans to, including the `/v1/traces` path
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_core::server::conf::OtlpTracing;
    ///
    /// OtlpTracing::new("http://127.0.0.1:4318/v1/traces")
    ///     .header("X-Scope-OrgID", "Shoal");
    /// ```
    pub fn new<E: Into<String>>(endpoint: E) -> Self {
        OtlpTracing {
            endpoint: endpoint.into(),
            headers: HashMap::default(),
            timeout_secs: None,
            batch_delay_ms: None,
            max_queue_size: None,
            sample_ratio: None,
        }
    }

    /// Add a header to send with every export
    ///
    /// # Arguments
    ///
    /// * `key` - The header name to set
    /// * `value` - The value to set it to
    pub fn header<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        // add this header to the ones we already have
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Set how long a single export may take before it is abandoned
    ///
    /// # Arguments
    ///
    /// * `secs` - The timeout in seconds
    pub fn timeout_secs(mut self, secs: u64) -> Self {
        self.timeout_secs = Some(secs);
        self
    }

    /// Set how often the batch processor ships whatever it has
    ///
    /// # Arguments
    ///
    /// * `millis` - The delay between exports in milliseconds
    pub fn batch_delay_ms(mut self, millis: u64) -> Self {
        self.batch_delay_ms = Some(millis);
        self
    }

    /// Set how many spans may be queued before new ones are dropped
    ///
    /// # Arguments
    ///
    /// * `size` - The maximum number of queued spans
    pub fn max_queue_size(mut self, size: usize) -> Self {
        self.max_queue_size = Some(size);
        self
    }

    /// Set what fraction of traces to export
    ///
    /// # Arguments
    ///
    /// * `ratio` - The fraction to export, between 0.0 and 1.0
    pub fn sample_ratio(mut self, ratio: f64) -> Self {
        self.sample_ratio = Some(ratio);
        self
    }
}

/// The settings for an OTLP metrics sink
///
/// Metrics are exported as protobuf over HTTP, to the same collector port spans go to and a
/// different path. Nothing in `shoal-core` builds this pipeline — the type lives here because the
/// configuration does, and the process that has metrics worth shipping owns the exporter.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields)]
pub struct OtlpMetrics {
    /// The full URL to POST metrics to, including the `/v1/metrics` path
    pub endpoint: String,
    /// Any extra headers to send with every export
    ///
    /// The same tenancy rule [`OtlpTracing::headers`] describes applies here.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// How often to ship whatever has been recorded, in seconds
    #[serde(default)]
    pub interval_secs: Option<u64>,
    /// How long a single export may take before it is abandoned, in seconds
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

impl OtlpMetrics {
    /// Creates a new OTLP metrics sink pointed at an endpoint
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The full URL to POST metrics to, including the `/v1/metrics` path
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_core::server::conf::OtlpMetrics;
    ///
    /// OtlpMetrics::new("http://127.0.0.1:4318/v1/metrics").interval_secs(10);
    /// ```
    pub fn new<E: Into<String>>(endpoint: E) -> Self {
        OtlpMetrics {
            endpoint: endpoint.into(),
            headers: HashMap::default(),
            interval_secs: None,
            timeout_secs: None,
        }
    }

    /// Add a header to send with every export
    ///
    /// # Arguments
    ///
    /// * `key` - The header name to set
    /// * `value` - The value to set it to
    pub fn header<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        // add this header to the ones we already have
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Set how often to ship whatever has been recorded
    ///
    /// # Arguments
    ///
    /// * `secs` - The interval between exports in seconds
    pub fn interval_secs(mut self, secs: u64) -> Self {
        self.interval_secs = Some(secs);
        self
    }

    /// Set how long a single export may take before it is abandoned
    ///
    /// # Arguments
    ///
    /// * `secs` - The timeout in seconds
    pub fn timeout_secs(mut self, secs: u64) -> Self {
        self.timeout_secs = Some(secs);
        self
    }
}

/// The settings for different remote tracing sinks (not stdout)
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum RemoteTracing {
    /// The settings for an OTLP over HTTP tracing sink
    Otlp(OtlpTracing),
    /// The old name for an OTLP over HTTP sink, carrying just an endpoint
    ///
    /// This never spoke gRPC. It is kept so a config written against the old name still parses,
    /// and it resolves to the same exporter [`RemoteTracing::Otlp`] does.
    Grpc(String),
}

impl RemoteTracing {
    /// Get the OTLP settings this sink resolves to
    ///
    /// The deprecated `Grpc` spelling carries an endpoint and nothing else, so it widens into a
    /// default [`OtlpTracing`] rather than being handled separately everywhere.
    pub fn otlp(&self) -> OtlpTracing {
        match self {
            // already the right shape
            RemoteTracing::Otlp(otlp) => otlp.clone(),
            // widen the endpoint only spelling into the full settings
            RemoteTracing::Grpc(endpoint) => OtlpTracing::new(endpoint),
        }
    }
}

/// The tracing settings for Shoal
#[derive(Serialize, Deserialize, Clone, Default, Debug)]
pub struct Tracing {
    /// The level to log traces at
    #[serde(default)]
    pub level: TraceLevel,
    /// The settings for sending traces to a remote sink
    pub remote: Option<RemoteTracing>,
    /// The settings for sending metrics to a remote sink
    ///
    /// Left unset when [`Tracing::remote`] names a sink, [`Tracing::metrics_sink`] derives one
    /// from it, because a collector almost always takes both on the same host and port.
    #[serde(default)]
    pub metrics: Option<OtlpMetrics>,
}

impl Tracing {
    /// Set the trace level
    pub fn level(mut self, level: TraceLevel) -> Self {
        self.level = level;
        self
    }

    /// Set the remote tracing sink
    pub fn remote(mut self, remote: RemoteTracing) -> Self {
        self.remote = Some(remote);
        self
    }

    /// Set an OTLP over HTTP remote tracing sink
    ///
    /// # Arguments
    ///
    /// * `otlp` - The OTLP settings to export with
    pub fn otlp(mut self, otlp: OtlpTracing) -> Self {
        self.remote = Some(RemoteTracing::Otlp(otlp));
        self
    }

    /// Set an OTLP over HTTP remote tracing sink from an endpoint alone
    ///
    /// This is the old spelling and is kept for callers that already use it. It exports over
    /// HTTP, not gRPC.
    pub fn grpc(mut self, endpoint: impl Into<String>) -> Self {
        self.remote = Some(RemoteTracing::Otlp(OtlpTracing::new(endpoint)));
        self
    }

    /// Set an OTLP over HTTP metrics sink
    ///
    /// # Arguments
    ///
    /// * `metrics` - The OTLP metrics settings to export with
    pub fn metrics(mut self, metrics: OtlpMetrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Get the metrics sink these settings resolve to
    ///
    /// An explicit [`Tracing::metrics`] wins. Failing that, a trace sink implies one on the same
    /// collector: the two paths differ only in their last segment, and a config naming one endpoint
    /// twice is a config with two places to forget to change. Returns `None` when neither is set,
    /// which is what leaves the pipeline uninstalled.
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_core::server::conf::Tracing;
    ///
    /// let derived = Tracing::default().grpc("http://127.0.0.1:4318/v1/traces");
    /// assert_eq!(
    ///     derived.metrics_sink().unwrap().endpoint,
    ///     "http://127.0.0.1:4318/v1/metrics",
    /// );
    /// // and nothing configured stays nothing configured
    /// assert!(Tracing::default().metrics_sink().is_none());
    /// ```
    pub fn metrics_sink(&self) -> Option<OtlpMetrics> {
        // an explicit sink is the one that was asked for
        if let Some(metrics) = &self.metrics {
            return Some(metrics.clone());
        }
        // otherwise derive one from the trace sink, keeping its headers so a tenant carries over
        let otlp = self.remote.as_ref()?.otlp();
        let endpoint = match otlp.endpoint.strip_suffix(TRACES_PATH) {
            // the usual shape, so swap the path a collector serves spans on for the metrics one
            Some(base) => format!("{base}{METRICS_PATH}"),
            // an endpoint that does not end in the path we expect is not one to rewrite blindly
            None => return None,
        };
        Some(OtlpMetrics {
            endpoint,
            headers: otlp.headers.clone(),
            interval_secs: None,
            timeout_secs: otlp.timeout_secs,
        })
    }
}

/// How many scan pages one shard reads at once when the config says nothing
pub const DEFAULT_SCAN_PAGES: usize = 2;

/// What every shard's Bulk scans read of one rotational device a second together when the config
/// names no ceiling: F119's 100 MiB, near X9's 100 MiB/s, its share of busy time holding a disk's
/// scans far under it ([F119](../../../docs/src/features/scan-pacing.md), O208)
///
/// ~~A solid state device's was 256 MiB (O208)~~: since
/// [F175](../../../docs/src/features/latency-levels-at-a-device.md) a solid state device has no ceiling, its
/// Bulk reads gated by the levels above them, and this is a rotational device's alone (Q63).
pub const HDD_SCAN_CEILING: u64 = 100 << 20;

/// What a rotational device's Bulk scans read of it a second while a Standard or Critical read is in
/// flight on it, when the config says nothing (F119); a rotational device's alone since F175
pub const DEFAULT_SCAN_TRICKLE: u64 = 2 << 20;

/// Bulk's floor of one device's busy time a second, every shard's scans together, when the config says
/// nothing: X18's 75 ms, about 32 MiB a second of a 970 EVO, 115 of an Optane and under one of a disk
/// ([F128](../../../docs/src/features/device-time-pace.md)); a rotational device's pace always, and a solid
/// state device's only while its gate is shut (F175)
pub const DEFAULT_SCAN_DEVICE_TIME: std::time::Duration = std::time::Duration::from_millis(75);

/// How long a solid state device stays shut to Bulk past the last Standard or Critical I/O in flight on
/// it, when the config says nothing: 5 ms, which held W7's budget on europa's Optane and the lab's 970
/// EVOs alike, where every hold of 2 ms or less broke it on a 970 EVO
/// ([X43](../../../docs/src/future-work/scans/latency-levels-priced.md#leg-2-a-device-the-gate-by-hold-and-depth),
/// Q63, F175)
pub const DEFAULT_BULK_HOLD: std::time::Duration = std::time::Duration::from_millis(5);

/// How long a scan's answer may wait with none of it taken by its client before its node ends the
/// connection, when the config says nothing
/// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md)): far past what a
/// frame takes at any link's share among many connections, so only a client that has stopped reading
/// meets it
pub const DEFAULT_SCAN_STALL_AFTER: std::time::Duration = std::time::Duration::from_secs(30);

/// How long past its shard's last io poll a scan's step ends its poll when the config says nothing:
/// the scan queue's 100 µs goal less the longest item a scan runs between two steps, a client page's
/// cut at 60 µs, so a get that arrives during a scan's poll waits for it no longer than the goal
/// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
pub const DEFAULT_SCAN_POLL_BUDGET: std::time::Duration = std::time::Duration::from_micros(40);

/// The reads every shard's scans keep in flight on one device together when the config says
/// nothing, so a foreground read finds at most these of a scan's ahead of it (F128): a page's
/// sixteen runs, since at four a 970 EVO's share bought a scan alone a third less and cost each of
/// its partitions a third more cpu
/// ([O146](../../../docs/src/appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate))
pub const DEFAULT_SCAN_DEVICE_READS: u32 = 16;

/// The fewest reads every shard's scans keep in flight on one device together, a setting named
/// below it raised to it with a warning: at two a 970 EVO's share charged each read's latency
/// nearly whole, so beside the cell a scan of `Big` read a fifth of sixteen's partitions a second,
/// its runs thinned and half its pages ended short, and the cell's read tail was no better than at
/// sixteen, where at four and eight it was below it
/// ([O155](../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
pub const SCAN_DEVICE_READS_FLOOR: u32 = 4;

/// A share of something, in basis points: [`Share::WHOLE`] is all of it
///
/// Written as a percent with at most two places, `"25%"` or `"12.5%"`, and read back the same way
/// ([F147](../../../docs/src/features/scan-link-pace.md)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Share(u32);

impl Share {
    /// The basis points of all of something
    pub const WHOLE: u32 = 10_000;

    /// A share of so many basis points, a hundredth of a percent each
    ///
    /// # Arguments
    ///
    /// * `points` - The basis points
    #[must_use]
    pub const fn from_basis_points(points: u32) -> Self {
        Share(points)
    }

    /// Its basis points
    #[must_use]
    pub const fn basis_points(self) -> u32 {
        self.0
    }

    /// This share of an amount, rounded down
    ///
    /// # Arguments
    ///
    /// * `amount` - The whole
    #[must_use]
    pub fn of(self, amount: u64) -> u64 {
        // widened, so no amount a u64 holds overflows on its way to the division
        let share = u128::from(amount) * u128::from(self.0) / u128::from(Self::WHOLE);
        u64::try_from(share).unwrap_or(u64::MAX)
    }

    /// Read a share from a percent, `"25%"`, `"12.5%"` or `"100%"`
    ///
    /// # Arguments
    ///
    /// * `text` - The percent
    ///
    /// # Errors
    ///
    /// When it is not a number of at most two places followed by `%`. Its range is
    /// [`Scans::check`]'s to judge.
    pub fn parse(text: &str) -> Result<Self, String> {
        // a percent sign closes it, and spaces around the number are forgiven
        let refused = || format!("{text:?} is not a percent such as \"25%\" or \"12.5%\"");
        let number = text.trim().strip_suffix('%').ok_or_else(refused)?.trim();
        let (whole, places) = number.split_once('.').unwrap_or((number, ""));
        // digits only, and no more places than a basis point holds
        let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
        if whole.is_empty() || !digits(whole) || !digits(places) || places.len() > 2 {
            return Err(refused());
        }
        // whole percents and hundredths of one, in basis points
        let whole: u32 = whole.parse().map_err(|_| refused())?;
        let hundredths: u32 = format!("{places:0<2}").parse().map_err(|_| refused())?;
        whole
            .checked_mul(100)
            .and_then(|points| points.checked_add(hundredths))
            .map(Share)
            .ok_or_else(refused)
    }
}

impl std::fmt::Display for Share {
    /// Write it as the percent it was read from, its places only where it has them
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (whole, hundredths) = (self.0 / 100, self.0 % 100);
        if hundredths == 0 {
            write!(f, "{whole}%")
        } else if hundredths % 10 == 0 {
            write!(f, "{whole}.{}%", hundredths / 10)
        } else {
            write!(f, "{whole}.{hundredths:02}%")
        }
    }
}

impl Serialize for Share {
    /// Written as its percent
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Share {
    /// Read from a percent
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Share::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// A link's speed in bits a second, written as a link's is named: `"1Gbit"`, `"2.5Gbit"` or
/// `"2500Mbit"` ([F147](../../../docs/src/features/scan-link-pace.md))
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkSpeed(u64);

impl LinkSpeed {
    /// A speed of so many bits a second
    ///
    /// # Arguments
    ///
    /// * `bits` - Bits a second
    #[must_use]
    pub const fn from_bits(bits: u64) -> Self {
        LinkSpeed(bits)
    }

    /// A speed of so many megabits a second, as the kernel reports an interface's
    ///
    /// # Arguments
    ///
    /// * `megabits` - Megabits a second
    #[must_use]
    pub const fn from_megabits(megabits: u64) -> Self {
        LinkSpeed(megabits.saturating_mul(1_000_000))
    }

    /// Its bits a second
    #[must_use]
    pub const fn bits(self) -> u64 {
        self.0
    }

    /// Its bytes a second
    #[must_use]
    pub const fn bytes(self) -> u64 {
        self.0 / 8
    }

    /// Read a speed from a number and a unit of bits, `kbit`, `Mbit`, `Gbit` or `Tbit`, a thousand
    /// apart, the number with at most three places
    ///
    /// # Arguments
    ///
    /// * `text` - The speed
    ///
    /// # Errors
    ///
    /// When it is not such a number and unit, or is no speed at all.
    pub fn parse(text: &str) -> Result<Self, String> {
        let refused = || format!("{text:?} is not a link's speed such as \"1Gbit\", \"2.5Gbit\" or \"2500Mbit\"");
        let text = text.trim();
        // the unit is the letters at the end, a thousand apart and named whatever the case
        let split = text.find(|c: char| c.is_ascii_alphabetic()).ok_or_else(refused)?;
        let (number, unit) = (text[..split].trim(), text[split..].to_ascii_lowercase());
        let scale: u64 = match unit.as_str() {
            "kbit" => 1_000,
            "mbit" => 1_000_000,
            "gbit" => 1_000_000_000,
            "tbit" => 1_000_000_000_000,
            _ => return Err(refused()),
        };
        // whole units and thousandths of one, digits only
        let (whole, places) = number.split_once('.').unwrap_or((number, ""));
        let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
        if whole.is_empty() || !digits(whole) || !digits(places) || places.len() > 3 {
            return Err(refused());
        }
        let whole: u64 = whole.parse().map_err(|_| refused())?;
        let thousandths: u64 = format!("{places:0<3}").parse().map_err(|_| refused())?;
        let bits = whole
            .checked_mul(scale)
            .and_then(|bits| bits.checked_add(thousandths * (scale / 1_000)))
            .ok_or_else(refused)?;
        // no speed is not a link
        if bits == 0 {
            return Err(format!("{text:?} is no speed; a link carries at least a bit a second"));
        }
        Ok(LinkSpeed(bits))
    }
}

impl std::fmt::Display for LinkSpeed {
    /// Write it in the largest unit it is a whole number of, or in megabits with places
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (scale, unit) in [(1_000_000_000_000, "Tbit"), (1_000_000_000, "Gbit"), (1_000_000, "Mbit"), (1_000, "kbit")] {
            if self.0 % scale == 0 {
                return write!(f, "{}{unit}", self.0 / scale);
            }
        }
        // under a kilobit's whole numbers, which parse refuses anyway; written in kilobits' places
        write!(f, "{}.{:03}kbit", self.0 / 1_000, self.0 % 1_000)
    }
}

impl Serialize for LinkSpeed {
    /// Written as its speed and unit
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for LinkSpeed {
    /// Read from a speed and unit
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        LinkSpeed::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// The share of each of its links every scan answer leaving a node by it takes together when the
/// config says nothing ([F147](../../../docs/src/features/scan-link-pace.md)): a quarter, chosen with
/// the user from the lab's sweep (2026-11-13), where it cost the cell beside a scan what an eighth
/// did on its inserts and 0.09 ms more on its read p99, for a scan twice as fast
pub const DEFAULT_SCAN_LINK_SHARE: Share = Share::from_basis_points(2_500);

/// The speed a link is taken to have when its interface reports none and the config names none:
/// a gigabit, the slowest link a node is likely to share with its clients, so an unknown link is
/// paced as if it were the narrowest (F147)
pub const ASSUMED_LINK_SPEED: LinkSpeed = LinkSpeed::from_megabits(1_000);

/// What a node does for a scan of a table, beside its own drivers' walks
/// ([F116](../../../docs/src/features/scan-admission.md))
///
/// A scan's pages are admitted by a count of their own, apart from the pages the node's own
/// drivers and an operator's walks ask for, so a scan never sheds a backfill's page or a scrub's.
/// A typo is a startup failure, as everywhere a setting changes what a node serves.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct Scans {
    /// Whether this node answers a scan's pages at all; its drivers' walks go on either way
    pub enabled: bool,
    /// How many scan pages one shard reads at once ~~before it sheds another~~ at each latency level before it queues
    /// another of that level: Critical, Standard and Bulk each read this many of their own, so a shard reads up to three
    /// times it while every level is busy
    /// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    pub pages_in_flight: usize,
    /// Retired by m40-link: `networking.link_speed` now, a cap on each link's reading, refused by name
    /// ([F177](../../../docs/src/features/latency-levels-at-a-link.md))
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    link_speed: Option<Retired>,
    /// Retired by Q63: a rotational device's ceiling is `levels.bulk.disk.ceiling` now, refused by
    /// name at a node's start ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    ceiling: Option<Retired>,
    /// Retired by Q63: `levels.bulk.disk.trickle` now, refused by name (F175)
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    trickle: Option<Retired>,
    /// Retired by Q63: `levels.bulk.device_time` now, refused by name (F175)
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    device_time: Option<Retired>,
    /// Retired by Q63: `levels.bulk.depth` now, refused by name (F175)
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    device_reads: Option<Retired>,
    /// Retired by Q63: `levels.bulk.link_share` now, refused by name (F175)
    #[serde(default, skip_serializing, deserialize_with = "Retired::present")]
    link_share: Option<Retired>,
    /// How long a scan's answer may wait with none of it taken by its client before the connection
    /// is ended, its answers' draws let go; [`DEFAULT_SCAN_STALL_AFTER`] unless set
    /// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    pub stall_after: DurationSpec,
    /// How long past its shard's last io poll a scan's step ends its poll, asking for a preemption
    /// so the shard polls its rings before any queue runs again: a get's readiness lands where only
    /// a poll reaps it, and the scan queue's preempt timer alone let a scan's poll run to its first
    /// step past 100 µs; [`DEFAULT_SCAN_POLL_BUDGET`] unless set, `null` for the timer alone
    /// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    pub poll_budget: Option<DurationSpec>,
}

impl Default for Scans {
    /// Scans answered, two pages a shard, as many as its drivers read, each scan poll ended 40 µs past
    /// its shard's last io poll (O224); how a Bulk scan gives way at a device and a link is
    /// [`Levels`]'s since F175, and a link's speed [`Networking`]'s since F177
    fn default() -> Self {
        Scans {
            enabled: true,
            pages_in_flight: DEFAULT_SCAN_PAGES,
            link_speed: None,
            stall_after: DurationSpec::from(DEFAULT_SCAN_STALL_AFTER),
            poll_budget: Some(DurationSpec::from(DEFAULT_SCAN_POLL_BUDGET)),
            ceiling: None,
            trickle: None,
            device_time: None,
            device_reads: None,
            link_share: None,
        }
    }
}

impl Scans {
    /// Set whether this node answers a scan's pages
    ///
    /// # Arguments
    ///
    /// * `enabled` - Whether it does
    #[must_use]
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Set how many scan pages one shard reads at once at each latency level (F178)
    ///
    /// # Arguments
    ///
    /// * `pages` - How many a level
    #[must_use]
    pub fn pages_in_flight(mut self, pages: usize) -> Self {
        self.pages_in_flight = pages;
        self
    }

    /// Set how long a scan's answer may wait with none of it taken before its connection is ended
    ///
    /// # Arguments
    ///
    /// * `after` - How long
    #[must_use]
    pub fn stall_after(mut self, after: std::time::Duration) -> Self {
        self.stall_after = DurationSpec::from(after);
        self
    }

    /// Set how long past its shard's last io poll a scan's step ends its poll, or none (O224)
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget, or `None` for a scan's poll ended by its queue's preempt timer alone
    #[must_use]
    pub fn poll_budget(mut self, budget: Option<std::time::Duration>) -> Self {
        self.poll_budget = budget.map(DurationSpec::from);
        self
    }

    /// How long past its shard's last io poll a scan's step ends its poll, if it ends one by its
    /// own clock (O224)
    #[must_use]
    pub fn poll_budget_duration(&self) -> Option<std::time::Duration> {
        // the written form unwrapped
        self.poll_budget.map(|budget| budget.0)
    }

    /// The keys Q63 and m40-link moved out of `scans` this config still names, in the order they were
    /// listed, each with the key that replaced it and what that key governs now
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md),
    /// [F177](../../../docs/src/features/latency-levels-at-a-link.md))
    #[must_use]
    pub fn retired_keys(&self) -> Vec<&'static RetiredKey> {
        // each named one, whatever it held
        let named = [
            self.ceiling.is_some(),
            self.trickle.is_some(),
            self.device_time.is_some(),
            self.device_reads.is_some(),
            self.link_share.is_some(),
            self.link_speed.is_some(),
        ];
        RETIRED_SCAN_KEYS
            .iter()
            .zip(named)
            .filter_map(|(key, named)| named.then_some(key))
            .collect()
    }

    /// Refuse a setting no node can serve by
    ///
    /// # Errors
    ///
    /// When the config names a pace key Q63 moved under `levels.bulk`, or the link's speed m40-link moved
    /// under `networking`, whether or not scans are answered, each named with the key that replaced it
    /// (F175, F177); when a shard would read no scan page
    /// at all while scans are answered; or when an answer could never wait or a poll would end at
    /// every step.
    pub fn check(&self) -> Result<(), String> {
        // a pace key that moved is refused by name, its message saying where it went, so a config
        // written for a node before levels never runs as though it were read (Q63)
        let retired = self.retired_keys();
        if !retired.is_empty() {
            let moved: Vec<String> = retired
                .iter()
                .map(|key| format!("scans.{} is no longer read: it moved to {}, {}", key.old, key.new, key.governs))
                .collect();
            return Err(format!("{} (Q63, F177); move each there", moved.join("; ")));
        }
        // a node that answers no scan reads none of the rest
        if !self.enabled {
            return Ok(());
        }
        // none in flight is no scan; that is `enabled: false`, said outright
        if self.pages_in_flight == 0 {
            return Err(
                "scans.pages_in_flight is 0, so no scan page would ever be read; set it to at least 1, or \
                 scans.enabled to false to answer no scan"
                    .to_string(),
            );
        }
        // a bound of none would end every connection writing a scan's answer at its first frame
        if self.stall_after.0.is_zero() {
            return Err(
                "scans.stall_after is 0, which would end every connection at its first scan frame; set how long \
                 a scan's answer may wait with none of it taken, 30s unless set"
                    .to_string(),
            );
        }
        // a budget of nothing would poll a shard's rings at every step of every scan; null is how to
        // say a scan's poll ends at its queue's timer alone (O224)
        if self.poll_budget.is_some_and(|budget| budget.0.is_zero()) {
            return Err(
                "scans.poll_budget is 0us, which would poll a shard's rings at every step of a scan; set it \
                 above nothing, 40us unless set, or null for a scan's poll ended by its queue's timer alone"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// A key Q63 or m40-link moved out of `scans`, the key that replaced it, and what that key governs now
/// ([F175](../../../docs/src/features/latency-levels-at-a-device.md),
/// [F177](../../../docs/src/features/latency-levels-at-a-link.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiredKey {
    /// Its name under `scans`
    pub old: &'static str,
    /// The key that replaced it, whole
    pub new: &'static str,
    /// What the new key governs
    pub governs: &'static str,
}

/// Every key Q63 and m40-link moved out of `scans`, in the order a node's refusal lists them (F175, F177)
pub const RETIRED_SCAN_KEYS: [RetiredKey; 6] = [
    RetiredKey {
        old: "ceiling",
        new: "levels.bulk.disk.ceiling",
        governs: "a rotational device's ceiling, a solid state device having none",
    },
    RetiredKey {
        old: "trickle",
        new: "levels.bulk.disk.trickle",
        governs: "a rotational device's rate beside a Standard or Critical read",
    },
    RetiredKey {
        old: "device_time",
        new: "levels.bulk.device_time",
        governs: "Bulk's floor of a device's time",
    },
    RetiredKey {
        old: "device_reads",
        new: "levels.bulk.depth",
        governs: "Bulk's reads in flight a device",
    },
    RetiredKey {
        old: "link_share",
        new: "levels.bulk.link_share",
        governs: "a Bulk scan's answers' share of each link",
    },
    RetiredKey {
        old: "link_speed",
        new: "networking.link_speed",
        governs: "the most each link is taken to carry, at most what its interface reports",
    },
];

/// A key a node no longer reads, kept only so its start can refuse it by name and say what replaced
/// it, where a key it never knew is refused with no such word
/// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retired;

impl Retired {
    /// Read a retired key that is present as one to refuse, whatever it holds, `null` among it: an
    /// `Option`'s own reading would take `link_share: null`, which turned the link's pace off, for a
    /// key never written, and the node would pace every link at the new default
    ///
    /// # Arguments
    ///
    /// * `deserializer` - The key's value
    fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Self>, D::Error> {
        // its value passed over, whatever it is, and the key named as present
        serde::de::IgnoredAny::deserialize(deserializer)?;
        Ok(Some(Retired))
    }
}

/// What each latency level a request names takes of a node's devices and links
/// ([F175](../../../docs/src/features/latency-levels-at-a-device.md), Q63)
///
/// Only Bulk gives way, so only Bulk has settings: Critical and Standard are never held at a device,
/// and never paced at a link. These keys govern Bulk work of every kind, so they are no scan's alone.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct Levels {
    /// How Bulk work gives way to the levels above it
    pub bulk: BulkLevel,
}

impl Levels {
    /// Set how Bulk work gives way to the levels above it
    ///
    /// # Arguments
    ///
    /// * `bulk` - Bulk's settings
    #[must_use]
    pub fn bulk(mut self, bulk: BulkLevel) -> Self {
        self.bulk = bulk;
        self
    }
}

/// How Bulk work gives way to the levels above it, at a device and at a link (F175, Q63)
///
/// A solid state device lets Bulk read up to its depth, paced by nothing, while no Standard or
/// Critical I/O has been in flight on it within the hold, and holds it to its floor, the device time,
/// otherwise. A rotational device keeps the pace it always had: its ceiling, its trickle beside a
/// Standard or Critical read, and the device time.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct BulkLevel {
    /// How long a solid state device stays shut to Bulk past the last Standard or Critical I/O in
    /// flight on it; [`DEFAULT_BULK_HOLD`] unless set
    pub hold: DurationSpec,
    /// The busy time a second every shard's Bulk scans keep one device for together, charged at what
    /// their own reads have shown a byte of it costs: a solid state device's floor while its gate is
    /// shut, and a rotational device's pace always; 75 ms unless set
    /// ([F128](../../../docs/src/features/device-time-pace.md))
    pub device_time: DurationSpec,
    /// The reads every shard's Bulk scans keep in flight on one device together, open or shut; 16
    /// unless set (F128, O146), and never fewer than [`SCAN_DEVICE_READS_FLOOR`] once a node settles it
    /// (O155)
    pub depth: u32,
    /// The share of each link's speed every Bulk scan answer leaving by it takes together, shared out
    /// among the connections writing one and paced by the kernel; [`DEFAULT_SCAN_LINK_SHARE`] unless
    /// set, `null` for none, and a loopback connection never paced
    /// ([F147](../../../docs/src/features/scan-link-pace.md)); a Standard or Critical scan's answers never
    /// paced ([F177](../../../docs/src/features/latency-levels-at-a-link.md))
    pub link_share: Option<Share>,
    /// A rotational device's pace, which it keeps whatever else uses it
    pub disk: DiskPace,
}

impl Default for BulkLevel {
    /// A 5 ms hold, 75 ms of a device's time a second, sixteen reads in flight a device, a quarter of
    /// each link, and a disk's 100 MiB a second and 2 MiB beside a read
    fn default() -> Self {
        BulkLevel {
            hold: DurationSpec::from(DEFAULT_BULK_HOLD),
            device_time: DurationSpec::from(DEFAULT_SCAN_DEVICE_TIME),
            depth: DEFAULT_SCAN_DEVICE_READS,
            link_share: Some(DEFAULT_SCAN_LINK_SHARE),
            disk: DiskPace::default(),
        }
    }
}

impl BulkLevel {
    /// Set how long a solid state device stays shut to Bulk past a Standard or Critical I/O
    ///
    /// # Arguments
    ///
    /// * `hold` - The hold
    #[must_use]
    pub fn hold(mut self, hold: std::time::Duration) -> Self {
        self.hold = DurationSpec::from(hold);
        self
    }

    /// Set the busy time a second every shard's Bulk scans keep one device for together
    ///
    /// # Arguments
    ///
    /// * `time` - The device time a second
    #[must_use]
    pub fn device_time(mut self, time: std::time::Duration) -> Self {
        self.device_time = DurationSpec::from(time);
        self
    }

    /// Set the reads every shard's Bulk scans keep in flight on one device together
    ///
    /// # Arguments
    ///
    /// * `depth` - How many
    #[must_use]
    pub fn depth(mut self, depth: u32) -> Self {
        self.depth = depth;
        self
    }

    /// Set the share of each link's speed every scan answer leaving by it takes together, or none
    ///
    /// # Arguments
    ///
    /// * `share` - The share, or `None` for answers no link paces
    #[must_use]
    pub fn link_share(mut self, share: Option<Share>) -> Self {
        self.link_share = share;
        self
    }

    /// Set the bytes a second every shard's Bulk scans read of one rotational device together
    ///
    /// # Arguments
    ///
    /// * `bytes` - Bytes a second
    #[must_use]
    pub fn disk_ceiling(mut self, bytes: u64) -> Self {
        self.disk.ceiling = bytes;
        self
    }

    /// Set the bytes a second they read of a rotational device while a Standard or Critical read is
    /// in flight on it
    ///
    /// # Arguments
    ///
    /// * `bytes` - Bytes a second
    #[must_use]
    pub fn disk_trickle(mut self, bytes: u64) -> Self {
        self.disk.trickle = bytes;
        self
    }

    /// Refuse a setting no node can serve by
    ///
    /// # Errors
    ///
    /// When a rotational device's Bulk would read nothing, or nothing beside a read, or a trickle is
    /// past the ceiling every byte is drawn from too; when Bulk's floor of a device is none or past
    /// every second, or no read may be in flight; when a solid state device's hold is none or past a
    /// second; or when a link's share is none or past all of it.
    pub fn check(&self) -> Result<(), String> {
        // a hold of none opens a device to Bulk the instant a Standard I/O ends, before the next can begin, and one
        // past a second shuts it to Bulk's floor for good under any load at all
        // ([Resolved #534](../../../docs/src/appendix/resolved/m40-review-edges.md))
        let hold = self.hold.0;
        if hold.is_zero() || hold > std::time::Duration::from_secs(1) {
            return Err(format!(
                "levels.bulk.hold is {hold:?}; a solid state device stays shut to Bulk past its last Standard or \
                 Critical I/O for above nothing and at most a second"
            ));
        }
        // a Bulk scan that may read nothing of a disk, or nothing beside a read, never ends
        let (ceiling, trickle) = (self.disk.ceiling, self.disk.trickle);
        if ceiling == 0 || trickle == 0 {
            return Err(format!(
                "levels.bulk.disk.ceiling is {ceiling} and levels.bulk.disk.trickle {trickle} bytes a second, and a \
                 Bulk scan reading a rotational device at none would never end; set both above 0"
            ));
        }
        // every trickled byte is the ceiling's too, so a trickle past it reads as the ceiling
        if trickle > ceiling {
            return Err(format!(
                "levels.bulk.disk.trickle is {trickle} bytes a second, past levels.bulk.disk.ceiling's {ceiling}, \
                 which every byte a rotational device's Bulk scans read is drawn from as well; set the trickle at \
                 most the ceiling"
            ));
        }
        // a floor of none of a device's time, more than all of it, or no read in flight never reads, or
        // reads as if the floor were not there (F128)
        let time = self.device_time.0;
        if time.is_zero() || time > std::time::Duration::from_secs(1) || self.depth == 0 {
            return Err(format!(
                "levels.bulk.device_time is {time:?} a second and levels.bulk.depth {}; Bulk's floor of a device \
                 is above nothing and at most a second a second, with at least one read in flight",
                self.depth
            ));
        }
        // a share of none would never send a Bulk answer, and past all of it is no share (F147)
        if let Some(share) = self.link_share {
            if share.basis_points() == 0 || share.basis_points() > Share::WHOLE {
                return Err(format!(
                    "levels.bulk.link_share is {share}; Bulk's share of its link is above 0% and at most 100%, \
                     or null for Bulk answers no link paces"
                ));
            }
        }
        Ok(())
    }

    /// Settle the reads Bulk keeps in flight on a device: a depth named under
    /// [`SCAN_DEVICE_READS_FLOOR`] is raised to it and said once, since a device's share charged each of
    /// so few reads its whole latency and bought the foreground nothing for it (O155)
    ///
    /// Run after [`Self::check`], which refuses a depth of none by name.
    pub fn settle_depth(&mut self) {
        // none in flight is check's to refuse, and a depth at the floor or past it is kept
        if self.depth == 0 || self.depth >= SCAN_DEVICE_READS_FLOOR {
            return;
        }
        // named under the floor: raised to it, and the operator told why
        tracing::event!(
            tracing::Level::WARN,
            named = self.depth,
            floor = SCAN_DEVICE_READS_FLOOR,
            msg = "levels.bulk.depth is raised to its floor: a device's share of its time charges so few reads each \
                   its whole latency, which slows Bulk far more than it spares the device's other reads"
        );
        self.depth = SCAN_DEVICE_READS_FLOOR;
    }
}

/// A rotational device's pace for Bulk, which it keeps whatever else uses it: no hold kept W7's budget
/// on two disks of three ([X43](../../../docs/src/future-work/scans/latency-levels-priced.md), Q63, F175)
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct DiskPace {
    /// The bytes a second every shard's Bulk scans read of one rotational device together, idle or
    /// not; [`HDD_SCAN_CEILING`] unless set ([F119](../../../docs/src/features/scan-pacing.md))
    #[serde(deserialize_with = "utils::deserialize_byte_size_u64")]
    pub ceiling: u64,
    /// The bytes a second they read of it while a Standard or Critical read is in flight on it, so a
    /// disk that is never idle never starves Bulk; [`DEFAULT_SCAN_TRICKLE`] unless set (F119)
    #[serde(deserialize_with = "utils::deserialize_byte_size_u64")]
    pub trickle: u64,
}

impl Default for DiskPace {
    /// F119's 100 MiB a second, and 2 MiB beside a read
    fn default() -> Self {
        DiskPace {
            ceiling: HDD_SCAN_CEILING,
            trickle: DEFAULT_SCAN_TRICKLE,
        }
    }
}

/// The config for running Shoal
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Conf {
    /// The compute settings to use
    #[serde(default)]
    pub resources: Resources,
    /// The networking settings to use
    #[serde(default)]
    pub networking: Networking,
    /// The authentication settings to use
    #[serde(default)]
    pub auth: Auth,
    /// The tracing settings to use
    #[serde(default)]
    pub tracing: Tracing,
    /// The storage settings to use
    #[serde(default)]
    pub storage: Storage,
    /// The cluster this node is a member of, or none for a standalone node
    ///
    /// Absent is standalone, and standalone is exactly what the server was before
    /// [F37](../../../docs/src/features/node-identity-control-plane.md): no thread, no group, no
    /// listener, and no field of this config read by anything that did not read it before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<Cluster>,
    /// What this node does for a scan of a table ([F116](../../../docs/src/features/scan-admission.md))
    #[serde(default)]
    pub scans: Scans,
    /// What each latency level takes of this node's devices and links
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[serde(default)]
    pub levels: Levels,
}

impl Default for Conf {
    fn default() -> Self {
        Conf {
            resources: Resources::default(),
            networking: Networking::default(),
            auth: Auth::default(),
            tracing: Tracing::default(),
            storage: Storage::default(),
            cluster: None,
            scans: Scans::default(),
            levels: Levels::default(),
        }
    }
}

impl Conf {
    /// Build a config from our environment and a config file
    pub fn from_file(path: &str) -> Result<Self, ConfigError> {
        // build our config sources
        let conf = Config::builder()
            // start with the settings in our config file
            .add_source(config::File::with_name(path).required(false))
            // overlay our env vars on top
            .add_source(config::Environment::with_prefix("shoal"))
            .build()?;
        conf.try_deserialize()
    }

    /// Set the resource settings
    pub fn resources(mut self, resources: Resources) -> Self {
        self.resources = resources;
        self
    }

    /// Set the networking settings
    pub fn networking(mut self, networking: Networking) -> Self {
        self.networking = networking;
        self
    }

    /// Set the authentication settings
    pub fn auth(mut self, auth: Auth) -> Self {
        self.auth = auth;
        self
    }

    /// Set the tracing settings
    pub fn tracing(mut self, tracing: Tracing) -> Self {
        self.tracing = tracing;
        self
    }

    /// Set the storage settings
    pub fn storage(mut self, storage: Storage) -> Self {
        self.storage = storage;
        self
    }

    /// Make this node a member of a cluster
    pub fn cluster(mut self, cluster: Cluster) -> Self {
        self.cluster = Some(cluster);
        self
    }

    /// Set what this node does for a scan of a table
    pub fn scans(mut self, scans: Scans) -> Self {
        self.scans = scans;
        self
    }

    /// Set what each latency level takes of this node's devices and links (F175)
    ///
    /// # Arguments
    ///
    /// * `levels` - The levels' settings
    #[must_use]
    pub fn levels(mut self, levels: Levels) -> Self {
        self.levels = levels;
        self
    }

    /// The largest row a table of this node holds that an update may leave, in bytes
    /// ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// A standalone node's is its request body bound ([`Networking::request_body_bound`]): no client's
    /// bundle is longer, so no row it inserts is larger. A cluster node's is its frame, which every
    /// member names alike, since each peer link refuses a peer naming another: a cluster node's body
    /// bound is never past its frame, so no member inserts a row past it, and every copy holds an update
    /// to the same bound, which its intent carries.
    #[must_use]
    pub fn row_bound(&self) -> u64 {
        // a cluster's frame, every member's alike, or the longest bundle a standalone node assembles
        if self.cluster.is_some() {
            u64::from(self.networking.max_frame_bytes)
        } else {
            self.networking.request_body_bound()
        }
    }

    /// The largest row this node admits, in bytes ([F135](../../../docs/src/features/scan-budget-floor.md))
    ///
    /// Its row bound ([`Conf::row_bound`]), past which no insert's row arrives and no update leaves one
    /// (item 378), and an inline object's row holds at most its pool's threshold, which a start already
    /// holds to its body bound; the larger of the two, so the floor stands whichever check moves.
    #[must_use]
    pub fn largest_row(&self) -> u64 {
        // the largest row an insert brings or an update leaves
        let bundle = self.row_bound();
        // and the most bytes an object held in its row has, of every pool this node names
        let inline = self
            .storage
            .pools
            .values()
            .map(PoolSpec::inline_threshold)
            .max()
            .unwrap_or(0);
        bundle.max(inline)
    }

    /// The least scan budget this node keeps: the largest row it admits and [`ROW_SLACK`], so a
    /// page holds any row alone and no row is refused by a scan for its size
    /// ([F135](../../../docs/src/features/scan-budget-floor.md))
    #[must_use]
    pub fn scan_floor(&self) -> usize {
        // the row and the room a page needs beside it, held to what a size can be
        let floor = self.largest_row().saturating_add(ROW_SLACK as u64);
        usize::try_from(floor).unwrap_or(usize::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AuthMechanism, Conf, Networking, OtlpTracing, PathBuf, RemoteTracing, Resources,
        TraceLevel, DEFAULT_CACHE_SHARE, DEFAULT_ITERATIONS, DEFAULT_MAX_FRAME_BYTES, DEFAULT_OBJECT_MEMORY,
        DEFAULT_STREAM_FRAME_BYTES, OBJECT_IO_MEMORY,
    };

    /// A node's read margin on disks is four unless named, a margin named is the margin, and a null
    /// one reads the local copy first whatever its queue (F101)
    #[test]
    fn a_disk_read_margin_is_four_unless_named() {
        // four by default, and in a file that names other timings
        assert_eq!(super::ObjectTimings::default().disk_read_margin, Some(4));
        let unnamed: super::ObjectTimings =
            serde_yaml::from_str("reclaim_grace: 30s\n").expect("timings parse");
        assert_eq!(unnamed.disk_read_margin, Some(4));
        // a margin named is the margin
        let named: super::ObjectTimings =
            serde_yaml::from_str("disk_read_margin: 2\n").expect("a margin parses");
        assert_eq!(named.disk_read_margin, Some(2));
        // and a null one is none: the local copy first
        let local: super::ObjectTimings =
            serde_yaml::from_str("disk_read_margin: null\n").expect("a null margin parses");
        assert_eq!(local.disk_read_margin, None);
    }

    /// The object budget and every object executor's ring come out of `node_memory` before the
    /// shards' budgets do, a node with no object cpu reserves nothing, and one whose object work
    /// would take all of it is refused by name (F85)
    #[test]
    fn the_object_budget_comes_out_of_node_memory() {
        // no object executor: the shards share the whole node, as before; a bare number is MiB
        let plain = Resources::default().memory(1024usize).unwrap().node_memory(1024usize).unwrap();
        assert_eq!(plain.object_reserved(), 0);
        assert_eq!(plain.shard_budget(4), (1 << 30) / 4);
        // two object executors at the default budget: their budget and two rings first
        let objects = plain.clone().object_cpus(vec![1, 3]);
        let reserved = DEFAULT_OBJECT_MEMORY + 2 * OBJECT_IO_MEMORY;
        assert_eq!(objects.object_reserved(), reserved);
        assert_eq!(objects.shard_budget(4), ((1 << 30) - reserved) / 4);
        assert!(objects.check_object_memory().is_ok());
        // an object budget as large as the node leaves the rows nothing, and is refused
        let starved = objects.object_memory(1024usize).unwrap();
        let refused = starved.check_object_memory().expect_err("the rows were left nothing");
        assert!(refused.contains("leaves the rows nothing"), "{refused}");
        // and with no node budget, the object budget stands alone
        let alone = Resources::default().object_cpus(vec![1]).object_memory(1usize << 20).unwrap();
        assert!(alone.check_object_memory().is_ok());
    }

    /// A node's scans keep eight mebibytes a shard of its memory unless named, once its start settles
    /// it, none where it answers no scans, carved out of the rows' budget beside object work's and
    /// refused when the two leave the rows nothing ([F118](../../../docs/src/features/scan-budget.md))
    #[test]
    fn a_scan_budget_comes_out_of_node_memory() {
        let gib = 1usize << 30;
        let node = || Resources::default().memory(1024usize).unwrap().node_memory(1024usize).unwrap();
        // as configured, before a start settles it, nothing is carved: every pinned budget holds
        assert_eq!(node().scan_budget(), 0);
        assert_eq!(node().shard_budget(4), gib / 4);
        // settled: eight mebibytes a shard, out of the rows' budget
        let mut settled = node();
        settled.settle_scan_memory(4, true, 0);
        assert_eq!(super::DEFAULT_SCAN_MEMORY_A_SHARD, 8 << 20);
        assert_eq!(settled.scan_budget(), 4 * super::DEFAULT_SCAN_MEMORY_A_SHARD);
        assert_eq!(settled.shard_budget(4), (gib - (32 << 20)) / 4);
        assert!(settled.check_object_memory().is_ok());
        // one named is kept, and a node answering no scans holds none whatever it names
        let mut named = node().scan_memory("64MiB").unwrap();
        named.settle_scan_memory(4, true, 0);
        assert_eq!(named.scan_budget(), 64 << 20);
        let mut off = node().scan_memory("64MiB").unwrap();
        off.settle_scan_memory(4, false, 0);
        assert_eq!(off.scan_budget(), 0);
        // a scan budget that takes the node leaves the rows nothing, and is refused by name
        let mut starved = node().scan_memory("1GiB").unwrap();
        starved.settle_scan_memory(4, true, 0);
        let refused = starved.check_object_memory().expect_err("the rows were left nothing");
        assert!(refused.contains("scan_memory") && refused.contains("leaves the rows nothing"), "{refused}");
        // and the message reads as one sentence, its lines joined
        assert!(!refused.contains("  "), "{refused}");
    }

    /// A node's scan budget is never less than the largest row it admits and a row's slack: its
    /// request body bound, or an inline threshold past it, raising a default or a named budget under
    /// it and keeping one past it, and none with scans off
    /// ([F135](../../../docs/src/features/scan-budget-floor.md))
    #[test]
    fn a_scan_budget_is_at_least_the_largest_row_a_node_admits() {
        use crate::shared::pools::{PoolSpec, Redundancy};
        let (mib, slack) = (1usize << 20, super::ROW_SLACK);
        // the largest row a default node admits is a bundle of its default frame
        let conf = Conf::default();
        assert_eq!(conf.largest_row(), u64::from(DEFAULT_MAX_FRAME_BYTES));
        assert_eq!(conf.scan_floor(), DEFAULT_MAX_FRAME_BYTES as usize + slack);
        // a longer body the node assembles is a longer row, and an inline threshold past it larger still
        let mut longer = Conf::default();
        longer.networking = Networking::default().max_request_body_bytes(256 << 20);
        assert_eq!(longer.largest_row(), 256 << 20);
        let mut inline = Conf::default();
        inline.networking = Networking::default().max_frame_bytes(1 << 20);
        inline.storage.pools.insert("fast".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(3)).inline(4 << 20));
        assert_eq!(inline.largest_row(), 4 << 20);
        // a standalone node's row bound is its body bound, a cluster node's its frame even under a
        // smaller body, since a peer's row arrives in a bundle of the frame every member names (item 378)
        let mut shorter = Conf::default();
        shorter.networking = Networking::default().max_frame_bytes(4 << 20).max_request_body_bytes(1 << 20);
        assert_eq!((shorter.row_bound(), shorter.largest_row()), (1 << 20, 1 << 20));
        let clustered = shorter.cluster(super::Cluster::default());
        assert_eq!((clustered.row_bound(), clustered.largest_row()), (4 << 20, 4 << 20));
        assert_eq!(clustered.scan_floor(), (4 << 20) + slack);
        // settled with the floor of a default node: a node of one shard keeps the row, not 8 MiB
        let floor = conf.scan_floor();
        let mut one = Resources::default();
        one.settle_scan_memory(1, true, floor);
        assert_eq!(one.scan_budget(), floor);
        assert_eq!(one.scan_floor, floor);
        // a node of sixteen shards keeps its eight mebibytes a shard, past the floor
        let mut sixteen = Resources::default();
        sixteen.settle_scan_memory(16, true, floor);
        assert_eq!(sixteen.scan_budget(), 16 * super::DEFAULT_SCAN_MEMORY_A_SHARD);
        // a budget named under the floor is raised to it, and one past it kept
        let mut under = Resources::default().scan_memory("8MiB").unwrap();
        under.settle_scan_memory(1, true, floor);
        assert_eq!(under.scan_budget(), floor);
        let mut past = Resources::default().scan_memory("1GiB").unwrap();
        past.settle_scan_memory(1, true, floor);
        assert_eq!(past.scan_budget(), 1 << 30);
        // a floor of nothing raises nothing, and a node answering no scans keeps none and no floor
        let mut none = Resources::default().scan_memory("2MiB").unwrap();
        none.settle_scan_memory(1, true, 0);
        assert_eq!(none.scan_budget(), 2 * mib);
        let mut off = Resources::default().scan_memory("8MiB").unwrap();
        off.settle_scan_memory(1, false, floor);
        assert_eq!((off.scan_budget(), off.scan_floor), (0, 0));
        // and a floor past what a size can hold is held to it
        let mut huge = Conf::default();
        huge.networking = Networking::default().max_request_body_bytes(1 << 62);
        assert_eq!(huge.scan_floor(), (1usize << 62) + slack);
    }

    /// A scan budget's floor that leaves the rows nothing of the node's memory is refused at its
    /// start by name, naming the settings that set the floor, which a budget named past it does not
    /// ([F135](../../../docs/src/features/scan-budget-floor.md))
    #[test]
    fn a_scan_floor_past_node_memory_is_refused_by_name() {
        // a node of 64 MiB whose largest row is a bundle of the default 64 MiB frame
        let floor = Conf::default().scan_floor();
        let mut small = Resources::default().memory(1024usize).unwrap();
        small.node_memory = Some(64 << 20);
        small.settle_scan_memory(1, true, floor);
        let refused = small.check_object_memory().expect_err("a floor past the node's memory was taken");
        assert!(refused.contains("networking.max_frame_bytes") && refused.contains("leaves the rows nothing"), "{refused}");
        assert!(!refused.contains("  "), "{refused}");
        // and its floor is named at ready too, where it is what the resident set is judged beside
        let mut tight = Resources::default().memory(1024usize).unwrap();
        tight.node_memory = Some(128 << 20);
        tight.settle_scan_memory(1, true, floor);
        assert!(tight.check_object_memory().is_ok());
        let refused = tight.check_floor(100 << 20, 0).expect_err("a floor past the node's memory was taken");
        assert!(refused.contains("max_request_body_bytes"), "{refused}");
        // a budget the operator named past the floor is the operator's, and its refusal names none
        let mut named = Resources::default().memory(1024usize).unwrap().scan_memory("80MiB").unwrap();
        named.node_memory = Some(64 << 20);
        named.settle_scan_memory(1, true, floor);
        let refused = named.check_object_memory().expect_err("a budget past the node's memory was taken");
        assert!(!refused.contains("max_frame_bytes"), "{refused}");
    }

    /// A rotational device's Bulk reads at 100 MiB a second and at 2 MiB beside a read unless named, a
    /// named pace is read as sizes and written back as numbers, and a pace that would read nothing, or a
    /// trickle past the ceiling, is refused by name
    /// ([F119](../../../docs/src/features/scan-pacing.md), [F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn a_disks_pace_is_read_as_sizes_and_refused_where_it_reads_nothing() {
        // unnamed: F119's ceiling and trickle, a disk's alone, and a 5 ms hold for a solid state device
        let defaults = super::BulkLevel::default();
        assert_eq!((defaults.disk.ceiling, defaults.disk.trickle), (100 << 20, 2 << 20));
        assert_eq!(defaults.hold.0, std::time::Duration::from_millis(5));
        assert!(defaults.check().is_ok());
        // written as numbers, as a rendered config writes them, and read back the same
        let written = serde_yaml::to_string(&defaults).expect("the section writes");
        let read: super::BulkLevel = serde_yaml::from_str(&written).expect("a written section reads back");
        assert_eq!(read, defaults);
        // named, as sizes and a duration, beside what is left unnamed
        let parsed: super::Levels =
            serde_yaml::from_str("bulk:\n  hold: 500us\n  disk:\n    ceiling: 50MiB\n    trickle: 512KiB\n").expect("a pace parses");
        let bulk = &parsed.bulk;
        assert_eq!((bulk.disk.ceiling, bulk.disk.trickle, bulk.depth), (50 << 20, 512 << 10, 16));
        assert_eq!(bulk.hold.0, std::time::Duration::from_micros(500));
        let written = serde_yaml::to_string(&parsed).expect("the section writes");
        assert_eq!(serde_yaml::from_str::<super::Levels>(&written).expect("a written section reads back"), parsed);
        // a key it does not know is refused as it is read
        assert!(serde_yaml::from_str::<super::Levels>("bulk:\n  ceiling: 1MiB\n").is_err());
        // a pace of nothing, or a trickle past the ceiling, is refused by name in one sentence
        for (bulk, named) in [
            (super::BulkLevel::default().disk_ceiling(0), "levels.bulk.disk.ceiling"),
            (super::BulkLevel::default().disk_trickle(0), "levels.bulk.disk.trickle"),
            (super::BulkLevel::default().disk_ceiling(1 << 20).disk_trickle(2 << 20), "past levels.bulk.disk.ceiling"),
        ] {
            let refused = bulk.check().expect_err("a pace that reads nothing was taken");
            assert!(refused.contains(named) && !refused.contains("  "), "{refused}");
        }
        // a trickle at the ceiling is a pace a disk can read at
        assert!(super::BulkLevel::default().disk_trickle(100 << 20).check().is_ok());
    }

    /// Every pace key Q63 moved out of `scans`, and the link's speed m40-link moved, is refused by name,
    /// whether or not the node answers scans, its message naming the key that replaced it, every one named
    /// in one refusal; a key `scans` never knew is refused as it is read
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md),
    /// [F177](../../../docs/src/features/latency-levels-at-a-link.md))
    #[test]
    fn an_old_scans_pace_key_is_refused_by_name() {
        // each alone, naming its new key
        for key in super::RETIRED_SCAN_KEYS {
            let text = format!("{}: 1\n", key.old);
            let scans: super::Scans = serde_yaml::from_str(&text).expect("a retired key is read to be refused");
            assert_eq!(scans.retired_keys(), vec![&key]);
            let refused = scans.check().expect_err("a retired key was taken");
            assert!(refused.contains(&format!("scans.{}", key.old)) && refused.contains(key.new), "{refused}");
            assert!(!refused.contains("  "), "{refused}");
            // and so with scans off, since a key that moved is never read either way
            let off: super::Scans =
                serde_yaml::from_str(&format!("enabled: false\n{text}")).expect("read with scans off");
            assert!(off.check().is_err(), "{} was taken with scans off", key.old);
        }
        // several, every one in the same refusal, whatever each held, the link's speed m40-link moved among them
        let several: super::Scans = serde_yaml::from_str("ceiling: 64MiB\ntrickle: 4MiB\nlink_share: null\nlink_speed: 1Gbit\n")
            .expect("several are read");
        let refused = several.check().expect_err("retired keys were taken");
        for new in ["levels.bulk.disk.ceiling", "levels.bulk.disk.trickle", "levels.bulk.link_share", "networking.link_speed"] {
            assert!(refused.contains(new), "{refused}");
        }
        // none written back, so a config a node writes never names one
        assert!(!serde_yaml::to_string(&several).expect("written").contains("ceiling"));
        // and a key it never knew is refused as it is read, as before
        assert!(serde_yaml::from_str::<super::Scans>("hold: 5ms\n").is_err());
    }

    /// A node whose floor, what it holds resident before any row, reaches its memory once object work
    /// and scans are carved out of it is refused by name, with the figure to raise it past; rows read
    /// back by a restart are no part of the floor, and a node with no budget of its own is never
    /// refused ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    #[test]
    fn a_floor_that_leaves_the_rows_nothing_is_refused() {
        let (gib, mib) = (1usize << 30, 1usize << 20);
        // a node of 1 GiB with 8 MiB of scans carved out of it
        let node = || {
            let mut node = Resources::default().memory(1024usize).unwrap().node_memory(1024usize).unwrap();
            node.settle_scan_memory(1, true, 0);
            node
        };
        // 600 MiB resident before any row leaves the rows room
        assert!(node().check_floor(600 * mib, 0).is_ok());
        // 1.2 GiB resident with 300 MiB of it rows is a floor of 900 MiB, still under
        assert!(node().check_floor(gib + 200 * mib, 300 * mib as u64).is_ok());
        // a floor that with the scans' 8 MiB reaches the node's memory is refused, by name
        let refused = node().check_floor(gib - 4 * mib, 0).expect_err("the floor left the rows nothing");
        assert!(refused.contains("node_memory") && refused.contains("resident"), "{refused}");
        assert!(refused.contains(&format!("past {}", gib + 4 * mib)), "{refused}");
        // and a node that names no memory of its own is judged by nothing
        let unbudgeted = Resources::default().memory(1024usize).unwrap();
        assert!(unbudgeted.check_floor(64 * gib, 0).is_ok());
    }

    /// Bulk keeps each device busy 75 ms a second with sixteen reads in flight unless named, its floor
    /// is read as a duration, and one of nothing, of more than every second's time or with no read in
    /// flight is refused by name ([F128](../../../docs/src/features/device-time-pace.md), O146, F175)
    #[test]
    fn a_bulk_floor_of_a_device_is_read_as_a_time_and_refused_where_it_reads_nothing() {
        // unnamed: X18's share and a page's sixteen reads
        let defaults = super::BulkLevel::default();
        assert_eq!(defaults.device_time.0, std::time::Duration::from_millis(75));
        assert_eq!(defaults.depth, 16);
        // named, as a duration, beside what is left unnamed
        let parsed: super::BulkLevel = serde_yaml::from_str("device_time: 30ms\ndepth: 2\n").expect("a floor parses");
        assert_eq!(parsed.device_time.0, std::time::Duration::from_millis(30));
        assert_eq!((parsed.depth, parsed.disk.ceiling), (2, 100 << 20));
        // none of a device's time, more than all of it, or no read in flight, refused by name
        for bulk in [
            super::BulkLevel::default().device_time(std::time::Duration::ZERO),
            super::BulkLevel::default().device_time(std::time::Duration::from_secs(2)),
            super::BulkLevel::default().depth(0),
        ] {
            let refused = bulk.check().expect_err("a floor that reads nothing was taken");
            assert!(refused.contains("levels.bulk.device_time") && !refused.contains("  "), "{refused}");
        }
    }

    /// A solid state device's hold of none or past a second is refused by name, and the default and a hold within a
    /// second are taken ([Resolved #534](../../../docs/src/appendix/resolved/m40-review-edges.md))
    #[test]
    fn a_bulk_hold_of_none_or_past_a_second_is_refused() {
        // none, and past a second
        for hold in [std::time::Duration::ZERO, std::time::Duration::from_millis(1_001)] {
            let refused = super::BulkLevel::default().hold(hold).check().expect_err("a hold no device serves by was taken");
            assert!(refused.contains("levels.bulk.hold") && !refused.contains("  "), "{refused}");
        }
        // the default, and a second
        super::BulkLevel::default().check().expect("the default hold");
        super::BulkLevel::default()
            .hold(std::time::Duration::from_secs(1))
            .check()
            .expect("a hold of a second");
    }

    /// A shard's loop polls its rings 100 µs past its last poll unless named, a budget reads as a duration and
    /// `null` as none, and a budget of nothing is refused by name
    /// ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
    #[test]
    fn a_loop_poll_budget_is_read_and_zero_refused() {
        // unnamed: 100 µs, served by
        let defaults = super::Storage::default();
        assert_eq!(defaults.loop_poll_budget_duration(), Some(super::DEFAULT_LOOP_POLL_BUDGET));
        assert_eq!(super::DEFAULT_LOOP_POLL_BUDGET, std::time::Duration::from_micros(100));
        defaults.check().expect("the defaults are served by");
        // absent from a file, the default
        let absent: super::Storage = serde_yaml::from_str("flush_interval: 1ms\n").expect("a storage block parses");
        assert_eq!(absent.loop_poll_budget_duration(), Some(super::DEFAULT_LOOP_POLL_BUDGET));
        // named, in microseconds, and written back as it was read
        let parsed: super::Storage = serde_yaml::from_str("loop_poll_budget: 250us\n").expect("a budget parses");
        assert_eq!(parsed.loop_poll_budget_duration(), Some(std::time::Duration::from_micros(250)));
        let written = serde_yaml::to_string(&parsed).expect("a budget is written");
        assert!(written.contains("loop_poll_budget: 250us"), "{written}");
        // null for the timer alone, served by
        let none: super::Storage = serde_yaml::from_str("loop_poll_budget: null\n").expect("none parses");
        assert_eq!(none.loop_poll_budget_duration(), None);
        none.check().expect("no budget is served by");
        // a budget of nothing refused by check, by name
        let refused = super::Storage::default()
            .loop_poll_budget(Some(std::time::Duration::ZERO))
            .check()
            .expect_err("a budget of nothing was taken");
        assert!(refused.contains("storage.loop_poll_budget") && !refused.contains("  "), "{refused}");
    }

    /// A scan's poll ends 40 µs past its shard's last io poll unless named, a budget reads as a
    /// duration and `null` as none, and a budget of nothing is refused by name
    /// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    #[test]
    fn a_scans_poll_budget_reads_as_a_duration_or_none() {
        // unnamed: 40 µs, served by
        let defaults = super::Scans::default();
        assert_eq!(defaults.poll_budget_duration(), Some(std::time::Duration::from_micros(40)));
        defaults.check().expect("the defaults are served by");
        // named, in microseconds, and written back as it was read
        let parsed: super::Scans = serde_yaml::from_str("poll_budget: 25us\n").expect("a budget parses");
        assert_eq!(parsed.poll_budget_duration(), Some(std::time::Duration::from_micros(25)));
        let written = serde_yaml::to_string(&parsed).expect("a budget is written");
        assert!(written.contains("poll_budget: 25us"), "{written}");
        // null for the timer alone, served by
        let none: super::Scans = serde_yaml::from_str("poll_budget: null\n").expect("none parses");
        assert_eq!(none.poll_budget_duration(), None);
        none.check().expect("no budget is served by");
        // a bare number is refused as it is read, and a budget of nothing by check, by name
        assert!(serde_yaml::from_str::<super::Scans>("poll_budget: 40\n").is_err());
        let refused = super::Scans::default()
            .poll_budget(Some(std::time::Duration::ZERO))
            .check()
            .expect_err("a budget of nothing was taken");
        assert!(refused.contains("scans.poll_budget") && !refused.contains("  "), "{refused}");
    }

    /// Bulk keeps at least four reads in flight on a device once settled: a depth named under it
    /// raised to it, and one at or past it kept
    /// ([O155](../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
    #[test]
    fn a_bulk_depth_on_a_device_is_raised_to_its_floor() {
        // the floor is four, under the default
        assert_eq!(super::SCAN_DEVICE_READS_FLOOR, 4);
        assert!(super::SCAN_DEVICE_READS_FLOOR <= super::DEFAULT_SCAN_DEVICE_READS);
        // under it, raised; at it, past it and the default, kept
        for (named, settled) in [(1, 4), (2, 4), (3, 4), (4, 4), (8, 8), (16, 16), (64, 64)] {
            let mut bulk = super::BulkLevel::default().depth(named);
            bulk.check().expect("a depth is served by");
            bulk.settle_depth();
            assert_eq!(bulk.depth, settled, "a depth of {named} settled wrongly");
        }
        // none in flight is still refused by check before it is settled
        assert!(super::BulkLevel::default().depth(0).check().is_err());
    }

    /// A scan's share of its link reads as a percent and its speed as bits a second, each written
    /// back as it was read; a share of nothing or past all of it is refused by name, `null` paces
    /// nothing, and what is not a percent or a speed is refused as it is read
    /// ([F147](../../../docs/src/features/scan-link-pace.md))
    #[test]
    fn a_link_share_and_speed_parse_and_are_refused_out_of_range() {
        use super::{LinkSpeed, Share};
        // unnamed: the default share, every link's speed read from its interface
        let defaults = super::BulkLevel::default();
        assert_eq!(defaults.link_share, Some(super::DEFAULT_SCAN_LINK_SHARE));
        assert_eq!(super::Networking::default().link_speed, None);
        defaults.check().expect("the defaults are served by");
        // percents in basis points, written back as they were read
        for (text, points) in [("25%", 2_500), ("12.5%", 1_250), ("0.25%", 25), ("100%", 10_000), (" 7 %", 700)] {
            let share = Share::parse(text).expect("a percent parses");
            assert_eq!(share.basis_points(), points, "{text}");
            assert_eq!(Share::parse(&share.to_string()), Ok(share), "{share} reads back");
        }
        assert_eq!(Share::parse("25%").unwrap().of(1_000_000), 250_000);
        assert_eq!(Share::from_basis_points(Share::WHOLE).of(u64::MAX), u64::MAX);
        for text in ["25", "%", "-5%", "1.234%", "a%", "25%%", "1e2%", ""] {
            assert!(Share::parse(text).is_err(), "{text:?} was read as a share");
        }
        // speeds in bits a second, a thousand apart whatever the unit's case
        for (text, bits) in [
            ("1Gbit", 1_000_000_000),
            ("2.5Gbit", 2_500_000_000),
            ("2500Mbit", 2_500_000_000),
            ("100 mbit", 100_000_000),
            ("10GBIT", 10_000_000_000),
            ("1.001Gbit", 1_001_000_000),
            ("64kbit", 64_000),
        ] {
            let speed = LinkSpeed::parse(text).expect("a speed parses");
            assert_eq!(speed.bits(), bits, "{text}");
            assert_eq!(LinkSpeed::parse(&speed.to_string()), Ok(speed), "{speed} reads back");
        }
        assert_eq!(LinkSpeed::parse("1Gbit").unwrap().bytes(), 125_000_000);
        for text in ["1G", "1GB", "Gbit", "0Gbit", "1.0001Gbit", "-1Gbit", "1 Gbps", "99999999999Tbit"] {
            assert!(LinkSpeed::parse(text).is_err(), "{text:?} was read as a speed");
        }
        // named in a config, null among them, beside what is left unnamed: the share Bulk's (F175), the
        // speed the node's networking's (F177)
        let parsed: super::BulkLevel = serde_yaml::from_str("link_share: 12.5%\n").expect("a link's share parses");
        assert_eq!(parsed.link_share, Some(Share::from_basis_points(1_250)));
        assert_eq!(parsed.depth, 16);
        let speed: super::Networking = serde_yaml::from_str("link_speed: 2.5Gbit\n").expect("a link's speed parses");
        assert_eq!(speed.link_speed, Some(LinkSpeed::from_bits(2_500_000_000)));
        let unpaced: super::BulkLevel = serde_yaml::from_str("link_share: null\n").expect("null parses");
        assert_eq!(unpaced.link_share, None);
        unpaced.check().expect("no link's pace is served by");
        assert!(serde_yaml::from_str::<super::BulkLevel>("link_share: 25\n").is_err());
        assert!(serde_yaml::from_str::<super::Networking>("link_speed: 1GB\n").is_err());
        // and written back the way it was read, none left unwritten when unnamed
        let written = serde_yaml::to_string(&parsed).expect("written");
        assert_eq!(serde_yaml::from_str::<super::BulkLevel>(&written).expect("read back"), parsed);
        let written = serde_yaml::to_string(&speed).expect("written");
        let read_back: super::Networking = serde_yaml::from_str(&written).expect("read back");
        assert_eq!(read_back.link_speed, speed.link_speed);
        assert!(!serde_yaml::to_string(&super::Networking::default()).expect("written").contains("link_speed"));
        // a share of nothing or past all of it is refused by name
        for points in [0, 10_001, 20_000] {
            let bulk = super::BulkLevel::default().link_share(Some(Share::from_basis_points(points)));
            let refused = bulk.check().expect_err("a share no link serves by was taken");
            assert!(refused.contains("levels.bulk.link_share") && !refused.contains("  "), "{refused}");
        }
    }

    /// A node's resources name no cache of read units unless set, until its start settles one
    /// (F107), and one it names comes out of `node_memory` beside the object budget, refused as the
    /// budget is when it leaves the rows nothing ([F102](../../../docs/src/features/read-unit-cache.md))
    #[test]
    fn an_object_cache_comes_out_of_node_memory() {
        // as configured, before a node settles it at its start: none unless named (F107)
        // one object executor and no cache: its budget and its ring, as before
        let objects = Resources::default()
            .memory(1024usize)
            .unwrap()
            .node_memory(1024usize)
            .unwrap()
            .object_cpus(vec![1]);
        assert_eq!(objects.object_cache_bytes(), 0);
        let reserved = DEFAULT_OBJECT_MEMORY + OBJECT_IO_MEMORY;
        assert_eq!(objects.object_reserved(), reserved);
        // a cache named is read as a size
        let parsed: Resources = serde_yaml::from_str("memory: 1GiB\nobject_cache: 64MiB\n").expect("a cache parses");
        assert_eq!(parsed.object_cache_bytes(), 64 << 20);
        // and reserved beside the budget, before the shards share what is left
        let cached = objects.clone().object_cache(64usize).unwrap();
        assert_eq!(cached.object_reserved(), reserved + (64 << 20));
        assert_eq!(cached.shard_budget(4), ((1 << 30) - reserved - (64 << 20)) / 4);
        assert!(cached.check_object_memory().is_ok());
        // a cache that takes the rest of the node is refused
        let starved = objects.object_cache(1024usize).unwrap();
        let refused = starved.check_object_memory().expect_err("the rows were left nothing");
        assert!(refused.contains("object_cache"), "{refused}");
    }

    /// A node that names no cache of read units keeps an eighth of its memory for one once its start
    /// settles it, where it claims devices and runs object executors, carved out of the rows'
    /// budget as one named is; none without a node budget, a device or an executor; and one it
    /// names, zero included, as named (F107)
    #[test]
    fn a_nodes_cache_is_an_eighth_of_its_memory_unless_named() {
        // a builder's bare number is mebibytes
        let gib = 1usize << 30;
        let node = || Resources::default().memory(1024usize).unwrap().node_memory(1024usize).unwrap().object_cpus(vec![1]);
        // unnamed, on a node with devices: an eighth of its memory, out of the rows' budget
        let mut settled = node();
        settled.settle_object_cache(true);
        assert_eq!(settled.object_cache_bytes(), gib / DEFAULT_CACHE_SHARE);
        let reserved = DEFAULT_OBJECT_MEMORY + OBJECT_IO_MEMORY + gib / 8;
        assert_eq!(settled.shard_budget(4), (gib - reserved) / 4);
        assert!(settled.check_object_memory().is_ok());
        // settled again it is the same
        settled.settle_object_cache(true);
        assert_eq!(settled.object_cache_bytes(), gib / 8);
        // no device, no node budget or no object executor: none
        let mut deviceless = node();
        deviceless.settle_object_cache(false);
        assert_eq!(deviceless.object_cache_bytes(), 0);
        let mut unbudgeted = Resources::default().memory(1024usize).unwrap().object_cpus(vec![1]);
        unbudgeted.settle_object_cache(true);
        assert_eq!(unbudgeted.object_cache_bytes(), 0);
        let mut executorless = Resources::default().memory(1024usize).unwrap().node_memory(1024usize).unwrap();
        executorless.settle_object_cache(true);
        assert_eq!(executorless.object_cache_bytes(), 0);
        // named: as named, zero meaning none
        let mut none = node().object_cache(0usize).unwrap();
        none.settle_object_cache(true);
        assert_eq!(none.object_cache_bytes(), 0);
        let mut named = node().object_cache(64usize).unwrap();
        named.settle_object_cache(true);
        assert_eq!(named.object_cache_bytes(), 64 << 20);
        // and a file that names zero names none, which is not left unnamed
        let parsed: Resources =
            serde_yaml::from_str("memory: 1GiB\nnode_memory: 1GiB\nobject_cpus: [1]\nobject_cache: 0\n").expect("parses");
        assert_eq!(parsed.object_cache, Some(0));
    }

    /// With no stream settings a server keeps today's ceilings: answers stream in X11's frame,
    /// and no bundle past a frame is assembled ([F73](../../../docs/src/features/bodies-across-frames.md))
    #[test]
    fn stream_settings_default_with_no_config() {
        let networking = Networking::default();
        assert_eq!(networking.stream_frame(), DEFAULT_STREAM_FRAME_BYTES);
        assert_eq!(
            networking.request_body_bound(),
            u64::from(DEFAULT_MAX_FRAME_BYTES)
        );
        assert_eq!(
            networking.assembling_budget(),
            4 * u64::from(DEFAULT_MAX_FRAME_BYTES)
        );
        assert!(networking.validate_streams(true).is_ok());
        // and nothing about them is written out when nothing was set
        let yaml = as_json(&networking);
        assert!(!yaml.contains("stream_frame_bytes"), "{yaml}");
    }

    /// The transport's minimum retransmission timeout, which its lanes of rounds take, is 5 ms unless
    /// named; a named one is as named, `0ms` leaving the kernel's own; and one the kernel would
    /// refuse is refused by name, since those lanes would keep the 200 ms it exists to avoid (item 304)
    #[test]
    fn a_minimum_rto_is_five_milliseconds_unless_named() {
        use super::cluster::Transport;
        use std::time::Duration;
        // unnamed, a peer's lanes of rounds and a client's connection are five milliseconds
        assert_eq!(Transport::default().rto_min.duration(), Duration::from_millis(5));
        assert_eq!(Networking::default().rto_min.duration(), Duration::from_millis(5));
        let clients: Networking = serde_yaml::from_str("port: 12000\n").expect("parses");
        assert_eq!(clients.rto_min.duration(), Duration::from_millis(5));
        let unnamed: Transport = serde_yaml::from_str("ping_interval: 1s\n").expect("parses");
        assert_eq!(unnamed.rto_min.duration(), Duration::from_millis(5));
        // named, as named, zero included
        let named: Transport = serde_yaml::from_str("rto_min: 20ms\n").expect("parses");
        assert_eq!(named.rto_min.duration(), Duration::from_millis(20));
        let kernels: Transport = serde_yaml::from_str("rto_min: 0ms\n").expect("parses");
        assert!(kernels.rto_min.duration().is_zero());
        // what the kernel takes is taken, and what it refuses is refused by the setting's name
        for taken in [0, 2, 5, 200] {
            let checked = super::check_rto_min("cluster.transport.rto_min", Duration::from_millis(taken));
            assert!(checked.is_ok(), "{taken} ms: {checked:?}");
        }
        for refused in [1, 201, 1_000] {
            let error = super::check_rto_min("cluster.transport.rto_min", Duration::from_millis(refused))
                .expect_err("a minimum the kernel refuses");
            assert!(format!("{error:?}").contains("cluster.transport.rto_min"), "{error:?}");
        }
    }

    /// An object lane, and a client's connection once it carries an object, run under the host's
    /// congestion control unless a config names another, and a name no kernel gives is refused by
    /// the setting's name (F112, F113)
    #[test]
    fn an_object_connections_congestion_control_is_the_hosts_unless_named() {
        use super::cluster::Transport;
        // unnamed, both leave the host's
        assert_eq!(Transport::default().object_congestion, None);
        assert_eq!(Networking::default().object_congestion, None);
        let clients: Networking = serde_yaml::from_str("port: 12000\n").expect("parses");
        assert_eq!(clients.object_congestion, None);
        // named, as named, and null for the host's own
        let named: Transport = serde_yaml::from_str("object_congestion: cubic\n").expect("parses");
        assert_eq!(named.object_congestion.as_deref(), Some("cubic"));
        let hosts: Networking = serde_yaml::from_str("object_congestion: null\n").expect("parses");
        assert_eq!(hosts.object_congestion, None);
        // a word the kernel could name is taken, and anything else refused by the setting's name
        for taken in [None, Some("bbr"), Some("reno"), Some("htcp")] {
            let checked = super::check_congestion("networking.object_congestion", taken);
            assert!(checked.is_ok(), "{taken:?}: {checked:?}");
        }
        for refused in ["", "BBR", "bbr; rm", "a_name_past_fifteen"] {
            let error = super::check_congestion("networking.object_congestion", Some(refused))
                .expect_err("a name no kernel gives");
            assert!(format!("{error:?}").contains("networking.object_congestion"), "{error:?}");
        }
    }

    /// Serialize a networking block to see which fields it writes
    ///
    /// # Arguments
    ///
    /// * `networking` - The block
    fn as_json(networking: &Networking) -> String {
        serde_json::to_string(networking).expect("a networking block serializes")
    }

    /// The default data frame is cut to what a small frame leaves after a data head
    #[test]
    fn the_derived_stream_frame_fits_a_small_frame() {
        let networking = Networking::default().max_frame_bytes(64 << 10);
        assert_eq!(networking.stream_frame(), (64 << 10) - 24);
        assert!(networking.validate_streams(false).is_ok());
    }

    /// A data frame that does not fit the frame, or is smaller than a page, is refused by name
    #[test]
    fn an_explicit_stream_frame_past_the_frame_is_refused() {
        let networking = Networking::default()
            .max_frame_bytes(64 << 10)
            .stream_frame_bytes(64 << 10);
        assert!(networking.validate_streams(false).is_err());
        let networking = Networking::default().stream_frame_bytes(1024);
        assert!(networking.validate_streams(false).is_err());
    }

    /// A cluster node refuses a request body past its frame, which item 208 would turn into a log
    /// entry no append carries; a standalone node takes one that is a power of two
    #[test]
    fn a_cluster_node_refuses_a_request_body_past_its_frame() {
        let networking = Networking::default().max_request_body_bytes(1 << 30);
        assert!(networking.validate_streams(false).is_ok());
        let error = networking
            .validate_streams(true)
            .expect_err("a cluster node took a body past its frame");
        assert!(error.to_string().contains("208"), "{error}");
        // and a bound the handshake cannot say, or one under a frame, is refused everywhere
        assert!(Networking::default()
            .max_request_body_bytes(100 << 20)
            .validate_streams(false)
            .is_err());
        assert!(Networking::default()
            .max_request_body_bytes(1 << 20)
            .validate_streams(false)
            .is_err());
    }

    /// A node's memory budget is shared among its shards, and never raises one past its own (item 149)
    ///
    /// Each shard evicts against its own budget, so a node's memory written as `memory` alone let a
    /// node of six shards hold six times it, which on the lab was the kernel's OOM kill
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)).
    #[test]
    fn a_nodes_memory_is_shared_among_its_shards() {
        let gib = 1usize << 30;
        // memory alone is every shard's own, as it always was
        let per_shard = Resources::default().memory("8Gi").unwrap();
        assert_eq!(per_shard.shard_budget(6), 8 * gib);
        // a node's budget is divided evenly
        let node = Resources::default()
            .memory("8Gi")
            .unwrap()
            .node_memory("12Gi")
            .unwrap();
        assert_eq!(node.shard_budget(6), 2 * gib);
        // and never lifts a shard past its own ceiling
        assert_eq!(node.shard_budget(1), 8 * gib);
        // a file names it the way it names memory
        let (_dir, conf) = load("resources:\n  memory: 8Gi\n  node_memory: 6Gi\n");
        let conf = conf.expect("a config with a node budget loads");
        assert_eq!(conf.resources.node_memory, Some(6 * gib));
        assert_eq!(conf.resources.shard_budget(6), gib);
    }

    /// A root inside another is found, and roots side by side are not
    ///
    /// The claim refuses a configuration that nests one root in another
    /// ([Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md)).
    #[test]
    fn nested_roots_are_found() {
        // two roots side by side, one sharing the other's name as a prefix, are not nested
        let (_dir, apart) = load(
            "storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: /opt/shoal\n      throughput_sensitive:\n        path: /opt/shoal-bulk\n",
        );
        assert_eq!(apart.expect("a config loads").storage.nested_roots(), None);
        // a throughput path inside the latency one is
        let (_dir, nested) = load(
            "storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: /opt/shoal\n      throughput_sensitive:\n        path: /opt/shoal/archives\n",
        );
        assert_eq!(
            nested.expect("a config loads").storage.nested_roots(),
            Some((
                PathBuf::from("/opt/shoal"),
                PathBuf::from("/opt/shoal/archives")
            ))
        );
    }

    /// Every root is listed with what writes under it, and an install is judged on its own
    /// table's roots beside the primary
    #[test]
    fn every_root_is_listed_with_its_uses() {
        use crate::shared::capacity::RootUse::{Latency, Primary, Throughput};
        // one path is everything
        let (_dir, one) = load("storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: /opt/shoal\n      throughput_sensitive:\n        path: /opt/shoal\n");
        let one = one.expect("a config loads").storage;
        assert_eq!(
            one.root_uses(),
            vec![(
                PathBuf::from("/opt/shoal"),
                vec![Primary, Latency, Throughput]
            )]
        );
        assert_eq!(
            one.install_roots("Movie", false),
            vec![(
                PathBuf::from("/opt/shoal"),
                vec![Primary, Latency, Throughput]
            )]
        );
        // a split default is two roots, the archives' on its own
        let (_dir, split) = load("storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: /optane/shoal\n      throughput_sensitive:\n        path: /hdd/shoal\n");
        let split = split.expect("a config loads").storage;
        assert_eq!(
            split.root_uses(),
            vec![
                (PathBuf::from("/optane/shoal"), vec![Primary, Latency]),
                (PathBuf::from("/hdd/shoal"), vec![Throughput]),
            ]
        );
        // a volatile table's install writes the primary alone
        assert_eq!(
            split.install_roots("Movie", true),
            vec![(PathBuf::from("/optane/shoal"), vec![Primary])]
        );
        // a table with roots of its own adds them, and an install of it writes them and not
        // the default's archives
        let (_dir, own) = load("storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: /optane/shoal\n      throughput_sensitive:\n        path: /hdd/shoal\n  tables:\n    Poster:\n      FS:\n        latency_sensitive:\n          path: /nvme/posters\n        throughput_sensitive:\n          path: /nvme/posters\n");
        let own = own.expect("a config loads").storage;
        assert_eq!(
            own.root_uses(),
            vec![
                (PathBuf::from("/optane/shoal"), vec![Primary, Latency]),
                (PathBuf::from("/hdd/shoal"), vec![Throughput]),
                (PathBuf::from("/nvme/posters"), vec![Latency, Throughput]),
            ]
        );
        assert_eq!(
            own.install_roots("Poster", false),
            vec![
                (PathBuf::from("/optane/shoal"), vec![Primary]),
                (PathBuf::from("/nvme/posters"), vec![Latency, Throughput]),
            ]
        );
        assert_eq!(
            own.install_roots("Movie", false),
            vec![
                (PathBuf::from("/optane/shoal"), vec![Primary, Latency]),
                (PathBuf::from("/hdd/shoal"), vec![Throughput]),
            ]
        );
    }

    /// Write a config file into a temp dir and load it
    ///
    /// # Arguments
    ///
    /// * `body` - The yaml body to write
    fn load(body: &str) -> (tempfile::TempDir, Result<Conf, config::ConfigError>) {
        // build a temp dir to hold this config
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // write our config body into it
        let path = dir.path().join("shoal.yml");
        std::fs::write(&path, body).expect("failed to write a temp config");
        // load the config we just wrote
        let conf = Conf::from_file(path.to_str().expect("temp path was not utf8"));
        // hand back the temp dir too so it outlives this load
        (dir, conf)
    }

    #[test]
    /// A misspelled resource setting is rejected instead of being silently dropped
    ///
    /// `exluded_cores` was set in the shipped config for a long time while the field is
    /// `exclude_cores`. Serde ignored the unknown key, so core exclusion never happened and
    /// every benchmark that believed it had isolated cores had not.
    fn misspelled_resource_key_is_rejected() {
        // load a config with the historical typo in it
        let (_dir, conf) =
            load("resources:\n  memory: \"4Gi\"\n  exluded_cores: [12, 13, 14, 15]\n");
        // that config must not load at all
        let error = conf.expect_err("a misspelled resource key was accepted");
        // and the error must name the key that was wrong
        let rendered = error.to_string();
        assert!(
            rendered.contains("exluded_cores"),
            "error did not name the offending key: {rendered}"
        );
    }

    #[test]
    /// The correctly spelled key still loads and still excludes those cores
    fn exclude_cores_is_honored() {
        // load a config that spells the key correctly
        let (_dir, conf) =
            load("resources:\n  memory: \"4Gi\"\n  exclude_cores: [12, 13, 14, 15]\n");
        let conf = conf.expect("a correctly spelled config failed to load");
        // the cores we asked to exclude should have been parsed
        assert_eq!(conf.resources.exclude_cores, vec![12, 13, 14, 15]);
    }

    /// Build a sorted list of the (cpu, core) pairs a set of resources selects
    ///
    /// # Arguments
    ///
    /// * `resources` - The resources to build a cpuset from
    fn layout(resources: &Resources) -> Vec<(usize, usize)> {
        // build the cpuset these resources describe
        let cpus = resources.cpus().expect("failed to build a cpuset");
        // reduce it to the pairs we care about, sorted so two runs can be compared
        let mut layout = cpus
            .into_iter()
            .map(|location| (location.cpu, location.core))
            .collect::<Vec<_>>();
        layout.sort_unstable();
        layout
    }

    /// The number of physical cores this machine will let a shard run on
    fn available_cores() -> usize {
        Resources::default()
            .cpus()
            .expect("failed to build a cpuset")
            .into_iter()
            .map(|location| location.core)
            .collect::<std::collections::HashSet<_>>()
            .len()
    }

    #[test]
    /// The same config selects the same cpus every time it is asked
    ///
    /// `CpuSet` is a `HashSet`, so it iterates in an order that depends on a per process hash
    /// seed. Taking cpus straight off it gave a different core assignment on every start,
    /// which meant two runs of the same build were not comparable.
    fn cpu_selection_is_deterministic() {
        // ask for the same layout several times over
        let resources = Resources::default().cores(4);
        let first = layout(&resources);
        // every later answer has to match the first one exactly
        for attempt in 0..16 {
            assert_eq!(
                layout(&resources),
                first,
                "cpu selection changed on attempt {attempt}"
            );
        }
    }

    #[test]
    /// Shards land on distinct physical cores before any core gets two of them
    ///
    /// A plain ascending scan of cpu ids fills both SMT threads of the low cores while the
    /// high cores sit idle, which costs far more than pairing saves.
    fn cpu_selection_fills_physical_cores_first() {
        // ask for fewer cpus than we have physical cores to spread over
        let wanted = std::cmp::min(4, available_cores());
        let selected = layout(&Resources::default().cores(wanted));
        // we should have been given exactly what we asked for
        assert_eq!(selected.len(), wanted);
        // and no two of them may share a physical core
        let cores = selected
            .iter()
            .map(|(_, core)| *core)
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            cores.len(),
            wanted,
            "two shards shared a physical core while another sat idle: {selected:?}"
        );
    }

    #[test]
    /// Excluding a core removes it from the cpuset we build
    ///
    /// `exclude_cores` filters on the physical core id, so excluding one drops both of its
    /// SMT threads. That is what makes a clean client/server split possible on an SMT part.
    fn excluded_cores_leave_the_cpuset() {
        // build resources that exclude a couple of physical cores
        let resources = Resources::default().exclude_cores(vec![1, 2]);
        // build the cpuset those resources describe
        let cpus = resources.cpus().expect("failed to build a cpuset");
        // none of the cpus in it may live on an excluded core
        assert!(
            cpus.into_iter()
                .all(|location| location.core != 1 && location.core != 2),
            "an excluded core survived into the cpuset"
        );
    }

    #[test]
    /// A config that never mentions the frame bound still gets one
    ///
    /// This is what let the frame bound be added without touching `shoal.yml`, which is committed
    /// and is the config every frozen benchmark was captured against. A required key would have
    /// invalidated that baseline for a setting nobody has ever needed to change.
    fn a_config_without_a_frame_bound_gets_the_default() {
        // load a config that says nothing about networking at all
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no networking section failed to load");
        assert_eq!(conf.networking.max_frame_bytes, DEFAULT_MAX_FRAME_BYTES);
        // and one that sets a port but not a bound gets the same default
        let (_dir, conf) = load("networking:\n  port: 13000\n");
        let conf = conf.expect("a config with a partial networking section failed to load");
        assert_eq!(conf.networking.port, 13000);
        assert_eq!(conf.networking.max_frame_bytes, DEFAULT_MAX_FRAME_BYTES);
    }

    #[test]
    /// A config that names the frame bound overrides the default
    fn a_config_can_set_its_own_frame_bound() {
        // load a config that asks for a much smaller bound than the default
        let (_dir, conf) = load("networking:\n  max_frame_bytes: 4096\n");
        let conf = conf.expect("a config naming a frame bound failed to load");
        assert_eq!(conf.networking.max_frame_bytes, 4096);
    }

    #[test]
    /// A config that never mentions the query deadline gets ten seconds, and one that does is read
    ///
    /// The same reason as the frame bound: `shoal.yml` is committed and captured against, so a
    /// required key would have invalidated the baseline (F41).
    fn a_config_without_a_query_deadline_gets_the_default() {
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no networking section failed to load");
        assert_eq!(
            conf.networking.query_deadline.duration(),
            std::time::Duration::from_secs(10)
        );
        let (_dir, conf) = load("networking:\n  query_deadline: 2s\n");
        let conf = conf.expect("a config naming a query deadline failed to load");
        assert_eq!(
            conf.networking.query_deadline.duration(),
            std::time::Duration::from_secs(2)
        );
    }

    #[test]
    /// A config that never mentions the admission bound gets sixty-four thousand, and one that
    /// does is read
    ///
    /// The committed `shoal.yml` predates the bound, so it has to default rather than be
    /// required ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)).
    fn a_config_without_an_admission_bound_gets_the_default() {
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no networking section failed to load");
        assert_eq!(conf.networking.max_queued_queries, 65_536);
        assert_eq!(
            conf.networking.max_queued_queries,
            super::DEFAULT_MAX_QUEUED_QUERIES
        );
        // and the three bounds behind the mesh default the same way
        assert_eq!(conf.networking.max_pending_writes, 65_536);
        assert_eq!(conf.networking.max_parked_queries, 65_536);
        assert_eq!(conf.networking.max_queued_replies, 8_192);
        let (_dir, conf) = load(
            "networking:\n  max_queued_queries: 8\n  max_pending_writes: 4\n  max_parked_queries: 2\n  max_queued_replies: 16\n",
        );
        let conf = conf.expect("a config naming an admission bound failed to load");
        assert_eq!(conf.networking.max_queued_queries, 8);
        assert_eq!(conf.networking.max_pending_writes, 4);
        assert_eq!(conf.networking.max_parked_queries, 2);
        assert_eq!(conf.networking.max_queued_replies, 16);
    }

    #[test]
    /// A config with no tls section produces a plaintext listener
    ///
    /// The same case, and the same reason, as `auth_defaults_to_off` below: this is what every
    /// deployment before encryption was in, and what the benchmark harness and the integration
    /// suite are in. A default that encrypted would make every capture incomparable against the
    /// frozen baseline without anything saying so.
    fn tls_defaults_to_off() {
        // a config that says nothing about networking at all
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no networking section failed to load");
        assert!(conf.networking.tls.is_none());
        // and one that configures networking without mentioning tls
        let (_dir, conf) = load("networking:\n  port: 13000\n");
        let conf = conf.expect("a config with a partial networking section failed to load");
        assert!(conf.networking.tls.is_none());
    }

    #[test]
    /// A config that names a certificate and key produces a TLS listener
    fn a_tls_section_is_read() {
        // both paths are required, and neither is resolved until the server starts
        let (_dir, conf) = load(
            "networking:\n  tls:\n    cert: \"/etc/shoal/server.pem\"\n    key: \"/etc/shoal/server.key\"\n",
        );
        let conf = conf.expect("a config naming a certificate failed to load");
        let tls = conf.networking.tls.expect("the tls section was dropped");
        assert_eq!(tls.cert, PathBuf::from("/etc/shoal/server.pem"));
        assert_eq!(tls.key, PathBuf::from("/etc/shoal/server.key"));
    }

    #[test]
    /// A tls section missing half of its pair is refused rather than half applied
    fn a_tls_section_needs_both_a_certificate_and_a_key() {
        // a certificate with no key cannot make a server, so this has to fail while parsing
        let (_dir, conf) = load("networking:\n  tls:\n    cert: \"/etc/shoal/server.pem\"\n");
        assert!(
            conf.is_err(),
            "a tls section with no key should not have parsed"
        );
    }

    #[test]
    /// A misspelled networking key is refused rather than ignored
    ///
    /// This is the test that makes `deny_unknown_fields` on `Networking` load bearing. Without it
    /// a config that meant to say `tls:` and said something else produces a server that starts,
    /// listens, and serves every query in clear. A typo has to be a startup failure.
    fn a_misspelled_networking_key_is_refused() {
        // the shape of the mistake that matters - close enough to be plausible
        let (_dir, conf) = load(
            "networking:\n  tsl:\n    cert: \"/etc/shoal/server.pem\"\n    key: \"/etc/shoal/server.key\"\n",
        );
        assert!(
            conf.is_err(),
            "a misspelled tls section should not have parsed"
        );
    }

    #[test]
    /// A misspelled key inside the tls section is refused too
    fn a_misspelled_tls_key_is_refused() {
        // `deny_unknown_fields` on TlsServerOptions is what catches this one
        let (_dir, conf) = load(
            "networking:\n  tls:\n    cert: \"/etc/shoal/server.pem\"\n    key: \"/k\"\n    ca: \"/ca.pem\"\n",
        );
        assert!(
            conf.is_err(),
            "a tls section with an unknown key should not have parsed"
        );
    }

    #[test]
    /// A config with no auth section produces a server that requires nothing
    ///
    /// This is the case every deployment before authentication was in, and the one the benchmark
    /// harness and the integration suite are in. A default that required anything would refuse
    /// every one of them.
    fn auth_defaults_to_off() {
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no auth section failed to load");
        assert!(!conf.auth.required);
        assert!(conf.auth.users.is_empty());
        // the store it builds selects nothing, which is what an open server does
        assert!(!conf
            .auth
            .store()
            .expect("an empty auth section failed to build a store")
            .is_required());
        // and the mechanism list still defaults to the one mechanism that works
        assert_eq!(conf.auth.mechanisms, vec![AuthMechanism::ScramSha256]);
        assert_eq!(conf.auth.iterations, DEFAULT_ITERATIONS);
    }

    #[test]
    /// A user named with a password is derived into a credential when the config is read
    ///
    /// The password is not kept anywhere past this point, which is the only reason supporting a
    /// `password:` key at all is defensible.
    fn a_password_in_the_config_is_derived() {
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  required: true\n  users:\n    reader:\n      password: hunter2\n",
        );
        let conf = conf.expect("a config naming a password failed to load");
        assert!(conf.auth.required);
        // the store holds a derivation rather than the password
        let store = conf.auth.store().expect("failed to build a store");
        assert!(store.is_required());
        let (credential, known) = store.lookup("reader");
        assert!(known, "the user this config named was not in its store");
        assert_eq!(credential.iterations, DEFAULT_ITERATIONS);
        assert_eq!(credential.stored_key.len(), 32);
        // and nothing it holds is the password
        assert!(!credential.stored_key.windows(7).any(|w| w == b"hunter2"));
    }

    #[test]
    /// Grants read from a file as an operator writes them: a table by the case its schema spells
    /// it, `*` for every table, and privileges as a list or a string, and a check against the
    /// schema refuses a table it does not serve (F77)
    fn grants_in_the_config_load() {
        use crate::shared::grants::{Privileges, Served};
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  required: true\n  users:\n    reader:\n      password: hunter2\n  grants:\n    reader:\n      tables:\n        MovieByKeyword: [read]\n        Review: read, write\n    auditor:\n      tables:\n        '*': [read]\n",
        );
        let conf = conf.expect("a config naming grants failed to load");
        let grants = &conf.auth.grants;
        assert_eq!(grants.on_table("reader", "MovieByKeyword"), Privileges::READ);
        assert_eq!(grants.on_table("reader", "Review"), Privileges::READ_WRITE);
        assert_eq!(grants.on_table("auditor", "Credit"), Privileges::READ);
        // checked against the schema, a served table and `*` pass and anything else is named
        assert!(conf
            .auth
            .check_grants(&Served::tables(&["MovieByKeyword", "Review"]))
            .is_ok());
        let refused = conf
            .auth
            .check_grants(&Served::tables(&["Movie", "Review"]))
            .expect_err("a grant on a table nobody serves was accepted");
        assert!(format!("{refused:?}").contains("MovieByKeyword"));
        // and a privilege nobody knows refuses the file
        let (_dir, bad) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  grants:\n    reader:\n      tables:\n        Review: [delete]\n",
        );
        assert!(bad.is_err(), "a privilege nobody knows was read");
    }

    #[test]
    /// Users named without `required` are refused by name, and every consistent config passes:
    /// users that are required, grants alone on an open server, and no auth section at all
    /// ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md))
    fn users_without_required_are_refused() {
        // users named, and nothing required
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  users:\n    service:\n      password: hunter3\n    reader:\n      password: hunter2\n",
        );
        let conf = conf.expect("a config naming users failed to load");
        let refused = conf
            .auth
            .check_required()
            .expect_err("users named without required were accepted");
        let said = refused.to_string();
        // every user named, in order, and the setting that would make them mean something
        assert!(said.contains("reader, service"), "{said}");
        assert!(said.contains("auth.required"), "{said}");
        // the same users, required
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  required: true\n  users:\n    reader:\n      password: hunter2\n",
        );
        let conf = conf.expect("a config requiring its users failed to load");
        assert!(conf.auth.check_required().is_ok());
        // grants alone on a server requiring nothing, which hold nobody and seed a cluster (F77)
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  grants:\n    reader:\n      tables:\n        Review: [read]\n",
        );
        let conf = conf.expect("a config naming grants alone failed to load");
        assert!(conf.auth.check_required().is_ok());
        // and no auth section at all, which is every benchmark and most tests
        let (_dir, conf) = load("resources:\n  memory: \"4Gi\"\n");
        let conf = conf.expect("a config with no auth section failed to load");
        assert!(conf.auth.check_required().is_ok());
    }

    #[test]
    /// A derived credential can be written in the config instead of a password
    fn a_derived_credential_in_the_config_loads() {
        // derive one, spell it the way the file does, and read it back
        let derived = crate::shared::auth::StoredCredential::from_password("hunter2", 4096);
        let yaml = serde_yaml::to_string(&derived).expect("failed to write a credential");
        let indented = yaml
            .lines()
            .map(|line| format!("        {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let body = format!(
            "resources:\n  memory: \"4Gi\"\nauth:\n  required: true\n  users:\n    reader:\n      scram_sha_256:\n{indented}\n"
        );
        let (_dir, conf) = load(&body);
        let conf = conf.expect("a config naming a derived credential failed to load");
        let (credential, known) = conf
            .auth
            .store()
            .expect("failed to build a store")
            .lookup("reader");
        assert!(known);
        assert_eq!(credential, derived);
    }

    #[test]
    /// A mechanism nothing knows is rejected rather than silently dropped
    ///
    /// A deployment that misspelled the only mechanism it accepts would otherwise get a server
    /// that requires authentication and can never grant it, which looks like a broken client.
    fn an_unknown_mechanism_is_rejected() {
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\nauth:\n  required: true\n  mechanisms: [\"SCRAM-SHA-1\"]\n",
        );
        let error = conf.expect_err("an unknown mechanism was accepted");
        assert!(
            error.to_string().contains("SCRAM-SHA-1"),
            "the error did not name the offending mechanism: {error}"
        );
    }

    #[test]
    /// The old `Grpc` spelling still loads, and still means an OTLP over HTTP sink
    ///
    /// Every config written before the variant was renamed uses this spelling, including the one
    /// checked into this repository. Dropping it would turn a working deployment's config into a
    /// parse error on upgrade.
    fn the_deprecated_grpc_spelling_still_loads() {
        // load a config written the old way
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  level: Info\n  remote:\n    Grpc: \"http://127.0.0.1:4318/v1/traces\"\n",
        );
        let conf = conf.expect("a config using the old Grpc spelling failed to load");
        // it has to still be a remote sink
        let remote = conf.tracing.remote.expect("the remote sink was dropped");
        assert!(matches!(remote, RemoteTracing::Grpc(_)));
        // and it has to widen into the same OTLP settings the new spelling produces
        let otlp = remote.otlp();
        assert_eq!(otlp.endpoint, "http://127.0.0.1:4318/v1/traces");
        assert!(otlp.headers.is_empty());
    }

    #[test]
    /// The `Otlp` spelling carries the headers a multi tenant collector needs
    ///
    /// The tenant used to be compiled into `trace.rs` as `X-Scope-OrgID: Shoal`, which is how
    /// spans reach a tenant nobody queries. It belongs in the config.
    fn an_otlp_sink_carries_its_headers() {
        // load a config naming a tenant
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  level: Info\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n      headers:\n        X-Scope-OrgID: Shoal\n      batch_delay_ms: 500\n",
        );
        let conf = conf.expect("a config naming an OTLP sink failed to load");
        // the tenant has to survive the round trip
        let otlp = conf
            .tracing
            .remote
            .expect("the remote sink was dropped")
            .otlp();
        assert_eq!(
            otlp.headers.get("X-Scope-OrgID").map(String::as_str),
            Some("Shoal")
        );
        assert_eq!(otlp.batch_delay_ms, Some(500));
    }

    #[test]
    /// A misspelled OTLP key is rejected rather than silently dropped
    ///
    /// The same reasoning as `misspelled_resource_key_is_rejected`: a typo in a tenant header or
    /// a batch delay would otherwise export to the wrong place and say nothing about it.
    fn a_misspelled_otlp_key_is_rejected() {
        // `endpoints` is not a field
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n      endpoints: 3\n",
        );
        let error = conf.expect_err("a misspelled OTLP key was accepted");
        assert!(
            error.to_string().contains("endpoints"),
            "the error did not name the offending key: {error}"
        );
    }

    #[test]
    /// `Tracing::grpc` builds an OTLP sink, because it never spoke gRPC
    ///
    /// The builder kept its old name so callers do not break, but it must not keep the old
    /// variant, or the config a program builds in memory would disagree with the one it writes.
    fn the_grpc_builder_builds_an_otlp_sink() {
        // build a config the way a program embedding shoal does
        let tracing = super::Tracing::default()
            .level(TraceLevel::Debug)
            .grpc("http://127.0.0.1:4318/v1/traces");
        // it has to be the OTLP variant
        let remote = tracing.remote.expect("the builder set no remote sink");
        assert!(matches!(remote, RemoteTracing::Otlp(_)));
        assert_eq!(remote.otlp().endpoint, "http://127.0.0.1:4318/v1/traces");
    }

    #[test]
    /// An OTLP sink built in memory carries what it was given
    fn an_otlp_sink_builds_from_its_setters() {
        // build one with every knob set
        let otlp = OtlpTracing::new("http://127.0.0.1:4318/v1/traces")
            .header("X-Scope-OrgID", "Shoal")
            .timeout_secs(3)
            .batch_delay_ms(250)
            .max_queue_size(64);
        assert_eq!(
            otlp.headers.get("X-Scope-OrgID").map(String::as_str),
            Some("Shoal")
        );
        assert_eq!(otlp.timeout_secs, Some(3));
        assert_eq!(otlp.batch_delay_ms, Some(250));
        assert_eq!(otlp.max_queue_size, Some(64));
    }

    #[test]
    /// A sample ratio parses, and its absence means every trace
    ///
    /// `OtlpTracing` denies unknown fields, so this name is part of the config contract: a
    /// deployment that writes `sample_ratio` and gets a parse error would be told its whole
    /// tracing section is wrong rather than that one key is.
    fn a_sample_ratio_parses_and_defaults_to_none() {
        // a config that names one
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n      sample_ratio: 0.001\n",
        );
        let conf = conf.expect("a config naming a sample ratio failed to load");
        let otlp = conf
            .tracing
            .remote
            .expect("the remote sink was dropped")
            .otlp();
        assert_eq!(otlp.sample_ratio, Some(0.001));
        // and one that does not, which has to mean every trace rather than none of them
        let (_dir, bare) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n",
        );
        let bare = bare.expect("a config without a sample ratio failed to load");
        assert_eq!(
            bare.tracing
                .remote
                .expect("the remote sink was dropped")
                .otlp()
                .sample_ratio,
            None
        );
    }

    #[test]
    /// A metrics sink parses, with its own endpoint and interval
    fn a_metrics_sink_parses() {
        // a config naming both sinks explicitly
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n  metrics:\n    endpoint: \"http://collector:4318/v1/metrics\"\n    interval_secs: 5\n",
        );
        let conf = conf.expect("a config naming a metrics sink failed to load");
        // the explicit sink is the one that wins, on a different host to prove it was not derived
        let metrics = conf
            .tracing
            .metrics_sink()
            .expect("the metrics sink was dropped");
        assert_eq!(metrics.endpoint, "http://collector:4318/v1/metrics");
        assert_eq!(metrics.interval_secs, Some(5));
    }

    #[test]
    /// A metrics endpoint is derived from the trace one when the config names only that
    ///
    /// A collector takes both on the same host and port, so requiring the endpoint twice is
    /// requiring two places to forget to change. The tenant header carries over with it, because
    /// metrics landing in a tenant nobody queries is the same failure spans used to have.
    fn a_metrics_endpoint_defaults_from_the_trace_one() {
        // a config naming a trace sink and nothing else
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  remote:\n    Otlp:\n      endpoint: \"http://127.0.0.1:4318/v1/traces\"\n      headers:\n        X-Scope-OrgID: Shoal\n",
        );
        let conf = conf.expect("a config naming only a trace sink failed to load");
        let metrics = conf
            .tracing
            .metrics_sink()
            .expect("no metrics sink was derived");
        assert_eq!(metrics.endpoint, "http://127.0.0.1:4318/v1/metrics");
        assert_eq!(
            metrics.headers.get("X-Scope-OrgID").map(String::as_str),
            Some("Shoal")
        );
        // and a config naming no sink at all derives nothing, which is what leaves it uninstalled
        assert!(super::Tracing::default().metrics_sink().is_none());
    }

    #[test]
    /// An endpoint that is not a trace path is not rewritten into a metrics one
    ///
    /// Guessing at a URL whose shape we do not recognize would export to a path the collector
    /// does not serve, and the exporter reports that as a failure per batch rather than once.
    fn an_unrecognized_endpoint_derives_no_metrics_sink() {
        // a sink whose path is not the one a rewrite knows how to move
        let tracing = super::Tracing::default().grpc("http://127.0.0.1:4318/ingest");
        assert!(tracing.metrics_sink().is_none());
    }

    #[test]
    /// A misspelled metrics key is rejected rather than silently dropped
    fn a_misspelled_metrics_key_is_rejected() {
        // `interval` is not a field, `interval_secs` is
        let (_dir, conf) = load(
            "resources:\n  memory: \"4Gi\"\ntracing:\n  metrics:\n    endpoint: \"http://127.0.0.1:4318/v1/metrics\"\n    interval: 5\n",
        );
        let error = conf.expect_err("a misspelled metrics key was accepted");
        assert!(
            error.to_string().contains("interval"),
            "the error did not name the offending key: {error}"
        );
    }
}
