//! What a deployment is asked to build: the hosts, the binary and the cluster's shape
//!
//! An inventory is a YAML file the operator writes once per cluster. It names the program to
//! deploy - a built `server`, or since [F63](../../../docs/src/features/shoaladm.md) the
//! `project` it is built from for every host's cpu, or neither and the project the command runs
//! in - the hosts to deploy it to and how to reach them over ssh, and the policy the cluster is
//! bootstrapped with. Everything else - node ids, certificates, the admin password - is minted by
//! the deployment and kept in its [state](super::state).

use color_eyre::eyre::{bail, eyre, WrapErr};
use serde::{Deserialize, Serialize};
use shoal::shared::devices::DeviceSpec;
use shoal::shared::domains::FailureDomains;
use shoal::shared::grants::Grants;
use shoal::shared::pools::{BindingSpec, Media, PoolSpec};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};

/// The default client port
fn default_client_port() -> u16 {
    12000
}

/// The default data peer port
fn default_peer_port() -> u16 {
    12001
}

/// The default control port
fn default_control_port() -> u16 {
    12002
}

/// The default replication factor
fn default_replication_factor() -> u32 {
    3
}

/// The default number of control voters
fn default_control_voters() -> u32 {
    3
}

/// The default memory limit for every node
fn default_memory() -> String {
    "4Gi".to_string()
}

/// The default tracing level for every node
fn default_tracing() -> String {
    "Info".to_string()
}

/// The default admin principal
fn default_admin() -> String {
    "admin".to_string()
}

/// The ports every node of a deployment listens on
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Ports {
    /// Where clients connect
    #[serde(default = "default_client_port")]
    pub client: u16,
    /// Where data peers connect
    #[serde(default = "default_peer_port")]
    pub peer: u16,
    /// Where control peers connect, and so what a seed names
    #[serde(default = "default_control_port")]
    pub control: u16,
}

impl Default for Ports {
    /// The ports every other Shoal page writes down
    fn default() -> Self {
        Ports {
            client: default_client_port(),
            peer: default_peer_port(),
            control: default_control_port(),
        }
    }
}

/// The resources a node is given on its host
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    /// How many cores run shards, or every core the control plane leaves if none
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores: Option<usize>,
    /// Physical cores to keep the node off
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_cores: Vec<usize>,
    /// The memory limit, in the units `shoal.yml` takes
    #[serde(default = "default_memory")]
    pub memory: String,
    /// Whether the control thread may share its physical core with a shard
    #[serde(default)]
    pub control_core_shared: bool,
    /// The cpu the control thread is pinned to, cpu 0 if none is named
    ///
    /// Rendered as `cluster.control_core`. Nodes that share a machine each name their own, since
    /// two control threads on one core would each keep the other's shards off it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_core: Option<usize>,
    /// The cpus object work runs on, one executor each, which no shard runs on; a node with
    /// devices names at least one ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub object_cpus: Vec<usize>,
    /// The memory object work may hold, carved out of the node's before the rows' is
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_memory: Option<String>,
    /// The memory the units object reads verified may be held in, carved out of the node's
    /// beside `object_memory`; none unless named
    /// ([F102](../../../docs/src/features/read-unit-cache.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_cache: Option<String>,
    /// Where each shard's io_uring workers and blocking thread run: `own`, `control`, `spare` or a
    /// list of cpus, the engine's default unless named
    /// ([F139](../../../docs/src/features/io-workers-off-the-shards.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io_worker_cpus: Option<IoWorkerCpus>,
}

/// Where a node's shards' io_uring workers and blocking threads run, as `shoal.yml` takes it
/// ([F139](../../../docs/src/features/io-workers-off-the-shards.md))
///
/// A mirror of the engine's setting, which this crate cannot name since it links no engine. The
/// engine judges the cpus against the machine at the node's start.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum IoWorkerCpus {
    /// A policy: `own`, `control` or `spare`
    Policy(IoWorkerPolicy),
    /// The cpus named
    Cpus(Vec<usize>),
}

/// The policies `resources.io_worker_cpus` names by a word
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IoWorkerPolicy {
    /// On each shard's own cpu
    Own,
    /// On the control core's cpus
    Control,
    /// On the cpus no executor of the node takes, which cannot see another node on its machine
    Spare,
}

impl Default for Resources {
    /// Every core and four gibibytes
    fn default() -> Self {
        Resources {
            cores: None,
            exclude_cores: Vec::new(),
            memory: default_memory(),
            control_core_shared: false,
            control_core: None,
            object_cpus: Vec::new(),
            object_memory: None,
            object_cache: None,
            io_worker_cpus: None,
        }
    }
}

/// Where a node keeps its data, at any of the three levels an inventory sets it
///
/// Each field is looked up on the node, then its group, then the deployment, on its own
/// ([F53](../../../docs/src/features/inventory-wizard.md)): a group that names only a
/// `throughput` directory keeps whatever `latency` the deployment gives.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StorageSpec {
    /// Where the intent logs, archive maps and the node's marker live (`latency_sensitive`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency: Option<String>,
    /// Where the archives live (`throughput_sensitive`), the latency directory if none is set
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throughput: Option<String>,
    /// What the device under the latency directory is, `rotational` or `solid_state`, which its
    /// node takes in place of what the kernel says of it, rendered as `latency_sensitive.media`
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md),
    /// [Resolved #541](../../../docs/src/appendix/resolved/root-media-unread.md)); named only beside
    /// the latency directory it describes, and taken with it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_media: Option<Media>,
    /// What the device under the throughput directory is, rendered as `throughput_sensitive.media`;
    /// named only beside the throughput directory it describes, and taken with it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throughput_media: Option<Media>,
}

impl StorageSpec {
    /// Whether this sets nothing, so it is left out of a written inventory
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.latency.is_none() && self.throughput.is_none() && self.latency_media.is_none() && self.throughput_media.is_none()
    }

    /// Refuse a media named with no directory beside it, which would describe a directory some other
    /// level names (item 541)
    ///
    /// # Arguments
    ///
    /// * `level` - Where it was written, for the error
    ///
    /// # Errors
    ///
    /// When a media is named with no directory of its own at this level.
    pub fn check_media(&self, level: &str) -> color_eyre::Result<()> {
        // each media against the directory it describes
        for (media, dir, field) in [
            (self.latency_media, &self.latency, "latency"),
            (self.throughput_media, &self.throughput, "throughput"),
        ] {
            if media.is_some() && dir.is_none() {
                bail!(
                    "the storage of {level} names {field}_media but no {field} directory; a media is named beside \
                     the directory whose device it describes"
                );
            }
        }
        Ok(())
    }
}

/// Settings every node naming this group shares, so they are written once
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GroupSpec {
    /// The resources its nodes are given unless a node says otherwise, replacing the deployment's
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
    /// Where its nodes keep their data, field by field over the deployment's
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageSpec>,
    /// Its nodes' devices, replacing the deployment's list, unless a node names its own
    /// ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub devices: Option<Vec<DeviceSpec>>,
    /// How long its nodes' WAL writers wait after a sync for more appends, over the deployment's
    ///
    /// A setting of the device, so it belongs with the storage a group names
    /// ([O61](../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_commit_delay: Option<String>,
    /// Its nodes' share of the groups' leads, against other nodes' (one if absent)
    ///
    /// A property of the machine, like the storage a group names: a group of faster hosts can
    /// lead more than their share ([F58](../../../docs/src/features/weighted-leadership.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead_weight: Option<u32>,
    /// Where its nodes stand, field by field under a node's own: a host a group names is shared
    /// by every node in it, as nodes on one machine share one, and a rack or zone a group names
    /// is every node's in it ([F81](../../../docs/src/features/failure-domains.md),
    /// [F83](../../../docs/src/features/rack-and-zone-domains.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_domains: Option<FailureDomains>,
    /// The cpu its nodes' program is built for, as `rustc --print target-cpus` names one, over
    /// the deployment's; what the host is probed to be if nothing sets it
    /// ([F63](../../../docs/src/features/shoaladm.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cpu: Option<String>,
}

/// Where a resolved node keeps its data
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStorage {
    /// The latency sensitive directory, which holds the marker and so is the primary root
    pub latency: String,
    /// The throughput sensitive directory
    pub throughput: String,
    /// What the device under the latency directory is, where the level that named the directory says
    pub latency_media: Option<Media>,
    /// What the device under the throughput directory is, where the level that named the directory says
    pub throughput_media: Option<Media>,
}

impl NodeStorage {
    /// Every distinct directory this node writes under, the primary first
    ///
    /// The same order `Storage::roots` in shoal-core gives the rendered file.
    #[must_use]
    pub fn roots(&self) -> Vec<String> {
        // the primary always, and the other only when it is another directory
        let mut roots = vec![self.latency.clone()];
        if self.throughput != self.latency {
            roots.push(self.throughput.clone());
        }
        roots
    }
}

/// Where a setting a node resolved came from, so the wizard can say so
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// The node set it itself
    Node,
    /// The node's group set it
    Group(String),
    /// The deployment set it
    Deployment,
    /// Nothing set it, so it is the default
    Default,
}

impl std::fmt::Display for Source {
    /// Name the level a setting came from
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Source::Node => write!(f, "node"),
            Source::Group(group) => write!(f, "group {group}"),
            Source::Deployment => write!(f, "deployment"),
            Source::Default => write!(f, "default"),
        }
    }
}

/// One host of a deployment
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NodeSpec {
    /// The name the operator calls this node by, which is also the ssh target unless `ssh` is set
    pub name: String,
    /// What ssh and scp are given: `user@host` or `host`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh: Option<String>,
    /// The address peers and clients reach this node at, resolved from the name if not given
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<IpAddr>,
    /// The group this node takes its resources and storage from, where it sets none itself
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// This node's resources, if they differ from its group's or the deployment's
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
    /// Where this node keeps its data, field by field over its group's and the deployment's
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageSpec>,
    /// This node's devices, replacing its group's and the deployment's list
    /// ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub devices: Option<Vec<DeviceSpec>>,
    /// How long this node's WAL writers wait after a sync for more appends, over its group's
    /// and the deployment's
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_commit_delay: Option<String>,
    /// This node's share of the groups' leads, over its group's
    /// ([F58](../../../docs/src/features/weighted-leadership.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead_weight: Option<u32>,
    /// Where this node stands, field by field over its group's; the host is the node's name
    /// when neither names one, and a rack or zone neither names is left out
    /// ([F81](../../../docs/src/features/failure-domains.md),
    /// [F83](../../../docs/src/features/rack-and-zone-domains.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_domains: Option<FailureDomains>,
    /// The cpu this node's program is built for, over its group's and the deployment's; what
    /// the host is probed to be if nothing sets it ([F63](../../../docs/src/features/shoaladm.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cpu: Option<String>,
}

impl NodeSpec {
    /// What ssh and scp are given for this node
    #[must_use]
    pub fn target(&self) -> &str {
        self.ssh.as_deref().unwrap_or(&self.name)
    }
}

/// A cluster to deploy
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    /// The cluster's name, which names its unit, its remote directory and its local state
    pub name: String,
    /// A built server program to deploy: `shoal::server::node::main` for the schema, built by
    /// the operator for the oldest host's cpu; or none, and the program is built from `project`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<PathBuf>,
    /// The Rust project the server program is built from, once per cpu class among the hosts
    /// ([F63](../../../docs/src/features/shoaladm.md)); relative to this file. Neither this nor
    /// `server` is the project the command runs in
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<PathBuf>,
    /// The `#[shoal::db]` struct to deploy, when the project defines more than one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<String>,
    /// The cpu every node's program is built for unless its group or it says otherwise; what
    /// each host is probed to be if nothing sets it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cpu: Option<String>,
    /// Where on every host the node's binary, configuration and data live
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_dir: Option<String>,
    /// The ports every node listens on
    #[serde(default)]
    pub ports: Ports,
    /// How many replicas each tablet is meant to have
    #[serde(default = "default_replication_factor")]
    pub replication_factor: u32,
    /// How many nodes vote in the control group
    #[serde(default = "default_control_voters")]
    pub control_voters: u32,
    /// The resources every node is given unless it or its group says otherwise
    #[serde(default)]
    pub resources: Resources,
    /// Where every node keeps its data unless it or its group says otherwise; under
    /// `<remote_dir>/data` if nothing does
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageSpec>,
    /// Every node's devices unless it or its group names its own list: where a pool's stripe
    /// chunks are kept ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub devices: Option<Vec<DeviceSpec>>,
    /// Named sets of resources and storage a node takes by naming one
    /// ([F53](../../../docs/src/features/inventory-wizard.md))
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, GroupSpec>,
    /// The tracing level every node logs at
    #[serde(default = "default_tracing")]
    pub tracing: String,
    /// The system user every node runs as, created on a host that lacks it; the ssh user if absent
    ///
    /// io_uring charges the memory a ring locks to the user that created it, against the
    /// caller's `RLIMIT_MEMLOCK`, so a node running as the operator's own user spends that
    /// user's budget, and on a host the operator also develops on, every glommio test then fails
    /// at its io_uring probe. A user of its own keeps the two apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// The principal the deployment authenticates as, and the cluster's one admin
    #[serde(default = "default_admin")]
    pub admin: String,
    /// The principals besides the admin every node accepts, each with a password the deployment
    /// mints and keeps beside the admin's ([F77](../../../docs/src/features/authorization.md))
    ///
    /// A principal may do only what the cluster grants it, so each one here wants a grant below or
    /// a `grant` after the bootstrap. `SHOAL_DEPLOY_USER` names which of them a command connects as.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub users: Vec<String>,
    /// What each principal may do to each table, which the bootstrap seeds into the cluster
    ///
    /// Rendered into every node's `auth.grants`, which only the bootstrapping node's start reads;
    /// after it the cluster's grants are changed by `admin grant` and `admin revoke` alone, and an
    /// edit here changes nothing on a cluster that exists.
    #[serde(default, skip_serializing_if = "Grants::is_empty")]
    pub grants: Grants,
    /// The storage pools objects are kept in, by name
    ///
    /// Rendered into every node's `storage.pools`, which only the bootstrapping node's start
    /// commits; a joining node's copy is ignored for the committed one
    /// ([F80](../../../docs/src/features/object-wire.md)). A pool's unknown keys are refused.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pools: BTreeMap<String, PoolSpec>,
    /// Which pool each bucket the schema declares keeps its objects in, by the bucket's name
    ///
    /// Rendered into every node's `storage.buckets`. Every declared bucket is bound - there is no
    /// default pool - which every command that opens the deployment checks against the schema.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, BindingSpec>,
    /// How long a moved group's retired copy is kept before it is reclaimed, as `shoal.yml`
    /// writes a duration (`15s`, `5m`); the engine's default of five minutes if absent
    ///
    /// Rendered as `cluster.migration.retire_after`. A move finishes only once its source has
    /// reclaimed the copy, so this is the floor under every step of a rebalance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_after: Option<String>,
    /// The base data election timeout every group derives its timers from, as `shoal.yml` writes
    /// a duration (`1s`, `2500ms`); the engine's default of five seconds if absent
    ///
    /// Rendered as `cluster.primary_failover_after`. A crashed leader's groups refuse writes for
    /// its lease and an election, three to four times this, so it is the unplanned failover
    /// window ([cluster testing](../../../docs/src/cluster-testing/performance.md#failover-time-against-primary_failover_after)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failover: Option<String>,
    /// How long a member called down is kept before it is removed, as `shoal.yml` writes a
    /// duration (`2m`, `1h`); the engine's thirty minutes if absent
    ///
    /// Rendered as `cluster.auto_remove_after`, which the bootstrapper commits as the cluster's
    /// policy ([F46](../../../docs/src/features/capacity-rebalancing.md)). A lab shortens it to run
    /// the runbook of a node down past its grace
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_remove_after: Option<String>,
    /// How long every node's WAL writers wait after a sync for more appends, as `shoal.yml`
    /// writes a duration (`3ms`), at most 10 ms; none, the engine's, if absent
    ///
    /// Rendered as `cluster.replication.wal_commit_delay`. It suits a fast device and costs a
    /// slow one latency, so it is usually set on a group rather than here
    /// ([O61](../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_commit_delay: Option<String>,
    /// How much log every group keeps for a slow copy, and how long a snapshot transfer may take;
    /// the engine's defaults for whatever is absent
    ///
    /// Rendered into `cluster.replication`. A move or a rebuild whose step outlasts the
    /// retention is fed a snapshot the leader has already purged past, so a deployment whose
    /// sets are large sets these to outlast a step
    /// ([cluster testing](../../../docs/src/cluster-testing/correctness.md#14-round-13)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<ReplicationSpec>,
    /// How every node's object operations wait and what its drivers take, each key as `shoal.yml`
    /// writes it under `storage.object_timings` (`reclaim_grace: 30s`); the engine's default for
    /// whatever is absent
    ///
    /// Rendered as each node's `storage.object_timings`, whose keys its start judges: a key the
    /// engine does not read refuses the start by name. What the lab's runs shorten, as the
    /// reclamation's grace ([F92](../../../docs/src/features/reclamation-and-device-lifecycle.md)).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub object_timings: BTreeMap<String, serde_yaml::Value>,
    /// How every node answers a scan's pages, each key as `shoal.yml` writes it under `scans`
    /// (`pages_in_flight: 3`); the engine's default for whatever is absent
    ///
    /// Rendered as each node's `scans`, whose keys its start judges: a key the engine does not
    /// read refuses the start by name. Whether a node answers scans and how many pages a shard
    /// reads at once ([F116](../../../docs/src/features/scan-admission.md)). ~~The ceiling and
    /// trickle a device's scans are paced to (F119), which X18 varies~~: those are `levels`' since
    /// F175, and a `scans` that names one refuses the start, saying where it went.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scans: BTreeMap<String, serde_yaml::Value>,
    /// What each latency level takes of every node's devices and links, each key as `shoal.yml`
    /// writes it under `levels` (`bulk: {hold: 5ms, disk: {ceiling: 64MiB}}`); the engine's default
    /// for whatever is absent
    ///
    /// Rendered as each node's `levels`, whose keys its start judges by name: how long a solid state
    /// device stays shut to Bulk past a Standard I/O, Bulk's floor and depth, its share of each link, and
    /// a rotational device's ceiling and trickle
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md)).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub levels: BTreeMap<String, serde_yaml::Value>,
    /// Whether every node's peer lanes run plaintext, without TLS; mutual TLS unless named
    /// ([F103](../../../docs/src/features/plaintext-peer-lanes.md))
    ///
    /// For a network the deployment trusts and isolates, as the store comparison's other stores
    /// ran between their nodes. A node of such a deployment is rendered no `cluster.tls`, issued no
    /// leaf and loads no kernel `tls` module. It gives up what TLS proves: a peer's identity is its
    /// claim, anything that reaches a seed's control port may ask to join, and every byte between
    /// nodes travels in the clear. Fixed when the cluster is bootstrapped, since a TLS node and a
    /// plaintext one never form a lane.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plaintext_lanes: bool,
    /// The congestion control every node's object connections run under, and the bench's clients',
    /// or null for each host's; ~~BBR unless named~~ each host's unless named since
    /// [F113](../../../docs/src/features/slow-start-after-idle.md)
    /// ([F112](../../../docs/src/features/object-congestion.md))
    ///
    /// Rendered as each node's `networking.object_congestion` and
    /// `cluster.transport.object_congestion` when it names one. A node not running as root may take
    /// only a congestion control its host loaded and allows, so each node's unit loads its module and
    /// adds it to `net.ipv4.tcp_allowed_congestion_control` before the node starts; a host without it
    /// starts the node all the same, its object connections the host's. Neither is undone by
    /// `destroy`, as the `tls` module is not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_congestion: Option<String>,
    /// Whether a connection on every node's host starts again from a small window after an idle,
    /// the host's `net.ipv4.tcp_slow_start_after_idle`; false unless named, null for each host's own
    /// ([F113](../../../docs/src/features/slow-start-after-idle.md))
    ///
    /// An object's bytes come in bursts with idles between them, and while the kernel's setting is
    /// its default of 1 a connection idle past its retransmission timeout starts its next burst
    /// from a window of ten segments: a put at one in flight across hosts had a p99 twice as far
    /// from its median for it. Each node's host keeps the setting in a file of the node's unit,
    /// `/etc/sysctl.d/60-<unit>.conf`, written and applied before the node starts, and `destroy`
    /// removes the file and puts back the host's own value once no other Shoal unit's file is
    /// there. It is the host's: every connection there takes it, and a client on a host no node
    /// shares keeps its host's own.
    #[serde(
        default = "default_slow_start_after_idle",
        skip_serializing_if = "is_default_slow_start_after_idle"
    )]
    pub slow_start_after_idle: Option<bool>,
    /// The nodes `bootstrap` forms the cluster from, in placement order; every node if absent
    ///
    /// The first is the node that mints the cluster. A node listed in `nodes` but not here is
    /// one `add` can join later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap: Option<Vec<String>>,
    /// Every host this deployment may place a node on
    pub nodes: Vec<NodeSpec>,
}

/// An inventory's hosts keep every connection's window through an idle unless it names otherwise
/// ([F113](../../../docs/src/features/slow-start-after-idle.md))
fn default_slow_start_after_idle() -> Option<bool> {
    Some(false)
}

/// Whether an inventory's setting for its hosts' idle connections is the default, which it does
/// not write
///
/// # Arguments
///
/// * `setting` - What it names
fn is_default_slow_start_after_idle(setting: &Option<bool>) -> bool {
    *setting == Some(false)
}

/// The replication settings an inventory can name for every node, each as `shoal.yml` writes it
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicationSpec {
    /// How many entries of its log a group keeps behind its checkpoint for a slow copy
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_entries: Option<u64>,
    /// How many sealed WAL bytes a shard keeps for slow copies before it forces a snapshot and
    /// a purge (`64MiB`, `1GiB`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_bytes: Option<String>,
    /// How many sealed WAL bytes past `retained_bytes` a shard keeps while members take
    /// snapshots of its groups (`1GiB`, `0`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_bytes: Option<String>,
    /// How many bytes a second each node sends on snapshot streams, across every stream
    /// (`64MiB`, `0` for no limit)
    ///
    /// Rendered as `cluster.migration.stream_bytes_per_sec`. Throttling it is how the lab stages
    /// a set too large to send within the retention
    /// ([cluster testing](../../../docs/src/cluster-testing/correctness.md#15-round-14)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_bytes_per_sec: Option<String>,
    /// How large a WAL segment grows before it is sealed and merged into the archives (`40MiB`,
    /// `10MiB` before O149, and half of `retained_bytes` where that cannot hold two)
    ///
    /// Rendered as `cluster.replication.segment_bytes`, and left out unless named. A merge writes a
    /// segment's partitions into one block of its archive in key order, so a larger segment keeps a
    /// tablet's records together longer and rewrites a busy partition less often
    /// ([cluster testing](../../../docs/src/cluster-testing/performance.md#o64-in-round-14-the-journal-not-the-flush),
    /// [O149](../../../docs/src/appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_bytes: Option<String>,
    /// The smallest base record a merge writes fragments over rather than rewriting (`16KiB`)
    ///
    /// Rendered as `storage.default.filesystem.throughput_sensitive.fragment_min_bytes`
    /// ([F61](../../../docs/src/features/fragmented-partitions.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fragment_min_bytes: Option<String>,
    /// How many fragments a chain holds before a merge writes the partition whole, `0` for none
    ///
    /// Rendered as `storage.default.filesystem.throughput_sensitive.fragment_max_chain`
    /// ([F61](../../../docs/src/features/fragmented-partitions.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fragment_max_chain: Option<usize>,
    /// The most bytes a merge writes in one record of a sorted partition (`1MiB`)
    ///
    /// Rendered as `storage.default.filesystem.throughput_sensitive.max_record_bytes`: a partition
    /// past it is written as a base and the pieces its rows continue in
    /// ([F133](../../../docs/src/features/bounded-records.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_record_bytes: Option<String>,
    /// How many moves one member may be the source of, and the destination of, at once (`1`)
    ///
    /// Rendered as `cluster.rebalance.moves_per_node`: a rebuild onto a node takes this many of
    /// its sets at a time ([F56](../../../docs/src/features/cluster-rebuild.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moves_per_node: Option<u32>,
    /// How long one move may take, its snapshot and catch-up together (`30m`, `2h`)
    ///
    /// Rendered as `cluster.migration.timeout`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_timeout: Option<String>,
    /// How long one snapshot transfer may take (`5m`, `1h`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_timeout: Option<String>,
    /// Whether every node serves a strong read on a group it leads inside the leader's lease,
    /// without a round (`true`); the engine's `false` if absent
    ///
    /// Rendered as `cluster.replication.lease_reads`. It rests on every node's clock running at
    /// the leader's rate to within half the lease, and a node built before it refuses the key
    /// ([F100](../../../docs/src/features/lease-reads.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_reads: Option<bool>,
    /// How every node's shards write their WALs and make them durable: `buffered`, `direct` or
    /// `shared`; the engine's `buffered` if absent
    ///
    /// Rendered as `cluster.replication.wal_mode`. `direct` writes each batch into segments zero
    /// filled ahead, so a sync is the device's flush alone, and `shared` has a node's shards on a
    /// device share that flush, which a node refuses off XFS and ext4; a node built before it
    /// refuses the key ([F138](../../../docs/src/features/wal-segments-written-ahead.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_mode: Option<String>,
}

/// The WAL modes a node reads `cluster.replication.wal_mode` as
/// ([F138](../../../docs/src/features/wal-segments-written-ahead.md))
pub const WAL_MODES: [&str; 3] = ["buffered", "direct", "shared"];

/// A node of an inventory with everything the deployment needs resolved
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// The name the operator calls it by
    pub name: String,
    /// What ssh and scp are given
    pub target: String,
    /// The address peers and clients reach it at
    pub address: IpAddr,
    /// The group it named, if any
    pub group: Option<String>,
    /// The resources it is given
    pub resources: Resources,
    /// Where it keeps its data
    pub storage: NodeStorage,
    /// Its devices, the most specific list of its own, its group's and the deployment's
    pub devices: Vec<DeviceSpec>,
    /// Its WAL group commit delay, resolved over its group and the deployment, if any sets one
    pub wal_commit_delay: Option<String>,
    /// Its share of the groups' leads, resolved over its group, if either sets one
    pub lead_weight: Option<u32>,
    /// Where it stands, resolved over its group, the host its name when neither names one, and
    /// a rack and zone when either names them
    pub failure_domains: FailureDomains,
    /// The cpu its program is built for, resolved over its group and the deployment, if any
    /// sets one; the probe decides otherwise
    pub target_cpu: Option<String>,
    /// Whether another node of the deployment shares its machine, which is reached through the
    /// same ssh target
    pub colocated: bool,
    /// Where its program, configuration and keys live on its host: the deployment's remote
    /// directory, or a directory of its own under it when it shares its machine
    pub remote_dir: String,
    /// The systemd unit it runs as: the cluster's, or one of its own when it shares its machine
    pub unit: String,
}

impl Node {
    /// Where clients reach this node
    #[must_use]
    pub fn client_addr(&self, ports: &Ports) -> String {
        socket(self.address, ports.client)
    }

    /// Where control peers reach this node, which is what a seed names
    #[must_use]
    pub fn control_addr(&self, ports: &Ports) -> String {
        socket(self.address, ports.control)
    }
}

/// Write an address and a port the way a socket address parses
///
/// # Arguments
///
/// * `address` - The address
/// * `port` - The port
#[must_use]
pub fn socket(address: IpAddr, port: u16) -> String {
    std::net::SocketAddr::new(address, port).to_string()
}

impl Inventory {
    /// Read and validate an inventory
    ///
    /// # Arguments
    ///
    /// * `path` - The inventory file
    ///
    /// # Errors
    ///
    /// When the file cannot be read or parsed, or describes a cluster that cannot exist.
    pub fn load(path: &Path) -> color_eyre::Result<Self> {
        // the file as a cluster, then the program it deploys
        let inventory = Self::read(path)?;
        inventory.validate()?;
        Ok(inventory)
    }

    /// Read an inventory that describes a cluster without looking for its server program
    ///
    /// For a program that only talks to a deployed cluster, such as a client or a loader,
    /// which has no reason to hold the node binary it was deployed with.
    ///
    /// # Arguments
    ///
    /// * `path` - The inventory file
    ///
    /// # Errors
    ///
    /// When the file cannot be read or parsed, or describes a cluster that cannot exist.
    pub fn read(path: &Path) -> color_eyre::Result<Self> {
        // read and parse the file
        let raw = std::fs::read_to_string(path)
            .wrap_err_with(|| format!("failed to read the inventory {}", path.display()))?;
        let mut inventory: Inventory = serde_yaml::from_str(&raw)
            .wrap_err_with(|| format!("{} is not an inventory", path.display()))?;
        // a relative server or project path is relative to the inventory, not to wherever we
        // were run
        if let Some(parent) = path.parent() {
            for relative in [&mut inventory.server, &mut inventory.project] {
                if let Some(inner) = relative {
                    if inner.is_relative() {
                        *inner = parent.join(&inner);
                    }
                }
            }
        }
        inventory.validate_shape()?;
        Ok(inventory)
    }

    /// Refuse an inventory that describes a cluster that cannot exist, or names a program that
    /// has not been built
    ///
    /// # Errors
    ///
    /// Names the first thing wrong with it.
    pub fn validate(&self) -> color_eyre::Result<()> {
        // everything the file itself says
        self.validate_shape()?;
        // a server binary named is copied from here, so it has to be here
        if let Some(server) = &self.server {
            if !server.is_file() {
                bail!(
                    "the server program {} does not exist; build it first",
                    server.display()
                );
            }
            // and it has to be a program: a source file passes the check above and dies on
            // every host
            if !is_executable(server) {
                bail!(
                    "the server program {} is not executable; name the built node program, not its source",
                    server.display()
                );
            }
        }
        // a project named has to be a directory with a manifest; what it defines is judged
        // when it is built
        if let Some(project) = &self.project {
            if !project.join("Cargo.toml").is_file() {
                bail!(
                    "the project {} is not a Rust project: it has no Cargo.toml",
                    project.display()
                );
            }
        }
        Ok(())
    }

    /// Refuse an inventory that describes a cluster that cannot exist, without looking for the
    /// server program
    ///
    /// The wizard judges a draft with this, since an inventory is commonly written before the
    /// program it names is built.
    ///
    /// # Errors
    ///
    /// Names the first thing wrong with it.
    pub fn validate_shape(&self) -> color_eyre::Result<()> {
        // the name is part of a unit name and a path on every host
        if !is_plain_name(&self.name) {
            bail!(
                "the cluster name {:?} has to be non-empty ascii letters, digits, '-' or '_'",
                self.name
            );
        }
        // the program comes from one place: a build the operator made, or a project
        if self.server.is_some() && self.project.is_some() {
            bail!("server and project are both set; name the built program or the project it is built from, not both");
        }
        // the control group is one, three or five voters and nothing else
        if !matches!(self.control_voters, 1 | 3 | 5) {
            bail!(
                "control_voters is {}; a control group has 1, 3 or 5 voters",
                self.control_voters
            );
        }
        // a factor of zero places nothing
        if self.replication_factor == 0 {
            bail!("replication_factor has to be at least 1");
        }
        // a congestion control is a short word a kernel names, which every node's unit writes into a
        // command line (F112)
        if let Some(name) = &self.object_congestion {
            if !shoal::shared::sockets::is_congestion_name(name) {
                bail!(
                    "object_congestion is {name:?}; a congestion control is named by lowercase \
                     letters, digits and '_', at most {} of them, or null for each host's",
                    shoal::shared::sockets::CONGESTION_NAME_MAX
                );
            }
        }
        // every user's name is part of a file in the local state, and is one principal, once
        let mut users = BTreeSet::new();
        for user in &self.users {
            if !is_plain_name(user) {
                bail!("the user {user:?} has to be non-empty ascii letters, digits, '-' or '_'");
            }
            if *user == self.admin {
                bail!("the user {user:?} is the admin, which every node accepts already");
            }
            if !users.insert(user.as_str()) {
                bail!("the user {user:?} is listed twice");
            }
        }
        // every name is unique, since it keys the local state
        let mut names = BTreeSet::new();
        for node in &self.nodes {
            if !names.insert(node.name.as_str()) {
                bail!("the node {:?} is listed twice", node.name);
            }
        }
        // every address that is given is unique: nodes sharing a machine listen on addresses of
        // their own, and every other node is a machine of its own
        let mut addresses = BTreeSet::new();
        for address in self.nodes.iter().filter_map(|node| node.address) {
            if !addresses.insert(address) {
                bail!("the address {address} is listed twice");
            }
        }
        // the bootstrap set names nodes that exist, once each
        let bootstrap = self.bootstrap_names();
        if bootstrap.is_empty() {
            bail!("a cluster needs at least one node to bootstrap");
        }
        let mut seen = BTreeSet::new();
        for name in &bootstrap {
            if !names.contains(name.as_str()) {
                bail!("bootstrap names {name:?}, which is not in nodes");
            }
            if !seen.insert(name.as_str()) {
                bail!("bootstrap names {name:?} twice");
            }
        }
        // initialize places every tablet at the factor over the bootstrap set, so it has to fit
        if self.replication_factor as usize > bootstrap.len() {
            bail!(
                "replication_factor is {} but bootstrap forms the cluster from {} node{}",
                self.replication_factor,
                bootstrap.len(),
                if bootstrap.len() == 1 { "" } else { "s" }
            );
        }
        // the three ports are three listeners on the same host
        let ports = [self.ports.client, self.ports.peer, self.ports.control];
        if ports.iter().collect::<BTreeSet<_>>().len() != ports.len() {
            bail!("the client, peer and control ports have to differ");
        }
        // a user name that is one word a shell and useradd both take
        if let Some(user) = &self.user {
            if user.is_empty()
                || user.starts_with('-')
                || !user
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
            {
                bail!("user {user:?} has to be lowercase ascii letters, digits, '-' or '_'");
            }
        }
        // a duration the engine can read: a whole number and one of its four units
        if let Some(retire_after) = &self.retire_after {
            let split = retire_after
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(retire_after.len());
            let (number, unit) = retire_after.split_at(split);
            if number.is_empty() || !matches!(unit, "ms" | "s" | "m" | "h") {
                bail!("retire_after is {retire_after:?}; write it as 500ms, 15s, 5m or 1h");
            }
        }
        // the replication settings: a snapshot deadline the engine can read, and a byte size
        if let Some(replication) = &self.replication {
            if replication.moves_per_node == Some(0) {
                bail!("replication.moves_per_node is 0; a plan needs at least one move per member at a time");
            }
            for (key, timeout) in [
                ("snapshot_timeout", &replication.snapshot_timeout),
                ("migration_timeout", &replication.migration_timeout),
            ] {
                if let Some(timeout) = timeout {
                    let split = timeout
                        .find(|c: char| !c.is_ascii_digit())
                        .unwrap_or(timeout.len());
                    let (number, unit) = timeout.split_at(split);
                    if number.is_empty() || !matches!(unit, "ms" | "s" | "m" | "h") {
                        bail!("replication.{key} is {timeout:?}; write it as 90s, 5m or 1h");
                    }
                }
            }
            // both byte sizes the same way the engine parses them
            for (key, bytes) in [
                ("retained_bytes", &replication.retained_bytes),
                ("hold_bytes", &replication.hold_bytes),
                ("stream_bytes_per_sec", &replication.stream_bytes_per_sec),
                ("segment_bytes", &replication.segment_bytes),
                ("fragment_min_bytes", &replication.fragment_min_bytes),
                ("max_record_bytes", &replication.max_record_bytes),
            ] {
                if let Some(bytes) = bytes {
                    if byte_unit::Byte::parse_str(bytes, true).is_err() {
                        bail!("replication.{key} is {bytes:?}; write it as 64MiB or 1GiB");
                    }
                }
            }
            if replication.retained_entries == Some(0) {
                bail!("replication.retained_entries is 0; a group has to keep some log");
            }
            // a WAL mode the engine reads by name, judged here rather than at every node's start
            if let Some(mode) = &replication.wal_mode {
                if !WAL_MODES.contains(&mode.as_str()) {
                    bail!("replication.wal_mode is {mode:?}; it is one of buffered, direct or shared");
                }
            }
        }
        // the failover base the same way, and at least the 100ms the engine requires
        if let Some(failover) = &self.failover {
            let split = failover
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(failover.len());
            let (number, unit) = failover.split_at(split);
            let millis = number.parse::<u64>().ok().and_then(|number| match unit {
                "ms" => Some(number),
                "s" => number.checked_mul(1_000),
                "m" => number.checked_mul(60_000),
                _ => None,
            });
            match millis {
                Some(millis) if millis >= 100 => {}
                Some(_) => {
                    bail!("failover is {failover:?}; the engine needs at least 100ms");
                }
                None => {
                    bail!("failover is {failover:?}; write it as 1500ms, 2s or 1m");
                }
            }
        }
        // a WAL commit delay wherever it is set: a duration the engine reads, at most its 10ms
        let delays = std::iter::once(("the deployment".to_string(), self.wal_commit_delay.as_ref()))
            .chain(self.groups.iter().map(|(name, group)| {
                (format!("group {name}"), group.wal_commit_delay.as_ref())
            }))
            .chain(self.nodes.iter().map(|node| {
                (format!("node {}", node.name), node.wal_commit_delay.as_ref())
            }));
        for (level, delay) in delays {
            let Some(delay) = delay else { continue };
            let split = delay
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(delay.len());
            let (number, unit) = delay.split_at(split);
            // the units the engine's durations take, of which only milliseconds fit under 10ms
            let millis = number.parse::<u64>().ok().and_then(|number| match unit {
                "ms" => Some(number),
                "s" => number.checked_mul(1_000),
                _ => None,
            });
            match millis {
                Some(millis) if millis <= 10 => {}
                Some(_) => {
                    bail!("wal_commit_delay of {level} is {delay:?}; the engine takes at most 10ms");
                }
                None => {
                    bail!("wal_commit_delay of {level} is {delay:?}; write it as 3ms");
                }
            }
        }
        // a group name is a key an operator types, so it is held to the cluster name's alphabet
        for name in self.groups.keys() {
            if !is_plain_name(name) {
                bail!("the group name {name:?} has to be non-empty ascii letters, digits, '-' or '_'");
            }
        }
        // a root's media is named beside its directory, at whichever level names it (item 541)
        if let Some(storage) = &self.storage {
            storage.check_media("the deployment")?;
        }
        for (name, group) in &self.groups {
            if let Some(storage) = &group.storage {
                storage.check_media(&format!("the group {name:?}"))?;
            }
        }
        for spec in &self.nodes {
            if let Some(storage) = &spec.storage {
                storage.check_media(&format!("the node {:?}", spec.name))?;
            }
        }
        // the remote directory is removed whole by destroy, so it is held to the storage rules
        let remote_dir = self.remote_dir();
        check_dir("remote_dir", &remote_dir)?;
        for spec in &self.nodes {
            // a group named has to exist
            if let Some(group) = &spec.group {
                if !self.groups.contains_key(group) {
                    bail!("the node {:?} names the group {group:?}, which is not in groups", spec.name);
                }
            }
            // every domain it stands in is one the engine accepts, wherever it was named
            // ([F81](../../../docs/src/features/failure-domains.md))
            if let Err(why) = self.resolve_failure_domains(spec).check() {
                bail!("the node {:?}: {why}", spec.name);
            }
            // and every directory it resolves is one destroy and --wipe can delete safely, clear of
            // the deployment's remote directory and of its own, which differ when it shares its
            // machine
            let (storage, _) = self.resolve_storage(spec);
            let own_dir = self.node_remote_dir(spec);
            for (field, path) in [("latency", &storage.latency), ("throughput", &storage.throughput)] {
                let what = format!("the node {:?}'s {field} storage", spec.name);
                check_dir(&what, path)?;
                check_clear_of(&what, path, &remote_dir)?;
                if own_dir != remote_dir {
                    check_clear_of(&what, path, &own_dir)?;
                }
            }
            // every device is one the engine serves, clear of every root, of every other device
            // and of the remote directory, and an object cpu runs it (F85)
            let devices = self.resolve_devices(spec);
            let (resources, _) = self.resolve_resources(spec);
            if !devices.is_empty() && resources.object_cpus.is_empty() {
                bail!(
                    "the node {:?} has {} devices and its resources name no object_cpus; object \
                     work runs on cpus of its own",
                    spec.name,
                    devices.len()
                );
            }
            for (index, device) in devices.iter().enumerate() {
                let path = device.path.to_string_lossy().into_owned();
                let what = format!("the node {:?}'s device {path}", spec.name);
                if let Err(why) = device.check() {
                    bail!("the node {:?}: {why}", spec.name);
                }
                check_dir(&what, &path)?;
                check_clear_of(&what, &path, &remote_dir)?;
                // destroy deletes the remote directory whole, which would empty a device inside it
                // whatever it held; a device is emptied only when it holds Shoal's marker
                if is_within(&path, &remote_dir) {
                    bail!("{what} is inside {remote_dir}, which destroy deletes whole; a device is a disk of its own");
                }
                for root in [&storage.latency, &storage.throughput] {
                    if is_within(&path, root) || is_within(root, &path) {
                        bail!("{what} is in or around its storage {root}; a device is a disk of its own");
                    }
                }
                for other in &devices[..index] {
                    let other = other.path.to_string_lossy();
                    if is_within(&path, &other) || is_within(&other, &path) {
                        bail!("{what} is in or around its device {other}");
                    }
                }
                // a journal on another device is a directory of its own on an SSD of the node,
                // clear of every root, of every device and of the remote directory (F91)
                if let Some(journal) = &device.journal {
                    let journal = journal.to_string_lossy().into_owned();
                    let what = format!("the node {:?}'s journal {journal} for its device {path}", spec.name);
                    check_dir(&what, &journal)?;
                    check_clear_of(&what, &journal, &remote_dir)?;
                    if is_within(&journal, &remote_dir) {
                        bail!("{what} is inside {remote_dir}, which destroy deletes whole; a journal is on an SSD of its own");
                    }
                    for root in [&storage.latency, &storage.throughput] {
                        if is_within(&journal, root) || is_within(root, &journal) {
                            bail!("{what} is in or around its storage {root}; a journal is a directory of its own");
                        }
                    }
                    for other in &devices {
                        let other = other.path.to_string_lossy();
                        if is_within(&journal, &other) || is_within(&other, &journal) {
                            bail!("{what} is in or around its device {other}");
                        }
                    }
                }
            }
            // one directory is one device, which two media cannot both describe (F175)
            if let (true, Some(latency), Some(throughput)) =
                (storage.latency == storage.throughput, storage.latency_media, storage.throughput_media)
            {
                if latency != throughput {
                    bail!(
                        "the node {:?}'s latency and throughput storage are both {} but name its media {latency:?} \
                         and {throughput:?}; name one media for a directory",
                        spec.name,
                        storage.latency
                    );
                }
            }
            // two roots one inside the other would be deleted and locked twice
            if storage.latency != storage.throughput
                && (is_within(&storage.latency, &storage.throughput)
                    || is_within(&storage.throughput, &storage.latency))
            {
                bail!(
                    "the node {:?}'s latency storage {} and throughput storage {} are nested; \
                     give them the same directory or two apart",
                    spec.name,
                    storage.latency,
                    storage.throughput
                );
            }
        }
        // nodes that share a machine take none of each other's cpus, roots or devices
        self.check_shared_machines()?;
        // and the domains nest: one machine in one rack and zone, one rack in one zone
        self.check_domains_nest()
    }

    /// Refuse nodes that share a machine and would take each other's cpus, roots or devices
    ///
    /// What can be judged from the file alone: each such node names how many cores it runs
    /// shards on, puts its control thread on a cpu of its own, keeps its object cpus off every
    /// other node's, and keeps its directories and devices apart from theirs. Which cpus each
    /// node's shards then take depends on the machine's topology, which the hosts' probe judges
    /// before anything is deployed ([`super::machines`]).
    ///
    /// # Errors
    ///
    /// Names the two nodes and what they share.
    fn check_shared_machines(&self) -> color_eyre::Result<()> {
        for (target, specs) in self.machines() {
            // a machine with one node has nothing to share
            if specs.len() < 2 {
                continue;
            }
            // what each node takes: its cores, its control cpu, its object cpus, its paths
            let mut taken: Vec<(&NodeSpec, Resources, Vec<String>)> = Vec::with_capacity(specs.len());
            for spec in specs {
                let (resources, _) = self.resolve_resources(spec);
                // a node with no core count takes every core the machine has
                if resources.cores.is_none() {
                    bail!(
                        "the node {:?} shares the machine reached as {target} and names no \
                         resources.cores; a node sharing its machine names how many cores it runs \
                         shards on, and exclude_cores keeps it off the others'",
                        spec.name
                    );
                }
                // its roots and its devices, which no other node on the machine may touch
                let (storage, _) = self.resolve_storage(spec);
                let mut paths = storage.roots();
                paths.extend(
                    self.resolve_devices(spec)
                        .iter()
                        .map(|device| device.path.to_string_lossy().into_owned()),
                );
                // and its devices' journals, each claimed by one node (F91)
                let mut journals: Vec<String> = self
                    .resolve_devices(spec)
                    .iter()
                    .filter_map(|device| device.journal.as_ref().map(|journal| journal.to_string_lossy().into_owned()))
                    .collect();
                journals.sort_unstable();
                journals.dedup();
                paths.extend(journals);
                paths.push(self.node_remote_dir(spec));
                taken.push((spec, resources, paths));
            }
            // every pair, once
            for (index, (first, first_resources, first_paths)) in taken.iter().enumerate() {
                for (second, second_resources, second_paths) in &taken[index + 1..] {
                    // two control threads may share a core, each node keeping its shards off it, as
                    // X3's and X8's loopback nodes did; which cpus each node's shards land on is
                    // judged against the machine's topology at deploy (`machines::check`)
                    // an object cpu of one that the other runs object work or its control thread on
                    for (left, left_resources, right, right_resources) in [
                        (first, first_resources, second, second_resources),
                        (second, second_resources, first, first_resources),
                    ] {
                        let right_control = right_resources.control_core.unwrap_or(0);
                        for cpu in &left_resources.object_cpus {
                            if right_resources.object_cpus.contains(cpu) || *cpu == right_control {
                                bail!(
                                    "the nodes {:?} and {:?} share the machine reached as \
                                     {target} and {:?} runs object work on cpu {cpu}, which {:?} \
                                     also uses; nodes sharing a machine keep their cpus apart",
                                    left.name,
                                    right.name,
                                    left.name,
                                    right.name
                                );
                            }
                        }
                    }
                    // a root, a device or a remote directory of one in or around the other's
                    for left in first_paths {
                        for right in second_paths {
                            if is_within(left, right) || is_within(right, left) {
                                bail!(
                                    "the nodes {:?} and {:?} share the machine reached as \
                                     {target} and {:?}'s {left} is in or around {:?}'s {right}; \
                                     nodes sharing a machine keep their data and devices apart",
                                    first.name,
                                    second.name,
                                    first.name,
                                    second.name
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Refuse a host whose nodes stand in two racks or zones, and a rack named in two zones
    ///
    /// The engine reads each level's names on their own and never across members, so a host
    /// placed in two racks would read as two racks where one machine stands. Every level a node
    /// leaves out counts as left out here too, so a node naming a rack and another on its host
    /// naming none are refused alike ([F83](../../../docs/src/features/rack-and-zone-domains.md)).
    ///
    /// # Errors
    ///
    /// Names the two nodes that disagree, and the level they disagree at.
    fn check_domains_nest(&self) -> color_eyre::Result<()> {
        // the rack and zone the first node on each host put it in, and that node
        let mut hosts: BTreeMap<String, (&str, Option<String>, Option<String>)> = BTreeMap::new();
        // the zone the first node in each named rack put it in, and that node
        let mut racks: BTreeMap<String, (&str, Option<String>)> = BTreeMap::new();
        for spec in &self.nodes {
            let domains = self.resolve_failure_domains(spec);
            // the host always resolves, to the node's name when nothing names one
            let host = domains.host.clone().unwrap_or_else(|| spec.name.clone());
            let placed = (domains.rack.clone(), domains.zone.clone());
            if let Some((first, rack, zone)) = hosts.get(&host) {
                // a second node on this machine has to stand where the first does
                if (rack, zone) != (&placed.0, &placed.1) {
                    bail!(
                        "the nodes {first:?} and {:?} stand on the host {host:?} in two places: \
                         {} and {}; one machine stands in one rack and one zone",
                        spec.name,
                        describe_place(rack.as_deref(), zone.as_deref()),
                        describe_place(placed.0.as_deref(), placed.1.as_deref())
                    );
                }
            } else {
                hosts.insert(host, (spec.name.as_str(), placed.0.clone(), placed.1.clone()));
            }
            // a rack named belongs to one zone
            if let Some(rack) = placed.0 {
                if let Some((first, zone)) = racks.get(&rack) {
                    if *zone != placed.1 {
                        bail!(
                            "the nodes {first:?} and {:?} put the rack {rack:?} in two zones: {} \
                             and {}; a rack's name is the cluster's, so name racks in different \
                             zones apart",
                            spec.name,
                            zone.as_deref().unwrap_or("none"),
                            placed.1.as_deref().unwrap_or("none")
                        );
                    }
                } else {
                    racks.insert(rack, (spec.name.as_str(), placed.1));
                }
            }
        }
        Ok(())
    }

    /// The directory a node's data lives under when nothing names one
    ///
    /// A node alone on its machine keeps it under the deployment's remote directory, and one
    /// sharing its machine under a directory of its own there, so two nodes never claim one root.
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn default_data_dir(&self, spec: &NodeSpec) -> String {
        format!("{}/data", self.node_remote_dir(spec))
    }

    /// The other nodes of the deployment reached through the same ssh target as one
    ///
    /// A target is a machine: nodes that share one share its cpus, its disks and its systemd, so
    /// each is given a unit, a remote directory and listeners of its own. Two targets that reach
    /// one machine are refused when the hosts are probed, rather than treated as two machines.
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn machine_mates<'a>(&'a self, spec: &NodeSpec) -> Vec<&'a NodeSpec> {
        // every other node whose ssh target is this one's
        self.nodes
            .iter()
            .filter(|other| other.name != spec.name && other.target() == spec.target())
            .collect()
    }

    /// Whether a node shares its machine with another node of the deployment
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn colocated(&self, spec: &NodeSpec) -> bool {
        !self.machine_mates(spec).is_empty()
    }

    /// Every machine the deployment places a node on, by its ssh target, with its nodes in
    /// inventory order
    #[must_use]
    pub fn machines(&self) -> BTreeMap<String, Vec<&NodeSpec>> {
        // nodes grouped by the target that reaches them
        let mut machines: BTreeMap<String, Vec<&NodeSpec>> = BTreeMap::new();
        for spec in &self.nodes {
            machines.entry(spec.target().to_string()).or_default().push(spec);
        }
        machines
    }

    /// Where one node's program, configuration and keys live on its host
    ///
    /// The deployment's remote directory for a node alone on its machine, exactly as before nodes
    /// could share one, and `<remote_dir>/<node>` for one that shares it.
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn node_remote_dir(&self, spec: &NodeSpec) -> String {
        if self.colocated(spec) {
            format!("{}/{}", self.remote_dir(), spec.name)
        } else {
            self.remote_dir()
        }
    }

    /// The systemd unit one node runs as
    ///
    /// The cluster's unit for a node alone on its machine, so `shoal-tmdb` stays `shoal-tmdb`, and
    /// `shoal-<cluster>-<node>.service` for one that shares it.
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn node_unit_name(&self, spec: &NodeSpec) -> String {
        if self.colocated(spec) {
            format!("shoal-{}-{}.service", self.name, spec.name)
        } else {
            self.unit_name()
        }
    }

    /// The unit a node of this name runs as, the cluster's when the inventory no longer lists it
    ///
    /// A node the state recorded and the inventory dropped was deployed before it was dropped,
    /// and nothing renamed its unit, so the cluster's is the best answer left.
    ///
    /// # Arguments
    ///
    /// * `name` - The node's inventory name
    #[must_use]
    pub fn unit_name_of(&self, name: &str) -> String {
        self.nodes
            .iter()
            .find(|spec| spec.name == name)
            .map_or_else(|| self.unit_name(), |spec| self.node_unit_name(spec))
    }

    /// The remote directory a node of this name lives under, the deployment's when the inventory
    /// no longer lists it
    ///
    /// # Arguments
    ///
    /// * `name` - The node's inventory name
    #[must_use]
    pub fn remote_dir_of(&self, name: &str) -> String {
        self.nodes
            .iter()
            .find(|spec| spec.name == name)
            .map_or_else(|| self.remote_dir(), |spec| self.node_remote_dir(spec))
    }

    /// Every unit a node of this deployment runs as, once each
    #[must_use]
    pub fn unit_names(&self) -> Vec<String> {
        // each node's own, deduplicated since nodes alone on their machines share the cluster's
        let names: BTreeSet<String> = self.nodes.iter().map(|spec| self.node_unit_name(spec)).collect();
        names.into_iter().collect()
    }

    /// The group a node names, if it names one that exists
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    fn group_of(&self, spec: &NodeSpec) -> Option<(&String, &GroupSpec)> {
        spec.group
            .as_ref()
            .and_then(|name| self.groups.get_key_value(name))
    }

    /// Resolve where a node keeps its data, field by field over its group and the deployment
    ///
    /// Needs no address, so validation and destroy use it as well as [`Inventory::node`].
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_storage(&self, spec: &NodeSpec) -> (NodeStorage, [Source; 2]) {
        // the three levels, most specific first, each with the source it would report
        let group = self.group_of(spec);
        let levels: [(Option<&StorageSpec>, Source); 3] = [
            (spec.storage.as_ref(), Source::Node),
            (
                group.and_then(|(_, group)| group.storage.as_ref()),
                Source::Group(group.map(|(name, _)| name.clone()).unwrap_or_default()),
            ),
            (self.storage.as_ref(), Source::Deployment),
        ];
        // the first level that sets a directory wins it, with the media that level names beside it, so a
        // media never describes a directory another level named (item 541)
        let pick = |field: fn(&StorageSpec) -> Option<&String>, media: fn(&StorageSpec) -> Option<Media>| {
            levels.iter().find_map(|(level, source)| {
                level.and_then(|level| field(level).map(|path| (trim_dir(path), source.clone(), media(level))))
            })
        };
        // latency falls back to the remote directory, and throughput to latency, with its media
        let (latency, latency_source, latency_media) = pick(|level| level.latency.as_ref(), |level| level.latency_media)
            .unwrap_or_else(|| (self.default_data_dir(spec), Source::Default, None));
        let (throughput, throughput_source, throughput_media) =
            pick(|level| level.throughput.as_ref(), |level| level.throughput_media)
                .unwrap_or_else(|| (latency.clone(), latency_source.clone(), latency_media));
        (
            NodeStorage {
                latency,
                throughput,
                latency_media,
                throughput_media,
            },
            [latency_source, throughput_source],
        )
    }

    /// Resolve the resources a node is given: its own, its group's or the deployment's, whole
    ///
    /// Whole rather than field by field because `memory` has a default, so a level that names
    /// no memory cannot be told from one that names four gibibytes.
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_resources(&self, spec: &NodeSpec) -> (Resources, Source) {
        // the node's own, then its group's, then the deployment's
        if let Some(resources) = &spec.resources {
            return (resources.clone(), Source::Node);
        }
        if let Some((name, GroupSpec {
            resources: Some(resources),
            ..
        })) = self.group_of(spec)
        {
            return (resources.clone(), Source::Group(name.clone()));
        }
        (self.resources.clone(), Source::Deployment)
    }

    /// Resolve a node's WAL group commit delay: its own, its group's or the deployment's
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_wal_commit_delay(&self, spec: &NodeSpec) -> Option<String> {
        // the most specific level that sets it wins
        spec.wal_commit_delay
            .clone()
            .or_else(|| {
                self.group_of(spec)
                    .and_then(|(_, group)| group.wal_commit_delay.clone())
            })
            .or_else(|| self.wal_commit_delay.clone())
    }

    /// Resolve a node's lead weight: its own or its group's
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_lead_weight(&self, spec: &NodeSpec) -> Option<u32> {
        // the node's own wins over its group's
        spec.lead_weight.or_else(|| {
            self.group_of(spec)
                .and_then(|(_, group)| group.lead_weight)
        })
    }

    /// Resolve where a node stands: its own host, its group's, or its name, and its own rack
    /// and zone or its group's
    ///
    /// Field by field, as storage is, so a level a node leaves out is its group's. The host
    /// falls back to the node's name, which is the machine's in every inventory that gives one
    /// node a host; nodes sharing one machine name it, in the node or in a group
    /// ([F81](../../../docs/src/features/failure-domains.md)). A rack or zone that neither names
    /// is left out, and the engine reads it as the level below's
    /// ([F83](../../../docs/src/features/rack-and-zone-domains.md)).
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_failure_domains(&self, spec: &NodeSpec) -> FailureDomains {
        // the group's domains, if it names any
        let group = self
            .group_of(spec)
            .and_then(|(_, group)| group.failure_domains.as_ref());
        // a level's name, the node's own over its group's
        let level = |pick: fn(&FailureDomains) -> &Option<String>| {
            spec.failure_domains
                .as_ref()
                .and_then(|domains| pick(domains).clone())
                .or_else(|| group.and_then(|domains| pick(domains).clone()))
        };
        // the host falls back to the node's name; a rack or zone named nowhere stays out
        FailureDomains {
            host: Some(level(|domains| &domains.host).unwrap_or_else(|| spec.name.clone())),
            rack: level(|domains| &domains.rack),
            zone: level(|domains| &domains.zone),
        }
    }

    /// The names bootstrap forms the cluster from, in placement order
    #[must_use]
    pub fn bootstrap_names(&self) -> Vec<String> {
        match &self.bootstrap {
            Some(names) => names.clone(),
            None => self.nodes.iter().map(|node| node.name.clone()).collect(),
        }
    }

    /// Where the node's files live on every host
    #[must_use]
    pub fn remote_dir(&self) -> String {
        self.remote_dir
            .clone()
            .unwrap_or_else(|| format!("/opt/shoal-deploy/{}", self.name))
    }

    /// The systemd unit every node of this cluster runs as
    #[must_use]
    pub fn unit_name(&self) -> String {
        format!("shoal-{}.service", self.name)
    }

    /// The file name a built server program is copied to on every host, if one is named
    ///
    /// # Errors
    ///
    /// When the server path names no file.
    pub fn server_name(&self) -> color_eyre::Result<Option<String>> {
        self.server
            .as_ref()
            .map(|server| {
                server
                    .file_name()
                    .and_then(|name| name.to_str())
                    .map(str::to_string)
                    .ok_or_else(|| eyre!("{} names no file", server.display()))
            })
            .transpose()
    }

    /// Resolve the cpu a node's program is built for: its own, its group's or the deployment's
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_target_cpu(&self, spec: &NodeSpec) -> Option<String> {
        // the most specific level that sets it wins
        spec.target_cpu
            .clone()
            .or_else(|| {
                self.group_of(spec)
                    .and_then(|(_, group)| group.target_cpu.clone())
            })
            .or_else(|| self.target_cpu.clone())
    }

    /// A node's devices: its own list, else its group's, else the deployment's, else none
    ///
    /// A list is taken whole, never merged, so a node that names devices names all of them
    /// ([F85](../../../docs/src/features/devices-and-pools.md)).
    ///
    /// # Arguments
    ///
    /// * `spec` - The node
    #[must_use]
    pub fn resolve_devices(&self, spec: &NodeSpec) -> Vec<DeviceSpec> {
        spec.devices
            .clone()
            .or_else(|| self.group_of(spec).and_then(|(_, group)| group.devices.clone()))
            .or_else(|| self.devices.clone())
            .unwrap_or_default()
    }

    /// Resolve one node by name
    ///
    /// # Arguments
    ///
    /// * `name` - The node's name
    ///
    /// # Errors
    ///
    /// When no node has that name, or its address cannot be resolved.
    pub fn node(&self, name: &str) -> color_eyre::Result<Node> {
        // find the node the operator named
        let spec = self
            .nodes
            .iter()
            .find(|node| node.name == name)
            .ok_or_else(|| eyre!("the inventory lists no node named {name:?}"))?;
        // an address given wins, otherwise resolve the name here
        let address = match spec.address {
            Some(address) => address,
            None => resolve(&spec.name)?,
        };
        // what it runs with and where it keeps its data, over its group and the deployment
        let (resources, _) = self.resolve_resources(spec);
        let (storage, _) = self.resolve_storage(spec);
        Ok(Node {
            name: spec.name.clone(),
            target: spec.target().to_string(),
            address,
            group: spec.group.clone(),
            resources,
            storage,
            devices: self.resolve_devices(spec),
            wal_commit_delay: self.resolve_wal_commit_delay(spec),
            lead_weight: self.resolve_lead_weight(spec),
            failure_domains: self.resolve_failure_domains(spec),
            target_cpu: self.resolve_target_cpu(spec),
            colocated: self.colocated(spec),
            remote_dir: self.node_remote_dir(spec),
            unit: self.node_unit_name(spec),
        })
    }

    /// Resolve every node bootstrap forms the cluster from, in placement order
    ///
    /// # Errors
    ///
    /// When a node's address cannot be resolved, or two resolve to the same address.
    pub fn bootstrap_nodes(&self) -> color_eyre::Result<Vec<Node>> {
        // resolve each one in order
        let nodes = self
            .bootstrap_names()
            .iter()
            .map(|name| self.node(name))
            .collect::<color_eyre::Result<Vec<_>>>()?;
        // two names on one address would be two nodes on one host sharing ports
        let mut addresses = BTreeSet::new();
        for node in &nodes {
            if !addresses.insert(node.address) {
                bail!("{} resolves to {}, which another node already has", node.name, node.address);
            }
        }
        Ok(nodes)
    }
}

/// Whether a name is non-empty ascii letters, digits, '-' or '_'
///
/// # Arguments
///
/// * `name` - The name
#[must_use]
pub fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Where a node stands above its host, as a refusal names it
///
/// # Arguments
///
/// * `rack` - The rack it names, if one
/// * `zone` - The zone it names, if one
fn describe_place(rack: Option<&str>, zone: Option<&str>) -> String {
    // a level left out is said to be, so "no rack" and a rack named read apart
    format!(
        "rack {} in zone {}",
        rack.map_or_else(|| "none".to_string(), |rack| format!("{rack:?}")),
        zone.map_or_else(|| "none".to_string(), |zone| format!("{zone:?}"))
    )
}

/// A directory as it is written into a node's file, without a trailing slash
///
/// # Arguments
///
/// * `path` - The directory as the inventory wrote it
fn trim_dir(path: &str) -> String {
    // "/mnt/nvme/shoal/" and "/mnt/nvme/shoal" are one root, and "/" stays itself for the check
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        path.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Refuse a directory `destroy` and `--wipe` could not delete safely
///
/// Every directory a node is given is removed whole with `rm -rf`, so it has to be absolute,
/// free of `..`, and at least two components deep: `/` and `/mnt` are refused by name.
///
/// # Arguments
///
/// * `what` - What the directory is, for the message
/// * `path` - The directory
///
/// # Errors
///
/// Names the rule it breaks.
pub fn check_dir(what: &str, path: &str) -> color_eyre::Result<()> {
    // relative to what? every host starts ssh somewhere else
    let parsed = Path::new(path);
    if !parsed.is_absolute() {
        bail!("{what} is {path:?}; it has to be an absolute path");
    }
    // a `..` would put the directory somewhere its name does not say
    if parsed
        .components()
        .any(|component| matches!(component, Component::ParentDir | Component::CurDir))
    {
        bail!("{what} is {path:?}; it may not contain '.' or '..'");
    }
    // destroy deletes it whole, so it may not be a whole filesystem's top
    let depth = parsed
        .components()
        .filter(|component| matches!(component, Component::Normal(_)))
        .count();
    if depth < 2 {
        bail!("{what} is {path:?}; it has to be at least two directories deep, like /mnt/shoal, since destroy deletes it");
    }
    Ok(())
}

/// Refuse a storage directory that overlaps the node's program or its keys
///
/// # Arguments
///
/// * `what` - What the directory is, for the message
/// * `path` - The directory
/// * `remote_dir` - The node's remote directory
///
/// # Errors
///
/// When the directory is the remote directory, holds it, or is inside `bin` or `tls`.
fn check_clear_of(what: &str, path: &str, remote_dir: &str) -> color_eyre::Result<()> {
    // the remote directory itself, or anything that holds it: wiping the data would take the
    // program, the configuration and the keys with it
    if is_within(remote_dir, path) {
        bail!("{what} is {path}, which holds {remote_dir}; give the data a directory of its own");
    }
    // the program's and the keys' directories are rewritten on every deploy
    for sub in ["bin", "tls"] {
        let reserved = format!("{remote_dir}/{sub}");
        if is_within(path, &reserved) || is_within(&reserved, path) {
            bail!("{what} is {path}, which overlaps {reserved}");
        }
    }
    Ok(())
}

/// Whether one directory is another or inside it, by whole components
///
/// # Arguments
///
/// * `inner` - The directory that may be inside
/// * `outer` - The directory that may hold it
#[must_use]
pub fn is_within(inner: &str, outer: &str) -> bool {
    Path::new(inner).starts_with(Path::new(outer))
}

/// Whether a file is one a host could run
///
/// Only the owner, group and other execute bits are read, which is what `install -m 0755` keeps
/// on every host; off unix every file is taken as runnable.
///
/// # Arguments
///
/// * `path` - The file
#[must_use]
pub fn is_executable(path: &Path) -> bool {
    // a file with any execute bit set, on unix
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    }
    // anywhere else, a file
    #[cfg(not(unix))]
    {
        path.is_file()
    }
}

/// Every address a host name resolves to here, loopback included
///
/// # Arguments
///
/// * `host` - The name to resolve
///
/// # Errors
///
/// When the resolver has no answer for the name.
pub fn lookup(host: &str) -> color_eyre::Result<Vec<IpAddr>> {
    // ask the resolver for every address of the name
    let addresses = (host, 0)
        .to_socket_addrs()
        .wrap_err_with(|| format!("failed to resolve {host}"))?
        .map(|addr| addr.ip())
        .collect();
    Ok(addresses)
}

/// The address peers should dial out of everything a name resolves to, if any is not loopback
///
/// # Arguments
///
/// * `addresses` - What the name resolved to
#[must_use]
pub fn dialable(addresses: &[IpAddr]) -> Option<IpAddr> {
    // loopback is unreachable from every other host
    let remote: Vec<IpAddr> = addresses.iter().copied().filter(|ip| !ip.is_loopback()).collect();
    // prefer an IPv4 address, since that is what a lab network usually routes
    remote
        .iter()
        .find(|ip| ip.is_ipv4())
        .or_else(|| remote.first())
        .copied()
}

/// Resolve a host name to the address its peers should dial
///
/// A loopback answer is refused: `/etc/hosts` commonly maps a machine's own name to
/// `127.0.1.1`, and a node advertising that would be unreachable from every other host.
///
/// # Arguments
///
/// * `host` - The name to resolve
///
/// # Errors
///
/// When the name resolves to nothing but loopback addresses.
pub fn resolve(host: &str) -> color_eyre::Result<IpAddr> {
    // everything the name resolves to, then the one a peer can dial
    let addresses = lookup(host)?;
    dialable(&addresses).ok_or_else(|| {
        eyre!("{host} resolves only to loopback addresses; give it an address in the inventory")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Parse an inventory from YAML with a server path that exists
    ///
    /// # Arguments
    ///
    /// * `yaml` - The inventory, without its `server` line
    fn parse(yaml: &str) -> Inventory {
        // this test binary always exists, so it stands in for a server program
        let server = std::env::current_exe().expect("the test binary");
        let yaml = format!("server: {}\n{yaml}", server.display());
        serde_yaml::from_str(&yaml).expect("an inventory")
    }

    /// A three node inventory with every default
    const THREE: &str = "name: lab\nnodes:\n  - {name: a, address: 10.0.0.1}\n  - {name: b, address: 10.0.0.2}\n  - {name: c, address: 10.0.0.3}\n";

    /// Users and grants read from an inventory, and a user that is the admin, is listed twice or
    /// is not a plain name is refused, since each names a file of the local state (F77)
    #[test]
    fn users_and_grants_are_read_and_their_names_held_to_plain() {
        use shoal::shared::grants::Privileges;
        let inventory = parse(&format!(
            "{THREE}users: [reader, loader]\ngrants:\n  reader:\n    tables:\n      Movie: [read]\n  loader:\n    tables:\n      '*': [read, write]\n"
        ));
        inventory.validate_shape().expect("a valid inventory");
        assert_eq!(inventory.users, vec!["reader", "loader"]);
        assert_eq!(
            inventory.grants.on_table("reader", "Movie"),
            Privileges::READ
        );
        assert_eq!(
            inventory.grants.on_table("loader", "Credit"),
            Privileges::READ_WRITE
        );
        // a principal holding a bucket's grant alone is read, and written back, beside the
        // tables' (F79)
        let bucketed = parse(&format!(
            "{THREE}users: [viewer]\ngrants:\n  viewer:\n    buckets:\n      Posters: [read]\n"
        ));
        bucketed.validate_shape().expect("a valid inventory");
        assert_eq!(
            bucketed.grants.on_bucket("viewer", "Posters"),
            Privileges::READ
        );
        let written = serde_yaml::to_string(&bucketed).expect("written");
        assert!(
            written.contains("buckets") && written.contains("Posters"),
            "{written}"
        );
        // an inventory without either writes neither back
        let plain = parse(THREE);
        let written = serde_yaml::to_string(&plain).expect("written");
        assert!(
            !written.contains("users") && !written.contains("grants"),
            "{written}"
        );
        for (users, refused) in [
            ("[admin]", "is the admin"),
            ("[reader, reader]", "listed twice"),
            ("['../etc']", "plain"),
        ] {
            let bad = parse(&format!("{THREE}users: {users}\n"));
            let error = bad
                .validate_shape()
                .expect_err("a bad user was accepted")
                .to_string();
            assert!(
                error.contains(refused) || (refused == "plain" && error.contains("ascii letters")),
                "{users}: {error}"
            );
        }
    }

    /// An inventory that says nothing gets the cluster every other page documents
    #[test]
    fn an_inventory_defaults_to_the_documented_cluster() {
        // every default is the one the configuration page writes down
        let inventory = parse(THREE);
        inventory.validate().expect("a valid inventory");
        assert_eq!(inventory.ports, Ports::default());
        assert_eq!(inventory.replication_factor, 3);
        assert_eq!(inventory.control_voters, 3);
        assert_eq!(inventory.remote_dir(), "/opt/shoal-deploy/lab");
        assert_eq!(inventory.unit_name(), "shoal-lab.service");
        assert_eq!(inventory.bootstrap_names(), vec!["a", "b", "c"]);
        // an address given is used as is, and the name is the ssh target
        let node = inventory.node("b").expect("node b");
        assert_eq!(node.target, "b");
        assert_eq!(node.control_addr(&inventory.ports), "10.0.0.2:12002");
        assert_eq!(node.client_addr(&inventory.ports), "10.0.0.2:12000");
    }

    /// Every inventory that describes an impossible cluster is refused by name
    #[test]
    fn an_inventory_that_cannot_be_a_cluster_is_refused() {
        // a control group of two cannot elect through the loss of either
        let mut inventory = parse(THREE);
        inventory.control_voters = 2;
        assert!(inventory.validate().unwrap_err().to_string().contains("1, 3 or 5"));
        // a factor above the bootstrap set cannot be placed by initialize
        let mut inventory = parse(THREE);
        inventory.bootstrap = Some(vec!["a".into(), "b".into()]);
        assert!(inventory
            .validate()
            .unwrap_err()
            .to_string()
            .contains("replication_factor is 3"));
        // at a factor that fits, the same bootstrap set is fine and c is left for add
        inventory.replication_factor = 2;
        inventory.validate().expect("a two node bootstrap at factor two");
        // the replication block: a byte size and a duration the engine reads, and some log
        let mut inventory = parse(THREE);
        inventory.replication = Some(ReplicationSpec {
            retained_entries: Some(5_000),
            retained_bytes: Some("16MiB".into()),
            hold_bytes: Some("64MiB".into()),
            stream_bytes_per_sec: Some("2MiB".into()),
            segment_bytes: Some("32MiB".into()),
            fragment_min_bytes: Some("64KiB".into()),
            fragment_max_chain: Some(4),
            max_record_bytes: Some("512KiB".into()),
            moves_per_node: Some(2),
            migration_timeout: Some("2h".into()),
            snapshot_timeout: Some("10m".into()),
            lease_reads: Some(true),
            wal_mode: Some("shared".into()),
        });
        inventory.validate().expect("a shrunk retention");
        // every mode the engine reads is taken, and a mode it does not refused by name (F138)
        for mode in super::WAL_MODES {
            let mut named = inventory.clone();
            named.replication.as_mut().unwrap().wal_mode = Some(mode.into());
            named.validate().expect("a wal mode the engine reads");
        }
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().wal_mode = Some("fast".into());
        assert!(bad.validate().unwrap_err().to_string().contains("wal_mode"));
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().fragment_min_bytes = Some("big".into());
        assert!(bad.validate().unwrap_err().to_string().contains("fragment_min_bytes"));
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().max_record_bytes = Some("huge".into());
        assert!(bad.validate().unwrap_err().to_string().contains("max_record_bytes"));
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().retained_bytes = Some("lots".into());
        assert!(bad.validate().unwrap_err().to_string().contains("retained_bytes"));
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().hold_bytes = Some("lots".into());
        assert!(bad.validate().unwrap_err().to_string().contains("hold_bytes"));
        let mut bad = inventory.clone();
        bad.replication.as_mut().unwrap().snapshot_timeout = Some("10".into());
        assert!(bad.validate().unwrap_err().to_string().contains("snapshot_timeout"));
        let mut bad = inventory;
        bad.replication.as_mut().unwrap().retained_entries = Some(0);
        assert!(bad.validate().unwrap_err().to_string().contains("retained_entries"));
        // a failover base is a duration of at least the engine's hundred milliseconds
        let mut inventory = parse(THREE);
        inventory.failover = Some("2s".into());
        inventory.validate().expect("a two second failover base");
        inventory.failover = Some("1500ms".into());
        inventory.validate().expect("a millisecond failover base");
        inventory.failover = Some("50ms".into());
        assert!(inventory.validate().unwrap_err().to_string().contains("100ms"));
        inventory.failover = Some("2".into());
        assert!(inventory.validate().unwrap_err().to_string().contains("failover"));
        // a bootstrap set naming a node that is not listed
        inventory.bootstrap = Some(vec!["a".into(), "z".into()]);
        assert!(inventory.validate().unwrap_err().to_string().contains("\"z\""));
        // a name listed twice
        let inventory = parse("name: lab\nreplication_factor: 1\nnodes:\n  - {name: a}\n  - {name: a}\n");
        assert!(inventory.validate().unwrap_err().to_string().contains("twice"));
        // an address listed twice
        let inventory = parse("name: lab\nreplication_factor: 1\nnodes:\n  - {name: a, address: 10.0.0.1}\n  - {name: b, address: 10.0.0.1}\n");
        assert!(inventory.validate().unwrap_err().to_string().contains("twice"));
        // a user name useradd would refuse, or a shell would split
        let mut inventory = parse(THREE);
        inventory.user = Some("Shoal Node".into());
        assert!(inventory.validate().unwrap_err().to_string().contains("user"));
        inventory.user = Some("shoal".into());
        inventory.validate().expect("a system user name");
        // a duration the engine could not read
        let mut inventory = parse(THREE);
        inventory.retire_after = Some("15".into());
        assert!(inventory.validate().unwrap_err().to_string().contains("retire_after"));
        inventory.retire_after = Some("15s".into());
        inventory.validate().expect("a duration with a unit");
        // a name that cannot be part of a unit name
        let mut inventory = parse(THREE);
        inventory.name = "my lab".into();
        assert!(inventory.validate().is_err());
        // two listeners on one port
        let mut inventory = parse(THREE);
        inventory.ports.peer = inventory.ports.client;
        assert!(inventory.validate().unwrap_err().to_string().contains("ports"));
        // a server program that has not been built
        let mut inventory = parse(THREE);
        inventory.server = Some(PathBuf::from("/nonexistent/shoal-node"));
        assert!(inventory.validate().unwrap_err().to_string().contains("build it first"));
        // a source file where the program belongs, as the wizard once wrote (item 127)
        let source = tempfile::NamedTempFile::new().expect("a temp file");
        let mut inventory = parse(THREE);
        inventory.server = Some(source.path().to_path_buf());
        assert!(inventory.validate().unwrap_err().to_string().contains("not executable"));
        // a program and a project at once is two answers to one question
        let mut inventory = parse(THREE);
        inventory.project = Some(PathBuf::from("/nonexistent/project"));
        assert!(inventory.validate().unwrap_err().to_string().contains("both set"));
        // a project that is not one
        let mut inventory = parse(THREE);
        inventory.server = None;
        inventory.project = Some(PathBuf::from("/nonexistent/project"));
        assert!(inventory.validate().unwrap_err().to_string().contains("no Cargo.toml"));
        // and no program at all is fine: the project the command runs in is meant
        let mut inventory = parse(THREE);
        inventory.server = None;
        inventory.validate().expect("a project-less inventory");
        // an unknown key is a typo, not a setting
        let server = std::env::current_exe().expect("the test binary");
        let yaml = format!("server: {}\nname: lab\nreplication_facter: 1\nnodes: []\n", server.display());
        assert!(serde_yaml::from_str::<Inventory>(&yaml).is_err());
    }

    /// A node never advertises a loopback address, and its own resources win
    #[test]
    fn a_node_resolves_off_the_loopback() {
        // localhost has nothing but loopback addresses, which no peer could dial
        assert!(resolve("localhost").unwrap_err().to_string().contains("loopback"));
        // which the lookup the wizard judges with still sees, so it can say why
        let addresses = lookup("localhost").expect("localhost resolves");
        assert!(!addresses.is_empty() && addresses.iter().all(IpAddr::is_loopback));
        assert_eq!(dialable(&addresses), None);
        // and a routable address wins over loopback, IPv4 over IPv6
        let v4: IpAddr = "10.0.0.1".parse().unwrap();
        let v6: IpAddr = "fd00::1".parse().unwrap();
        let loopback: IpAddr = "127.0.1.1".parse().unwrap();
        assert_eq!(dialable(&[loopback, v6, v4]), Some(v4));
        assert_eq!(dialable(&[loopback, v6]), Some(v6));
        // a node's own resources replace the deployment's whole
        let inventory = parse("name: lab\nreplication_factor: 1\nresources: {cores: 4}\nnodes:\n  - {name: a, address: 10.0.0.1, ssh: ops@a.lab, resources: {cores: 2, memory: 1Gi}}\n");
        let node = inventory.node("a").expect("node a");
        assert_eq!(node.target, "ops@a.lab");
        assert_eq!(node.resources.cores, Some(2));
        assert_eq!(node.resources.memory, "1Gi");
        assert!(inventory.node("b").is_err());
    }
    /// [Resolved #541](../../../docs/src/appendix/resolved/root-media-unread.md). A root's media is taken
    /// with its directory from the level that names both, never alone onto a directory another level
    /// named, and follows the latency directory where the archives do; one named with no directory, or
    /// two named for one directory, are refused
    #[test]
    fn a_roots_media_comes_with_its_directory() {
        // the deployment's archives on disks, a group's logs on solid state, and a node that moves its archives
        let inventory = parse(
            "name: lab\nreplication_factor: 1\nstorage: {latency: /srv/shoal/logs, throughput: /hdd/shoal, throughput_media: rotational}\n\
             groups:\n  fast: {storage: {latency: /mnt/nvme/shoal, latency_media: solid_state}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: fast}\n  - {name: b, address: 10.0.0.2, group: fast, storage: {throughput: /mnt/nvme2/shoal}}\n  - {name: c, address: 10.0.0.3}\n",
        );
        inventory.validate().expect("a valid inventory");
        // a takes the group's logs and their media, and the deployment's archives and theirs
        let a = inventory.node("a").unwrap();
        assert_eq!((a.storage.latency_media, a.storage.throughput_media), (Some(Media::SolidState), Some(Media::Rotational)));
        // b's own archives take no media the deployment named for its disks
        let b = inventory.node("b").unwrap();
        assert_eq!(b.storage.throughput, "/mnt/nvme2/shoal");
        assert_eq!((b.storage.latency_media, b.storage.throughput_media), (Some(Media::SolidState), None));
        // c names its logs' media nowhere
        let c = inventory.node("c").unwrap();
        assert_eq!((c.storage.latency_media, c.storage.throughput_media), (None, Some(Media::Rotational)));
        // archives that follow the logs follow their media
        let one = parse(
            "name: lab\nreplication_factor: 1\nstorage: {latency: /hdd/shoal, latency_media: rotational}\nnodes:\n  - {name: a, address: 10.0.0.1}\n",
        );
        let (storage, _) = one.resolve_storage(&one.nodes[0]);
        assert_eq!((storage.latency_media, storage.throughput_media), (Some(Media::Rotational), Some(Media::Rotational)));
        // a media with no directory beside it is refused by the level and field that named it
        let alone = parse(
            "name: lab\nreplication_factor: 1\ngroups:\n  disks: {storage: {throughput_media: rotational}}\nnodes:\n  - {name: a, address: 10.0.0.1, group: disks}\n",
        );
        let error = alone.validate().expect_err("a media with no directory").to_string();
        assert!(error.contains("\"disks\"") && error.contains("throughput_media"), "{error}");
        // and one directory named two media is refused
        let both = parse(
            "name: lab\nreplication_factor: 1\nstorage: {latency: /srv/shoal, latency_media: rotational, throughput: /srv/shoal, throughput_media: solid_state}\nnodes:\n  - {name: a, address: 10.0.0.1}\n",
        );
        let error = both.validate().expect_err("two media for one directory").to_string();
        assert!(error.contains("/srv/shoal") && error.contains("one media"), "{error}");
    }

    /// A group gives a node what the node does not set, and the deployment what the group does not
    #[test]
    fn a_group_supplies_what_a_node_does_not_set() {
        // the deployment splits nothing, the group names fast logs, one node names its own archives
        let inventory = parse(
            "name: lab\nreplication_factor: 1\nstorage: {latency: /srv/shoal/logs, throughput: /srv/shoal/archive}\n\
             groups:\n  small: {storage: {latency: /mnt/nvme/shoal}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: small}\n  - {name: b, address: 10.0.0.2, group: small, storage: {throughput: /mnt/hdd/shoal/}}\n  - {name: c, address: 10.0.0.3}\n",
        );
        inventory.validate().expect("a valid inventory");
        // a takes the group's latency and, field by field, the deployment's throughput
        let a = inventory.node("a").unwrap();
        assert_eq!(a.group.as_deref(), Some("small"));
        assert_eq!(a.storage.latency, "/mnt/nvme/shoal");
        assert_eq!(a.storage.throughput, "/srv/shoal/archive");
        let (_, sources) = inventory.resolve_storage(&inventory.nodes[0]);
        assert_eq!(sources, [Source::Group("small".into()), Source::Deployment]);
        // b's own throughput wins, written without its trailing slash
        let b = inventory.node("b").unwrap();
        assert_eq!(b.storage.latency, "/mnt/nvme/shoal");
        assert_eq!(b.storage.throughput, "/mnt/hdd/shoal");
        assert_eq!(b.storage.roots(), vec!["/mnt/nvme/shoal", "/mnt/hdd/shoal"]);
        // c is in no group and takes the deployment's two
        let c = inventory.node("c").unwrap();
        assert_eq!(c.storage.latency, "/srv/shoal/logs");
        // with nothing set anywhere, both are the remote directory's data, as before F53
        let plain = parse(THREE);
        let a = plain.node("a").unwrap();
        assert_eq!(a.storage.latency, "/opt/shoal-deploy/lab/data");
        assert_eq!(a.storage.throughput, "/opt/shoal-deploy/lab/data");
        assert_eq!(a.storage.roots(), vec!["/opt/shoal-deploy/lab/data"]);
        // and a latency set alone carries the archives with it
        let one = parse("name: lab\nreplication_factor: 1\nstorage: {latency: /mnt/nvme/shoal}\nnodes:\n  - {name: a, address: 10.0.0.1}\n");
        let (storage, sources) = one.resolve_storage(&one.nodes[0]);
        assert_eq!(storage.throughput, "/mnt/nvme/shoal");
        assert_eq!(sources, [Source::Deployment, Source::Deployment]);
    }

    /// A node's host is its own, else its group's, else its name, and one the engine would
    /// refuse is refused by name ([F81](../../../docs/src/features/failure-domains.md))
    #[test]
    fn a_host_resolves_over_the_group_and_defaults_to_the_name() {
        // a group of two blades in one chassis, one blade naming its own host, and a node alone
        let inventory = parse(
            "name: lab\nreplication_factor: 1\n\
             groups:\n  chassis: {failure_domains: {host: chassis-1}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: chassis}\n  - {name: b, address: 10.0.0.2, group: chassis, failure_domains: {host: blade-b}}\n  - {name: c, address: 10.0.0.3}\n",
        );
        inventory.validate().expect("a valid inventory");
        let host = |name: &str| inventory.node(name).unwrap().failure_domains.host;
        assert_eq!(host("a").as_deref(), Some("chassis-1"));
        assert_eq!(host("b").as_deref(), Some("blade-b"));
        assert_eq!(host("c").as_deref(), Some("c"));
        // an empty host in a group is refused naming the node it reaches
        let empty = parse(
            "name: lab\nreplication_factor: 1\ngroups:\n  g: {failure_domains: {host: \"\"}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: g}\n",
        );
        let error = empty
            .validate()
            .expect_err("an empty host was accepted")
            .to_string();
        assert!(
            error.contains("\"a\"") && error.contains("failure_domains.host"),
            "{error}"
        );
        // and a level no build places by is refused when the inventory is read
        let row = serde_yaml::from_str::<Inventory>(
            "name: lab\nreplication_factor: 1\nnodes:\n  - {name: a, failure_domains: {row: r1}}\n",
        );
        assert!(row.is_err(), "a row was accepted");
    }

    /// A node's rack and zone are its own, else its group's, else left out; a blank one is
    /// refused naming the node; and a host in two places or a rack in two zones is refused
    /// naming both nodes ([F83](../../../docs/src/features/rack-and-zone-domains.md))
    #[test]
    fn racks_and_zones_resolve_over_the_group_and_nest() {
        // a shelf group in one rack and zone, one node in it moved to another rack, a node alone
        let inventory = parse(
            "name: lab\nreplication_factor: 1\n\
             groups:\n  shelf: {failure_domains: {rack: shelf-1, zone: hall}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: shelf}\n  - {name: b, address: 10.0.0.2, group: shelf, failure_domains: {rack: shelf-2}}\n  - {name: c, address: 10.0.0.3}\n",
        );
        inventory.validate().expect("a valid inventory");
        let domains = |name: &str| inventory.node(name).unwrap().failure_domains;
        assert_eq!(
            domains("a"),
            FailureDomains::host("a").rack("shelf-1").zone("hall")
        );
        assert_eq!(
            domains("b"),
            FailureDomains::host("b").rack("shelf-2").zone("hall")
        );
        assert_eq!(domains("c"), FailureDomains::host("c"));
        // a blank zone in a group is refused naming the node it reaches and the key
        let blank = parse(
            "name: lab\nreplication_factor: 1\ngroups:\n  g: {failure_domains: {zone: \"\"}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: g}\n",
        );
        let error = blank.validate().expect_err("a blank zone was accepted").to_string();
        assert!(
            error.contains("\"a\"") && error.contains("failure_domains.zone"),
            "{error}"
        );
        // two nodes on one machine in two racks, or one naming a rack and one none
        for (first, second) in [
            ("{host: m, rack: r1}", "{host: m, rack: r2}"),
            ("{host: m, rack: r1}", "{host: m}"),
            ("{host: m, zone: z1}", "{host: m, zone: z2}"),
        ] {
            let split = parse(&format!(
                "name: lab\nreplication_factor: 1\nnodes:\n  - {{name: a, address: 10.0.0.1, failure_domains: {first}}}\n  - {{name: b, address: 10.0.0.2, failure_domains: {second}}}\n"
            ));
            let error = split
                .validate()
                .expect_err("a host in two places was accepted")
                .to_string();
            assert!(
                error.contains("\"a\"") && error.contains("\"b\"") && error.contains("\"m\""),
                "{error}"
            );
        }
        // one rack named in two zones
        let spread = parse(
            "name: lab\nreplication_factor: 1\nnodes:\n  - {name: a, address: 10.0.0.1, failure_domains: {rack: r1, zone: east}}\n  - {name: b, address: 10.0.0.2, failure_domains: {rack: r1, zone: west}}\n",
        );
        let error = spread
            .validate()
            .expect_err("a rack in two zones was accepted")
            .to_string();
        assert!(
            error.contains("\"r1\"") && error.contains("east") && error.contains("west"),
            "{error}"
        );
        // and two nodes on one machine in one place are fine
        let shared = parse(
            "name: lab\nreplication_factor: 1\nnodes:\n  - {name: a, address: 10.0.0.1, failure_domains: {host: m, rack: r1}}\n  - {name: b, address: 10.0.0.2, failure_domains: {host: m, rack: r1}}\n",
        );
        shared.validate().expect("one machine in one rack");
    }

    /// Two nodes reached through one target, apart on everything, and a node alone
    const SHARED: &str = "name: loop\nreplication_factor: 1\nnodes:\n  \
        - {name: a, ssh: europa, address: 127.0.0.11, resources: {cores: 2, exclude_cores: [3, 4], control_core: 1, object_cpus: [17]}}\n  \
        - {name: b, ssh: europa, address: 127.0.0.12, resources: {cores: 2, exclude_cores: [1, 2], control_core: 5, object_cpus: [21]}}\n  \
        - {name: c, address: 10.0.0.3}\n";

    /// Nodes reached through one ssh target each get a unit, a remote directory and a data
    /// directory of their own, and a node alone on its machine keeps the cluster's
    #[test]
    fn nodes_sharing_a_target_are_given_their_own_units_and_directories() {
        let inventory = parse(SHARED);
        inventory.validate().expect("two nodes apart on one machine");
        // the two on europa share it and the third is alone
        let machines = inventory.machines();
        assert_eq!(machines["europa"].len(), 2);
        assert_eq!(machines["c"].len(), 1);
        let a = inventory.node("a").unwrap();
        let c = inventory.node("c").unwrap();
        assert!(a.colocated && !c.colocated);
        // their own units and directories, and the cluster's for the node alone
        assert_eq!(a.unit, "shoal-loop-a.service");
        assert_eq!(a.remote_dir, "/opt/shoal-deploy/loop/a");
        assert_eq!(a.storage.latency, "/opt/shoal-deploy/loop/a/data");
        assert_eq!(c.unit, "shoal-loop.service");
        assert_eq!(c.remote_dir, "/opt/shoal-deploy/loop");
        assert_eq!(c.storage.latency, "/opt/shoal-deploy/loop/data");
        assert_eq!(inventory.unit_name_of("b"), "shoal-loop-b.service");
        assert_eq!(inventory.remote_dir_of("b"), "/opt/shoal-deploy/loop/b");
        // a node the inventory no longer lists is answered with the cluster's
        assert_eq!(inventory.unit_name_of("gone"), "shoal-loop.service");
        assert_eq!(
            inventory.unit_names(),
            vec!["shoal-loop-a.service", "shoal-loop-b.service", "shoal-loop.service"]
        );
        // each stands on a host of its own name, as nothing names another
        assert_eq!(a.failure_domains.host.as_deref(), Some("a"));
        // and the control core is read
        assert_eq!(a.resources.control_core, Some(1));
    }

    /// The loopback leg's inventory loads, and its three nodes share europa apart
    #[test]
    fn the_loopback_inventory_shares_europa() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("inventories/loopback.yml");
        let inventory = Inventory::read(&path).expect("the loopback inventory");
        assert_eq!(inventory.name, "loop");
        assert_eq!(inventory.machines().len(), 1);
        let nodes: Vec<Node> = inventory
            .nodes
            .iter()
            .map(|spec| inventory.node(&spec.name).expect("a node"))
            .collect();
        let addresses: Vec<String> = nodes.iter().map(|node| node.address.to_string()).collect();
        assert_eq!(addresses, vec!["127.0.0.11", "127.0.0.12", "127.0.0.13"]);
        for node in &nodes {
            assert!(node.colocated, "{}", node.name);
            assert_eq!(node.target, "europa");
            assert_eq!(node.unit, format!("shoal-loop-{}.service", node.name));
            assert_eq!(node.resources.cores, Some(4));
            assert_eq!(node.devices.len(), 1);
            assert_eq!(node.failure_domains.host.as_deref(), Some(node.name.as_str()));
        }
        // the bucket the schema declares is bound to a pool of three copies, one a host
        assert_eq!(inventory.buckets["Posters"].pool, "fast");
        assert_eq!(inventory.pools["fast"].failure_domain, shoal::shared::pools::FailureDomain::Host);
    }

    /// Nodes sharing a machine that would take one another's cpus, roots or devices are refused,
    /// naming both; their control threads may share a core
    #[test]
    fn nodes_sharing_a_machine_that_overlap_are_refused_by_name() {
        // two control threads on one core is a layout X3 and X8 ran, each node's shards kept off it
        let sharing = SHARED.replace(
            "{cores: 2, exclude_cores: [1, 2], control_core: 5, object_cpus: [21]}",
            "{cores: 2, exclude_cores: [1, 2], control_core: 1, object_cpus: [21]}",
        );
        parse(&sharing).validate().expect("a shared control core");
        // each case changes node b of the shared pair, and is refused for what it says
        let refused = [
            ("{exclude_cores: [1, 2], control_core: 5, object_cpus: [21]}", "names no resources.cores"),
            ("{cores: 2, exclude_cores: [1, 2], control_core: 5, object_cpus: [17]}", "cpu 17"),
            ("{cores: 2, exclude_cores: [1, 2], control_core: 5, object_cpus: [1]}", "cpu 1"),
        ];
        for (resources, reason) in refused {
            let yaml = SHARED.replace(
                "{cores: 2, exclude_cores: [1, 2], control_core: 5, object_cpus: [21]}",
                resources,
            );
            let error = parse(&yaml).validate().expect_err(resources).to_string();
            assert!(
                error.contains("\"a\"") && error.contains("\"b\"") || error.contains("\"b\""),
                "{resources}: {error}"
            );
            assert!(error.contains(reason), "{resources}: {error:?} does not say {reason:?}");
        }
        // a root of one inside the other's, and a device of one in the other's root
        let nested = SHARED.replace(
            "address: 127.0.0.12, ",
            "address: 127.0.0.12, storage: {latency: /optane/shoal-a/b}, ",
        )
        .replace("address: 127.0.0.11, ", "address: 127.0.0.11, storage: {latency: /optane/shoal-a}, ");
        let error = parse(&nested).validate().expect_err("nested roots").to_string();
        assert!(error.contains("in or around") && error.contains("\"a\""), "{error}");
        // and the same two on two targets are two machines, which share nothing
        let apart = SHARED.replace("ssh: europa, address: 127.0.0.12", "ssh: titan, address: 127.0.0.12")
            .replace("control_core: 5", "control_core: 1");
        parse(&apart).validate().expect("two machines may name the same cpus");
    }

    /// A group's resources replace the deployment's whole, and a node's replace the group's
    #[test]
    fn a_group_replaces_resources_whole() {
        // the deployment names cores and memory, the group only cores
        let inventory = parse(
            "name: lab\nreplication_factor: 1\nresources: {cores: 12, memory: 16Gi}\n\
             groups:\n  small: {resources: {cores: 4}}\n\
             nodes:\n  - {name: a, address: 10.0.0.1, group: small}\n  - {name: b, address: 10.0.0.2, group: small, resources: {cores: 2, memory: 1Gi}}\n  - {name: c, address: 10.0.0.3}\n",
        );
        inventory.validate().expect("a valid inventory");
        // a takes the group's whole: its cores and the default memory, not the deployment's
        let a = inventory.node("a").unwrap();
        assert_eq!(a.resources.cores, Some(4));
        assert_eq!(a.resources.memory, "4Gi");
        assert_eq!(
            inventory.resolve_resources(&inventory.nodes[0]).1,
            Source::Group("small".into())
        );
        // b's own win over its group's
        let b = inventory.node("b").unwrap();
        assert_eq!(b.resources.cores, Some(2));
        assert_eq!(b.resources.memory, "1Gi");
        // c has no group and takes the deployment's
        let c = inventory.node("c").unwrap();
        assert_eq!(c.resources.cores, Some(12));
        assert_eq!(c.resources.memory, "16Gi");
    }

    /// Every storage directory destroy could delete wrongly, and every group that is not there,
    /// is refused by name
    #[test]
    fn a_storage_root_that_destroy_could_misuse_is_refused() {
        // an inventory with the given deployment-wide storage line
        let with = |storage: &str| {
            parse(&format!("name: lab\nreplication_factor: 1\nstorage: {storage}\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n"))
        };
        // a relative directory, a whole filesystem, a mount point and a `..`
        let refused = [
            ("{latency: shoal/data}", "absolute"),
            ("{latency: /}", "two directories deep"),
            ("{latency: /mnt}", "two directories deep"),
            ("{latency: /mnt/../etc/shoal}", "'..'"),
            // the remote directory, what holds it, and the program's and the keys' directories
            ("{latency: /opt/shoal-deploy/lab}", "holds /opt/shoal-deploy/lab"),
            ("{latency: /opt/shoal-deploy}", "holds /opt/shoal-deploy/lab"),
            ("{latency: /opt/shoal-deploy/lab/bin}", "overlaps"),
            ("{throughput: /opt/shoal-deploy/lab/tls/archive}", "overlaps"),
            // one root inside the other
            ("{latency: /mnt/nvme/shoal, throughput: /mnt/nvme/shoal/archive}", "nested"),
        ];
        for (storage, reason) in refused {
            let error = with(storage).validate().unwrap_err().to_string();
            assert!(error.contains(reason), "{storage} was refused with {error:?}, not {reason:?}");
        }
        // a directory beside the remote one's data, and two apart, are fine
        with("{latency: /opt/shoal-deploy/lab/logs}").validate().expect("a sibling of data");
        with("{latency: /mnt/nvme/shoal, throughput: /mnt/nvmeb/shoal}").validate().expect("two roots apart");
        // a group a node names that is not there
        let inventory = parse("name: lab\nreplication_factor: 1\nnodes:\n  - {name: a, address: 10.0.0.1, group: big}\n");
        assert!(inventory.validate().unwrap_err().to_string().contains("\"big\""));
        // a group whose name is no key an operator could type
        let inventory = parse("name: lab\nreplication_factor: 1\ngroups:\n  'big box': {}\nnodes:\n  - {name: a, address: 10.0.0.1}\n");
        assert!(inventory.validate().unwrap_err().to_string().contains("group name"));
        // an unknown key under a group is a typo, not a setting
        let server = std::env::current_exe().expect("the test binary");
        let yaml = format!("server: {}\nname: lab\ngroups:\n  a: {{storge: {{}}}}\nnodes: []\n", server.display());
        assert!(serde_yaml::from_str::<Inventory>(&yaml).is_err());
    }

    /// Devices resolve whole at the most specific level, need an object cpu, and are refused in or
    /// around a storage root, the remote directory or another device (F85)
    #[test]
    fn devices_resolve_whole_and_are_held_clear_of_every_root() {
        // the deployment's device, a group's two, and a node's own
        let inventory = parse(
            "name: lab\nreplication_factor: 1\nresources: {memory: 4Gi, object_cpus: [1]}\n\
             devices: [{path: /mnt/a/pool, class: ssd}]\n\
             groups:\n  big: {devices: [{path: /mnt/b/pool, class: ssd}, {path: /mnt/c/pool, class: hdd, slices: 2}]}\n\
             nodes:\n  - {name: a, address: 10.0.0.1}\n  - {name: b, address: 10.0.0.2, group: big}\n\
             \x20 - {name: c, address: 10.0.0.3, group: big, devices: [{path: /mnt/d/pool, class: nvme}]}\n",
        );
        inventory.validate().expect("a valid inventory");
        let paths = |name: &str| -> Vec<String> {
            let spec = inventory.nodes.iter().find(|spec| spec.name == name).expect("a node");
            inventory
                .resolve_devices(spec)
                .iter()
                .map(|device| device.path.display().to_string())
                .collect()
        };
        assert_eq!(paths("a"), vec!["/mnt/a/pool"]);
        assert_eq!(paths("b"), vec!["/mnt/b/pool", "/mnt/c/pool"]);
        assert_eq!(paths("c"), vec!["/mnt/d/pool"]);
        // a disk with its journal on an SSD of its node reads and validates (F91)
        let disk = parse(
            "name: lab\nreplication_factor: 1\nresources: {memory: 4Gi, object_cpus: [1, 7]}\n\
             devices: [{path: /hdd/pool, class: hdd, journal: /xfs/journal}, {path: /xfs/pool, class: ssd}]\n\
             nodes:\n  - {name: a, address: 10.0.0.1}\n",
        );
        disk.validate().expect("a disk with a journal on an SSD");
        // every refusal, by what it names
        let with = |resources: &str, devices: &str| {
            parse(&format!(
                "name: lab\nreplication_factor: 1\nresources: {resources}\nstorage: {{latency: /mnt/nvme/shoal}}\n\
                 devices: {devices}\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n"
            ))
        };
        let refused = [
            ("{memory: 4Gi}", "[{path: /mnt/a/pool, class: ssd}]", "object_cpus"),
            ("{memory: 4Gi, object_cpus: [1]}", "[{path: /mnt/nvme/shoal/pool, class: ssd}]", "in or around its storage"),
            ("{memory: 4Gi, object_cpus: [1]}", "[{path: /mnt/nvme, class: ssd}]", "in or around its storage"),
            ("{memory: 4Gi, object_cpus: [1]}", "[{path: /opt/shoal-deploy/lab/pool, class: ssd}]", "destroy deletes whole"),
            ("{memory: 4Gi, object_cpus: [1]}", "[{path: /opt/shoal-deploy/lab/bin, class: ssd}]", "overlaps"),
            (
                "{memory: 4Gi, object_cpus: [1]}",
                "[{path: /mnt/a/pool, class: ssd}, {path: /mnt/a/pool/inner, class: ssd}]",
                "in or around its device",
            ),
            ("{memory: 4Gi, object_cpus: [1]}", "[{path: /mnt/a/pool, class: ssd, slices: 0}]", "slice"),
            // a journal on another device is held clear of the roots, the devices and the remote
            // directory too (F91)
            (
                "{memory: 4Gi, object_cpus: [1]}",
                "[{path: /mnt/hdd/pool, class: hdd, journal: /mnt/nvme/shoal/journal}]",
                "in or around its storage",
            ),
            (
                "{memory: 4Gi, object_cpus: [1]}",
                "[{path: /mnt/hdd/pool, class: hdd, journal: /opt/shoal-deploy/lab/journal}]",
                "destroy deletes whole",
            ),
            (
                "{memory: 4Gi, object_cpus: [1]}",
                "[{path: /mnt/hdd/pool, class: hdd, journal: /mnt/ssd/j}, {path: /mnt/ssd/j/pool, class: ssd}]",
                "in or around its device",
            ),
            (
                "{memory: 4Gi, object_cpus: [1]}",
                "[{path: /mnt/hdd/pool, class: hdd, journal: relative/journal}]",
                "not an absolute path",
            ),
        ];
        for (resources, devices, reason) in refused {
            let Err(error) = with(resources, devices).validate() else {
                panic!("{resources} {devices} was accepted, not refused for {reason:?}");
            };
            let error = error.to_string();
            assert!(error.contains(reason), "{devices} was refused with {error:?}, not {reason:?}");
        }
    }

    /// A deployment's peer lanes are mutual TLS unless it names them plaintext, and an inventory
    /// written back names the key only once it is set (F103)
    #[test]
    fn peer_lanes_are_tls_unless_named_plaintext() {
        // unnamed, the lanes are TLS, and the inventory written back does not name them
        let tls = parse(THREE);
        assert!(!tls.plaintext_lanes);
        assert!(!serde_yaml::to_string(&tls).expect("written").contains("plaintext_lanes"));
        // named, they are plaintext, and the key is written back
        let plaintext = parse(&format!("{THREE}plaintext_lanes: true\n"));
        assert!(plaintext.plaintext_lanes);
        assert!(serde_yaml::to_string(&plaintext)
            .expect("written")
            .contains("plaintext_lanes: true"));
    }

    /// A deployment's object connections run under each host's congestion control unless it names
    /// another, which an inventory written back names as it read it, and a name no kernel gives is
    /// refused (F112, F113)
    #[test]
    fn object_congestion_is_the_hosts_unless_named() {
        // unnamed, and null, each host's own, and neither written back
        for text in [THREE.to_string(), format!("{THREE}object_congestion: null\n")] {
            let hosts = parse(&text);
            assert_eq!(hosts.object_congestion, None, "{text}");
            assert!(!serde_yaml::to_string(&hosts).expect("written").contains("object_congestion"), "{text}");
        }
        // and a name as named, written back
        let named = parse(&format!("{THREE}object_congestion: cubic\n"));
        assert_eq!(named.object_congestion.as_deref(), Some("cubic"));
        assert!(serde_yaml::to_string(&named).expect("written").contains("object_congestion: cubic"));
        // what a unit would write into a command line is a word, or refused by the key's name
        let refused: Inventory =
            serde_yaml::from_str(&format!("{THREE}object_congestion: 'bbr; reboot'\n")).expect("parses");
        let error = refused.validate_shape().expect_err("a name no kernel gives");
        assert!(error.to_string().contains("object_congestion"), "{error}");
    }

    /// A deployment's hosts keep every connection's window through an idle unless it names
    /// otherwise, and null leaves each host's own, which an inventory written back names as it read
    /// them (F113)
    #[test]
    fn slow_start_after_idle_is_off_unless_named() {
        // unnamed, off, and not written back
        let default = parse(THREE);
        assert_eq!(default.slow_start_after_idle, Some(false));
        assert!(!serde_yaml::to_string(&default).expect("written").contains("slow_start_after_idle"));
        // null, each host's own, written back as null
        let hosts = parse(&format!("{THREE}slow_start_after_idle: null\n"));
        assert_eq!(hosts.slow_start_after_idle, None);
        assert!(serde_yaml::to_string(&hosts)
            .expect("written")
            .contains("slow_start_after_idle: null"));
        // and on as named, written back
        let on = parse(&format!("{THREE}slow_start_after_idle: true\n"));
        assert_eq!(on.slow_start_after_idle, Some(true));
        assert!(serde_yaml::to_string(&on).expect("written").contains("slow_start_after_idle: true"));
    }
}
