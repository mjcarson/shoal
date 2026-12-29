//! The `shoal.yml` each deployed node starts from
//!
//! A mirror of the fields of shoal-core's `Conf` a deployment writes, and nothing else: this
//! crate links the client half alone ([F15](../../../docs/src/features/client-server-split.md)),
//! so it cannot name `Conf`. What keeps the mirror honest is a test in shoal-bench that parses
//! every file rendered here as a `Conf` and validates its cluster block; a field renamed on one
//! side fails it there, because `Conf` refuses unknown keys in every section written here.

use serde::Serialize;
use shoal::shared::auth::{StoredCredential, DEFAULT_ITERATIONS};
use shoal::shared::domains::FailureDomains;
use shoal::shared::grants::Grants;
use shoal::shared::pools::{BindingSpec, Media, PoolSpec};
use std::collections::BTreeMap;

use super::inventory::{Inventory, IoWorkerCpus, Node, ReplicationSpec};

/// The file a node's configuration is written to under its remote directory
pub const CONF_FILE: &str = "shoal.yml";

/// How a node enters its cluster
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// This node mints the cluster
    Bootstrap,
    /// This node joins through these control addresses
    Join(Vec<String>),
}

/// A node's whole configuration file
#[derive(Serialize, Debug)]
pub struct NodeConf {
    /// The cores and memory it runs with
    pub resources: ResourcesConf,
    /// Where clients reach it
    pub networking: NetworkingConf,
    /// Who clients have to be
    pub auth: AuthConf,
    /// Where its data lives
    pub storage: StorageConf,
    /// How much it logs
    pub tracing: TracingConf,
    /// How it answers a scan's pages, as the inventory named them
    /// ([F116](../../../docs/src/features/scan-admission.md))
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub scans: BTreeMap<String, serde_yaml::Value>,
    /// What each latency level takes of its devices and links, as the inventory named them
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub levels: BTreeMap<String, serde_yaml::Value>,
    /// Which cluster it is a member of, and how
    pub cluster: ClusterConf,
}

/// The `resources:` section
#[derive(Serialize, Debug)]
pub struct ResourcesConf {
    /// How many cores run shards
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cores: Option<usize>,
    /// Physical cores to keep off
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub exclude_cores: Vec<usize>,
    /// The memory limit, per shard, which the node's budget below bounds
    pub memory: String,
    /// The node's memory budget, which the server divides among the shards it runs
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md))
    pub node_memory: String,
    /// The cpus object work runs on ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub object_cpus: Vec<usize>,
    /// The memory object work may hold
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_memory: Option<String>,
    /// The memory the units object reads verified may be held in (F102)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_cache: Option<String>,
    /// Where each shard's io_uring workers and blocking thread run (F139)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io_worker_cpus: Option<IoWorkerCpus>,
}

/// The `networking:` section
#[derive(Serialize, Debug)]
pub struct NetworkingConf {
    /// Every interface, since peers and clients reach the node from other hosts; the node's own
    /// address when it shares its machine, so each node of the machine has its own listener
    pub interface: String,
    /// The client port
    pub port: u16,
    /// The congestion control a client's connection runs under once it carries an object, when the
    /// inventory names one; the engine's is the host's
    /// ([F112](../../../docs/src/features/object-congestion.md))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_congestion: Option<String>,
}

/// The `auth:` section
#[derive(Serialize, Debug)]
pub struct AuthConf {
    /// Every client has to authenticate
    pub required: bool,
    /// The users the deployment adds: the cluster's admin and the inventory's users
    pub users: BTreeMap<String, UserConf>,
    /// What each user may do to each table, which only the bootstrapping node's start seeds
    /// ([F77](../../../docs/src/features/authorization.md))
    #[serde(skip_serializing_if = "Grants::is_empty")]
    pub grants: Grants,
}

/// The passwords a node's users are derived from, which are never written to a host
#[derive(Debug, Clone, Default)]
pub struct Passwords {
    /// The admin's password
    pub admin: String,
    /// Each of the inventory's users' passwords, by name
    pub users: BTreeMap<String, String>,
}

impl Passwords {
    /// The passwords of a deployment that adds no user but the admin
    ///
    /// # Arguments
    ///
    /// * `admin` - The admin's password
    #[must_use]
    pub fn admin_only(admin: &str) -> Self {
        Passwords {
            admin: admin.to_string(),
            users: BTreeMap::new(),
        }
    }
}

/// One user under `auth.users`
#[derive(Serialize, Debug)]
pub struct UserConf {
    /// A derived credential, so no password is on the host
    pub scram_sha_256: StoredCredential,
}

/// The `storage:` section
#[derive(Serialize, Debug)]
pub struct StorageConf {
    /// The default storage every table uses
    pub default: StorageDefault,
    /// The storage pools objects are kept in, which only the bootstrapping node's start commits
    /// ([F80](../../../docs/src/features/object-wire.md))
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub pools: BTreeMap<String, PoolSpec>,
    /// Which pool each bucket keeps its objects in
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, BindingSpec>,
    /// This node's devices ([F85](../../../docs/src/features/devices-and-pools.md))
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub devices: Vec<shoal::shared::devices::DeviceSpec>,
    /// How its object operations wait and what its drivers take, as the inventory named them
    /// ([F92](../../../docs/src/features/reclamation-and-device-lifecycle.md))
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub object_timings: BTreeMap<String, serde_yaml::Value>,
}

/// `storage.default`
#[derive(Serialize, Debug)]
pub struct StorageDefault {
    /// The filesystem engine's paths
    pub filesystem: FilesystemConf,
}

/// `storage.default.filesystem`
#[derive(Serialize, Debug)]
pub struct FilesystemConf {
    /// Where the intent logs live
    pub latency_sensitive: PathConf,
    /// Where the archives live
    pub throughput_sensitive: ThroughputConf,
}

/// One storage path
#[derive(Serialize, Debug)]
pub struct PathConf {
    /// The directory
    pub path: String,
    /// What the device under it is, which the node takes over the kernel's word, where the inventory
    /// names it ([F175](../../../docs/src/features/latency-levels-at-a-device.md), item 541)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media: Option<Media>,
}

/// The archives' storage: a path, and the merge settings an inventory can name
#[derive(Serialize, Debug)]
pub struct ThroughputConf {
    /// The directory
    pub path: String,
    /// What the device under it is, which the node takes over the kernel's word, where the inventory
    /// names it ([F175](../../../docs/src/features/latency-levels-at-a-device.md), item 541)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media: Option<Media>,
    /// The smallest base record a merge writes fragments over
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fragment_min_bytes: Option<String>,
    /// How many fragments a chain holds before a merge writes the partition whole
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fragment_max_chain: Option<usize>,
    /// The most bytes a merge writes in one record of a sorted partition (F133)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_record_bytes: Option<String>,
}

/// The `tracing:` section
#[derive(Serialize, Debug)]
pub struct TracingConf {
    /// The level
    pub level: String,
}

/// The `cluster:` section
#[derive(Serialize, Debug)]
pub struct ClusterConf {
    /// Whether this node mints the cluster
    pub bootstrap: bool,
    /// The control addresses a joiner joins through
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub seeds: Vec<String>,
    /// The address peers reach this node at
    pub advertise: String,
    /// The address clients are told to reach this node at
    pub client_advertise: String,
    /// The data peer port
    pub port: u16,
    /// The control port
    pub control_port: u16,
    /// Whether the control thread may share a physical core with a shard
    pub control_core_shared: bool,
    /// The cpu the control thread is pinned to, when the inventory names one; cpu 0 otherwise
    #[serde(skip_serializing_if = "Option::is_none")]
    pub control_core: Option<usize>,
    /// How many nodes vote in the control group
    pub control_voters: u32,
    /// How many replicas every tablet is meant to have
    pub replication_factor: u32,
    /// The principals allowed to change the cluster
    pub admins: Vec<String>,
    /// The peer lanes' certificate, key and authority; none when the deployment's lanes are
    /// plaintext ([F103](../../../docs/src/features/plaintext-peer-lanes.md))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConf>,
    /// The transport settings the inventory names, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<TransportConf>,
    /// The move settings the inventory names, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migration: Option<MigrationConf>,
    /// The plan settings the inventory names, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rebalance: Option<RebalanceConf>,
    /// The failover base the inventory names, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_failover_after: Option<String>,
    /// The grace a down member is removed after, if the inventory names one (F93)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_remove_after: Option<String>,
    /// The replication settings the inventory names for this node, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replication: Option<ReplicationConf>,
    /// This node's share of the groups' leads, if the inventory names one
    /// ([F58](../../../docs/src/features/weighted-leadership.md))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lead_weight: Option<u32>,
    /// Where this node stands: always a host, the node's name when the inventory names none
    /// ([F81](../../../docs/src/features/failure-domains.md))
    pub failure_domains: FailureDomains,
}

/// `cluster.replication`, only the keys an inventory can set
#[derive(Serialize, Debug, Default)]
pub struct ReplicationConf {
    /// How long the WAL writer waits after a sync for more appends
    /// ([O61](../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wal_commit_delay: Option<String>,
    /// How many entries of its log a group keeps behind its checkpoint
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retained_entries: Option<u64>,
    /// How many sealed WAL bytes a shard keeps for slow copies
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retained_bytes: Option<String>,
    /// How many sealed WAL bytes past `retained_bytes` a shard keeps for snapshots in flight
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold_bytes: Option<String>,
    /// How large a WAL segment grows before it is sealed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_bytes: Option<String>,
    /// How long one snapshot transfer may take
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_timeout: Option<String>,
    /// Whether a strong read on a group the node leads is served inside its lease
    /// ([F100](../../../docs/src/features/lease-reads.md))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_reads: Option<bool>,
    /// How the node's shards write their WALs and make them durable
    /// ([F138](../../../docs/src/features/wal-segments-written-ahead.md))
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wal_mode: Option<String>,
}

impl ReplicationConf {
    /// The keys a node's inventory names, or none when it names none
    ///
    /// # Arguments
    ///
    /// * `wal_commit_delay` - The node's own, its group's or the deployment's WAL delay
    /// * `spec` - The deployment's replication block
    fn named(wal_commit_delay: Option<String>, spec: Option<&ReplicationSpec>) -> Option<Self> {
        // every key the inventory names, each left out when it does not
        let spec = spec.cloned().unwrap_or_default();
        let conf = ReplicationConf {
            wal_commit_delay,
            retained_entries: spec.retained_entries,
            retained_bytes: spec.retained_bytes,
            hold_bytes: spec.hold_bytes,
            segment_bytes: spec.segment_bytes,
            snapshot_timeout: spec.snapshot_timeout,
            lease_reads: spec.lease_reads,
            wal_mode: spec.wal_mode,
        };
        // a block with nothing in it is not written at all
        let empty = conf.wal_commit_delay.is_none()
            && conf.retained_entries.is_none()
            && conf.retained_bytes.is_none()
            && conf.hold_bytes.is_none()
            && conf.segment_bytes.is_none()
            && conf.snapshot_timeout.is_none()
            && conf.lease_reads.is_none()
            && conf.wal_mode.is_none();
        (!empty).then_some(conf)
    }
}

/// `cluster.migration`, only the keys an inventory can set
#[derive(Serialize, Debug)]
pub struct MigrationConf {
    /// How long a retired copy is kept before it is reclaimed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retire_after: Option<String>,
    /// How many bytes a second the node sends on snapshot streams
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_bytes_per_sec: Option<String>,
    /// How long one move may take, snapshot and catch-up together
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
}

/// `cluster.rebalance`, only the keys an inventory can set
#[derive(Serialize, Debug)]
pub struct RebalanceConf {
    /// How many moves one member may be the source of, and the destination of, at once
    pub moves_per_node: u32,
}

impl MigrationConf {
    /// The keys an inventory names, or none when it names none
    ///
    /// # Arguments
    ///
    /// * `retire_after` - The deployment's retirement grace
    /// * `spec` - The deployment's replication block
    fn named(retire_after: Option<String>, spec: Option<&ReplicationSpec>) -> Option<Self> {
        // the stream budget lives in the replication block and renders here
        let stream_bytes_per_sec = spec.and_then(|spec| spec.stream_bytes_per_sec.clone());
        // and so does a move's deadline
        let timeout = spec.and_then(|spec| spec.migration_timeout.clone());
        // a block with nothing in it is not written at all
        (retire_after.is_some() || stream_bytes_per_sec.is_some() || timeout.is_some()).then_some(
            MigrationConf {
                retire_after,
                stream_bytes_per_sec,
                timeout,
            },
        )
    }
}

/// `cluster.tls`
#[derive(Serialize, Debug)]
pub struct TlsConf {
    /// This node's leaf
    pub cert: String,
    /// Its key
    pub key: String,
    /// The authority every node trusts
    pub ca: String,
    /// A leaf has to name its node
    pub bind_identity: bool,
}

/// `cluster.transport`, only the keys an inventory can set
#[derive(Serialize, Debug)]
pub struct TransportConf {
    /// The congestion control every object lane runs under, which the engine leaves the host's
    /// unless named ([F112](../../../docs/src/features/object-congestion.md))
    pub object_congestion: String,
}

/// Where a node's files live under its remote directory
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// The remote directory
    pub dir: String,
}

impl Layout {
    /// The server program
    ///
    /// # Arguments
    ///
    /// * `server` - The program's file name
    #[must_use]
    pub fn binary(&self, server: &str) -> String {
        format!("{}/bin/{server}", self.dir)
    }

    /// The configuration file
    #[must_use]
    pub fn conf(&self) -> String {
        format!("{}/{CONF_FILE}", self.dir)
    }

    /// The storage directory
    #[must_use]
    pub fn data(&self) -> String {
        format!("{}/data", self.dir)
    }

    /// The peer TLS directory
    #[must_use]
    pub fn tls(&self) -> String {
        format!("{}/tls", self.dir)
    }

    /// The node's leaf
    #[must_use]
    pub fn cert(&self) -> String {
        format!("{}/node.pem", self.tls())
    }

    /// The leaf's key
    #[must_use]
    pub fn key(&self) -> String {
        format!("{}/node.key", self.tls())
    }

    /// The authority
    #[must_use]
    pub fn ca(&self) -> String {
        format!("{}/ca.pem", self.tls())
    }
}

/// Build a node's configuration
///
/// # Arguments
///
/// * `inventory` - The deployment
/// * `node` - The node it is for
/// * `entry` - Whether it mints the cluster or joins it
/// * `passwords` - The passwords of the admin and every user, derived here and never written
#[must_use]
pub fn node_conf(
    inventory: &Inventory,
    node: &Node,
    entry: &Entry,
    passwords: &Passwords,
) -> NodeConf {
    // where this node's files go on its host, a directory of its own when it shares its machine
    let layout = Layout {
        dir: node.remote_dir.clone(),
    };
    // bootstrap or seeds, never both
    let (bootstrap, seeds) = match entry {
        Entry::Bootstrap => (true, Vec::new()),
        Entry::Join(seeds) => (false, seeds.clone()),
    };
    // the admin's credential and every user's, derived so the host holds no password
    let mut users = BTreeMap::new();
    users.insert(
        inventory.admin.clone(),
        UserConf {
            scram_sha_256: StoredCredential::from_password(&passwords.admin, DEFAULT_ITERATIONS),
        },
    );
    for (user, password) in &passwords.users {
        users.insert(
            user.clone(),
            UserConf {
                scram_sha_256: StoredCredential::from_password(password, DEFAULT_ITERATIONS),
            },
        );
    }
    NodeConf {
        resources: ResourcesConf {
            cores: node.resources.cores,
            exclude_cores: node.resources.exclude_cores.clone(),
            // the inventory names a node's memory; a node runs a shard per core, and each
            // shard evicts against its own budget, so the node's is divided by the server
            memory: node.resources.memory.clone(),
            node_memory: node.resources.memory.clone(),
            object_cpus: node.resources.object_cpus.clone(),
            object_memory: node.resources.object_memory.clone(),
            object_cache: node.resources.object_cache.clone(),
            io_worker_cpus: node.resources.io_worker_cpus.clone(),
        },
        networking: NetworkingConf {
            // every interface for a node alone on its machine; a node sharing one binds its own
            // address, since nodes binding every interface on one port would split its clients
            // between them through SO_REUSEPORT without a word
            interface: if node.colocated {
                node.address.to_string()
            } else {
                "0.0.0.0".to_string()
            },
            port: inventory.ports.client,
            // the congestion control a client's connection takes once it carries an object, when
            // the inventory names one (F112)
            object_congestion: inventory.object_congestion.clone(),
        },
        auth: AuthConf {
            required: true,
            users,
            grants: inventory.grants.clone(),
        },
        // the directories this node resolved over its group and the deployment (F53)
        storage: StorageConf {
            default: StorageDefault {
                filesystem: FilesystemConf {
                    latency_sensitive: PathConf {
                        path: node.storage.latency.clone(),
                        // each root's media, named with its directory (item 541)
                        media: node.storage.latency_media,
                    },
                    throughput_sensitive: ThroughputConf {
                        path: node.storage.throughput.clone(),
                        media: node.storage.throughput_media,
                        fragment_min_bytes: inventory
                            .replication
                            .as_ref()
                            .and_then(|spec| spec.fragment_min_bytes.clone()),
                        fragment_max_chain: inventory
                            .replication
                            .as_ref()
                            .and_then(|spec| spec.fragment_max_chain),
                        max_record_bytes: inventory
                            .replication
                            .as_ref()
                            .and_then(|spec| spec.max_record_bytes.clone()),
                    },
                },
            },
            // the deployment's pools and bindings, on every node: only the bootstrapper's are
            // committed, and a joiner's copy is ignored for them (F80)
            pools: inventory.pools.clone(),
            buckets: inventory.buckets.clone(),
            // the node's own devices, resolved over its group and the deployment (F85)
            devices: node.devices.clone(),
            // and the deployment's object timings, judged by the node's start (F92)
            object_timings: inventory.object_timings.clone(),
        },
        tracing: TracingConf {
            level: inventory.tracing.clone(),
        },
        // the deployment's scan settings, judged by the node's start (F116)
        scans: inventory.scans.clone(),
        // and its levels' pace at a device and a link, judged by the node's start too (F175)
        levels: inventory.levels.clone(),
        cluster: ClusterConf {
            bootstrap,
            seeds,
            advertise: node.address.to_string(),
            client_advertise: node.client_addr(&inventory.ports),
            port: inventory.ports.peer,
            control_port: inventory.ports.control,
            control_core_shared: node.resources.control_core_shared,
            // the control thread's cpu, when the inventory names one
            control_core: node.resources.control_core,
            control_voters: inventory.control_voters,
            replication_factor: inventory.replication_factor,
            admins: vec![inventory.admin.clone()],
            // the peer lanes' files, unless the deployment's lanes are plaintext (F103)
            tls: (!inventory.plaintext_lanes).then(|| TlsConf {
                cert: layout.cert(),
                key: layout.key(),
                ca: layout.ca(),
                bind_identity: true,
            }),
            // and the congestion control every object lane runs under, when the inventory names one
            transport: inventory
                .object_congestion
                .clone()
                .map(|object_congestion| TransportConf { object_congestion }),
            migration: MigrationConf::named(
                inventory.retire_after.clone(),
                inventory.replication.as_ref(),
            ),
            // the moves one member takes part in at once, when the inventory names it
            rebalance: inventory
                .replication
                .as_ref()
                .and_then(|spec| spec.moves_per_node)
                .map(|moves_per_node| RebalanceConf { moves_per_node }),
            primary_failover_after: inventory.failover.clone(),
            // and the grace a down member is removed after
            auto_remove_after: inventory.auto_remove_after.clone(),
            // the node's own, its group's or the deployment's WAL delay (O61), and the
            // deployment's retention and snapshot deadline
            replication: ReplicationConf::named(
                node.wal_commit_delay.clone(),
                inventory.replication.as_ref(),
            ),
            // the node's own or its group's share of the leads (F58)
            lead_weight: node.lead_weight,
            // the host it stands on, its own, its group's or its name (F81)
            failure_domains: node.failure_domains.clone(),
        },
    }
}

/// Render a node's configuration file
///
/// # Arguments
///
/// * `inventory` - The deployment
/// * `node` - The node it is for
/// * `entry` - Whether it mints the cluster or joins it
/// * `passwords` - The passwords of the admin and every user, derived here and never written
///
/// # Errors
///
/// When the configuration cannot be written as YAML.
pub fn render(
    inventory: &Inventory,
    node: &Node,
    entry: &Entry,
    passwords: &Passwords,
) -> color_eyre::Result<String> {
    // a header saying where the file came from, then the file
    let body = serde_yaml::to_string(&node_conf(inventory, node, entry, passwords))?;
    Ok(format!(
        "# written by shoaladm for {} node {}; rewritten on every deploy\n{body}",
        inventory.name, node.name
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::inventory::{IoWorkerPolicy, Resources};

    /// A bootstrap file mints and a join file seeds, and neither holds the password
    #[test]
    fn a_node_file_says_how_it_enters_and_holds_no_password() {
        // a two node inventory
        let server = std::env::current_exe().expect("the test binary");
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 2\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n  - {{name: b, address: 10.0.0.2}}\n",
            server.display()
        ))
        .expect("an inventory");
        let a = inventory.node("a").unwrap();
        let b = inventory.node("b").unwrap();
        // the bootstrapper mints and names no seeds
        let first = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("hunter2")).expect("a file");
        assert!(first.contains("bootstrap: true"));
        assert!(!first.contains("seeds"));
        assert!(first.contains("advertise: 10.0.0.1"));
        assert!(first.contains("client_advertise: 10.0.0.1:12000"));
        assert!(first.contains("path: /opt/shoal-deploy/lab/data"));
        assert!(first.contains("cert: /opt/shoal-deploy/lab/tls/node.pem"));
        // the joiner names the bootstrapper's control address
        let second = render(
            &inventory,
            &b,
            &Entry::Join(vec![a.control_addr(&inventory.ports)]),
            &Passwords::admin_only("hunter2"),
        )
        .expect("a file");
        assert!(second.contains("bootstrap: false"));
        assert!(second.contains("- 10.0.0.1:12002"));
        // each names the host it stands on, its name when the inventory names none (F81), and no
        // rack or zone, since the inventory names neither (F83)
        assert!(first.contains("failure_domains:\n    host: a"), "{first}");
        assert!(second.contains("failure_domains:\n    host: b"), "{second}");
        assert!(
            !first.contains("rack:") && !first.contains("zone:"),
            "{first}"
        );
        // a rack and zone the inventory names are written beside the host
        let mut racked = inventory.clone();
        racked.nodes[1].failure_domains = Some(FailureDomains::default().rack("r2").zone("hall"));
        let placed = render(
            &racked,
            &racked.node("b").unwrap(),
            &Entry::Join(vec![a.control_addr(&inventory.ports)]),
            &Passwords::admin_only("hunter2"),
        )
        .expect("a file");
        assert!(
            placed.contains("failure_domains:\n    host: b\n    rack: r2\n    zone: hall"),
            "{placed}"
        );
        // the password itself is on neither
        assert!(!first.contains("hunter2") && !second.contains("hunter2"));
        // no replication block unless the inventory names one, and then only what it names
        assert!(!first.contains("retained_"));
        let mut kept = inventory.clone();
        kept.replication = Some(ReplicationSpec {
            retained_entries: Some(5_000),
            retained_bytes: None,
            hold_bytes: Some("2GiB".into()),
            stream_bytes_per_sec: Some("4MiB".into()),
            segment_bytes: Some("32MiB".into()),
            fragment_min_bytes: None,
            fragment_max_chain: Some(0),
            max_record_bytes: Some("2MiB".into()),
            moves_per_node: Some(6),
            migration_timeout: Some("1h".into()),
            snapshot_timeout: Some("10m".into()),
            lease_reads: Some(true),
            wal_mode: Some("shared".into()),
        });
        let shrunk = render(&kept, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).expect("a file");
        // lease reads land in the replication block, and nowhere unless named (F100)
        assert!(shrunk.contains("lease_reads: true"), "{shrunk}");
        assert!(!first.contains("lease_reads"), "{first}");
        // and the WAL's mode beside them, nowhere unless named (F138)
        assert!(shrunk.contains("wal_mode: shared"), "{shrunk}");
        assert!(!first.contains("wal_mode"), "{first}");
        // the chain setting lands beside the archives' path, and the unnamed one nowhere
        assert!(shrunk.contains("fragment_max_chain: 0"), "{shrunk}");
        assert!(!shrunk.contains("fragment_min_bytes"), "{shrunk}");
        // the record bound beside them, and nowhere unless named (F133)
        assert!(shrunk.contains("max_record_bytes: 2MiB"), "{shrunk}");
        assert!(!first.contains("max_record_bytes"), "{first}");
        assert!(!first.contains("fragment_"), "{first}");
        assert!(shrunk.contains("rebalance:\n    moves_per_node: 6"), "{shrunk}");
        assert!(shrunk.contains("timeout: 1h"), "{shrunk}");
        assert!(!first.contains("rebalance:"), "{first}");
        assert!(shrunk.contains("retained_entries: 5000"), "{shrunk}");
        assert!(shrunk.contains("snapshot_timeout: 10m"));
        assert!(shrunk.contains("hold_bytes: 2GiB"), "{shrunk}");
        assert!(shrunk.contains("segment_bytes: 32MiB"), "{shrunk}");
        assert!(shrunk.contains("migration:\n    stream_bytes_per_sec: 4MiB"), "{shrunk}");
        assert!(!shrunk.contains("retained_bytes") && !shrunk.contains("wal_commit_delay"));
        // a node's own resources are the ones written
        let mut small = b.clone();
        small.resources = Resources {
            cores: Some(2),
            ..Resources::default()
        };
        let third = render(&inventory, &small, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        assert!(third.contains("cores: 2"));
        // and a node's cache of read units is rendered as it is named, and left out unnamed (F102)
        assert!(!third.contains("object_cache"), "{third}");
        let mut cached = b.clone();
        cached.resources = Resources {
            object_cpus: vec![1],
            object_cache: Some("2GiB".into()),
            ..Resources::default()
        };
        let fourth = render(&inventory, &cached, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        assert!(fourth.contains("object_cache: 2GiB"), "{fourth}");
        // and where its shards' io_uring workers run, as named and left out unnamed (F139)
        assert!(!fourth.contains("io_worker_cpus"), "{fourth}");
        for (setting, written) in [
            (
                IoWorkerCpus::Policy(IoWorkerPolicy::Control),
                "io_worker_cpus: control",
            ),
            (
                IoWorkerCpus::Policy(IoWorkerPolicy::Spare),
                "io_worker_cpus: spare",
            ),
            (
                IoWorkerCpus::Cpus(vec![1, 7]),
                "io_worker_cpus:\n  - 1\n  - 7",
            ),
        ] {
            let mut placed = b.clone();
            placed.resources = Resources {
                io_worker_cpus: Some(setting),
                ..Resources::default()
            };
            let rendered = render(
                &inventory,
                &placed,
                &Entry::Bootstrap,
                &Passwords::admin_only("x"),
            )
            .unwrap();
            assert!(rendered.contains(written), "{rendered}");
        }
        // the move settings are left to the engine unless the inventory names them
        assert!(!first.contains("migration"));
        // and so is the failover base
        assert!(!first.contains("primary_failover_after"));
        let mut fast = inventory.clone();
        fast.failover = Some("1s".into());
        let failover = render(&fast, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        assert!(failover.contains("primary_failover_after: 1s"), "{failover}");
        // and the grace a down member is removed after (F93)
        assert!(!first.contains("auto_remove_after"));
        let mut graced = inventory.clone();
        graced.auto_remove_after = Some("2m".into());
        let graced = render(&graced, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        assert!(graced.contains("auto_remove_after: 2m"), "{graced}");
        let mut quick = inventory.clone();
        quick.retire_after = Some("15s".into());
        let fourth = render(&quick, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        assert!(fourth.contains("migration:\n    retire_after: 15s"));
    }

    /// A node sharing its machine binds its own address and names its control core, and lives
    /// under a directory of its own; a node alone binds every interface, as before
    #[test]
    fn a_node_sharing_its_machine_binds_its_own_address() {
        let server = std::env::current_exe().expect("the test binary");
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: loop\nreplication_factor: 1\nnodes:\n  \
             - {{name: a, ssh: europa, address: 127.0.0.11, resources: {{cores: 2, control_core: 1}}}}\n  \
             - {{name: b, ssh: europa, address: 127.0.0.12, resources: {{cores: 2, control_core: 5}}}}\n  \
             - {{name: c, address: 10.0.0.3}}\n",
            server.display()
        ))
        .expect("an inventory");
        let read = |name: &str| -> serde_yaml::Value {
            let node = inventory.node(name).unwrap();
            let file = render(&inventory, &node, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
            serde_yaml::from_str(&file).unwrap()
        };
        let a = read("a");
        // its own address for clients, and for peers and control, which bind what is advertised
        assert_eq!(a["networking"]["interface"].as_str(), Some("127.0.0.11"));
        assert_eq!(a["cluster"]["advertise"].as_str(), Some("127.0.0.11"));
        assert_eq!(a["cluster"]["control_core"].as_u64(), Some(1));
        assert_eq!(
            a["cluster"]["tls"]["cert"].as_str(),
            Some("/opt/shoal-deploy/loop/a/tls/node.pem")
        );
        assert_eq!(
            a["storage"]["default"]["filesystem"]["latency_sensitive"]["path"].as_str(),
            Some("/opt/shoal-deploy/loop/a/data")
        );
        // the node alone binds every interface and names no control core
        let c = read("c");
        assert_eq!(c["networking"]["interface"].as_str(), Some("0.0.0.0"));
        assert!(c["cluster"].get("control_core").is_none(), "{c:?}");
        assert_eq!(c["cluster"]["tls"]["cert"].as_str(), Some("/opt/shoal-deploy/loop/tls/node.pem"));
    }

    /// A node's memory is written as the node's budget, which the server divides among its shards (item 149)
    ///
    /// The inventory's `memory` is a node's, and was written as `resources.memory`, which each
    /// shard evicts against on its own: six cores made an 8 GiB node a 48 GiB one, and a lab node
    /// on a 14 GB host was killed by the kernel for it
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)).
    #[test]
    fn a_node_file_names_its_memory_as_the_nodes_budget() {
        let server = std::env::current_exe().expect("the test binary");
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 1\nresources: {{cores: 6, memory: 8Gi}}\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n",
            server.display()
        ))
        .expect("an inventory");
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        // the node's budget, which the server shares among the shards it starts
        assert_eq!(conf["resources"]["node_memory"].as_str(), Some("8Gi"), "{file}");
        // and each shard's own ceiling is no more than the whole
        assert_eq!(conf["resources"]["memory"].as_str(), Some("8Gi"), "{file}");
    }

    /// An inventory's object timings reach every node's file as written, and a node's file names
    /// none when the inventory sets none (F92)
    #[test]
    fn a_node_file_carries_the_inventorys_object_timings() {
        let server = std::env::current_exe().expect("the test binary");
        let yaml = |timings: &str| {
            format!(
                "server: {}\nname: lab\nreplication_factor: 1\n{timings}nodes:\n  - {{name: a, address: 10.0.0.1}}\n",
                server.display()
            )
        };
        // a shortened grace and poll, as the lab's runs take them
        let inventory: Inventory =
            serde_yaml::from_str(&yaml("object_timings: {reclaim_grace: 30s, reclaim_poll: 10s}\n")).expect("an inventory");
        inventory.validate().expect("a valid inventory");
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        let timings = &conf["storage"]["object_timings"];
        assert_eq!(timings["reclaim_grace"].as_str(), Some("30s"), "{file}");
        assert_eq!(timings["reclaim_poll"].as_str(), Some("10s"), "{file}");
        // and none at all without them
        let inventory: Inventory = serde_yaml::from_str(&yaml("")).expect("an inventory");
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        assert!(conf["storage"].get("object_timings").is_none(), "{file}");
    }

    /// An inventory's scan and level settings reach every node's file as written, and a node's file
    /// names neither when the inventory sets none (F116, F119,
    /// [F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn a_node_file_carries_the_inventorys_scans() {
        let server = std::env::current_exe().expect("the test binary");
        let yaml = |scans: &str| {
            format!(
                "server: {}\nname: lab\nreplication_factor: 1\n{scans}nodes:\n  - {{name: a, address: 10.0.0.1}}\n",
                server.display()
            )
        };
        // pages a shard reads at once, and a disk's ceiling and trickle, as X18 moves them, under levels
        let inventory: Inventory = serde_yaml::from_str(&yaml(
            "scans: {pages_in_flight: 3}\nlevels: {bulk: {disk: {ceiling: 64MiB, trickle: 4MiB}}}\n",
        ))
        .expect("an inventory");
        inventory.validate().expect("a valid inventory");
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        assert_eq!(conf["scans"]["pages_in_flight"].as_u64(), Some(3), "{file}");
        let disk = &conf["levels"]["bulk"]["disk"];
        assert_eq!(disk["ceiling"].as_str(), Some("64MiB"), "{file}");
        assert_eq!(disk["trickle"].as_str(), Some("4MiB"), "{file}");
        // and none at all without them
        let inventory: Inventory = serde_yaml::from_str(&yaml("")).expect("an inventory");
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        assert!(conf.get("scans").is_none() && conf.get("levels").is_none(), "{file}");
    }

    /// A node's own two directories are the ones its file names, each under its own writer
    #[test]
    fn a_node_file_names_the_directories_its_group_gives_it() {
        // a group splitting the logs from the archives, and a node that names none of its own
        let server = std::env::current_exe().expect("the test binary");
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 1\ngroups:\n  split:\n    storage: {{latency: /mnt/nvme/shoal, throughput: /mnt/bulk/shoal}}\nnodes:\n  - {{name: a, address: 10.0.0.1, group: split}}\n",
            server.display()
        ))
        .expect("an inventory");
        inventory.validate().expect("a valid inventory");
        let a = inventory.node("a").unwrap();
        // the file is parsed back rather than searched, so the path is judged under its writer
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        let filesystem = &conf["storage"]["default"]["filesystem"];
        assert_eq!(filesystem["latency_sensitive"]["path"].as_str(), Some("/mnt/nvme/shoal"));
        assert_eq!(filesystem["throughput_sensitive"]["path"].as_str(), Some("/mnt/bulk/shoal"));
    }

    /// [Resolved #541](../../../docs/src/appendix/resolved/root-media-unread.md). A root's media the
    /// inventory names is rendered beside its directory, as the node's config reads it, and none is
    /// rendered where none is named, so the kernel's word stands
    #[test]
    fn a_roots_media_is_rendered() {
        // logs on solid state and archives on disks, named by a group, and a node in no group
        let server = std::env::current_exe().expect("the test binary");
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 1\ngroups:\n  split:\n    storage: {{latency: /mnt/nvme/shoal, latency_media: solid_state, throughput: /hdd/shoal, throughput_media: rotational}}\nnodes:\n  - {{name: a, address: 10.0.0.1, group: split}}\n  - {{name: b, address: 10.0.0.2}}\n",
            server.display()
        ))
        .expect("an inventory");
        inventory.validate().expect("a valid inventory");
        // each root's media beside its path
        let a = inventory.node("a").unwrap();
        let file = render(&inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        let filesystem = &conf["storage"]["default"]["filesystem"];
        assert_eq!(filesystem["latency_sensitive"]["media"].as_str(), Some("solid_state"), "{file}");
        assert_eq!(filesystem["throughput_sensitive"]["media"].as_str(), Some("rotational"), "{file}");
        // and none where none is named
        let b = inventory.node("b").unwrap();
        let file = render(&inventory, &b, &Entry::Bootstrap, &Passwords::admin_only("x")).unwrap();
        let conf: serde_yaml::Value = serde_yaml::from_str(&file).unwrap();
        let filesystem = &conf["storage"]["default"]["filesystem"];
        assert!(filesystem["latency_sensitive"].get("media").is_none(), "{file}");
        assert!(filesystem["throughput_sensitive"].get("media").is_none(), "{file}");
    }

    /// A deployment whose peer lanes are plaintext renders no `cluster.tls`, where one of mutual
    /// TLS renders the node's leaf, key and authority (F103)
    #[test]
    fn plaintext_lanes_render_no_tls() {
        // the same two node inventory, its lanes unnamed and named plaintext
        let server = std::env::current_exe().expect("the test binary");
        let inventory = |extra: &str| -> Inventory {
            serde_yaml::from_str(&format!(
                "server: {}\nname: lab\nreplication_factor: 2\n{extra}nodes:\n  - {{name: a, address: 10.0.0.1}}\n  - {{name: b, address: 10.0.0.2}}\n",
                server.display()
            ))
            .expect("an inventory")
        };
        // each node's file, parsed back
        let rendered = |inventory: &Inventory| -> serde_yaml::Value {
            let a = inventory.node("a").unwrap();
            let file = render(inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("hunter2")).expect("a file");
            serde_yaml::from_str(&file).expect("yaml")
        };
        let tls = rendered(&inventory(""));
        assert_eq!(tls["cluster"]["tls"]["cert"].as_str(), Some("/opt/shoal-deploy/lab/tls/node.pem"));
        assert_eq!(tls["cluster"]["tls"]["bind_identity"].as_bool(), Some(true));
        let plaintext = rendered(&inventory("plaintext_lanes: true\n"));
        assert!(plaintext["cluster"].get("tls").is_none(), "{plaintext:?}");
        // and nothing else of the cluster block moves
        assert_eq!(plaintext["cluster"]["advertise"], tls["cluster"]["advertise"]);
    }

    /// A deployment's congestion control for objects is named in each node's file only when the
    /// inventory names one, in the client's section and the transport's alike (F112, F113)
    #[test]
    fn object_congestion_renders_only_when_named() {
        // the same two node inventory, its congestion control unnamed, null and named
        let server = std::env::current_exe().expect("the test binary");
        let inventory = |extra: &str| -> Inventory {
            serde_yaml::from_str(&format!(
                "server: {}\nname: lab\nreplication_factor: 2\n{extra}nodes:\n  - {{name: a, address: 10.0.0.1}}\n  - {{name: b, address: 10.0.0.2}}\n",
                server.display()
            ))
            .expect("an inventory")
        };
        // each node's file, as text and parsed back
        let rendered = |inventory: &Inventory| -> (String, serde_yaml::Value) {
            let a = inventory.node("a").unwrap();
            let file = render(inventory, &a, &Entry::Bootstrap, &Passwords::admin_only("hunter2")).expect("a file");
            let parsed = serde_yaml::from_str(&file).expect("yaml");
            (file, parsed)
        };
        // unnamed and null, the host's, which is the engine's own: left out of both sections
        for extra in ["", "object_congestion: null\n"] {
            let (hosts, parsed) = rendered(&inventory(extra));
            assert!(!hosts.contains("object_congestion"), "{hosts}");
            assert!(parsed["cluster"].get("transport").is_none(), "{hosts}");
        }
        // and a name as named
        let (named, parsed) = rendered(&inventory("object_congestion: cubic\n"));
        assert_eq!(parsed["networking"]["object_congestion"].as_str(), Some("cubic"), "{named}");
        assert_eq!(parsed["cluster"]["transport"]["object_congestion"].as_str(), Some("cubic"), "{named}");
    }
}
