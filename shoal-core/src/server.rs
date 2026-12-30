use glommio::{CpuSet, PoolThreadHandles};
use rkyv::rancor::Strategy;
use rkyv::Archive;
use rkyv::{
    bytecheck::CheckBytes,
    de::Pool,
    validation::{archive::ArchiveValidator, shared::SharedValidator, Validator},
};
use std::marker::PhantomData;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{event, instrument, Level};

#[cfg(test)]
pub(crate) mod alloc_count;
mod args;
pub mod authorize;
pub mod budget;
pub mod cancel;
mod comms;
pub mod conf;
pub mod control;
pub mod database;
pub mod devices;
pub mod errors;
pub mod export;
pub mod faults;
pub mod hosting;
pub mod installing;
pub mod io_workers;
pub mod level_queues;
pub mod link_pace;
pub mod map;
pub mod memory;
pub mod messages;
#[cfg(feature = "loop-profile")]
pub mod loop_profile;
pub mod meta;
pub mod node;
pub mod objects;
pub mod partitions;
pub mod peer;
pub mod recover;
pub mod rehome;
pub mod replication;
pub mod request_body;
pub mod ring;
pub mod routing;
pub mod running;
pub mod scan_shares;
pub mod scans;
pub mod shard;
pub mod sheds;
pub mod stage_profile;
pub mod step_clock;
pub mod steps;
pub mod tables;
pub mod tls;
pub mod trace;
pub mod turns;
pub mod wal;

pub use crate::shared::protocol::admin::{AdminKind, AdminRequest, AdminResponse};
use comms::Comms;
pub use conf::Conf;
pub use control::{
    ControlHandle, ControlPlacement, DataReadiness, JoinStatus, ReadinessView, TopologyView,
};
pub use errors::ServerError;
pub use hosting::Hosting;
pub use map::TabletMap;
pub use meta::{ClusterIntent, DirectoryLock, Identity, PendingRehome, StorageMeta};
pub use rehome::RehomeReport;
pub use tables::storage::fs::sweep::SweepReport;
pub use shard::ShardEvent;

use crate::server::errors::ShoalError;

use crate::server::database::ShoalDatabase;
use crate::shared::{queries::Queries, traits::QuerySupport};

/// How long the pool waits for its control plane before it starts a shard
///
/// A fresh bootstrap is a group of one electing itself; a joiner and a restart are a store
/// opened and a listener bound. None of them waits on a peer.
const CONTROL_START_TIMEOUT: Duration = Duration::from_secs(60);

/// A pool of ShoalDB shards
///
/// `start` spawns the shard threads and returns before any of them has bound, which is the
/// glommio shape and cannot change. What can is that the pool now hears from every shard:
/// [`ShoalPool::ready`] waits until each one has bound, joined the mesh and started its loaders,
/// or reports the first one that failed, and [`ShoalPool::failure`] asks afterwards whether one
/// has died since. Before [item 58](../../docs/src/appendix/resolved/unreported-shard-death.md)
/// a shard that could not bind was indistinguishable from one still starting, and the only
/// caller that noticed was a readiness probe timing out thirty seconds later.
///
/// A config that asks for port `0` gets a real port: the pool reserves one with `SO_REUSEPORT`
/// before the shards start, hands them the number, and holds the reservation - bound, never
/// listening, so no connection can land on it - until every shard has bound the same port.
/// That is what lets a test fixture start any number of servers without a port race
/// ([C11](../../docs/src/distributed/testing.md)).
///
/// A config with a `cluster:` block gets a control plane beside its shards
/// ([F37](../../docs/src/features/node-identity-control-plane.md)): the control core is resolved
/// and kept away from the shards first, the storage directory is locked and its marker claimed
/// with the node's identity, the control thread is started before the shards and stopped after
/// them, and `ready` waits for it too. Without the block none of that exists, and the shard path
/// is what it always was.
pub struct ShoalPool<S: ShoalDatabase> {
    /// A handle to the Shoal shard threads
    shard_handles: PoolThreadHandles<Result<(), ServerError>>,
    /// Whether this shoal pool should start shutting down or not
    should_shutdown: Arc<AtomicBool>,
    /// What the shards report back: one `Ready` each, and a `Failed` if one dies
    events: Receiver<ShardEvent>,
    /// How many shards were started, which is how many `Ready` events readiness waits for
    shards: usize,
    /// The address the shards were told to bind, with a port of zero already resolved
    bound: SocketAddr,
    /// Whether every shard has reported ready
    ready: bool,
    /// The reserved port, held until every shard has bound it
    ///
    /// `None` when the config named a port itself, or once readiness has been established.
    reservation: Option<socket2::Socket>,
    /// Who this node is, read from the storage marker at the claim
    identity: Identity,
    /// The locks on every storage root, the primary first, held for as long as the pool exists
    _locks: Vec<DirectoryLock>,
    /// The control plane, if this is a cluster node
    control: Option<ControlHandle>,
    /// The cpus the shards run on, in ascending order
    shard_cpus: Vec<usize>,
    /// A sync sender to shard 0's mesh channel, for control operations the pool drives
    ///
    /// The pool is on no executor, so it cannot await the mesh; this is the sync half of shard
    /// 0's channel, used to ask it for the transport view or to start a bulk probe
    /// ([F38](../../../docs/src/features/inter-node-transport.md)).
    control_tx: kanal::Sender<messages::ServerMsg<S>>,
    /// A sync sender to every shard's mesh channel, for a test to fail one
    shard_txs: Vec<kanal::Sender<messages::ServerMsg<S>>>,
    /// Which executor hosts each slot and each tablet ([F47](../../docs/src/features/local-rehome.md))
    hosting: Arc<Hosting>,
    /// What the rehome this start ran moved, if the executor count had changed
    rehome: Option<RehomeReport>,
    /// What this start's sweep of the tables' archive directories removed
    /// ([Resolved #340](../../docs/src/appendix/resolved/orphan-archives-swept.md))
    swept: SweepReport,
    /// The peer lanes' certificate and authority, which a reload swaps whole
    /// ([F50](../../docs/src/features/cluster-operations.md))
    peer_tls: crate::shared::tls::PeerTlsHolder,
    /// The devices this node claimed, served by its object executors
    /// ([F85](../../docs/src/features/devices-and-pools.md))
    devices: Arc<devices::NodeDevices>,
    /// What its object executors are to be, started once the shards answer
    object_plan: Option<objects::ObjectPlan>,
    /// Its object executors, once started
    object_store: Option<objects::ObjectStore>,
    /// The same store as every shard reaches it, set once it starts
    store_cell: Arc<std::sync::OnceLock<objects::ObjectStore>>,
    /// A standalone node's pool map; a cluster node's is its control group's
    pool_map: crate::shared::poolmap::PoolMap,
    /// A standalone node's pools and bindings, as its own file and marker made them
    objects: Arc<crate::shared::pools::ObjectPolicy>,
    /// What every shard shares for a scan's pages: the scan budget
    /// ([F118](../../docs/src/features/scan-budget.md))
    scans: Arc<scans::ScanResources>,
    /// What every shard holds in rows, as each last published it
    /// ([item 338](../../docs/src/appendix/resolved/resident-floor-reserve.md))
    node_rows: Arc<memory::NodeRows>,
    /// The node's resources as its start settled them, which its floor is judged against at ready
    resources: conf::Resources,
    /// The database this shoal pool is handling
    phantom: PhantomData<S>,
}

impl<S: ShoalDatabase> ShoalPool<S>
where
    <<S::ClientType as QuerySupport>::QueryKinds as Archive>::Archived: rkyv::Deserialize<
        <S::ClientType as QuerySupport>::QueryKinds,
        Strategy<Pool, rkyv::rancor::Error>,
    >,
    for<'a> <Queries<S::ClientType> as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    /// Start this shoal database
    #[instrument(name = "ShoalPool::start", skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub fn start(mut conf: Conf) -> Result<Self, ServerError>
    where
        for<'a> <<<S as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // a user named on a server that requires no authentication could never sign in, and every
        // connection would hold every table, so it refuses the start by name rather than reading as
        // a server that grants by user ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md))
        conf.auth.check_required()?;
        // a grant on a table or bucket this schema does not serve is a grant on nothing, and one
        // on a table a bucket generated reaches what only the bucket may, so either refuses the
        // start by name rather than leaving its principal refused with no word about why
        // ([F77](../../../docs/src/features/authorization.md), [F79](../../../docs/src/features/bucket-schema.md))
        conf.auth
            .check_grants(&<S::ClientType as QuerySupport>::served())?;
        // a bucket bound to no pool, or to a pool nobody defined, has nowhere to keep an object, and
        // there is no default pool; a node whose file is the policy - a standalone node, or the one
        // that bootstraps a cluster - refuses to start on it by name. A joiner's copy is ignored for
        // the committed one, so it is read and not required to bind anything
        // ([S4](../../../docs/src/object-storage/pools-and-devices.md#pools-and-bindings-are-policy),
        // [F80](../../../docs/src/features/object-wire.md))
        if conf.cluster.as_ref().is_none_or(|cluster| cluster.bootstrap) {
            conf.storage.check_objects(
                &<S::ClientType as QuerySupport>::served(),
                conf.networking.request_body_bound(),
            )?;
        }
        // a build that opens a bucket's tables to a client's query says so where an operator
        // reads it: it is a spike's build, and nothing an object store keeps holds on it
        #[cfg(feature = "open-generated-tables")]
        if <S::ClientType as QuerySupport>::HAS_BUCKETS {
            tracing::event!(
                tracing::Level::WARN,
                msg = "this build routes a client's query of a bucket's generated tables, \
                       which only a spike's build may",
                buckets = ?<S::ClientType as QuerySupport>::bucket_names(),
            );
        }
        // resolve a port of zero to a real one before any shard can ask for it
        //
        // every shard binds the same port with `SO_REUSEPORT`, so a zero handed to each of them
        // would give each a different ephemeral port. the reservation is what makes the answer
        // one number, and holding it until readiness is what makes that number ours
        let reservation = match conf.networking.port {
            0 => {
                let (socket, port) = reserve_port(&conf.networking.interface)?;
                conf.networking.port = port;
                Some(socket)
            }
            _ => None,
        };
        // the address every shard will bind, now that it is fully known
        let bound = conf
            .networking
            .to_addr()
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| std::io::Error::other("the configured interface names no address"))?;
        if conf.cluster.is_some() {
            // a persistent table acknowledged before its fdatasync cannot be a voter in a
            // durable quorum, and the durability is per table under `storage`, which the
            // block's own validation cannot see (C5, F40)
            for table in S::persistent_tables() {
                let settings = conf
                    .storage
                    .tables
                    .get(table)
                    .map(|settings| match settings {
                        conf::TableSettings::FS(settings) => settings.clone(),
                    })
                    .unwrap_or_else(|| conf.storage.default.filesystem.clone());
                if settings.latency_sensitive.durability
                    == tables::storage::fs::conf::Durability::Async
                {
                    return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                        "table {table} is configured with durability: Async on a cluster node; a durable \
                         quorum cannot be built from an acknowledgement that precedes fdatasync (C5)"
                    ))));
                }
            }
        }
        // a loop poll budget of nothing refused by name before anything starts (Resolved #547)
        conf.storage
            .check()
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        // a scan's settings a node can serve by, a pace key that moved under levels.bulk among them,
        // refused by name before anything starts (F116, F175)
        conf.scans
            .check()
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        // and how Bulk gives way at a device and a link, refused by name too (F175)
        conf.levels
            .bulk
            .check()
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        // and never fewer Bulk reads in flight a device than its floor, raised and said once (O155)
        conf.levels.bulk.settle_depth();
        // a cluster node's WAL segments cut to a retention budget too small for the default's, said
        // once, since every path that opens a WAL reads the size the same way (O149)
        if let Some(cluster) = conf.cluster.as_ref() {
            cluster.replication.note_segment_bytes();
        }
        // the cache of read units an eighth of the node's memory unless named, where a slice can
        // hold units, settled before the rows' budgets and the object plan read it (F107)
        let claims_devices = !conf.storage.devices.is_empty();
        conf.resources.settle_object_cache(claims_devices);
        // the control core and the cpus the shards run on, validated the way `claim` does it
        let (placement, cpus) = resolve_executors(&conf)?;
        // the scan budget, eight mebibytes a shard unless named and none with scans off, carved out
        // of the node's memory beside object work's, a node whose reservations leave the rows
        // nothing refused by name whether or not it runs object work (F118); never less than the
        // largest row the node admits and its slack, so any row fits a scan's page alone (F135)
        let scans_enabled = conf.scans.enabled;
        let scan_floor = conf.scan_floor();
        conf.resources.settle_scan_memory(cpus.len(), scans_enabled, scan_floor);
        conf.resources
            .check_object_memory()
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        let scans = Arc::new(
            scans::ScanResources::new(&conf, cpus.len(), conf.resources.object_cpus.len())
                .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?,
        );
        // what every shard holds in rows, one slot a shard, which a check of the node's memory
        // judges its floor by, and the node's readiness too (item 338)
        let node_rows = Arc::new(memory::NodeRows::new(cpus.len()));
        // the cpus object work runs on, none of them a shard's (F85)
        let object_cpus = objects::cpus::resolve(&conf, placement.as_ref(), &cpus)?;
        // where every shard's io_uring workers and blocking thread run, judged against every cpu
        // the node's executors took and proved on a probe ring before any of them starts (F139)
        let io_workers = io_workers::resolve(&conf, placement.as_ref(), &cpus, &object_cpus)?;
        let io_worker_set = match io_workers.cpus() {
            Some(set) => Some(CpuSet::online()?.filter(|location| set.contains(&location.cpu))),
            None => None,
        };
        // hold every storage root and claim them, exactly as `claim` would on its own
        let (locks, identity) = claim_root(&conf, cpus.len())?;
        let root = conf
            .storage
            .default
            .filesystem
            .latency_sensitive
            .path
            .clone();
        // a standalone node's persistent tables judged against the row types its marker recorded,
        // before the devices, the rehome, the sweep or any shard opens a table's file: a table whose
        // row changed refuses the start by name, and one this directory never served is recorded.
        // A cluster node's tables are judged by the schema its control group committed (F93)
        // ([item 503](../../docs/src/appendix/resolved/standalone-table-fingerprints.md))
        if conf.cluster.is_none() {
            StorageMeta::record_tables(&root, &persistent_fingerprints::<S>())?;
        }
        // every device, claimed as a root is, before any executor can write to one; a device that
        // is missing or answers nothing is failed under its id and the node starts
        // ([F85](../../docs/src/features/devices-and-pools.md))
        let devices = Arc::new(claim_devices(&conf, &identity, &root)?);
        // remember how many shards readiness has to hear from, and where they run
        let shards = cpus.len();
        let mut shard_cpus: Vec<usize> = cpus.iter().map(|location| location.cpu).collect();
        shard_cpus.sort_unstable();
        // the peer lanes' certificate and authority, read once here and swapped whole by a
        // reload, which every executor's handshakes read through the one holder
        // ([F50](../../docs/src/features/cluster-operations.md))
        let peer_tls = crate::shared::tls::PeerTlsHolder::build(
            conf.cluster
                .as_ref()
                .and_then(|cluster| cluster.tls.as_ref()),
        )?;
        // a cluster node whose peer lanes are plaintext says so once, since nothing then proves a
        // peer's identity ([F103](../../docs/src/features/plaintext-peer-lanes.md))
        if conf.cluster.is_some() && !peer_tls.is_encrypted() {
            event!(
                Level::WARN,
                msg = "this node's peer lanes are plaintext: a peer's identity is its claim, and every byte between nodes travels in the clear"
            );
        }
        // the control plane starts before the shards, so a group that cannot start refuses the
        // node before any shard has bound; and it is waited for here, so the shards start with
        // the map it holds rather than none
        let mut control = match placement {
            Some(placement) => {
                let mut control = control::ControlPlane::start(
                    placement,
                    identity.clone(),
                    &conf,
                    bound.to_string(),
                    identity.slots,
                    shards,
                    control::schema::SchemaBuild::of::<S::ClientType>(),
                    peer_tls.clone(),
                    devices.clone(),
                )?;
                control.ready(Instant::now() + CONTROL_START_TIMEOUT)?;
                Some(control)
            }
            None => None,
        };
        // move the files between executor counts if the claim found that pending, before any
        // shard can open them: on a cluster node the map says which slot every group is on,
        // which is why this waits for the control plane ([F47](../../docs/src/features/local-rehome.md))
        let rehome = match identity.rehome {
            Some(_) => {
                let map = match &control {
                    Some(control) => Some(control.map()?),
                    None => None,
                };
                rehome::Rehome::run::<S>(&conf, &identity, map, shard_cpus[0])?
            }
            None => None,
        };
        // every table's archive directory swept of the archives no map names, after the rehome
        // laid the files out for these executors and before any shard opens a table: nothing else
        // can create, name or remove an archive under it, and it never fails the start
        // ([Resolved #340](../../docs/src/appendix/resolved/orphan-archives-swept.md))
        let swept = tables::storage::fs::sweep::sweep_node(
            &conf,
            &S::persistent_tables(),
            &shard_cpus,
        );
        // the hosting the shards run under: what the directory says, or the identity, dealt
        // onto the cores when a fresh directory claimed more slots than it has cores
        let hosting = {
            let mut hosting = Hosting::read_or_identity(&root, identity.slots)?;
            if hosting.physical != shards {
                hosting = hosting.plan(shards, conf.cluster.is_some())?;
                hosting.write(&root)?;
            }
            if hosting.slots != identity.slots {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "the hosting file names {} slots and the marker {}",
                    hosting.slots, identity.slots
                ))));
            }
            Arc::new(hosting)
        };
        // resolve what the shards need to talk to their peers, on a cluster node: what they say
        // about themselves, the map they start with, and where the listeners bind
        let peer_setup = match (&conf.cluster, &control) {
            (Some(cluster), Some(control)) => {
                let initial_map = control.map()?;
                let local = peer::Local::new(
                    &identity,
                    identity.slots,
                    <S::ClientType as QuerySupport>::SCHEMA_LINEAGE,
                    conf.networking.max_frame_bytes,
                    cluster.transport.wire_version,
                );
                let bind = format!("{}:{}", conf.networking.interface, cluster.port)
                    .parse()
                    .map_err(|_| {
                        ServerError::Shoal(ShoalError::InvalidConfig(format!(
                            "the peer listener address {}:{} is not one",
                            conf.networking.interface, cluster.port
                        )))
                    })?;
                Some(peer::PeerSetup {
                    local,
                    dial: cluster.dial.clone(),
                    initial_map,
                    tls: peer_tls.clone(),
                    transport: cluster.transport.clone(),
                    bind,
                    installing: std::sync::Arc::default(),
                    // one stream budget for the node, every shard's streams drawing on it (Resolved #204)
                    stream_budget: std::sync::Arc::new(
                        crate::server::replication::network::StreamBudget::new(
                            u64::try_from(cluster.migration.stream_bytes_per_sec).unwrap_or(u64::MAX),
                        ),
                    ),
                })
            }
            _ => None,
        };
        // spawn our shards, telling the control plane about any that die
        // a standalone node binds its own file's consumers, minting each binding's consumer id once
        // into its marker and holding each pool to the writes it first served it with; a cluster
        // node serves the committed ones its map carries instead
        // ([F80](../../docs/src/features/object-wire.md), [F198](../../docs/src/features/pool-write-policy.md))
        let objects = match &control {
            Some(_) => Arc::new(crate::shared::pools::ObjectPolicy::default()),
            None => Arc::new(StorageMeta::mint_consumers(&root, &conf.storage.objects())?),
        };
        // a standalone node keeps its own pool map; a cluster node's is the control group's
        // ([F85](../../docs/src/features/devices-and-pools.md))
        let pool_map = match &control {
            Some(_) => crate::shared::poolmap::PoolMap::default(),
            None => devices::standalone_pool_map(&root, identity.node, &devices, &conf.storage.pools)?,
        };
        // what the object executors are to be, started once the shards answer (F85), and on a
        // cluster node how they dial another node's slices over the object lane (F86)
        let lane_plan = peer_setup.as_ref().map(|setup| objects::lane::LanePlan {
            local: setup.local.clone(),
            dial: setup.dial.clone(),
            tls: setup.tls.clone(),
            transport: setup.transport.clone(),
        });
        let object_plan = (!object_cpus.is_empty())
            .then(|| objects::plan(&conf, &devices, &object_cpus, identity.node, lane_plan, scans.paces.clone(), cpus.len()));
        // the object store every shard reaches its holders through, set once the store starts
        // after the shards answer (F86)
        let store_cell: Arc<std::sync::OnceLock<objects::ObjectStore>> = Arc::new(std::sync::OnceLock::new());
        // the resources as settled, which the node's floor is judged against once its shards answer
        let resources = conf.resources.clone();
        let (shard_handles, should_shutdown, events, senders) = shard::start::<S>(
            conf,
            cpus,
            io_worker_set,
            hosting.clone(),
            peer_setup,
            control.as_ref().map(ControlHandle::requests),
            objects.clone(),
            pool_map.clone(),
            store_cell.clone(),
            scans.clone(),
            node_rows.clone(),
        )?;
        let standalone_objects = objects;
        // every map the control plane builds from now on goes to every shard
        let control_tx = senders.0[0].clone();
        let shard_txs = senders.0.clone();
        if let Some(control) = &mut control {
            // and to the object executors once they run, whose lanes dial members by it (F86)
            let store = store_cell.clone();
            let sink: control::MapSink = Box::new(move |map| {
                senders.push_map(&map);
                if let Some(store) = store.get() {
                    store.install_map(&map);
                }
            });
            control.attach_sink(sink)?;
        }
        // build the shoal pool object
        let pool = ShoalPool {
            shard_handles,
            should_shutdown,
            events,
            shards,
            bound,
            ready: false,
            reservation,
            identity,
            _locks: locks,
            control,
            shard_cpus,
            control_tx,
            shard_txs,
            hosting,
            rehome,
            swept,
            peer_tls,
            object_plan,
            object_store: None,
            store_cell,
            devices,
            pool_map,
            objects: standalone_objects,
            scans,
            node_rows,
            resources,
            phantom: PhantomData,
        };
        Ok(pool)
    }

    /// Read the peer lanes' certificate, key and authority again and use them from now on
    ///
    /// Both configs are rebuilt from the same paths and swapped only if both built, so a bad
    /// file changes nothing; every handshake after the swap uses the new material, and every
    /// established connection keeps its keys, which the kernel holds
    /// ([F50](../../docs/src/features/cluster-operations.md)). The same thing `ReloadTls` does
    /// over the admin connection.
    ///
    /// # Errors
    ///
    /// Fails on a standalone node, on plaintext lanes, or if the material cannot be read.
    pub fn reload_tls(&self) -> Result<crate::shared::tls::PeerTlsReload, ServerError> {
        if self.control.is_none() {
            return Err(ServerError::Shoal(ShoalError::NotClustered));
        }
        Ok(self.peer_tls.reload()?)
    }

    /// The report of the rehome this start ran, if the executor count had changed
    ///
    /// What moved and what it cost ([F47](../../docs/src/features/local-rehome.md)); none when
    /// the files were already laid out for this many executors.
    pub fn rehome(&self) -> Option<&RehomeReport> {
        self.rehome.as_ref()
    }

    /// What this start's sweep of the tables' archive directories found and removed
    ///
    /// The archives no map named, removed before any shard started
    /// ([Resolved #340](../../docs/src/appendix/resolved/orphan-archives-swept.md)).
    pub fn swept(&self) -> &SweepReport {
        &self.swept
    }

    /// The handle to this node's slices, once its object executors have started at readiness
    ///
    /// No client's byte reaches a device before M15; this is how a test and the lab's harness
    /// drive the store ([F85](../../docs/src/features/devices-and-pools.md)).
    pub fn object_store(&self) -> Option<&objects::ObjectStore> {
        self.object_store.as_ref()
    }

    /// Every device this node claimed, its figures now, the failed ones among them
    ///
    /// The node's own view: on a cluster node the leader's `Devices` read holds every member's
    /// ([F85](../../docs/src/features/devices-and-pools.md)).
    pub fn devices(&self) -> Vec<crate::shared::devices::DeviceReport> {
        self.devices.reports()
    }

    /// One of this node's slices and the device it is on, as the executors that serve it share them
    ///
    /// What a test holds a slice's foreground with, to show a background request waits for it
    /// ([F88](../../docs/src/features/recovery-and-moves.md)).
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    #[must_use]
    pub fn device_slice(
        &self,
        slice: crate::shared::devices::SliceId,
    ) -> Option<(Arc<devices::DeviceState>, Arc<devices::SliceState>)> {
        self.devices.slice(slice)
    }

    /// A standalone node's pool map, as this start recorded its devices in it
    ///
    /// # Errors
    ///
    /// Refuses on a cluster node, whose pool map is its control group's.
    pub fn pool_map(&self) -> Result<&crate::shared::poolmap::PoolMap, ServerError> {
        if self.control.is_some() {
            return Err(ServerError::Shoal(ShoalError::NotImplemented {
                setting: "a cluster node's pool map through ShoalPool::pool_map".to_string(),
                milestone: "the control group's Devices and PoolStatus reads",
            }));
        }
        Ok(&self.pool_map)
    }

    /// Whether each of a standalone node's pools can take writes, and what it is short of
    ///
    /// # Errors
    ///
    /// Refuses on a cluster node, whose readiness is its control group's `PoolStatus` read.
    pub fn pool_status(
        &self,
    ) -> Result<Vec<crate::shared::pool_placement::PoolReadiness>, ServerError> {
        let map = self.pool_map()?;
        // every device's figures now, as a leader holds its members'
        let statuses = self
            .devices
            .reports()
            .into_iter()
            .map(|report| {
                (
                    report.id,
                    crate::shared::pool_placement::DeviceStatus {
                        reported: true,
                        failed: report.health.is_failed(),
                        free_bytes: report.free_bytes,
                        reserve_bytes: report.reserve_bytes,
                    },
                )
            })
            .collect();
        Ok(self
            .objects
            .pools
            .iter()
            .map(|(name, pool)| {
                crate::shared::pool_placement::readiness(map, name, pool, &statuses, |_| true)
            })
            .collect())
    }

    /// Which executor hosts each slot and each tablet on this node
    pub fn hosting(&self) -> &Hosting {
        &self.hosting
    }

    /// The scan budget every scan page's buffers on this node are drawn from: what it holds now,
    /// the most it held, and what it shed ([F118](../../docs/src/features/scan-budget.md))
    #[must_use]
    pub fn scan_budget(&self) -> &Arc<budget::Budget> {
        &self.scans.budget
    }

    /// The pace of every device this node's tables' archives are on: what its scans read of it
    /// idle and trickled, and the foreground reads in flight on it; none on a node that answers no
    /// scans ([F119](../../docs/src/features/scan-pacing.md))
    #[must_use]
    pub fn scan_paces(&self) -> Vec<Arc<scans::TablePace>> {
        self.scans.paces.as_ref().map(|paces| paces.all()).unwrap_or_default()
    }

    /// The address the shards bind
    ///
    /// Known from `start` onwards, a port of zero included: it was resolved before the shards
    /// were spawned. Whether anything is answering on it is what [`ShoalPool::ready`] says.
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound
    }

    /// Who this node is
    ///
    /// Read from the storage marker when it was claimed, so it is the same across every restart
    /// of the same directory. A standalone node has a node id and no cluster.
    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// Where the control thread runs, if this is a cluster node
    pub fn control_placement(&self) -> Option<&ControlPlacement> {
        self.control.as_ref().map(ControlHandle::placement)
    }

    /// The cpus the shards run on, in ascending order
    ///
    /// What a test checks against the control core's siblings: the two sets are disjoint
    /// unless the configuration said the core was shared.
    pub fn shard_cpus(&self) -> &[usize] {
        &self.shard_cpus
    }

    /// Where this node stands: live, with its group, and with its data
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::NotClustered`] on a standalone node, and fails if the control
    /// thread is gone.
    pub fn readiness(&self) -> Result<ReadinessView, ServerError> {
        match &self.control {
            Some(control) => control.readiness(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// The map this node's shards route with
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::NotClustered`] on a standalone node, and fails if the control
    /// thread is gone.
    pub fn map(&self) -> Result<Arc<TabletMap>, ServerError> {
        match &self.control {
            Some(control) => control.map(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// Make an administrative request as the process itself
    ///
    /// The in-process seam the benchmark harness and the fixture use: it needs no principal,
    /// since the process that owns the pool is its own operator. A request off the wire goes
    /// through the shards, which check the principal ([F39](../../../docs/src/features/membership.md)).
    ///
    /// # Arguments
    ///
    /// * `request` - What is asked
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::NotClustered`] on a standalone node, and fails if the control
    /// thread is gone or did not answer.
    pub fn admin(&self, request: AdminRequest) -> Result<AdminResponse, ServerError> {
        match &self.control {
            Some(control) => control.admin(request, None, true),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// A handle to make administrative requests as the process from another thread, on a cluster node
    #[must_use]
    pub fn admin_sender(&self) -> Option<crate::server::control::AdminSender> {
        self.control.as_ref().map(ControlHandle::admin_sender)
    }

    /// Make one shard fail, for a test of what the cluster does about a dead shard
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    ///
    /// # Errors
    ///
    /// Fails if there is no such shard or it is already gone.
    pub fn fail_shard(&self, shard: usize) -> Result<(), ServerError> {
        let tx = self
            .shard_txs
            .get(shard)
            .ok_or_else(|| ServerError::ShardFailed {
                shard,
                error: "no such shard".to_string(),
            })?;
        tx.send(messages::ServerMsg::Fail)
            .map_err(|_| ServerError::ShardFailed {
                shard,
                error: "the shard is already gone".to_string(),
            })
    }

    /// Arm a crash point, so the next snapshot install on this node dies there, for a test
    ///
    /// Process-global and off unless armed ([F43](../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `point` - The point's name, or `none` to disarm
    ///
    /// # Errors
    ///
    /// Refuses a name that is not a point.
    pub fn crash_at(&self, point: &str) -> Result<(), ServerError> {
        let point = if point == "none" {
            replication::CrashPoint::None
        } else {
            replication::CrashPoint::from_name(point).ok_or_else(|| {
                ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "{point} is not a crash point"
                )))
            })?
        };
        replication::crash_point::arm(point);
        Ok(())
    }

    /// Arm a move phase this process dies right after committing, for the crash matrix
    /// ([F45](../../../docs/src/features/replica-migration.md))
    ///
    /// # Arguments
    ///
    /// * `phase` - The phase's name, or `none` to disarm
    /// * `group` - The group whose driver dies, or none for whichever commits the phase first
    ///
    /// # Errors
    ///
    /// Refuses a name that is not a phase a driver commits.
    pub fn move_crash_at(
        &self,
        phase: &str,
        group: Option<crate::shared::identity::GroupId>,
    ) -> Result<(), ServerError> {
        shard::migrate::crash_point::arm(phase, group)
            .map_err(|msg| ServerError::Shoal(ShoalError::InvalidConfig(msg)))
    }

    /// Hold this process's move drivers before they commit a phase, for a test that needs a move
    /// held still
    ///
    /// The counterpart of `move_crash_at` before a commit rather than after it: a driver about to
    /// commit the phase waits until the hold is lifted with `none`, its shard's loop going on
    /// ([item 490](../../../docs/src/appendix/resolved/move-held-at-its-third-phase.md)).
    ///
    /// # Arguments
    ///
    /// * `phase` - The phase's name, or `none` to lift the hold
    /// * `group` - The group whose driver is held, or none for every group
    ///
    /// # Errors
    ///
    /// Refuses a name that is not a phase a driver commits.
    pub fn move_hold_before(
        &self,
        phase: &str,
        group: Option<crate::shared::identity::GroupId>,
    ) -> Result<(), ServerError> {
        shard::migrate::hold_point::arm(phase, group)
            .map_err(|msg| ServerError::Shoal(ShoalError::InvalidConfig(msg)))
    }

    /// The phase this process's move drivers are held before, and how many wait there now
    #[must_use]
    pub fn move_hold(&self) -> (Option<&'static str>, u64) {
        (
            shard::migrate::hold_point::held(),
            shard::migrate::hold_point::waiting(),
        )
    }

    /// Override the free bytes this node reports and checks, for a capacity test
    ///
    /// Process-wide: the report the leader plans from and the receiver's reserve check both
    /// read it ([F46](../../../docs/src/features/capacity-rebalancing.md)).
    ///
    /// # Arguments
    ///
    /// * `bytes` - The free bytes to report, or zero for the filesystem's figure
    pub fn free_bytes_override(&self, bytes: u64) {
        control::capacity::set_override(bytes);
    }

    /// Make every snapshot install on this node pause after its first record, for a test
    ///
    /// # Arguments
    ///
    /// * `ms` - How long, or zero for no pause
    pub fn hold_install(&self, ms: u64) {
        replication::crash_point::hold(ms);
    }

    /// Hold one shard's loop for so many milliseconds, for a test of the admission bound
    ///
    /// The shard sleeps where it stands and its mesh queue grows behind it, which is what a
    /// shard that has fallen behind looks like to the shards routing to it
    /// ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)).
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    /// * `ms` - How long
    ///
    /// # Errors
    ///
    /// Fails if the shard is gone or is not one this pool runs.
    pub fn hold_shard(&self, shard: usize, ms: u64) -> Result<(), ServerError> {
        let tx = self
            .shard_txs
            .get(shard)
            .ok_or_else(|| ServerError::ShardFailed {
                shard,
                error: "this pool runs no such shard".to_string(),
            })?;
        tx.send(messages::ServerMsg::Hold(ms))
            .map_err(|_| ServerError::ShardFailed {
                shard,
                error: "its mesh channel is closed".to_string(),
            })
    }

    /// Keep one shard's queue from draining for so many milliseconds, for a test
    ///
    /// The shard handles one message over and over, each time queueing it again behind whatever
    /// else arrived, so its queue is never empty and never grows: what a shard under a load that
    /// never lets up looks like to anything that waits for it to go idle
    /// ([Resolved #36](../../../docs/src/appendix/resolved/staged-tail-deadline.md)).
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    /// * `ms` - How long
    ///
    /// # Errors
    ///
    /// Fails if the shard is gone or is not one this pool runs.
    #[doc(hidden)]
    pub fn busy_shard(&self, shard: usize, ms: u64) -> Result<(), ServerError> {
        // find the channel to this shard
        let tx = self
            .shard_txs
            .get(shard)
            .ok_or_else(|| ServerError::ShardFailed {
                shard,
                error: "this pool runs no such shard".to_string(),
            })?;
        // and hand it the one message it will keep queueing until this is over
        let until = Instant::now() + Duration::from_millis(ms);
        tx.send(messages::ServerMsg::Busy(until))
            .map_err(|_| ServerError::ShardFailed {
                shard,
                error: "its mesh channel is closed".to_string(),
            })
    }

    /// Send the control leader one report behind the last, as a replay would be, for a test
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::NotClustered`] on a standalone node.
    pub fn control_stale_report(&self) -> Result<(), ServerError> {
        match &self.control {
            Some(control) => control.stale_report(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// The cluster as this node sees it
    ///
    /// Answered by the control plane from its applied state, so it is what the committed log
    /// says. A standalone node has no control plane and no view.
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::NotClustered`] on a standalone node, and fails if the control
    /// thread is gone.
    pub fn topology(&self) -> Result<TopologyView, ServerError> {
        match &self.control {
            Some(control) => control.topology(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// What every shard's peer links look like, gathered from all of them
    ///
    /// Asks each shard in turn over the mesh and collects the answers, one view per shard in
    /// shard order, so a caller can see which shard held which link. A standalone node has no
    /// links and reports an empty view per shard
    /// ([F38](../../../docs/src/features/inter-node-transport.md)).
    ///
    /// # Errors
    ///
    /// A shard that is gone or does not answer within five seconds is reported by its index as
    /// [`ServerError::ShardFailed`], since a shard that is wedged is exactly the one whose links
    /// matter ([Resolved #95](../../../docs/src/appendix/resolved/transport-view-every-shard.md)).
    pub fn transport(&self) -> Result<Vec<peer::ShardTransportView>, ServerError> {
        let mut views = Vec::with_capacity(self.shards);
        // ask every shard for its own view, since each holds its own links
        for (shard, tx) in self.shard_txs.iter().enumerate() {
            let (reply, rx) = std::sync::mpsc::channel();
            tx.send(messages::ServerMsg::Transport(reply))
                .map_err(|_| ServerError::ShardFailed {
                    shard,
                    error: "its mesh channel is closed".to_string(),
                })?;
            // a shard that does not answer is named, rather than the node reported as though
            // the shards that did answer were all of it
            match rx.recv_timeout(Duration::from_secs(5)) {
                Ok(view) => views.push(view),
                Err(_) => {
                    return Err(ServerError::ShardFailed {
                        shard,
                        error: "it did not answer for its transport view".to_string(),
                    })
                }
            }
        }
        Ok(views)
    }

    /// What every shard's tablet groups look like, folded over the node
    ///
    /// Asks each shard in turn over the mesh. A standalone node hosts no groups and reports
    /// none ([F40](../../../docs/src/features/replication.md)).
    pub fn replication(&self) -> Result<replication::NodeReplication, ServerError> {
        let mut shards = Vec::with_capacity(self.shards);
        for tx in &self.shard_txs {
            let (reply, rx) = std::sync::mpsc::channel();
            tx.send(messages::ServerMsg::ReplicationView(reply))
                .map_err(|_| ServerError::Shoal(ShoalError::NotClustered))?;
            match rx.recv_timeout(Duration::from_secs(5)) {
                Ok(view) => shards.push(view),
                Err(_) => return Err(ServerError::Shoal(ShoalError::NotClustered)),
            }
        }
        Ok(replication::NodeReplication::fold(shards))
    }

    /// Drive a replication verb on every shard, for the fixture
    ///
    /// # Arguments
    ///
    /// * `verb` - What to do
    ///
    /// # Errors
    ///
    /// Fails if a shard is gone or does not answer; a shard's own refusal is in its answer.
    pub fn replication_verb(
        &self,
        verb: replication::ReplicationVerb,
    ) -> Result<Vec<Result<serde_json::Value, String>>, ServerError> {
        let mut answers = Vec::with_capacity(self.shards);
        for tx in &self.shard_txs {
            let (reply, rx) = std::sync::mpsc::channel();
            tx.send(messages::ServerMsg::ReplicationVerb {
                verb: verb.clone(),
                reply,
            })
            .map_err(|_| ServerError::Shoal(ShoalError::NotClustered))?;
            match rx.recv_timeout(Duration::from_secs(30)) {
                Ok(answer) => answers.push(answer),
                Err(_) => return Err(ServerError::Shoal(ShoalError::NotClustered)),
            }
        }
        Ok(answers)
    }

    /// Read one page of a walk of a tablet's rows from this node's copy
    ///
    /// The trusted seam an in-process caller and the fixture walk through: the page goes to the
    /// first executor, which routes it to the one hosting the tablet, and is answered as an admin
    /// read would be, with no principal to hold to anything
    /// ([F87](../../../docs/src/features/tablet-walk.md)).
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if no shard takes the page or answers it; a shard's own refusal is the inner error.
    pub fn walk(
        &self,
        ask: shard::walk::WalkAsk,
    ) -> Result<Result<shard::walk::WalkPage, shard::walk::WalkRefusal>, ServerError> {
        // asked, then waited for
        let rx = self.ask_walk(ask)?;
        // a page waits on nothing longer than its reads
        rx.recv_timeout(Duration::from_secs(60))
            .map_err(|error| ServerError::ShardFailed {
                shard: 0,
                error: format!("the page was not answered: {error}"),
            })
    }

    /// Ask one page of a walk of a tablet's rows from this node's copy, its answer to be waited for
    ///
    /// What [`ShoalPool::walk`] asks and then waits on at once. A test that changes a copy under a
    /// page while the page's steps are held asks with this, does its changes, and waits on the
    /// answer once it lets the steps go (M23).
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if no shard takes the page.
    pub fn ask_walk(
        &self,
        ask: shard::walk::WalkAsk,
    ) -> Result<kanal::Receiver<Result<shard::walk::WalkPage, shard::walk::WalkRefusal>>, ServerError> {
        // the first executor routes it to the one hosting the tablet
        let Some(tx) = self.shard_txs.first() else {
            return Err(ServerError::Shoal(ShoalError::NoShards));
        };
        let (reply, rx) = kanal::bounded(1);
        tx.send(messages::ServerMsg::Walk(Box::new(shard::walk::WalkCall {
            ask,
            routed: false,
            reply,
            // a scan's page asked here draws on its node's budget where it is admitted (F118), and
            // its caller waits with no deadline of the node's (F128)
            permit: None,
            progress: None,
            paged: false,
            resume: None,
            keys: None,
            then: None,
            // no scan page's tablet, so none taken ahead of its walk (O174), nor any spec held on the loop (O188)
            page: None,
            ahead: None,
            spec: None,
            // nor anything its page kept (O191)
            kept: None,
        })))
        .map_err(|_| ServerError::ShardFailed {
            shard: 0,
            error: "the shard is not taking messages".to_string(),
        })?;
        Ok(rx)
    }

    /// Read one page of a scan over some tablets of a table from this node's copy
    ///
    /// The trusted seam an in-process caller scans through, as [`ShoalPool::walk`] is a walk's:
    /// the page goes to the first executor, which hands it to the one hosting the lowest of its
    /// tablets; that one reads its own and refuses the rest `HostedElsewhere`
    /// ([F141](../../../docs/src/features/scan-pages-over-tablets.md)).
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if no shard takes the page or answers it; a shard's own refusal is the inner error.
    pub fn scan_page(
        &self,
        ask: shard::scan::ScanAsk,
    ) -> Result<Result<shard::scan::ScanRead, shard::walk::WalkRefusal>, ServerError> {
        // asked, then waited for
        let rx = self.ask_scan(ask)?;
        // a page waits on nothing longer than its reads
        rx.recv_timeout(Duration::from_secs(60))
            .map_err(|error| ServerError::ShardFailed {
                shard: 0,
                error: format!("the page was not answered: {error}"),
            })
    }

    /// Ask one page of a scan from this node's copy, its answer to be waited for
    ///
    /// What [`ShoalPool::scan_page`] asks and then waits on at once.
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if no shard takes the page.
    pub fn ask_scan(
        &self,
        ask: shard::scan::ScanAsk,
    ) -> Result<kanal::Receiver<Result<shard::scan::ScanRead, shard::walk::WalkRefusal>>, ServerError> {
        // the first executor routes it to the one hosting its lowest tablet
        let Some(tx) = self.shard_txs.first() else {
            return Err(ServerError::Shoal(ShoalError::NoShards));
        };
        let (reply, rx) = kanal::bounded(1);
        tx.send(messages::ServerMsg::Scan(Box::new(shard::scan::ScanCall {
            ask,
            routed: false,
            reply,
            // a page asked here draws on its node's budget as its tablets are read (F118), and its
            // caller waits with no deadline of the node's (F128)
            permit: None,
            progress: None,
            // asked by this node of itself, in process (F148), which holds its own
            principal: scan_shares::ScanPrincipal::Internal,
            // every page this node asks of itself one scan, as one principal's pages were before
            // their scans took turns (item 446)
            scan: uuid::Uuid::nil(),
            holder: scan_shares::ScanPrincipal::Internal,
            // and waiting on nothing yet (F152), nor in any queue (O198)
            waited: None,
            placed: None,
        })))
        .map_err(|_| ServerError::ShardFailed {
            shard: 0,
            error: "the shard is not taking messages".to_string(),
        })?;
        Ok(rx)
    }

    /// Drive a read verb on one shard, or on every shard, for the fixture
    ///
    /// Standalone-safe, unlike [`ShoalPool::replication_verb`]: a standalone node has gathers to
    /// hold and expire too ([F41](../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard to drive, or every shard
    /// * `verb` - What to do
    ///
    /// # Errors
    ///
    /// Fails if a shard is gone or does not answer; a shard's own refusal is in its answer.
    pub fn read_verb(
        &self,
        shard: Option<usize>,
        verb: replication::ReadVerb,
    ) -> Result<Vec<Result<serde_json::Value, String>>, ServerError> {
        // the shards asked: one, or all in order
        let targets: Vec<&kanal::Sender<messages::ServerMsg<S>>> = match shard {
            Some(shard) => {
                vec![self
                    .shard_txs
                    .get(shard)
                    .ok_or_else(|| ServerError::ShardFailed {
                        shard,
                        error: "no such shard".to_string(),
                    })?]
            }
            None => self.shard_txs.iter().collect(),
        };
        let mut answers = Vec::with_capacity(targets.len());
        for tx in targets {
            let (reply, rx) = std::sync::mpsc::channel();
            tx.send(messages::ServerMsg::ReadVerb {
                verb: verb.clone(),
                reply,
            })
            .map_err(|_| ServerError::Shoal(ShoalError::NotClustered))?;
            match rx.recv_timeout(Duration::from_secs(30)) {
                Ok(answer) => answers.push(answer),
                Err(_) => return Err(ServerError::Shoal(ShoalError::NotClustered)),
            }
        }
        Ok(answers)
    }

    /// Start a bulk probe of a given size at a peer, for the bounded-bytes test
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to stream at
    /// * `bytes` - How many payload bytes to stream
    pub fn probe_bulk(
        &self,
        node: shoal_proto::shared::identity::NodeId,
        bytes: u64,
    ) -> Result<(), ServerError> {
        self.control_tx
            .send(messages::ServerMsg::BulkProbe { node, bytes })
            .map_err(|_| ServerError::Shoal(ShoalError::NotClustered))
    }

    /// Ping a peer over the control lane, returning how long it took
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to ping
    pub fn control_ping(
        &self,
        node: shoal_proto::shared::identity::NodeId,
    ) -> Result<Duration, ServerError> {
        match &self.control {
            Some(control) => control.ping(node),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// Send a peer a vote for a low term and report its answer, proving the control lane end to end
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to probe
    pub fn control_vote_probe(
        &self,
        node: shoal_proto::shared::identity::NodeId,
    ) -> Result<control::VoteProbe, ServerError> {
        match &self.control {
            Some(control) => control.vote_probe(node),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// Every control link this node holds, for a test or an operator reading its dials
    ///
    /// # Errors
    ///
    /// Fails on a node with no cluster block, or whose control thread is gone.
    pub fn control_links(&self) -> Result<control::network::ControlLinksView, ServerError> {
        match &self.control {
            Some(control) => control.links(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// This member's control elections and consensus answers, for a test or an operator reading
    /// why its group named no leader (item 432)
    ///
    /// # Errors
    ///
    /// Fails on a node with no cluster block, or whose control thread is gone.
    pub fn control_metrics(&self) -> Result<control::ControlMetricsView, ServerError> {
        match &self.control {
            Some(control) => control.metrics(),
            None => Err(ServerError::Shoal(ShoalError::NotClustered)),
        }
    }

    /// Wait until every shard is answering, or report the first one that is not
    ///
    /// Returns the bound address once each shard has reported ready. A shard that failed - to
    /// bind, to load its tables, anything - ends the wait at once with
    /// [`ServerError::ShardFailed`] carrying what it said, rather than leaving the caller to
    /// infer it from a connection that is refused for thirty seconds. Cheap to call again once
    /// it has succeeded.
    ///
    /// # Arguments
    ///
    /// * `timeout` - How long to wait for the shards in total
    #[instrument(name = "ShoalPool::ready", skip_all, err(Debug))]
    pub fn ready(&mut self, timeout: Duration) -> Result<SocketAddr, ServerError> {
        // nothing to wait for once every shard has reported
        if self.ready {
            return Ok(self.bound);
        }
        // the deadline is for the whole pool, not per shard
        let deadline = Instant::now() + timeout;
        // the control plane first, since it started first and a group that failed is a node
        // that is not the one the config described whatever its shards are doing
        if let Some(control) = &mut self.control {
            control.ready(deadline)?;
        }
        let mut seen = 0;
        while seen < self.shards {
            // wait for the next report, for as long as the deadline still allows
            let remaining = deadline.saturating_duration_since(Instant::now());
            let event = match self.events.recv_timeout(remaining) {
                Ok(event) => event,
                Err(RecvTimeoutError::Timeout) => {
                    return Err(ServerError::ReadyTimeout {
                        ready: seen,
                        of: self.shards,
                        timeout,
                    });
                }
                // every sender gone means every shard thread has exited without reporting,
                // which the join in `exit` will explain - here it is a shard that never came
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(ServerError::ShardFailed {
                        shard: seen,
                        error: "exited before reporting ready".to_string(),
                    });
                }
            };
            match event {
                // a shard is answering, and on the port it was given
                ShardEvent::Ready { shard, addr } => {
                    // a shard on any other port would be one no client is told about
                    if addr.port() != self.bound.port() {
                        return Err(ServerError::ShardFailed {
                            shard,
                            error: format!("bound {addr} rather than {}", self.bound),
                        });
                    }
                    seen += 1;
                }
                // one shard failing means the pool is not the server the config described
                ShardEvent::Failed { shard, error } => {
                    // the reservation has nothing left to protect
                    self.reservation = None;
                    return Err(ServerError::ShardFailed { shard, error });
                }
            }
        }
        // a node whose floor leaves its rows nothing is refused before it is called ready, and
        // before the object executors start, so their rings are counted once (item 338)
        self.check_floor()?;
        // every shard holds the port now, so the reservation can go
        self.reservation = None;
        self.ready = true;
        // the object executors start once the shards answer, so their rings never take a locked
        // memory budget a shard's were owed, as X9's executor did (F85)
        if let Some(plan) = self.object_plan.take() {
            let store = objects::ObjectStore::start(plan)?;
            // every shard reaches them from now on, and so does every map the sink pushes (F86)
            let _ = self.store_cell.set(store.clone());
            // and the map they dial members by is the one committed now; one the sink pushed
            // meanwhile is as new or newer, and an older one is ignored
            if let Some(control) = &self.control {
                store.install_map(&control.map()?);
            }
            self.object_store = Some(store);
        }
        Ok(self.bound)
    }

    /// Refuse a node whose floor, what it holds resident before any row, leaves its rows nothing
    ///
    /// Read once every shard answered, each having published its rows, and before the object
    /// executors start. Such a node would be past its memory from its first check with nothing its
    /// rows could give back, so it is refused by name and its shards are told to stop, rather than
    /// left serving a budget it can never keep
    /// ([item 338](../../docs/src/appendix/resolved/resident-floor-reserve.md)).
    ///
    /// # Errors
    ///
    /// When the node's floor and what object work and scans take reach `node_memory`.
    fn check_floor(&self) -> Result<(), ServerError> {
        // a node with no budget of its own judges nothing against its floor
        let Some(node_memory) = self.resources.node_memory else {
            return Ok(());
        };
        // the process as the kernel counts it, and the rows every shard published as it started
        let Some(resident) = shard::process_resident_bytes() else {
            return Ok(());
        };
        let rows = self.node_rows.rows();
        event!(Level::INFO, msg = "the node's memory at ready", resident, rows, node_memory);
        // a floor that leaves the rows nothing is refused, and the shards stop with it
        if let Err(why) = self.resources.check_floor(resident, rows) {
            self.should_shutdown
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(why)));
        }
        Ok(())
    }

    /// Whether a shard has died since the pool was last asked
    ///
    /// Non blocking. Returns the shard and what it said, or `None` while every shard that has
    /// reported is still running. Meant for after [`ShoalPool::ready`]: before it, that method
    /// is the one that reports a failure.
    pub fn failure(&self) -> Option<(usize, String)> {
        // a dead control plane is reported first, as a shard that is not a shard
        if let Some(error) = self.control.as_ref().and_then(ControlHandle::failure) {
            return Some((usize::MAX, format!("control plane: {error}")));
        }
        loop {
            match self.events.try_recv() {
                // a death, which is what was asked about
                Ok(ShardEvent::Failed { shard, error }) => return Some((shard, error)),
                // a late readiness report is not a failure; keep looking
                Ok(ShardEvent::Ready { .. }) => continue,
                // nothing new, or nothing left to hear from
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return None,
            }
        }
    }

    /// Signal this pool to exit on all shards
    #[instrument(name = "ShoalPool::exit", skip_all, err(Debug))]
    pub fn exit(self) -> Result<(), ServerError> {
        // tell our shoal shards to shutdown
        self.should_shutdown
            .store(true, std::sync::atomic::Ordering::Relaxed);
        // the first shard error, which is what this returns rather than swallowing it
        let mut first = None;
        // wait for all of our shards to finish
        for handle in self.shard_handles.join_all() {
            // a shard can fail two ways: its thread can fail to join, or its loop can return an
            // error. only the first was ever looked at before item 58, and only logged
            let error = match handle {
                Ok(Ok(())) => continue,
                Ok(Err(error)) => error,
                Err(error) => ServerError::from(error),
            };
            // log this error, and keep the first for the caller
            event!(Level::ERROR, error = format!("{error:?}"));
            first.get_or_insert(error);
        }
        // the object executors close their slices, every sync asked of them answered
        if let Some(store) = &self.object_store {
            store.stop();
        }
        // the control plane stops last, after every shard is gone, so nothing is ever left
        // asking a group that has already shut down
        if let Some(control) = self.control {
            if let Err(error) = control.shutdown() {
                event!(Level::ERROR, error = format!("{error:?}"));
                first.get_or_insert(error);
            }
        }
        // a shard that died is the pool's result, not a log line nobody installed a reader for
        match first {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Resolve the control core and the cpus a node's shards run on
///
/// A cluster node resolves its control core first, since the shards have to keep off it, and
/// its block is validated here so a setting this build cannot act on refuses the start by name
/// rather than being read by nothing.
///
/// # Arguments
///
/// * `conf` - The configuration the node starts with
#[instrument(name = "server::resolve_executors", skip_all, err(Debug))]
fn resolve_executors(conf: &Conf) -> Result<(Option<ControlPlacement>, CpuSet), ServerError> {
    // the client lane's stream settings, which a cluster node holds to its frame (item 208)
    // ([F73](../../../docs/src/features/bodies-across-frames.md))
    conf.networking.validate_streams(conf.cluster.is_some())?;
    // a minimum retransmission timeout the kernel takes, for a client's connections (item 304)
    crate::server::conf::check_rto_min("networking.rto_min", conf.networking.rto_min.duration())?;
    // and a congestion control for its object connections that a kernel could name (F112)
    crate::server::conf::check_congestion(
        "networking.object_congestion",
        conf.networking.object_congestion.as_deref(),
    )?;
    // validate the cluster block and place its control core, if there is one
    let placement = match &conf.cluster {
        Some(cluster) => {
            cluster.validate(&conf.networking.interface, conf.networking.max_frame_bytes)?;
            Some(ControlPlacement::resolve(conf)?)
        }
        None => None,
    };
    // get the total number of cpus that we have, off the control core where there is one
    let reserved = placement
        .as_ref()
        .map(ControlPlacement::reserved_cores)
        .unwrap_or_default();
    let cpus = conf.resources.cpus_reserving(&reserved)?;
    // a node with no cores has no shards, and so nothing that could own any data
    //
    // this is caught here rather than in a shard so that a misconfigured `cores` or
    // `exclude_cores` says so instead of failing somewhere further in
    if cpus.is_empty() {
        return Err(ServerError::Shoal(ShoalError::NoShards));
    }
    // a control core a shard also landed on is a claim of isolation that would be false
    if let Some(placement) = &placement {
        placement.check_isolation(&cpus)?;
    }
    Ok((placement, cpus))
}

/// Each persistent table a schema serves, with its own fingerprint
///
/// What a standalone node's marker records and judges a start and an export by
/// ([item 503](../../docs/src/appendix/resolved/standalone-table-fingerprints.md)). A table's own
/// fingerprint is the one a cluster commits ([F93](../../docs/src/features/operations-and-the-real-cluster.md)):
/// its name, the type it is declared as and its row's and projections' constants, so a changed
/// row, role or projection moves it and a table appended beside it moves no other.
pub(crate) fn persistent_fingerprints<S: ShoalDatabase>() -> Vec<(&'static str, u64)> {
    // every persistent table with the fingerprint its schema gives it; both lists come from one
    // derive, so a table with none cannot happen, and is judged as zero as an export files it
    S::persistent_tables()
        .into_iter()
        .map(|table| {
            let fingerprint =
                <S::ClientType as QuerySupport>::table_fingerprint(table).unwrap_or(0);
            (table, fingerprint)
        })
        .collect()
}

/// Lock a node's storage directory and claim it for the mode its configuration names
///
/// Checks the directory was written by the shard count and in the mode the node is starting
/// with, claiming it with a fresh identity if nothing has. This happens before any shard is
/// spawned, so a mismatch is refused before a single write can land in the wrong place.
///
/// # Arguments
///
/// * `conf` - The configuration the node starts with
/// * `executors` - How many executors the node runs
#[instrument(name = "server::claim_root", skip(conf), err(Debug))]
fn claim_root(
    conf: &Conf,
    executors: usize,
) -> Result<(Vec<DirectoryLock>, Identity), ServerError> {
    // every root the configuration writes under, the default latency path first: a table's
    // own root, or a throughput path apart from the latency one, carries a mirror of the
    // primary's marker, so a root borrowed from another server is refused before a shard opens
    // it ([Resolved #43](../../docs/src/appendix/resolved/marker-every-root.md))
    let roots = conf.storage.roots();
    // a root inside another would hold the other's files, which no claim can tell apart from
    // somebody's data, so the configuration is refused before anything is locked
    if let Some((outer, inner)) = conf.storage.nested_roots() {
        return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
            "the storage root {} is inside the storage root {}; give each a directory of its own",
            inner.display(),
            outer.display()
        ))));
    }
    // hold every one of them, so a second process on the same path is refused rather than
    // claiming the same identity
    let locks = roots
        .iter()
        .map(|root| DirectoryLock::acquire(root))
        .collect::<Result<Vec<_>, _>>()?;
    // which of the three ways this directory is meant to be created
    let intent = match &conf.cluster {
        Some(cluster) if cluster.bootstrap => ClusterIntent::Bootstrap,
        Some(_) => ClusterIntent::Join,
        None => ClusterIntent::Standalone,
    };
    // since F47 a changed core count is not a mismatch: the claim reports the rehome the
    // files need and it runs before any shard starts. a cluster node's slots are claimed here
    // too, once ([F47](../../docs/src/features/local-rehome.md))
    let slots = conf.cluster.as_ref().and_then(|cluster| cluster.slots);
    // every root is judged before any is written, so a refusal at one leaves all of them as
    // they were found ([Resolved #46](../../docs/src/appendix/resolved/unmarked-directory-refused.md))
    let identity = StorageMeta::claim_roots(&roots, executors, slots, intent)?;
    Ok((locks, identity))
}

/// Claim a node's storage directory without starting it, and say who it is
///
/// Everything [`ShoalPool::start`] does before its first shard, and nothing after: the
/// configuration is validated, the executors resolved and the directory claimed, so the
/// identity returned is the one the node's first start will serve as. A deployment reads it
/// here to issue the node a certificate naming it before the node ever dials a peer
/// ([F51](../../docs/src/features/cluster-deployment.md)). Claiming an established directory
/// again changes nothing and returns the identity it already holds.
///
/// # Arguments
///
/// * `conf` - The configuration the node will start with
#[instrument(name = "server::claim", skip_all, err(Debug))]
pub fn claim(conf: &Conf) -> Result<Identity, ServerError> {
    // the peer certificate is the one thing a claim does not read: it is issued for the id
    // this returns, so it cannot exist yet, and it decides nothing about the directory
    let mut conf = conf.clone();
    if let Some(cluster) = conf.cluster.as_mut() {
        cluster.tls = None;
    }
    // the same resolution a start performs, so a claim cannot disagree with it
    let (placement, cpus) = resolve_executors(&conf)?;
    objects::cpus::resolve(&conf, placement.as_ref(), &cpus)?;
    // claim every root and every device and let the locks go with this call
    let (_locks, identity) = claim_root(&conf, cpus.len())?;
    let primary = conf.storage.default.filesystem.latency_sensitive.path.clone();
    claim_devices(&conf, &identity, &primary)?;
    Ok(identity)
}

/// Claim every device a node's configuration names, and remember them in its marker
///
/// # Arguments
///
/// * `conf` - The configuration the node starts with
/// * `identity` - Who the node is, as its roots' claim settled it
/// * `root` - Its primary root, whose marker remembers its devices
#[instrument(name = "server::claim_devices", skip_all, err(Debug))]
fn claim_devices(
    conf: &Conf,
    identity: &Identity,
    root: &std::path::Path,
) -> Result<devices::NodeDevices, ServerError> {
    // the devices this node had claimed, by path, so a missing one is named by its id
    let known = StorageMeta::known_devices(root)?;
    if conf.storage.devices.is_empty() && known.is_empty() {
        return Ok(devices::NodeDevices::default());
    }
    // a cluster's devices keep what a move keeps; a standalone node's keep a gibibyte
    let reserve = conf.cluster.as_ref().map_or(
        crate::shared::devices::DEFAULT_DEVICE_RESERVE,
        |cluster| cluster.migration.disk_reserve,
    );
    let claimed = devices::claim::claim(
        &conf.storage.devices,
        &conf.storage.roots(),
        identity.node,
        identity.cluster,
        &known,
        reserve,
    )?;
    StorageMeta::record_devices(root, &claimed.known())?;
    let devices = devices::NodeDevices::new(claimed);
    // a rotational device's slice never shares an executor with a solid state one's, so a node
    // serving both needs an object cpu for each kind (S13, X7, F91)
    if devices.serves_both_kinds() && conf.resources.object_cpus.len() < 2 {
        return Err(ServerError::Shoal(ShoalError::ObjectCpuRefused {
            cpu: conf.resources.object_cpus.first().copied().unwrap_or_default(),
            why: "the node serves a rotational device and a solid state one, and a disk's slice never \
                  shares an executor with an SSD's; name a second cpu in resources.object_cpus"
                .to_string(),
        }));
    }
    Ok(devices)
}

/// Reserve a port on an interface with `SO_REUSEPORT`, so the shards can bind it too
///
/// The socket is bound and never listens: the kernel only ever routes a connection to a
/// listening member of a reuse-port group, so holding this open keeps the port from anyone else
/// without stealing a single connection from the shards. It is dropped once every shard has
/// bound, which is the point at which the shards hold the port themselves.
///
/// # Arguments
///
/// * `interface` - The interface the shards will bind
fn reserve_port(interface: &str) -> Result<(socket2::Socket, u16), ServerError> {
    // resolve the interface with port zero, the way the shards will resolve it with a port
    let addr = format!("{interface}:0")
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::other("the configured interface names no address"))?;
    // the same family the shards will use
    let domain = if addr.is_ipv6() {
        socket2::Domain::IPV6
    } else {
        socket2::Domain::IPV4
    };
    let socket = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    // this has to be set before the bind for the shards' reuse-port binds to be allowed
    socket.set_reuse_port(true)?;
    socket.bind(&socket2::SockAddr::from(addr))?;
    // the port the kernel chose is the one every shard is told
    let port = socket
        .local_addr()?
        .as_socket()
        .ok_or_else(|| std::io::Error::other("the reserved address is not a socket address"))?
        .port();
    Ok((socket, port))
}
