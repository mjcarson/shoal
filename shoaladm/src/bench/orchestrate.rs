//! Running a benchmark: the cluster, the preload, every arm, and the capture
//!
//! The run is one future on a thread and runtime of its own (see [`super::run`]): a deployment
//! is not `Sync`, bootstrapping blocks on ssh, and neither may stall whatever is drawing the run.
//! It sends what it is doing over a [`Progress`] and is told to stop through a watch of
//! [`Control`].
//!
//! In order, for the bench's own cluster:
//!
//! 1. every table's file is scanned, before any host is touched;
//! 2. the inventory is copied into the bench's own ([`super::owned`]), every host is probed, and
//!    a host running anything the bench was not told it may stop is refused;
//! 3. units named by `--stop-unit` are stopped and governors set, each recorded in a
//!    [`Restore`] that puts them back however the run ends;
//! 4. the cluster is bootstrapped, its roots judged by the wipe guard first;
//! 5. each arm runs on a cluster in the state it needs: after an arm that wrote, ran an event or
//!    ran under another override, the cluster is wiped, bootstrapped and preloaded again;
//! 6. the capture is written after every arm, so a run that dies keeps what it measured;
//! 7. the cluster is destroyed (or kept with `--keep-cluster`) and the hosts are restored.

use color_eyre::eyre::{bail, eyre, WrapErr};
use rkyv::Archive;
use shoal::shared::dataset::DatasetSupport;
use shoal::shared::identity::NodeId;
use shoal::shared::traits::QuerySupport;
use shoal::Shoal;
use shoal_loadgen::dataset::Dataset;
use shoal_loadgen::driver::{send_options, ArmClock, ArmOutcome, ArmSettings, Driver};
use shoal_loadgen::events::{cut_background, cut_fault, p99_ratio_permille, Cut, Mark};
use shoal_loadgen::feed::{prepare, ScanOptions, TableScan, TableSource};
use shoal_loadgen::objects::{ObjectDriver, ObjectPreload};
use shoal_loadgen::pick::Picker;
use shoal_loadgen::progress::{BenchEvent, Control, Phase, Progress};
use shoal_loadgen::scans::{ScanDriver, ScanMember, ScanPath};
use shoal_loadgen::results::{
    Capture, CodeFacts, DatasetFacts, DeviceShape, EventFacts, GetPass, MemberGets, MemberMemory, NodeFacts, PacedResult,
    PoolShape, Provenance, RunResult, SchemaFacts, SecondPhase, SecondSample, ServerSample, VerifyFacts, FORMAT,
};
use shoal_loadgen::spec::{ArmPlan, BenchSpec, BetweenArms, EventKind, Mode, OnExhaust, Override, Paced, ReadLevel, Reads};
use shoal_loadgen::window::{KindWindow, Window, WindowSummary};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use super::args::BenchRunArgs;
use super::devices::{self, HostRoots, Snapshot};
use super::events::{EventPlan, EventRun};
use super::hosts::{self, Restore};
use super::owned::{self, BenchInventory, DeriveOptions};
use super::provenance::rfc3339;
use crate::cli::ProjectArgs;
use crate::deploy::remote::Host;
use crate::deploy::state::ClusterRecord;
use crate::deploy::{Deployment, Inventory};

/// How long a node has to answer once it is up
const CONNECT_TIMEOUT: Duration = Duration::from_secs(120);

/// How often the nodes' own figures are read during an arm
const SERVER_EVERY: Duration = Duration::from_secs(2);

/// How many preloaded rows a table is sampled for, to check an attached cluster holds them
const PRELOADED_SAMPLE: u64 = 1000;

/// The largest frame a node accepts by default (`networking.max_frame_bytes`)
const MAX_FRAME_BYTES: u64 = 64 << 20;

/// How much wider than a file's mean row a bundle is judged, for rows wider than the mean
const FRAME_HEADROOM: u64 = 4;

/// The most rows the preload puts in a bundle, when a frame carries that many
const PRELOAD_BUNDLE: usize = 64;

/// Everything a run was asked for, decided before it starts
#[derive(Clone)]
pub struct Context {
    /// What the command line said about the project
    pub project: ProjectArgs,
    /// The run's flags
    pub args: BenchRunArgs,
    /// The spec they resolve to
    pub spec: BenchSpec,
    /// The dataset folder, judged
    pub dataset: Dataset,
    /// Where the capture goes
    pub dir: PathBuf,
    /// The capture's label
    pub label: String,
    /// The inventory, for the bench's own cluster or an attached one
    pub inventory: Option<PathBuf>,
    /// The project's code
    pub project_facts: CodeFacts,
    /// Shoal's code
    pub shoal_facts: CodeFacts,
}

impl Context {
    /// What a deployment of the bench's own cluster is told about the project: a profile build
    /// when `--profile` was given
    fn hint(&self) -> crate::deploy::ProjectHint {
        crate::deploy::ProjectHint {
            flavor: if self.args.profile {
                crate::build::Flavor::Profile
            } else {
                crate::build::Flavor::Release
            },
            ..self.project.hint()
        }
    }

    /// Bring a profile build's heap dumps back from every node, if this is one
    ///
    /// # Arguments
    ///
    /// * `progress` - Where a failure is said
    fn collect_profiles(&self, progress: &Progress) {
        // only a profile build writes dumps, and only the bench's own cluster runs one
        if !self.args.profile {
            return;
        }
        let Ok(inventory) = Inventory::read(&self.dir.join("inventory.bench.yml")) else {
            return;
        };
        for failure in super::profile::collect(&inventory, &self.dir.join("prof")) {
            progress.log(format!("heap dumps: {failure}"));
        }
    }
}

/// The cluster a run drives
enum Cluster {
    /// The bench's own, copied from the inventory
    Owned {
        /// The deployment of the copy
        deployment: Deployment,
        /// The copy, and the inventory it came from
        bench: BenchInventory,
        /// The inventory it was copied from
        base_path: PathBuf,
        /// The override the cluster is running under now
        current: Option<String>,
    },
    /// The inventory's own cluster, as it is
    Attach {
        /// Its deployment
        deployment: Deployment,
    },
    /// One node started by hand
    Addr {
        /// Its client address
        addr: String,
    },
}

/// The schema's database name, read off its client's type name
fn db_name<S>() -> String {
    // `my_crate::module::CatalogClient` is the `Catalog` database
    let full = std::any::type_name::<S>();
    let name = full.rsplit("::").next().unwrap_or(full);
    name.strip_suffix("Client").unwrap_or(name).to_string()
}

impl Cluster {
    /// The deployment, unless this is one node started by hand
    fn deployment(&self) -> Option<&Deployment> {
        match self {
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => Some(deployment),
            Cluster::Addr { .. } => None,
        }
    }

    /// A client of every member: the deployed nodes', or the one address
    ///
    /// Each routes its queries as the spec says: to the member that serves each one, or every
    /// bundle through the member it was made for
    /// ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `routing` - Where the clients send their queries
    ///
    /// # Errors
    ///
    /// When no member answers.
    async fn clients<S>(
        &self,
        routing: shoal_loadgen::spec::Routing,
    ) -> color_eyre::Result<Vec<Arc<Shoal<S>>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // the spec's routing as the client spells it
        let routing = match routing {
            shoal_loadgen::spec::Routing::Topology => shoal::client::Routing::Topology,
            shoal_loadgen::spec::Routing::Endpoints => shoal::client::Routing::Endpoints,
        };
        let deployment = match self {
            Cluster::Addr { addr } => {
                // a node started by hand, with no credentials
                let shoal = Shoal::<S>::builder()
                    .endpoint(addr)
                    .routing(routing)
                    .build()
                    .await
                    .map_err(|error| eyre!("could not connect to {addr}: {error:?}"))?;
                return Ok(vec![Arc::new(shoal)]);
            }
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => deployment,
        };
        // every deployed node as the admin, skipping one that does not answer
        let record = deployment.state.record()?;
        let mut clients = Vec::new();
        let mut errors = Vec::new();
        for (name, node) in &record.nodes {
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = crate::deploy::inventory::socket(address, deployment.inventory.ports.client);
            match deployment
                .connect_with::<S>(&addr, Instant::now() + CONNECT_TIMEOUT, routing)
                .await
            {
                Ok(shoal) => clients.push(shoal),
                Err(error) => errors.push(format!("{name}: {error}")),
            }
        }
        if clients.is_empty() {
            bail!("no member answered: {}", errors.join("; "));
        }
        Ok(clients)
    }

    /// Every member, each by its name and node with a client as the cluster's admin: the deployed
    /// nodes', or the one address
    ///
    /// What a scan asks its pages of ([F115](../../../docs/src/features/bench-scans.md)): an
    /// admin walk reads a table whole, so only an admin may ask on a cluster, whoever the driver's
    /// own clients connect as; a node started by hand answers a connection that is not
    /// authenticated. And what a kill or stop judges its node's catch-up against, every member but
    /// that node ([Resolved #209, #379](../../../docs/src/appendix/resolved/bench-catch-up-on-the-victim.md)).
    /// A member that does not answer is left out, and none answering is an error.
    ///
    /// # Errors
    ///
    /// When no member answers.
    async fn admin_members<S>(&self) -> color_eyre::Result<Vec<ScanMember<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let deployment = match self {
            Cluster::Addr { addr } => {
                // a node started by hand, its walk answered to a connection with no credentials
                let shoal = Shoal::<S>::builder()
                    .endpoint(addr)
                    .routing(shoal::client::Routing::Endpoints)
                    .build()
                    .await
                    .map_err(|error| eyre!("could not connect to {addr}: {error:?}"))?;
                return Ok(vec![ScanMember {
                    name: addr.clone(),
                    node: None,
                    client: Arc::new(shoal),
                }]);
            }
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => deployment,
        };
        // every deployed node as the admin, keyed by the node id its directory was claimed with
        let record = deployment.state.record()?;
        let mut members = Vec::new();
        let mut errors = Vec::new();
        for (name, node) in &record.nodes {
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = crate::deploy::inventory::socket(address, deployment.inventory.ports.client);
            match deployment.connect_as_admin::<S>(&addr, Instant::now() + CONNECT_TIMEOUT).await {
                Ok(client) => members.push(ScanMember {
                    name: name.clone(),
                    node: uuid::Uuid::parse_str(&node.node).ok().map(NodeId),
                    client,
                }),
                Err(error) => errors.push(format!("{name}: {error}")),
            }
        }
        if members.is_empty() {
            bail!("no member answered a scan's admin: {}", errors.join("; "));
        }
        Ok(members)
    }

    /// Every member, each by its name with a client pinned to it: the deployed nodes', or the one
    /// address's ([F171](../../../docs/src/features/bench-get-pass-and-event-repeat.md))
    ///
    /// A get pass asks every member for its own copies. A client routed by topology sends a read at
    /// `One` to whichever member it finds first while it learns where it is, so each of these is
    /// pinned to its one member, as the driver's clients are under `--routing endpoints`. A member
    /// that does not answer is an error, since its copies would go unread.
    ///
    /// # Errors
    ///
    /// When any member does not answer.
    async fn pinned_members<S>(&self) -> color_eyre::Result<Vec<(String, Arc<Shoal<S>>)>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let deployment = match self {
            Cluster::Addr { addr } => {
                // a node started by hand, named by its address, with no credentials
                let shoal = Shoal::<S>::builder()
                    .endpoint(addr)
                    .routing(shoal::client::Routing::Endpoints)
                    .build()
                    .await
                    .map_err(|error| eyre!("could not connect to {addr}: {error:?}"))?;
                return Ok(vec![(addr.clone(), Arc::new(shoal))]);
            }
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => deployment,
        };
        // every deployed node, by the name it was deployed as, each through a client of its own alone
        let record = deployment.state.record()?;
        let mut members = Vec::new();
        for (name, node) in &record.nodes {
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = crate::deploy::inventory::socket(address, deployment.inventory.ports.client);
            let client = deployment
                .connect_with::<S>(&addr, Instant::now() + CONNECT_TIMEOUT, shoal::client::Routing::Endpoints)
                .await
                .map_err(|error| eyre!("{name} did not answer a get pass's client: {error}"))?;
            members.push((name.clone(), client));
        }
        Ok(members)
    }

    /// The client a scan's pages go through ([F154](../../../docs/src/features/bench-client-scans.md)):
    /// routed by topology, so a cluster's scan asks each member's executors for the copies it dealt
    /// them, as a caller does: a deployed cluster's connected as the driver's principal, or the one
    /// address's with no credentials, which a standalone node's scan reads as its one node
    ///
    /// # Errors
    ///
    /// When no node answers.
    async fn scan_client<S>(&self) -> color_eyre::Result<Option<Arc<Shoal<S>>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let deployment = match self {
            Cluster::Addr { addr } => {
                let client = Shoal::<S>::builder()
                    .endpoint(addr)
                    .routing(shoal::client::Routing::Topology)
                    .build()
                    .await
                    .map_err(|error| eyre!("could not connect to {addr}: {error:?}"))?;
                return Ok(Some(Arc::new(client)));
            }
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => deployment,
        };
        // the first deployed node that answers, as the client it seeds learns every member from it
        let record = deployment.state.record()?;
        let mut errors = Vec::new();
        for (name, node) in &record.nodes {
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = crate::deploy::inventory::socket(address, deployment.inventory.ports.client);
            match deployment
                .connect_with::<S>(&addr, Instant::now() + CONNECT_TIMEOUT, shoal::client::Routing::Topology)
                .await
            {
                Ok(client) => return Ok(Some(client)),
                Err(error) => errors.push(format!("{name}: {error}")),
            }
        }
        bail!("no member answered a scan's client: {}", errors.join("; "));
    }

    /// The name each deployed node was given, by its id
    fn names(&self) -> BTreeMap<NodeId, String> {
        self.deployment()
            .and_then(|deployment| deployment.state.record().ok())
            .map(|record| crate::deploy::ops::record_names(&record))
            .unwrap_or_default()
    }

    /// A reader of the nodes' own figures: through any deployed member as the admin, or through
    /// the one address with no credentials
    ///
    /// A node started by hand is read the way it is driven, so a cluster member started by hand
    /// has its figures charted and sampled too (item 200); a node that is no cluster member
    /// refuses the read, which the reader's caller says once.
    async fn poller<S>(&self) -> Option<crate::cluster::stats::tui::Poller<S>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        match self {
            Cluster::Addr { addr } => {
                // the node the driver reaches, with no credentials, as the driver reaches it
                let shoal = Shoal::<S>::new(addr.as_str()).await.ok()?;
                Some(crate::cluster::stats::tui::Poller::new(
                    Arc::new(shoal),
                    None,
                    BTreeMap::new(),
                    String::new(),
                    String::new(),
                ))
            }
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => {
                // any member that answers, as the admin or the user the run connects as, naming
                // the members as deployed
                let record = deployment.state.record().ok()?;
                let admin = deployment.any_member::<S>(&record).await.ok()?;
                let (principal, password) = deployment.principal().ok()?;
                Some(crate::cluster::stats::tui::Poller::new(
                    admin,
                    None,
                    self.names(),
                    principal,
                    password,
                ))
            }
        }
    }
}

impl Cluster {
    /// A client of any member that answers, for an admin read beside a run
    async fn admin_client<S>(&self) -> Option<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        match self {
            // the node the driver reaches, as the driver reaches it
            Cluster::Addr { addr } => Shoal::<S>::new(addr.as_str()).await.ok().map(Arc::new),
            // any member that answers, as the run connects
            Cluster::Owned { deployment, .. } | Cluster::Attach { deployment } => {
                let record = deployment.state.record().ok()?;
                deployment.any_member::<S>(&record).await.ok()
            }
        }
    }
}

/// The bytes every member's slices hold staged, as the control leader last heard them
///
/// # Arguments
///
/// * `client` - A member's client
async fn staged_bytes<S: QuerySupport>(client: &Shoal<S>) -> Result<u64, String>
where
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest};
    let answer = client
        .admin(&AdminRequest {
            op: uuid::Uuid::new_v4(),
            expected_version: 0,
            kind: AdminKind::Devices,
        })
        .await
        .map_err(|error| format!("{error:?}"))?;
    let view = match answer.outcome {
        Ok(AdminOutcome::Read(view)) => view,
        other => return Err(format!("the devices read answered {other:?}")),
    };
    // every slice of every device of every member
    Ok(view["members"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|member| member["devices"].as_array().cloned().unwrap_or_default())
        .flat_map(|device| device["slices"].as_array().cloned().unwrap_or_default())
        .filter_map(|slice| slice["staged_bytes"].as_u64())
        .sum())
}

/// How many bytes an object arm left staged, once its records had a minute to be decided
///
/// Nothing, once the run's writes are all applied or discarded, is what a run leaves behind
/// ([F86](../../docs/src/features/replicated-pools.md)); a cluster that cannot say is none.
///
/// # Arguments
///
/// * `cluster` - The cluster the arm ran on
async fn staged_left<S>(cluster: &Cluster) -> Option<u64>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let client = cluster.admin_client::<S>().await?;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // the leader hears each member's slices in its reports, a second or so behind them
        let staged = staged_bytes(&client).await.ok()?;
        if staged == 0 || Instant::now() > deadline {
            return Some(staged);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The warnings a run has given, so each is given once however many arms meet it
#[derive(Clone, Default)]
struct Told(Arc<Mutex<BTreeSet<String>>>);

impl Told {
    /// Log a line unless one under the same key was logged before
    ///
    /// # Arguments
    ///
    /// * `progress` - Where the line is sent
    /// * `key` - What makes two lines the same warning
    /// * `line` - The line
    fn once(&self, progress: &Progress, key: &str, line: String) {
        // a poisoned set only means a panic elsewhere; the warning still goes out
        let fresh = match self.0.lock() {
            Ok(mut told) => told.insert(key.to_string()),
            Err(poisoned) => poisoned.into_inner().insert(key.to_string()),
        };
        if fresh {
            progress.log(line);
        }
    }
}

/// What the nodes' own figures said over one arm
#[derive(Debug, Default)]
pub(super) struct Sampled {
    /// One sample per read that answered
    pub(super) samples: Vec<ServerSample>,
    /// The members that answered with no query figures
    pub(super) unfigured: BTreeSet<String>,
    /// Why the figures could not be read, if no read answered
    pub(super) unread: Option<String>,
}

/// Run a benchmark to its end, putting the hosts back however it ends
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `progress` - Where what it is doing is sent
/// * `control` - What it is told
///
/// # Errors
///
/// When the run could not finish; the capture holds what it measured before that.
pub async fn orchestrate<S>(
    ctx: Context,
    progress: Progress,
    control: tokio::sync::watch::Receiver<Control>,
    pollers: Option<Pollers<S>>,
) -> color_eyre::Result<PathBuf>
where
    S: DatasetSupport + Send + Sync + 'static,
    S::QueryKinds: Send + Sync + Clone + 'static,
    <S::QueryKinds as Archive>::Archived: Send + Sync,
    S::ResponseKinds: Send + Sync,
    <S::ResponseKinds as Archive>::Archived: Send
        + Sync
        + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // every table scanned, before any host is touched
    progress.send(BenchEvent::Phase(Phase::Scan));
    // a preload named for a file the dataset does not hold is a typo, refused by name (F104)
    let held: Vec<&str> = ctx
        .dataset
        .files
        .iter()
        .map(|file| file.table)
        .chain(ctx.dataset.objects.iter().map(|objects| objects.bucket.as_str()))
        .collect();
    if let Some(stray) = ctx.spec.preload_files.keys().find(|name| !held.contains(&name.as_str())) {
        return Err(eyre!("--preload-file names {stray}, which no file of the dataset holds: {held:?}"));
    }
    // each table's file scanned at its own preload, or the spec's (F104)
    let files: Vec<_> = ctx
        .dataset
        .files
        .iter()
        .map(|file| {
            let options = ScanOptions {
                preload: ctx.spec.preload_of(file.table),
                dedupe: ctx.spec.dedupe,
                max_parse_errors: ctx.spec.max_parse_errors,
            };
            (file.clone(), options)
        })
        .collect();
    let tables = tokio::task::spawn_blocking(move || {
        files
            .iter()
            .map(|(file, options)| prepare::<S>(file, options))
            .collect::<Result<Vec<_>, _>>()
    })
    .await
    .map_err(|error| eyre!("the scan failed: {error}"))?
    .map_err(|error| eyre!("{error}"))?;
    for table in &tables {
        let scan = table.scan();
        progress.log(format!(
            "{}: {} rows ({} bad), {} preloaded with {} keys to read, {} to insert",
            scan.table, scan.rows, scan.parse_errors, scan.preload_rows, scan.read_keys, scan.insert_rows
        ));
    }
    // the capture, written before anything else so a run that dies early still says why
    let mut capture = Capture {
        format: FORMAT,
        label: ctx.label.clone(),
        provenance: Provenance {
            tool: env!("CARGO_PKG_VERSION").to_string(),
            started_at: rfc3339(SystemTime::now()),
            finished_at: None,
            mode: Some(ctx.spec.mode),
            flavor: if ctx.args.profile { "profile" } else { "release" }.to_string(),
            project: ctx.project_facts.clone(),
            shoal: ctx.shoal_facts.clone(),
            rustc: super::provenance::rustc(),
            rustflags: std::env::var("RUSTFLAGS").ok(),
            schema: SchemaFacts {
                db: db_name::<S>(),
                fingerprint: S::SCHEMA_FINGERPRINT,
            },
            driver: hosts::local_facts().unwrap_or_default(),
            neighbours_allowed: ctx.args.allow_neighbours,
            ..Provenance::default()
        },
        spec: ctx.spec.clone(),
        spec_digest: ctx.spec.digest(),
        dataset: DatasetFacts::new(tables.iter().map(|table| table.scan().clone()).collect())
            .with_objects(ctx.dataset.objects.clone()),
        preload: None,
        arms: Vec::new(),
        complete: false,
        error: None,
        verify_end: None,
        preload_sheds: std::collections::BTreeMap::new(),
        get_passes: Vec::new(),
    };
    capture.write(&ctx.dir)?;
    // everything changed on the hosts is recorded here and put back on every way out
    let restore = Arc::new(Mutex::new(Restore::default()));
    let result = drive::<S>(&ctx, &mut capture, tables, &restore, &progress, control, pollers).await;
    // a profile build's last dumps, before the teardown deletes the directory they are in
    let collecting = ctx.clone();
    let collector = progress.clone();
    let _ = tokio::task::spawn_blocking(move || collecting.collect_profiles(&collector)).await;
    // the cluster down, then the hosts back, off the runtime since ssh blocks
    progress.send(BenchEvent::Phase(Phase::Teardown));
    let failures = tokio::task::spawn_blocking(move || {
        restore
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .finish()
    })
    .await
    .unwrap_or_else(|error| vec![format!("restoring the hosts panicked: {error}")]);
    for failure in &failures {
        progress.log(format!("restore: {failure}"));
    }
    // the capture, finished
    capture.provenance.finished_at = Some(rfc3339(SystemTime::now()));
    let mut errors = Vec::new();
    if let Err(error) = &result {
        errors.push(format!("{error:#}"));
    }
    errors.extend(failures.iter().map(|failure| format!("restore: {failure}")));
    if !errors.is_empty() {
        capture.error = Some(errors.join("; "));
    }
    capture.write(&ctx.dir)?;
    result?;
    if !failures.is_empty() {
        bail!("the run finished, and the hosts were not all put back: {}", failures.join("; "));
    }
    Ok(ctx.dir.clone())
}

/// Bring the cluster up, run every arm, and record each in the capture
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `capture` - The capture being written
/// * `tables` - Every table, scanned
/// * `restore` - Where changes to the hosts are recorded
/// * `progress` - Where what it is doing is sent
/// * `control` - What it is told
/// * `pollers` - Where a screen is handed a poller of each cluster the run brings up
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn drive<S>(
    ctx: &Context,
    capture: &mut Capture,
    tables: Vec<Arc<dyn TableSource<S::QueryKinds>>>,
    restore: &Arc<Mutex<Restore>>,
    progress: &Progress,
    control: tokio::sync::watch::Receiver<Control>,
    pollers: Option<Pollers<S>>,
) -> color_eyre::Result<()>
where
    S: DatasetSupport + Send + Sync + 'static,
    S::QueryKinds: Send + Sync + Clone + 'static,
    <S::QueryKinds as Archive>::Archived: Send + Sync,
    S::ResponseKinds: Send + Sync,
    <S::ResponseKinds as Archive>::Archived: Send
        + Sync
        + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let spec = &ctx.spec;
    let aborted = || *control.borrow() == Control::Abort;
    // every workload must have something to act on, checked before the cluster exists
    let scans: Vec<_> = tables.iter().map(|table| table.scan().clone()).collect();
    // the main load drives every table but the paced stream's (F72)
    let main_scans: Vec<_> = scans.iter().filter(|scan| !is_paced(spec, scan)).collect();
    // and every kind a workload names has to be one the schema supplies (F69)
    let kinds = S::operation_kinds();
    let names: Vec<&str> = kinds.iter().map(|kind| kind.name()).collect();
    for workload in &spec.workloads {
        Picker::new_with_kinds(
            workload,
            &main_scans,
            &spec.tables,
            spec.distribution,
            spec.read_keys,
            spec.seed,
            "check",
            &names,
        )
        .map_err(|error| eyre!(error))?;
    }
    // every table a scan arm or a scan event names is one the schema serves, by the name it
    // spells (F115); the event's is the dataset's first unless one is named, as a repair's is
    let served = S::table_names();
    let event_scan = spec
        .events
        .contains(&EventKind::Scan)
        .then(|| spec.event_table.clone().or_else(|| ctx.dataset.files.first().map(|file| file.table.to_string())));
    if event_scan == Some(None) {
        bail!("the scan event needs a table to scan: --event-table, or a dataset with a table in it");
    }
    // a scan arm's table is one of the schema's, and the scan event's a table or a bucket it lists, whose
    // objects are the dataset's (F161)
    let buckets = S::bucket_names();
    for table in &spec.scan_tables {
        if !served.contains(&table.as_str()) {
            bail!("{table} is not a table of this schema, whose tables are {}", served.join(", "));
        }
    }
    for table in event_scan.iter().flatten() {
        if !served.contains(&table.as_str()) && !buckets.contains(&table.as_str()) {
            bail!(
                "{table} is not a table or a bucket of this schema, whose tables are {} and buckets {}",
                served.join(", "),
                buckets.join(", ")
            );
        }
        if buckets.contains(&table.as_str()) && !ctx.dataset.objects.iter().any(|objects| objects.bucket == *table) {
            bail!("the scan event lists {table} but the dataset describes none of its objects: give it a {table}.yaml");
        }
        // its level through the admin walk only where the walk would read it: a listing's pages and an ordered
        // scan's go through a client whatever the path, as the arm's driver is built
        // ([Resolved #536](../../../docs/src/appendix/resolved/m40-review-edges.md))
        if let Some(level) = spec.event_level {
            let listed = !served.contains(&table.as_str()) && buckets.contains(&table.as_str());
            let ordered = tables
                .iter()
                .any(|source| source.scan().table == *table && !source.placements().is_empty());
            if let Some(why) = walked_event_level(spec.scan_path, level, listed, ordered) {
                bail!(why);
            }
        }
    }
    // an ordered arm's table is one of the dataset's that declares an order, whose preload wrote a placement
    // value for it to read (F168)
    for table in &spec.order_tables {
        if !served.contains(&table.as_str()) {
            bail!("{table} is not a table of this schema, whose tables are {}", served.join(", "));
        }
        let Some(source) = tables.iter().find(|source| source.scan().table == *table) else {
            bail!("{table} is read in order but the dataset has no file of it: give it a {table}.csv");
        };
        if source.placements().is_empty() {
            bail!("{table} declares no order, or its preload writes no row of it, so no ordered scan reads it");
        }
    }
    for bucket in &spec.list_buckets {
        if !buckets.contains(&bucket.as_str()) {
            bail!("{bucket} is not a bucket of this schema, whose buckets are {}", buckets.join(", "));
        }
        if !ctx.dataset.objects.iter().any(|objects| objects.bucket == *bucket) {
            bail!("{bucket} is listed but the dataset describes none of its objects: give it a {bucket}.yaml");
        }
    }
    // a get pass reads a schema's bucket whose objects the dataset describes, as a listing does (F171)
    for bucket in &spec.get_buckets {
        if !buckets.contains(&bucket.as_str()) {
            bail!("{bucket} is not a bucket of this schema, whose buckets are {}", buckets.join(", "));
        }
        if !ctx.dataset.objects.iter().any(|objects| objects.bucket == *bucket) {
            bail!("{bucket} is got but the dataset describes none of its objects: give it a {bucket}.yaml");
        }
    }
    // the paced stream's table is one of the dataset's, and not the only one unless object arms
    // are the main load (F80)
    if let Some(paced) = &spec.paced {
        let Some(scan) = scans.iter().find(|scan| scan.table == paced.table) else {
            bail!(
                "the paced stream's table {} is not in the dataset, whose tables are {}",
                paced.table,
                scans.iter().map(|scan| scan.table.as_str()).collect::<Vec<_>>().join(", ")
            );
        };
        if main_scans.is_empty() && spec.objects.is_empty() {
            bail!("{} is the dataset's only table, so the paced stream would leave the main load nothing", paced.table);
        }
        Picker::new_with_kinds(
            &paced.workload,
            &[scan],
            &BTreeMap::new(),
            spec.distribution,
            spec.read_keys,
            spec.seed,
            "check",
            &[],
        )
        .map_err(|error| eyre!("the paced stream: {error}"))?;
    }
    // a bundle has to fit the frame a node accepts, judged from the file's mean row with room to
    // spare, since a row's archived form is not its text and some rows are wider than the mean;
    // the preload's bundle is judged the same way where it is chosen (`preload_bundle`)
    let largest = spec.bundles.iter().copied().max().unwrap_or(1) as u64;
    for scan in &scans {
        let bytes = scan.mean_row_bytes() * largest * FRAME_HEADROOM;
        if bytes > MAX_FRAME_BYTES {
            bail!(
                "{}'s rows average {} bytes, so a bundle of {largest} would be near {} MiB, past the {} MiB \
                 a node accepts in a frame; use smaller bundles",
                scan.table,
                scan.mean_row_bytes(),
                bytes >> 20,
                MAX_FRAME_BYTES >> 20
            );
        }
    }
    let arms = spec.arms();
    progress.send(BenchEvent::Planned {
        label: ctx.label.clone(),
        arms: arms.clone(),
    });
    // the cluster
    let mut cluster = open::<S>(ctx, capture, restore, progress).await?;
    capture.write(&ctx.dir)?;
    hand_poller::<S>(&cluster, pollers.as_ref()).await;
    let mut driver: Option<Driver<S>> = None;
    // the buckets' driver beside it, made again with every reset, which leaves no object (F80)
    let mut objects: Option<ObjectDriver<Shoal<S>>> = None;
    let mut loaded = false;
    // whether the get pass ran since the last preload (F171)
    let mut got = false;
    let mut disturbed = false;
    let told = Told::default();
    for (index, arm) in arms.iter().enumerate() {
        if aborted() {
            bail!("aborted before {} run {}", arm.id, arm.run);
        }
        // the bench's own cluster is put back to a fresh preload whenever the last arm changed it
        if let Cluster::Owned { current, .. } = &cluster {
            let wanted = arm.overrides.as_ref().map(|over| over.name.clone());
            if disturbed || *current != wanted {
                progress.send(BenchEvent::Phase(Phase::Reset));
                // a reset stops every node, so their dumps so far come back first
                ctx.collect_profiles(progress);
                reset::<S>(ctx, &mut cluster, arm.overrides.as_ref(), progress).await?;
                hand_poller::<S>(&cluster, pollers.as_ref()).await;
                driver = None;
                objects = None;
                loaded = false;
                got = false;
            }
        }
        // the driver, over a client of every member
        if driver.is_none() {
            let clients = cluster.clients::<S>(spec.routing).await?;
            driver = Some(
                Driver::new(clients, tables.clone(), send_options(spec.read_level), spec.workers)
                    .with_kinds(S::operation_kinds()),
            );
        }
        // the preload, or the check that an attached cluster holds it
        if !loaded {
            let current = driver.as_ref().expect("the driver was just made");
            if spec.mode == Mode::Attach && spec.preloaded {
                check_preloaded(current, progress).await?;
            } else if !scans.is_empty() {
                // as many rows a bundle as a frame carries, up to the floor (item 210)
                let widest = scans.iter().map(TableScan::mean_row_bytes).max().unwrap_or(0);
                let bundle = preload_bundle(&spec.bundles, widest);
                let started = Instant::now();
                let (seconds, took) = current.preload(bundle, spec.in_flight_for(bundle), progress).await;
                let window = Window::sum(&seconds);
                let summary = window.summary(took);
                // what every member shed, finished or failed, which the capture keeps (item 357)
                let sheds = member_sheds::<S>(&cluster).await;
                if !sheds.is_empty() {
                    capture.preload_sheds = sheds.clone();
                }
                if summary.insert.failed() > 0 {
                    bail!(
                        "the preload failed {} inserts: {:?}, the first of each code {:?}; it sent {} again, by \
                         code {:?}; and the members shed {}",
                        summary.insert.failed(),
                        summary.insert.errors,
                        summary.insert.samples,
                        summary.insert.retried,
                        summary.insert.retried_by,
                        sheds_line(&sheds)
                    );
                }
                progress.log(format!(
                    "preloaded {} rows in {:.1}s",
                    summary.insert.ok,
                    started.elapsed().as_secs_f64()
                ));
                capture.preload.get_or_insert(summary);
            }
            // cold reads start from storage: every node is restarted and the clients made again
            if spec.reads == Reads::Cold {
                progress.send(BenchEvent::Phase(Phase::Restart));
                restart_all::<S>(&cluster).await?;
                driver = Some(
                    Driver::new(
                        cluster.clients::<S>(spec.routing).await?,
                        tables.clone(),
                        send_options(spec.read_level),
                        spec.workers,
                    )
                    .with_kinds(S::operation_kinds()),
                );
            }
            loaded = true;
        }
        // a device_add arm starts with its device set aside, before its objects are put (F88)
        if arm.event == EventKind::DeviceAdd {
            if let Some(deployment) = cluster.deployment() {
                let record = deployment.state.record()?;
                let admin = deployment.any_member_as_admin::<S>(&record).await?;
                let plan = event_plan::<S>(ctx, &cluster, arm, &admin).await?;
                super::events::set_aside(&plan, &admin, progress).await?;
            }
        }
        // a listing's bucket, a list arm's or the scan event's, holds the dataset's objects at their
        // described sizes before its clock starts, as an object arm's buckets do (F161)
        let lists = |name: &str| !S::table_names().contains(&name) && S::bucket_names().contains(&name);
        let listed = arm.scan.as_ref().is_some_and(|scan| scan.list)
            || (arm.event == EventKind::Scan && spec.event_table.as_deref().is_some_and(lists));
        if listed && arm.object.is_none() {
            if objects.is_none() {
                let clients = cluster.clients::<S>(spec.routing).await?;
                let preloads = spec
                    .preload_files
                    .iter()
                    .map(|(bucket, preload)| (bucket.clone(), ObjectPreload::from(*preload)))
                    .collect();
                objects = Some(
                    ObjectDriver::new(clients, ctx.dataset.objects.clone(), ObjectPreload::from(spec.preload))
                        .preloading(preloads)
                        .reading_at(spec.read_level),
                );
            }
            let current = objects.as_ref().expect("the object driver was just made");
            // the puts in flight at once, the most the spec's object concurrency names and never under eight
            let in_flight = spec.concurrency.iter().copied().max().unwrap_or(8).max(8);
            if let Some((seconds, took)) = current.preload(None, in_flight, progress).await {
                let summary = Window::sum(&seconds).summary(took);
                let failed: u64 = summary.every_kind().map(|(_, kind)| kind.failed()).sum();
                if failed > 0 {
                    bail!("the listing's object preload failed {failed} puts: {:?}", summary.kinds);
                }
                let ok: u64 = summary.every_kind().map(|(_, kind)| kind.ok).sum();
                progress.log(format!("preloaded {ok} objects to list in {:.1}s", took.as_secs_f64()));
            }
        }
        // an object arm's buckets, over a client of every member, with its size's objects put
        // before its clock starts (F80)
        if let Some(object) = &arm.object {
            if objects.is_none() {
                let clients = cluster.clients::<S>(spec.routing).await?;
                // a count is that many objects of each description, where before F94 it was half,
                // and a bucket may name its own (F104)
                let preload = ObjectPreload::from(spec.preload);
                let preloads = spec
                    .preload_files
                    .iter()
                    .map(|(bucket, preload)| (bucket.clone(), ObjectPreload::from(*preload)))
                    .collect();
                // its gets and stats at the spec's read level, its read back at the default (F95)
                objects = Some(
                    ObjectDriver::new(clients, ctx.dataset.objects.clone(), preload)
                        .preloading(preloads)
                        .reading_at(spec.read_level),
                );
            }
            let current = objects.as_ref().expect("the object driver was just made");
            if let Some(refusal) = current.refuses(object) {
                bail!("{}: {refusal}", arm.id);
            }
            let preloaded = current
                .preload(object.size, object.concurrency.max(8), progress)
                .await;
            if let Some((seconds, took)) = preloaded {
                let summary = Window::sum(&seconds).summary(took);
                let failed: u64 = summary.every_kind().map(|(_, kind)| kind.failed()).sum();
                if failed > 0 {
                    bail!("the object preload at {} failed {failed} puts: {:?}", object_size_name(object.size), summary.kinds);
                }
                let ok: u64 = summary.every_kind().map(|(_, kind)| kind.ok).sum();
                progress.log(format!(
                    "preloaded {ok} objects at {} in {:.1}s",
                    object_size_name(object.size),
                    took.as_secs_f64()
                ));
            }
        }
        // the get pass, once after each preload and every put before it, leaves every copy of the
        // named buckets' rows read before the arm's clock starts (F171)
        if !got && !spec.get_buckets.is_empty() {
            let pass = get_pass::<S>(ctx, &cluster, arm, progress).await?;
            capture.get_passes.push(pass);
            capture.write(&ctx.dir)?;
            got = true;
        }
        let current = driver.as_ref().expect("the driver was made");
        // the main load over every table but the paced stream's, and the paced stream over that
        // one, so no table's insert feed is opened by both (F72)
        let main = current.narrowed(|scan| !is_paced(spec, scan), spec.workers);
        let paced = spec
            .paced
            .as_ref()
            .map(|paced| current.narrowed(|scan| scan.table == paced.table, paced.workers));
        // the arm, with its event and the nodes' own figures beside it
        let result = run_arm::<S>(
            ctx,
            &cluster,
            &main,
            objects.as_ref(),
            paced.as_ref(),
            arm,
            index,
            restore,
            progress,
            &control,
            &told,
        )
        .await?;
        progress.send(BenchEvent::ArmDone {
            index,
            summary: result.measured.clone(),
            ended_early: result.ended_early.as_ref().map(|ended| ended.reason.clone()),
        });
        // what the hosts' devices and the paced stream did, on the screen and in the log
        for line in super::store::run_notes(&result) {
            progress.log(format!("{} run {}: {line}", arm.id, arm.run));
        }
        // an acknowledged object lost or read back wrong fails the run, once its record is kept (F80)
        let failed_objects = match (&arm.object, &result.verify) {
            (Some(_), Some(verify)) if verify.lost > 0 || verify.misread > 0 || !verify.errors.is_empty() => {
                Some(format!(
                    "{} run {}: of {} acknowledged objects read back, {} were lost, {} held other bytes \
                     than were put, and {:?} could not be read",
                    arm.id, arm.run, verify.checked, verify.lost, verify.misread, verify.errors
                ))
            }
            _ => None,
        };
        capture.arm_mut(arm).runs.push(result);
        capture.write(&ctx.dir)?;
        if let Some(failed) = failed_objects {
            bail!("{failed}");
        }
        // the next arm on this cluster finds what this one left, a paced stream's inserts too,
        // except an object arm's puts when they are deleted after it rather than reset (F94)
        let deleted = spec.between_arms == BetweenArms::Delete && arm.object.is_some() && arm.event == EventKind::None;
        disturbed = spec.disturbs(arm) && !deleted;
        // an event can leave the cluster without the members the driver went through
        if arm.event != EventKind::None {
            driver = None;
        }
    }
    // with objects deleted between arms, the whole preload is read back once at the end (F94)
    if let (BetweenArms::Delete, Some(objects)) = (spec.between_arms, objects.as_ref()) {
        if spec.verify_acks {
            let verify = objects.verify(super::between::CLEANUP_CONCURRENCY, progress).await;
            let failed = verify.lost > 0 || verify.misread > 0 || !verify.errors.is_empty();
            capture.verify_end = Some(verify.clone());
            capture.write(&ctx.dir)?;
            if failed {
                bail!(
                    "of the {} preloaded objects read back at the end, {} were lost, {} held other bytes than were \
                     put, and {:?} could not be read",
                    verify.checked, verify.lost, verify.misread, verify.errors
                );
            }
        }
    }
    capture.complete = true;
    Ok(())
}

/// How an object arm's size is said in a line: its label, or what the description draws
///
/// # Arguments
///
/// * `size` - The size, or none for each description's own
fn object_size_name(size: Option<u64>) -> String {
    match size {
        Some(_) => shoal_loadgen::objects::size_label(size),
        None => "the described sizes".to_string(),
    }
}

/// Where a screen is handed a poller of each cluster the run brings up
pub type Pollers<S> = tokio::sync::mpsc::Sender<crate::cluster::stats::tui::Poller<S>>;

/// Hand a screen a poller of the cluster as it is now, if a screen wants one
///
/// A reset brings up a new cluster under new identities, so the screen is told to read that one
/// rather than a member that no longer exists.
///
/// # Arguments
///
/// * `cluster` - The cluster
/// * `pollers` - Where the screen takes its pollers, if one is drawn
async fn hand_poller<S>(cluster: &Cluster, pollers: Option<&Pollers<S>>)
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // no screen has nothing to read for
    let Some(pollers) = pollers else {
        return;
    };
    // a cluster none of whose members answers leaves the screen waiting, which it says
    let Some(poller) = cluster.poller::<S>().await else {
        return;
    };
    // a screen that has gone away wants nothing
    let _ = pollers.send(poller).await;
}

/// Bring the cluster a run drives up, or find it
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `capture` - The capture, whose provenance is filled in
/// * `restore` - Where changes to the hosts are recorded
/// * `progress` - Where what it is doing is sent
async fn open<S>(
    ctx: &Context,
    capture: &mut Capture,
    restore: &Arc<Mutex<Restore>>,
    progress: &Progress,
) -> color_eyre::Result<Cluster>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // one node by hand has nothing to probe or bring up
    if let Some(addr) = &ctx.args.addr {
        return Ok(Cluster::Addr { addr: addr.clone() });
    }
    let inventory_path = ctx
        .inventory
        .clone()
        .ok_or_else(|| eyre!("no inventory was given or found"))?;
    capture.provenance.inventory_digest = Some(owned::file_digest(&inventory_path)?);
    capture.provenance.inventory_shape = Some(owned::shape_digest(&inventory_path)?);
    // an attached cluster is found as it is
    if ctx.spec.mode == Mode::Attach {
        let deployment = Deployment::attach(&inventory_path)?;
        if deployment.state.record()?.nodes.is_empty() {
            bail!("{} has not been deployed from this machine's state", deployment.inventory.name);
        }
        capture.provenance.flavor = "attached".to_string();
        probe_nodes(&deployment.inventory, capture)?;
        probe_pool_shape(&deployment.inventory, capture)?;
        return Ok(Cluster::Attach { deployment });
    }
    // the bench's own: copied, probed, its neighbours judged, then brought up
    let bench = derive(ctx, &inventory_path, None)?;
    let deployment = Deployment::open(&bench.path, ctx.hint())?;
    capture.provenance.bench_inventory_digest = Some(owned::file_digest(&bench.path)?);
    probe_nodes(&bench.inventory, capture)?;
    probe_pool_shape(&bench.inventory, capture)?;
    prepare_hosts(ctx, &bench, capture, restore)?;
    // the bench's devices sit beside the inventory's, made here and removed once emptied (F85)
    make_devices(&bench.inventory, restore)?;
    // its teardown runs first on the way out, whatever else happens
    let teardown_path = bench.path.clone();
    let keep = ctx.args.keep_cluster;
    restore
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .on_teardown(move || {
            if keep {
                eprintln!("leaving the bench's cluster up: `shoaladm destroy -i {} --yes` removes it", teardown_path.display());
                return Ok(());
            }
            Deployment::attach(&teardown_path)?.destroy()
        });
    progress.send(BenchEvent::Phase(Phase::Build));
    let mut cluster = Cluster::Owned {
        deployment,
        bench,
        base_path: inventory_path,
        current: None,
    };
    progress.send(BenchEvent::Phase(Phase::Bootstrap));
    bring_up::<S>(&mut cluster).await?;
    // which program each node runs, now that it was built; a profile build's beside its dumps,
    // which are read against it
    if let Cluster::Owned { deployment, .. } = &cluster {
        for (name, facts) in &mut capture.provenance.nodes {
            if let Ok(program) = deployment.program(name) {
                facts.program_sha256 = crate::deploy::ops::digest(&program).ok();
                if ctx.args.profile {
                    let bin = ctx.dir.join("prof").join("bin");
                    std::fs::create_dir_all(&bin)?;
                    if let Some(file) = program.file_name() {
                        std::fs::copy(&program, bin.join(file))?;
                    }
                }
            }
        }
    }
    Ok(cluster)
}

/// Copy the inventory into the bench's own, under an override if one
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `base` - The inventory
/// * `overrides` - The override the cluster runs under, if one
fn derive(ctx: &Context, base: &std::path::Path, overrides: Option<&Override>) -> color_eyre::Result<BenchInventory> {
    // a profile build is built from the project, so it needs the project even over a `server:`
    let from_project = (ctx.args.from_project || ctx.args.profile)
        .then(|| ctx.project.dir())
        .transpose()?;
    let options = DeriveOptions {
        port_offset: ctx.args.port_offset,
        bench_storage: ctx.args.bench_storage.clone(),
        from_project,
        overrides: overrides.cloned(),
        spare: ctx.spec.spare.clone(),
    };
    owned::derive(base, &options, &ctx.dir.join("inventory.bench.yml"))
}

/// Read every node's machine into the capture, and say whether the driver is one of them
///
/// # Arguments
///
/// * `inventory` - The inventory whose nodes are probed
/// * `capture` - The capture
fn probe_nodes(inventory: &Inventory, capture: &mut Capture) -> color_eyre::Result<()> {
    for spec in &inventory.nodes {
        let host = Host {
            target: spec.target().to_string(),
        };
        let facts = hosts::probe(&host).wrap_err_with(|| format!("probing {}", spec.name))?;
        if facts.hostname == capture.provenance.driver.hostname {
            capture.provenance.driver_shares_host = true;
        }
        capture.provenance.nodes.insert(
            spec.name.clone(),
            NodeFacts {
                host: facts,
                governor_ran: None,
                target_cpu: inventory.resolve_target_cpu(spec),
                program_sha256: None,
            },
        );
    }
    Ok(())
}

/// Record the pools a run measures and the devices under them, by what each device is
///
/// A capture of one shape is compared with a capture of another only by name
/// ([F85](../../../docs/src/features/devices-and-pools.md)), so the shape holds what changes a
/// pool's figures - its policy, and each device's class, slices, filesystem and disk - and never
/// a path or a size.
///
/// # Arguments
///
/// * `inventory` - The inventory the run drives
/// * `capture` - The capture, whose provenance is filled in
fn probe_pool_shape(inventory: &Inventory, capture: &mut Capture) -> color_eyre::Result<()> {
    let mut shape = PoolShape::default();
    // each pool's policy as it is committed, in a stable form
    for (name, pool) in &inventory.pools {
        shape.pools.insert(name.clone(), shoal::serde_json::to_string(pool)?);
    }
    // each node's devices, with what its host says is under them
    for spec in &inventory.nodes {
        let devices = inventory.resolve_devices(spec);
        if devices.is_empty() {
            continue;
        }
        let host = Host {
            target: spec.target().to_string(),
        };
        let paths: Vec<String> = devices
            .iter()
            .map(|device| device.path.to_string_lossy().into_owned())
            .collect();
        let facts = hosts::parse_device_facts(&host.run(&hosts::device_facts_script(&paths))?);
        let shapes = devices
            .iter()
            .zip(&paths)
            .map(|(device, path)| {
                let (filesystem, rotational) = facts.get(path).cloned().unwrap_or(("unknown".to_string(), false));
                DeviceShape {
                    class: device.class.clone(),
                    slices: device.slices,
                    filesystem,
                    rotational,
                }
            })
            .collect();
        shape.devices.insert(spec.name.clone(), shapes);
    }
    // a run with neither has no shape to compare by
    if !shape.pools.is_empty() || !shape.devices.is_empty() {
        capture.provenance.pool_shape = Some(shape);
    }
    Ok(())
}

/// Make every device of the bench's that is not there yet, recording each to be removed
///
/// # Arguments
///
/// * `inventory` - The bench's inventory
/// * `restore` - Where every directory made is recorded
///
/// # Errors
///
/// When a host cannot be reached or a device's disk is not mounted where it is named.
fn make_devices(inventory: &Inventory, restore: &Arc<Mutex<Restore>>) -> color_eyre::Result<()> {
    for spec in &inventory.nodes {
        // each device, and each journal elsewhere, made as a device is (F91)
        let mut paths: Vec<String> = inventory
            .resolve_devices(spec)
            .iter()
            .flat_map(|device| {
                std::iter::once(device.path.to_string_lossy().into_owned())
                    .chain(device.journal.as_ref().map(|journal| journal.to_string_lossy().into_owned()))
            })
            .collect();
        paths.sort_unstable();
        paths.dedup();
        if paths.is_empty() {
            continue;
        }
        let host = Host {
            target: spec.target().to_string(),
        };
        let output = host
            .run(&hosts::make_devices_script(&paths))
            .wrap_err_with(|| format!("making the bench's devices on {}", spec.name))?;
        // each one made is recorded, so it goes again however the run ends
        let mut restore = restore.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for path in output.lines().filter_map(|line| line.strip_prefix("made\t")) {
            restore.record(hosts::Change::MadeDir {
                target: host.target.clone(),
                path: path.to_string(),
            });
        }
    }
    Ok(())
}

/// Judge every host's neighbours, stop the units the bench may, and set governors
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `bench` - The bench's inventory
/// * `capture` - The capture, which records what was changed
/// * `restore` - Where every change is recorded
fn prepare_hosts(
    ctx: &Context,
    bench: &BenchInventory,
    capture: &mut Capture,
    restore: &Arc<Mutex<Restore>>,
) -> color_eyre::Result<()> {
    let inventory = &bench.inventory;
    let ports = [inventory.ports.client, inventory.ports.peer, inventory.ports.control];
    // every unit the bench's nodes run as, one a node when nodes share a machine
    let own = inventory.unit_names();
    let mut refusals = Vec::new();
    let mut to_stop = Vec::new();
    // each machine once, by the first node on it: nodes sharing one share its neighbours
    for (target, specs) in inventory.machines() {
        let name = specs.iter().map(|spec| spec.name.as_str()).collect::<Vec<_>>().join(", ");
        let host = Host { target };
        let output = host.run(&hosts::neighbours_script(&ports))?;
        let neighbours = hosts::parse_neighbours(&output, &own);
        // a port already bound would fail the bootstrap half way
        for port in neighbours.ports {
            refusals.push(format!("{name}: something already listens on {port}"));
        }
        // another cluster on the host is stopped only when named, or run beside when allowed
        for unit in neighbours.units {
            let named = ctx
                .args
                .stop_unit
                .iter()
                .any(|stop| stop == &unit || format!("{stop}.service") == unit);
            if named {
                to_stop.push((host.clone(), unit));
            } else if !ctx.args.allow_neighbours {
                refusals.push(format!(
                    "{name}: {unit} is running; name it with --stop-unit to stop it for the run, or pass --allow-neighbours"
                ));
            }
        }
    }
    if !refusals.is_empty() {
        bail!("the bench cannot share these hosts:\n  - {}", refusals.join("\n  - "));
    }
    let mut restore = restore.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for (host, unit) in to_stop {
        eprintln!("[{}] stopping {unit} for the run", host.target);
        hosts::stop_unit(&mut restore, &host, &unit)?;
        capture.provenance.stopped_units.push(format!("{}:{unit}", host.target));
    }
    // the governor every node runs under, recorded as found and as run: set once a machine, by
    // what its first node found, since a second setting would record the first's as what was
    if let Some(governor) = &ctx.args.governor {
        for (target, specs) in inventory.machines() {
            let host = Host { target };
            let found = specs
                .first()
                .and_then(|spec| capture.provenance.nodes.get(&spec.name))
                .map(|facts| facts.host.governor.clone());
            let Some(found) = found else {
                continue;
            };
            hosts::set_governor(&mut restore, &host, &found, governor)?;
            // every node on the machine ran under it
            for spec in specs {
                if let Some(facts) = capture.provenance.nodes.get_mut(&spec.name) {
                    facts.governor_ran = Some(governor.clone());
                }
            }
        }
    }
    Ok(())
}

/// Judge every node's roots before anything is wiped, against what the bench recorded
///
/// # Arguments
///
/// * `deployment` - The bench's deployment
///
/// # Errors
///
/// When any root holds something that is not the bench's.
fn wipe_guard(deployment: &Deployment) -> color_eyre::Result<()> {
    let record = deployment.state.record()?;
    let mut refused = Vec::new();
    for spec in &deployment.inventory.nodes {
        let host = Host {
            target: spec.target().to_string(),
        };
        let (storage, _) = deployment.inventory.resolve_storage(spec);
        // every root, and every device by its own marker (F85)
        let devices: Vec<String> = deployment
            .inventory
            .resolve_devices(spec)
            .iter()
            .map(|device| device.path.to_string_lossy().into_owned())
            .collect();
        let mut script = hosts::markers_script(&storage.roots());
        if !devices.is_empty() {
            script = format!("{script}; {}", hosts::device_markers_script(&devices));
        }
        let output = host.run(&script)?;
        let own = record.nodes.get(&spec.name).map(|node| node.node.as_str());
        refused.extend(hosts::judge_wipe(&spec.name, &output, record.cluster.as_deref(), own));
    }
    if !refused.is_empty() {
        bail!("the bench will not wipe these roots:\n  - {}", refused.join("\n  - "));
    }
    Ok(())
}

/// Bootstrap the bench's cluster, with its roots judged first
///
/// # Arguments
///
/// * `cluster` - The bench's cluster
async fn bring_up<S>(cluster: &mut Cluster) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let Cluster::Owned { deployment, .. } = cluster else {
        return Ok(());
    };
    // whatever is on the roots is the bench's own or it is left alone
    wipe_guard(deployment)?;
    // the record forgets the last cluster; its authority and password are kept
    deployment.state.create()?;
    deployment.state.save(&ClusterRecord::default())?;
    deployment.bootstrap::<S>(true).await
}

/// Wipe the bench's cluster and bring it up again, under another override if one is asked for
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `cluster` - The bench's cluster
/// * `overrides` - The override the next arm runs under
/// * `progress` - Where what it is doing is sent
async fn reset<S>(
    ctx: &Context,
    cluster: &mut Cluster,
    overrides: Option<&Override>,
    progress: &Progress,
) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let Cluster::Owned {
        deployment,
        bench,
        base_path,
        current,
    } = cluster
    else {
        return Ok(());
    };
    let wanted = overrides.map(|over| over.name.clone());
    // another override is another inventory, under the same cluster name and state
    if *current != wanted {
        progress.log(format!(
            "reconfiguring the bench's cluster for {}",
            wanted.as_deref().unwrap_or("the inventory as it is")
        ));
        let record = deployment.state.record()?;
        *bench = derive(ctx, base_path, overrides)?;
        let reopened = Deployment::open(&bench.path, ctx.hint())?;
        // the record carries over, so the wipe guard knows the cluster it is wiping
        reopened.state.save(&record)?;
        *deployment = reopened;
        *current = wanted;
    }
    bring_up::<S>(cluster).await
}

/// Restart every node of the cluster and wait for it to take writes again
///
/// # Arguments
///
/// * `cluster` - The cluster
async fn restart_all<S>(cluster: &Cluster) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let deployment = cluster
        .deployment()
        .ok_or_else(|| eyre!("cold reads restart every node, which needs an inventory"))?;
    deployment.systemctl("restart", None)?;
    let record = deployment.state.record()?;
    // as the admin, since restarting the cluster is the bench's own step whoever it drives as
    let shoal = deployment.any_member_as_admin::<S>(&record).await;
    // a node still starting refuses; the members wait covers it
    let shoal = match shoal {
        Ok(shoal) => shoal,
        Err(_) => {
            tokio::time::sleep(Duration::from_secs(5)).await;
            deployment.any_member_as_admin::<S>(&record).await?
        }
    };
    crate::deploy::ops::wait_for_writes(&shoal).await
}

/// Read a sample of each table's preloaded rows from an attached cluster, refusing a miss
///
/// # Arguments
///
/// * `driver` - The driver
/// * `progress` - Where it is shown
async fn check_preloaded<S>(driver: &Driver<S>, progress: &Progress) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send + Sync + Clone + 'static,
    <S::QueryKinds as Archive>::Archived: Send + Sync,
    S::ResponseKinds: Send + Sync,
    <S::ResponseKinds as Archive>::Archived: Send
        + Sync
        + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // an even spread over each table's read keys
    let mut queries = VecDeque::new();
    for table in driver.tables() {
        let keys = table.scan().read_keys;
        let step = (keys / PRELOADED_SAMPLE).max(1);
        for index in (0..keys).step_by(step as usize).take(PRELOADED_SAMPLE as usize) {
            queries.push_back(table.read_query(&[index]));
        }
    }
    let sampled = queries.len();
    let window = driver.read_all(queries, 64, 256, progress).await;
    if window.read.misses > 0 || !window.read.errors.is_empty() {
        bail!(
            "--preloaded, but {} of {sampled} sampled preloaded rows were not found and {:?} failed; \
             the cluster does not hold this dataset's preload",
            window.read.misses,
            window.read.errors
        );
    }
    progress.log(format!("checked {sampled} preloaded rows are in the cluster"));
    Ok(())
}

/// The warning for members that answered with no query figures
///
/// # Arguments
///
/// * `names` - The members, joined
fn unfigured_line(names: &str) -> String {
    format!(
        "no query figures from {names}: a build from before F65, so this capture's server series \
         leaves them out and the ops/s charts stay flat; redeploy to read them"
    )
}

/// The warning for figures that could not be read at all
///
/// # Arguments
///
/// * `error` - Why the read failed
fn unread_line(error: &str) -> String {
    format!(
        "the nodes' own figures could not be read ({error}); a node that is no cluster member \
         keeps none, so this capture has no server series and the stats charts stay empty"
    )
}

/// The nodes' own figures as one sample: answers a second by kind, and the slowest p99, with
/// the members that answered with no query figures at all
///
/// # Arguments
///
/// * `model` - The leader's figures
/// * `at_ms` - When, on the arm's clock
fn server_sample(model: &crate::cluster::stats::StatsModel, at_ms: u64) -> (ServerSample, Vec<String>) {
    // the members on a build from before F65, named as the home tab names them
    let unfigured = crate::cluster::stats::view::home_totals(model).older;
    let mut sample = ServerSample {
        at_ms,
        ..ServerSample::default()
    };
    for member in &model.view.members {
        let Some(stats) = crate::cluster::stats::live(member) else {
            continue;
        };
        for op in &stats.queries.ops {
            *sample.answers_per_sec.entry(op.op.clone()).or_default() += op.rate.r10s;
        }
        if let Some(p99) = stats.queries.p99_ms {
            sample.p99_ms = Some(sample.p99_ms.map_or(p99, |max: f64| max.max(p99)));
        }
        // the hops it took for the driver's queries, which a routed driver keeps at zero: named
        // even at zero, so a routed arm reads as none rather than as absent (F74)
        let hops = [
            ("forwarded", stats.hops.forwarded.r10s),
            ("proposals_hopped", stats.hops.proposals_hopped.r10s),
            ("barriers_hopped", stats.hops.barriers_hopped.r10s),
        ];
        for (kind, rate) in hops {
            *sample.hops_per_sec.entry(kind.to_string()).or_default() += rate;
        }
        // its memory, under the name the stats view gives it (F71)
        let name = model
            .labels
            .get(&member.node)
            .cloned()
            .unwrap_or_else(|| member.node.to_string());
        // and its object work in flight, which a member with object executors always has (F108)
        if !stats.objects.is_zero() {
            sample.objects.insert(name.clone(), stats.objects);
        }
        // and its walk pages and scans, a class each, once it walked anything (M23)
        if !stats.scans.is_zero() {
            sample.scans.insert(name.clone(), stats.scans);
        }
        // and its scan steps by shard, each with the cpu its executor is pinned to (item 353)
        if !stats.scan_steps_by_shard.is_empty() {
            sample.scan_shards.insert(name.clone(), stats.scan_steps_by_shard.clone());
        }
        // and the writes it shed, by what shed each, once it shed any (item 357)
        if !stats.write_sheds.is_zero() {
            sample.write_sheds.insert(name.clone(), stats.write_sheds);
        }
        // and its requests and their waits at each latency level, once it counted any (F180)
        if !stats.levels.is_zero() {
            sample.levels.insert(name.clone(), stats.levels);
        }
        sample.memory.insert(
            name,
            MemberMemory {
                resident_bytes: stats.resident_bytes,
                memory_bytes: stats.memory_bytes,
                archive_map_bytes: stats.archive_map_bytes,
                table_index_bytes: stats.table_index_bytes,
                wal_index_bytes: stats.wal_index_bytes,
                lru_bytes: stats.lru_bytes,
                // its budget, what its shards evicted and by what, and its caches of read units (F104)
                memory_budget: stats.memory_budget,
                evicted_by_budget: stats.evictions.budget_partitions,
                evicted_by_resident: stats.evictions.resident_partitions,
                // and past its floor, the rows above their reserve (item 338)
                evicted_at_floor: stats.evictions.floor_partitions,
                evicted_bytes: stats.evictions.budget_bytes
                    + stats.evictions.resident_bytes
                    + stats.evictions.floor_bytes,
                cache_held_bytes: stats.object_cache.held,
                cache_hits: stats.object_cache.hits,
                cache_misses: stats.object_cache.misses,
                cache_yields: stats.evictions.cache_yields,
                floor_checks: stats.evictions.floor_checks,
                // and what its shards returned of what their purge budgets left owed first (O219)
                owed_returns: stats.evictions.owed_returns,
                owed_bytes: stats.evictions.owed_bytes,
                owed_pieces: stats.evictions.owed_pieces,
                owed_deferrals: stats.evictions.owed_deferrals,
                // and the trees their evictions freed a piece a poll, and the checks put off meanwhile (O229)
                freed_trees: stats.evictions.freed_trees,
                freed_bytes: stats.evictions.freed_bytes,
                freed_pieces: stats.evictions.freed_pieces,
                freeing_deferrals: stats.evictions.freeing_deferrals,
            },
        );
    }
    (sample, unfigured)
}

/// Every member's writes shed since it started, by what shed each, as it last reported them
/// ([item 357](../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
///
/// Read once, through the leader's figures every arm samples, so each is as old as its member's
/// last report, a few seconds at most; empty for a node that is no cluster member, whose figures
/// are not read this way, and for members that shed nothing.
///
/// # Arguments
///
/// * `cluster` - The cluster
async fn member_sheds<S>(cluster: &Cluster) -> BTreeMap<String, shoal::shared::protocol::stats::WriteSheds>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // the leader's figures, if this cluster has any to read
    let Some(mut poller) = cluster.poller::<S>().await else {
        return BTreeMap::new();
    };
    let Ok(model) = poller.poll().await else {
        return BTreeMap::new();
    };
    // each live member that shed anything, under the name the stats view gives it
    let mut sheds = BTreeMap::new();
    for member in &model.view.members {
        let Some(stats) = crate::cluster::stats::live(member) else {
            continue;
        };
        if stats.write_sheds.is_zero() {
            continue;
        }
        let name = model
            .labels
            .get(&member.node)
            .cloned()
            .unwrap_or_else(|| member.node.to_string());
        sheds.insert(name, stats.write_sheds);
    }
    sheds
}

/// The members' write sheds as a line: each member's causes and counts, or that none were counted
///
/// # Arguments
///
/// * `sheds` - Each member's write sheds, by name
fn sheds_line(sheds: &BTreeMap<String, shoal::shared::protocol::stats::WriteSheds>) -> String {
    // nothing read, or nothing shed, says so
    if sheds.is_empty() {
        return "none that their figures counted".to_string();
    }
    sheds
        .iter()
        .map(|(member, figures)| {
            let causes: Vec<String> = figures
                .named()
                .into_iter()
                .map(|(cause, count)| format!("{cause} {count}"))
                .collect();
            format!("{member} {}", causes.join(", "))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// The plan of an arm's event: which node, which host, when
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `cluster` - The cluster
/// * `arm` - The arm
/// * `admin` - A client to ask the cluster who leads
async fn event_plan<S>(
    ctx: &Context,
    cluster: &Cluster,
    arm: &ArmPlan,
    admin: &Arc<Shoal<S>>,
) -> color_eyre::Result<EventPlan>
where
    S: QuerySupport + Send + Sync + 'static,
{
    let spec = &ctx.spec;
    let deployment = cluster
        .deployment()
        .ok_or_else(|| eyre!("an event needs an inventory"))?;
    let record = deployment.state.record()?;
    let measured = Duration::from_secs(spec.duration);
    let warmup = Duration::from_secs(spec.warmup);
    let at = warmup + measured.mul_f64(spec.event_at / 100.0);
    let restart_at = warmup + measured.mul_f64(spec.restart_at / 100.0);
    // the node: the one named, the leader, or the last deployed
    let node = match arm.event {
        EventKind::Rebalance
        | EventKind::Repair
        | EventKind::Backup
        | EventKind::DeepScrub
        | EventKind::Scan
        | EventKind::None => None,
        _ => {
            let victim = spec.victim.clone().unwrap_or_else(|| "last".to_string());
            let names = crate::deploy::ops::record_names(&record);
            let name = match victim.as_str() {
                "last" => record.nodes.keys().last().cloned(),
                "leader" => {
                    let model = crate::cluster::poll(admin).await.map_err(|error| eyre!(error))?;
                    model
                        .leader
                        .as_deref()
                        .and_then(|leader| leader.parse().ok().map(|id: uuid::Uuid| NodeId(id)))
                        .and_then(|id| names.get(&id).cloned())
                }
                named => Some(named.to_string()),
            };
            Some(name.ok_or_else(|| eyre!("no node is the event's victim {victim:?}"))?)
        }
    };
    let (node_id, target, addr) = match &node {
        Some(name) => {
            let found = record
                .nodes
                .get(name)
                .ok_or_else(|| eyre!("{name} is not a deployed node of the cluster"))?;
            // where it answers its clients, which a kill or stop dials once it is back
            let address: std::net::IpAddr = found.address.parse()?;
            let addr = crate::deploy::inventory::socket(address, deployment.inventory.ports.client);
            (Some(found.node.clone()), Some(found.target.clone()), Some(addr))
        }
        None => (None, None, None),
    };
    let table = spec
        .event_table
        .clone()
        .or_else(|| ctx.dataset.files.first().map(|file| file.table.to_string()));
    // the victim's pool devices as the inventory names them, the only paths a device's event empties
    let devices = node
        .as_deref()
        .and_then(|name| deployment.inventory.nodes.iter().find(|spec| spec.name == name))
        .map(|spec| {
            deployment
                .inventory
                .resolve_devices(spec)
                .iter()
                .map(|device| device.path.to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    // the victim's own unit, which is the cluster's unless it shares its machine
    let unit = node
        .as_deref()
        .map_or_else(|| deployment.inventory.unit_name(), |name| deployment.inventory.unit_name_of(name));
    Ok(EventPlan {
        kind: arm.event,
        node,
        node_id,
        target,
        addr,
        unit,
        table,
        devices,
        backup_dir: format!("{}/bench-backups", deployment.inventory.remote_dir()),
        at,
        restart_at,
        timeout: Duration::from_secs(spec.event_timeout),
        scan_streams: spec.scan_streams.first().copied(),
        seed: spec.seed,
        order_rows: spec.order_rows,
        repeat: spec.event_repeat,
    })
}

/// Make ready what an event arm needs before it starts: a spare joined, a wire version activated
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `cluster` - The cluster
/// * `arm` - The arm
/// * `admin` - A client of a member
async fn ready_event<S>(
    ctx: &Context,
    cluster: &Cluster,
    arm: &ArmPlan,
    admin: &Arc<Shoal<S>>,
) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let Some(deployment) = cluster.deployment() else {
        return Ok(());
    };
    // a move needs its spare in the cluster and empty, which a fresh bootstrap leaves out
    if arm.event.needs_spare() {
        let spare = ctx.spec.spare.clone().ok_or_else(|| eyre!("the event needs --spare"))?;
        if !deployment.state.record()?.nodes.contains_key(&spare) {
            wipe_guard(deployment)?;
            deployment.add::<S>(&spare, true, false).await?;
        }
    }
    // a backup needs every member on the wire version that carries it
    if arm.event == EventKind::Backup {
        let model = crate::cluster::poll(admin).await.map_err(|error| eyre!(error))?;
        if model.activated_wire < model.wire_range.1 {
            let line = format!("activate {}", model.wire_range.1);
            deployment.admin(admin, &line, Duration::from_secs(120)).await?;
        }
    }
    Ok(())
}

/// Get every object the spec's get buckets describe once through each member at `One`, before an
/// arm's clock starts, so every copy of every row is read since its node started, and put nothing
/// ([F171](../../../docs/src/features/bench-get-pass-and-event-repeat.md))
///
/// Each member is asked through a client pinned to it, one member after another, every get compared
/// with its bytes made again. What each answered is recorded and said; a get that finds nothing or
/// fails is counted, never an error, so a capture that put a tenth of a bucket still runs.
///
/// # Arguments
///
/// * `ctx` - The run
/// * `cluster` - The cluster whose members are asked
/// * `arm` - The arm the pass comes before
/// * `progress` - Where the phase and each member's line are said
///
/// # Errors
///
/// When a member does not answer its client.
async fn get_pass<S>(
    ctx: &Context,
    cluster: &Cluster,
    arm: &ArmPlan,
    progress: &Progress,
) -> color_eyre::Result<GetPass>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let spec = &ctx.spec;
    // a client pinned to each member, by the member's name
    let (names, clients): (Vec<String>, Vec<Arc<Shoal<S>>>) = cluster.pinned_members::<S>().await?.into_iter().unzip();
    // the gets in flight through a member at once: the most the spec's object concurrency names, or 64
    let concurrency = spec.concurrency.iter().copied().max().unwrap_or(64);
    // a driver that never preloads, over the dataset's descriptions
    let driver = ObjectDriver::new(clients, ctx.dataset.objects.clone(), ObjectPreload::Objects(1));
    let passes = driver
        .get_described(&spec.get_buckets, ReadLevel::One, concurrency, progress)
        .await;
    // what each member answered, said and kept by its name
    let mut members = BTreeMap::new();
    for (name, (facts, took)) in names.into_iter().zip(passes) {
        let gets = MemberGets::from_facts(facts, took);
        progress.log(format!(
            "got {} objects of {} through {name} at One in {:.1}s: {} not found, {} other bytes, failed {:?}",
            gets.gets,
            spec.get_buckets.join(", "),
            gets.secs,
            gets.missing,
            gets.mismatched,
            gets.failed
        ));
        members.insert(name, gets);
    }
    Ok(GetPass {
        before: arm.id.clone(),
        run: arm.run,
        buckets: spec.get_buckets.clone(),
        concurrency,
        members,
    })
}

/// Run one arm against the cluster, with its event and the nodes' figures beside it
///
/// # Arguments
///
/// * `ctx` - What was asked for
/// * `cluster` - The cluster
/// * `driver` - The main load's driver
/// * `paced_driver` - The paced stream's driver, over its one table, if the run has one
/// * `arm` - The arm
/// * `index` - Its place in the plan
/// * `restore` - Where changes to the hosts are recorded
/// * `progress` - Where what it is doing is sent
/// * `control` - What the run is told
/// * `told` - The warnings the run has given
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn run_arm<S>(
    ctx: &Context,
    cluster: &Cluster,
    driver: &Driver<S>,
    objects: Option<&ObjectDriver<Shoal<S>>>,
    paced_driver: Option<&Driver<S>>,
    arm: &ArmPlan,
    index: usize,
    restore: &Arc<Mutex<Restore>>,
    progress: &Progress,
    control: &tokio::sync::watch::Receiver<Control>,
    told: &Told,
) -> color_eyre::Result<RunResult>
where
    S: DatasetSupport + Send + Sync + 'static,
    S::QueryKinds: Send + Sync + Clone + 'static,
    <S::QueryKinds as Archive>::Archived: Send + Sync,
    S::ResponseKinds: Send + Sync,
    <S::ResponseKinds as Archive>::Archived: Send
        + Sync
        + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let spec = &ctx.spec;
    let warmup = Duration::from_secs(spec.warmup);
    let duration = Duration::from_secs(spec.duration);
    // a client of a member an event leaves up, for the figures and the event's admin operations,
    // as the admin whoever the driver connects as (F77)
    let admin = match cluster.deployment() {
        Some(deployment) => {
            let record = deployment.state.record()?;
            Some(deployment.any_member_as_admin::<S>(&record).await?)
        }
        None => None,
    };
    // a scan arm's or a scan event's driver: an admin client of every member (F115), reading the
    // copies the spec names (X38)
    let scans = if arm.scan.is_some() || arm.event == EventKind::Scan {
        // each declared table's placement values, which the preload wrote a row of, for an ordered arm (F168)
        let placements: BTreeMap<String, Arc<Vec<String>>> = driver
            .tables()
            .iter()
            .filter_map(|table| {
                let values = table.placements();
                (!values.is_empty()).then(|| (table.scan().table.clone(), Arc::new(values)))
            })
            .collect();
        let ordered = arm.scan.as_ref().is_some_and(|scan| scan.ordered)
            || (arm.event == EventKind::Scan
                && spec.event_table.as_deref().is_some_and(|table| placements.contains_key(table)));
        let scans = ScanDriver::new(cluster.admin_members::<S>().await?)
            .with_copies(spec.scan_copies)
            .with_placements(placements);
        let scans = match spec.scan_path {
            // a client's pages, a cluster's through a client routed by topology (F154), its rows handed
            // out or counted where they are (F156)
            ScanPath::Pages | ScanPath::Count => {
                scans.with_path(spec.scan_path, cluster.scan_client::<S>().await?)
            }
            // the admin walk: a member whose build would take a scan's pages as its drivers' is
            // refused (F116)
            ScanPath::Walk => {
                // no walk lists a bucket: a listing's pages go through a client routed by topology
                // whatever the path, and need no member to walk (F161)
                let lists = |name: &str| !S::table_names().contains(&name) && S::bucket_names().contains(&name);
                let listed = arm.scan.as_ref().is_some_and(|scan| scan.list)
                    || (arm.event == EventKind::Scan && spec.event_table.as_deref().is_some_and(lists));
                // nor reads a declared order: an ordered scan's pages go through a client too (F168)
                if listed || ordered {
                    scans.with_path(ScanPath::Walk, cluster.scan_client::<S>().await?)
                } else {
                    if let Some(why) = scans.refuses().await {
                        bail!("{} cannot scan: {why}", arm.id);
                    }
                    scans
                }
            }
        };
        Some(scans)
    } else {
        None
    };
    // the scan event's driver at the event's level and the arm's at its own, each its members' clients shared
    // ([F180](../../../docs/src/features/bench-latency-levels.md))
    let event_scans = scans.as_ref().map(|scans: &ScanDriver<S>| Arc::new(scans.at_level(spec.event_level)));
    let scans = scans.map(|scans| Arc::new(scans.at_level(arm.level)));
    // what the event needs, ready before the clock starts
    let plan = match (&admin, arm.event) {
        (_, EventKind::None) | (None, _) => None,
        (Some(admin), _) => {
            ready_event::<S>(ctx, cluster, arm, admin).await?;
            Some(event_plan::<S>(ctx, cluster, arm, admin).await?)
        }
    };
    // a kill or stop judges its node's catch-up against every member it leaves up, each read
    // through an admin client of its own, and dials the node itself once it is back (items 209
    // and 379)
    let returning = match (&plan, cluster.deployment()) {
        (Some(plan), Some(deployment)) if matches!(plan.kind, EventKind::Kill | EventKind::Stop) => {
            let victim = plan.node_id.as_deref().and_then(|id| uuid::Uuid::parse_str(id).ok()).map(NodeId);
            let others = cluster
                .admin_members::<S>()
                .await?
                .into_iter()
                .filter(|member| member.node != victim)
                .map(|member| member.client)
                .collect();
            Some(super::events::Returning {
                others,
                login: deployment.admin_login()?,
            })
        }
        _ => None,
    };
    // the main load: a table arm's picker over the tables, an object arm's buckets (F80), or a
    // scan arm's table (F115)
    let settings = match (&arm.object, &arm.scan) {
        (Some(_), _) | (_, Some(_)) => None,
        (None, None) => {
            let picker = Picker::new_with_kinds(
                &arm.workload,
                &driver.tables().iter().map(|table| table.scan()).collect::<Vec<_>>(),
                &spec.tables,
                spec.distribution,
                spec.read_keys,
                spec.seed,
                &format!("{}/{}", arm.id, arm.run),
                &driver.kind_names(),
            )
            .map_err(|error| eyre!(error))?;
            Some(ArmSettings {
                bundle: arm.bundle,
                in_flight: arm.in_flight,
                warmup,
                duration,
                on_exhaust: spec.on_exhaust,
                retries: spec.retries,
                picker,
                inserts: arm.workload.inserts(),
                // an arm offered at a rate sends on its schedule, a closed loop's as answers come (F170)
                pace: arm.rate,
                // and at its level, if it names one (F180)
                latency: arm.level,
            })
        }
    };
    let object_load = match (&arm.object, objects) {
        (Some(object), Some(objects)) => Some((object, objects)),
        (Some(_), None) => {
            bail!("{} is an object arm and the dataset describes no bucket", arm.id);
        }
        (None, _) => None,
    };
    // the paced stream: one query a bundle at its rate, starting its pool over rather than
    // ending the arm, on a picker of its own (F72)
    let paced = match (paced_driver, &spec.paced) {
        (Some(paced_driver), Some(paced)) => {
            let picker = Picker::new_with_kinds(
                &paced.workload,
                &paced_driver.tables().iter().map(|table| table.scan()).collect::<Vec<_>>(),
                &BTreeMap::new(),
                spec.distribution,
                spec.read_keys,
                spec.seed,
                &format!("{}/{}/paced", arm.id, arm.run),
                &[],
            )
            .map_err(|error| eyre!("the paced stream: {error}"))?;
            let paced_settings = ArmSettings {
                bundle: 1,
                in_flight: paced.in_flight(),
                warmup,
                duration,
                on_exhaust: OnExhaust::Wrap,
                retries: spec.retries,
                picker,
                inserts: paced.workload.inserts(),
                pace: Some(paced.per_sec),
                // at its own level, apart from the main load's (F180)
                latency: paced.level,
            };
            Some((paced_driver, paced, paced_settings))
        }
        _ => None,
    };
    // every host's devices, read before the clock starts so the read is no part of the arm (F71),
    // with the node program's cpu and memory beside them (F94), the caches dropped first and a root
    // too full refused when asked
    let hosts = cluster.deployment().map(|deployment| {
        let program = deployment.server_name().ok();
        let mut hosts = devices::host_roots(&deployment.inventory);
        for host in &mut hosts {
            host.processes.extend(program.clone());
        }
        hosts
    });
    let devices_before = super::between::before_run(hosts.as_deref(), spec, ctx.args.max_used).await?;
    // and every member's strong reads and rounds so far, read as the devices are (F99)
    let round_members = match cluster.deployment() {
        Some(deployment) => super::rounds::members::<S>(deployment).await,
        None => Vec::new(),
    };
    let rounds_before = super::rounds::read(&round_members).await;
    progress.send(BenchEvent::ArmStarted {
        index,
        arm: arm.clone(),
        warmup: spec.warmup,
        duration: spec.duration,
    });
    let started_at = rfc3339(SystemTime::now());
    let clock = ArmClock::start(warmup + duration);
    // an abort stops the arm where it is
    let watcher = {
        let clock = clock.clone();
        let mut control = control.clone();
        tokio::spawn(async move {
            while control.changed().await.is_ok() {
                if *control.borrow() == Control::Abort {
                    clock.stop("aborted");
                    return;
                }
            }
        })
    };
    // the nodes' own figures, every two seconds, beside the arm
    let sampling = Arc::new(AtomicBool::new(true));
    let stopped = Arc::new(tokio::sync::Notify::new());
    let sampler = cluster.poller::<S>().await.map(|mut poller| {
        let clock = clock.clone();
        let sampling = sampling.clone();
        let stopped = stopped.clone();
        let progress = progress.clone();
        let told = told.clone();
        tokio::spawn(async move {
            let mut sampled = Sampled::default();
            while sampling.load(Ordering::Relaxed) {
                match poller.poll().await {
                    Ok(model) => {
                        let (sample, unfigured) = server_sample(&model, clock.elapsed_ms());
                        sampled.samples.push(sample);
                        // a member on a build without query figures is said once, by name
                        if !unfigured.is_empty() {
                            let names = unfigured.join(", ");
                            told.once(&progress, &format!("unfigured {names}"), unfigured_line(&names));
                            sampled.unfigured.extend(unfigured);
                        }
                    }
                    Err(error) => {
                        // a read that never answers leaves the capture's server series empty
                        if sampled.samples.is_empty() {
                            told.once(&progress, "unread", unread_line(&error));
                            sampled.unread = Some(error);
                        }
                    }
                }
                // the wait ends early when the arm does, so no arm waits out a sampler's sleep
                tokio::select! {
                    () = tokio::time::sleep(SERVER_EVERY) => (),
                    () = stopped.notified() => (),
                }
            }
            // a read that answered later in the arm was not a refusal of the whole arm
            if !sampled.samples.is_empty() {
                sampled.unread = None;
            }
            sampled
        })
    });
    // the event, on the arm's clock
    let event = match (plan, &admin) {
        (Some(plan), Some(admin)) => Some(tokio::spawn(super::events::run::<S>(
            plan,
            admin.clone(),
            event_scans.clone(),
            returning,
            clock.clone(),
            restore.clone(),
            progress.clone(),
        ))),
        _ => None,
    };
    progress.send(BenchEvent::Phase(if spec.warmup > 0 { Phase::Warmup } else { Phase::Measure }));
    // the main load and the paced stream on the one clock, the paced one's seconds kept off the
    // screen, so whatever ends the arm ends both
    let quiet = Progress::none();
    let main = async {
        match (&settings, object_load) {
            (Some(settings), _) => driver.run_arm(settings, clock.clone(), progress).await,
            (None, Some((object, objects))) => {
                objects
                    .run_arm(
                        object,
                        warmup,
                        duration,
                        spec.seed,
                        &format!("{}/{}", arm.id, arm.run),
                        clock.clone(),
                        progress,
                        // at its level, if it names one (F180)
                        arm.level,
                    )
                    .await
            }
            (None, None) => {
                let (Some(scan), Some(scans)) = (&arm.scan, &scans) else {
                    unreachable!("an arm is a table arm, an object arm or a scan arm");
                };
                scans
                    .run_arm(
                        scan,
                        warmup,
                        duration,
                        spec.seed,
                        &format!("{}/{}", arm.id, arm.run),
                        clock.clone(),
                        progress,
                    )
                    .await
            }
        }
    };
    let (mut outcome, paced_outcome) = tokio::join!(main, async {
        match &paced {
            Some((paced_driver, _, paced_settings)) => {
                Some(paced_driver.run_arm(paced_settings, clock.clone(), &quiet).await)
            }
            None => None,
        }
    });
    // the event is waited for, so a node it took down is back before anything else happens
    let mut event_run = match event {
        Some(handle) => Some(handle.await.unwrap_or_else(|error| EventRun {
            outcome: format!("failed: the event panicked: {error}"),
            ..EventRun::default()
        })),
        None => None,
    };
    // a scan event's pages join the arm's seconds, on the one clock, before they are cut (F115)
    if let Some(run) = event_run.as_mut() {
        for (at, window) in std::mem::take(&mut run.seconds).into_iter().enumerate() {
            while outcome.seconds.len() <= at {
                outcome.seconds.push(Window::default());
            }
            outcome.seconds[at].add(&window);
        }
    }
    sampling.store(false, Ordering::Relaxed);
    stopped.notify_one();
    let sampled = match sampler {
        Some(handle) => handle.await.unwrap_or_default(),
        None => Sampled {
            unread: Some("no member answered to be read".to_string()),
            ..Sampled::default()
        },
    };
    watcher.abort();
    // every host's devices again, once the last answer is in and before the read back, which
    // would count as reads the arm never made
    let devices_after = read_devices(hosts.as_deref()).await;
    let rounds_after = super::rounds::read(&round_members).await;
    let (devices, devices_unread) = match (devices_before, devices_after) {
        (Ok(before), Ok(after)) => (devices::deltas(hosts.as_deref().unwrap_or_default(), &before, &after), None),
        (Err(error), _) | (_, Err(error)) => {
            told.once(progress, "devices", devices_unread_line(&error));
            (Vec::new(), Some(error))
        }
    };
    // every acknowledged insert read back, or every acknowledged object, byte for byte (F80); with
    // objects deleted between arms, a sample of what this one put, then all of it deleted (F94)
    let mut cleanup = None;
    let verify = match (&arm.object, object_load) {
        (Some(object), Some((_, objects))) if spec.between_arms == BetweenArms::Delete && arm.event == EventKind::None => {
            let (verify, cleaned) =
                super::between::after_object_arm(objects, object, spec, ctx.args.settle.as_deref(), progress).await;
            cleanup = Some(cleaned);
            verify
        }
        (Some(object), Some((_, objects))) if object.mix.writes() && spec.verify_acks => {
            Some(objects.verify(object.concurrency.max(8), progress).await)
        }
        (Some(_), _) => None,
        (None, _) if arm.workload.inserts() && spec.verify_acks => {
            progress.send(BenchEvent::Phase(Phase::Verify));
            let bundle = arm.bundle.max(64);
            Some(driver.verify(bundle, bundle * 4, progress).await)
        }
        (None, _) => None,
    };
    if let Some(verify) = &verify {
        let what = if arm.object.is_some() { "objects" } else { "inserts" };
        if verify.lost > 0 {
            progress.log(format!("{} run {}: {} acknowledged {what} were lost", arm.id, arm.run, verify.lost));
        }
        if verify.misread > 0 {
            progress.log(format!(
                "{} run {}: {} acknowledged objects read back other bytes than were put",
                arm.id, arm.run, verify.misread
            ));
        }
    }
    // and the paced stream's, which it made on a table of its own
    let paced = match (paced, paced_outcome) {
        (Some((paced_driver, paced, _)), Some(paced_outcome)) => {
            let verify = if paced.workload.inserts() && spec.verify_acks {
                Some(paced_driver.verify(64, 256, &Progress::none()).await)
            } else {
                None
            };
            if let Some(lost) = verify.as_ref().map(|verify| verify.lost).filter(|lost| *lost > 0) {
                progress.log(format!(
                    "{} run {}: {lost} of the paced stream's acknowledged inserts were lost",
                    arm.id, arm.run
                ));
            }
            Some(paced_result(spec, paced, paced_outcome, verify))
        }
        _ => None,
    };
    // and every slice let go of what the arm's writes staged (F86)
    let staged_left = match &arm.object {
        Some(object) if object.mix.writes() => staged_left::<S>(cluster).await,
        _ => None,
    };
    if let Some(bytes) = staged_left.filter(|bytes| *bytes > 0) {
        progress.log(format!("{} run {}: {bytes} bytes were left staged a minute after its last answer", arm.id, arm.run));
    }
    let mut run = result(spec, arm, index, started_at, outcome, event_run, verify, sampled, progress);
    run.devices = devices;
    run.devices_unread = devices_unread;
    run.paced = paced;
    run.staged_left = staged_left;
    run.cleanup = cleanup;
    run.rounds = super::rounds::deltas(&rounds_before, &rounds_after);
    // a put past its description's last object put an object twice, which the run says (F94)
    if let Some((_, objects)) = object_load {
        run.wrapped |= objects.took_wrap();
    }
    Ok(run)
}

/// Why the scan event's level is refused, if it is: the admin walk would read its table, and no walk is a client's
/// request to name a level; a listing's or an ordered scan's pages go through a client whatever the path
/// ([F180](../../../docs/src/features/bench-latency-levels.md),
/// [Resolved #536](../../../docs/src/appendix/resolved/m40-review-edges.md))
///
/// # Arguments
///
/// * `path` - The path the spec scans by
/// * `level` - The event's level
/// * `listed` - Whether the event lists a bucket
/// * `ordered` - Whether the event's table declares an order its preload writes rows of
fn walked_event_level(path: ScanPath, level: shoal::client::LatencyLevel, listed: bool, ordered: bool) -> Option<String> {
    // only a table the walk reads goes without the level
    (path == ScanPath::Walk && !listed && !ordered).then(|| {
        format!(
            "--event-level {} names a level for the scan event, whose table the admin walk (--scan-path walk) reads \
             and no client request names; scan through client pages (--scan-path pages)",
            level.name()
        )
    })
}

/// Whether a table is the one the run's paced stream drives, which the main load leaves alone
///
/// # Arguments
///
/// * `spec` - The spec
/// * `scan` - What the table's scan found
fn is_paced(spec: &BenchSpec, scan: &TableScan) -> bool {
    spec.paced.as_ref().is_some_and(|paced| paced.table == scan.table)
}

/// Read every host's devices, or say why they cannot be
///
/// # Arguments
///
/// * `hosts` - The hosts of the inventory, or none for a node started by hand
async fn read_devices(hosts: Option<&[HostRoots]>) -> Result<Vec<Snapshot>, String> {
    // a node started by hand comes with no inventory, so no host to read
    match hosts {
        Some(hosts) => devices::read_all(hosts).await,
        None => Err("--addr drives a node with no inventory, so no host's devices can be read".to_string()),
    }
}

/// The warning for a run whose hosts' devices could not be read
///
/// # Arguments
///
/// * `error` - Why
pub(super) fn devices_unread_line(error: &str) -> String {
    format!("the hosts' devices could not be read ({error}), so this capture has no device counters")
}

/// What the paced stream did over an arm, cut into windows as the main load's are
///
/// # Arguments
///
/// * `spec` - The spec
/// * `paced` - The paced stream as it was asked for
/// * `outcome` - What its driver recorded
/// * `verify` - The read back of its inserts
fn paced_result(spec: &BenchSpec, paced: &Paced, outcome: ArmOutcome, verify: Option<VerifyFacts>) -> PacedResult {
    // its windows, on the arm's clock, which it shares with the main load
    let (measured, warmup, series) = cut(spec, &outcome);
    let feed = outcome
        .feeds
        .into_iter()
        .next()
        .map(|(_, facts)| facts)
        .filter(|_| paced.workload.inserts());
    PacedResult {
        table: paced.table.clone(),
        workload: paced.workload.name.clone(),
        per_sec: paced.per_sec,
        measured,
        warmup,
        series,
        feed,
        verify,
    }
}

/// An arm's seconds cut into its measured and warmup windows, and each second as a sample
///
/// # Arguments
///
/// * `spec` - The spec
/// * `outcome` - What a driver recorded over the arm
pub(super) fn cut(spec: &BenchSpec, outcome: &ArmOutcome) -> (WindowSummary, WindowSummary, Vec<SecondSample>) {
    let warm = spec.warmup as usize;
    let seconds = &outcome.seconds;
    // the measured time: to the deadline, which an event may have moved past the arm's time,
    // or to where the arm ended early
    let due = outcome.deadline.as_secs_f64() - spec.warmup as f64;
    let measured_secs = match &outcome.ended_early {
        Some(ended) => (ended.at_secs - spec.warmup as f64).clamp(0.001, due.max(0.001)),
        None => due.max(0.001),
    };
    let measured = Window::sum(seconds.iter().skip(warm)).summary(Duration::from_secs_f64(measured_secs));
    let warmup = Window::sum(seconds.iter().take(warm)).summary(Duration::from_secs(spec.warmup.max(1)));
    let end = outcome.deadline.as_secs() as usize;
    let series = seconds
        .iter()
        .enumerate()
        .map(|(at, window)| SecondSample {
            at: at as u64,
            phase: if at < warm {
                SecondPhase::Warmup
            } else if at < end {
                SecondPhase::Measure
            } else {
                SecondPhase::Drain
            },
            summary: window.summary(Duration::from_secs(1)),
            driver_cpu_pct: outcome.cpu.get(at).copied().unwrap_or_default(),
        })
        .collect();
    (measured, warmup, series)
}

/// Make the run's record of an arm from what it did
///
/// # Arguments
///
/// * `spec` - The spec
/// * `arm` - The arm
/// * `index` - Its place in the plan
/// * `started_at` - When it started
/// * `outcome` - What the driver recorded
/// * `event_run` - What its event did
/// * `verify` - The read back of its inserts
/// * `sampled` - The nodes' own figures
/// * `progress` - How many events the screen dropped
#[allow(clippy::too_many_arguments)]
pub(super) fn result(
    spec: &BenchSpec,
    arm: &ArmPlan,
    index: usize,
    started_at: String,
    outcome: ArmOutcome,
    event_run: Option<EventRun>,
    verify: Option<shoal_loadgen::results::VerifyFacts>,
    sampled: Sampled,
    progress: &Progress,
) -> RunResult {
    // the main load's windows, cut the way the paced stream's are
    let warm = spec.warmup as usize;
    let (measured, warmup, series) = cut(spec, &outcome);
    let event = event_run.map(|run| event_facts(arm, &outcome.seconds, warm, run));
    let feeds: BTreeMap<_, _> = outcome.feeds.into_iter().collect();
    let wrapped = feeds.values().any(|facts| facts.wrapped_at.is_some());
    RunResult {
        run: arm.run,
        order: index,
        started_at,
        measured,
        warmup,
        series,
        ended_early: outcome.ended_early,
        feeds,
        wrapped,
        verify,
        event,
        server_series: sampled.samples,
        unfigured: sampled.unfigured.into_iter().collect(),
        figures_unread: sampled.unread,
        driver_cpu_peak_pct: outcome.cpu.iter().copied().fold(0.0, f64::max),
        progress_dropped: progress.dropped(),
        devices: Vec::new(),
        devices_unread: None,
        paced: None,
        staged_left: None,
        cleanup: None,
        totals: None,
        rounds: BTreeMap::new(),
    }
}

/// Cut an event arm's seconds at its marks into the windows it is read in
///
/// # Arguments
///
/// * `arm` - The arm
/// * `seconds` - Its seconds
/// * `from` - Its first measured second
/// * `run` - What its event did
fn event_facts(arm: &ArmPlan, seconds: &[Window], from: usize, run: EventRun) -> EventFacts {
    // a fault is cut where the client felt it, anything else at its own marks; an object arm's
    // operations are kinds of their own (put, get, stat), counted beside reads and inserts (F88)
    let ok: Vec<u64> = seconds
        .iter()
        .map(|second| {
            second.read.latency.len()
                + second.insert.latency.len()
                + second.kinds.values().map(|kind| kind.latency.len()).sum::<u64>()
        })
        .collect();
    let failed: Vec<u64> = seconds
        .iter()
        .map(|second| {
            second.read.failed() + second.insert.failed() + second.kinds.values().map(KindWindow::failed).sum::<u64>()
        })
        .collect();
    let first = |kind: &str| run.marks.iter().find(|mark| mark.kind == kind).map(Mark::second);
    let cut: Option<Cut> = match arm.event {
        EventKind::Kill | EventKind::Stop | EventKind::Remove => {
            first("kill").or_else(|| first("stop")).map(|mark| cut_fault(&ok, &failed, from, mark))
        }
        _ => first("requested").map(|requested| {
            cut_background(seconds.len(), from, requested, first("done").or_else(|| first("failed")))
        }),
    };
    let mut facts = EventFacts {
        kind: arm.event,
        target: run.marks.iter().find_map(|mark| mark.note.clone()).filter(|_| arm.event.disrupts()),
        marks: run.marks,
        outcome: run.outcome,
        catchup: run.catchup,
        ..EventFacts::default()
    };
    if let Some(cut) = cut {
        let window = |range: std::ops::Range<usize>| -> WindowSummary {
            let secs = range.len().max(1) as u64;
            Window::sum(seconds.get(range).unwrap_or_default()).summary(Duration::from_secs(secs))
        };
        let before = window(cut.before.clone());
        let during = window(cut.during.clone());
        // the kind the event hurt most: a slow insert must not hide reads that slowed more, and an
        // object arm's kinds are judged the same way
        facts.p99_ratio_permille = [
            (before.read.latency.p99_ms, during.read.latency.p99_ms),
            (before.insert.latency.p99_ms, during.insert.latency.p99_ms),
        ]
        .into_iter()
        .chain(before.kinds.iter().filter_map(|(name, kind)| {
            during.kinds.get(name).map(|later| (kind.latency.p99_ms, later.latency.p99_ms))
        }))
        .filter_map(|(before, during)| p99_ratio_permille(before, during))
        .max();
        facts.windows.insert("before".to_string(), before);
        facts.windows.insert("during".to_string(), during);
        facts.windows.insert("after".to_string(), window(cut.after.clone()));
        facts.failure_at = cut.failure;
        facts.recovery_at = cut.recovery;
    }
    facts
}

/// How many rows the preload sends in a bundle
///
/// The run's largest bundle, or `PRELOAD_BUNDLE` where that is larger and a frame carries it. The
/// run's own bundles were judged against the frame before the cluster existed, so only the floor
/// is cut here. Until item 210 it was not, and rows of a mebibyte were preloaded in bundles no
/// node accepts.
///
/// # Arguments
///
/// * `bundles` - The bundles the run measures at
/// * `widest_row` - The largest mean row of any table's file, in bytes
fn preload_bundle(bundles: &[usize], widest_row: u64) -> usize {
    // how many of the widest rows a frame carries, with the headroom a run's bundles are given
    let fits = (MAX_FRAME_BYTES / (widest_row.max(1) * FRAME_HEADROOM)).max(1);
    // the floor, cut to what fits
    let floor = PRELOAD_BUNDLE.min(usize::try_from(fits).unwrap_or(usize::MAX));
    // the run's largest bundle already passed the frame check, so it is never cut
    bundles.iter().copied().max().unwrap_or(1).max(floor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::serde_json::json;

    /// The scan event's level through the admin walk is refused only where the walk reads its table: a listing and an
    /// ordered scan go through a client whatever the path, and client pages always do
    /// ([Resolved #536](../../../docs/src/appendix/resolved/m40-review-edges.md))
    #[test]
    fn a_scan_events_level_is_refused_only_where_the_walk_reads_its_table() {
        let level = shoal::client::LatencyLevel::Standard;
        // a table the walk reads
        let refused = walked_event_level(ScanPath::Walk, level, false, false).expect("a walked table's level was taken");
        assert!(refused.contains("--event-level standard") && !refused.contains("  "), "{refused}");
        // a listing, an ordered scan, or any table through client pages
        assert_eq!(walked_event_level(ScanPath::Walk, level, true, false), None);
        assert_eq!(walked_event_level(ScanPath::Walk, level, false, true), None);
        assert_eq!(walked_event_level(ScanPath::Pages, level, false, false), None);
    }

    /// An answer from two current members, one on a build with query figures and one without
    fn answer() -> crate::cluster::stats::StatsModel {
        let a = "aaaaaaaa-1111-1111-1111-111111111111";
        let b = "bbbbbbbb-2222-2222-2222-222222222222";
        let view = shoal::serde_json::from_value(json!({
            "source": "leader", "answered_by": a, "leader": a, "version": 9,
            "members": [
                { "node": a, "state": "up", "report_age_ms": 500, "stats": {
                    "node": a, "at_ms": 1000, "hostname": "hyperion",
                    "queries": { "sampled_every": 1, "p99_ms": 2.5, "ops": [
                        { "op": "get", "rate": { "r10s": 300.0 } },
                        { "op": "insert", "rate": { "r10s": 100.0 } }
                    ] }
                } },
                { "node": b, "state": "up", "report_age_ms": 500, "stats": {
                    "node": b, "at_ms": 1000, "hostname": "titan"
                } }
            ]
        }))
        .expect("an answer decodes");
        crate::cluster::stats::StatsModel::new(view, None)
    }

    /// A scan event's arm is cut from the scan's asking to its last page, and the scan's own pages
    /// never enter the foreground's p99 ratio
    ///
    /// W12's `a_scan_event_is_cut_at_its_marks` ([F115](../../../docs/src/features/bench-scans.md)):
    /// the scan's pages are a kind of their own only during it, so the ratio is the reads' alone.
    #[test]
    fn a_scan_event_is_cut_at_its_marks() {
        use shoal_loadgen::window::{OpKind, Outcome, PageFigures};
        let spec = BenchSpec {
            dataset: "data".into(),
            workloads: vec!["read100".parse().unwrap()],
            bundles: vec![1],
            events: vec![EventKind::Scan],
            runs: 1,
            ..BenchSpec::default()
        };
        let arm = spec.arms().into_iter().find(|arm| arm.event == EventKind::Scan).expect("a scan arm");
        assert_eq!(arm.id.0, "read100/b1/scan");
        // reads every second, 2 ms before and after the scan and 3 ms while it runs
        let mut seconds: Vec<Window> = (0..20).map(|_| Window::default()).collect();
        for (at, second) in seconds.iter_mut().enumerate() {
            let millis = if (8..14).contains(&at) { 3 } else { 2 };
            for _ in 0..100 {
                second.record(&OpKind::Read, Outcome::Ok(Duration::from_millis(millis)));
            }
        }
        // and the scan's pages, slow and only during it, as their own kind
        let scan = OpKind::Supplied(Arc::from("scan"));
        for second in &mut seconds[8..14] {
            second.record(&scan, Outcome::Ok(Duration::from_millis(50)));
            let page = PageFigures {
                partitions: 10,
                ..PageFigures::default()
            };
            second.scan_mut().page("titan", &page);
        }
        let mark = |kind: &str, at_ms| Mark {
            kind: kind.to_string(),
            at_ms,
            note: None,
        };
        let run = EventRun {
            marks: vec![mark("requested", 8_000), mark("done", 13_500)],
            outcome: "finished".to_string(),
            ..EventRun::default()
        };
        let facts = event_facts(&arm, &seconds, 2, run);
        // cut at its marks: before from the warmup's end, during to the second after the last page
        assert_eq!(facts.kind, EventKind::Scan);
        assert_eq!(facts.windows["before"].secs, 6.0);
        assert_eq!(facts.windows["during"].secs, 6.0);
        assert_eq!(facts.windows["after"].secs, 6.0);
        assert!(facts.windows["before"].scan.is_none());
        assert_eq!(facts.windows["during"].scan.as_ref().map(|scan| scan.partitions), Some(60));
        // the reads' 3 ms over 2, to the histograms' figures, never the scan's 50 ms pages
        let ratio = facts.p99_ratio_permille.expect("the reads have a ratio");
        assert!((1490..=1510).contains(&ratio), "{ratio}");
        // and a scan takes no node down, so it names no target
        assert!(facts.target.is_none());
    }

    /// A sample sums the members' answers by kind and names the member whose build has no
    /// query figures, which is what an attached cluster on a build from before F65 looks like
    #[test]
    fn a_sample_names_the_members_without_figures() {
        let (sample, unfigured) = server_sample(&answer(), 2000);
        assert_eq!(sample.at_ms, 2000);
        assert_eq!(sample.answers_per_sec.get("get"), Some(&300.0));
        assert_eq!(sample.answers_per_sec.get("insert"), Some(&100.0));
        assert_eq!(sample.p99_ms, Some(2.5));
        assert_eq!(unfigured, vec!["titan".to_string()]);
    }

    /// A preload's members' sheds read as each member's causes and counts, and none read says so
    /// ([item 357](../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
    #[test]
    fn a_preloads_sheds_name_each_member_and_cause() {
        use shoal::shared::protocol::stats::{WriteShedCause, WriteSheds};
        let mut titan = WriteSheds::default();
        titan.count(WriteShedCause::Gate);
        titan.count(WriteShedCause::Gate);
        titan.count(WriteShedCause::ForwardQueue);
        let mut europa = WriteSheds::default();
        europa.count(WriteShedCause::PendingBytes);
        let sheds = BTreeMap::from([("titan".to_string(), titan), ("europa".to_string(), europa)]);
        assert_eq!(sheds_line(&sheds), "europa pending_bytes 1; titan gate 2, forward_queue 1");
        assert_eq!(sheds_line(&BTreeMap::new()), "none that their figures counted");
    }

    /// A warning is logged once however many arms meet it, and the line names the members
    #[test]
    fn a_warning_is_given_once() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let progress = Progress::new(tx);
        let told = Told::default();
        for _ in 0..3 {
            told.once(&progress, "unfigured titan", unfigured_line("titan"));
        }
        told.once(&progress, "unread", unread_line("stats: NotClustered"));
        let mut lines = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if let BenchEvent::Log(line) = event {
                lines.push(line);
            }
        }
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].starts_with("no query figures from titan: a build from before F65"), "{lines:?}");
        assert!(lines[1].contains("(stats: NotClustered)"), "{lines:?}");
    }

    /// The preload's bundle is cut to what a frame carries, and never below the run's own (item 210)
    #[test]
    fn the_preload_bundle_fits_the_frame() {
        // narrow rows keep the floor, or the run's own bundle where that is larger
        assert_eq!(preload_bundle(&[1, 8], 1024), PRELOAD_BUNDLE);
        assert_eq!(preload_bundle(&[128], 1024), 128);
        // rows of 1.1 MiB fit fourteen to a frame with room to spare, not sixty four
        assert_eq!(preload_bundle(&[1], 1_153_434), 14);
        // a row too wide for even one with room to spare still loads, one at a time
        assert_eq!(preload_bundle(&[1], 32 << 20), 1);
        // an empty file, or a run with no bundles, keeps the floor
        assert_eq!(preload_bundle(&[], 0), PRELOAD_BUNDLE);
    }
}
