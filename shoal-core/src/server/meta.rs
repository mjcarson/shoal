//! The identity of a Shoal storage directory
//!
//! A partition is owned by the shard its tablet is assigned to, and that assignment comes
//! from the shard count. A shard also stores its data under its own name, so a directory
//! written by one shard count and read back under another looks for every partition in
//! the wrong place and finds nothing. Nothing about the data on disk says what count wrote
//! it, so this records it.
//!
//! Since [F37](../../../docs/src/features/node-identity-control-plane.md) it records who the
//! directory *is* as well as how it is laid out: the [`NodeId`] minted the first time the
//! directory was claimed, the [`ClusterId`] it was bootstrapped into if it was, the version of
//! the shard layout the data is under, and the last topology version the node observed. That is
//! format 2. A format 1 marker - the shape before any of that existed - is refused rather than
//! upgraded, with an error naming the format; ~~[C1](../../../docs/src/distributed/node-identity.md)
//! permits that for a development build and M10 owns the real path~~ since
//! [F48](../../../docs/src/features/rolling-compatibility.md) that is the supported answer,
//! not a gap: a marker format is never migrated in place, and a directory in a format this
//! build does not read is served by the build that wrote it or its data brought over into a
//! new directory by a restore of a backup or of an export. ~~There is deliberately no migration of the shard count either. This
//! turns a silent loss into a refusal to start; moving data between shard counts needs tablet
//! migration, which does not exist yet.~~ The shard count moves since F47; see below.
//!
//! Since [F39](../../../docs/src/features/membership.md) it is format 3: the same fields plus
//! the `mode` the directory was claimed in - standalone, a cluster member, or a joiner that has
//! not been admitted yet - and an `incarnation` that counts the starts of this directory. The
//! mode is what tells a joiner's directory before admission (a node id and no cluster) apart
//! from a standalone one, which format 2 could not; the incarnation is what fences two
//! processes running one copy of a directory on two machines, which the lock cannot see
//! ([C1](../../../docs/src/distributed/node-identity.md), Q11). A format 2 marker is read as
//! format 3 with its mode inferred from whether it names a cluster and its incarnation at zero,
//! and the first rewrite writes it as 3; nothing about it has to be invented, which is why this
//! is an upgrade where format 1 was a refusal.
//!
//! Since [F47](../../../docs/src/features/local-rehome.md) the shard count is two numbers. ~~A
//! directory reopened with a different `resources.cores` is refused (`ShardCountMismatch`)~~
//! `shards` is the count the directory was laid out as - on a cluster node the *slots*, the
//! shard every peer records for this node and every identity was minted from - and `physical`
//! is how many executors the files are laid out on now. A reopen at another core count is a
//! *pending rehome*, not a refusal: the claim reports it and the pool moves the files before a
//! shard starts ([`super::rehome`]). What is still refused by name is a change to the slots
//! (`SlotsFixed`), more cores than slots on a cluster node (`CoresExceedSlots`), and a start
//! under a third count while a rehome to a second is on disk (`RehomeInProgress`). The marker
//! stays at format 3: `physical` is optional and absent means `shards`, which is what every
//! marker written before this meant.
//!
//! **Four fields are ever rewritten in place: `topology`, `incarnation`, `physical` - by the
//! rehome's finalize - and, once, for a joiner, `cluster`.** The identities, the shard count and
//! the layout are written once, at the claim, and never again; a joiner's cluster is filled in
//! exactly once, when the cluster it dialled proves its identity, and `mode` moves from joining
//! to cluster with it. Every write of the file - the claim, each start's incarnation bump, each
//! topology observation, the adoption and the finalize - goes through the same temp file, fsync,
//! rename and directory fsync, so a crash at any point leaves either the old marker or the new
//! one and never a torn one.
//!
//! Since [item 503](../../../docs/src/appendix/resolved/standalone-table-fingerprints.md) a
//! standalone node's marker records the row type each of its persistent tables was written as:
//! `tables`, each table's own fingerprint by its name, the one a cluster commits and judges a
//! member's build by ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)). A
//! standalone node commits no schema, and since O225 a walk trusts a verified checksum without
//! validating its record, so a build whose row changed would read the old archives as the new
//! type. The record's rules: a served table recorded at another fingerprint refuses the start
//! and an export, every such table named (`TableRowChanged`); a served table never recorded is
//! added at the build's; a recorded table the build does not serve is kept, so a build that
//! brings it back at another shape is refused; and a marker with no record, any directory from
//! before the item, adopts the first build's. It is judged before any table's file is opened,
//! written to the primary root alone, as `consumers` is, and never rewritten except to add a
//! table. The format stays 3.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write as _;
use std::os::fd::AsRawFd as _;
use std::path::{Path, PathBuf};
use tracing::{event, instrument, Level};

use super::errors::ShoalError;
use super::ServerError;
use crate::shared::devices::DeviceId;
use crate::shared::identity::{ClusterId, NodeId};
use crate::shared::pools::{ConsumerKind, ObjectPolicy, PoolWrites, PoolsConf};

/// The version of this metadata file's own format
///
/// Bumped from 1 when the identities, the layout and the topology version were added, since a
/// reader of format 1 has no idea what those fields mean and a reader of format 2 cannot invent
/// a node id for a directory that has none. Bumped from 2 when the mode and the incarnation
/// were added; a format 2 marker is read as 3, since both can be inferred rather than invented.
pub const META_FORMAT: u32 = 3;

/// The format a joiner's mode and the incarnation were added in
const FORMAT_WITH_MODE: u32 = 3;

/// The formats this build can read
///
/// Format 2 is read and upgraded on its first rewrite; format 3 is what this build writes. The
/// refusal of any other names this list, so an operator holding a marker from another build is
/// told what this one understands rather than only what it does not.
pub const SUPPORTED_FORMATS: &[u32] = &[2, META_FORMAT];

/// The version of the shard layout a standalone node's data is under
///
/// Layout 1 is the `tablet % shard_count` ring [`super::ring::Ring::new`] builds and the per
/// shard directories under it, each table with an intent log of its own. ~~A rehome that changed
/// how tablets map to shards would be layout 2~~ Layout 2 is a cluster node's
/// ([`CLUSTER_LAYOUT`]), and a marker naming a layout this build does not lay data out in is
/// refused the same way a format is. A rehome ([F47](../../../docs/src/features/local-rehome.md))
/// does not bump the layout: the files are the same files on more or fewer executors, and which
/// executor owns a tablet is the hosting table's to say ([`super::hosting::Hosting`]), not the
/// layout's.
pub const SHARD_LAYOUT: u32 = 1;

/// The version of the shard layout a cluster node's data is under
///
/// The same archives, with the per table intent logs replaced by one shared WAL per shard under
/// `wal/` that every tablet group's log lives in ([F40](../../../docs/src/features/replication.md)).
/// A cluster directory written at layout 1 - by a build before F40 - is refused, since its
/// intent logs would be replayed by nothing; there is no migration tool, which is the same
/// policy a format 1 marker met at M1.
pub const CLUSTER_LAYOUT: u32 = 2;

/// The layout a node lays data out in, by what it is
///
/// # Arguments
///
/// * `intent` - Whether the node is standalone or a cluster member
#[must_use]
pub const fn layout_for(intent: ClusterIntent) -> u32 {
    match intent {
        ClusterIntent::Standalone => SHARD_LAYOUT,
        ClusterIntent::Bootstrap | ClusterIntent::Join => CLUSTER_LAYOUT,
    }
}

/// The name of the metadata file within a storage directory
const META_FILE: &str = "shoal-meta.json";

/// The name the marker is staged under before it is renamed into place
const META_TEMP_FILE: &str = "shoal-meta.json.tmp";

/// The name of the lock file a running server holds in its storage directory
const LOCK_FILE: &str = "shoal.lock";

/// The identity of a Shoal storage directory
///
/// This is the shape on disk. What a running server holds is the [`Identity`] read out of it,
/// which is the part that never changes while the server runs.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct StorageMeta {
    /// The version of this metadata file's own format
    pub format: u32,
    /// The number of shards the data in this directory was laid out as
    ///
    /// On a cluster node this is the slot count: the shard every peer records for this node,
    /// the modulus of the placement rule and the shard in every address, minted once at the
    /// claim and never moved ([F47](../../../docs/src/features/local-rehome.md)). On a
    /// standalone node it is the count of the first claim, kept as the layout's origin.
    pub shards: usize,
    /// The number of executors the files are laid out on now, if it has ever differed
    ///
    /// Absent means `shards`, which is what every marker before F47 meant. Rewritten by the
    /// rehome's finalize and by nothing else.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub physical: Option<usize>,
    /// The node this directory belongs to, minted when the directory was first claimed
    pub node: NodeId,
    /// The cluster this directory was bootstrapped into, or none for a standalone node
    pub cluster: Option<ClusterId>,
    /// The version of the shard layout the data is under
    pub layout: u32,
    /// The last topology version this node observed, or zero if it has never seen one
    ///
    /// Standalone nodes never observe one and keep zero. This is the only field the control
    /// plane rewrites, through [`StorageMeta::observe_topology`], and it is a hint about where
    /// to resume from rather than proof of anything: tablet freshness is settled by the tablet's
    /// own term and vote, never by this counter.
    pub topology: u64,
    /// The mode this directory was claimed in
    ///
    /// Absent from a format 2 marker, where it is inferred from `cluster`: a directory naming a
    /// cluster is a member, one naming none is standalone. A joiner is the third case format 2
    /// could not spell, since before admission it too names no cluster.
    #[serde(default)]
    pub mode: MarkerMode,
    /// How many times this directory has been started, counting this start
    ///
    /// Bumped on every claim of an established directory, so two processes started from one
    /// copy of a directory carry the same number and a later start carries a higher one; the
    /// control plane's fencing rule is that the highest wins
    /// ([C1](../../../docs/src/distributed/node-identity.md), Q11). Zero in a format 2 marker.
    #[serde(default)]
    pub incarnation: u64,
    /// Every other root this node has mirrored its marker onto, as the configuration named it
    ///
    /// Written by the claim once each of them carries its mirror, and read by the next claim
    /// to tell an empty root this node wrote to - wiped, or a replaced disk - from one the
    /// configuration has just added. Absent from every marker written before
    /// [Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md), which
    /// is read as no roots at all; the format stays 3, as it did for `physical`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roots: Vec<PathBuf>,
    /// The consumer id each bucket this standalone node has ever bound was given, by bucket
    ///
    /// A cluster mints its consumer ids in its committed policy; a standalone node has no control
    /// group, so it keeps them here, and an id once given is never given again
    /// ([F80](../../../docs/src/features/object-wire.md)). Absent from every marker written before
    /// F80, read as none minted; the format stays 3.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub consumers: BTreeMap<String, u64>,
    /// The kind each consumer in `consumers` was given its id under, a bucket's left unwritten
    ///
    /// A name keeps the kind it was first bound as, so a start that binds it as another is refused
    /// by name ([F198](../../../docs/src/features/pool-write-policy.md)). Absent from every marker
    /// written before F198, read as every consumer a bucket, which is all a node could bind then;
    /// the format stays 3.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub consumer_kinds: BTreeMap<String, ConsumerKind>,
    /// The writes each storage pool this standalone node has served was first served with, by pool
    ///
    /// A pool's writes are committed with it and never change, so a start whose file gives a
    /// recorded pool other writes is refused by name, as a cluster refuses an extension
    /// ([F198](../../../docs/src/features/pool-write-policy.md)). A pool no longer in the file stays
    /// recorded. Absent from every marker written before F198, read as none recorded, which the
    /// next start records; the format stays 3. A cluster node records none, since its pools are
    /// its control group's.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pool_writes: BTreeMap<String, PoolWrites>,
    /// Every device this node has claimed, by the path it was claimed at
    ///
    /// Read by the next claim, so a device whose path is missing or answers nothing is reported
    /// failed under the id it had, and one found empty is a new device whose predecessor's id is
    /// reported failed rather than forgotten ([F85](../../../docs/src/features/devices-and-pools.md)).
    /// Absent from every marker written before F85, read as none; the format stays 3.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub devices: BTreeMap<PathBuf, DeviceId>,
    /// The row type each persistent table of this standalone node was written as, by table name
    ///
    /// Each table's own fingerprint ([`QuerySupport::table_fingerprints`]), recorded the first
    /// time a build served it and judged at every start and export after
    /// ([item 503](../../../docs/src/appendix/resolved/standalone-table-fingerprints.md)): a
    /// table served at another fingerprint is refused, and a table recorded and no longer served
    /// is kept. Absent from every marker written before the item, read as none recorded, which the
    /// next start adopts; the format stays 3. A cluster node records none, since its tables are
    /// judged by the schema its control group committed.
    ///
    /// [`QuerySupport::table_fingerprints`]: crate::shared::traits::QuerySupport::table_fingerprints
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, u64>,
}

/// What kind of node a storage directory belongs to
///
/// Recorded at the claim so that a joiner's directory before admission, which has a node id and
/// no cluster, is never mistaken for a standalone one, which looks the same without this.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum MarkerMode {
    /// A single node that never mints a cluster and belongs to none
    #[default]
    Standalone,
    /// A member of the cluster the marker names, whether it bootstrapped it or joined it
    Cluster,
    /// A node started with seeds that has not been admitted to a cluster yet
    Joining,
}

/// Whether a server is being started as a standalone node, a cluster's creator or a joiner
///
/// Derived from the `cluster:` block of the configuration, and the thing the claim checks a
/// directory against: a directory bootstrapped into a cluster is refused by a standalone
/// configuration and the other way round, because either would be a node quietly changing what
/// its data means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterIntent {
    /// No `cluster:` block: a single node that never mints a cluster
    Standalone,
    /// `cluster.bootstrap: true`: mint a cluster on an empty directory, keep it on an established one
    Bootstrap,
    /// `cluster.seeds`: mint a node identity on an empty directory and adopt a cluster later
    ///
    /// On an established directory that already belongs to a cluster this is an ordinary member
    /// restart: seeds are discovery, and a node that has been admitted no longer needs them.
    Join,
}

/// A rehome the claim found waiting: the files are laid out on one count and the node runs another
///
/// Reported by [`StorageMeta::claim`] rather than refused; the pool runs the rehome
/// ([`super::rehome`]) before any shard starts ([F47](../../../docs/src/features/local-rehome.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingRehome {
    /// The executor count the files are laid out on
    pub from: usize,
    /// The executor count the node runs
    pub to: usize,
}

/// What a storage directory says about who it belongs to
///
/// The part of the marker that never changes while a server runs, read once at the claim and
/// held by the pool for its lifetime. The topology version is deliberately not here: it moves,
/// and a copy of it would go stale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// The node this directory belongs to
    pub node: NodeId,
    /// How many slots this node has: the shard count every peer records for it
    ///
    /// The marker's `shards` on a cluster node. On a standalone node the slots are the
    /// executors, since nobody records anything for it, and the marker's `shards` is only where
    /// the layout began ([F47](../../../docs/src/features/local-rehome.md)).
    pub slots: usize,
    /// How many executors this node runs: the cores the claim was made with
    pub physical: usize,
    /// The rehome the files need before a shard starts, if the executor count changed
    pub rehome: Option<PendingRehome>,
    /// The cluster it was bootstrapped into, or none for a standalone node
    pub cluster: Option<ClusterId>,
    /// The version of the shard layout the data is under
    pub layout: u32,
    /// The topology version the marker held when the directory was claimed
    ///
    /// A starting point for the control plane's recovery, not a live value: the live one is on
    /// disk and moves without this being told.
    pub topology_at_claim: u64,
    /// Whether the directory was minted by this claim rather than reopened
    pub fresh: bool,
    /// The mode the directory is in
    ///
    /// A joiner reads `Joining` here until it is admitted, and the marker moves to `Cluster`
    /// through [`StorageMeta::adopt_cluster`] without this copy being told.
    pub mode: MarkerMode,
    /// Which start of this directory this is
    ///
    /// One for a directory minted by this claim, and one more than the marker held for a
    /// reopened one. Carried in every peer hello and in the committed member record.
    pub incarnation: u64,
}

impl Identity {
    /// The identity a marker on another root has to agree with, as a sentence
    ///
    /// # Arguments
    ///
    /// * `meta` - The marker
    fn describe(meta: &StorageMeta) -> String {
        format!(
            "node {} in {} with {} slots under layout {}",
            meta.node,
            meta.cluster
                .map_or_else(|| "no cluster".to_string(), |cluster| cluster.to_string()),
            meta.shards,
            meta.layout
        )
    }

    /// Check that a cluster a peer has proved it belongs to is the one this directory is in
    ///
    /// The seam the M2 handshake calls once a peer has authenticated: a directory in cluster
    /// `expected` refuses a peer from cluster `found`, and the refusal never touches the marker.
    /// A standalone directory belongs to no cluster and refuses every peer.
    ///
    /// # Arguments
    ///
    /// * `authenticated` - The cluster the peer has proved it belongs to
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::WrongCluster`] when the two differ.
    pub fn verify_cluster(&self, authenticated: ClusterId) -> Result<(), ServerError> {
        // the cluster this directory is in, if it is in one
        match self.cluster {
            // the same cluster, which is the only thing a peer may be
            Some(expected) if expected == authenticated => Ok(()),
            // a different cluster, or none at all
            expected => Err(ServerError::Shoal(ShoalError::WrongCluster {
                found: authenticated,
                expected,
            })),
        }
    }
}

/// The lock a running server holds on its storage directory
///
/// An advisory `flock` on `shoal.lock`, held for the pool's lifetime and released by the kernel
/// if the process dies. Two processes opening one path would each claim the same node identity
/// and write the same files, and nothing else about the marker can tell them apart; this is what
/// refuses the second one. It says nothing about a cloned disk on another machine, which needs
/// the cluster wide fencing [C1](../../../docs/src/distributed/node-identity.md) leaves to Q11.
#[derive(Debug)]
pub struct DirectoryLock {
    /// The open lock file, whose descriptor carries the lock
    _file: File,
    /// Where the lock file is, for the error a second opener is shown
    path: PathBuf,
}

/// Wrap an io error from preparing a storage directory with the path it was about
///
/// # Arguments
///
/// * `path` - The directory or file that could not be created or opened
/// * `error` - What the os said
fn unusable(path: &Path, error: std::io::Error) -> ServerError {
    ServerError::Shoal(ShoalError::StorageDirectoryUnusable {
        path: path.to_path_buf(),
        error,
    })
}

impl DirectoryLock {
    /// Take the lock on a storage directory, refusing if another process holds it
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::StorageDirectoryLocked`] when another process holds the lock,
    /// with [`ShoalError::StorageDirectoryUnusable`] naming the path when the directory or the
    /// lock file cannot be created or opened, and with an IO error when `flock` itself fails.
    pub fn acquire(root: &Path) -> Result<Self, ServerError> {
        // the lock file lives beside the marker, and is created if this is a fresh directory.
        // this is the first thing a start writes, so a root it may not write is refused here
        // and has to say which root it was - a test's lost device included (F70)
        super::faults::guard(root).map_err(|error| unusable(root, error))?;
        std::fs::create_dir_all(root).map_err(|error| unusable(root, error))?;
        let path = root.join(LOCK_FILE);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|error| unusable(&path, error))?;
        // an exclusive, non blocking lock: another holder means refuse now rather than wait
        // SAFETY: `flock` on a descriptor this function just opened and still owns
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            // the one failure that means another process has the directory is reported as that;
            // anything else is the io error it was
            let error = std::io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::EWOULDBLOCK) => {
                    Err(ServerError::Shoal(ShoalError::StorageDirectoryLocked {
                        path,
                    }))
                }
                _ => Err(ServerError::IO(error)),
            };
        }
        Ok(DirectoryLock { _file: file, path })
    }

    /// Where the lock file is
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl StorageMeta {
    /// Build the metadata for a directory claimed by a node, in the current format
    ///
    /// The only constructor, so that every marker ever written carries the format this build
    /// writes and the layout it lays data out in.
    ///
    /// # Arguments
    ///
    /// * `shards` - The number of shards writing to this directory
    /// * `node` - The node the directory belongs to
    /// * `cluster` - The cluster it is bootstrapped into, if any
    #[must_use]
    pub fn new(shards: usize, node: NodeId, cluster: Option<ClusterId>) -> Self {
        // a directory that names a cluster is a member of it, one that names none is standalone
        let mode = match cluster {
            Some(_) => MarkerMode::Cluster,
            None => MarkerMode::Standalone,
        };
        StorageMeta {
            format: META_FORMAT,
            shards,
            physical: None,
            node,
            cluster,
            // a cluster member lays its data out under a shared WAL, a standalone node under
            // intent logs of its own
            layout: match mode {
                MarkerMode::Cluster => CLUSTER_LAYOUT,
                MarkerMode::Standalone => SHARD_LAYOUT,
                MarkerMode::Joining => CLUSTER_LAYOUT,
            },
            topology: 0,
            mode,
            incarnation: 1,
            roots: Vec::new(),
            consumers: BTreeMap::new(),
            consumer_kinds: BTreeMap::new(),
            pool_writes: BTreeMap::new(),
            devices: BTreeMap::new(),
            tables: BTreeMap::new(),
        }
    }

    /// Build the metadata for a directory claimed by a joiner that has not been admitted yet
    ///
    /// A node id and no cluster, exactly what a standalone marker holds, told apart by the mode.
    /// The cluster is filled in by [`StorageMeta::adopt_cluster`] once a seed has proved it.
    ///
    /// # Arguments
    ///
    /// * `shards` - The number of shards writing to this directory
    /// * `node` - The node the directory belongs to
    #[must_use]
    pub fn joining(shards: usize, node: NodeId) -> Self {
        StorageMeta {
            mode: MarkerMode::Joining,
            layout: CLUSTER_LAYOUT,
            ..StorageMeta::new(shards, node, None)
        }
    }

    /// Get the path to the metadata file within a storage directory
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    pub fn path(root: &Path) -> PathBuf {
        root.join(META_FILE)
    }

    /// Read the marker a directory carries, if it carries one
    ///
    /// Only the format is checked here, because every other field means what it means only
    /// under a format this build reads. The checks that depend on what the server is about to
    /// do are [`StorageMeta::claim`]'s.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    ///
    /// # Errors
    ///
    /// Refuses a format this build does not read, and fails if the file cannot be read or
    /// parsed.
    pub fn read(root: &Path) -> Result<Option<StorageMeta>, ServerError> {
        // a lost device answers nothing, a test's included (F70)
        super::faults::guard(&Self::path(root))
            .map_err(|error| unusable(&Self::path(root), error))?;
        // read whatever metadata this directory already carries
        let raw = match std::fs::read(Self::path(root)) {
            Ok(raw) => raw,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            // anything else is a root this node may not use, and says which marker it was
            Err(error) => return Err(unusable(&Self::path(root), error)),
        };
        // settle the format before anything else in the file is trusted. the format is the first
        // thing checked and is checked alone, so a marker from another build fails on its format
        // and not on a field that build spelled differently
        let format: FormatOnly = serde_json::from_slice(&raw)?;
        if !SUPPORTED_FORMATS.contains(&format.format) {
            return Err(ServerError::Shoal(ShoalError::StorageFormatMismatch {
                found: format.format,
                supported: SUPPORTED_FORMATS,
            }));
        }
        // now the rest of it can be read as this build understands it
        let mut found: StorageMeta = serde_json::from_slice(&raw)?;
        // a marker from before the mode existed is read as the mode its cluster field implies:
        // a joiner never wrote one of these, so no cluster means standalone
        if found.format < FORMAT_WITH_MODE {
            found.mode = match found.cluster {
                Some(_) => MarkerMode::Cluster,
                None => MarkerMode::Standalone,
            };
            found.incarnation = 0;
            found.format = META_FORMAT;
        }
        Ok(Some(found))
    }

    /// Write a marker into a directory so that a crash leaves the old one or the new one
    ///
    /// Staged under a temporary name, synced, renamed over the marker, and then the directory is
    /// synced so the rename itself is durable. Blocking IO, deliberately: this runs before any
    /// executor exists at the claim, and on a blocking thread when the control plane calls it.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    pub fn write(&self, root: &Path) -> Result<(), ServerError> {
        // a lost device answers nothing, a test's included (F70)
        super::faults::guard(root).map_err(|error| unusable(root, error))?;
        // make sure the directory we are writing into exists, naming it if it cannot
        std::fs::create_dir_all(root).map_err(|error| unusable(root, error))?;
        // stage the new marker beside the old one
        let staged = root.join(META_TEMP_FILE);
        let mut file = File::create(&staged).map_err(|error| unusable(&staged, error))?;
        file.write_all(&serde_json::to_vec_pretty(self)?)?;
        file.sync_all()?;
        drop(file);
        // and swap it in, which is the atomic step
        std::fs::rename(&staged, Self::path(root))?;
        // the rename is only durable once the directory entry is
        File::open(root)?.sync_all()?;
        Ok(())
    }

    /// Claim the storage directory of a node that writes under one root
    ///
    /// [`StorageMeta::claim_roots`] with the primary root alone; see it for what is refused.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    /// * `cores` - The number of executors about to be started
    /// * `slots` - The slots a cluster node asks to claim, or none for one per core
    /// * `intent` - Whether the server is standalone, a cluster's creator or a joiner
    ///
    /// # Errors
    ///
    /// Everything [`StorageMeta::claim_roots`] refuses for a primary root.
    pub fn claim(
        root: &Path,
        cores: usize,
        slots: Option<usize>,
        intent: ClusterIntent,
    ) -> Result<Identity, ServerError> {
        Self::claim_roots(&[root.to_path_buf()], cores, slots, intent)
    }

    /// Check every root a node writes under, and claim or reopen them as one
    ///
    /// The first root is the primary: the default latency path, whose marker is the one every
    /// rewrite after the claim touches. Each of the others - a table's own root, or a
    /// throughput path apart from the latency one - carries a mirror of it
    /// ([Resolved #43](../../../docs/src/appendix/resolved/marker-every-root.md)).
    ///
    /// A root is one of three things, and the claim tells them apart before it writes anything
    /// ([Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md)):
    ///
    /// - **Empty**, holding nothing but what a start writes for itself (the lock, a staged
    ///   marker, and a filesystem's `lost+found`). An empty primary is claimed: a node identity
    ///   is minted, and a cluster identity too if the intent is to bootstrap one. An empty
    ///   other root is mirrored, unless the primary already lists it as one this node wrote to,
    ///   in which case it was wiped or replaced and is refused.
    /// - **Marked**. A marked primary is held to what it says. Bootstrapping on top of one is
    ///   idempotent - the identities and everything under them are kept, and a second cluster
    ///   is never minted - because "bootstrap" in a configuration file is a statement about how
    ///   the cluster was created and not an instruction to create another every restart.
    ///   Joining on top of an admitted directory is a member restart for the same reason. A
    ///   marked other root has to name the same node, slot count and layout - and the same
    ///   cluster, or none, since a joiner's mirror is written before it is admitted.
    /// - **Anything else** is somebody's data with no marker, and is refused by name.
    ///
    /// Only then is anything written: the primary's marker, with every reopen bumping its
    /// incarnation so a start that is fenced by a later one has already recorded that it
    /// happened; then each mirror; then the primary again, once, if the list of roots it has
    /// mirrored onto changed. The list is written last, so a crash before every mirror is
    /// written leaves the roots still unlisted and the next claim finishes the job.
    ///
    /// This is called once, before any shard is spawned, so it uses blocking IO deliberately:
    /// there is no glommio executor yet, and doing it here rather than per shard is what keeps
    /// every shard from racing to write the same file.
    ///
    /// A directory reopened at another core count is not refused since
    /// [F47](../../../docs/src/features/local-rehome.md): the claim reports a pending rehome
    /// and the pool moves the files before a shard starts. What is refused is a change to the
    /// slots a cluster node was claimed with, more cores than slots, and a start under a third
    /// count while a rehome towards a second is on disk.
    ///
    /// # Arguments
    ///
    /// * `roots` - Every distinct root the node writes under, the primary first
    /// * `cores` - The number of executors about to be started
    /// * `slots` - The slots a cluster node asks to claim, or none for one per core
    /// * `intent` - Whether the server is standalone, a cluster's creator or a joiner
    ///
    /// # Errors
    ///
    /// This will fail if a root holds files and no marker, if a root the primary lists is
    /// empty, if another root was written by another server, if the primary was marked in a
    /// format we cannot read, if it was written under a different layout, if it belongs to a
    /// cluster and the configuration is standalone or the reverse, if it is a joiner's that was
    /// never admitted and the configuration is anything but a joiner's, if its slots are
    /// changed or exceeded, if a rehome towards another count is in progress, or if a marker
    /// cannot be read or written. A refused claim writes nothing to any root.
    #[instrument(name = "StorageMeta::claim_roots", skip_all, err(Debug))]
    pub fn claim_roots(
        roots: &[PathBuf],
        cores: usize,
        slots: Option<usize>,
        intent: ClusterIntent,
    ) -> Result<Identity, ServerError> {
        // the whole claim is one read-modify-write of every marker
        let _marker = marker_lock();
        // the primary root and the ones that mirror it
        let Some((primary, others)) = roots.split_first() else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a claim was given no storage root",
            )));
        };
        // look at every root before anything is written to any of them
        let primary_state = survey(primary)?;
        let other_states = others
            .iter()
            .map(|root| survey(root))
            .collect::<Result<Vec<_>, _>>()?;
        // settle what the primary is: held to its marker, minted, or somebody else's files
        let (mut meta, identity) = match primary_state {
            RootState::Marked(found) => Self::reopen(primary, found, cores, slots, intent)?,
            RootState::Empty => Self::mint(cores, slots, intent)?,
            RootState::Unmarked { found, more } => {
                return Err(ServerError::Shoal(ShoalError::StorageDirectoryNotEmpty {
                    path: primary.clone(),
                    found,
                    more,
                }));
            }
        };
        // judge every other root against it, keeping the empty ones to name when they are claimed
        let mut adopted = Vec::new();
        for (root, state) in others.iter().zip(other_states) {
            match state {
                // a mirror has to be of this node
                RootState::Marked(found) => check_mirror(root, &found, &meta)?,
                // an empty root this node wrote to was wiped; one it never wrote to is new
                RootState::Empty if !identity.fresh && meta.roots.contains(root) => {
                    return Err(ServerError::Shoal(ShoalError::StorageRootEmptied {
                        root: root.clone(),
                        node: meta.node,
                    }));
                }
                RootState::Empty => adopted.push(root),
                // files with no marker are somebody's, whichever root they are under
                RootState::Unmarked { found, more } => {
                    return Err(ServerError::Shoal(ShoalError::StorageDirectoryNotEmpty {
                        path: root.clone(),
                        found,
                        more,
                    }));
                }
            }
        }
        // the primary first, still listing only the roots it had already mirrored onto
        meta.write(primary)?;
        // then every mirror, refreshed so it follows the identity as it moves; the fields that
        // move between claims are the primary's alone and are read from no mirror
        let listed = others.to_vec();
        let changed = meta.roots != listed;
        meta.roots = listed;
        for root in others {
            meta.write(root)?;
        }
        // and the list last, so a crash before every mirror was written leaves them unlisted
        if changed {
            meta.write(primary)?;
        }
        // say what this claim did, since it is what a later start is held to
        if identity.fresh {
            event!(
                Level::INFO,
                msg = "Claimed a new storage directory",
                path = Self::path(primary).display().to_string(),
                shards = identity.slots,
                cores,
                node = identity.node.to_string(),
                cluster = identity.cluster.map(|cluster| cluster.to_string()),
                mode = ?identity.mode,
            );
        }
        for root in adopted {
            event!(
                Level::INFO,
                msg = "Claimed another storage root for this node",
                path = Self::path(root).display().to_string(),
                node = identity.node.to_string(),
            );
        }
        if let Some(pending) = &identity.rehome {
            event!(
                Level::INFO,
                msg = "the executor count changed; the files will be rehomed before a shard starts",
                from = pending.from,
                to = pending.to,
                slots = identity.slots,
            );
        }
        Ok(identity)
    }

    /// Hold a marked primary root to what it says, and count this start of it
    ///
    /// Writes nothing: the marker returned, with its incarnation bumped, is written by
    /// [`StorageMeta::claim_roots`] once every other root has been judged.
    ///
    /// # Arguments
    ///
    /// * `root` - The primary root, whose rehome manifest is read
    /// * `found` - The marker it carries
    /// * `cores` - The number of executors about to be started
    /// * `slots` - The slots a cluster node asks to claim, or none for one per core
    /// * `intent` - Whether the server is standalone, a cluster's creator or a joiner
    ///
    /// # Errors
    ///
    /// Refuses a change of slots, more cores than slots, a rehome towards another count, a
    /// change of mode and a change of layout.
    fn reopen(
        root: &Path,
        mut found: StorageMeta,
        cores: usize,
        slots: Option<usize>,
        intent: ClusterIntent,
    ) -> Result<(StorageMeta, Identity), ServerError> {
        // a cluster node's slots are claimed once: every peer's identities are keyed by them, so
        // a configuration naming another count is refused rather than obeyed
        if intent != ClusterIntent::Standalone {
            if let Some(configured) = slots {
                if configured != found.shards {
                    return Err(ServerError::Shoal(ShoalError::SlotsFixed {
                        claimed: found.shards,
                        configured,
                    }));
                }
            }
            // and an executor with no slot to host would own nothing
            if cores > found.shards {
                return Err(ServerError::Shoal(ShoalError::CoresExceedSlots {
                    cores,
                    slots: found.shards,
                }));
            }
        }
        // a rehome on disk is resumed by the count it was planned for and refused by any
        // other; without one, a changed count is a rehome to plan
        let rehome = match super::rehome::manifest::Manifest::read(root)? {
            Some(manifest) if manifest.to != cores => {
                return Err(ServerError::Shoal(ShoalError::RehomeInProgress {
                    from: manifest.from,
                    to: manifest.to,
                    configured: cores,
                }));
            }
            Some(manifest) => Some(PendingRehome {
                from: manifest.from,
                to: cores,
            }),
            None if found.physical() != cores => Some(PendingRehome {
                from: found.physical(),
                to: cores,
            }),
            None => None,
        };
        // the mode the directory was claimed in has to be the mode it is reopened in
        match (intent, found.mode) {
            // a standalone directory reopened standalone, the ordinary restart
            (ClusterIntent::Standalone, MarkerMode::Standalone) => {}
            // a cluster member reopened as one, which keeps its cluster and never mints another
            // however the configuration spells bootstrap; a member restarted with seeds is the
            // same restart, since it no longer needs them
            (ClusterIntent::Bootstrap | ClusterIntent::Join, MarkerMode::Cluster) => {}
            // a joiner that never finished joining, started as a joiner again: the join resumes
            // under the identity it minted
            (ClusterIntent::Join, MarkerMode::Joining) => {}
            // a directory bootstrapped into a cluster, opened by a standalone config
            (ClusterIntent::Standalone, MarkerMode::Cluster) => {
                return Err(ServerError::Shoal(
                    ShoalError::ClusterDirectoryInStandalone {
                        // a cluster directory always names its cluster
                        cluster: found.cluster.unwrap_or_default(),
                    },
                ));
            }
            // a standalone directory opened by a cluster config, which an export restored into
            // a new cluster is for and nothing here can do
            (ClusterIntent::Bootstrap | ClusterIntent::Join, MarkerMode::Standalone) => {
                return Err(ServerError::Shoal(
                    ShoalError::StandaloneDirectoryInCluster { node: found.node },
                ));
            }
            // a joiner's directory that was never admitted, asked to create a cluster of its
            // own: that would turn a node meant for one cluster into another
            (ClusterIntent::Bootstrap, MarkerMode::Joining) => {
                return Err(ServerError::Shoal(
                    ShoalError::JoiningDirectoryBootstrapped { node: found.node },
                ));
            }
            // the same directory opened standalone, which is a node changing what it is
            (ClusterIntent::Standalone, MarkerMode::Joining) => {
                return Err(ServerError::Shoal(
                    ShoalError::JoiningDirectoryInStandalone { node: found.node },
                ));
            }
        }
        // a different layout would too, even at the same count: a cluster directory at layout
        // 1 was written by a build before the shared WAL, and its intent logs would be replayed
        // by nothing (F40)
        if found.layout != layout_for(intent) {
            return Err(ServerError::Shoal(ShoalError::ShardLayoutMismatch {
                found: found.layout,
                expected: layout_for(intent),
            }));
        }
        // this is one more start of the directory, and the marker will say so before the
        // identity is handed out: a start that is later fenced has already been counted
        found.incarnation += 1;
        let identity = Identity {
            node: found.node,
            // a standalone node's slots are its executors: nobody records them, so there is
            // nothing to keep still
            slots: match intent {
                ClusterIntent::Standalone => cores,
                ClusterIntent::Bootstrap | ClusterIntent::Join => found.shards,
            },
            physical: cores,
            rehome,
            cluster: found.cluster,
            layout: found.layout,
            topology_at_claim: found.topology,
            fresh: false,
            mode: found.mode,
            incarnation: found.incarnation,
        };
        Ok((found, identity))
    }

    /// Mint the marker of an empty primary root
    ///
    /// Writes nothing: the marker returned is written by [`StorageMeta::claim_roots`] once
    /// every other root has been judged.
    ///
    /// # Arguments
    ///
    /// * `cores` - The number of executors about to be started
    /// * `slots` - The slots a cluster node asks to claim, or none for one per core
    /// * `intent` - Whether the server is standalone, a cluster's creator or a joiner
    ///
    /// # Errors
    ///
    /// Refuses fewer slots than cores.
    fn mint(
        cores: usize,
        slots: Option<usize>,
        intent: ClusterIntent,
    ) -> Result<(StorageMeta, Identity), ServerError> {
        // the slots a cluster node claims: what it asked for, or one per core; a standalone
        // node's slots are its cores, since nobody records them
        let shards = match intent {
            ClusterIntent::Standalone => cores,
            ClusterIntent::Bootstrap | ClusterIntent::Join => slots.unwrap_or(cores),
        };
        // every executor hosts at least one slot
        if shards < cores {
            return Err(ServerError::Shoal(ShoalError::SlotsBelowCores {
                slots: shards,
                cores,
            }));
        }
        // mint who this directory is going to be, and the cluster it starts if it does
        let node = NodeId::mint();
        let mut meta = match intent {
            ClusterIntent::Standalone => StorageMeta::new(shards, node, None),
            ClusterIntent::Bootstrap => StorageMeta::new(shards, node, Some(ClusterId::mint())),
            ClusterIntent::Join => StorageMeta::joining(shards, node),
        };
        // a node claiming headroom is laid out on fewer executors than it has slots
        if shards != cores {
            meta.physical = Some(cores);
        }
        let identity = Identity {
            node,
            slots: shards,
            physical: cores,
            rehome: None,
            cluster: meta.cluster,
            layout: meta.layout,
            topology_at_claim: 0,
            fresh: true,
            mode: meta.mode,
            incarnation: meta.incarnation,
        };
        Ok((meta, identity))
    }

    /// How many executors the files are laid out on
    ///
    /// The `physical` field, or `shards` for a marker that never recorded one.
    #[must_use]
    pub fn physical(&self) -> usize {
        self.physical.unwrap_or(self.shards)
    }

    /// Record that the files are laid out on another executor count: the rehome's finalize
    ///
    /// The one rewrite `physical` sees. Everything else is carried across unchanged
    /// ([F47](../../../docs/src/features/local-rehome.md)).
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    /// * `physical` - The executor count the files are on now
    ///
    /// # Errors
    ///
    /// Fails if there is no marker, or if the file cannot be written.
    #[instrument(name = "StorageMeta::finish_rehome", skip_all, err(Debug))]
    pub fn finish_rehome(root: &Path, physical: usize) -> Result<(), ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        // the marker has to exist already: a rehome is something a claimed node does
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to record a rehome in",
            )));
        };
        // the same count as the layout's origin needs no field at all
        found.physical = (physical != found.shards).then_some(physical);
        found.write(root)
    }

    /// Fill in the cluster a joiner has been admitted to, once
    ///
    /// The one time the marker's cluster field is written after the claim. A directory that is
    /// not joining is refused: a member already has its cluster and a standalone directory
    /// never adopts one, so either would be a mode change and not an adoption.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    /// * `cluster` - The cluster a seed proved and the leader admitted this node to
    ///
    /// # Errors
    ///
    /// Fails if there is no marker, if the directory is not a joiner's, or if the file cannot be
    /// written.
    #[instrument(name = "StorageMeta::adopt_cluster", skip_all, err(Debug))]
    pub fn adopt_cluster(root: &Path, cluster: ClusterId) -> Result<(), ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        // the marker has to exist already: adopting a cluster is something a claimed node does
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to adopt a cluster into",
            )));
        };
        // only a joiner adopts; anything else already knows what it is
        if found.mode != MarkerMode::Joining {
            return Err(ServerError::Shoal(ShoalError::MarkerNotJoining {
                node: found.node,
                mode: format!("{:?}", found.mode).to_lowercase(),
            }));
        }
        // move the two fields that move together, and swap the marker
        found.cluster = Some(cluster);
        found.mode = MarkerMode::Cluster;
        found.write(root)
    }

    /// Bind a standalone node's consumers, minting a consumer id for each binding not given one
    ///
    /// Every id this directory has given stays given, so a consumer bound again keeps its id and a
    /// new binding takes one past every id ever given here
    /// ([`ObjectPolicy::bind`]). Every pool keeps the writes this directory first served it with,
    /// and every consumer the kind it was first bound as
    /// ([F198](../../../docs/src/features/pool-write-policy.md)). The marker is rewritten only when
    /// an id, a kind or a pool's writes was recorded that it lacked.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    /// * `objects` - The pools and bindings this node's file defines
    ///
    /// # Errors
    ///
    /// Refuses a pool whose writes differ from those recorded and a consumer bound as another kind
    /// than the one recorded, each by name; fails if there is no marker to mint into or the file
    /// cannot be written.
    #[instrument(name = "StorageMeta::mint_consumers", skip_all, err(Debug))]
    pub fn mint_consumers(root: &Path, objects: &PoolsConf) -> Result<ObjectPolicy, ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        // the marker has to exist already: binding is something a claimed node does
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to mint consumer ids into",
            )));
        };
        // every pool this directory has served keeps the writes it was first served with
        for (name, pool) in &objects.pools {
            if let Some(recorded) = found.pool_writes.get(name) {
                if *recorded != pool.writes {
                    return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                        "storage pool {name}'s writes are {recorded} and never change: this node \
                         first served it so, and its file says {}; define a new pool with \
                         writes: {} instead",
                        pool.writes, pool.writes
                    ))));
                }
            }
        }
        // bind against every id this directory has ever given, each under the kind it was given as
        let (policy, minted) =
            ObjectPolicy::bind(objects, &found.consumers, &found.consumer_kinds).map_err(
                |error| ServerError::Shoal(ShoalError::InvalidConfig(error.to_string())),
            )?;
        // the kind of every binding not a bucket's, added to every kind recorded
        let mut kinds = found.consumer_kinds.clone();
        for (consumer, binding) in &policy.bindings {
            if !binding.kind.is_bucket() {
                kinds.entry(consumer.clone()).or_insert(binding.kind);
            }
        }
        // the writes of every pool not recorded before
        let mut writes = found.pool_writes.clone();
        for (name, pool) in &objects.pools {
            writes.entry(name.clone()).or_insert(pool.writes);
        }
        // write only when something new was recorded
        if minted != found.consumers || kinds != found.consumer_kinds || writes != found.pool_writes
        {
            found.consumers = minted;
            found.consumer_kinds = kinds;
            found.pool_writes = writes;
            found.write(root)?;
        }
        Ok(policy)
    }

    /// The devices this node has claimed, by the path each was claimed at
    ///
    /// # Arguments
    ///
    /// * `root` - The primary root
    ///
    /// # Errors
    ///
    /// Fails if the marker cannot be read.
    pub fn known_devices(root: &Path) -> Result<BTreeMap<PathBuf, DeviceId>, ServerError> {
        Ok(Self::read(root)?.map(|found| found.devices).unwrap_or_default())
    }

    /// Record the devices this node claimed, by path, writing only when they changed
    ///
    /// # Arguments
    ///
    /// * `root` - The primary root
    /// * `devices` - Every device claimed, by the path it was claimed at
    ///
    /// # Errors
    ///
    /// Fails if there is no marker to record into or the file cannot be written.
    #[instrument(name = "StorageMeta::record_devices", skip_all, err(Debug))]
    pub fn record_devices(
        root: &Path,
        devices: &BTreeMap<PathBuf, DeviceId>,
    ) -> Result<(), ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to record devices into",
            )));
        };
        if &found.devices != devices {
            found.devices.clone_from(devices);
            found.write(root)?;
        }
        Ok(())
    }

    /// Judge the persistent tables a build serves against the row types this directory recorded
    ///
    /// Every served table recorded at another fingerprint is refused, all of them named in one
    /// error: its archives and intent logs hold rows of the type it was recorded as, and a walk
    /// trusts a verified checksum without validating the bytes as this build's type
    /// ([item 503](../../../docs/src/appendix/resolved/standalone-table-fingerprints.md)).
    /// Otherwise the record is returned with every served table it lacked added at this build's
    /// fingerprint. A recorded table this build does not serve is kept, so a later build that
    /// serves it again at another shape is still refused. Writes nothing.
    ///
    /// # Arguments
    ///
    /// * `served` - Each persistent table this build serves, with its own fingerprint
    ///
    /// # Errors
    ///
    /// Refuses with [`ShoalError::TableRowChanged`] when any served table was recorded at another
    /// fingerprint.
    pub fn judge_tables(&self, served: &[(&str, u64)]) -> Result<BTreeMap<String, u64>, ServerError> {
        // every served table recorded as another row, with the row it was and the row it is now
        let changed: Vec<(String, u64, u64)> = served
            .iter()
            .filter_map(|(name, fingerprint)| match self.tables.get(*name) {
                Some(recorded) if recorded != fingerprint => {
                    Some(((*name).to_string(), *recorded, *fingerprint))
                }
                _ => None,
            })
            .collect();
        // any one of them refuses the build, and the refusal names every one
        if !changed.is_empty() {
            return Err(ServerError::Shoal(ShoalError::TableRowChanged { tables: changed }));
        }
        // the record as it was, every table it holds kept, with each one it never saw added
        let mut recorded = self.tables.clone();
        for (name, fingerprint) in served {
            recorded.entry((*name).to_string()).or_insert(*fingerprint);
        }
        Ok(recorded)
    }

    /// Judge a standalone node's persistent tables at its start, and record any it never served
    ///
    /// One read-modify-write of the primary root's marker, run before any table's file is opened:
    /// [`StorageMeta::judge_tables`] refuses a table whose row changed with nothing written, and
    /// the marker is rewritten only when a table was added. A marker with no record, any directory
    /// from before [item 503](../../../docs/src/appendix/resolved/standalone-table-fingerprints.md),
    /// adopts every table this build serves.
    ///
    /// # Arguments
    ///
    /// * `root` - The primary root
    /// * `served` - Each persistent table this build serves, with its own fingerprint
    ///
    /// # Errors
    ///
    /// Refuses a table whose row changed, and fails if there is no marker to judge against or the
    /// file cannot be written.
    #[instrument(name = "StorageMeta::record_tables", skip_all, err(Debug))]
    pub fn record_tables(root: &Path, served: &[(&str, u64)]) -> Result<(), ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        // the marker has to exist already: the claim wrote it
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to record the tables' row types in",
            )));
        };
        // judge every served table against the record, refusing before anything is written
        let recorded = found.judge_tables(served)?;
        // write only when a table this directory never served was added
        if recorded != found.tables {
            // name what was added, since it is what every later start is held to
            let added: Vec<&String> = recorded
                .keys()
                .filter(|name| !found.tables.contains_key(*name))
                .collect();
            event!(
                Level::INFO,
                msg = "recorded the row type of each persistent table this directory never served",
                path = Self::path(root).display().to_string(),
                tables = ?added,
            );
            found.tables = recorded;
            found.write(root)?;
        }
        Ok(())
    }

    /// Record the topology version this node has now observed
    ///
    /// The one rewrite the marker ever sees. Everything else in the file is carried across
    /// unchanged, and the write is the same staged, synced and renamed path the claim uses. A
    /// version below the one on disk is refused rather than written, since the marker is a
    /// high water mark and going backwards would make a later recovery resume from too early.
    ///
    /// # Arguments
    ///
    /// * `root` - The root of the storage directory
    /// * `version` - The topology version now observed
    ///
    /// # Errors
    ///
    /// Fails if there is no marker to update, if it is in another format, if the version goes
    /// backwards, or if the file cannot be written.
    #[instrument(name = "StorageMeta::observe_topology", skip_all, err(Debug))]
    pub fn observe_topology(root: &Path, version: u64) -> Result<(), ServerError> {
        // one read-modify-write of the marker, never interleaved with another
        let _marker = marker_lock();
        // the marker has to exist already: observing a topology is something a claimed node does
        let Some(mut found) = Self::read(root)? else {
            return Err(ServerError::IO(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no storage marker to record a topology version in",
            )));
        };
        // a high water mark never goes down
        if version < found.topology {
            return Err(ServerError::Shoal(ShoalError::TopologyWentBackwards {
                found: found.topology,
                observed: version,
            }));
        }
        // the same version again is nothing to write
        if version == found.topology {
            return Ok(());
        }
        // move the one field that moves, and swap the marker
        found.topology = version;
        found.write(root)
    }
}

/// Serializes every read-modify-write of a storage marker in this process
///
/// The marker is rewritten by the claim, by a rehome's end, by the control thread whenever it
/// observes a topology version or adopts a cluster, and by a mirror. The control thread runs while
/// the pool rehomes the files, and two rewrites on two threads each read the file, change a field
/// and write it back: the one that read first and wrote last put back the field the other changed,
/// and both staged the file under one temporary name, so one could rename the other's away. A
/// finished rehome's executor count was lost that way, and the next start at the old count saw no
/// rehome to run ([Resolved #186](../../../docs/src/appendix/resolved/marker-lost-update.md)).
static MARKER_WRITES: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Hold the marker's write lock for one read-modify-write
///
/// A panic while it was held leaves the file as the last completed write left it, so a poisoned
/// lock is taken as it is.
fn marker_lock() -> std::sync::MutexGuard<'static, ()> {
    MARKER_WRITES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The entries a start writes into a storage root for itself, which do not make it used
///
/// The lock is taken before the claim looks, a staged marker is what a crash during a marker's
/// write leaves, and `lost+found` is what `mkfs` leaves at the top of every ext4 filesystem a
/// root may be mounted at.
const OWN_ENTRIES: &[&str] = &[LOCK_FILE, META_TEMP_FILE, "lost+found"];

/// How many of an unmarked root's entries its refusal names
const ENTRIES_NAMED: usize = 5;

/// What a storage root holds, read before anything is written to it
#[derive(Debug)]
enum RootState {
    /// Nothing but what a start writes for itself
    Empty,
    /// A marker in a format this build reads
    Marked(StorageMeta),
    /// Files and no marker: somebody's data
    Unmarked {
        /// The first few entries in it, by name
        found: Vec<String>,
        /// How many more there are
        more: usize,
    },
}

/// Look at what a storage root holds, without writing to it
///
/// # Arguments
///
/// * `root` - The storage root
///
/// # Errors
///
/// Refuses a marker in a format this build does not read, and fails naming the root if it
/// cannot be listed.
fn survey(root: &Path) -> Result<RootState, ServerError> {
    // a marker settles it, whatever else is beside it
    if let Some(found) = StorageMeta::read(root)? {
        return Ok(RootState::Marked(found));
    }
    // a root that does not exist yet holds nothing
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(RootState::Empty),
        Err(error) => return Err(unusable(root, error)),
    };
    // every entry but the ones a start writes for itself
    let mut found = Vec::new();
    for entry in entries {
        let name = entry
            .map_err(|error| unusable(root, error))?
            .file_name()
            .to_string_lossy()
            .into_owned();
        if !OWN_ENTRIES.contains(&name.as_str()) {
            found.push(name);
        }
    }
    // nothing left is an empty root
    if found.is_empty() {
        return Ok(RootState::Empty);
    }
    // otherwise name the first few, in an order that does not depend on the filesystem
    found.sort_unstable();
    let more = found.len().saturating_sub(ENTRIES_NAMED);
    found.truncate(ENTRIES_NAMED);
    Ok(RootState::Unmarked { found, more })
}

/// Check that a marked root other than the primary is a mirror of this node's marker
///
/// It has to name the same node, the same slot count and the same layout - and the same
/// cluster, or none, since a joiner's mirror is written before it is admitted
/// ([Resolved #43](../../../docs/src/appendix/resolved/marker-every-root.md)).
///
/// # Arguments
///
/// * `root` - The other root
/// * `found` - The marker it carries
/// * `primary` - The primary root's marker, as this claim settled it
///
/// # Errors
///
/// Refuses a root whose marker was written by another server.
fn check_mirror(
    root: &Path,
    found: &StorageMeta,
    primary: &StorageMeta,
) -> Result<(), ServerError> {
    // the same node, slots and layout, and the same cluster unless the mirror was written
    // before this node was admitted to one
    let same_cluster = found.cluster.is_none() || found.cluster == primary.cluster;
    if found.node != primary.node
        || found.shards != primary.shards
        || found.layout != primary.layout
        || !same_cluster
    {
        return Err(ServerError::Shoal(ShoalError::StorageRootMismatch {
            root: root.to_path_buf(),
            found: Identity::describe(found),
            expected: Identity::describe(primary),
        }));
    }
    Ok(())
}

/// The one field read before a marker's format is trusted
///
/// A marker from another format may spell every other field differently or not have it at
/// all, so the format is read on its own and everything else only once it is known.
#[derive(Deserialize)]
struct FormatOnly {
    /// The version of the marker's own format
    format: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A directory nothing has written to is claimed rather than refused
    #[test]
    fn an_unclaimed_directory_is_claimed() {
        // get a directory nothing has written to
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // claiming it has to succeed, and mint an identity
        let identity = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("failed to claim a new directory");
        assert!(identity.fresh);
        assert_eq!(identity.cluster, None);
        // and has to leave behind what it claimed
        let found = StorageMeta::read(dir.path())
            .expect("no metadata written")
            .expect("no marker written");
        assert_eq!(found, StorageMeta::new(4, identity.node, None));
        assert_eq!(found.format, 3);
        assert_eq!(found.mode, MarkerMode::Standalone);
        assert_eq!(found.incarnation, 1);
        assert_eq!(identity.incarnation, 1);
        // with nothing staged left behind
        assert!(!dir.path().join(META_TEMP_FILE).exists());
    }

    /// A directory reopened by the shard count that wrote it starts, as the same node
    #[test]
    fn the_same_shard_count_is_allowed_back() {
        // get a directory nothing has written to
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // claim it for some number of shards
        let first = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("failed to claim a new directory");
        // reopening it with that same count is the ordinary restart, and the node is the same
        let again = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("failed to reopen with the same shard count");
        assert_eq!(again.node, first.node);
        assert!(!again.fresh);
        // and each reopen is one more start of the directory, on disk before it is handed out
        assert_eq!(again.incarnation, 2);
        let third = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("failed to reopen a third time");
        assert_eq!(third.incarnation, 3);
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.incarnation, 3);
    }

    /// A format 2 marker is read as format 3, with its mode inferred and no incarnation yet
    #[test]
    fn a_format_2_marker_is_upgraded_on_its_first_rewrite() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        std::fs::create_dir_all(dir.path()).expect("failed to build our storage directory");
        let node = NodeId::mint();
        let cluster = ClusterId::mint();
        // a cluster member's marker exactly as F37 wrote one
        let raw = format!(
            "{{\"format\": 2, \"shards\": 4, \"node\": \"{node}\", \"cluster\": \"{cluster}\", \
             \"layout\": 2, \"topology\": 7}}"
        );
        std::fs::write(StorageMeta::path(dir.path()), raw).expect("failed to stage our marker");
        // read, it is a member of its cluster with no starts counted
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.mode, MarkerMode::Cluster);
        assert_eq!(found.incarnation, 0);
        assert_eq!(found.format, 3);
        // claimed, it is that member's first counted start, and the file is now format 3
        let identity = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Bootstrap)
            .expect("a format 2 marker was refused");
        assert_eq!(identity.node, node);
        assert_eq!(identity.cluster, Some(cluster));
        assert_eq!(identity.mode, MarkerMode::Cluster);
        assert_eq!(identity.incarnation, 1);
        assert_eq!(identity.topology_at_claim, 7);
        let raw = std::fs::read_to_string(StorageMeta::path(dir.path())).expect("a marker");
        assert!(raw.contains("\"format\": 3"), "{raw}");
        assert!(raw.contains("\"mode\": \"cluster\""), "{raw}");
        // a standalone one the same way
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        std::fs::create_dir_all(dir.path()).expect("failed to build our storage directory");
        let raw = format!(
            "{{\"format\": 2, \"shards\": 4, \"node\": \"{node}\", \"cluster\": null, \
             \"layout\": 1, \"topology\": 0}}"
        );
        std::fs::write(StorageMeta::path(dir.path()), raw).expect("failed to stage our marker");
        let identity = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("a standalone format 2 marker was refused");
        assert_eq!(identity.mode, MarkerMode::Standalone);
        assert_eq!(identity.incarnation, 1);
    }

    /// A joiner mints a node and no cluster, adopts a cluster once, and is refused any other mode
    #[test]
    fn a_joiner_adopts_its_cluster_once() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // the claim mints an identity that belongs to nothing yet
        let joiner = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Join)
            .expect("failed to claim a joiner's directory");
        assert!(joiner.fresh);
        assert_eq!(joiner.cluster, None);
        assert_eq!(joiner.mode, MarkerMode::Joining);
        assert_eq!(joiner.incarnation, 1);
        // a joiner that never finished can be started as a joiner again, as the same node
        let again = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Join)
            .expect("failed to resume a join");
        assert_eq!(again.node, joiner.node);
        assert_eq!(again.mode, MarkerMode::Joining);
        assert_eq!(again.incarnation, 2);
        // but not as a cluster's creator, and not standalone
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect_err("a joiner's directory bootstrapped a cluster");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::JoiningDirectoryBootstrapped { node }) if node == joiner.node
        ));
        assert!(format!("{error}").contains("second cluster"), "{error}");
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect_err("a joiner's directory started standalone");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::JoiningDirectoryInStandalone { .. })
        ));
        // admission fills in the cluster, exactly once
        let cluster = ClusterId::mint();
        StorageMeta::adopt_cluster(dir.path(), cluster).expect("failed to adopt a cluster");
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.cluster, Some(cluster));
        assert_eq!(found.mode, MarkerMode::Cluster);
        assert_eq!(found.node, joiner.node);
        assert_eq!(found.incarnation, 2);
        let error = StorageMeta::adopt_cluster(dir.path(), ClusterId::mint())
            .expect_err("a member adopted a second cluster");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::MarkerNotJoining { .. })
        ));
        // and from then on it is a member, restarted with seeds or with bootstrap alike
        let member = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Join)
            .expect("failed to restart a joined member with its seeds");
        assert_eq!(member.cluster, Some(cluster));
        assert_eq!(member.mode, MarkerMode::Cluster);
        assert_eq!(member.incarnation, 3);
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to restart a joined member as a bootstrapper");
        // a standalone directory never adopts one either
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        assert!(StorageMeta::adopt_cluster(dir.path(), cluster).is_err());
        // and a standalone directory refuses a joiner's configuration, naming the migration
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Join)
            .expect_err("a standalone directory joined a cluster");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StandaloneDirectoryInCluster { .. })
        ));
    }

    /// A marker written by a format we do not understand is refused, naming what we do
    ///
    /// The shard count in a marker is only meaningful if we agree about what the fields
    /// around it mean, so the format has to be settled before the count is read. Format 1 is
    /// the case that exists in the wild: every directory written before F37.
    #[test]
    fn an_unknown_format_is_refused() {
        // get a directory nothing has written to
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        std::fs::create_dir_all(dir.path()).expect("failed to build our storage directory");
        // stage a format 1 marker, exactly as the old build wrote one
        std::fs::write(
            StorageMeta::path(dir.path()),
            b"{\n  \"format\": 1,\n  \"shards\": 4\n}",
        )
        .expect("failed to stage our marker");
        // reading it has to refuse, and say which format it could not read and which it can
        let error = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect_err("a format 1 marker started");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StorageFormatMismatch {
                found: 1,
                supported: &[2, 3]
            })
        ));
        // and the message has to say a marker is never migrated in place and where the way
        // out is, since that is what an operator holding one of these needs to know
        // ([F48](../../../docs/src/features/rolling-compatibility.md))
        let rendered = format!("{error}");
        assert!(rendered.contains("format 1"), "{rendered}");
        assert!(
            rendered.contains("never migrated")
                && rendered.contains("restore a backup or an export"),
            "{rendered}"
        );
        // a format from the future is refused the same way
        let future = StorageMeta {
            format: META_FORMAT + 1,
            ..StorageMeta::new(4, NodeId::mint(), None)
        };
        std::fs::write(
            StorageMeta::path(dir.path()),
            serde_json::to_vec_pretty(&future).expect("failed to build our marker"),
        )
        .expect("failed to stage our marker");
        let error = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect_err("an unknown marker format started");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StorageFormatMismatch { found: 4, .. })
        ));
    }

    /// A directory reopened by a different core count is a pending rehome, not a refusal
    ///
    /// ~~A directory reopened by a different shard count is refused~~ Since F47 the claim
    /// reports where the files are and where they have to go, and the pool moves them before a
    /// shard starts. The marker's `physical` moves only when the rehome finalizes, so a claim
    /// that dies before then finds the same pending rehome again.
    #[test]
    fn a_changed_core_count_is_a_pending_rehome() {
        // get a directory nothing has written to
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // claim it for some number of cores
        let first = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("failed to claim a new directory");
        assert_eq!(first.slots, 4);
        assert_eq!(first.physical, 4);
        assert_eq!(first.rehome, None);
        // reopening it with another count is a rehome from the old count to the new
        let again = StorageMeta::claim(dir.path(), 5, None, ClusterIntent::Standalone)
            .expect("a changed core count was refused");
        assert_eq!(again.node, first.node);
        assert_eq!(again.rehome, Some(PendingRehome { from: 4, to: 5 }));
        assert_eq!(again.physical, 5);
        assert_eq!(
            again.slots, 5,
            "a standalone node's slots are its executors"
        );
        // nothing moved on disk: the marker still says four until the rehome finalizes
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.physical(), 4);
        assert_eq!(found.physical, None);
        // and a third claim at five finds the same rehome pending
        let third = StorageMeta::claim(dir.path(), 5, None, ClusterIntent::Standalone)
            .expect("a pending rehome was refused");
        assert_eq!(third.rehome, Some(PendingRehome { from: 4, to: 5 }));
        // once the rehome finalizes, five is the ordinary restart and four is a rehome back
        StorageMeta::finish_rehome(dir.path(), 5).expect("failed to finish a rehome");
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.physical, Some(5));
        assert_eq!(found.shards, 4);
        let settled = StorageMeta::claim(dir.path(), 5, None, ClusterIntent::Standalone)
            .expect("the finished count was refused");
        assert_eq!(settled.rehome, None);
        let back = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Standalone)
            .expect("a rehome back was refused");
        assert_eq!(back.rehome, Some(PendingRehome { from: 5, to: 4 }));
        // a rehome back to the origin count clears the field rather than recording it
        StorageMeta::finish_rehome(dir.path(), 4).expect("failed to finish a rehome");
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.physical, None);
        // a manifest towards one count on disk refuses a start under another, by name
        let hosting = crate::server::hosting::Hosting::identity(4);
        let after = hosting.plan(2, false).expect("a plan");
        let manifest = super::super::rehome::manifest::Manifest::plan(&hosting, &after, &[], false);
        manifest.write(dir.path()).expect("a manifest");
        let error = StorageMeta::claim(dir.path(), 3, None, ClusterIntent::Standalone)
            .expect_err("a third count started over a rehome in progress");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::RehomeInProgress {
                from: 4,
                to: 2,
                configured: 3
            })
        ));
        // and resumes it under the count it was planned for
        let resumed = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect("the planned count was refused");
        assert_eq!(resumed.rehome, Some(PendingRehome { from: 4, to: 2 }));
        // an unclaimed directory has no rehome to finish
        let empty = tempfile::tempdir().expect("failed to build a temp dir");
        assert!(StorageMeta::finish_rehome(empty.path(), 1).is_err());
    }

    /// A cluster node's slots are claimed once and bound the cores it may run
    ///
    /// The default is one slot per core; `cluster.slots` above the cores reserves headroom;
    /// below them it is refused, and so is any later change to it and any core count past it.
    #[test]
    fn slots_are_claimed_once_and_bound_the_cores() {
        // one slot per core by default
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let plain = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to bootstrap");
        assert_eq!(plain.slots, 2);
        assert_eq!(plain.physical, 2);
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.shards, 2);
        assert_eq!(found.physical, None);
        // headroom: four slots on two cores, recorded as laid out on two
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let roomy = StorageMeta::claim(dir.path(), 2, Some(4), ClusterIntent::Bootstrap)
            .expect("failed to bootstrap with headroom");
        assert_eq!(roomy.slots, 4);
        assert_eq!(roomy.physical, 2);
        assert_eq!(roomy.rehome, None);
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.shards, 4);
        assert_eq!(found.physical, Some(2));
        // the same slots again is the ordinary restart, and no slots at all is too
        StorageMeta::claim(dir.path(), 2, Some(4), ClusterIntent::Bootstrap).expect("a restart");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap).expect("a restart");
        // other slots are refused by name
        let error = StorageMeta::claim(dir.path(), 2, Some(3), ClusterIntent::Bootstrap)
            .expect_err("a slot change started");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::SlotsFixed {
                claimed: 4,
                configured: 3
            })
        ));
        assert!(format!("{error}").contains("Replace"), "{error}");
        // growth up to the slots is a rehome; past them a refusal naming the ceiling
        let grown = StorageMeta::claim(dir.path(), 4, None, ClusterIntent::Bootstrap)
            .expect("growth to the slots was refused");
        assert_eq!(grown.rehome, Some(PendingRehome { from: 2, to: 4 }));
        let error = StorageMeta::claim(dir.path(), 5, None, ClusterIntent::Bootstrap)
            .expect_err("growth past the slots started");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::CoresExceedSlots { cores: 5, slots: 4 })
        ));
        // fewer slots than cores is refused at the claim
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let error = StorageMeta::claim(dir.path(), 4, Some(2), ClusterIntent::Bootstrap)
            .expect_err("fewer slots than cores were claimed");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::SlotsBelowCores { slots: 2, cores: 4 })
        ));
        assert!(
            StorageMeta::read(dir.path()).expect("a read").is_none(),
            "a refused claim wrote a marker"
        );
        // a standalone node ignores slots: its slots are its cores
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let alone = StorageMeta::claim(dir.path(), 3, Some(8), ClusterIntent::Standalone)
            .expect("failed to claim standalone");
        assert_eq!(alone.slots, 3);
    }

    /// A bootstrap mints a cluster once, and a restart keeps it rather than minting another
    #[test]
    fn a_bootstrap_mints_one_cluster_and_keeps_it() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // the first bootstrap creates the cluster
        let first = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to bootstrap a new directory");
        let cluster = first.cluster.expect("a bootstrap minted no cluster");
        // a restart with bootstrap still set is the same cluster and the same node
        let again = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to reopen a bootstrapped directory");
        assert_eq!(again.cluster, Some(cluster));
        assert_eq!(again.node, first.node);
        assert!(!again.fresh);
    }

    /// A directory claimed in one mode is refused in the other
    #[test]
    fn a_mode_change_is_refused_both_ways() {
        // a cluster directory opened standalone
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let bootstrapped = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to bootstrap");
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect_err("a cluster directory started standalone");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::ClusterDirectoryInStandalone { cluster })
                if Some(cluster) == bootstrapped.cluster
        ));
        // a standalone directory opened as a cluster member, which names the migration path
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let standalone = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect_err("a standalone directory joined a cluster");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StandaloneDirectoryInCluster { node })
                if node == standalone.node
        ));
        assert!(format!("{error}").contains("export_standalone"), "{error}");
    }

    /// A peer from another cluster is refused, and the marker is not touched by the refusal
    #[test]
    fn the_wrong_cluster_is_refused_without_a_write() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let identity = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to bootstrap");
        let before = std::fs::read(StorageMeta::path(dir.path())).expect("a marker");
        // the right cluster is accepted
        identity
            .verify_cluster(identity.cluster.expect("a cluster"))
            .expect("our own cluster was refused");
        // any other is refused, naming both
        let other = ClusterId::mint();
        let error = identity
            .verify_cluster(other)
            .expect_err("another cluster was accepted");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::WrongCluster { found, expected })
                if found == other && expected == identity.cluster
        ));
        // and the bytes on disk are exactly what they were
        let after = std::fs::read(StorageMeta::path(dir.path())).expect("a marker");
        assert_eq!(before, after);
        // a standalone directory belongs to no cluster and refuses every peer
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let standalone = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        assert!(standalone.verify_cluster(other).is_err());
    }

    /// Observing a topology rewrites that one field, never goes backwards, and survives a restart
    ///
    /// The incarnation is the other field a restart moves, and the claim above already holds
    /// it; an observation leaves it where the claim put it.
    #[test]
    fn a_topology_observation_moves_one_field() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let identity = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to bootstrap");
        // record a version
        StorageMeta::observe_topology(dir.path(), 3).expect("failed to observe a topology");
        let found = StorageMeta::read(dir.path())
            .expect("a marker")
            .expect("a marker");
        assert_eq!(found.topology, 3);
        // and nothing else moved
        assert_eq!(found.node, identity.node);
        assert_eq!(found.cluster, identity.cluster);
        assert_eq!(found.shards, 2);
        assert_eq!(found.layout, CLUSTER_LAYOUT);
        assert_eq!(found.incarnation, identity.incarnation);
        assert_eq!(found.mode, MarkerMode::Cluster);
        // going backwards is refused
        let error = StorageMeta::observe_topology(dir.path(), 2)
            .expect_err("a topology version went backwards");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::TopologyWentBackwards {
                found: 3,
                observed: 2
            })
        ));
        // the same version again is a no-op
        StorageMeta::observe_topology(dir.path(), 3).expect("a repeat observation failed");
        // and the claim that follows sees what was recorded
        let again = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Bootstrap)
            .expect("failed to reopen");
        assert_eq!(again.topology_at_claim, 3);
        // an unclaimed directory has nothing to observe into
        let empty = tempfile::tempdir().expect("failed to build a temp dir");
        assert!(StorageMeta::observe_topology(empty.path(), 1).is_err());
    }

    /// Two locks on one directory cannot both be held, and a released one can be retaken
    #[test]
    fn a_directory_lock_is_exclusive() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let first = DirectoryLock::acquire(dir.path()).expect("failed to take the lock");
        assert!(first.path().ends_with(LOCK_FILE));
        // `flock` is per open file description, so a second descriptor in this process is as
        // much another holder as another process would be
        let error = DirectoryLock::acquire(dir.path())
            .expect_err("a second lock on one directory was taken");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StorageDirectoryLocked { .. })
        ));
        // releasing the first frees the directory
        drop(first);
        DirectoryLock::acquire(dir.path()).expect("failed to retake a released lock");
    }

    /// A storage directory that cannot be created is refused with the path that failed
    ///
    /// Before [Resolved #126](../../../docs/src/appendix/resolved/storage-directory-unusable.md)
    /// this was a bare `IO(PermissionDenied)` that never said which directory it was about.
    #[test]
    fn an_unusable_storage_directory_names_its_path() {
        use std::os::unix::fs::PermissionsExt;
        // root ignores directory permissions, so there is nothing to refuse
        // SAFETY: `geteuid` reads the calling process's effective uid and cannot fail
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        // a parent nobody may write into, standing in for `/opt`
        let parent = tempfile::tempdir().expect("failed to build a temp dir");
        std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(0o555))
            .expect("failed to make the parent read only");
        let root = parent.path().join("shoal");
        let error = DirectoryLock::acquire(&root);
        // give the permission back before asserting, so a failure still cleans up
        std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(0o755))
            .expect("failed to make the parent writable again");
        // the refusal names the directory that could not be created, and keeps the os error
        match error {
            Err(ServerError::Shoal(ShoalError::StorageDirectoryUnusable { path, error })) => {
                assert_eq!(path, root);
                assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
            }
            Err(other) => panic!("refused without naming the directory: {other:?}"),
            Ok(_) => panic!("a lock was taken under a read only parent"),
        }
    }

    /// A second storage root that cannot be created is refused with its path too
    ///
    /// A configuration can point its throughput writer somewhere other than its primary root,
    /// and the mirror is the first write that root sees
    /// ([Resolved #126](../../../docs/src/appendix/resolved/storage-directory-unusable.md)).
    #[test]
    fn an_unusable_mirror_root_names_its_path() {
        use std::os::unix::fs::PermissionsExt;
        // root ignores directory permissions, so there is nothing to refuse
        // SAFETY: `geteuid` reads the calling process's effective uid and cannot fail
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        // claim a primary root the ordinary way
        let primary = tempfile::tempdir().expect("failed to build a temp dir");
        let identity = StorageMeta::claim(primary.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim the primary");
        let meta = StorageMeta::read(primary.path())
            .expect("failed to read the primary")
            .expect("the claim wrote no marker");
        assert_eq!(meta.node, identity.node);
        // a second root under a parent nobody may write into
        let parent = tempfile::tempdir().expect("failed to build a temp dir");
        std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(0o555))
            .expect("failed to make the parent read only");
        let other = parent.path().join("throughput");
        let roots = [primary.path().to_path_buf(), other.clone()];
        let result = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone);
        // give the permission back before asserting, so a failure still cleans up
        std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(0o755))
            .expect("failed to make the parent writable again");
        // the refusal names the second root, not the primary
        match result {
            Err(ServerError::Shoal(ShoalError::StorageDirectoryUnusable { path, error })) => {
                assert_eq!(path, other);
                assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
            }
            Err(other) => panic!("refused without naming the root: {other:?}"),
            Ok(_) => panic!("a marker was mirrored under a read only parent"),
        }
    }

    /// A second root takes a mirror of the primary's marker, and keeps it across a claim
    ///
    /// Before [Resolved #43](../../../docs/src/appendix/resolved/marker-every-root.md) a root a
    /// table was pointed at carried no marker at all, so nothing guarded it. Since
    /// [Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md) the
    /// primary lists the roots it mirrored onto.
    #[test]
    fn a_second_root_is_mirrored_with_the_same_identity() {
        let primary = tempfile::tempdir().expect("failed to build a temp dir");
        let other = tempfile::tempdir().expect("failed to build a temp dir");
        let roots = [primary.path().to_path_buf(), other.path().to_path_buf()];
        // the primary is claimed, and the other root nothing has written takes a mirror
        let identity = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        let claimed = StorageMeta::read(primary.path())
            .expect("no metadata")
            .expect("no marker");
        let mirrored = StorageMeta::read(other.path())
            .expect("no metadata")
            .expect("no mirror written");
        assert_eq!(mirrored.node, identity.node);
        assert_eq!(mirrored, claimed);
        // and the primary lists the root it mirrored onto
        assert_eq!(claimed.roots, vec![other.path().to_path_buf()]);
        // a reclaim of the primary moves the incarnation; the mirror follows it
        StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect("failed to reclaim");
        let reclaimed = StorageMeta::read(primary.path())
            .expect("no metadata")
            .expect("no marker");
        assert_eq!(reclaimed.incarnation, 2);
        let refreshed = StorageMeta::read(other.path())
            .expect("no metadata")
            .expect("no mirror");
        assert_eq!(refreshed, reclaimed);
        // a joiner's mirror written before admission names no cluster, and is refreshed once
        // the primary does
        let joiner = tempfile::tempdir().expect("failed to build a temp dir");
        let joiner_root = tempfile::tempdir().expect("failed to build a temp dir");
        let joiner_roots = [
            joiner.path().to_path_buf(),
            joiner_root.path().to_path_buf(),
        ];
        StorageMeta::claim_roots(&joiner_roots, 2, None, ClusterIntent::Join)
            .expect("failed to join");
        let cluster = ClusterId::mint();
        StorageMeta::adopt_cluster(joiner.path(), cluster).expect("failed to adopt");
        StorageMeta::claim_roots(&joiner_roots, 2, None, ClusterIntent::Join)
            .expect("a mirror from before admission was refused");
        assert_eq!(
            StorageMeta::read(joiner_root.path())
                .expect("no metadata")
                .expect("no mirror")
                .cluster,
            Some(cluster)
        );
    }

    /// A second root written by another server is refused, naming both, and nothing is written
    #[test]
    fn a_second_root_written_by_another_node_is_refused() {
        let ours = tempfile::tempdir().expect("failed to build a temp dir");
        let theirs = tempfile::tempdir().expect("failed to build a temp dir");
        // two servers, each with a root of its own
        StorageMeta::claim(ours.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        StorageMeta::claim(theirs.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        let claimed = StorageMeta::read(ours.path())
            .expect("no metadata")
            .expect("no marker");
        let ours_before = std::fs::read(StorageMeta::path(ours.path())).expect("a marker");
        let before = std::fs::read(StorageMeta::path(theirs.path())).expect("a marker");
        // their root as our table's root: another node
        let roots = [ours.path().to_path_buf(), theirs.path().to_path_buf()];
        let error = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect_err("another server's root was taken as ours");
        assert!(
            matches!(
                &error,
                ServerError::Shoal(ShoalError::StorageRootMismatch { root, found, expected })
                    if root == theirs.path()
                        && found.contains(&StorageMeta::read(theirs.path()).unwrap().unwrap().node.to_string())
                        && expected.contains(&claimed.node.to_string())
            ),
            "{error:?}"
        );
        // and the refusal wrote nothing over their marker, nor bumped ours
        let after = std::fs::read(StorageMeta::path(theirs.path())).expect("a marker");
        assert_eq!(before, after);
        let ours_after = std::fs::read(StorageMeta::path(ours.path())).expect("a marker");
        assert_eq!(ours_before, ours_after);
        // the same node at another slot count is refused too: a cluster root laid out for
        // another count is another server's data
        let cluster = tempfile::tempdir().expect("failed to build a temp dir");
        let cluster_root = tempfile::tempdir().expect("failed to build a temp dir");
        let cluster_roots = [
            cluster.path().to_path_buf(),
            cluster_root.path().to_path_buf(),
        ];
        StorageMeta::claim_roots(&cluster_roots, 2, Some(4), ClusterIntent::Bootstrap)
            .expect("failed to bootstrap");
        let mut narrower = StorageMeta::read(cluster_root.path())
            .expect("no metadata")
            .expect("no mirror");
        narrower.shards = 2;
        std::fs::write(
            StorageMeta::path(cluster_root.path()),
            serde_json::to_vec_pretty(&narrower).expect("a marker serializes"),
        )
        .expect("failed to stage the narrower mirror");
        assert!(matches!(
            StorageMeta::claim_roots(&cluster_roots, 2, Some(4), ClusterIntent::Bootstrap),
            Err(ServerError::Shoal(ShoalError::StorageRootMismatch { .. }))
        ));
    }

    /// An empty directory is one holding only what a start writes for itself
    ///
    /// The lock is taken before the claim looks, a staged marker is what a crash during a
    /// marker's write leaves, and `lost+found` is the top of a freshly made ext4 filesystem: a
    /// directory holding those and nothing else is claimed.
    #[test]
    fn an_empty_directory_ignores_the_lock_the_staged_marker_and_lost_found() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let _lock = DirectoryLock::acquire(dir.path()).expect("failed to lock");
        std::fs::write(dir.path().join(META_TEMP_FILE), b"{").expect("a staged marker");
        std::fs::create_dir(dir.path().join("lost+found")).expect("a lost+found");
        let identity = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect("a directory holding only what a start writes was refused");
        assert!(identity.fresh);
    }

    /// A root holding files and no marker is refused, naming what it holds, and is not written
    ///
    /// [Resolved #46](../../../docs/src/appendix/resolved/unmarked-directory-refused.md): "has
    /// no marker" was taken to mean "has never been written to", so somebody's data was
    /// claimed under a new identity.
    #[test]
    fn an_unmarked_root_is_refused_naming_what_it_holds() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        for name in ["wal", "Note", "Shard-0-active", "a", "b", "c", "d"] {
            std::fs::write(dir.path().join(name), b"data").expect("a file");
        }
        let error = StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone)
            .expect_err("a directory of files with no marker was claimed");
        match error {
            ServerError::Shoal(ShoalError::StorageDirectoryNotEmpty { path, found, more }) => {
                assert_eq!(path, dir.path());
                assert_eq!(found, vec!["Note", "Shard-0-active", "a", "b", "c"]);
                assert_eq!(more, 2);
            }
            other => panic!("refused for another reason: {other:?}"),
        }
        assert_eq!(StorageMeta::read(dir.path()).expect("a read"), None);
        // the same refusal for a root other than the primary, and the primary is left unmarked
        let primary = tempfile::tempdir().expect("failed to build a temp dir");
        let roots = [primary.path().to_path_buf(), dir.path().to_path_buf()];
        let error = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect_err("another root of files with no marker was claimed");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StorageDirectoryNotEmpty { ref path, .. })
                if path == dir.path()
        ));
        assert_eq!(StorageMeta::read(primary.path()).expect("a read"), None);
    }

    /// A root added to an established node's configuration is mirrored, and one it wrote to is
    /// refused once it is found empty
    ///
    /// Both are empty directories under a marked primary; the primary's list of the roots it
    /// mirrored onto is what tells a new root from a wiped one.
    #[test]
    fn a_root_added_to_an_established_node_is_mirrored() {
        let primary = tempfile::tempdir().expect("failed to build a temp dir");
        let first = tempfile::tempdir().expect("failed to build a temp dir");
        let added = tempfile::tempdir().expect("failed to build a temp dir");
        // an established node with one other root
        let roots = [primary.path().to_path_buf(), first.path().to_path_buf()];
        let identity = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect("failed to claim");
        // a root the configuration has just added is new, and is mirrored and listed
        let grown = [
            primary.path().to_path_buf(),
            first.path().to_path_buf(),
            added.path().to_path_buf(),
        ];
        StorageMeta::claim_roots(&grown, 2, None, ClusterIntent::Standalone)
            .expect("an added root was refused");
        let mirror = StorageMeta::read(added.path())
            .expect("no metadata")
            .expect("the added root was not mirrored");
        assert_eq!(mirror.node, identity.node);
        let listed = StorageMeta::read(primary.path())
            .expect("no metadata")
            .expect("no marker")
            .roots;
        assert_eq!(listed, grown[1..].to_vec());
        // the first root wiped is refused by name, and nothing is written
        std::fs::remove_file(StorageMeta::path(first.path())).expect("the mirror is there");
        let before = std::fs::read(StorageMeta::path(primary.path())).expect("a marker");
        let error = StorageMeta::claim_roots(&grown, 2, None, ClusterIntent::Standalone)
            .expect_err("a wiped root was claimed again");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::StorageRootEmptied { ref root, node })
                if root == first.path() && node == identity.node
        ));
        let after = std::fs::read(StorageMeta::path(primary.path())).expect("a marker");
        assert_eq!(before, after);
    }

    /// A claim stopped after the primary's marker and before its mirrors is finished by the next
    ///
    /// The list of roots is written last, so a crash between the primary's marker and a mirror
    /// leaves the other root empty and unlisted, which the next claim takes as new.
    #[test]
    fn a_claim_stopped_before_its_mirrors_is_finished_by_the_next() {
        let primary = tempfile::tempdir().expect("failed to build a temp dir");
        let other = tempfile::tempdir().expect("failed to build a temp dir");
        // the primary alone, as a claim stopped before its mirrors leaves it
        let identity = StorageMeta::claim(primary.path(), 2, None, ClusterIntent::Standalone)
            .expect("failed to claim the primary");
        // the next claim, of both roots, mirrors the other and lists it
        let roots = [primary.path().to_path_buf(), other.path().to_path_buf()];
        let again = StorageMeta::claim_roots(&roots, 2, None, ClusterIntent::Standalone)
            .expect("a claim stopped before its mirrors could not be finished");
        assert_eq!(again.node, identity.node);
        assert!(!again.fresh);
        assert_eq!(
            StorageMeta::read(other.path())
                .expect("no metadata")
                .expect("no mirror")
                .node,
            identity.node
        );
    }

    /// A topology observed while a rehome finishes keeps the rehome's executor count, and the
    /// rehome keeps the topology (item 186)
    ///
    /// The control thread records every topology version it observes in the marker, and it is
    /// running while the pool rehomes the files: two read-modify-writes of one file on two
    /// threads. The one that read first and wrote last put back what the other had changed, so a
    /// finished rehome's count was lost and the next start saw no change of count.
    #[test]
    fn a_topology_observed_during_a_rehome_keeps_its_count() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let root = dir.path().to_path_buf();
        StorageMeta::claim(&root, 4, None, ClusterIntent::Standalone).expect("a claim");
        for round in 1..=200u64 {
            // the rehome's end and a topology version, at once, from two threads
            let physical = if round % 2 == 0 { 4 } else { 2 };
            let rehome = {
                let root = root.clone();
                std::thread::spawn(move || StorageMeta::finish_rehome(&root, physical))
            };
            let observe = {
                let root = root.clone();
                std::thread::spawn(move || StorageMeta::observe_topology(&root, round))
            };
            rehome.join().expect("the rehome thread").expect("a rehome");
            observe.join().expect("the observer").expect("an observation");
            let found = StorageMeta::read(&root).expect("a marker").expect("a marker");
            assert_eq!(found.physical(), physical, "round {round} lost the rehome's count");
            assert_eq!(found.topology, round, "round {round} lost the topology");
        }
    }

    /// A standalone directory's first start records every persistent table at its row
    ///
    /// Item 503: the marker records each table's own fingerprint the first time a build serves it,
    /// written once and read back as it was written.
    #[test]
    fn a_fresh_record_takes_every_served_table() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a claim");
        // a claim alone records nothing, since it knows no schema
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert!(found.tables.is_empty(), "a claim recorded tables: {:?}", found.tables);
        // a build's first start records both its tables
        StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("People", 2)])
            .expect("a fresh record refused");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(
            found.tables,
            BTreeMap::from([("Movies".to_string(), 1), ("People".to_string(), 2)])
        );
        // and the same build again is the ordinary restart, judged and not rewritten
        let before = std::fs::read(StorageMeta::path(dir.path())).expect("the marker's bytes");
        StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("People", 2)])
            .expect("the same build refused");
        let after = std::fs::read(StorageMeta::path(dir.path())).expect("the marker's bytes");
        assert_eq!(before, after, "an unchanged record rewrote the marker");
    }

    /// A table served at another row than it was recorded as is refused by name, the record kept
    ///
    /// Item 503: every changed table is named in one refusal with the fingerprint it was written
    /// as and the one served, and nothing is written, not even a table the same build appends.
    #[test]
    fn a_changed_table_is_refused_by_name_and_the_record_kept() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a claim");
        StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("People", 2), ("Credits", 3)])
            .expect("a fresh record refused");
        let recorded = StorageMeta::read(dir.path()).expect("a marker").expect("a marker").tables;
        // two tables changed, one kept, one appended
        let error = StorageMeta::record_tables(
            dir.path(),
            &[("Movies", 10), ("People", 2), ("Credits", 30), ("Ratings", 4)],
        )
        .expect_err("a changed row started");
        match &error {
            ServerError::Shoal(ShoalError::TableRowChanged { tables }) => assert_eq!(
                tables,
                &vec![("Movies".to_string(), 1, 10), ("Credits".to_string(), 3, 30)]
            ),
            other => panic!("a changed row was refused for another reason: {other}"),
        }
        // the message names each, and says the two ways past it
        let rendered = format!("{error}");
        assert!(
            rendered.contains("table Movies was written as 0x0000000000000001")
                && rendered.contains("serves it as 0x000000000000000a")
                && rendered.contains("table Credits was written as")
                && !rendered.contains("People")
                && rendered.contains("with the build that wrote it")
                && rendered.contains("load its rows again"),
            "{rendered}"
        );
        // and nothing was written, the appended table included
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(found.tables, recorded, "a refusal moved the record");
        // the pure judgement agrees
        assert!(found.judge_tables(&[("Movies", 10)]).is_err());
        assert_eq!(found.judge_tables(&[("Movies", 1)]).expect("the same row"), recorded);
    }

    /// A table appended to a schema is recorded beside the others, and one dropped from it is kept
    ///
    /// Item 503: a recorded table a build no longer serves is never forgotten, so a later build
    /// that brings it back at another row is still refused.
    #[test]
    fn an_appended_table_is_added_and_a_dropped_one_kept() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a claim");
        StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("People", 2)])
            .expect("a fresh record refused");
        // a build that drops People and appends Ratings starts, and records Ratings
        StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("Ratings", 4)])
            .expect("an appended table refused");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(
            found.tables,
            BTreeMap::from([
                ("Movies".to_string(), 1),
                ("People".to_string(), 2),
                ("Ratings".to_string(), 4)
            ]),
            "the dropped table was forgotten or the appended one not recorded"
        );
        // a build that brings People back at another row is refused
        let error = StorageMeta::record_tables(dir.path(), &[("Movies", 1), ("People", 20)])
            .expect_err("a dropped table brought back at another row started");
        assert!(matches!(
            error,
            ServerError::Shoal(ShoalError::TableRowChanged { ref tables })
                if tables == &vec![("People".to_string(), 2, 20)]
        ));
    }

    /// A marker written before item 503 holds no record, reads as none, and adopts the build's
    ///
    /// Every directory from before the item: the field is absent, the format is the same 3, and the
    /// first start records its build's tables rather than refusing anything.
    #[test]
    fn a_marker_with_no_record_reads_as_none_and_adopts() {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a claim");
        // the marker as a build before the item wrote it: no `tables` key at all
        let raw = std::fs::read_to_string(StorageMeta::path(dir.path())).expect("the marker");
        assert!(!raw.contains("\"tables\""), "an empty record was written: {raw}");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert!(found.tables.is_empty());
        assert_eq!(found.format, META_FORMAT);
        // its first start adopts the build's tables
        StorageMeta::record_tables(dir.path(), &[("Movies", 7)]).expect("an old marker refused");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(found.tables, BTreeMap::from([("Movies".to_string(), 7)]));
        assert_eq!(found.format, META_FORMAT, "a record moved the format");
        // and a restart's claim keeps it, since the claim carries every field it read
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a reopen");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(found.tables, BTreeMap::from([("Movies".to_string(), 7)]));
    }

    /// A marker written before F198 holds no pool's writes and no consumer's kind, reads as every
    /// pool committed and every consumer a bucket, and records both at its next start; a start
    /// that changes either is refused by name and leaves the marker as it was
    ///
    /// Backs `pools_committed_by_the_previous_build_read_committed` and
    /// `a_pools_write_policy_never_changes` (F198).
    #[test]
    fn a_marker_written_before_writes_reads_every_pool_committed() {
        use crate::shared::pools::{BindingSpec, PoolSpec, Redundancy};
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        StorageMeta::claim(dir.path(), 2, None, ClusterIntent::Standalone).expect("a claim");
        // the marker as e91c3385 wrote it for a node that had bound Posters: consumers, and no key
        // F198 adds
        let path = StorageMeta::path(dir.path());
        let mut raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).expect("the marker")).expect("json");
        raw["consumers"] = serde_json::json!({"Posters": 1});
        std::fs::write(&path, serde_json::to_vec_pretty(&raw).expect("json")).expect("a write");
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert!(found.pool_writes.is_empty() && found.consumer_kinds.is_empty());
        assert_eq!(found.consumers, BTreeMap::from([("Posters".to_string(), 1)]));
        // its next start binds Posters as the bucket it was, and records fast as committed
        let mut objects = PoolsConf::default();
        objects.pools.insert("fast".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(1)));
        objects.buckets.insert("Posters".to_string(), BindingSpec { pool: "fast".to_string() });
        let policy = StorageMeta::mint_consumers(dir.path(), &objects).expect("an old marker refused");
        assert_eq!(policy.bindings["Posters"].consumer, 1);
        assert_eq!(policy.bindings["Posters"].kind, ConsumerKind::Bucket);
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(found.pool_writes, BTreeMap::from([("fast".to_string(), PoolWrites::Committed)]));
        assert!(found.consumer_kinds.is_empty(), "a bucket's kind was written");
        assert_eq!(found.format, META_FORMAT, "a record moved the format");
        let recorded = std::fs::read(&path).expect("the marker");
        // a start that gives fast other writes is refused naming it, and writes nothing
        let mut flipped = objects.clone();
        flipped.pools.insert("fast".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(1)).attached());
        flipped.pools.insert("other".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(1)));
        flipped.buckets.insert("Posters".to_string(), BindingSpec { pool: "other".to_string() });
        let refusal = format!("{:?}", StorageMeta::mint_consumers(dir.path(), &flipped).expect_err("fast flipped"));
        assert!(refusal.contains("storage pool fast's writes are committed and never change"), "{refusal}");
        assert_eq!(std::fs::read(&path).expect("the marker"), recorded, "a refused start wrote");
        // and so is one that binds Posters as a volume set
        let mut moved = objects.clone();
        moved.pools.insert("blocks".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(1)).attached());
        moved.buckets.clear();
        moved.volumes.insert("Posters".to_string(), BindingSpec { pool: "blocks".to_string() });
        let refusal = format!("{:?}", StorageMeta::mint_consumers(dir.path(), &moved).expect_err("Posters moved"));
        assert!(refusal.contains("Posters was given its consumer id as a bucket"), "{refusal}");
        assert_eq!(std::fs::read(&path).expect("the marker"), recorded, "a refused start wrote");
        // a volume set new to it is given the next id, and its kind recorded
        let mut added = objects.clone();
        added.pools.insert("blocks".to_string(), PoolSpec::new("ssd", Redundancy::Replicas(1)).attached());
        added.volumes.insert("VmDisks".to_string(), BindingSpec { pool: "blocks".to_string() });
        let policy = StorageMeta::mint_consumers(dir.path(), &added).expect("a new volume set");
        assert_eq!(policy.bindings["VmDisks"].consumer, 2);
        let found = StorageMeta::read(dir.path()).expect("a marker").expect("a marker");
        assert_eq!(found.consumer_kinds, BTreeMap::from([("VmDisks".to_string(), ConsumerKind::VolumeSet)]));
        assert_eq!(found.pool_writes["blocks"], PoolWrites::Attached);
    }
}
