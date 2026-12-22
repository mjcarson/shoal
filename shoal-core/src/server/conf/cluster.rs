//! The `cluster:` block: what makes a server a member of a cluster rather than a node on its own
//!
//! Absent, the server is standalone and byte for byte what it was before
//! [F37](../../../../docs/src/features/node-identity-control-plane.md): no control thread, no
//! group, no listener, no identity beyond the one the marker mints. Present, it names how the
//! node was created (`bootstrap`), where it can be reached, which core its control thread owns,
//! and the replication policy the bootstrap seeds into the cluster's state.
//!
//! # Local settings against cluster policy
//!
//! [C1](../../../../docs/src/distributed/node-identity.md) separates the two and this block holds
//! both, which is worth being clear about. `advertise`, `port`, `control_port`,
//! `client_advertise`, `control_core`, `control_core_shared`, `weight`, `lead_weight` and
//! `failure_domains` are *this node's*, and every node's differ. `control_voters`, `replication_factor`, `write_consistency`,
//! `read_consistency`, `failure_detector`, `primary_failover_after`, `auto_remove_after` and
//! `admins` are the *cluster's*: the node that bootstraps writes them into the control state as
//! [`BootstrapPolicy`], and after that a change is a versioned admin operation rather than an
//! edit to a file. A joiner's copy of them is ignored, so no node can weaken the cluster's quorum
//! by editing its own YAML. At M1 there is no joiner, so the whole block is read by the one node
//! there is, and the policy is recorded and reported rather than enforced.
//!
//! # What is refused rather than ignored
//!
//! A setting this build does not act on yet is refused at startup by [`Cluster::validate`],
//! naming the milestone that delivers it. That is the difference between a configuration that
//! describes the server and one that describes a wish: a file that says `seeds:` and starts a
//! node that never contacts them has lied to whoever wrote it.

use serde::{Deserialize, Serialize};
use std::time::Duration;

use super::super::errors::ShoalError;
use super::super::ServerError;
use crate::shared::domains::FailureDomains;
use crate::shared::grants::Grants;
use crate::shared::pools::{ObjectPolicy, PoolsConf};
use crate::shared::identity::NodeId;
use crate::shared::protocol::{MIN_PEER_VERSION, PROTOCOL_VERSION};
use crate::utils;

/// The certificate a node presents to its peers and the authority it checks theirs against
///
/// The proto crate's shape, re-exported so that a config names one type and the peer lanes build
/// their TLS from the same struct they were configured with.
pub use crate::shared::tls::PeerTlsOptions as PeerTls;

/// The default data peer port
fn default_peer_port() -> u16 {
    12001
}

/// The default control listener port
fn default_control_port() -> u16 {
    12002
}

/// The default number of control voters
fn default_control_voters() -> u32 {
    3
}

/// The default replication factor
fn default_replication_factor() -> u32 {
    3
}

/// The default write consistency
fn default_write_consistency() -> Consistency {
    Consistency::Quorum
}

/// The default read consistency
fn default_read_consistency() -> Consistency {
    Consistency::One
}

/// The default base data election timeout
fn default_primary_failover_after() -> DurationSpec {
    DurationSpec::from(Duration::from_secs(5))
}

/// The default grace before a Down node is removed automatically
fn default_auto_remove_after() -> Option<DurationSpec> {
    Some(DurationSpec::from(Duration::from_secs(30 * 60)))
}

/// The default failure detector interval
fn default_detector_interval_ms() -> u64 {
    500
}

/// The default phi accrual threshold
fn default_phi_threshold() -> f64 {
    8.0
}

/// The default number of report arrivals the detector keeps per node
fn default_detector_window() -> usize {
    100
}

/// The default number of arrivals the detector needs before it will suspect anybody
fn default_detector_min_samples() -> usize {
    5
}

/// A consistency level a write waits for or a read is served at
///
/// The two the bootstrap policy names. `Quorum` for writes is P3's durable quorum; `One` for
/// reads is the local read the contract permits and M5 gives a name to. Neither is enforced at
/// M1, where every read and write is local; they are recorded so that the policy a cluster was
/// created with is on record before anything acts on it.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consistency {
    /// One replica: the local one for a read, any acknowledgement for a write
    One,
    /// A majority of the replicas
    Quorum,
    /// Every replica
    All,
}

impl Consistency {
    /// The lowercase name of this level, which is what the benchmark artifact records
    pub fn as_str(&self) -> &'static str {
        match self {
            Consistency::One => "one",
            Consistency::Quorum => "quorum",
            Consistency::All => "all",
        }
    }
}

/// A duration written the way a person writes one: `40us`, `500ms`, `5s`, `30m`, `2h`
///
/// Its own type rather than a `u64` of milliseconds so that the file reads the way C1's block
/// is written, and so that a bare number - which could be any unit - is refused. No dependency:
/// the grammar is a number and one of five suffixes, microseconds since a scan's poll budget
/// ([O224](../../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurationSpec(pub Duration);

impl DurationSpec {
    /// Parse a duration from its written form
    ///
    /// # Arguments
    ///
    /// * `text` - The written form, a whole number followed by `us`, `ms`, `s`, `m` or `h`
    ///
    /// # Errors
    ///
    /// Refuses anything without a suffix, with an unknown suffix, or without a whole number.
    pub fn parse(text: &str) -> Result<Self, String> {
        // the suffix is whatever is not a digit, and it decides the unit
        let text = text.trim();
        let split = text
            .find(|character: char| !character.is_ascii_digit())
            .ok_or_else(|| format!("{text:?} has no unit; write it as 40us, 500ms, 5s, 30m or 2h"))?;
        let (number, unit) = text.split_at(split);
        let number: u64 = number
            .parse()
            .map_err(|_| format!("{text:?} does not start with a whole number"))?;
        // one of five units, and nothing else
        let duration = match unit {
            "us" => Duration::from_micros(number),
            "ms" => Duration::from_millis(number),
            "s" => Duration::from_secs(number),
            "m" => Duration::from_secs(number * 60),
            "h" => Duration::from_secs(number * 60 * 60),
            other => return Err(format!("{text:?} has unit {other:?}; use us, ms, s, m or h")),
        };
        Ok(DurationSpec(duration))
    }

    /// The duration this spells
    pub fn duration(&self) -> Duration {
        self.0
    }
}

impl From<Duration> for DurationSpec {
    /// Wrap a duration
    fn from(duration: Duration) -> Self {
        DurationSpec(duration)
    }
}

impl std::fmt::Display for DurationSpec {
    /// Write the duration back in the largest unit that divides it exactly
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let micros = self.0.as_micros();
        // largest unit first, so thirty minutes reads as 30m and not 1800000ms
        for (unit, suffix) in [(3_600_000_000, "h"), (60_000_000, "m"), (1_000_000, "s"), (1_000, "ms")] {
            if micros > 0 && micros % unit == 0 {
                return write!(f, "{}{suffix}", micros / unit);
            }
        }
        // nothing reads as it always did, and what is no whole millisecond in microseconds (O224)
        if micros == 0 {
            return write!(f, "0ms");
        }
        write!(f, "{micros}us")
    }
}

impl Serialize for DurationSpec {
    /// Serialize as the written form
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DurationSpec {
    /// Deserialize from the written form
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        DurationSpec::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// The failure detector's settings
///
/// Phi accrual, the shape [C3](../../../../docs/src/distributed/membership.md) describes and
/// [F39](../../../../docs/src/features/membership.md) built: every member sends the control
/// leader a status report every `interval_ms`, the leader keeps the last `window` arrival
/// intervals per member, and once it has `min_samples` of them it computes how unlikely the
/// current silence is against that distribution; past `phi_threshold` it commits `Down`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FailureDetector {
    /// How often a member reports to the leader, in milliseconds
    #[serde(default = "default_detector_interval_ms")]
    pub interval_ms: u64,
    /// The suspicion level at which a node is called Down
    #[serde(default = "default_phi_threshold")]
    pub phi_threshold: f64,
    /// How many arrival intervals the leader keeps per member
    #[serde(default = "default_detector_window")]
    pub window: usize,
    /// How many arrivals the leader needs from a member before it will suspect it
    ///
    /// A fresh leader starts with none, so no verdict is reached on stale evidence.
    #[serde(default = "default_detector_min_samples")]
    pub min_samples: usize,
}

impl Default for FailureDetector {
    /// The defaults C1's block writes down
    fn default() -> Self {
        FailureDetector {
            interval_ms: default_detector_interval_ms(),
            phi_threshold: default_phi_threshold(),
            window: default_detector_window(),
            min_samples: default_detector_min_samples(),
        }
    }
}

/// Where this node dials one member, if not where that member advertises itself
///
/// For a network where a member's advertised address is not the one this node can reach it at
/// - a split horizon, a NAT, or a test's fault proxy standing in one direction between two
/// nodes ([F39](../../../../docs/src/features/membership.md)). Either lane may be overridden
/// alone; an absent one dials what the member advertises.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct DialOverride {
    /// Where to dial that member's control lane
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<String>,
    /// Where to dial that member's data and bulk lanes
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
}

/// The byte bounds and timers of the peer lanes
///
/// Every queue between this node and a peer is bounded in bytes, and every wait has a deadline.
/// The bounds are what make one slow peer's cost a number rather than the node's whole memory;
/// the deadline is what turns a peer that never answers into an answer the client can act on.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Transport {
    /// The most bytes queued to one peer on the data lane before forwards are shed
    #[serde(
        default = "default_data_queue_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub data_queue_bytes: usize,
    /// The most bytes queued to one peer on the control lane before RPCs are refused
    #[serde(
        default = "default_control_queue_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub control_queue_bytes: usize,
    /// The most bytes queued to one peer on the bulk lane before chunks are shed
    #[serde(
        default = "default_bulk_queue_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub bulk_queue_bytes: usize,
    /// The most bytes queued to one peer on the replication lane before RPCs are refused
    ///
    /// A refused append is one openraft retries; the bound is what keeps a follower that is
    /// not reading from holding a shard's memory ([F40](../../../../docs/src/features/replication.md)).
    #[serde(
        default = "default_replication_queue_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub replication_queue_bytes: usize,
    /// The most bytes queued to one slice of a peer on the object lane before chunk requests
    /// are refused
    ///
    /// A refused stage counts its holder missed; the bound is what keeps a holder that stopped
    /// reading from holding a node's memory, and is the lane's alone, so a stalled holder never
    /// holds a vote, a forward or a snapshot chunk ([F86](../../../../docs/src/features/replicated-pools.md)).
    #[serde(
        default = "default_object_queue_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub object_queue_bytes: usize,
    /// The most forwarded bytes one peer connection may have in hand, unanswered
    ///
    /// Past this the connection stops reading, so the peer's own queue fills and sheds rather
    /// than this node's memory growing with what it has not answered yet.
    #[serde(
        default = "default_inflight_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub inflight_bytes: usize,
    /// How long a forwarded query is waited on before its outcome is reported unknown
    #[serde(default = "default_forward_timeout")]
    pub forward_timeout: DurationSpec,
    /// How long a read sent over an object lane is waited on before it is refused unanswered, so
    /// its reader asks another holder or decodes without it
    ///
    /// Only a reader's read is bounded: a rebuild's, a move's and a scrub's wait behind their
    /// holder's foreground and their device's ceiling, and a write is decided by its row. A read
    /// whose answer did not come waited until the run that sent it ended
    /// ([item 316](../../../../docs/src/appendix/resolved/unanswered-read-bound.md)).
    #[serde(default = "default_object_read_timeout")]
    pub object_read_timeout: DurationSpec,
    /// The shortest wait before a lost link is dialled again
    #[serde(default = "default_reconnect_min")]
    pub reconnect_min: DurationSpec,
    /// The longest wait before a lost link is dialled again, which the backoff grows to
    #[serde(default = "default_reconnect_max")]
    pub reconnect_max: DurationSpec,
    /// How long a peer has to finish its handshake
    #[serde(default = "default_handshake_timeout")]
    pub handshake_timeout: DurationSpec,
    /// How long data sent on a peer connection may go unacknowledged before the connection is
    /// aborted and dialled again (`TCP_USER_TIMEOUT`)
    ///
    /// A partition that drops packets leaves a connection open with its retransmission timer
    /// doubling, and after the heal nothing moves until that timer next fires: 48 s after a
    /// 60 s cut on the lab. Aborted and dialled again, the link is back within a dial
    /// ([Resolved #181](../../../../docs/src/appendix/resolved/partition-retransmit-backoff.md)).
    /// Zero leaves the kernel's default, which gives up after about fifteen minutes.
    #[serde(default = "default_unacked_timeout")]
    pub unacked_timeout: DurationSpec,
    /// How long a peer connection may carry nothing before the kernel probes whether its peer is
    /// still there (`SO_KEEPALIVE`, `TCP_KEEPIDLE`)
    ///
    /// The unacknowledged timeout bounds only data this node sent, so a connection that owes
    /// nothing, its requests sent and its peer gone, was never noticed. Probed, a vanished peer
    /// leaves the probes unanswered, and the kernel aborts the connection once they go
    /// unacknowledged for `unacked_timeout`, so its link goes down and every request it carried
    /// is refused by name ([Resolved #310](../../../../docs/src/appendix/resolved/peer-connections-keepalive.md)).
    /// Zero leaves keepalive off.
    #[serde(default = "default_keepalive")]
    pub keepalive: DurationSpec,
    /// The least a replication or control lane waits before it sends lost data again
    /// (`TCP_RTO_MIN_US`)
    ///
    /// A round's frame is one segment since the glommio fork's vectored write (F106), and the
    /// kernel probes a lone segment's loss only after two round trips and this minimum. At the
    /// kernel's 200 ms, a frame a full link dropped held a strong read's round about that long
    /// where its trip took a few milliseconds
    /// ([Resolved #304](../../../../docs/src/appendix/resolved/lone-frame-loss-probe.md)). The
    /// lanes of bytes and a client's connections keep the kernel's, since a connection idle past
    /// its timeout restarts its window. The timeout still follows each lane's round trip above it.
    /// From 2 ms to 200 ms, what the kernel takes; zero leaves the kernel's default.
    #[serde(default = "default_rto_min")]
    pub rto_min: DurationSpec,
    /// The congestion control every object lane runs under (`TCP_CONGESTION`), or null for the
    /// host's, which it is unless named
    ///
    /// A put's chunks and a get's answers cross the lane in bursts with idles between them, and
    /// under cubic a lane idle past its retransmission timeout starts its next burst from a window
    /// of ten segments again; BBR keeps the window it measured. ~~BBR unless named~~ The host's
    /// unless named since [F113](../../../../docs/src/features/slow-start-after-idle.md), which keeps
    /// every window on a node's host through an idle: across hosts BBR resent twenty times as many
    /// segments as cubic for gets that met at one link, and the lanes of rounds beside them lost
    /// segments too. A node not running as root may take only what its host loaded and allows, which
    /// shoaladm's unit arranges; a host that refuses it leaves every lane the host's, said once. The
    /// other lanes keep the host's ([F112](../../../../docs/src/features/object-congestion.md)).
    #[serde(default)]
    pub object_congestion: Option<String>,
    /// How often the control thread pings every placed peer
    #[serde(default = "default_ping_interval")]
    pub ping_interval: DurationSpec,
    /// The newest wire version this node advertises to its peers, if held below the build's
    ///
    /// The operator's rollback knob for a rolling upgrade
    /// ([F48](../../../../docs/src/features/rolling-compatibility.md)): a node upgraded with
    /// the pin at the version the cluster runs speaks nothing its unupgraded peers cannot,
    /// and the pin is lifted node by node before the new version is activated. Between the
    /// floor the build reads and the newest it speaks; a pin below the cluster's activated
    /// version refuses to start.
    #[serde(default)]
    pub wire_version: Option<u8>,
}

/// The default data lane queue bound
fn default_data_queue_bytes() -> usize {
    64 * 1024 * 1024
}

/// The default control lane queue bound
fn default_control_queue_bytes() -> usize {
    8 * 1024 * 1024
}

/// The default bulk lane queue bound
fn default_bulk_queue_bytes() -> usize {
    64 * 1024 * 1024
}

/// The default replication lane queue bound
fn default_replication_queue_bytes() -> usize {
    64 * 1024 * 1024
}

/// The default queue bound for one slice of a peer on the object lane: four windows of 4 MiB
fn default_object_queue_bytes() -> usize {
    16 * 1024 * 1024
}

/// The default in-flight bound per accepted connection
fn default_inflight_bytes() -> usize {
    64 * 1024 * 1024
}

/// The default forward deadline
fn default_forward_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(5))
}

/// Ten seconds for a read's answer over an object lane: past the slowest whole get the store
/// comparison's second run measured, 6.8 s for 16 MiB at sixteen in flight, which one holder's
/// answer is a part of; and a sixth of a client's bound on an attempt that makes no progress, so
/// the read goes to another holder well inside it
fn default_object_read_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(10))
}

/// The default shortest reconnect wait
fn default_reconnect_min() -> DurationSpec {
    DurationSpec(Duration::from_millis(100))
}

/// How a node cuts and writes backups ([F49](../../../../docs/src/features/backup-and-recovery.md))
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backup {
    /// How many group backups one shard drives at a time
    #[serde(default = "default_backup_concurrent")]
    pub concurrent: u32,
    /// How long one group's backup may take: the cut and the copy together
    ///
    /// No shorter than `replication.snapshot_timeout`, since the cut is a snapshot.
    #[serde(default = "default_backup_timeout")]
    pub timeout: DurationSpec,
}

/// The default group backups one shard drives at a time
fn default_backup_concurrent() -> u32 {
    1
}

/// The default deadline for one group's backup
fn default_backup_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(600))
}

impl Default for Backup {
    /// The bounds the configuration page writes down
    fn default() -> Self {
        Backup {
            concurrent: default_backup_concurrent(),
            timeout: default_backup_timeout(),
        }
    }
}

/// The default longest reconnect wait
fn default_reconnect_max() -> DurationSpec {
    DurationSpec(Duration::from_secs(5))
}

/// The default handshake deadline
fn default_handshake_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(10))
}

/// The default time sent data may go unacknowledged before a peer connection is aborted
fn default_unacked_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(5))
}

/// The default time a peer connection carries nothing before the kernel probes its peer
fn default_keepalive() -> DurationSpec {
    DurationSpec(Duration::from_secs(10))
}

/// The default least wait before a peer connection sends lost data again
///
/// Five milliseconds, what lab two measured: a strong table read's p99.9 across hosts beside gets
/// filling a link was 13.3 to 14.4 ms with it, where it was 111 at the kernel's 200 ms.
pub fn default_rto_min() -> DurationSpec {
    DurationSpec(Duration::from_millis(5))
}

/// The default ping interval
fn default_ping_interval() -> DurationSpec {
    DurationSpec(Duration::from_secs(1))
}

impl Default for Transport {
    /// The bounds the configuration page writes down
    fn default() -> Self {
        Transport {
            data_queue_bytes: default_data_queue_bytes(),
            control_queue_bytes: default_control_queue_bytes(),
            bulk_queue_bytes: default_bulk_queue_bytes(),
            replication_queue_bytes: default_replication_queue_bytes(),
            object_queue_bytes: default_object_queue_bytes(),
            inflight_bytes: default_inflight_bytes(),
            forward_timeout: default_forward_timeout(),
            object_read_timeout: default_object_read_timeout(),
            reconnect_min: default_reconnect_min(),
            reconnect_max: default_reconnect_max(),
            handshake_timeout: default_handshake_timeout(),
            unacked_timeout: default_unacked_timeout(),
            keepalive: default_keepalive(),
            rto_min: default_rto_min(),
            object_congestion: None,
            ping_interval: default_ping_interval(),
            wire_version: None,
        }
    }
}

/// The default proposal deadline
fn default_write_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(5))
}

/// The default bytes a node keeps free below which it takes no new write
///
/// Half of `migration.disk_reserve`'s default: a node refuses to install a stream before it
/// refuses writes, and what is left under this is what its followers' appends fill while
/// the cluster reacts ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)).
fn default_append_reserve() -> u64 {
    512 * 1024 * 1024
}

/// The default bound on bytes proposed and not yet answered, per shard
fn default_pending_bytes() -> usize {
    64 * 1024 * 1024
}

/// The WAL segment size a node keeps when it names none and its retention budget holds two
///
/// A merge writes one segment's partitions into one block of its archive in key order, so a
/// tablet's records lie together as long as a segment holds of them. On the lab ~~10 MiB~~ since
/// [O149](../../../../docs/src/appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)
/// 40 MiB: a scan of `Big` after a restart read 37.5 partitions a device read against 9.8 and 2.4
/// times the partitions a second at half the cpu a partition, with no foreground figure disjointly
/// worse, no eviction on either side and a restarted node caught up as fast.
pub const DEFAULT_SEGMENT_BYTES: u64 = 40 * 1024 * 1024;

/// The smallest segment a node takes from its retention budget when it names none
const MIN_UNNAMED_SEGMENT_BYTES: u64 = 1024 * 1024;

/// The default number of entries between snapshots
fn default_checkpoint_entries() -> u64 {
    1024
}

/// The default number of entries kept behind a snapshot
///
/// Enough for a member gone for tens of seconds under a heavy load to catch up from the log.
/// At ten thousand, a node partitioned for twenty seconds on the lab came back behind the purge
/// point of every group and was fed each one a snapshot two or three times over, serving none
/// of their reads for over a minute. `retained_bytes` is what bounds the disk either way
/// ([O67](../../../../docs/src/appendix/optimizations.md#o67-ten-thousand-retained-entries-is-seconds-of-a-busy-group)).
fn default_retained_entries() -> u64 {
    100_000
}

/// The default bound on the WAL's in-memory tail, per shard
fn default_log_cache_bytes() -> usize {
    16 * 1024 * 1024
}

/// The default bound on every volatile group's log together, per shard
fn default_volatile_log_bytes() -> usize {
    256 * 1024 * 1024
}

/// The default size of one chunk of a snapshot stream
fn default_snapshot_chunk_bytes() -> usize {
    1024 * 1024
}

/// The default bound on the bytes of entries one append to a member carries
///
/// Small enough that a batch on a 1 GbE link holds the lane for about 70 ms, which a heartbeat
/// sharing it waits out well inside an election timeout
/// ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
fn default_append_batch_bytes() -> usize {
    crate::server::wal::DEFAULT_APPEND_BATCH_BYTES
}

/// The default deadline for one snapshot transfer
fn default_snapshot_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(300))
}

/// The default bound on partial snapshot bytes held on disk, per shard
fn default_install_bytes() -> u64 {
    2 * 1024 * 1024 * 1024
}

/// The default bound on sealed WAL bytes a slow member may pin, per shard
fn default_retained_bytes() -> u64 {
    1024 * 1024 * 1024
}

/// The default allowance of sealed WAL bytes past `retained_bytes` kept for snapshots in flight
///
/// As large as the budget itself, so a shard's WAL is bounded at twice `retained_bytes` while
/// members take snapshots, and at `retained_bytes` otherwise.
fn default_hold_bytes() -> u64 {
    1024 * 1024 * 1024
}

/// The default window a write's identity may be retried within
/// The longest WAL group commit delay a configuration may ask for
const MAX_WAL_COMMIT_DELAY: Duration = Duration::from_millis(10);

/// The default WAL group commit delay: none
fn default_wal_commit_delay() -> DurationSpec {
    DurationSpec(Duration::ZERO)
}

fn default_retry_window() -> DurationSpec {
    DurationSpec(Duration::from_secs(300))
}

/// The tablet groups' timers and bounds, which are this node's and not the cluster's
///
/// Every field is node-local: a deadline, a byte bound, a segment size. None of them enters
/// the [`BootstrapPolicy`], since none of them is something two nodes have to agree about
/// ([F40](../../../../docs/src/features/replication.md)). The election and heartbeat timers
/// are derived from the policy's `primary_failover_after`, which two nodes do have to agree
/// about, and are not here.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Replication {
    /// How long a proposal waits for the group before its outcome is reported unknown
    ///
    /// Has to be no longer than `transport.forward_timeout`, since the node that forwarded a
    /// write answers its client unknown at that deadline and drops a later answer.
    #[serde(default = "default_write_timeout")]
    pub write_timeout: DurationSpec,
    /// The most bytes a shard holds proposed and unanswered before it sheds a write
    #[serde(
        default = "default_pending_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub pending_bytes: usize,
    /// How large a WAL segment grows before the next append opens a new one, if this node names it
    ///
    /// Read through [`Replication::segment_bytes`]: one named is kept as it is, and none is
    /// [`DEFAULT_SEGMENT_BYTES`] unless that is past half of `retained_bytes`, when it is half of
    /// the budget, so a node whose budget held two of the old default's segments still starts
    /// ([O149](../../../../docs/src/appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "utils::deserialize_optional_byte_size_u64"
    )]
    pub segment_bytes: Option<u64>,
    /// How many entries a group commits between snapshots at its checkpoint
    #[serde(default = "default_checkpoint_entries")]
    pub checkpoint_entries: u64,
    /// How many entries a group keeps behind its snapshot, for a slow member to catch up from
    #[serde(default = "default_retained_entries")]
    pub retained_entries: u64,
    /// The most bytes of entries one append to a member carries
    ///
    /// openraft bounds a batch in entries alone, so a member behind a run of wide rows was owed
    /// batches no frame could carry, and was asked for the same range again for as long as it
    /// stayed behind. A batch stops at this many bytes of log frames, and always carries one
    /// entry. Has to fit `networking.max_frame_bytes` and `transport.replication_queue_bytes`
    /// with a request's heads ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
    #[serde(
        default = "default_append_batch_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub append_batch_bytes: usize,
    /// How many bytes of entries the WAL keeps in memory past its durable tail
    #[serde(
        default = "default_log_cache_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub log_cache_bytes: usize,
    /// How many bytes every volatile group's log may hold together before proposals are shed
    #[serde(
        default = "default_volatile_log_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub volatile_log_bytes: usize,
    /// How many bytes of a snapshot one chunk on the bulk lane carries
    /// ([F43](../../../../docs/src/features/node-recovery.md))
    #[serde(
        default = "default_snapshot_chunk_bytes",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub snapshot_chunk_bytes: usize,
    /// How long one snapshot transfer may take before the sender gives up and tries again
    #[serde(default = "default_snapshot_timeout")]
    pub snapshot_timeout: DurationSpec,
    /// The most bytes of partial snapshots a shard holds on disk before it refuses a new one
    #[serde(
        default = "default_install_bytes",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub install_bytes: u64,
    /// The most sealed WAL bytes a shard keeps for slow members before it forces a snapshot
    /// and a purge, so a member behind the purge point catches up by snapshot rather than
    /// pinning the log
    #[serde(
        default = "default_retained_bytes",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub retained_bytes: u64,
    /// The most sealed WAL bytes past `retained_bytes` a shard keeps while members are taking
    /// snapshots of its groups
    ///
    /// Within it the retention budget forces no purge of a group a member is taking a snapshot
    /// of, so the entries after the snapshot's boundary are still there when its install ends;
    /// past it every group is forced alike, and a member that loses its entries is sent another
    /// snapshot. Zero holds nothing ([cluster testing, round 14](../../../../docs/src/cluster-testing/correctness.md#15-round-14)).
    #[serde(
        default = "default_hold_bytes",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub hold_bytes: u64,
    /// How long after a write's identity was minted a retry of it is still answered its first result
    ///
    /// A time-ordered identity older than this is refused `IdentityExpired` before it is
    /// proposed, on every replica alike; one within it is answered the first result while the
    /// group remembers it ([F45](../../../../docs/src/features/replica-migration.md)).
    #[serde(default = "default_retry_window")]
    pub retry_window: DurationSpec,
    /// The most a shard's WAL writer waits after a sync completes before it takes the next batch
    ///
    /// Appends that arrive in the wait join the batch, so a device syncs fewer, larger batches. The
    /// writer waits no longer than its last batch took to write and sync, so a device that syncs in
    /// a fraction of a millisecond is never held for the whole of it
    /// ([F98](../../../../docs/src/features/commit-delay-bounded-by-the-sync.md)). Zero, the default, takes the next
    /// batch at once. It delays only a writer that has just synced: the first append after an idle
    /// spell is written straight away ([O61](../../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
    #[serde(default = "default_wal_commit_delay")]
    pub wal_commit_delay: DurationSpec,
    /// How every shard's WAL writes its segments and makes them durable
    ///
    /// `buffered`, the default, appends through the page cache and syncs each batch, and every
    /// sync that grows a file commits the filesystem's journal with it; `direct` writes batches
    /// into segments zero filled ahead, so a sync is the device's flush alone; `shared` does the
    /// same and has every shard of the node on a device share one flush between them, refused on a
    /// filesystem other than XFS or ext4
    /// ([F138](../../../../docs/src/features/wal-segments-written-ahead.md),
    /// [O151](../../../../docs/src/appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded)).
    #[serde(default)]
    pub wal_mode: crate::server::wal::WalMode,
    /// Whether a strong read on a group this node leads is served inside the leader's lease,
    /// without a heartbeat round of its own
    ///
    /// A leader takes a lease read only while a quorum acknowledged it within half its lease,
    /// and sends a round otherwise; a read on a member that does not lead hops to the leader as
    /// before. Off, the default, every strong read confirms its leader with a round. A lease
    /// rests on every member's clock running at the leader's rate to within half the lease
    /// ([F100](../../../../docs/src/features/lease-reads.md)).
    #[serde(default)]
    pub lease_reads: bool,
    /// The bytes this node keeps free on its storage below which it takes no new write
    ///
    /// Below it a write this node would append as a leader is refused `NotLeader` (not
    /// `Shedding`, as this said until item 357's sweep: the code never shed it), the groups it
    /// leads are handed to other members, and it takes no lead back, while it goes on serving
    /// reads and following its groups. A disk that fills anyway stops the node
    /// ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)).
    /// Zero turns it off.
    #[serde(
        default = "default_append_reserve",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub append_reserve: u64,
}

impl Default for Replication {
    /// The defaults the configuration page writes down
    fn default() -> Self {
        Replication {
            write_timeout: default_write_timeout(),
            pending_bytes: default_pending_bytes(),
            segment_bytes: None,
            checkpoint_entries: default_checkpoint_entries(),
            retained_entries: default_retained_entries(),
            append_batch_bytes: default_append_batch_bytes(),
            log_cache_bytes: default_log_cache_bytes(),
            volatile_log_bytes: default_volatile_log_bytes(),
            snapshot_chunk_bytes: default_snapshot_chunk_bytes(),
            snapshot_timeout: default_snapshot_timeout(),
            install_bytes: default_install_bytes(),
            retained_bytes: default_retained_bytes(),
            hold_bytes: default_hold_bytes(),
            wal_commit_delay: default_wal_commit_delay(),
            wal_mode: crate::server::wal::WalMode::default(),
            lease_reads: false,
            retry_window: default_retry_window(),
            append_reserve: default_append_reserve(),
        }
    }
}

impl Replication {
    /// How large a WAL segment grows before the next append opens a new one
    ///
    /// A segment this node names is kept as it is, and validation refuses one past half of
    /// `retained_bytes`. One it does not name is [`DEFAULT_SEGMENT_BYTES`], or half of
    /// `retained_bytes` in whole mebibytes, never under one, where the budget cannot hold two of
    /// the default's: a node that set its budget for the old default's 10 MiB segments and named no
    /// segment would otherwise be refused at its next start
    /// ([O149](../../../../docs/src/appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)).
    #[must_use]
    pub fn segment_bytes(&self) -> u64 {
        // a named segment is the node's own choice, judged by validation alone
        if let Some(named) = self.segment_bytes {
            return named;
        }
        // the default where the budget holds two of them
        if self.retained_bytes >= 2 * DEFAULT_SEGMENT_BYTES {
            return DEFAULT_SEGMENT_BYTES;
        }
        // otherwise half the budget, cut to whole mebibytes and never under one
        let half = (self.retained_bytes / 2) / MIN_UNNAMED_SEGMENT_BYTES * MIN_UNNAMED_SEGMENT_BYTES;
        half.max(MIN_UNNAMED_SEGMENT_BYTES)
    }

    /// Say once, at a node's start, that a segment it names none of was cut to its retention budget
    ///
    /// Nothing changes here: [`Replication::segment_bytes`] resolves the size wherever it is read.
    /// This only tells the operator a smaller segment than the default is in use, and why.
    pub fn note_segment_bytes(&self) {
        // a named segment, or the default itself, is nothing to say
        let resolved = self.segment_bytes();
        if self.segment_bytes.is_some() || resolved == DEFAULT_SEGMENT_BYTES {
            return;
        }
        tracing::event!(
            tracing::Level::INFO,
            segment_bytes = resolved,
            retained_bytes = self.retained_bytes,
            default = DEFAULT_SEGMENT_BYTES,
            msg = "cluster.replication.segment_bytes is unnamed and retained_bytes cannot hold two of the default's \
                   segments, so each shard's WAL segments are half of retained_bytes; name segment_bytes to choose"
        );
    }
}

/// The default deadline for one scrub of a group: every member's digest polled
fn default_repair_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(300))
}

/// The default number of group repairs one shard drives at a time
fn default_repair_concurrent() -> u32 {
    1
}

/// A copy that stalled on an unreadable partition is repaired without an operator by default
fn default_repair_unreadable() -> bool {
    true
}

/// The repair settings, which are this node's alone
///
/// A scrub is a cut of a group's rows at a committed boundary and a read of everything the
/// group archived, so what it costs is the group's size on disk; the interval decides how often
/// that is paid without an operator asking, and nothing here installs anything - a scheduled
/// pass verifies and quarantines, and the destructive half is an operator's `Repair`
/// ([F44](../../../../docs/src/features/repair.md), Q12).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Repair {
    /// How often every group this node leads is scrubbed on its own, or never
    ///
    /// Absent or `null` is never, which is the default: the cost is the group's size on disk
    /// per pass, and the measurement that would justify a default is the background arm's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrub_interval: Option<DurationSpec>,
    /// How long one scrub may take: the entry committed and every member's digest polled
    ///
    /// Has to be no shorter than `replication.write_timeout`, since the scrub entry is a write.
    #[serde(default = "default_repair_timeout")]
    pub timeout: DurationSpec,
    /// How many group repairs one shard drives at a time
    ///
    /// A repair reads a group's archives whole, so two at once on one shard contend for the
    /// same device; the rest of a record's groups wait their turn.
    #[serde(default = "default_repair_concurrent")]
    pub concurrent: u32,
    /// Whether a group's leader repairs a copy that stalled on an unreadable partition itself
    ///
    /// Such a copy has stopped applying and said so, so there is nothing to judge: the leader
    /// asks for a `Repair` of the group as the process. Off, the copy stays stalled and
    /// quarantined until an operator asks
    /// ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md)).
    #[serde(default = "default_repair_unreadable")]
    pub unreadable: bool,
}

impl Default for Repair {
    /// The defaults the configuration page writes down: no scheduled scrub
    fn default() -> Self {
        Repair {
            scrub_interval: None,
            timeout: default_repair_timeout(),
            concurrent: default_repair_concurrent(),
            unreadable: default_repair_unreadable(),
        }
    }
}

/// The default lag, in entries, a learner has to be within before it is made a voter
fn default_catchup_lag() -> u64 {
    64
}

/// The default deadline for one phase of a move
fn default_migration_timeout() -> DurationSpec {
    DurationSpec(Duration::from_secs(600))
}

/// The default grace a retired copy's files are kept for
fn default_retire_after() -> DurationSpec {
    DurationSpec(Duration::from_secs(300))
}

/// The default number of group moves one shard drives at a time
fn default_migration_concurrent() -> u32 {
    1
}

/// The default bytes per second one node sends on snapshot streams, across every stream
fn default_stream_bytes_per_sec() -> usize {
    64 * 1024 * 1024
}

/// The default number of snapshot streams one shard installs at a time
fn default_concurrent_streams() -> u32 {
    2
}

/// The default least log a move's destination is fed a snapshot in place of, 64 MiB
fn default_snapshot_feed_bytes() -> u64 {
    64 * 1024 * 1024
}

/// The default bytes a node keeps free on its storage above what a stream would land
fn default_disk_reserve() -> u64 {
    1024 * 1024 * 1024
}

/// The default number of moves one member is the source of, and the destination of, at a time
fn default_moves_per_node() -> u32 {
    1
}

/// The default share of a member's target its load has to be over before a rebalance moves it
fn default_hysteresis() -> f64 {
    0.10
}

/// The default interval the control leader looks at its plans on
fn default_plan_interval() -> DurationSpec {
    DurationSpec(Duration::from_secs(5))
}

/// The migration settings, which are this node's alone
///
/// A move feeds a learner, waits for it to catch up, writes the group's membership transition
/// and retires the source's copy after a grace; what each of those waits for and how long it
/// may take is set here, on the node driving it
/// ([F45](../../../../docs/src/features/replica-migration.md)).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Migration {
    /// How many entries behind the leader a learner may be when it is made a voter
    ///
    /// The joint transition waits for the destination to acknowledge the uniform membership
    /// whatever this says; the lag only decides when that transition starts, so a learner
    /// that has taken the snapshot and most of the tail is promoted rather than chased.
    #[serde(default = "default_catchup_lag")]
    pub catchup_lag: u64,
    /// How long one phase of a move may take before the driver fails it
    ///
    /// Has to be no shorter than `replication.snapshot_timeout`, since the learner phase is a
    /// snapshot transfer.
    #[serde(default = "default_migration_timeout")]
    pub timeout: DurationSpec,
    /// How long a retired copy's files are kept after the configuration is published
    ///
    /// A router with a map older than the configuration may still send the retired copy a
    /// query inside this window; it is refused by name, never served, and the files are
    /// evidence rather than authority until they are reclaimed.
    #[serde(default = "default_retire_after")]
    pub retire_after: DurationSpec,
    /// How many group moves one shard drives at a time
    #[serde(default = "default_migration_concurrent")]
    pub concurrent: u32,
    /// How many bytes per second this node sends on snapshot streams, across every stream
    /// and every group; zero is unlimited
    ///
    /// One bucket per node, not per device: what bounds a move's cost to the foreground on
    /// the sending side, and a returning member's feed with it
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md)). Every shard of the node
    /// draws on the one bucket ([Resolved #204](../../../../docs/src/appendix/resolved/stream-budget-a-nodes.md)).
    #[serde(
        default = "default_stream_bytes_per_sec",
        deserialize_with = "utils::deserialize_byte_size"
    )]
    pub stream_bytes_per_sec: usize,
    /// How many snapshot streams one shard of this node installs at a time
    ///
    /// A stream past the cap is refused at its begin and the sender's backoff tries again;
    /// what keeps N sources from landing on one destination at once.
    #[serde(default = "default_concurrent_streams")]
    pub concurrent_streams: u32,
    /// The bytes this node keeps free on its storage above what a stream would land
    ///
    /// Checked by the receiver before it accepts a stream and by the planner before it
    /// places a set; independent of `replication.install_bytes`, which bounds partials held
    /// rather than the disk under them.
    #[serde(
        default = "default_disk_reserve",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub disk_reserve: u64,
    /// The fewest bytes of log a move's destination would be fed from before it is fed a
    /// snapshot instead, when the log is also more than twice what the set's archives hold
    ///
    /// A snapshot step costs a cut, a stream and an install whatever the set's size, so a short
    /// log is cheaper to replay; a long one, every overwrite of a load included, is not
    /// ([Resolved #170](../../../../docs/src/appendix/resolved/uncached-log-reads.md)).
    #[serde(
        default = "default_snapshot_feed_bytes",
        deserialize_with = "utils::deserialize_byte_size_u64"
    )]
    pub snapshot_feed_bytes: u64,
}

impl Default for Migration {
    /// The defaults the configuration page writes down
    fn default() -> Self {
        Migration {
            catchup_lag: default_catchup_lag(),
            timeout: default_migration_timeout(),
            retire_after: default_retire_after(),
            concurrent: default_migration_concurrent(),
            stream_bytes_per_sec: default_stream_bytes_per_sec(),
            concurrent_streams: default_concurrent_streams(),
            disk_reserve: default_disk_reserve(),
            snapshot_feed_bytes: default_snapshot_feed_bytes(),
        }
    }
}

/// The rebalance settings, which are this node's alone and read by it when it leads
///
/// A plan is derived by the control leader from the members' weights and reported bytes and
/// driven as ordinary moves; these bound how many at once and how often it looks, and how far
/// a member has to be from its target before a rebalance moves anything
/// ([F46](../../../../docs/src/features/capacity-rebalancing.md), Q8).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Rebalance {
    /// How many moves one member may be the source of, and the destination of, at a time
    #[serde(default = "default_moves_per_node")]
    pub moves_per_node: u32,
    /// The share of a member's target its load has to be over before it is a source
    ///
    /// What keeps a rebalance from chasing the last few bytes: a member within this of its
    /// target is left alone, and two rebalances in a row derive the same nothing.
    #[serde(default = "default_hysteresis")]
    pub hysteresis: f64,
    /// How often the control leader looks at its open plans
    ///
    /// No shorter than the detector's report interval, since the capacity it plans from
    /// arrives on reports.
    #[serde(default = "default_plan_interval")]
    pub plan_interval: DurationSpec,
}

impl Default for Rebalance {
    /// The defaults the configuration page writes down
    fn default() -> Self {
        Rebalance {
            moves_per_node: default_moves_per_node(),
            hysteresis: default_hysteresis(),
            plan_interval: default_plan_interval(),
        }
    }
}

/// The replication policy a bootstrap seeds into the cluster
///
/// Everything in the `cluster:` block that belongs to the cluster rather than to one node, in
/// the shape the control state holds it. Built once, at bootstrap, from the bootstrapping node's
/// configuration; a node that joins later adopts what is committed and its own copy of these
/// fields is ignored.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct BootstrapPolicy {
    /// How many nodes vote in the control group
    pub control_voters: u32,
    /// How many replicas each tablet is meant to have
    pub replication_factor: u32,
    /// What a write waits for before it is acknowledged
    pub write_consistency: Consistency,
    /// What a read is served at
    pub read_consistency: Consistency,
    /// How suspicion of a node is accrued
    pub failure_detector: FailureDetector,
    /// The base data election timeout
    pub primary_failover_after: DurationSpec,
    /// How long a Down node is kept before it is removed, or none to never remove one
    pub auto_remove_after: Option<DurationSpec>,
    /// The principals allowed to change this policy
    pub admins: Vec<String>,
    /// What each principal may do to each table, as the bootstrapper's `auth.grants` seeded it
    /// and the `grant` and `revoke` admin operations changed it since
    /// ([F77](../../../../docs/src/features/authorization.md))
    #[serde(default, skip_serializing_if = "Grants::is_empty")]
    pub grants: Grants,
    /// The storage pools and the bindings that make each bucket a pool's consumer, with the
    /// consumer id each binding was given, as the bootstrapper's `storage` section seeded them
    /// ([F80](../../../../docs/src/features/object-wire.md))
    #[serde(default, skip_serializing_if = "ObjectPolicy::is_empty")]
    pub objects: ObjectPolicy,
    /// Whether every member has to require its clients to authenticate, as the bootstrapper's
    /// `auth.required` said
    ///
    /// A member whose own file requires nothing is refused by name where this is set: at the
    /// leader's door when it joins, and at its own start against its log when it restarts. A
    /// member that requires nothing serves every client that reaches it every table, whatever
    /// the grants name, since its peers trust the coordinator that forwarded
    /// ([Resolved #478](../../../../docs/src/appendix/resolved/cluster-requires-authentication.md)).
    /// A policy bootstrapped before it has none, and reads as false: it holds nobody.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requires_auth: bool,
}

impl BootstrapPolicy {
    /// Seed this policy with the pools and bindings a node's `storage` section names
    ///
    /// Every binding is given its consumer id here, once: a cluster is bootstrapped once, and the
    /// ids it commits are the ones every stripe of the bucket will carry.
    ///
    /// # Arguments
    ///
    /// * `objects` - The pools and bindings to seed the cluster with
    #[must_use]
    pub fn with_objects(mut self, objects: &PoolsConf) -> Self {
        // nothing has been minted before a bootstrap, so every binding takes a new id
        self.objects = ObjectPolicy::bind(objects, &std::collections::BTreeMap::new()).0;
        self
    }

    /// Seed this policy with the grants a node's `auth.grants` names
    ///
    /// # Arguments
    ///
    /// * `grants` - The grants to seed the cluster with
    #[must_use]
    pub fn with_grants(mut self, grants: Grants) -> Self {
        self.grants = grants;
        self
    }

    /// Seed this policy with whether a node's `auth.required` asks every client to authenticate
    ///
    /// Committed once, at bootstrap, so every member that joins or restarts after is held to
    /// the bootstrapper's requirement rather than its own file's
    /// ([Resolved #478](../../../../docs/src/appendix/resolved/cluster-requires-authentication.md)).
    ///
    /// # Arguments
    ///
    /// * `required` - Whether the bootstrapper requires authentication
    #[must_use]
    pub fn with_authentication(mut self, required: bool) -> Self {
        self.requires_auth = required;
        self
    }
}

/// The cluster settings
///
/// # Invariants
///
/// **Unknown fields are refused**, the way every other section of this config refuses them, and
/// here a misspelling would be a node with a different replication policy than the one written
/// down, which is a quieter failure than most.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    /// Whether this node creates the cluster
    ///
    /// The one explicit act that mints a cluster identity, taken once on an empty directory.
    /// Left `true` on an established directory it does nothing: the cluster already exists and a
    /// restart keeps it. Never set on a node that is meant to join one.
    #[serde(default)]
    pub bootstrap: bool,
    /// The control addresses of members to join through
    ///
    /// Discovery addresses, not identities: a seed's identity is what it proves in the handshake,
    /// and the cluster a joiner adopts is the one the seed proves. A node that bootstraps has
    /// nothing to discover and is refused a seed list; a node that has been admitted keeps its
    /// list and never needs it again, since its peers are the committed members.
    #[serde(default)]
    pub seeds: Vec<String>,
    /// The address peers reach this node at
    ///
    /// Defaults to `networking.interface`, unless that is unspecified (`0.0.0.0` or `::`), in
    /// which case it has to be given: a peer cannot be told to connect to every interface.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise: Option<String>,
    /// The port the data peer endpoint would listen on
    #[serde(default = "default_peer_port")]
    pub port: u16,
    /// The port the control listener would listen on
    #[serde(default = "default_control_port")]
    pub control_port: u16,
    /// The client address this node advertises in the topology, if it differs from the bound one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_advertise: Option<String>,
    /// The cpu the control thread is pinned to
    ///
    /// Zero by default, which is the coordinator cpu the shards already leave alone. It is
    /// checked against the process's affinity, and its whole physical core is kept away from the
    /// shards unless `control_core_shared` says otherwise.
    #[serde(default)]
    pub control_core: usize,
    /// Whether the control thread may share its physical core with a shard
    ///
    /// For a machine too small to give the control plane a core of its own. The sharing is
    /// recorded in the topology view and in every benchmark artifact, so a number taken on a
    /// shared core is never mistaken for one taken on an isolated one.
    #[serde(default)]
    pub control_core_shared: bool,
    /// How many nodes vote in the control group
    #[serde(default = "default_control_voters")]
    pub control_voters: u32,
    /// How many replicas each tablet is meant to have
    #[serde(default = "default_replication_factor")]
    pub replication_factor: u32,
    /// What a write waits for before it is acknowledged
    #[serde(default = "default_write_consistency")]
    pub write_consistency: Consistency,
    /// What a read is served at
    #[serde(default = "default_read_consistency")]
    pub read_consistency: Consistency,
    /// How suspicion of a node is accrued
    #[serde(default)]
    pub failure_detector: FailureDetector,
    /// The base data election timeout
    #[serde(default = "default_primary_failover_after")]
    pub primary_failover_after: DurationSpec,
    /// How long a Down node is kept before it is removed, or `null` to never remove one
    ///
    /// The serde shape matters: absent is the default of thirty minutes, and an explicit `null`
    /// is a deliberate never.
    #[serde(default = "default_auto_remove_after")]
    pub auto_remove_after: Option<DurationSpec>,
    /// The principals allowed to change the cluster's policy
    #[serde(default)]
    pub admins: Vec<String>,
    /// The share of the cluster's bytes this node is meant to hold, against the others' weights
    ///
    /// This node's alone, recorded when it observes itself, so a change is a restart. Absent
    /// or zero is the node's shard count, which is the right weight for a cluster of like
    /// machines; a node with twice the disk of its peers says `weight: 2` against their `1`
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md), Q8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,
    /// This node's share of the groups' leads, against the other voters' lead weights
    ///
    /// Absent or zero is one, so a cluster that sets none spreads leads evenly and hands each
    /// group back to its placement primary. A node that commits writes faster than its peers -
    /// a faster disk, more cores - can say `lead_weight: 2` against their `1` and lead about
    /// twice its share. This node's alone, recorded when it observes itself, so a change is a
    /// restart ([F58](../../../../docs/src/features/weighted-leadership.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead_weight: Option<u32>,
    /// Where this node stands, for placement to spread copies over
    ///
    /// The host is the machine this node runs on: absent, it is the name the operating system
    /// gives the machine, so nodes on one machine truthfully share a host and a test that needs
    /// several hosts names them. A rack holds hosts and a zone holds racks, each named or absent;
    /// an absent one is the level below's ([F83](../../../../docs/src/features/rack-and-zone-domains.md)).
    /// This node's alone, recorded on its member record when it observes itself, so a change is
    /// a restart ([F81](../../../../docs/src/features/failure-domains.md)).
    #[serde(default)]
    pub failure_domains: FailureDomains,
    /// How many slots this node claims, read once at the first claim of its directory
    ///
    /// A slot is the shard every peer records for this node: the shard in every address the
    /// placement rule mints, the modulus of the rule, and so the identity of every replica
    /// set the node is in. Absent, the node claims one slot per core, which is today's layout
    /// at today's cost; above the cores it reserves headroom, so the node can later run more
    /// executors than it starts with; below the cores it is refused. On an established
    /// directory a value that differs from what was claimed is refused by name, since the
    /// slots cannot move without re-cutting every set on every peer
    /// ([F47](../../../../docs/src/features/local-rehome.md)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots: Option<usize>,
    /// The certificate this node presents to its peers, and the authority it checks theirs against
    ///
    /// Present, every lane is mutual TLS 1.3 handed to the kernel, exactly as `networking.tls`
    /// does for clients; absent, the lanes are plaintext and peer identity is trusted inside
    /// whatever boundary the deployment draws around them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<PeerTls>,
    /// The byte bounds and timers of the peer lanes
    #[serde(default)]
    pub transport: Transport,
    /// The tablet groups' timers and bounds, which are this node's alone
    #[serde(default)]
    pub replication: Replication,
    /// The scrub and repair settings, which are this node's alone
    /// ([F44](../../../../docs/src/features/repair.md))
    #[serde(default)]
    pub repair: Repair,
    /// The migration settings, which are this node's alone
    /// ([F45](../../../../docs/src/features/replica-migration.md))
    #[serde(default)]
    pub migration: Migration,
    /// The rebalance settings, which this node reads when it leads the control group
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md))
    #[serde(default)]
    pub rebalance: Rebalance,
    /// The backup settings ([F49](../../../../docs/src/features/backup-and-recovery.md))
    #[serde(default)]
    pub backup: Backup,
    /// Where this node dials particular members, keyed by their identity, when not where they advertise
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub dial: std::collections::BTreeMap<NodeId, DialOverride>,
}

impl Default for Cluster {
    /// The defaults C1's block writes down, with `bootstrap` off
    fn default() -> Self {
        Cluster {
            bootstrap: false,
            seeds: Vec::new(),
            advertise: None,
            port: default_peer_port(),
            control_port: default_control_port(),
            client_advertise: None,
            control_core: 0,
            control_core_shared: false,
            control_voters: default_control_voters(),
            replication_factor: default_replication_factor(),
            write_consistency: default_write_consistency(),
            read_consistency: default_read_consistency(),
            failure_detector: FailureDetector::default(),
            primary_failover_after: default_primary_failover_after(),
            auto_remove_after: default_auto_remove_after(),
            admins: Vec::new(),
            weight: None,
            lead_weight: None,
            failure_domains: FailureDomains::default(),
            slots: None,
            tls: None,
            transport: Transport::default(),
            replication: Replication::default(),
            repair: Repair::default(),
            migration: Migration::default(),
            rebalance: Rebalance::default(),
            backup: Backup::default(),
            dial: std::collections::BTreeMap::new(),
        }
    }
}

impl Cluster {
    /// Create the cluster this node is a member of
    pub fn bootstrap(mut self, bootstrap: bool) -> Self {
        self.bootstrap = bootstrap;
        self
    }

    /// Set the control addresses of members to join through
    pub fn seeds(mut self, seeds: Vec<String>) -> Self {
        self.seeds = seeds;
        self
    }

    /// Dial one member somewhere other than where it advertises itself
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `control` - Where to dial its control lane, or none to dial what it advertises
    /// * `data` - Where to dial its data and bulk lanes, or none to dial what it advertises
    pub fn dial(mut self, node: NodeId, control: Option<String>, data: Option<String>) -> Self {
        self.dial.insert(node, DialOverride { control, data });
        self
    }

    /// Set the failure detector's report interval
    pub fn detector_interval_ms(mut self, interval_ms: u64) -> Self {
        self.failure_detector.interval_ms = interval_ms;
        self
    }

    /// Set the address peers reach this node at
    pub fn advertise(mut self, advertise: impl Into<String>) -> Self {
        self.advertise = Some(advertise.into());
        self
    }

    /// Set the data peer port
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set the control listener port
    pub fn control_port(mut self, control_port: u16) -> Self {
        self.control_port = control_port;
        self
    }

    /// Set the client address this node advertises
    pub fn client_advertise(mut self, client_advertise: impl Into<String>) -> Self {
        self.client_advertise = Some(client_advertise.into());
        self
    }

    /// Set the cpu the control thread is pinned to
    pub fn control_core(mut self, control_core: usize) -> Self {
        self.control_core = control_core;
        self
    }

    /// Allow the control thread to share its physical core with a shard
    pub fn control_core_shared(mut self, shared: bool) -> Self {
        self.control_core_shared = shared;
        self
    }

    /// Set how many nodes vote in the control group
    pub fn control_voters(mut self, control_voters: u32) -> Self {
        self.control_voters = control_voters;
        self
    }

    /// Set how many replicas each tablet is meant to have
    pub fn replication_factor(mut self, replication_factor: u32) -> Self {
        self.replication_factor = replication_factor;
        self
    }

    /// Set what a write waits for
    pub fn write_consistency(mut self, consistency: Consistency) -> Self {
        self.write_consistency = consistency;
        self
    }

    /// Set what a read is served at
    pub fn read_consistency(mut self, consistency: Consistency) -> Self {
        self.read_consistency = consistency;
        self
    }

    /// Set how long a Down node is kept, or `None` to never remove one
    pub fn auto_remove_after(mut self, grace: Option<Duration>) -> Self {
        self.auto_remove_after = grace.map(DurationSpec::from);
        self
    }

    /// Set this node's placement weight ([F46](../../../../docs/src/features/capacity-rebalancing.md))
    ///
    /// # Arguments
    ///
    /// * `weight` - The weight, or none for the shard count
    pub fn weight(mut self, weight: Option<u32>) -> Self {
        self.weight = weight;
        self
    }

    /// Set this node's share of the groups' leads ([F58](../../../../docs/src/features/weighted-leadership.md))
    ///
    /// # Arguments
    ///
    /// * `lead_weight` - The weight, or none for one
    pub fn lead_weight(mut self, lead_weight: Option<u32>) -> Self {
        self.lead_weight = lead_weight;
        self
    }

    /// Set where this node stands ([F81](../../../../docs/src/features/failure-domains.md))
    ///
    /// # Arguments
    ///
    /// * `domains` - The domains, whose absent host is the machine's own name
    pub fn failure_domains(mut self, domains: FailureDomains) -> Self {
        self.failure_domains = domains;
        self
    }

    /// Set how many slots this node claims at its first claim ([F47](../../../../docs/src/features/local-rehome.md))
    ///
    /// # Arguments
    ///
    /// * `slots` - The slots, or none for one per core
    pub fn slots(mut self, slots: Option<usize>) -> Self {
        self.slots = slots;
        self
    }

    /// Set the certificate this node presents to its peers
    pub fn tls(mut self, tls: PeerTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Set the byte bounds and timers of the peer lanes
    pub fn transport(mut self, transport: Transport) -> Self {
        self.transport = transport;
        self
    }

    /// Set the tablet groups' timers and bounds
    pub fn replication(mut self, replication: Replication) -> Self {
        self.replication = replication;
        self
    }

    /// Set the base data election timeout, which the groups' heartbeat is a tenth of
    pub fn primary_failover_after(mut self, after: Duration) -> Self {
        self.primary_failover_after = DurationSpec::from(after);
        self
    }

    /// The policy this configuration would seed into a cluster it bootstraps
    pub fn policy(&self) -> BootstrapPolicy {
        BootstrapPolicy {
            control_voters: self.control_voters,
            replication_factor: self.replication_factor,
            write_consistency: self.write_consistency,
            read_consistency: self.read_consistency,
            failure_detector: self.failure_detector.clone(),
            primary_failover_after: self.primary_failover_after,
            auto_remove_after: self.auto_remove_after,
            admins: self.admins.clone(),
            // the grants are the `auth` section's, which `with_grants` adds
            grants: Grants::default(),
            // the pools and bindings are the `storage` section's, which `with_objects` adds
            objects: ObjectPolicy::default(),
            // the requirement is the `auth` section's, which `with_authentication` adds
            requires_auth: false,
        }
    }

    /// The address peers are told to reach this node at
    ///
    /// # Arguments
    ///
    /// * `interface` - The interface the client listener binds, which is the fallback
    ///
    /// # Errors
    ///
    /// Refuses when neither `advertise` nor the interface names a reachable address.
    pub fn advertised(&self, interface: &str) -> Result<String, ServerError> {
        // an explicit advertise address wins
        if let Some(advertise) = &self.advertise {
            return Ok(advertise.clone());
        }
        // an unspecified interface is every interface, which is not an address a peer can dial
        if matches!(interface, "0.0.0.0" | "::" | "[::]") {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "cluster.advertise is required when networking.interface is {interface}: a peer \
                 cannot be told to connect to every interface"
            ))));
        }
        Ok(interface.to_string())
    }

    /// Refuse what this build does not implement, naming the milestone that does
    ///
    /// # Arguments
    ///
    /// * `interface` - The interface the client listener binds, for the advertise check
    ///
    /// # Errors
    ///
    /// Every refusal is a [`ShoalError::NotImplemented`] or a [`ShoalError::InvalidConfig`],
    /// and the first one found is returned.
    pub fn validate(&self, interface: &str, max_frame_bytes: u32) -> Result<(), ServerError> {
        // every domain named for this node has to be one; an absent host is the machine's, judged
        // at start ([F81](../../../../docs/src/features/failure-domains.md))
        self.failure_domains
            .check()
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        // a snapshot chunk rides one frame, so it has to fit one with its heads
        // ([F43](../../../../docs/src/features/node-recovery.md))
        if self.replication.snapshot_chunk_bytes + 4096 > max_frame_bytes as usize {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "cluster.replication.snapshot_chunk_bytes is {} bytes, which does not fit networking.max_frame_bytes ({max_frame_bytes}) with its heads",
                self.replication.snapshot_chunk_bytes
            ))));
        }
        // an append batch rides one frame, so its bound has to fit one with the request's heads,
        // and a batch of nothing is no bound at all
        // ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md))
        if self.replication.append_batch_bytes == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.append_batch_bytes is zero; a batch always carries one entry, so the bound has to be some bytes".to_string(),
            )));
        }
        if self.replication.append_batch_bytes + 4096 > max_frame_bytes as usize {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "cluster.replication.append_batch_bytes is {} bytes, which does not fit networking.max_frame_bytes ({max_frame_bytes}) with its heads",
                self.replication.append_batch_bytes
            ))));
        }
        // the strong read level is Quorum; there is no read that waits on every replica
        // ([C6](../../../../docs/src/distributed/reads.md))
        if self.read_consistency == Consistency::All {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.read_consistency: All is not a read level anything serves; C6 names One                  and Quorum, and Quorum is the strong one"
                    .to_string(),
            )));
        }
        // a slot is named by a u16 in every address, and a node with none owns nothing
        // ([F47](../../../../docs/src/features/local-rehome.md))
        if let Some(slots) = self.slots {
            if slots == 0 || slots > usize::from(u16::MAX) {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "cluster.slots is {slots}; a node claims between 1 and {} slots",
                    u16::MAX
                ))));
            }
        }
        // a node bootstraps or joins; one that has a cluster to create has nothing to discover
        if !self.seeds.is_empty() && self.bootstrap {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "a cluster: block names both bootstrap: true and a seeds: list; a node creates a \
                 cluster or joins one, not both"
                    .to_string(),
            )));
        }
        // every seed has to be an address something can dial
        for seed in &self.seeds {
            if seed.parse::<std::net::SocketAddr>().is_err() {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "cluster.seeds names {seed:?}, which is not a control address of the form \
                     host:port"
                ))));
            }
        }
        // every dial override has to be one too
        for (node, target) in &self.dial {
            for (lane, addr) in [("control", &target.control), ("data", &target.data)] {
                if let Some(addr) = addr {
                    if addr.parse::<std::net::SocketAddr>().is_err() {
                        return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                            "cluster.dial names {addr:?} for the {lane} lane of {node}, which \
                             is not an address of the form host:port"
                        ))));
                    }
                }
            }
        }
        // the detector cannot suspect anybody without samples, and cannot keep fewer than it needs
        if self.failure_detector.min_samples == 0
            || self.failure_detector.window < self.failure_detector.min_samples
        {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.failure_detector needs min_samples of at least one and a window no \
                 smaller than it"
                    .to_string(),
            )));
        }
        // a cluster node that neither bootstraps nor joins is a node that would run a group of
        // one with no way for anything to ever find it
        if self.seeds.is_empty() && !self.bootstrap {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "a cluster: block needs bootstrap: true or a seeds: list; a node that does \
                 neither belongs to nothing"
                    .to_string(),
            )));
        }
        // a certificate that cannot be read is found now, before a peer dials in
        if let Some(tls) = &self.tls {
            crate::shared::tls::peer_server_config(tls)?;
            crate::shared::tls::peer_client_config(tls)?;
        }
        // the reconnect backoff has to be a range
        if self.transport.reconnect_min.duration() > self.transport.reconnect_max.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.transport.reconnect_min is longer than reconnect_max".to_string(),
            )));
        }
        // a backup cuts a snapshot, so its deadline covers one, and drives at least one
        // ([F49](../../../../docs/src/features/backup-and-recovery.md))
        if self.backup.concurrent == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.backup.concurrent is 0; a shard drives at least one group backup at a time".to_string(),
            )));
        }
        if self.backup.timeout.duration() < self.replication.snapshot_timeout.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.backup.timeout is shorter than cluster.replication.snapshot_timeout; a backup cuts a snapshot first".to_string(),
            )));
        }
        // a wire pin has to be a version this build reads
        // ([F48](../../../../docs/src/features/rolling-compatibility.md))
        if let Some(pin) = self.transport.wire_version {
            if pin < MIN_PEER_VERSION || pin > PROTOCOL_VERSION {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "cluster.transport.wire_version is {pin}; this build reads {MIN_PEER_VERSION} to {PROTOCOL_VERSION}"
                ))));
            }
        }
        // a control group votes with an odd, small number of members
        if !matches!(self.control_voters, 1 | 3 | 5) {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "cluster.control_voters is {}; it has to be 1, 3 or 5",
                self.control_voters
            ))));
        }
        // a replication factor of zero is a tablet with no copies
        if self.replication_factor == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication_factor is 0; a tablet needs at least one replica".to_string(),
            )));
        }
        // a write acknowledged by one replica is one a later leader may roll back, and the
        // accepted-or-pending API that would make that legible is not built: refused, as C5
        // says a `One` write is in v1 (F40)
        if self.write_consistency == Consistency::One {
            return Err(ServerError::Shoal(ShoalError::NotImplemented {
                setting: "cluster.write_consistency: One (C5 refuses a One write in v1: a durable quorum cannot be built from an acknowledgement that precedes fdatasync)".to_string(),
                milestone: "a distinct accepted/pending write API",
            }));
        }
        // the node that forwarded a write answers its client at the forward deadline, so a
        // proposal that waits longer than that answers nobody
        if self.replication.write_timeout.duration() > self.transport.forward_timeout.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.write_timeout is longer than cluster.transport.forward_timeout; a proposal that outlives the forward deadline answers nobody".to_string(),
            )));
        }
        // a batch has to fit the replication queue, or the link sheds it every time it is sent
        if self.replication.append_batch_bytes + 4096 > self.transport.replication_queue_bytes {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.append_batch_bytes does not fit cluster.transport.replication_queue_bytes with its heads".to_string(),
            )));
        }
        // a chunk has to fit the bulk queue, or a stream waits for room that never comes
        if self.replication.snapshot_chunk_bytes + 4096 > self.transport.bulk_queue_bytes {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.snapshot_chunk_bytes does not fit cluster.transport.bulk_queue_bytes with its heads".to_string(),
            )));
        }
        // a snapshot transfer that gives up before a write would is one that never completes
        // under load
        if self.replication.snapshot_timeout.duration() < self.replication.write_timeout.duration()
        {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.snapshot_timeout is shorter than write_timeout".to_string(),
            )));
        }
        // a scrub that gives up before a write would is one whose entry never commits under load
        if self.repair.timeout.duration() < self.replication.write_timeout.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.repair.timeout is shorter than replication.write_timeout".to_string(),
            )));
        }
        // a scrub interval under its own timeout would queue passes faster than they finish
        if let Some(interval) = &self.repair.scrub_interval {
            if interval.duration() < self.repair.timeout.duration() {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                    "cluster.repair.scrub_interval is shorter than repair.timeout".to_string(),
                )));
            }
        }
        // no repairs at a time is no repairs at all
        if self.repair.concurrent == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.repair.concurrent is zero; at least one group repair has to be driven at a time".to_string(),
            )));
        }
        // a retry inside the write's own deadline has to be inside the window
        if self.replication.retry_window.duration() < self.replication.write_timeout.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.retry_window is shorter than write_timeout".to_string(),
            )));
        }
        // a move's learner phase is a snapshot transfer, so its deadline cannot be shorter
        if self.migration.timeout.duration() < self.replication.snapshot_timeout.duration() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.migration.timeout is shorter than replication.snapshot_timeout"
                    .to_string(),
            )));
        }
        // no moves at a time is no moves at all
        if self.migration.concurrent == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.migration.concurrent is zero; at least one group move has to be driven at a time".to_string(),
            )));
        }
        // a stream budget under a chunk would never admit one chunk
        if self.migration.stream_bytes_per_sec > 0
            && self.migration.stream_bytes_per_sec < self.replication.snapshot_chunk_bytes
        {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.migration.stream_bytes_per_sec is under replication.snapshot_chunk_bytes; a budget that cannot admit one chunk admits nothing".to_string(),
            )));
        }
        // no streams at a time is no snapshots at all
        if self.migration.concurrent_streams == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.migration.concurrent_streams is zero; at least one stream has to be installed at a time".to_string(),
            )));
        }
        // no moves per node is no plan that can ever step
        if self.rebalance.moves_per_node == 0 {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.rebalance.moves_per_node is zero; a plan needs at least one move per member at a time".to_string(),
            )));
        }
        // a hysteresis is a share
        if !(0.0..1.0).contains(&self.rebalance.hysteresis) {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.rebalance.hysteresis has to be at least 0 and under 1".to_string(),
            )));
        }
        // the capacity a plan reads arrives on reports, so it cannot look more often than they come
        if self.rebalance.plan_interval.duration()
            < Duration::from_millis(self.failure_detector.interval_ms)
        {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.rebalance.plan_interval is shorter than failure_detector.interval_ms; the capacity it plans from arrives on reports".to_string(),
            )));
        }
        // the retention budget has to hold the active segment and one sealed one, or every
        // sweep forces a snapshot; a segment the node names none of is cut to fit it (O149), so
        // only a named one, or a budget under two of the smallest, is refused here
        if self.replication.retained_bytes < 2 * self.replication.segment_bytes() {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.replication.retained_bytes is under twice segment_bytes; the budget cannot hold two segments".to_string(),
            )));
        }
        // a group commit delay is a wait added to every write's sync, so it is bounded well
        // under anything a client would call slow
        if self.replication.wal_commit_delay.duration() > MAX_WAL_COMMIT_DELAY {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
                "cluster.replication.wal_commit_delay is over {MAX_WAL_COMMIT_DELAY:?}; it is added to every write's sync"
            ))));
        }
        // the timers the groups derive from the failover base have to be timers at all
        if self.primary_failover_after.duration() < Duration::from_millis(100) {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.primary_failover_after is under 100ms; the groups' heartbeat is a tenth of it".to_string(),
            )));
        }
        // a read over an object lane has to have time for its answer to come (item 316)
        if self.transport.object_read_timeout.duration() < Duration::from_millis(100) {
            return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                "cluster.transport.object_read_timeout is under 100ms; a read over an object lane would be refused before its answer could come".to_string(),
            )));
        }
        // a minimum retransmission timeout the kernel takes, or none at all (item 304)
        crate::server::conf::check_rto_min("cluster.transport.rto_min", self.transport.rto_min.duration())?;
        // and a congestion control for its object lanes that a kernel could name (F112)
        crate::server::conf::check_congestion(
            "cluster.transport.object_congestion",
            self.transport.object_congestion.as_deref(),
        )?;
        // the advertised address has to be one, whether or not anything dials it yet
        self.advertised(interface)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Cluster, Consistency, DurationSpec, FailureDomains};
    use std::time::Duration;

    /// A duration parses from each unit and refuses what is not one
    #[test]
    fn a_duration_parses_its_units() {
        assert_eq!(
            DurationSpec::parse("500ms").unwrap().duration(),
            Duration::from_millis(500)
        );
        assert_eq!(
            DurationSpec::parse("5s").unwrap().duration(),
            Duration::from_secs(5)
        );
        assert_eq!(
            DurationSpec::parse("30m").unwrap().duration(),
            Duration::from_secs(1800)
        );
        assert_eq!(
            DurationSpec::parse("2h").unwrap().duration(),
            Duration::from_secs(7200)
        );
        assert!(
            DurationSpec::parse("5").is_err(),
            "a bare number has no unit"
        );
        assert!(DurationSpec::parse("5d").is_err(), "days are not a unit");
        assert!(DurationSpec::parse("ms").is_err(), "a unit with no number");
        // microseconds, a scan's poll budget's unit (O224)
        assert_eq!(
            DurationSpec::parse("40us").unwrap().duration(),
            Duration::from_micros(40)
        );
        assert!(DurationSpec::parse("us").is_err(), "a unit with no number");
    }

    /// A duration is written back in the largest unit that fits, and round trips
    #[test]
    fn a_duration_round_trips() {
        for text in ["500ms", "5s", "30m", "2h", "90s", "1500ms", "40us", "1500us"] {
            let parsed = DurationSpec::parse(text).unwrap();
            let again = DurationSpec::parse(&parsed.to_string()).unwrap();
            assert_eq!(parsed, again, "{text} did not round trip");
        }
        assert_eq!(DurationSpec::parse("30m").unwrap().to_string(), "30m");
        assert_eq!(DurationSpec::parse("1800s").unwrap().to_string(), "30m");
        // a whole millisecond in microseconds reads in milliseconds, anything finer in microseconds,
        // and nothing as it always did (O224)
        assert_eq!(DurationSpec::parse("2000us").unwrap().to_string(), "2ms");
        assert_eq!(DurationSpec::parse("40us").unwrap().to_string(), "40us");
        assert_eq!(DurationSpec::from(Duration::ZERO).to_string(), "0ms");
    }

    /// The defaults are the ones C1 writes down
    #[test]
    fn the_defaults_are_c1s() {
        let cluster = Cluster::default();
        assert_eq!(cluster.control_voters, 3);
        assert_eq!(cluster.replication_factor, 3);
        assert_eq!(cluster.write_consistency, Consistency::Quorum);
        assert_eq!(cluster.read_consistency, Consistency::One);
        assert_eq!(cluster.port, 12001);
        assert_eq!(cluster.control_port, 12002);
        assert_eq!(cluster.control_core, 0);
        assert!(!cluster.control_core_shared);
        assert_eq!(
            cluster.auto_remove_after.map(|grace| grace.duration()),
            Some(Duration::from_secs(1800))
        );
        assert_eq!(
            cluster.primary_failover_after.duration(),
            Duration::from_secs(5)
        );
        assert_eq!(cluster.failure_detector.interval_ms, 500);
        assert!((cluster.failure_detector.phi_threshold - 8.0).abs() < f64::EPSILON);
        assert_eq!(cluster.failure_detector.window, 100);
        assert_eq!(cluster.failure_detector.min_samples, 5);
        assert!(cluster.dial.is_empty());
        // the transport bounds and timers are the ones the configuration page writes down
        assert_eq!(cluster.transport.data_queue_bytes, 64 * 1024 * 1024);
        assert_eq!(cluster.transport.control_queue_bytes, 8 * 1024 * 1024);
        assert_eq!(cluster.transport.bulk_queue_bytes, 64 * 1024 * 1024);
        assert_eq!(
            cluster.transport.forward_timeout.duration(),
            Duration::from_secs(5)
        );
        assert_eq!(
            cluster.transport.reconnect_min.duration(),
            Duration::from_millis(100)
        );
        assert_eq!(
            cluster.transport.reconnect_max.duration(),
            Duration::from_secs(5)
        );
    }

    /// What this build does not implement is refused by name, and what it does is accepted
    #[test]
    fn validation_refuses_what_is_not_built() {
        // a bootstrapping node on a real interface is what runs
        Cluster::default()
            .bootstrap(true)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("a bootstrap was refused");
        // a joiner names the control addresses it discovers the cluster through
        Cluster::default()
            .seeds(vec!["10.0.0.1:12002".to_string()])
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("a joiner was refused");
        // and a seed has to be an address
        let error = Cluster::default()
            .seeds(vec!["seed-one".to_string()])
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a seed that is not an address was accepted");
        assert!(format!("{error}").contains("host:port"), "{error}");
        // a node creates a cluster or joins one, not both
        let error = Cluster::default()
            .bootstrap(true)
            .seeds(vec!["10.0.0.1:12002".to_string()])
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a bootstrapper with seeds started");
        assert!(format!("{error}").contains("not both"), "{error}");
        // a node that does neither is nothing
        assert!(Cluster::default()
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES
            )
            .is_err());
        // the strong read level is Quorum; All is refused naming C6 (F41)
        let error = Cluster::default()
            .bootstrap(true)
            .read_consistency(Consistency::All)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("read_consistency All was accepted");
        assert!(format!("{error}").contains("C6"), "{error}");
        Cluster::default()
            .bootstrap(true)
            .read_consistency(Consistency::Quorum)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("read_consistency Quorum was refused");
        // a dial override has to be an address, and one that is parses
        let node = super::NodeId::mint();
        assert!(Cluster::default()
            .bootstrap(true)
            .dial(node, Some("nowhere".to_string()), None)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES
            )
            .is_err());
        Cluster::default()
            .bootstrap(true)
            .dial(node, Some("127.0.0.1:1".to_string()), None)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("a dial override was refused");
        // the detector needs samples before it can suspect anybody
        let mut no_samples = Cluster::default().bootstrap(true);
        no_samples.failure_detector.min_samples = 0;
        assert!(no_samples
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES
            )
            .is_err());
        // peer tls is accepted now, but a certificate that cannot be read is refused as it is read
        let mut with_missing_tls = Cluster::default().bootstrap(true);
        with_missing_tls.tls = Some(super::PeerTls {
            cert: "/does/not/exist/cert.pem".into(),
            key: "/does/not/exist/key.pem".into(),
            ca: "/does/not/exist/ca.pem".into(),
            bind_identity: true,
        });
        assert!(
            with_missing_tls
                .validate(
                    "127.0.0.1",
                    crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES
                )
                .is_err(),
            "an unreadable certificate was accepted"
        );
        // an even voter count is not a quorum anyone wants
        assert!(Cluster::default()
            .bootstrap(true)
            .control_voters(2)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES
            )
            .is_err());
        // an unspecified interface with nothing advertised is not an address
        assert!(Cluster::default()
            .bootstrap(true)
            .validate("0.0.0.0", crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES)
            .is_err());
        Cluster::default()
            .bootstrap(true)
            .advertise("10.0.0.2")
            .validate("0.0.0.0", crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES)
            .expect("an advertised address on 0.0.0.0 was refused");
        // a write acknowledged by one replica is refused by name until there is an API for it
        // ([F40](../../../../docs/src/features/replication.md))
        let error = Cluster::default()
            .bootstrap(true)
            .write_consistency(Consistency::One)
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a One write policy was accepted");
        assert!(format!("{error}").contains("C5"), "{error}");
        // a proposal that outlives the forward deadline answers nobody
        let mut long_write = Cluster::default().bootstrap(true);
        long_write.replication.write_timeout = DurationSpec(Duration::from_secs(6));
        let error = long_write
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a write timeout past the forward timeout was accepted");
        assert!(format!("{error}").contains("forward_timeout"), "{error}");
        // and the groups' timers derive from the failover base, which has to be a timer
        let error = Cluster::default()
            .bootstrap(true)
            .primary_failover_after(Duration::from_millis(50))
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a failover base under 100ms was accepted");
        assert!(format!("{error}").contains("heartbeat"), "{error}");
        Cluster::default()
            .bootstrap(true)
            .primary_failover_after(Duration::from_millis(100))
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("a failover base of 100ms was refused");
        // the snapshot settings have bounds of their own ([F43](../../../../docs/src/features/node-recovery.md))
        let mut big_chunk = Cluster::default().bootstrap(true);
        big_chunk.replication.snapshot_chunk_bytes = 1024 * 1024;
        let error = big_chunk
            .validate("127.0.0.1", 64 * 1024)
            .expect_err("a chunk larger than a frame was accepted");
        assert!(
            format!("{error}").contains("snapshot_chunk_bytes"),
            "{error}"
        );
        // an append batch rides one frame and one replication queue, and is some bytes
        // ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md))
        let error = Cluster::default()
            .bootstrap(true)
            .validate("127.0.0.1", 4 * 1024 * 1024)
            .expect_err("an append batch larger than a frame was accepted");
        assert!(format!("{error}").contains("append_batch_bytes"), "{error}");
        let mut over_queue = Cluster::default().bootstrap(true);
        over_queue.replication.append_batch_bytes = over_queue.transport.replication_queue_bytes;
        let error = over_queue
            .validate("127.0.0.1", u32::MAX)
            .expect_err("an append batch larger than the replication queue was accepted");
        assert!(
            format!("{error}").contains("replication_queue_bytes"),
            "{error}"
        );
        let mut nothing = Cluster::default().bootstrap(true);
        nothing.replication.append_batch_bytes = 0;
        let error = nothing
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("an append batch bound of zero was accepted");
        assert!(format!("{error}").contains("append_batch_bytes"), "{error}");
        let mut short_transfer = Cluster::default().bootstrap(true);
        short_transfer.replication.snapshot_timeout = DurationSpec(Duration::from_secs(1));
        let error = short_transfer
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a snapshot timeout under the write timeout was accepted");
        assert!(format!("{error}").contains("snapshot_timeout"), "{error}");
        let mut tight_budget = Cluster::default().bootstrap(true);
        tight_budget.replication.segment_bytes = Some(super::DEFAULT_SEGMENT_BYTES);
        tight_budget.replication.retained_bytes = super::DEFAULT_SEGMENT_BYTES;
        let error = tight_budget
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a retention budget under two segments was accepted");
        assert!(format!("{error}").contains("retained_bytes"), "{error}");
        // the repair settings have bounds of their own ([F44](../../../../docs/src/features/repair.md))
        let mut short_scrub = Cluster::default().bootstrap(true);
        short_scrub.repair.timeout = DurationSpec(Duration::from_secs(1));
        let error = short_scrub
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a repair timeout under the write timeout was accepted");
        assert!(format!("{error}").contains("repair.timeout"), "{error}");
        let mut tight_interval = Cluster::default().bootstrap(true);
        tight_interval.repair.scrub_interval = Some(DurationSpec(Duration::from_secs(60)));
        let error = tight_interval
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a scrub interval under the repair timeout was accepted");
        assert!(format!("{error}").contains("scrub_interval"), "{error}");
        let mut none_at_once = Cluster::default().bootstrap(true);
        none_at_once.repair.concurrent = 0;
        let error = none_at_once
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("no repairs at a time was accepted");
        assert!(format!("{error}").contains("repair.concurrent"), "{error}");
        // a retry window under the write timeout would expire a retry the write itself allows
        let mut short_window = Cluster::default().bootstrap(true);
        short_window.replication.retry_window = DurationSpec(Duration::from_millis(100));
        let error = short_window
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a retry window under the write timeout was accepted");
        assert!(format!("{error}").contains("retry_window"), "{error}");
        // and so do the migration settings ([F45](../../../../docs/src/features/replica-migration.md))
        let mut short_move = Cluster::default().bootstrap(true);
        short_move.migration.timeout = DurationSpec(Duration::from_secs(1));
        let error = short_move
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a migration timeout under the snapshot timeout was accepted");
        assert!(format!("{error}").contains("migration.timeout"), "{error}");
        let mut no_moves = Cluster::default().bootstrap(true);
        no_moves.migration.concurrent = 0;
        let error = no_moves
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("no moves at a time was accepted");
        assert!(
            format!("{error}").contains("migration.concurrent"),
            "{error}"
        );
        let mut scheduled = Cluster::default().bootstrap(true);
        scheduled.repair.scrub_interval = Some(DurationSpec(Duration::from_secs(3600)));
        scheduled
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("an hourly scrub was refused");
    }

    /// The repair block's defaults are the documented ones, and every field parses
    #[test]
    fn the_repair_block_parses_with_its_defaults() {
        let defaults = super::Repair::default();
        assert_eq!(
            defaults.scrub_interval, None,
            "a scheduled scrub is off by default"
        );
        assert_eq!(defaults.timeout.duration(), Duration::from_secs(300));
        assert_eq!(defaults.concurrent, 1);
        assert!(
            defaults.unreadable,
            "a stalled copy is repaired unasked by default"
        );
        // a block naming every field
        let parsed: super::Repair = serde_yaml::from_str(
            "scrub_interval: \"6h\"\ntimeout: \"2m\"\nconcurrent: 2\nunreadable: false\n",
        )
        .expect("a full repair block parses");
        assert_eq!(
            parsed.scrub_interval.map(|spec| spec.duration()),
            Some(Duration::from_secs(6 * 3600))
        );
        assert_eq!(parsed.timeout.duration(), Duration::from_secs(120));
        assert_eq!(parsed.concurrent, 2);
        assert!(!parsed.unreadable);
        // an explicit null is never, an empty block is the defaults, an unknown field is refused
        let never: super::Repair =
            serde_yaml::from_str("scrub_interval: null\n").expect("null parses");
        assert_eq!(never.scrub_interval, None);
        let empty: super::Repair = serde_yaml::from_str("{}").expect("an empty block parses");
        assert_eq!(empty, defaults);
        assert!(serde_yaml::from_str::<super::Repair>("install: true\n").is_err());
    }

    /// The migration block's defaults are the documented ones, and every field parses
    /// ([F45](../../../../docs/src/features/replica-migration.md))
    #[test]
    fn the_migration_block_parses_with_its_defaults() {
        let defaults = super::Migration::default();
        assert_eq!(defaults.catchup_lag, 64);
        assert_eq!(defaults.timeout.duration(), Duration::from_secs(600));
        assert_eq!(defaults.retire_after.duration(), Duration::from_secs(300));
        assert_eq!(defaults.concurrent, 1);
        // the transfer budgets and the reserve ([F46](../../../../docs/src/features/capacity-rebalancing.md))
        assert_eq!(defaults.stream_bytes_per_sec, 64 * 1024 * 1024);
        assert_eq!(defaults.concurrent_streams, 2);
        assert_eq!(defaults.disk_reserve, 1024 * 1024 * 1024);
        // a block naming every field
        let parsed: super::Migration = serde_yaml::from_str(
            "catchup_lag: 8\ntimeout: \"20m\"\nretire_after: \"1m\"\nconcurrent: 2\nstream_bytes_per_sec: \"8MiB\"\nconcurrent_streams: 1\ndisk_reserve: \"2GiB\"\n",
        )
        .expect("a full migration block parses");
        assert_eq!(parsed.catchup_lag, 8);
        assert_eq!(parsed.timeout.duration(), Duration::from_secs(1200));
        assert_eq!(parsed.retire_after.duration(), Duration::from_secs(60));
        assert_eq!(parsed.concurrent, 2);
        assert_eq!(parsed.stream_bytes_per_sec, 8 * 1024 * 1024);
        assert_eq!(parsed.concurrent_streams, 1);
        assert_eq!(parsed.disk_reserve, 2 * 1024 * 1024 * 1024);
        // zero is an unlimited budget
        let unlimited: super::Migration =
            serde_yaml::from_str("stream_bytes_per_sec: 0\n").expect("zero parses");
        assert_eq!(unlimited.stream_bytes_per_sec, 0);
        // an empty block is the defaults, an unknown field is refused
        let empty: super::Migration = serde_yaml::from_str("{}").expect("an empty block parses");
        assert_eq!(empty, defaults);
        assert!(serde_yaml::from_str::<super::Migration>("budget: 1\n").is_err());
    }

    /// The rebalance block's defaults are the documented ones, every field parses, and the
    /// bounds are refused by name ([F46](../../../../docs/src/features/capacity-rebalancing.md))
    #[test]
    fn the_rebalance_block_parses_with_its_defaults() {
        let defaults = super::Rebalance::default();
        assert_eq!(defaults.moves_per_node, 1);
        assert!((defaults.hysteresis - 0.10).abs() < f64::EPSILON);
        assert_eq!(defaults.plan_interval.duration(), Duration::from_secs(5));
        let parsed: super::Rebalance =
            serde_yaml::from_str("moves_per_node: 2\nhysteresis: 0.25\nplan_interval: \"2s\"\n")
                .expect("a full rebalance block parses");
        assert_eq!(parsed.moves_per_node, 2);
        assert!((parsed.hysteresis - 0.25).abs() < f64::EPSILON);
        assert_eq!(parsed.plan_interval.duration(), Duration::from_secs(2));
        let empty: super::Rebalance = serde_yaml::from_str("{}").expect("an empty block parses");
        assert_eq!(empty, defaults);
        assert!(serde_yaml::from_str::<super::Rebalance>("weight: 3\n").is_err());
        // the bounds: no moves, a hysteresis that is not a share, an interval under the reports
        let mut none = Cluster::default().bootstrap(true);
        none.rebalance.moves_per_node = 0;
        let error = none
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("no moves per node was accepted");
        assert!(format!("{error}").contains("moves_per_node"), "{error}");
        let mut wide = Cluster::default().bootstrap(true);
        wide.rebalance.hysteresis = 1.5;
        let error = wide
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a hysteresis over one was accepted");
        assert!(format!("{error}").contains("hysteresis"), "{error}");
        let mut eager = Cluster::default().bootstrap(true);
        eager.rebalance.plan_interval = DurationSpec(Duration::from_millis(100));
        let error = eager
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a plan interval under the reports was accepted");
        assert!(format!("{error}").contains("plan_interval"), "{error}");
        // and the migration budgets: a budget under a chunk, no streams at a time
        let mut trickle = Cluster::default().bootstrap(true);
        trickle.migration.stream_bytes_per_sec = 1024;
        let error = trickle
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("a budget under a chunk was accepted");
        assert!(
            format!("{error}").contains("stream_bytes_per_sec"),
            "{error}"
        );
        let mut no_streams = Cluster::default().bootstrap(true);
        no_streams.migration.concurrent_streams = 0;
        let error = no_streams
            .validate(
                "127.0.0.1",
                crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect_err("no streams at a time was accepted");
        assert!(format!("{error}").contains("concurrent_streams"), "{error}");
        // the weight is this node's and parses beside the rest
        let weighted: Cluster =
            serde_yaml::from_str("bootstrap: true\nweight: 3\n").expect("a weighted node parses");
        assert_eq!(weighted.weight, Some(3));
        assert_eq!(Cluster::default().weight, None);
    }

    /// A node's failure domains parse beside the rest, absent is the machine's own host, a rack
    /// and a zone parse beside the host, and a name that cannot be one or a level no build acts
    /// on is refused by name ([F81](../../../../docs/src/features/failure-domains.md),
    /// [F83](../../../../docs/src/features/rack-and-zone-domains.md))
    #[test]
    fn failure_domains_parse_and_a_bad_host_is_refused() {
        let max_frame = crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
        // a named host is this node's, and validates
        let named: Cluster =
            serde_yaml::from_str("bootstrap: true\nfailure_domains:\n  host: titan\n")
                .expect("a named host parses");
        assert_eq!(named.failure_domains, FailureDomains::host("titan"));
        named
            .validate("127.0.0.1", max_frame)
            .expect("a named host validates");
        // absent is the default, which names no host and leaves the machine's
        let absent: Cluster =
            serde_yaml::from_str("bootstrap: true\n").expect("a block without domains parses");
        assert_eq!(absent.failure_domains, FailureDomains::default());
        assert_eq!(
            Cluster::default().failure_domains,
            FailureDomains::default()
        );
        // an empty host is refused at validation, naming the key
        let empty = Cluster::default()
            .bootstrap(true)
            .failure_domains(FailureDomains::host(" "));
        let error = empty
            .validate("127.0.0.1", max_frame)
            .expect_err("an empty host was accepted");
        assert!(
            format!("{error}").contains("cluster.failure_domains.host"),
            "{error}"
        );
        // a rack and a zone parse beside the host, and validate
        let racked: Cluster = serde_yaml::from_str(
            "bootstrap: true\nfailure_domains:\n  host: titan\n  rack: r1\n  zone: east\n",
        )
        .expect("a rack and a zone parse");
        assert_eq!(
            racked.failure_domains,
            FailureDomains::host("titan").rack("r1").zone("east")
        );
        racked
            .validate("127.0.0.1", max_frame)
            .expect("a rack and a zone validate");
        // a blank rack is refused at validation, naming its own key
        let blank = Cluster::default()
            .bootstrap(true)
            .failure_domains(FailureDomains::host("titan").rack(""));
        let error = blank
            .validate("127.0.0.1", max_frame)
            .expect_err("a blank rack was accepted");
        assert!(
            format!("{error}").contains("cluster.failure_domains.rack"),
            "{error}"
        );
        // and a level no build places by is refused when the block is read
        let row = serde_yaml::from_str::<Cluster>(
            "bootstrap: true\nfailure_domains:\n  host: titan\n  row: r1\n",
        );
        assert!(row.is_err(), "a row was accepted");
    }

    /// The replication block's defaults are the documented ones, and every field parses
    #[test]
    fn the_replication_block_parses_with_its_defaults() {
        let defaults = super::Replication::default();
        assert_eq!(defaults.write_timeout.duration(), Duration::from_secs(5));
        assert_eq!(defaults.pending_bytes, 64 * 1024 * 1024);
        // no segment named, and 40 MiB read from it since O149 (10 MiB before)
        assert_eq!(defaults.segment_bytes, None);
        assert_eq!(defaults.segment_bytes(), 40 * 1024 * 1024);
        assert_eq!(defaults.checkpoint_entries, 1024);
        assert_eq!(defaults.retained_entries, 100_000);
        assert_eq!(defaults.log_cache_bytes, 16 * 1024 * 1024);
        assert_eq!(defaults.volatile_log_bytes, 256 * 1024 * 1024);
        // the snapshot and retention settings ([F43](../../../../docs/src/features/node-recovery.md))
        assert_eq!(defaults.snapshot_chunk_bytes, 1024 * 1024);
        assert_eq!(
            defaults.snapshot_timeout.duration(),
            Duration::from_secs(300)
        );
        assert_eq!(defaults.retry_window.duration(), Duration::from_secs(300));
        assert_eq!(defaults.install_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(defaults.retained_bytes, 1024 * 1024 * 1024);
        assert_eq!(defaults.wal_commit_delay.duration(), Duration::ZERO);
        // every strong read sends a round unless lease reads are asked for (F100)
        assert!(!defaults.lease_reads);
        // every WAL buffered unless a mode is named, and each mode read by its name (F138)
        assert_eq!(defaults.wal_mode, crate::server::wal::WalMode::Buffered);
        for (name, mode) in [
            ("buffered", crate::server::wal::WalMode::Buffered),
            ("direct", crate::server::wal::WalMode::Direct),
            ("shared", crate::server::wal::WalMode::Shared),
        ] {
            let named: super::Replication =
                serde_yaml::from_str(&format!("wal_mode: {name}\n")).expect("a wal mode parses");
            assert_eq!(named.wal_mode, mode);
        }
        assert!(serde_yaml::from_str::<super::Replication>("wal_mode: fast\n").is_err());
        let leased: super::Replication =
            serde_yaml::from_str("lease_reads: true\n").expect("lease reads parse");
        assert!(leased.lease_reads);
        // a block naming every field, in the sizes an operator writes
        let parsed: super::Replication = serde_yaml::from_str(
            "write_timeout: \"2s\"\npending_bytes: \"8MiB\"\nsegment_bytes: \"1MiB\"\ncheckpoint_entries: 64\nretained_entries: 128\nlog_cache_bytes: \"1MiB\"\nvolatile_log_bytes: \"4MiB\"\nsnapshot_chunk_bytes: \"256KiB\"\nsnapshot_timeout: \"1m\"\ninstall_bytes: \"64MiB\"\nretained_bytes: \"4MiB\"\nretry_window: \"2m\"\n",
        )
        .expect("a full replication block parses");
        assert_eq!(parsed.snapshot_chunk_bytes, 256 * 1024);
        assert_eq!(parsed.snapshot_timeout.duration(), Duration::from_secs(60));
        assert_eq!(parsed.retry_window.duration(), Duration::from_secs(120));
        assert_eq!(parsed.install_bytes, 64 * 1024 * 1024);
        assert_eq!(parsed.retained_bytes, 4 * 1024 * 1024);
        assert_eq!(parsed.write_timeout.duration(), Duration::from_secs(2));
        assert_eq!(parsed.pending_bytes, 8 * 1024 * 1024);
        assert_eq!(parsed.segment_bytes, Some(1024 * 1024));
        assert_eq!(parsed.segment_bytes(), 1024 * 1024);
        assert_eq!(parsed.checkpoint_entries, 64);
        assert_eq!(parsed.retained_entries, 128);
        assert_eq!(parsed.volatile_log_bytes, 4 * 1024 * 1024);
        // an empty block is the defaults, and an unknown field is refused
        let empty: super::Replication = serde_yaml::from_str("{}").expect("an empty block parses");
        assert_eq!(empty, defaults);
        assert!(serde_yaml::from_str::<super::Replication>("fsync_every: 3\n").is_err());
    }

    /// A node that names no segment keeps 40 MiB where its retention budget holds two of them and half
    /// its budget where it does not, so a budget set for the old default's 10 MiB segments still
    /// starts; a segment it names is kept and judged against the budget as before (O149)
    #[test]
    fn an_unnamed_segment_fits_its_retention_budget() {
        const MIB: u64 = 1024 * 1024;
        // the resolved size and whether a node with it validates
        let judge = |yaml: &str| {
            let mut cluster = Cluster::default().bootstrap(true);
            cluster.replication = serde_yaml::from_str(yaml).expect("the block parses");
            let valid = cluster
                .validate("127.0.0.1", crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES)
                .is_ok();
            (cluster.replication.segment_bytes(), valid)
        };
        // the default budget holds two of the default's segments
        assert_eq!(judge("{}"), (40 * MIB, true));
        assert_eq!(judge("retained_bytes: 80MiB\n"), (40 * MIB, true));
        // a budget set for 10 MiB segments takes half of itself, in whole mebibytes
        assert_eq!(judge("retained_bytes: 32MiB\n"), (16 * MIB, true));
        assert_eq!(judge("retained_bytes: 79MiB\n"), (39 * MIB, true));
        assert_eq!(judge("retained_bytes: 3MiB\n"), (MIB, true));
        // never under a mebibyte, so a budget under two of those is refused as it always was
        assert_eq!(judge("retained_bytes: 1MiB\n"), (MIB, false));
        // a named segment is kept whatever the budget, and refused past half of it
        assert_eq!(judge("segment_bytes: 10MiB\nretained_bytes: 32MiB\n"), (10 * MIB, true));
        assert_eq!(judge("segment_bytes: 40MiB\nretained_bytes: 32MiB\n"), (40 * MIB, false));
        assert_eq!(judge("segment_bytes: 64MiB\n"), (64 * MIB, true));
    }

    /// The backup block's defaults are the documented ones, every field parses, and the
    /// bounds are refused by name ([F49](../../../../docs/src/features/backup-and-recovery.md))
    #[test]
    fn the_backup_block_parses_with_its_defaults() {
        use crate::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
        let defaults = super::Backup::default();
        assert_eq!(defaults.concurrent, 1);
        assert_eq!(defaults.timeout.duration(), Duration::from_secs(600));
        // a block naming every field
        let parsed: super::Backup = serde_yaml::from_str("concurrent: 2\ntimeout: \"20m\"\n")
            .expect("a full backup block parses");
        assert_eq!(parsed.concurrent, 2);
        assert_eq!(parsed.timeout.duration(), Duration::from_secs(1200));
        // an empty block is the defaults, and an unknown field is refused
        let empty: super::Backup = serde_yaml::from_str("{}").expect("an empty block parses");
        assert_eq!(empty, defaults);
        assert!(serde_yaml::from_str::<super::Backup>("compress: true\n").is_err());
        // no drivers, and a deadline under a snapshot's, are refused by name
        let mut cluster = Cluster::default().bootstrap(true);
        cluster.backup.concurrent = 0;
        let error = cluster
            .validate("127.0.0.1", DEFAULT_MAX_FRAME_BYTES)
            .expect_err("no drivers");
        assert!(format!("{error}").contains("backup.concurrent"), "{error}");
        let mut cluster = Cluster::default().bootstrap(true);
        cluster.backup.timeout = DurationSpec(Duration::from_secs(1));
        let error = cluster
            .validate("127.0.0.1", DEFAULT_MAX_FRAME_BYTES)
            .expect_err("a short deadline");
        assert!(format!("{error}").contains("backup.timeout"), "{error}");
    }

    /// A wire pin is accepted inside the range this build reads and refused by name outside it
    /// ([F48](../../../../docs/src/features/rolling-compatibility.md))
    #[test]
    fn the_transport_block_refuses_a_pin_outside_the_range() {
        use crate::shared::protocol::{
            DEFAULT_MAX_FRAME_BYTES, MIN_PEER_VERSION, PROTOCOL_VERSION,
        };
        // no pin is the default, and the newest the build speaks
        assert_eq!(super::Transport::default().wire_version, None);
        // a pin anywhere in the range validates
        for pin in MIN_PEER_VERSION..=PROTOCOL_VERSION {
            let mut cluster = Cluster::default().bootstrap(true);
            cluster.transport.wire_version = Some(pin);
            cluster
                .validate("127.0.0.1", DEFAULT_MAX_FRAME_BYTES)
                .expect("a pin in the range validates");
        }
        // one below the floor or above the newest is refused naming the range
        for pin in [MIN_PEER_VERSION - 1, PROTOCOL_VERSION + 1, 0, 255] {
            let mut cluster = Cluster::default().bootstrap(true);
            cluster.transport.wire_version = Some(pin);
            let error = cluster
                .validate("127.0.0.1", DEFAULT_MAX_FRAME_BYTES)
                .expect_err("a pin outside the range is refused");
            let text = format!("{error}");
            assert!(
                text.contains("wire_version") && text.contains(&MIN_PEER_VERSION.to_string()),
                "{text}"
            );
        }
        // and the block parses the pin from yaml
        let parsed: super::Transport =
            serde_yaml::from_str(&format!("wire_version: {MIN_PEER_VERSION}\n"))
                .expect("a pin parses");
        assert_eq!(parsed.wire_version, Some(MIN_PEER_VERSION));
    }
}
