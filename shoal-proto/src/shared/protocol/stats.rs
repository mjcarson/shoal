//! What a cluster's nodes are doing, as the `Stats` admin read answers it
//!
//! ```text
//!  shard ── GroupReport.writes (cumulative) ──▶ node control thread ── EWMA ──▶ NodeStats
//!                                                        │
//!                                    StatusReport.stats  ▼
//!                                              control leader ── Stats ──▶ ClusterStatsView
//! ```
//!
//! Every counter here is cumulative since the shard that holds it started, and every rate is a
//! trailing estimate the node derives from the counters' change between two of its report ticks
//! ([F52](../../../../docs/src/features/cluster-stats.md)). Nothing here is committed: a node's
//! figures ride its status report to the control leader, which keeps the newest of each in
//! memory, so a figure is always as old as the report it came in and the view says how old.
//!
//! The bodies are JSON like every other admin read, and every field decodes from a frame that
//! leaves it out, so a build from before a field reads a newer frame and the other way round.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::shared::identity::NodeId;
use crate::shared::levels::LatencyLevel;
use crate::shared::protocol::scan::ScanEnded;
use crate::shared::responses::ResponseActionNames;

/// The kinds a node's answers to its clients are counted by, in the order every array of them
/// is kept ([F65](../../../../docs/src/features/query-figures-home-tab.md))
///
/// The five query kinds a client can send, `error` for an answer that failed, whatever the
/// query was: a failure is read out of the answer, which no longer says what was asked. And
/// `refused` for a conditional write whose condition did not hold, read out of the answer the
/// same way ([F68](../../../../docs/src/features/conditional-writes.md)). A conditional write that
/// was applied is counted as the insert, update or delete it was.
pub const QUERY_OPS: [&str; 7] = [
    "get", "exists", "insert", "update", "delete", "error", "refused",
];

/// The kinds among [`QUERY_OPS`] that read a table
pub const READ_OPS: [&str; 2] = ["get", "exists"];

/// The kinds among [`QUERY_OPS`] that change a table
pub const WRITE_OPS: [&str; 3] = ["insert", "update", "delete"];

/// Where an answer of a kind is counted among [`QUERY_OPS`]
///
/// # Arguments
///
/// * `kind` - The kind the answer says it is
#[must_use]
pub fn query_op_index(kind: &ResponseActionNames) -> usize {
    match kind {
        // a partition's totals are read as its rows are, and are counted with them (F195)
        ResponseActionNames::Get | ResponseActionNames::Total => 0,
        ResponseActionNames::Exists => 1,
        ResponseActionNames::Insert => 2,
        ResponseActionNames::Update => 3,
        ResponseActionNames::Delete => 4,
        ResponseActionNames::Error => 5,
        ResponseActionNames::Refused => 6,
    }
}

/// How many rows and bytes a group's writes have applied, since its shard started
///
/// Counted once per committed command on every replica that applies it. The bytes are the
/// replicated intent's size - the row for an insert or update, the key for a delete - which is
/// what the log carries, not what the archives end up holding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WriteCounters {
    /// Rows inserted
    pub inserts: u64,
    /// Rows updated
    pub updates: u64,
    /// Rows deleted
    pub deletes: u64,
    /// Bytes of the inserts' intents
    pub insert_bytes: u64,
    /// Bytes of the updates' intents
    pub update_bytes: u64,
    /// Bytes of the deletes' intents
    pub delete_bytes: u64,
    /// Updates and deletes that found no row to change
    pub misses: u64,
}

impl WriteCounters {
    /// Add another set of counters to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The counters to add
    pub fn absorb(&mut self, other: &WriteCounters) {
        // every counter is summed on its own
        self.inserts = self.inserts.saturating_add(other.inserts);
        self.updates = self.updates.saturating_add(other.updates);
        self.deletes = self.deletes.saturating_add(other.deletes);
        self.insert_bytes = self.insert_bytes.saturating_add(other.insert_bytes);
        self.update_bytes = self.update_bytes.saturating_add(other.update_bytes);
        self.delete_bytes = self.delete_bytes.saturating_add(other.delete_bytes);
        self.misses = self.misses.saturating_add(other.misses);
    }

    /// What these counters gained since an earlier reading of them, or `None` if any went back
    ///
    /// A counter going backwards means the shard holding it started again, which the caller
    /// treats as a reset rather than as a negative rate.
    ///
    /// # Arguments
    ///
    /// * `prev` - The earlier reading
    #[must_use]
    pub fn delta(&self, prev: &WriteCounters) -> Option<WriteCounters> {
        // any counter below its earlier reading is a restart of the shard it lives on
        Some(WriteCounters {
            inserts: self.inserts.checked_sub(prev.inserts)?,
            updates: self.updates.checked_sub(prev.updates)?,
            deletes: self.deletes.checked_sub(prev.deletes)?,
            insert_bytes: self.insert_bytes.checked_sub(prev.insert_bytes)?,
            update_bytes: self.update_bytes.checked_sub(prev.update_bytes)?,
            delete_bytes: self.delete_bytes.checked_sub(prev.delete_bytes)?,
            misses: self.misses.checked_sub(prev.misses)?,
        })
    }

    /// Whether nothing has been counted
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == WriteCounters::default()
    }
}

/// The hops a node took for its clients' queries, since its shards started
///
/// A query a client sends to the node that serves it takes none of them; one sent anywhere
/// else is forwarded to a holder, or proposed through a leader on another node, or waits on a
/// read barrier another node grants. A client routing by topology exists to keep all three at
/// zero, and these are what show whether it does
/// ([F74](../../../../docs/src/features/client-routing.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HopCounters {
    /// Queries and shares this node forwarded to another node, which held no copy here
    pub forwarded: u64,
    /// Writes this node proposed through their group's leader on another node
    pub proposals_hopped: u64,
    /// Strong reads whose read barrier this node asked of a leader on another node
    pub barriers_hopped: u64,
}

impl HopCounters {
    /// Add another shard's counters to these
    ///
    /// # Arguments
    ///
    /// * `other` - The counters to add
    pub fn absorb(&mut self, other: &HopCounters) {
        // every counter is summed on its own
        self.forwarded = self.forwarded.saturating_add(other.forwarded);
        self.proposals_hopped = self.proposals_hopped.saturating_add(other.proposals_hopped);
        self.barriers_hopped = self.barriers_hopped.saturating_add(other.barriers_hopped);
    }

    /// What these counters gained since an earlier reading, a counter below its earlier reading
    /// read whole
    ///
    /// A counter going backwards means its shard started again, which counts from zero.
    ///
    /// # Arguments
    ///
    /// * `prev` - The earlier reading
    #[must_use]
    pub fn since(&self, prev: &HopCounters) -> HopCounters {
        // a counter that went backwards belongs to a shard that started again
        let gained = |now: u64, then: u64| now.checked_sub(then).unwrap_or(now);
        HopCounters {
            forwarded: gained(self.forwarded, prev.forwarded),
            proposals_hopped: gained(self.proposals_hopped, prev.proposals_hopped),
            barriers_hopped: gained(self.barriers_hopped, prev.barriers_hopped),
        }
    }

    /// Whether nothing has been counted
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == HopCounters::default()
    }
}

/// Where a node's replication lanes were read, since its shards started
/// ([F84](../../../../docs/src/features/replication-lane-handoff.md))
///
/// A replication lane names the slot its requests are for in its hello, and the shard that
/// accepts it hands it to the executor hosting that slot, so every append is read where it is
/// applied. These say whether that happened: on a node whose peers all name a slot,
/// `requests_crossed` stays at zero, and a lane from a build before F84 is `unnamed` and keeps
/// the hop every lane took before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ReplicationLanes {
    /// Lanes this node accepted on one executor and handed to the executor hosting their slot
    pub handed_out: u64,
    /// Lanes an executor took in from the one that accepted them
    pub taken_in: u64,
    /// Lanes accepted by the executor that hosts their slot, served where they landed
    pub in_place: u64,
    /// Lanes whose hello named no slot, or one this node does not have, served where they landed
    pub unnamed: u64,
    /// Requests read on the executor hosting the slot they name
    pub requests_here: u64,
    /// Requests read on another executor and handed to their slot's host as a buffer
    pub requests_crossed: u64,
    /// The payload bytes of those crossing requests
    pub bytes_crossed: u64,
}

impl ReplicationLanes {
    /// Add another shard's counters to these
    ///
    /// # Arguments
    ///
    /// * `other` - The counters to add
    pub fn absorb(&mut self, other: &ReplicationLanes) {
        // every counter is summed on its own
        self.handed_out = self.handed_out.saturating_add(other.handed_out);
        self.taken_in = self.taken_in.saturating_add(other.taken_in);
        self.in_place = self.in_place.saturating_add(other.in_place);
        self.unnamed = self.unnamed.saturating_add(other.unnamed);
        self.requests_here = self.requests_here.saturating_add(other.requests_here);
        self.requests_crossed = self.requests_crossed.saturating_add(other.requests_crossed);
        self.bytes_crossed = self.bytes_crossed.saturating_add(other.bytes_crossed);
    }

    /// Whether nothing has been counted, which is a standalone node or a build before F84
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == ReplicationLanes::default()
    }
}

/// What a node's clients cancelled and what that saved, since its shards started
/// ([F75](../../../../docs/src/features/client-cancel.md))
///
/// Counted where each thing happens: a cancel read off a client's socket on the shard that
/// coordinates its connection, a query answered `Cancelled` on the shard that would have run it,
/// an answer or a stream left unwritten in the relay that would have written it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CancelCounters {
    /// Cancels this node's clients sent it
    pub received: u64,
    /// Cancels this node passed to another node that held shares of the bundle
    pub forwarded: u64,
    /// Queries this node answered `Cancelled` instead of running, its own clients' or a peer's
    pub refused: u64,
    /// Answers the relays dropped because their bundle was cancelled
    pub dropped: u64,
    /// Bytes of those answers that were never written
    pub dropped_bytes: u64,
    /// Streamed answers cut after their first frame was written
    pub cut: u64,
    /// Cancels the node's board was too full to record, which stopped answers and no work
    pub unrecorded: u64,
}

impl CancelCounters {
    /// Add another shard's counters to these
    ///
    /// # Arguments
    ///
    /// * `other` - The counters to add
    pub fn absorb(&mut self, other: &CancelCounters) {
        // every counter is summed on its own
        self.received = self.received.saturating_add(other.received);
        self.forwarded = self.forwarded.saturating_add(other.forwarded);
        self.refused = self.refused.saturating_add(other.refused);
        self.dropped = self.dropped.saturating_add(other.dropped);
        self.dropped_bytes = self.dropped_bytes.saturating_add(other.dropped_bytes);
        self.cut = self.cut.saturating_add(other.cut);
        self.unrecorded = self.unrecorded.saturating_add(other.unrecorded);
    }

    /// What these counters gained since an earlier reading, a counter below its earlier reading
    /// read whole
    ///
    /// A counter going backwards means its shard started again, which counts from zero.
    ///
    /// # Arguments
    ///
    /// * `prev` - The earlier reading
    #[must_use]
    pub fn since(&self, prev: &CancelCounters) -> CancelCounters {
        // a counter that went backwards belongs to a shard that started again
        let gained = |now: u64, then: u64| now.checked_sub(then).unwrap_or(now);
        CancelCounters {
            received: gained(self.received, prev.received),
            forwarded: gained(self.forwarded, prev.forwarded),
            refused: gained(self.refused, prev.refused),
            dropped: gained(self.dropped, prev.dropped),
            dropped_bytes: gained(self.dropped_bytes, prev.dropped_bytes),
            cut: gained(self.cut, prev.cut),
            unrecorded: gained(self.unrecorded, prev.unrecorded),
        }
    }

    /// Whether nothing has been counted
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == CancelCounters::default()
    }
}

/// A rate as three trailing estimates, per second
///
/// Each is an exponentially weighted moving average with the time constant its name says, so
/// `r10s` answers a change within seconds and `r5m` smooths over the minutes a rebalance takes.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Rates {
    /// Over roughly the last ten seconds
    pub r10s: f64,
    /// Over roughly the last minute
    pub r1m: f64,
    /// Over roughly the last five minutes
    pub r5m: f64,
}

impl Rates {
    /// Add another set of rates to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The rates to add
    pub fn absorb(&mut self, other: &Rates) {
        // an average of a sum is the sum of the averages
        self.r10s += other.r10s;
        self.r1m += other.r1m;
        self.r5m += other.r5m;
    }

    /// Whether every window reads zero
    #[must_use]
    pub fn is_zero(&self) -> bool {
        self.r10s == 0.0 && self.r1m == 0.0 && self.r5m == 0.0
    }
}

/// The rate of every write counter, per second
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WriteRates {
    /// Rows inserted
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub inserts: Rates,
    /// Rows updated
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub updates: Rates,
    /// Rows deleted
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub deletes: Rates,
    /// Bytes inserted
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub insert_bytes: Rates,
    /// Bytes updated
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub update_bytes: Rates,
    /// Bytes deleted
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub delete_bytes: Rates,
    /// Updates and deletes that found no row
    #[serde(skip_serializing_if = "Rates::is_zero")]
    pub misses: Rates,
}

impl WriteRates {
    /// Add another set of rates to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The rates to add
    pub fn absorb(&mut self, other: &WriteRates) {
        // every rate is summed on its own
        self.inserts.absorb(&other.inserts);
        self.updates.absorb(&other.updates);
        self.deletes.absorb(&other.deletes);
        self.insert_bytes.absorb(&other.insert_bytes);
        self.update_bytes.absorb(&other.update_bytes);
        self.delete_bytes.absorb(&other.delete_bytes);
        self.misses.absorb(&other.misses);
    }

    /// Whether every rate reads zero
    #[must_use]
    pub fn is_zero(&self) -> bool {
        self.inserts.is_zero()
            && self.updates.is_zero()
            && self.deletes.is_zero()
            && self.insert_bytes.is_zero()
            && self.update_bytes.is_zero()
            && self.delete_bytes.is_zero()
            && self.misses.is_zero()
    }
}

/// What a node answered its clients of one kind
///
/// Counted where a client's query arrived and was answered, so a query is counted once however
/// many shards and nodes served it, and on the node the client reached rather than the ones that
/// hold its rows ([F65](../../../../docs/src/features/query-figures-home-tab.md)).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct OpStats {
    /// The kind, one of [`QUERY_OPS`]
    pub op: String,
    /// Answers per second
    pub rate: Rates,
    /// Bytes of those answers per second, as written to the clients
    pub bytes_out: Rates,
    /// The median time from a query's bundle arriving to its answer being written, in
    /// milliseconds, over roughly the last ten seconds; none when too few were timed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_ms: Option<f64>,
    /// The 99th percentile of the same
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_ms: Option<f64>,
    /// Answers since the node's shards started
    pub answers_total: u64,
    /// Bytes of those answers since the node's shards started
    pub bytes_out_total: u64,
}

/// What a node answered its clients, by kind, and how long they waited
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryStats {
    /// Every kind the node has answered, in the order of [`QUERY_OPS`]
    pub ops: Vec<OpStats>,
    /// Bytes of the bundles the node's clients sent, per second
    pub bytes_in: Rates,
    /// Bytes of those bundles since the node's shards started
    pub bytes_in_total: u64,
    /// The median wait over every kind but `error`, in milliseconds
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_ms: Option<f64>,
    /// The 99th percentile of the same
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_ms: Option<f64>,
    /// One in how many bundles was timed; every answer is counted whatever this is
    pub sampled_every: u32,
}

impl QueryStats {
    /// Whether these are no figures at all, which is what a build from before F65 sends
    ///
    /// A node from F65 on always names its sampling, one or more, even before any client has
    /// sent it anything, so an idle node and an older build are told apart by this alone.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sampled_every == 0 && self.ops.is_empty() && self.bytes_in_total == 0
    }

    /// One kind's figures, if the node has answered any of it
    ///
    /// # Arguments
    ///
    /// * `op` - The kind, one of [`QUERY_OPS`]
    #[must_use]
    pub fn op(&self, op: &str) -> Option<&OpStats> {
        self.ops.iter().find(|stats| stats.op == op)
    }

    /// The answers per second of several kinds together, over their ten second windows
    ///
    /// # Arguments
    ///
    /// * `ops` - The kinds, each one of [`QUERY_OPS`]
    #[must_use]
    pub fn rate_of(&self, ops: &[&str]) -> f64 {
        // folded from a positive zero, since an empty sum of floats is a negative one
        ops.iter()
            .filter_map(|op| self.op(op))
            .fold(0.0, |sum, stats| sum + stats.rate.r10s)
    }

    /// The answer bytes per second of several kinds together, over their ten second windows
    ///
    /// # Arguments
    ///
    /// * `ops` - The kinds, each one of [`QUERY_OPS`]
    #[must_use]
    pub fn bytes_out_of(&self, ops: &[&str]) -> f64 {
        // folded from a positive zero, since an empty sum of floats is a negative one
        ops.iter()
            .filter_map(|op| self.op(op))
            .fold(0.0, |sum, stats| sum + stats.bytes_out.r10s)
    }
}

/// The hops a node took for its clients' queries, per second and since its shards started
/// ([F74](../../../../docs/src/features/client-routing.md))
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HopStats {
    /// Queries and shares forwarded to another node, per second
    pub forwarded: Rates,
    /// Writes proposed through a leader on another node, per second
    pub proposals_hopped: Rates,
    /// Read barriers asked of a leader on another node, per second
    pub barriers_hopped: Rates,
    /// Every hop since the node's shards started
    pub totals: HopCounters,
}

impl HopStats {
    /// Whether these are no figures at all: a build from before F74, or a node nothing hopped on
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.totals.is_zero()
            && self.forwarded.is_zero()
            && self.proposals_hopped.is_zero()
            && self.barriers_hopped.is_zero()
    }

    /// Every hop per second together, over the ten second windows
    #[must_use]
    pub fn per_sec(&self) -> f64 {
        self.forwarded.r10s + self.proposals_hopped.r10s + self.barriers_hopped.r10s
    }
}

/// What a node's clients cancelled, per second and since its shards started
/// ([F75](../../../../docs/src/features/client-cancel.md))
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CancelStats {
    /// Cancels the node's clients sent it, per second
    pub received: Rates,
    /// Queries the node answered `Cancelled` instead of running, per second
    pub refused: Rates,
    /// Answer bytes the node's relays left unwritten, per second
    pub dropped_bytes: Rates,
    /// Everything counted since the node's shards started
    pub totals: CancelCounters,
}

impl CancelStats {
    /// Whether these are no figures at all: a build from before F75, or a node nothing was
    /// cancelled on
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.totals.is_zero()
            && self.received.is_zero()
            && self.refused.is_zero()
            && self.dropped_bytes.is_zero()
    }
}

/// What one node holds and does for one table, or for every table together
///
/// Every figure is counted twice: over every copy the node hosts, and over the copies whose
/// group it leads. A cluster's hosted figures count a row once per replica; its led figures
/// count it once, which is what a sum across the members should use.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TableStats {
    /// The table, by the name the schema spells it; empty for a node's total
    pub table: String,
    /// Tablet groups the node hosts
    pub groups: u64,
    /// Tablet groups the node leads
    pub groups_led: u64,
    /// Tablets the node hosts
    pub tablets: u64,
    /// Tablets the node leads
    pub tablets_led: u64,
    /// Partitions the node's archives hold; unarchived writes are not counted until compacted
    pub partitions: u64,
    /// Partitions the archives of the groups it leads hold
    pub partitions_led: u64,
    /// Partitions the node's archives hold as a base with fragments over it
    pub chained: u64,
    /// Bytes the node's archives hold
    pub bytes: u64,
    /// Bytes the archives of the groups it leads hold
    pub bytes_led: u64,
    /// The write rates over every copy the node hosts
    #[serde(skip_serializing_if = "WriteRates::is_zero")]
    pub applied: WriteRates,
    /// The write rates over the copies whose group it leads
    #[serde(skip_serializing_if = "WriteRates::is_zero")]
    pub led: WriteRates,
    /// The write counters over every copy the node hosts
    #[serde(skip_serializing_if = "WriteCounters::is_zero")]
    pub applied_total: WriteCounters,
    /// The write counters over the copies whose group it leads
    #[serde(skip_serializing_if = "WriteCounters::is_zero")]
    pub led_total: WriteCounters,
}

impl TableStats {
    /// Add another table's figures to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The figures to add
    pub fn absorb(&mut self, other: &TableStats) {
        // placement and size figures are summed
        self.groups += other.groups;
        self.groups_led += other.groups_led;
        self.tablets += other.tablets;
        self.tablets_led += other.tablets_led;
        self.partitions += other.partitions;
        self.partitions_led += other.partitions_led;
        self.chained += other.chained;
        self.bytes += other.bytes;
        self.bytes_led += other.bytes_led;
        // and so are rates and counters
        self.applied.absorb(&other.applied);
        self.led.absorb(&other.led);
        self.applied_total.absorb(&other.applied_total);
        self.led_total.absorb(&other.led_total);
    }

    /// Whether the table holds nothing on the node and nothing was ever written to it there
    ///
    /// A standalone node hosts a table's tablets in no group, and names it whatever it holds of it,
    /// as a node that hosts its groups does ([F182](../../../../docs/src/features/standalone-stats.md)).
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.groups == 0
            && self.tablets == 0
            && self.partitions == 0
            && self.bytes == 0
            && self.applied_total.is_zero()
            && self.applied.is_zero()
    }
}

/// What one node holds and does, as the node itself last derived it
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeStats {
    /// The node
    pub node: NodeId,
    /// When the node derived these, in milliseconds since the epoch by its own clock
    #[serde(default)]
    pub at_ms: u64,
    /// How long the node has been deriving rates, in milliseconds; a window longer than this
    /// is still warming up
    #[serde(default)]
    pub observed_ms: u64,
    /// How many shards reported
    #[serde(default)]
    pub shards: u64,
    /// The name the node's machine gives itself (`gethostname`), which is how the admin tools
    /// name the member ([F64](../../../../docs/src/features/stats-tui.md))
    ///
    /// Empty from a build before F64, or when the node could not read it; a reader falls back
    /// to another name for the member then.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub hostname: String,
    /// Every table with anything to say, by name
    #[serde(default)]
    pub tables: Vec<TableStats>,
    /// Every table together
    #[serde(default)]
    pub total: TableStats,
    /// Snapshot bytes the node streamed out, per second
    #[serde(default)]
    pub stream_sent: Rates,
    /// Snapshot bytes the node streamed in, per second
    #[serde(default)]
    pub stream_received: Rates,
    /// Snapshot bytes the node streamed out since its shards started
    #[serde(default)]
    pub stream_sent_total: u64,
    /// Snapshot bytes the node streamed in since its shards started
    #[serde(default)]
    pub stream_received_total: u64,
    /// The free bytes on the node's tightest storage root, zero when it could not read them
    ///
    /// The root that fills first is the one that stops the node taking a move; every root's
    /// figures are in the node's status report and the leader's `Members` answer
    /// ([F82](../../../../docs/src/features/root-capacity.md)).
    #[serde(default)]
    pub free_bytes: u64,
    /// Bytes every volatile group's log holds in memory
    #[serde(default)]
    pub volatile_bytes: u64,
    /// The groups this node leads that wrote the most over the last interval, busiest first
    ///
    /// Every member applies every write, so the applied rates cannot say which leader does the
    /// work; a leader's own groups' rates can
    /// ([O64](../../../../docs/src/appendix/optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)).
    #[serde(default)]
    pub hot_groups: Vec<GroupRate>,
    /// Bytes of rows the shards hold in memory, which their eviction budgets bound
    #[serde(default)]
    pub memory_bytes: u64,
    /// The shards' eviction budgets together
    #[serde(default)]
    pub memory_budget: u64,
    /// Bytes the shards' archive maps hold in memory, which no budget counts
    ///
    /// Since F76 the map is paged: this is each map's delta, its runs' directories and filters,
    /// and its cached index pages, bounded by its settings apart from the filters' bits a key.
    #[serde(default)]
    pub archive_map_bytes: u64,
    /// Bytes the shards' tables' partition indexes hold, which no budget counts
    #[serde(default)]
    pub table_index_bytes: u64,
    /// Bytes the shards' WAL indexes of their retained entries hold, which no budget counts
    #[serde(default)]
    pub wal_index_bytes: u64,
    /// Bytes the shards' eviction lists hold, an entry per evictable partition, which no
    /// budget counts
    #[serde(default)]
    pub lru_bytes: u64,
    /// What the node's order indexes hold and have done (F164)
    #[serde(default)]
    pub order: OrderStats,
    /// Writes of a table that declares no order refused `KeyCollision`, every table on every shard summed: a
    /// key whose whole 64-bit hash another key's live partition has
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)). A declared table's
    /// are counted in [`OrderStats::collisions`].
    #[serde(default)]
    pub key_collisions: u64,
    /// The process's resident memory: the rows, and everything the eviction budget does not
    /// count - the archive maps, the logs' caches, the groups' state and every buffer
    #[serde(default)]
    pub resident_bytes: u64,
    /// WAL batches synced per second over the last interval, one `fdatasync` each
    #[serde(default)]
    pub wal_syncs_per_sec: f64,
    /// WAL bytes synced per second over the last interval
    #[serde(default)]
    pub wal_bytes_per_sec: f64,
    /// Segments the shards' WALs hold
    #[serde(default)]
    pub wal_segments: u64,
    /// Sealed segments handed to a compactor and not yet merged by every table in them: the
    /// compactors' backlog, in segments
    #[serde(default)]
    pub compacting_segments: u64,
    /// Entries committed and not yet applied, over every copy the node hosts
    #[serde(default)]
    pub apply_lag: u64,
    /// Bytes proposed through the node and not yet answered
    #[serde(default)]
    pub pending_bytes: u64,
    /// Each shard's writes applied per second over the last interval, by shard
    ///
    /// A shard is one core, and every copy it hosts applies on it, so a node whose busiest
    /// shard applies far more than its others is paced by that one core
    /// ([O64](../../../../docs/src/appendix/optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)).
    #[serde(default)]
    pub shard_writes_per_sec: Vec<f64>,
    /// How many groups each shard leads, by shard
    ///
    /// A leader proposes, replicates and answers for its group on its shard's core, so the
    /// leads a node holds can sit on a few of its cores however evenly the node's share is
    /// counted (O64).
    #[serde(default)]
    pub shard_groups_led: Vec<u32>,
    /// The mean time one WAL batch took to write and sync over the last interval, in
    /// milliseconds
    ///
    /// A device that flushes its cache on every sync shows here, and so does one that is
    /// failing (O64).
    #[serde(default)]
    pub wal_sync_ms: f64,
    /// The mean appends one WAL sync carried over the last interval
    #[serde(default)]
    pub wal_appends_per_sync: f64,
    /// The share of the last interval's WAL syncs in each size bucket: under 4 KiB, 16 KiB,
    /// 64 KiB, 256 KiB and 1 MiB, and the rest
    ///
    /// A group commit that settles on small batches shows as the first buckets filling (O64).
    #[serde(default)]
    pub wal_sync_sizes: Vec<f64>,
    /// What the node answered its clients, by kind, and how long they waited
    /// ([F65](../../../../docs/src/features/query-figures-home-tab.md))
    ///
    /// Empty from a build before F65, which is the only build that leaves it out of the frame:
    /// a node from F65 on sends it even when no client has sent it anything.
    #[serde(default, skip_serializing_if = "QueryStats::is_empty")]
    pub queries: QueryStats,
    /// The hops the node took for its clients' queries
    /// ([F74](../../../../docs/src/features/client-routing.md))
    ///
    /// Left out of the frame while nothing has hopped, so a node no client ever sent elsewhere
    /// writes what a build from before F74 did.
    #[serde(default, skip_serializing_if = "HopStats::is_empty")]
    pub hops: HopStats,
    /// Where the node's replication lanes were read, since its shards started
    /// ([F84](../../../../docs/src/features/replication-lane-handoff.md))
    ///
    /// Left out of the frame while nothing was counted, as a standalone node's are.
    #[serde(default, skip_serializing_if = "ReplicationLanes::is_empty")]
    pub replication_lanes: ReplicationLanes,
    /// What the node's clients cancelled, and the work and bytes that saved
    /// ([F75](../../../../docs/src/features/client-cancel.md))
    ///
    /// Left out of the frame while nothing was cancelled, so a node no client ever cancelled on
    /// writes what a build from before F75 did.
    #[serde(default, skip_serializing_if = "CancelStats::is_empty")]
    pub cancels: CancelStats,
    /// What the node's recovery found and did, by pool
    /// ([F88](../../../../docs/src/features/recovery-and-moves.md))
    ///
    /// Stale and overflowed positions are counted from the records of the groups the node leads,
    /// so each stale position is counted on one member; the rest since the node started.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub recovery: std::collections::BTreeMap<String, RecoveryFigures>,
    /// What the node's object executors did with the erasure code
    /// ([F90](../../../../docs/src/features/erasure-coded-pools.md))
    ///
    /// Left out of the frame while nothing was coded, as a node of replicated pools alone is.
    #[serde(default, skip_serializing_if = "CodecFigures::is_empty")]
    pub codec: CodecFigures,
    /// What each bucket holds and what its clients were answered, by bucket
    /// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub buckets: std::collections::BTreeMap<String, BucketFigures>,
    /// The rows the shards evicted under memory pressure since they started, by what began each
    /// pass ([F104](../../../../docs/src/features/memory-in-a-capture.md))
    ///
    /// Left out of the frame while nothing was evicted, and zero from a build before F104.
    #[serde(default, skip_serializing_if = "EvictionFigures::is_zero")]
    pub evictions: EvictionFigures,
    /// The node's walk pages and scans since it started, by class
    /// ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
    ///
    /// Left out of the frame while the node walked nothing, and zero from a build before M23.
    #[serde(default, skip_serializing_if = "ScanFigures::is_zero")]
    pub scans: ScanFigures,
    /// Each shard's scan steps and the cpu its executor is pinned to, in shard order
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    ///
    /// Left out of the frame while no shard took a scan step, and empty from a build before it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scan_steps_by_shard: Vec<ShardScanSteps>,
    /// Each shard's loop held by what it was doing, and how long a client's bundle and a routed
    /// query waited for it, in shard order: kept only by a node built with `shoal-core`'s
    /// `loop-profile` feature, an attribution build
    /// ([O140](../../../../docs/src/appendix/optimizations.md#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts))
    ///
    /// Left out of the frame by every other build.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub loop_profile: Vec<ShardLoopProfile>,
    /// What the node's cache of read units did since it started, summed over its object
    /// executors ([F102](../../../../docs/src/features/read-unit-cache.md), F104)
    ///
    /// Left out of the frame on a node that keeps none, and zero from a build before F104.
    #[serde(default, skip_serializing_if = "CacheReport::is_zero")]
    pub object_cache: CacheReport,
    /// The object work the node had in flight when it reported, and what it refused or gave up
    /// since it started ([F108](../../../../docs/src/features/object-work-in-flight.md))
    ///
    /// Left out of the frame on a node with no object executors, and zero from a build before
    /// F108.
    #[serde(default, skip_serializing_if = "ObjectWork::is_zero")]
    pub objects: ObjectWork,
    /// The writes the node's shards shed since they started, by what shed each
    /// ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
    ///
    /// Left out of the frame while nothing was shed, and zero from a build before item 357's fix.
    #[serde(default, skip_serializing_if = "WriteSheds::is_zero")]
    pub write_sheds: WriteSheds,
    /// What each latency level asked of the node and waited for since it started
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    ///
    /// Left out of the frame while no level counted anything, and zero from a build before F180.
    #[serde(default, skip_serializing_if = "LevelsFigures::is_zero")]
    pub levels: LevelsFigures,
}

/// What shed a write: the bound it would have passed, decided before anything of it was applied
/// ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
///
/// Every one answers the write `Shedding`, which is definite, so a client may send it again. The
/// walk's sheds of a page are its own (`ShedCause` in the shard's walk), and a read's at the shard
/// mesh's admission bound are the transport view's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteShedCause {
    /// A group's leader let no more of its writes into its log within a quarter of the write's
    /// budget ([Resolved #129](../../../../docs/src/appendix/resolved/overload-sheds.md)), its own
    /// or one hopped to it
    Gate,
    /// The bytes proposed and unanswered for a group on the proposing shard past
    /// `replication.pending_bytes`
    PendingBytes,
    /// Every volatile group's log together past `replication.volatile_log_bytes`
    VolatileLog,
    /// The write waited in the server until its group forgot identities minted after its own
    /// ([Resolved #180](../../../../docs/src/appendix/resolved/first-write-past-identity-memory.md))
    ForgottenIdentity,
    /// The queue of a data lane to the node that owns the write was full when it was forwarded
    ForwardQueue,
    /// The shard was assembling as many streamed bundles as its budget holds: a bundle refused
    /// before it was read, so counted once whatever it held
    Assembly,
    /// A standalone table held `networking.max_pending_writes` writes waiting to be made durable
    /// ([Resolved #15](../../../../docs/src/appendix/resolved/backlog-bounds.md))
    PendingWrites,
    /// A standalone table held `networking.max_parked_queries` queries parked on partition reads,
    /// and the write needed one
    Parked,
}

impl WriteShedCause {
    /// The cause's name, as a log and a capture spell it
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            WriteShedCause::Gate => "gate",
            WriteShedCause::PendingBytes => "pending_bytes",
            WriteShedCause::VolatileLog => "volatile_log",
            WriteShedCause::ForgottenIdentity => "forgotten_identity",
            WriteShedCause::ForwardQueue => "forward_queue",
            WriteShedCause::Assembly => "assembly",
            WriteShedCause::PendingWrites => "pending_writes",
            WriteShedCause::Parked => "parked",
        }
    }
}

/// The writes a shard or a node shed, by what shed each
/// ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
///
/// Counted where the shed is decided, so a write hopped to its group's leader and shed by its gate
/// is counted once, on the leader, and a write a coordinator splits is counted once a share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WriteSheds {
    /// Shed by a group's gate
    pub gate: u64,
    /// Shed past a group's pending bytes
    pub pending_bytes: u64,
    /// Shed past the volatile logs' bytes
    pub volatile_log: u64,
    /// Shed once their group forgot identities minted after theirs
    pub forgotten_identity: u64,
    /// Shed by a full queue to the node that owns them
    pub forward_queue: u64,
    /// Streamed bundles shed by a shard's budget for assembling them, each once whatever it held
    pub assembly: u64,
    /// Shed past a standalone table's pending writes
    pub pending_writes: u64,
    /// Shed past a standalone table's parked queries
    pub parked: u64,
}

impl WriteSheds {
    /// Count one write shed under its cause
    ///
    /// # Arguments
    ///
    /// * `cause` - What shed it
    pub fn count(&mut self, cause: WriteShedCause) {
        // the cause's own count
        let count = match cause {
            WriteShedCause::Gate => &mut self.gate,
            WriteShedCause::PendingBytes => &mut self.pending_bytes,
            WriteShedCause::VolatileLog => &mut self.volatile_log,
            WriteShedCause::ForgottenIdentity => &mut self.forgotten_identity,
            WriteShedCause::ForwardQueue => &mut self.forward_queue,
            WriteShedCause::Assembly => &mut self.assembly,
            WriteShedCause::PendingWrites => &mut self.pending_writes,
            WriteShedCause::Parked => &mut self.parked,
        };
        *count += 1;
    }

    /// Add another shard's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &WriteSheds) {
        self.gate += other.gate;
        self.pending_bytes += other.pending_bytes;
        self.volatile_log += other.volatile_log;
        self.forgotten_identity += other.forgotten_identity;
        self.forward_queue += other.forward_queue;
        self.assembly += other.assembly;
        self.pending_writes += other.pending_writes;
        self.parked += other.parked;
    }

    /// Each cause that shed anything, by its name, in the order the causes are declared
    #[must_use]
    pub fn named(&self) -> Vec<(&'static str, u64)> {
        // every cause with its count, those that shed nothing left out
        [
            (WriteShedCause::Gate, self.gate),
            (WriteShedCause::PendingBytes, self.pending_bytes),
            (WriteShedCause::VolatileLog, self.volatile_log),
            (WriteShedCause::ForgottenIdentity, self.forgotten_identity),
            (WriteShedCause::ForwardQueue, self.forward_queue),
            (WriteShedCause::Assembly, self.assembly),
            (WriteShedCause::PendingWrites, self.pending_writes),
            (WriteShedCause::Parked, self.parked),
        ]
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(cause, count)| (cause.name(), count))
        .collect()
    }

    /// Every write shed, whatever shed it
    #[must_use]
    pub fn total(&self) -> u64 {
        self.gate
            + self.pending_bytes
            + self.volatile_log
            + self.forgotten_identity
            + self.forward_queue
            + self.assembly
            + self.pending_writes
            + self.parked
    }

    /// Whether nothing was shed
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == WriteSheds::default()
    }
}

/// What began a shard's pass of evictions ([F104](../../../../docs/src/features/memory-in-a-capture.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    /// The shard's own rows, as it counts them, past its budget
    Budget,
    /// The process's resident memory past the node's, read at most every quarter second
    Resident,
    /// The process past the node's memory by more than eviction could free of the node's rows, and
    /// the shard's evictable rows past the reserve it keeps there
    /// ([item 338](../../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    Floor,
}

/// The rows a node's shards evicted under memory pressure, by what began each pass
/// ([F104](../../../../docs/src/features/memory-in-a-capture.md))
///
/// A shard evicts when its rows pass its own budget or when the process's resident memory passes
/// the node's. The second binds on the lab, where a shard's count of its rows is a tenth of what
/// the process holds. Each pass frees about two fifths of the rows the shard counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EvictionFigures {
    /// Passes begun by a shard's rows past its own budget
    pub budget_passes: u64,
    /// The partitions those passes evicted
    pub budget_partitions: u64,
    /// The bytes of rows those passes evicted, as the shards count rows
    pub budget_bytes: u64,
    /// Passes begun by the process's resident memory past the node's
    pub resident_passes: u64,
    /// The partitions those passes evicted
    pub resident_partitions: u64,
    /// The bytes of rows those passes evicted, as the shards count rows
    pub resident_bytes: u64,
    /// Checks that found the process past the node's memory and had its caches of read units give
    /// units back instead of evicting rows ([F107](../../../../docs/src/features/cache-default-share.md))
    pub cache_yields: u64,
    /// Checks that found the process past the node's memory by more than eviction could free of the
    /// node's rows: past its floor, where evicting every evictable row could not bring it under, so
    /// its shards hold their evictable rows to a reserve instead ([item 338](../../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    pub floor_checks: u64,
    /// Passes begun past the floor by a shard's rows above its reserve
    pub floor_passes: u64,
    /// The partitions those passes evicted
    pub floor_partitions: u64,
    /// The bytes of rows those passes evicted, as the shards count rows
    pub floor_bytes: u64,
    /// Checks that found the process past the node's memory and began paying what a purge budget left
    /// owed on the shard's thread, a piece a poll, before any cache or row
    /// ([O219](../../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget)).
    /// The lab's fourth cell's build returned it whole at the check instead
    pub owed_returns: u64,
    /// The bytes those payments returned
    pub owed_bytes: u64,
    /// The pieces those payments returned, each one return of at most a huge page in a poll of its own
    pub owed_pieces: u64,
    /// Checks that put the eviction they would have made off to the next check, for a payment they began;
    /// never two checks running
    pub owed_deferrals: u64,
    /// Loaded partitions' trees evictions handed to their shard's own task, freed a piece a poll there, where each
    /// was dropped on the shard's loop in one call
    /// ([O229](../../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
    pub freed_trees: u64,
    /// What those trees' rows were counted at when they were evicted
    pub freed_bytes: u64,
    /// The pieces those trees were freed in, each at most a piece's rows in a poll of its own
    pub freed_pieces: u64,
    /// Checks past the node's memory that put the eviction they would have made off to the next check while evicted
    /// trees were still being freed; never two checks running, with `owed_deferrals`
    pub freeing_deferrals: u64,
}

impl EvictionFigures {
    /// Count one pass of evictions under what began it
    ///
    /// # Arguments
    ///
    /// * `pressure` - What began the pass
    /// * `partitions` - The partitions it evicted
    /// * `bytes` - The bytes of rows it evicted
    pub fn count(&mut self, pressure: MemoryPressure, partitions: u64, bytes: u64) {
        // the pass and what it freed, under what began it
        let (passes, evicted, freed) = match pressure {
            MemoryPressure::Budget => (
                &mut self.budget_passes,
                &mut self.budget_partitions,
                &mut self.budget_bytes,
            ),
            MemoryPressure::Resident => (
                &mut self.resident_passes,
                &mut self.resident_partitions,
                &mut self.resident_bytes,
            ),
            MemoryPressure::Floor => (
                &mut self.floor_passes,
                &mut self.floor_partitions,
                &mut self.floor_bytes,
            ),
        };
        *passes += 1;
        *evicted += partitions;
        *freed += bytes;
    }

    /// Add another shard's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &EvictionFigures) {
        self.budget_passes += other.budget_passes;
        self.budget_partitions += other.budget_partitions;
        self.budget_bytes += other.budget_bytes;
        self.resident_passes += other.resident_passes;
        self.resident_partitions += other.resident_partitions;
        self.resident_bytes += other.resident_bytes;
        self.cache_yields += other.cache_yields;
        self.floor_checks += other.floor_checks;
        self.floor_passes += other.floor_passes;
        self.floor_partitions += other.floor_partitions;
        self.floor_bytes += other.floor_bytes;
        self.owed_returns += other.owed_returns;
        self.owed_bytes += other.owed_bytes;
        self.owed_pieces += other.owed_pieces;
        self.owed_deferrals += other.owed_deferrals;
        self.freed_trees += other.freed_trees;
        self.freed_bytes += other.freed_bytes;
        self.freed_pieces += other.freed_pieces;
        self.freeing_deferrals += other.freeing_deferrals;
    }

    /// Whether no pass evicted anything
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == EvictionFigures::default()
    }
}

/// The steps of a loop's hold a figure counts past, in microseconds: W12's budget fails a scan whose
/// step passes the first ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
pub const STEP_BOUNDS_US: [u64; 3] = [100, 1_000, 10_000];

/// What a future's polls held their thread for: its own cpu across every poll, and the polls that
/// held it past each of [`STEP_BOUNDS_US`] by the wall with the longest of them
/// ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
///
/// A page's merge, its wave readers and a scan page's task run on their shard's thread in its scan
/// or medium queue, apart from its loop's steps, so a poll of one holds the shard's gets as long as
/// a step does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollHolds {
    /// The future's own cpu across every poll, in nanoseconds: a page's part's polls' wall unless a
    /// test asked for its thread's clock, since
    /// [O212](../../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)
    pub cpu_ns: u64,
    /// Its polls that held their thread past each of [`STEP_BOUNDS_US`] by the wall
    pub past: [u64; 3],
    /// Its longest poll by the wall, in nanoseconds
    pub longest_ns: u64,
    /// Its polls, every one counted
    /// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    pub polls: u64,
}

impl PollHolds {
    /// Count one poll as its clocks read it
    ///
    /// # Arguments
    ///
    /// * `wall_ns` - How long the poll held its thread by the wall, in nanoseconds
    /// * `cpu_ns` - Its thread's own cpu in it, in nanoseconds
    pub fn count(&mut self, wall_ns: u64, cpu_ns: u64) {
        // its own cpu summed, and the bounds it passed by the wall
        self.cpu_ns = self.cpu_ns.saturating_add(cpu_ns);
        for (past, bound) in self.past.iter_mut().zip(STEP_BOUNDS_US) {
            if wall_ns > bound * 1_000 {
                *past += 1;
            }
        }
        // and the longest, and the poll itself (O189)
        self.longest_ns = self.longest_ns.max(wall_ns);
        self.polls = self.polls.saturating_add(1);
    }

    /// Add another future's polls to these, the longest kept as the longer
    ///
    /// # Arguments
    ///
    /// * `other` - The other future's polls
    pub fn absorb(&mut self, other: &PollHolds) {
        // every count summed, the longest the longer of the two
        self.cpu_ns = self.cpu_ns.saturating_add(other.cpu_ns);
        for (past, more) in self.past.iter_mut().zip(other.past) {
            *past += more;
        }
        self.longest_ns = self.longest_ns.max(other.longest_ns);
        self.polls = self.polls.saturating_add(other.polls);
    }
}

/// The kinds of step a scan's page holds its shard's core for
/// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepKind {
    /// A page's capture: its tablet's resident keys looked at, its own selected, each captured or
    /// planned, and its archive's view taken
    Capture,
    /// An encode step: a planned partition looked up again and a piece of it, the whole of it or its
    /// archive's bytes taken, and since F137 the small planned partitions after it, each whole
    Encode,
    /// An ordered page's step of its order index, on its page's task: a range of the index's entries read
    /// and merged and, for a page of entries, handed out into its chunks, each hold of its core apart where an
    /// await of it waited
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    Index,
}

/// What the kernel did to a thread inside one step: the page faults it took and the times it was
/// switched off its cpu, read from the thread's own counters
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// A fault's time is the thread's own on any kernel, and a switch's is another thread's; an
/// interrupt's is the thread's own on a kernel without irq time accounting and is counted here
/// by nothing, so a step past its bound on its own cpu with no fault was held by its work or by
/// the interrupts its cpu took.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KernelEvents {
    /// Page faults served without a read from a device
    pub minor_faults: u64,
    /// Page faults that read from a device
    pub major_faults: u64,
    /// Times the thread gave its cpu up itself: it blocked, on a lock or a read
    pub voluntary_switches: u64,
    /// Times the kernel took its cpu from it: it was preempted
    pub involuntary_switches: u64,
}

impl KernelEvents {
    /// Add another step's or shard's events to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other events
    pub fn absorb(&mut self, other: &KernelEvents) {
        // every count summed, saturating: they only grow
        self.minor_faults = self.minor_faults.saturating_add(other.minor_faults);
        self.major_faults = self.major_faults.saturating_add(other.major_faults);
        self.voluntary_switches = self.voluntary_switches.saturating_add(other.voluntary_switches);
        self.involuntary_switches = self.involuntary_switches.saturating_add(other.involuntary_switches);
    }

    /// Every page fault, minor and major
    #[must_use]
    pub fn faults(&self) -> u64 {
        self.minor_faults.saturating_add(self.major_faults)
    }

    /// Every switch off its cpu, given up or taken
    #[must_use]
    pub fn switches(&self) -> u64 {
        self.voluntary_switches.saturating_add(self.involuntary_switches)
    }

    /// Whether nothing was counted
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == KernelEvents::default()
    }
}

/// One step a walk page held its shard's loop for, as its clock read it
/// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepSample {
    /// How long it held the loop by the wall, in nanoseconds
    pub wall_ns: u64,
    /// How much of that its thread spent on its own cpu, in nanoseconds, never more than its wall:
    /// the rest the thread was off its cpu, preempted by another thread or the kernel
    pub cpu_ns: u64,
    /// The resident keys it looked at: every resident key of a capture's tablet, and an encode
    /// step's fresh lookups, one a partition it answered (several since F137)
    pub keys: u64,
    /// The rows it copied off the loop: a piece's, a whole partition's live rows; none for a
    /// planned page's capture, which copies nothing
    pub rows: u64,
    /// The bytes it copied off the loop
    pub bytes: u64,
    /// What the kernel did to its thread inside it, read only for a step past the first of
    /// [`STEP_BOUNDS_US`] by the wall and zero for every other
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    pub kernel: KernelEvents,
}

impl StepSample {
    /// The whole microseconds it held the loop by the wall, as every step bound is judged
    #[must_use]
    pub fn wall_us(&self) -> u64 {
        self.wall_ns / 1_000
    }

    /// The whole microseconds it spent on its own cpu
    #[must_use]
    pub fn cpu_us(&self) -> u64 {
        self.cpu_ns / 1_000
    }
}

/// A run of steps of one kind summed: how many, their wall time and own cpu, and what they looked
/// at and copied ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepTotals {
    /// Steps
    pub steps: u64,
    /// Their wall time, in nanoseconds
    pub wall_ns: u64,
    /// Their own cpu, in nanoseconds
    pub cpu_ns: u64,
    /// The resident keys they looked at
    pub keys: u64,
    /// The rows they copied off the loop
    pub rows: u64,
    /// The bytes they copied off the loop
    pub bytes: u64,
}

impl StepTotals {
    /// Add one step
    ///
    /// # Arguments
    ///
    /// * `sample` - The step, as its clock read it
    pub fn add(&mut self, sample: &StepSample) {
        // every figure saturates rather than wrap: they only grow
        self.steps = self.steps.saturating_add(1);
        self.wall_ns = self.wall_ns.saturating_add(sample.wall_ns);
        self.cpu_ns = self.cpu_ns.saturating_add(sample.cpu_ns);
        self.keys = self.keys.saturating_add(sample.keys);
        self.rows = self.rows.saturating_add(sample.rows);
        self.bytes = self.bytes.saturating_add(sample.bytes);
    }

    /// Add another shard's totals to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's totals
    pub fn absorb(&mut self, other: &StepTotals) {
        // every figure summed, saturating
        self.steps = self.steps.saturating_add(other.steps);
        self.wall_ns = self.wall_ns.saturating_add(other.wall_ns);
        self.cpu_ns = self.cpu_ns.saturating_add(other.cpu_ns);
        self.keys = self.keys.saturating_add(other.keys);
        self.rows = self.rows.saturating_add(other.rows);
        self.bytes = self.bytes.saturating_add(other.bytes);
    }
}

/// What one kind of a class's steps did since its node started: every step, those past W12's
/// 100 µs by the wall, the bounds they passed by the wall and by their own cpu, and the longest
/// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
///
/// A step's own cpu is never more than its wall, so a step past a bound by its own cpu is past it
/// by the wall too, and the steps past 100 µs by the wall alone, whose thread was off its cpu for
/// part of them, are `past[0] - past_cpu[0]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepFigures {
    /// Every step
    pub all: StepTotals,
    /// The steps past the first of [`STEP_BOUNDS_US`] by the wall
    pub long: StepTotals,
    /// The steps past each of [`STEP_BOUNDS_US`] by the wall
    pub past: [u64; 3],
    /// The steps past each of [`STEP_BOUNDS_US`] by their own cpu
    pub past_cpu: [u64; 3],
    /// The longest step by the wall since the node started, whole
    pub longest: StepSample,
    /// What the kernel did to the steps past the first of [`STEP_BOUNDS_US`] by the wall, summed
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    pub past_kernel: KernelEvents,
    /// The steps past the first of [`STEP_BOUNDS_US`] by their own cpu that took a page fault: the
    /// rest were held by their work or by the interrupts their cpu took
    pub past_cpu_faulted: u64,
    /// The steps past the first of [`STEP_BOUNDS_US`] by the wall whose thread was switched off its
    /// cpu inside them, given up or taken
    pub past_switched: u64,
}

impl StepFigures {
    /// Count one step
    ///
    /// # Arguments
    ///
    /// * `sample` - The step, as its clock read it
    pub fn count(&mut self, sample: &StepSample) {
        // the step among every step, and among the long ones if it passed the first bound
        self.all.add(sample);
        let (wall_us, cpu_us) = (sample.wall_us(), sample.cpu_us());
        if wall_us > STEP_BOUNDS_US[0] {
            self.long.add(sample);
            // with what the kernel did to it, which only a long step's clock reads
            self.past_kernel.absorb(&sample.kernel);
            if sample.kernel.switches() > 0 {
                self.past_switched = self.past_switched.saturating_add(1);
            }
        }
        // a step past the bound on its own cpu that faulted, which a fault's time may explain
        if cpu_us > STEP_BOUNDS_US[0] && sample.kernel.faults() > 0 {
            self.past_cpu_faulted = self.past_cpu_faulted.saturating_add(1);
        }
        // the bounds it passed by the wall and by its own cpu, each judged in whole microseconds
        for (index, bound) in STEP_BOUNDS_US.into_iter().enumerate() {
            if wall_us > bound {
                self.past[index] = self.past[index].saturating_add(1);
            }
            if cpu_us > bound {
                self.past_cpu[index] = self.past_cpu[index].saturating_add(1);
            }
        }
        // and the longest, kept whole
        if sample.wall_ns > self.longest.wall_ns {
            self.longest = *sample;
        }
    }

    /// Add another shard's figures to these, the longest step kept whole from the longer
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &StepFigures) {
        // the totals and the bounds summed
        self.all.absorb(&other.all);
        self.long.absorb(&other.long);
        for (past, more) in self.past.iter_mut().zip(other.past) {
            *past = past.saturating_add(more);
        }
        for (past, more) in self.past_cpu.iter_mut().zip(other.past_cpu) {
            *past = past.saturating_add(more);
        }
        // what the kernel did to the long steps, summed
        self.past_kernel.absorb(&other.past_kernel);
        self.past_cpu_faulted = self.past_cpu_faulted.saturating_add(other.past_cpu_faulted);
        self.past_switched = self.past_switched.saturating_add(other.past_switched);
        // and the longer of the two longest steps
        if other.longest.wall_ns > self.longest.wall_ns {
            self.longest = other.longest;
        }
    }

    /// The steps past 100 µs by the wall and not by their own cpu: held past the bound only because
    /// their thread was off its cpu for part of them
    #[must_use]
    pub fn past_by_wall_alone(&self) -> u64 {
        self.past[0].saturating_sub(self.past_cpu[0])
    }
}

/// The parts of a page's capture, in the order it takes them
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CapturePart {
    /// Its tablet's resident keys looked at, those in its range kept, and its own selected and sorted
    Keys,
    /// Each of its keys looked up again and planned, or captured whole for a page asked to be
    /// captured
    Plan,
    /// Its archive's view taken: the archive map's delta entries in its range copied, and a cursor
    /// made for each of the map's runs
    View,
    /// The rest of its step: its table's dispatch, the page made, and its clock's own reads
    Rest,
}

impl CapturePart {
    /// Every part, in the order a capture takes them, which is the order
    /// [`CapturePartFigures::held_by`] counts them in
    pub const ALL: [CapturePart; 4] = [CapturePart::Keys, CapturePart::Plan, CapturePart::View, CapturePart::Rest];

    /// Where a part is counted in [`CapturePartFigures::held_by`]
    #[must_use]
    pub fn index(self) -> usize {
        match self {
            CapturePart::Keys => 0,
            CapturePart::Plan => 1,
            CapturePart::View => 2,
            CapturePart::Rest => 3,
        }
    }
}

/// The parts of a capture's view of its archive, in the order it takes them
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ViewPart {
    /// The archive map's delta entries in its range copied, its ranges sorted and joined first
    Delta,
    /// The map's runs taken: a cursor made for each and their merge until O154, which makes those at
    /// the view's first read, off the loop
    Runs,
    /// The rest of its view: the call to its table's storage, the view made around its scan, and
    /// whatever the capture dropped as its plan ended
    Rest,
}

impl ViewPart {
    /// Every part, in the order a view takes them, which is the order
    /// [`CapturePartFigures::view_held_by`] counts them in
    pub const ALL: [ViewPart; 3] = [ViewPart::Delta, ViewPart::Runs, ViewPart::Rest];

    /// Where a part is counted in [`CapturePartFigures::view_held_by`]
    #[must_use]
    pub fn index(self) -> usize {
        match self {
            ViewPart::Delta => 0,
            ViewPart::Runs => 1,
            ViewPart::Rest => 2,
        }
    }
}

/// A page's capture taken apart: each part's time by the wall, what its plan and its view took,
/// one capture's or many summed
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// The parts are timed by the wall alone: a capture past 100 µs on its own cpu that was not switched
/// off its cpu spent its wall on its cpu, and reading the thread's own cpu at each part would cost a
/// system call a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CaptureParts {
    /// The captures summed: one for a single capture's parts
    pub captures: u64,
    /// Its tablet's resident keys looked at, kept, selected and sorted, in nanoseconds
    pub keys_ns: u64,
    /// Its keys planned or captured, in nanoseconds
    pub plan_ns: u64,
    /// Its archive's view taken, in nanoseconds
    pub view_ns: u64,
    /// The rest of its step's wall, in nanoseconds
    pub rest_ns: u64,
    /// The keys it planned or captured, a partition with no live row among them
    pub planned: u64,
    /// The archive map's delta entries its view copied
    pub delta_entries: u64,
    /// The archive map's runs its view took, each read by a cursor of its own
    pub runs: u64,
    /// Of its view's time, the copy of the delta's entries, in nanoseconds
    pub view_delta_ns: u64,
    /// Of its view's time, the runs taken, in nanoseconds: the cursors over them and their merge
    /// until [O154](../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop),
    /// which makes those at the view's first read, off the loop
    pub view_runs_ns: u64,
}

impl CaptureParts {
    /// A part's time, in nanoseconds
    ///
    /// # Arguments
    ///
    /// * `part` - The part
    #[must_use]
    pub fn part_ns(&self, part: CapturePart) -> u64 {
        match part {
            CapturePart::Keys => self.keys_ns,
            CapturePart::Plan => self.plan_ns,
            CapturePart::View => self.view_ns,
            CapturePart::Rest => self.rest_ns,
        }
    }

    /// Add time to a part
    ///
    /// # Arguments
    ///
    /// * `part` - The part
    /// * `nanos` - The time, in nanoseconds
    pub fn add_ns(&mut self, part: CapturePart, nanos: u64) {
        // each part's time saturates rather than wrap: it only grows
        let held = match part {
            CapturePart::Keys => &mut self.keys_ns,
            CapturePart::Plan => &mut self.plan_ns,
            CapturePart::View => &mut self.view_ns,
            CapturePart::Rest => &mut self.rest_ns,
        };
        *held = held.saturating_add(nanos);
    }

    /// The time its keys, its plan and its view took together, in nanoseconds
    #[must_use]
    pub fn timed_ns(&self) -> u64 {
        self.keys_ns.saturating_add(self.plan_ns).saturating_add(self.view_ns)
    }

    /// One capture's parts with its rest: what of its step's wall its timed parts did not take
    ///
    /// # Arguments
    ///
    /// * `wall_ns` - Its step's wall, in nanoseconds
    #[must_use]
    pub fn with_rest(mut self, wall_ns: u64) -> Self {
        // the timed parts lie inside the step's wall, so the rest is never below zero
        self.rest_ns = wall_ns.saturating_sub(self.timed_ns());
        self
    }

    /// The part that took the most of it, the earlier on a tie
    #[must_use]
    pub fn held_by(&self) -> CapturePart {
        // the largest part, the first of equals kept
        let mut held = CapturePart::Keys;
        for part in CapturePart::ALL {
            if self.part_ns(part) > self.part_ns(held) {
                held = part;
            }
        }
        held
    }

    /// A part of its view's time, in nanoseconds: the rest is what its delta and its runs left
    ///
    /// # Arguments
    ///
    /// * `part` - The part of its view
    #[must_use]
    pub fn view_part_ns(&self, part: ViewPart) -> u64 {
        match part {
            ViewPart::Delta => self.view_delta_ns,
            ViewPart::Runs => self.view_runs_ns,
            // the delta and the runs lie inside the view's time, so the rest is never below zero
            ViewPart::Rest => self.view_ns.saturating_sub(self.view_delta_ns.saturating_add(self.view_runs_ns)),
        }
    }

    /// The part of its view that took the most of it, the earlier on a tie
    #[must_use]
    pub fn view_held_by(&self) -> ViewPart {
        // the largest part, the first of equals kept
        let mut held = ViewPart::Delta;
        for part in ViewPart::ALL {
            if self.view_part_ns(part) > self.view_part_ns(held) {
                held = part;
            }
        }
        held
    }

    /// Add another capture's or run's parts to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other parts
    pub fn absorb(&mut self, other: &CaptureParts) {
        // every figure summed, saturating: they only grow
        self.captures = self.captures.saturating_add(other.captures);
        self.keys_ns = self.keys_ns.saturating_add(other.keys_ns);
        self.plan_ns = self.plan_ns.saturating_add(other.plan_ns);
        self.view_ns = self.view_ns.saturating_add(other.view_ns);
        self.rest_ns = self.rest_ns.saturating_add(other.rest_ns);
        self.planned = self.planned.saturating_add(other.planned);
        self.delta_entries = self.delta_entries.saturating_add(other.delta_entries);
        self.runs = self.runs.saturating_add(other.runs);
        self.view_delta_ns = self.view_delta_ns.saturating_add(other.view_delta_ns);
        self.view_runs_ns = self.view_runs_ns.saturating_add(other.view_runs_ns);
    }
}

/// What a class's captures did by their parts since its node started: every capture's parts, the
/// parts of those past W12's 100 µs on their own cpu, the part that held each of those the most,
/// and the parts of the longest
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// A long capture is judged on its own cpu, as the step clause is, so a capture held past the bound
/// only by its thread being off its cpu (O147's) is counted among every capture alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CapturePartFigures {
    /// Every capture's parts, summed
    pub all: CaptureParts,
    /// The parts of the captures past the first of [`STEP_BOUNDS_US`] on their own cpu, summed
    pub long: CaptureParts,
    /// Of those, how many each part took the most of, in [`CapturePart::ALL`]'s order
    pub held_by: [u64; 4],
    /// Of those held by their view, how many each part of the view took the most of, in
    /// [`ViewPart::ALL`]'s order
    pub view_held_by: [u64; 3],
    /// The parts of the longest capture on its own cpu since the node started, whole
    pub longest: CaptureParts,
    /// That capture's own cpu, in nanoseconds
    pub longest_cpu_ns: u64,
}

impl CapturePartFigures {
    /// Count one capture's parts, beside its step as its clock read it
    ///
    /// # Arguments
    ///
    /// * `parts` - The capture's parts, its rest among them
    /// * `sample` - Its step, as its clock read it
    pub fn count(&mut self, parts: &CaptureParts, sample: &StepSample) {
        // among every capture, and among the long ones by its own cpu, with the part that held it
        self.all.absorb(parts);
        if sample.cpu_us() > STEP_BOUNDS_US[0] {
            self.long.absorb(parts);
            let held_by = parts.held_by();
            let held = &mut self.held_by[held_by.index()];
            *held = held.saturating_add(1);
            // and one its view held by the part of its view that took the most
            if held_by == CapturePart::View {
                let held = &mut self.view_held_by[parts.view_held_by().index()];
                *held = held.saturating_add(1);
            }
        }
        // and the longest on its own cpu, kept whole
        if sample.cpu_ns > self.longest_cpu_ns {
            self.longest = *parts;
            self.longest_cpu_ns = sample.cpu_ns;
        }
    }

    /// Add another shard's figures to these, the longest capture kept whole from the longer
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &CapturePartFigures) {
        // the parts and the counts of what held the long ones summed
        self.all.absorb(&other.all);
        self.long.absorb(&other.long);
        for (held, more) in self.held_by.iter_mut().zip(other.held_by) {
            *held = held.saturating_add(more);
        }
        for (held, more) in self.view_held_by.iter_mut().zip(other.view_held_by) {
            *held = held.saturating_add(more);
        }
        // and the longer of the two longest captures
        if other.longest_cpu_ns > self.longest_cpu_ns {
            self.longest = other.longest;
            self.longest_cpu_ns = other.longest_cpu_ns;
        }
    }
}

/// What one class of a node's walk pages did since it started: a driver's, which the object store's
/// drivers and an operator's walk ask, or a scan's
/// ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
///
/// Every figure is a count since the node started, so a run's are its last sample's less its
/// first's; `longest_step_us` alone is the most since the start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WalkClassFigures {
    /// Pages answered: a walk's each, a client's scan counted by its tablets' walks, and since
    /// [item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md) an ordered page of
    /// entries, whose index read is its walk
    pub pages: u64,
    /// Pages refused before they were read because the shard read as many of the class as it admits
    pub shed_full: u64,
    /// Pages refused for any other cause than a shed, a copy that could not answer, a tablet that
    /// moved, an install begun under the page; a page the scan budget shed is the node's
    /// `budget_shed`, which counts every draw it shed, a page's own included
    pub refused: u64,
    /// Pages their waiter gave up, no progress made for a whole deadline, which were let go where
    /// they waited, answered to nobody and counted here whatever they came to
    /// ([item 355](../../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)); zero from a
    /// build before it
    pub abandoned: u64,
    /// Answered pages that ended at their bound of partitions
    pub ended_limit: u64,
    /// Answered pages that ended at their bound of bytes
    pub ended_bytes: u64,
    /// Answered pages that ended short, their budget spent
    pub ended_short: u64,
    /// Answered pages that ended at the end of their range
    pub ended_range: u64,
    /// Partitions the pages read from memory
    pub resident: u64,
    /// Partitions the pages read from archives
    pub archived: u64,
    /// Partitions handed out
    pub partitions: u64,
    /// Live rows handed out
    pub rows: u64,
    /// Bytes handed out
    pub bytes: u64,
    /// Bytes copied off the loop from resident partitions
    pub resident_bytes: u64,
    /// Archive reads issued, a chain's records a read each
    pub reads: u64,
    /// Steps the pages held their loop for: captures, and since M23 encode steps, and since item 450 an
    /// ordered page's index steps
    pub steps: u64,
    /// Those of them that held it past each of [`STEP_BOUNDS_US`]
    pub steps_past: [u64; 3],
    /// The longest a step held its loop since the node started, in microseconds
    pub longest_step_us: u64,
    /// The steps that were pages' captures, each with its own cpu, keys and bytes
    /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
    pub captures: StepFigures,
    /// The steps that were encode steps, each with its own cpu, rows and bytes (F130)
    pub encodes: StepFigures,
    /// The steps that were an ordered page's steps of its order index, each hold of its core with its own
    /// cpu, the entries it looked at and the entries and bytes it handed out; none from a build before
    /// [item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md)
    pub indexes: StepFigures,
    /// The captures taken apart, each part by the wall
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    pub capture_parts: CapturePartFigures,
    /// Reads the pages made of their archive maps' runs from the device, which a page's view of its
    /// range makes to compare its archived keys with its resident ones whatever it then reads, apart
    /// from `reads` of records
    /// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md));
    /// zero from a build before it
    pub map_reads: u64,
    /// Their bytes, sixteen of the map's 4 KiB pages a read at most (item 392)
    pub map_bytes: u64,
    /// The maps' pages the pages took from the scans' cache, read ahead by an earlier page of their
    /// walk, with no read (item 392)
    pub map_cached: u64,
    /// The pages' merges' and their wave readers' own cpu on their shards, in nanoseconds: every
    /// poll of a page's merge, folds and reads in its shard's scan or medium queue, apart from its
    /// loop steps, which `captures` and `encodes` count
    /// ([F157](../../../../docs/src/features/scan-cpu-by-part.md)); zero from a build before it.
    /// Since [O212](../../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)
    /// each poll's wall, so it counts what the kernel took from the thread inside a poll, unless a test
    /// asked for the thread's clock
    pub merge_cpu_ns: u64,
    /// The scan pages' tasks' own cpu on their shards, in nanoseconds: each tablet's walk asked and
    /// waited for, and the rows it handed validated, held to the filter, projected and encoded, or
    /// folded into an aggregate (F157); zero for a driver's pages and from a build before it. Each
    /// poll's wall since O212, as `merge_cpu_ns` is
    pub task_cpu_ns: u64,
    /// The polls of the pages' merges, their wave readers and the scan pages' tasks that held their
    /// shard's thread past each of [`STEP_BOUNDS_US`] by the wall, each part apart: work in its scan
    /// or medium queue, apart from its loop steps, which holds its gets as long
    /// ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md)); none from a build before it
    pub polls: PagePolls,
    /// Tablets of a scan's page a capture step took ahead of their walks, each kept on its shard for the
    /// walk that asks for it
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything));
    /// none from a build before it
    pub ahead: u64,
    /// Those a walk read, its reads begun with no capture step of its own (O174)
    pub ahead_read: u64,
    /// Those let go unread: their page ended before it asked for them, or their copy, floor or kind no
    /// longer matched the walk that did (O174)
    pub ahead_dropped: u64,
    /// Planned partitions a capture step encoded with its small tablets, its own and those it took ahead,
    /// each handed to its walk's merge with no encode step of its own
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions));
    /// none from a build before it
    pub capture_encoded: u64,
    /// Records the pages' waves read on past their own tablet, in runs they made already, and kept for
    /// their page's later walks
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job));
    /// none from a build before it
    pub read_on: u64,
    /// Archived partitions a walk took from its page's kept records, with no read, which `archived`
    /// counts among the rest and `reads` never does (O191); none from a build before it
    pub kept: u64,
    /// Kept records let go unused: their place moved, their tablet passed, their page waited for room
    /// or ended (O191); none from a build before it
    pub kept_dropped: u64,
}

/// The polls of one part of a class's pages that held their shard past each of [`STEP_BOUNDS_US`] by
/// the wall, and the longest since the node started
/// ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md)); and since
/// [O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)
/// every poll of the part and its own cpu, so a page's merge, readers and task are each read apart
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PollFigures {
    /// The polls past each bound
    pub past: [u64; 3],
    /// The longest poll since the node started, in microseconds
    pub longest_us: u64,
    /// Every poll of the part, past a bound or not; zero from a build before O189
    pub polls: u64,
    /// The part's own cpu across those polls, in nanoseconds; zero from a build before O189. Their
    /// wall since O212, unless a test asked for the thread's clock
    pub cpu_ns: u64,
}

impl PollFigures {
    /// Count a future's polls: those past each bound summed, and the longest the longer
    ///
    /// # Arguments
    ///
    /// * `holds` - The future's polls
    pub fn held(&mut self, holds: &PollHolds) {
        for (past, more) in self.past.iter_mut().zip(holds.past) {
            *past += more;
        }
        self.longest_us = self.longest_us.max(holds.longest_ns / 1_000);
        // every poll and its own cpu, the part's apart from the others' (O189)
        self.polls = self.polls.saturating_add(holds.polls);
        self.cpu_ns = self.cpu_ns.saturating_add(holds.cpu_ns);
    }

    /// Add another shard's figures to these, the longest the longer
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &PollFigures) {
        for (past, more) in self.past.iter_mut().zip(other.past) {
            *past += more;
        }
        self.longest_us = self.longest_us.max(other.longest_us);
        // every poll and its cpu summed (O189)
        self.polls = self.polls.saturating_add(other.polls);
        self.cpu_ns = self.cpu_ns.saturating_add(other.cpu_ns);
    }
}

/// The long polls of a class's pages by the part of their work that polled: its merge, its wave
/// readers, and a scan page's task ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PagePolls {
    /// The pages' merges, each its folds and its hand-out of what its reads found
    pub merges: PollFigures,
    /// Their wave readers, each a wave's reads issued and verified
    pub readers: PollFigures,
    /// The scan pages' tasks, each its tablets' walks asked and their rows held to the page's spec;
    /// none for a driver's pages
    pub tasks: PollFigures,
}

impl PagePolls {
    /// Add another shard's figures to these, each part's apart
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &PagePolls) {
        self.merges.absorb(&other.merges);
        self.readers.absorb(&other.readers);
        self.tasks.absorb(&other.tasks);
    }

    /// The polls of every part past the first bound, 100 µs
    #[must_use]
    pub fn past_first(&self) -> u64 {
        self.merges.past[0] + self.readers.past[0] + self.tasks.past[0]
    }

    /// The longest poll of any part, in microseconds
    #[must_use]
    pub fn longest_us(&self) -> u64 {
        self.merges.longest_us.max(self.readers.longest_us).max(self.tasks.longest_us)
    }
}

impl WalkClassFigures {

    /// Count a step of a kind as its clock read it: among every step, by the wall in whole
    /// microseconds as before F130, and among its kind's with its own cpu and what it held
    ///
    /// # Arguments
    ///
    /// * `kind` - What kind of step it was
    /// * `sample` - The step, as its clock read it
    pub fn step(&mut self, kind: StepKind, sample: &StepSample) {
        // the step, the bounds it passed, and the longest, by the wall alone
        let held_us = sample.wall_us();
        self.steps += 1;
        for (past, bound) in self.steps_past.iter_mut().zip(STEP_BOUNDS_US) {
            if held_us > bound {
                *past += 1;
            }
        }
        self.longest_step_us = self.longest_step_us.max(held_us);
        // and among its kind's, whole
        match kind {
            StepKind::Capture => self.captures.count(sample),
            StepKind::Encode => self.encodes.count(sample),
            StepKind::Index => self.indexes.count(sample),
        }
    }

    /// Count an ordered page of entries answered, which no walk counts: one page, why it ended, and the
    /// entries and bytes it handed out
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    ///
    /// Its end is read as a walk page's is: the end of its range, its bound of rows as a walk's bound of
    /// partitions, its bound of answer bytes, and short for anything else, its work, its deadline, its
    /// devices or the scan budget.
    ///
    /// # Arguments
    ///
    /// * `ended` - Why the page ended
    /// * `entries` - The entries it handed out
    /// * `bytes` - The bytes its body held
    pub fn count_ordered(&mut self, ended: ScanEnded, entries: u64, bytes: u64) {
        // one page, by why it ended
        self.pages += 1;
        match ended {
            ScanEnded::Tablets => self.ended_range += 1,
            ScanEnded::Rows => self.ended_limit += 1,
            ScanEnded::AnswerBytes => self.ended_bytes += 1,
            ScanEnded::Work | ScanEnded::Deadline | ScanEnded::Budget => self.ended_short += 1,
        }
        // and what it handed out, its entries among the rows as a client's figures count them
        self.rows += entries;
        self.bytes += bytes;
    }

    /// Add another shard's figures to these, the longest step kept as the longer
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &WalkClassFigures) {
        // every count summed
        self.pages += other.pages;
        self.shed_full += other.shed_full;
        self.refused += other.refused;
        self.abandoned += other.abandoned;
        self.ended_limit += other.ended_limit;
        self.ended_bytes += other.ended_bytes;
        self.ended_short += other.ended_short;
        self.ended_range += other.ended_range;
        self.resident += other.resident;
        self.archived += other.archived;
        self.partitions += other.partitions;
        self.rows += other.rows;
        self.bytes += other.bytes;
        self.resident_bytes += other.resident_bytes;
        self.reads += other.reads;
        self.steps += other.steps;
        for (past, more) in self.steps_past.iter_mut().zip(other.steps_past) {
            *past += more;
        }
        // and the longest step the longer of the two
        self.longest_step_us = self.longest_step_us.max(other.longest_step_us);
        // each kind's own figures (F130), an ordered page's index steps among them (item 450)
        self.captures.absorb(&other.captures);
        self.encodes.absorb(&other.encodes);
        self.indexes.absorb(&other.indexes);
        // and the captures by their parts (item 353)
        self.capture_parts.absorb(&other.capture_parts);
        // and what the pages read of their maps (item 392)
        self.map_reads += other.map_reads;
        self.map_bytes += other.map_bytes;
        self.map_cached += other.map_cached;
        // and the pages' own cpu off their loops (F157)
        self.merge_cpu_ns = self.merge_cpu_ns.saturating_add(other.merge_cpu_ns);
        self.task_cpu_ns = self.task_cpu_ns.saturating_add(other.task_cpu_ns);
        // and their long polls off their loops, each part's apart (item 375)
        self.polls.absorb(&other.polls);
        // and the tablets taken ahead of their walks, read and let go (O174)
        self.ahead += other.ahead;
        self.ahead_read += other.ahead_read;
        self.ahead_dropped += other.ahead_dropped;
        // and the planned partitions capture steps encoded (O205)
        self.capture_encoded += other.capture_encoded;
        // what pages read on and kept, and let go unused (O191)
        self.read_on += other.read_on;
        self.kept += other.kept;
        self.kept_dropped += other.kept_dropped;
    }
}

/// What a node's order indexes hold and have done, every declared table on every shard summed
/// ([F164](../../../../docs/src/features/order-index-at-apply.md))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OrderStats {
    /// The order indexes the node's shards keep, one a declared table a shard
    #[serde(default)]
    pub indexes: u64,
    /// The bytes their deltas hold, charged to their shards' memory and freed only by commits
    #[serde(default)]
    pub delta_bytes: u64,
    /// The most bytes any one delta has held
    #[serde(default)]
    pub delta_peak: u64,
    /// The most generations any one index holds open in its delta now, which a compaction behind its
    /// segments raises
    #[serde(default)]
    pub open_generations: u64,
    /// The most generations any one index has held open
    #[serde(default)]
    pub open_generations_peak: u64,
    /// Their runs on disk
    #[serde(default)]
    pub runs: u64,
    /// Their commits, one a compaction job of a declared table
    #[serde(default)]
    pub commits: u64,
    /// The entries their commits wrote
    #[serde(default)]
    pub committed_entries: u64,
    /// Their merges
    #[serde(default)]
    pub merges: u64,
    /// The entries their merges rewrote
    #[serde(default)]
    pub merged_entries: u64,
    /// Inserts refused `KeyCollision`: a key whose identity another key's partition has in its tablet
    #[serde(default)]
    pub collisions: u64,
    /// The tablets whose entries were made again from their archives: an install's, a drop's, or a start's
    /// of the tablets left marked ([F165](../../../../docs/src/features/order-index-carried.md))
    #[serde(default)]
    pub reconciled_tablets: u64,
    /// The entries those put or removed: none where the index already mirrored its archives
    #[serde(default)]
    pub reconciled_entries: u64,
    /// Entries a scrub found its index holding otherwise than its rows make them, each tablet marked to be
    /// made again at its next start
    #[serde(default)]
    pub mismatches: u64,
    /// The tablets marked now, whose ordered pages are refused for now
    #[serde(default)]
    pub pending_tablets: u64,
    /// The most runs any one index has held at once
    /// ([O193](../../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits))
    #[serde(default)]
    pub runs_max: u64,
    /// Index pages their ranges read from a device
    /// ([item 484](../../../../docs/src/appendix/resolved/order-index-page-reads-counted.md))
    #[serde(default)]
    pub page_reads: u64,
    /// Index pages their ranges found cached (item 484)
    #[serde(default)]
    pub page_hits: u64,
}

impl OrderStats {
    /// Fold another index's or shard's figures into these
    ///
    /// # Arguments
    ///
    /// * `other` - The figures to fold in
    pub fn absorb(&mut self, other: &OrderStats) {
        // counts and bytes sum, a delta's peak and its open generations are each one index's most
        self.indexes += other.indexes;
        self.delta_bytes += other.delta_bytes;
        self.delta_peak = self.delta_peak.max(other.delta_peak);
        self.open_generations = self.open_generations.max(other.open_generations);
        self.open_generations_peak = self.open_generations_peak.max(other.open_generations_peak);
        self.runs += other.runs;
        self.commits += other.commits;
        self.committed_entries += other.committed_entries;
        self.merges += other.merges;
        self.merged_entries += other.merged_entries;
        self.collisions += other.collisions;
        self.reconciled_tablets += other.reconciled_tablets;
        self.reconciled_entries += other.reconciled_entries;
        self.mismatches += other.mismatches;
        self.pending_tablets += other.pending_tablets;
        // the most runs is one index's most, and the pages its ranges read sum
        self.runs_max = self.runs_max.max(other.runs_max);
        self.page_reads += other.page_reads;
        self.page_hits += other.page_hits;
    }
}

/// A node's walk pages and its scans since it started, a class each, and the node's scan budget and
/// pace ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load),
/// [W10](../../../../docs/src/future-work/scans/api.md#node-counters))
///
/// Each shard counts its own pages; the budget and the pace are the node's, which every shard
/// reports alike, so a node's figures sum the classes and take the budget's and the pace's from
/// the shard that read the most.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ScanFigures {
    /// A driver's pages: the object store's drivers and an operator's walk
    pub driver: WalkClassFigures,
    /// A scan's pages
    pub scan: WalkClassFigures,
    /// The most bytes the node's scan budget held at once ([F118](../../../../docs/src/features/scan-budget.md))
    pub budget_peak: u64,
    /// The draws on it that were shed
    pub budget_shed: u64,
    /// The bytes drawn from it now, pages being read and answers not yet written among them
    /// ([F144](../../../../docs/src/features/scan-pages-on-the-wire.md))
    pub budget_used: u64,
    /// The bytes scans read in their devices' idle time, every device of the node's
    /// ([F119](../../../../docs/src/features/scan-pacing.md))
    pub idle_bytes: u64,
    /// The bytes scans read on their trickle, beside a foreground read
    pub trickled_bytes: u64,
    /// The scans' busy time on their devices in microseconds, a device busy while any scan read is
    /// in flight on it, every device's summed ([F128](../../../../docs/src/features/device-time-pace.md))
    pub busy_us: u64,
    /// What a byte costs the device whose scans' reads have shown the most, in picoseconds of its
    /// busy time, zero until they have shown it
    /// ([O155](../../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
    pub cost_ps: u64,
    /// The scan reads that waited for a place among their device's reads in flight, every device's
    pub read_waits: u64,
    /// How long they waited, in microseconds, every device's summed
    pub read_wait_us: u64,
    /// The scan pages' takes that waited for their device, behind another's take or for its buckets
    pub take_waits: u64,
    /// How long they waited, in microseconds, every device's summed
    pub take_wait_us: u64,
    /// The scan reads placed on a solid state device after its scans left it idle, taken for ones
    /// that may be waking it, every device's
    /// ([item 467](../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
    pub wake_reads: u64,
    /// Of them, the reads whose wake answered awake, which taught their device as awake reads do,
    /// every device's
    /// ([item 488](../../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    pub wake_reads_taught: u64,
    /// What clients' scan pages came to
    /// ([F144](../../../../docs/src/features/scan-pages-on-the-wire.md))
    pub client: ScanPageFigures,
    /// The bytes a second the scans' answers leaving by a link take of it together, the largest of
    /// the node's links that paced a connection, zero while none has
    /// ([F147](../../../../docs/src/features/scan-link-pace.md))
    pub link_rate: u64,
    /// The connections writing a scan's answer now, every link's summed
    pub link_streaming: u64,
    /// The connections paced on a link since the node started, every link's summed
    pub link_paced: u64,
    /// The times a connection's pace was set, every link's summed
    pub link_rates_set: u64,
    /// The partition records validated on a walk's path since the node started, every shard's
    /// summed: its walks' looks at a record, their tables' folds and their pages' encoders'
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    pub validated: u64,
    /// The bytes of those records, each validation's counted (O173)
    pub validated_bytes: u64,
    /// The scan specs read since the node started, every shard's summed: each a validation and a
    /// deserialization of the filter and projection a page carried
    /// ([O176](../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    pub specs_read: u64,
    /// The bytes of those specs, each read's counted (O176)
    pub spec_bytes_read: u64,
}

/// The pages of clients' scans a node answered, which its figures carry beside its walk classes
/// ([F144](../../../../docs/src/features/scan-pages-on-the-wire.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ScanPageFigures {
    /// The pages answered
    pub answered: u64,
    /// Of them, how many ended at their rows, their answer bytes, their work, the end of their
    /// tablets, their deadline and the scan budget, in that order
    pub ended: [u64; 6],
    /// The pages answered in rows
    pub in_rows: u64,
    /// The pages answered in partitions
    pub in_partitions: u64,
    /// The pages answered as an aggregate's partial
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    pub in_aggregates: u64,
    /// The rows they handed out
    pub rows: u64,
    /// The bytes of their bodies
    pub bytes: u64,
    /// The tablets they refused, another executor's among them
    pub tablets_refused: u64,
    /// The pages refused by name, for any reason
    pub refused: u64,
    /// Of them, the pages refused for want of the `scan` privilege
    pub unauthorized: u64,
    /// Of them, the pages shed: the scan class full, or no room in the scan budget
    pub shed: u64,
    /// The pages their clients cancelled while they were in flight
    pub cancelled: u64,
    /// The connections ended because their clients took none of a scan's answer for the node's
    /// bound ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    pub stalled: u64,
    /// Of the pages shed, those whose principal held its share of its shard's scan class while
    /// another principal waited ([F148](../../../../docs/src/features/scan-shares.md))
    pub shed_share: u64,
    /// Of the pages shed, those whose principal's answered and unwritten pages held its share of the
    /// node's scan budget (F148)
    pub shed_held: u64,
    /// Of the pages shed, those whose scan gave a free place of its shard's scan class way to another
    /// of its principal's scans that waited longer
    /// ([item 446](../../../../docs/src/appendix/resolved/scans-served-in-turn.md)); ~~counted~~ none since
    /// O198, whose queue takes the turn among the pages that wait, so a figure read from an older node
    #[serde(default)]
    pub shed_turn: u64,
    /// The pages that found their shard's scan class full and waited in its queue for a place, their
    /// first draw given back meanwhile
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    #[serde(default)]
    pub queued: u64,
    /// Of the pages placed from a shard's queue, those placed ahead of a page queued before them, their
    /// principal or their scan holding fewer places: F148's share and item 446's turn at work (O198)
    #[serde(default)]
    pub placed_ahead: u64,
    /// The pages displaced from a full queue by a page its door ranked ahead of them, and shed (O198)
    #[serde(default)]
    pub queue_displaced: u64,
    /// Microseconds the pages placed from a shard's queue waited in it (O198)
    #[serde(default)]
    pub queued_us: u64,
    /// The most pages one shard's queue held at once since it started, the largest of the node's shards: past
    /// four a place only while the queue drains faster than a client's least shed wait
    /// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
    #[serde(default)]
    pub queue_peak: u64,
    /// The read barriers a cluster's pages took, one a group a page named no floor for at `Quorum`
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    pub barriers: u64,
    /// Of them, those asked of a leader on another node
    pub barrier_hops: u64,
    /// Of them, those that could not be taken, their groups' tablets refused `Unavailable`
    pub barriers_failed: u64,
    /// Microseconds the pages' barriers took
    pub barrier_us: u64,
    /// The waits for a copy's apply to reach a floor a page named, at most `FLOOR_WAIT` each
    pub floor_waits: u64,
    /// Of them, those that ran out, their groups' tablets refused `Unavailable`
    pub floor_waits_given_up: u64,
    /// Microseconds the pages waited for their copies' applies, past floors and barriers both
    pub floor_wait_us: u64,
    /// The groups of pages refused at once: a copy whose writes a full disk froze, or one whose log
    /// is far short of the floor a page named
    pub floors_refused: u64,
    /// The tablets refused because their copy here is not a voter, by its map or its applied
    /// membership, which a client's page never reads
    pub not_voter: u64,
    /// The pages shed because their shard held as many waiting on floors and barriers as it holds
    pub shed_waiting: u64,
    /// Of the pages answered in rows, those of a bucket's listing
    /// ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    pub listings: u64,
    /// The entries those listings handed out, among `rows`
    pub entries_listed: u64,
    /// Of the pages answered in rows, the ordered pages, read from a declared order's index
    /// ([F166](../../../../docs/src/features/ordered-pages.md))
    #[serde(default)]
    pub ordered_pages: u64,
    /// The entries, or the whole rows, those ordered pages handed out, among `rows`
    #[serde(default)]
    pub entries_ordered: u64,
}

impl ScanPageFigures {
    /// Add another shard's pages to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &ScanPageFigures) {
        self.answered += other.answered;
        for (ended, more) in self.ended.iter_mut().zip(other.ended) {
            *ended += more;
        }
        self.in_rows += other.in_rows;
        self.in_partitions += other.in_partitions;
        self.in_aggregates += other.in_aggregates;
        self.rows += other.rows;
        self.bytes += other.bytes;
        self.tablets_refused += other.tablets_refused;
        self.refused += other.refused;
        self.unauthorized += other.unauthorized;
        self.shed += other.shed;
        self.cancelled += other.cancelled;
        self.stalled += other.stalled;
        self.shed_share += other.shed_share;
        self.shed_held += other.shed_held;
        self.shed_turn += other.shed_turn;
        self.queued += other.queued;
        self.placed_ahead += other.placed_ahead;
        self.queue_displaced += other.queue_displaced;
        self.queued_us += other.queued_us;
        // the most one shard's queue held, never a sum of shards' (O220)
        self.queue_peak = self.queue_peak.max(other.queue_peak);
        self.barriers += other.barriers;
        self.barrier_hops += other.barrier_hops;
        self.barriers_failed += other.barriers_failed;
        self.barrier_us += other.barrier_us;
        self.floor_waits += other.floor_waits;
        self.floor_waits_given_up += other.floor_waits_given_up;
        self.floor_wait_us += other.floor_wait_us;
        self.floors_refused += other.floors_refused;
        self.not_voter += other.not_voter;
        self.shed_waiting += other.shed_waiting;
        self.listings += other.listings;
        self.entries_listed += other.entries_listed;
        self.ordered_pages += other.ordered_pages;
        self.entries_ordered += other.entries_ordered;
    }
}

impl ScanFigures {
    /// Add another shard's figures to these: its classes summed, and the node's budget and pace
    /// kept from whichever shard read them the later
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &ScanFigures) {
        // each class's own counts
        self.driver.absorb(&other.driver);
        self.scan.absorb(&other.scan);
        // the node's own figures only ever grow, so the later read is the larger
        self.budget_peak = self.budget_peak.max(other.budget_peak);
        self.budget_shed = self.budget_shed.max(other.budget_shed);
        self.budget_used = self.budget_used.max(other.budget_used);
        self.idle_bytes = self.idle_bytes.max(other.idle_bytes);
        self.trickled_bytes = self.trickled_bytes.max(other.trickled_bytes);
        self.busy_us = self.busy_us.max(other.busy_us);
        // and its devices' costs and waits, which every shard reads alike (O155)
        self.cost_ps = self.cost_ps.max(other.cost_ps);
        self.read_waits = self.read_waits.max(other.read_waits);
        self.read_wait_us = self.read_wait_us.max(other.read_wait_us);
        self.take_waits = self.take_waits.max(other.take_waits);
        self.take_wait_us = self.take_wait_us.max(other.take_wait_us);
        // and the reads its devices took for wakes and those of them that taught, which every shard
        // reads alike (items 467 and 488)
        self.wake_reads = self.wake_reads.max(other.wake_reads);
        self.wake_reads_taught = self.wake_reads_taught.max(other.wake_reads_taught);
        // and what each shard's connections' pages came to
        self.client.absorb(&other.client);
        // its links' paces, which every shard reads alike (F147)
        self.link_rate = self.link_rate.max(other.link_rate);
        self.link_streaming = self.link_streaming.max(other.link_streaming);
        self.link_paced = self.link_paced.max(other.link_paced);
        self.link_rates_set = self.link_rates_set.max(other.link_rates_set);
        // and the records each shard validated on its walks' path, its own (O173)
        self.validated += other.validated;
        self.validated_bytes += other.validated_bytes;
        // and the specs each shard's pages read, its own (O176)
        self.specs_read += other.specs_read;
        self.spec_bytes_read += other.spec_bytes_read;
    }

    /// Whether the node walked nothing and its scans read nothing
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == ScanFigures::default()
    }
}

/// What one latency level asked of a node and waited for, since the node started
/// ([F180](../../../../docs/src/features/bench-latency-levels.md))
///
/// A shard counts its own requests and waits; a device's and the scan budget's figures are the node's, which every
/// shard reports alike, so a node's figures sum the first and take the second from the shard that read the most. A
/// figure's level is the one its request ran at: the one it named, or its kind's default
/// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LevelFigures {
    /// The answers written to the node's clients at this level, every kind's, each timed from its bundle's arrival
    pub answers: u64,
    /// The median time from such an answer's bundle arriving to its being written, in whole microseconds, over roughly
    /// the last ten seconds, as F65's are; none when too few were timed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_us: Option<u64>,
    /// The 99th percentile of the same
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_us: Option<u64>,
    /// The messages that waited in a shard loop's inbox at this level behind another before the loop took them
    /// ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md)); a message that came alone is taken as it
    /// came and never held
    pub held: u64,
    /// Of them, those taken ahead of a higher level's by this level's bound (F174)
    pub forced: u64,
    /// The scan pages answered at this level
    pub pages: u64,
    /// The scan pages that found this level's places full and waited on their shard for one
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    pub queued: u64,
    /// Microseconds the pages placed from this level's queue waited in it (F178)
    pub queued_us: u64,
    /// The scan pages shed at this level: their places' queue full, their connection's pages owed, or no room in the
    /// scan budget
    pub shed: u64,
    /// The scan budget's draws at this level served next once passed over past their bound (F178)
    pub budget_forced: u64,
    /// The I/Os counted at this level on the node's devices, the tables' and the object store's
    /// ([F175](../../../../docs/src/features/latency-levels-at-a-device.md),
    /// [F179](../../../../docs/src/features/latency-levels-in-the-object-store.md))
    pub device_ios: u64,
    /// The Bulk takes the node's devices' gates let through open (F175); zero at Critical and Standard, which a gate
    /// never holds
    pub gate_open: u64,
    /// The Bulk takes the node's devices' gates held to their floor while shut (F175)
    pub gate_shut: u64,
}

impl LevelFigures {
    /// Add another shard's figures of this level to these: its own counts summed, and the node's taken once
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures of the same level
    pub fn absorb(&mut self, other: &LevelFigures) {
        // each shard's own requests and waits
        self.answers += other.answers;
        self.held += other.held;
        self.forced += other.forced;
        self.pages += other.pages;
        self.queued += other.queued;
        self.queued_us += other.queued_us;
        self.shed += other.shed;
        // the node's own figures only ever grow, so the later read is the larger
        self.budget_forced = self.budget_forced.max(other.budget_forced);
        self.device_ios = self.device_ios.max(other.device_ios);
        self.gate_open = self.gate_open.max(other.gate_open);
        self.gate_shut = self.gate_shut.max(other.gate_shut);
        // and the slower of two percentiles, as a node's slowest member is read
        self.p50_us = self.p50_us.max(other.p50_us);
        self.p99_us = self.p99_us.max(other.p99_us);
    }
}

/// What each latency level asked of a node and waited for, since the node started
/// ([F180](../../../../docs/src/features/bench-latency-levels.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LevelsFigures {
    /// Critical's
    pub critical: LevelFigures,
    /// Standard's
    pub standard: LevelFigures,
    /// Bulk's
    pub bulk: LevelFigures,
}

impl LevelsFigures {
    /// One level's figures
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn of(&self, level: LatencyLevel) -> &LevelFigures {
        match level {
            LatencyLevel::Critical => &self.critical,
            LatencyLevel::Standard => &self.standard,
            LatencyLevel::Bulk => &self.bulk,
        }
    }

    /// One level's figures, to count into
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    pub fn of_mut(&mut self, level: LatencyLevel) -> &mut LevelFigures {
        match level {
            LatencyLevel::Critical => &mut self.critical,
            LatencyLevel::Standard => &mut self.standard,
            LatencyLevel::Bulk => &mut self.bulk,
        }
    }

    /// Add another shard's figures to these, a level at a time
    ///
    /// # Arguments
    ///
    /// * `other` - The other shard's figures
    pub fn absorb(&mut self, other: &LevelsFigures) {
        // each level folded on its own
        for level in LatencyLevel::ALL {
            self.of_mut(level).absorb(other.of(level));
        }
    }

    /// Whether no level counted anything, as a build before F180 reports
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == LevelsFigures::default()
    }
}

/// One kind of a shard's scan steps, counted as a capture needs them to say which shard a long
/// step was on ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// Every figure is a count since the node started, as its [`StepFigures`] are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepCounts {
    /// Every step
    pub steps: u64,
    /// Their wall time, in nanoseconds
    pub wall_ns: u64,
    /// Their own cpu, in nanoseconds
    pub cpu_ns: u64,
    /// The steps past the first of [`STEP_BOUNDS_US`] by the wall
    pub past: u64,
    /// The steps past the first of [`STEP_BOUNDS_US`] by their own cpu
    pub past_cpu: u64,
    /// Of those, the steps that took a page fault
    pub past_cpu_faulted: u64,
    /// The steps past the first bound by the wall whose thread was switched off its cpu inside them
    pub past_switched: u64,
    /// The page faults the steps past the first bound by the wall took, minor and major
    pub past_faults: u64,
}

impl StepCounts {
    /// One kind of a shard's steps, from its figures
    ///
    /// # Arguments
    ///
    /// * `figures` - The kind's figures on the shard
    #[must_use]
    pub fn of(figures: &StepFigures) -> Self {
        StepCounts {
            steps: figures.all.steps,
            wall_ns: figures.all.wall_ns,
            cpu_ns: figures.all.cpu_ns,
            past: figures.past[0],
            past_cpu: figures.past_cpu[0],
            past_cpu_faulted: figures.past_cpu_faulted,
            past_switched: figures.past_switched,
            past_faults: figures.past_kernel.faults(),
        }
    }
}

/// How many log2 buckets of microseconds a loop histogram keeps: the last holds everything past
/// about eight seconds
pub const LOOP_BUCKETS: usize = 24;

/// A count, a sum and log2 buckets of microseconds: what one kind of a shard loop's work held it for,
/// or how long a kind of message waited for it ([O140](../../../../docs/src/appendix/optimizations.md))
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LoopHistogram {
    /// How many were counted
    pub count: u64,
    /// Their sum, in microseconds
    pub total_us: u64,
    /// The longest, in microseconds
    pub max_us: u64,
    /// How many fell in each bucket: bucket `b` holds `[2^(b-1), 2^b)` microseconds, bucket 0 under one
    pub buckets: Vec<u64>,
}

impl LoopHistogram {
    /// Count one duration
    ///
    /// # Arguments
    ///
    /// * `us` - The duration, in microseconds
    pub fn record(&mut self, us: u64) {
        if self.buckets.len() < LOOP_BUCKETS {
            self.buckets.resize(LOOP_BUCKETS, 0);
        }
        self.count += 1;
        self.total_us = self.total_us.saturating_add(us);
        self.max_us = self.max_us.max(us);
        // the bucket is the bit length of the duration, the last taking the rest
        let bucket = (u64::BITS - us.leading_zeros()) as usize;
        self.buckets[bucket.min(LOOP_BUCKETS - 1)] += 1;
    }
}

/// One shard's loop by what held it and what waited for it, in a `loop-profile` build: every kind of
/// message it handled and every phase between two messages by name, and `wait:client` and
/// `wait:query`, how long a client's bundle and a query routed to it waited to be taken
/// ([O140](../../../../docs/src/appendix/optimizations.md))
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ShardLoopProfile {
    /// The shard
    pub shard: u32,
    /// Each kind's histogram, by its name
    pub kinds: std::collections::BTreeMap<String, LoopHistogram>,
}

/// One shard's scan steps and the cpu its executor is pinned to, so a long step can be read beside
/// the interrupts that cpu took
/// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ShardScanSteps {
    /// The shard
    pub shard: u32,
    /// The cpu its executor is pinned to, if it is pinned to one
    pub cpu: Option<u32>,
    /// Its scan pages' captures
    pub captures: StepCounts,
    /// Its scan pages' encode steps
    pub encodes: StepCounts,
    /// Its ordered pages' steps of their order indexes; none from a build before
    /// [item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md)
    pub indexes: StepCounts,
}

impl ShardScanSteps {
    /// One shard's scan steps, from its figures
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    /// * `cpu` - The cpu its executor is pinned to, if one
    /// * `figures` - Its walk figures, whose scan class is kept
    #[must_use]
    pub fn of(shard: u32, cpu: Option<u32>, figures: &ScanFigures) -> Self {
        ShardScanSteps {
            shard,
            cpu,
            captures: StepCounts::of(&figures.scan.captures),
            encodes: StepCounts::of(&figures.scan.encodes),
            indexes: StepCounts::of(&figures.scan.indexes),
        }
    }

    /// Whether the shard took no scan step of any kind
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.captures.steps == 0 && self.encodes.steps == 0 && self.indexes.steps == 0
    }
}

/// What a node's caches of read units did, summed over its object executors
/// ([F102](../../../../docs/src/features/read-unit-cache.md))
///
/// Kept by each executor's cache and read by `ObjectStore::cache_figures`; since F104 a node's
/// figures carry it, and a capture keeps each member's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheReport {
    /// The reads answered from a cache
    pub hits: u64,
    /// The reads that looked and were not answered
    pub misses: u64,
    /// The units put in
    pub filled: u64,
    /// The units given up to make room
    pub evicted: u64,
    /// The units dropped because their chunk changed
    pub dropped: u64,
    /// The bytes of units held
    pub held: u64,
    /// The most bytes of units the caches may hold
    pub limit: u64,
}

impl CacheReport {
    /// Add another executor's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other executor's figures
    pub fn add(&mut self, other: &CacheReport) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.filled += other.filled;
        self.evicted += other.evicted;
        self.dropped += other.dropped;
        self.held += other.held;
        self.limit += other.limit;
    }

    /// Whether the node keeps no cache and none did anything
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == CacheReport::default()
    }
}

/// The object work a node has in flight, and what it refused or gave up on the way
/// ([F108](../../../../docs/src/features/object-work-in-flight.md))
///
/// Read from counters the object executors, their slices and the shards keep in atomics and
/// cells, never through an executor's mailbox, so a node whose executor stopped answering still
/// says what it holds: item 305's put stalled for minutes and nothing said so. A figure "now" is
/// read when the node reports; every other counts from its start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObjectWork {
    /// Bytes drawn from the object executors' budgets now
    pub budget_used: u64,
    /// The bytes the budgets may hold together
    pub budget_limit: u64,
    /// Draws the budgets shed, each one that found no room within its wait
    pub budget_shed: u64,
    /// Object lanes this node dialled that are up now, one a remote slice an executor
    pub links: u64,
    /// Requests sent on those lanes and not answered yet, now
    pub waiting: u64,
    /// Requests sent on those lanes
    pub sent: u64,
    /// Requests a lane refused: its holder wrote nothing back for a while, the request was past
    /// its frame, or a reader's read had no answer within its bound (item 316)
    pub refused: u64,
    /// Lanes this node serves for other nodes' executors now
    pub served_lanes: u64,
    /// Answers the served lanes owe now: requests taken and not yet written back
    pub owed: u64,
    /// Requests the served lanes took
    pub served: u64,
    /// Foreground requests in flight on this node's slices now
    pub foreground: u64,
    /// Bytes staged on this node's slices and not yet applied, now
    pub staged_bytes: u64,
    /// Rebuild and move requests in flight on its slices now
    pub recovery: u64,
    /// Scrub requests in flight on its slices now
    pub scrubs: u64,
    /// Applies in flight on its slices now
    pub applying: u64,
    /// Object operations running on this node's shards now
    pub tasks: u64,
    /// Object operations a shard refused because it ran as many as it may
    pub tasks_refused: u64,
    /// Puts a shard gave up after their stripes failed, each abandoned and answered by name
    pub puts_given_up: u64,
}

impl ObjectWork {
    /// Whether the node has no object executors and its shards ran and refused nothing
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == ObjectWork::default()
    }
}

/// What a node's object executors did with the erasure code, since it started (F90)
///
/// Every encode, decode, fold and summary runs on an object executor, and each counts the bytes
/// it took in and the time its calls of the code took, without the yields between them, so a
/// rate read from two of these is a core's rate inside a node
/// ([F90](../../../../docs/src/features/erasure-coded-pools.md)).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CodecFigures {
    /// Bytes of data encoded into parity
    #[serde(default)]
    pub encoded_bytes: u64,
    /// Nanoseconds the encodes took
    #[serde(default)]
    pub encode_ns: u64,
    /// Bytes of surviving chunks a decode read to make a missing one
    #[serde(default)]
    pub decoded_bytes: u64,
    /// Nanoseconds the decodes took
    #[serde(default)]
    pub decode_ns: u64,
    /// Bytes of change a parity holder folded into its parity
    #[serde(default)]
    pub folded_bytes: u64,
    /// Nanoseconds the folds took
    #[serde(default)]
    pub fold_ns: u64,
    /// Bytes of verified units folded into a parity check's summaries
    #[serde(default)]
    pub summarised_bytes: u64,
    /// The kernel set the code runs with on this node's cpu
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kernel: String,
}

impl CodecFigures {
    /// Whether nothing was counted
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.encoded_bytes == 0
            && self.decoded_bytes == 0
            && self.folded_bytes == 0
            && self.summarised_bytes == 0
    }

    /// The rate encodes ran at, in bytes of data a second, or none before any
    #[must_use]
    pub fn encode_rate(&self) -> Option<f64> {
        (self.encode_ns > 0).then(|| self.encoded_bytes as f64 * 1e9 / self.encode_ns as f64)
    }
}

/// What one pool's recovery found and did on a node (F88)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RecoveryFigures {
    /// Stripe positions the missed records of the groups led here name stale
    #[serde(default)]
    pub stale: u64,
    /// Positions whose record dropped stripes past its bound, until a backfill makes it whole
    #[serde(default)]
    pub overflowed: u64,
    /// Positions made current by a rebuild
    #[serde(default)]
    pub rebuilt: u64,
    /// Overflowed positions a backfill made whole
    #[serde(default)]
    pub backfilled: u64,
    /// Placement groups switched to their pool's target
    #[serde(default)]
    pub moves_switched: u64,
    /// Placement group moves given up, for a later one to try again
    #[serde(default)]
    pub moves_aborted: u64,
    /// Placement groups the groups led here have still to move to their pool's target, as the
    /// move driver's last pass found them: zero on every member once a pool's moves are done
    #[serde(default)]
    pub behind: u64,
    /// What its scrubs found and did ([F89](../../../../docs/src/features/scrub-and-repair.md))
    #[serde(default, skip_serializing_if = "crate::shared::scrub::ScrubFigures::is_empty")]
    pub scrub: crate::shared::scrub::ScrubFigures,
    /// What its reclamation removed ([F92](../../../../docs/src/features/reclamation-and-device-lifecycle.md))
    #[serde(default, skip_serializing_if = "ReclaimFigures::is_empty")]
    pub reclaim: ReclaimFigures,
}

/// What one kind of a bucket's operation came to, counted where its coordinator ran it (F93)
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketOpFigures {
    /// How many were answered
    pub count: u64,
    /// How many of them were refused, or failed, rather than done
    pub refused: u64,
    /// The bytes their clients sent
    pub bytes_in: u64,
    /// The bytes they were answered with
    pub bytes_out: u64,
    /// The microseconds they took, summed, which a mean is read from
    pub total_us: u64,
    /// The longest one took, in microseconds
    pub max_us: u64,
}

impl BucketOpFigures {
    /// Add another node's or shard's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The figures to add
    pub fn absorb(&mut self, other: &BucketOpFigures) {
        self.count += other.count;
        self.refused += other.refused;
        self.bytes_in += other.bytes_in;
        self.bytes_out += other.bytes_out;
        self.total_us += other.total_us;
        self.max_us = self.max_us.max(other.max_us);
    }

    /// The mean an operation took, in microseconds, or none before any was answered
    #[must_use]
    pub fn mean_us(&self) -> Option<u64> {
        (self.count > 0).then(|| self.total_us / self.count)
    }
}

/// What a bucket holds and what its clients were answered
/// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
///
/// Its objects and bytes are counted by each reclamation pass over the entries the node's shards
/// lead, so each object is counted on one member, as of that pass; its operations are counted at
/// the front door where their coordinators ran them, since the node started.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketFigures {
    /// The live objects it holds, as of the last reclamation pass
    pub objects: u64,
    /// The bytes they hold
    pub bytes: u64,
    /// Its operations by kind - `put`, `read`, `stat`, `delete`, `write_at`, `append`, `truncate`
    #[serde(default)]
    pub ops: std::collections::BTreeMap<String, BucketOpFigures>,
}

impl BucketFigures {
    /// Add another node's or shard's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The figures to add
    pub fn absorb(&mut self, other: &BucketFigures) {
        self.objects += other.objects;
        self.bytes += other.bytes;
        for (kind, figures) in &other.ops {
            self.ops.entry(kind.clone()).or_default().absorb(figures);
        }
    }
}

/// What a pool's reclamation removed, counted on the shards that drove it (M20)
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReclaimFigures {
    /// Retired objects whose every stripe was reclaimed and whose id left its entry
    #[serde(default)]
    pub objects: u64,
    /// Stripes reclaimed: a retired object's, or one a floor hid
    #[serde(default)]
    pub stripes: u64,
    /// Removals the holders made: one a holder of each placement group of a retired object, under
    /// its seal, and one a holder of each stripe a floor hid, through its sequence. A slice's own
    /// report counts the chunks and bytes it holds
    #[serde(default)]
    pub chunks: u64,
    /// Floors dropped once every stripe they hid was reclaimed
    #[serde(default)]
    pub floors: u64,
    /// Slices a placement group left, released of what they held of it
    #[serde(default)]
    pub released: u64,
    /// Chunks a light scrub found that nothing names, removed once their consumer said so
    #[serde(default)]
    pub unexplained: u64,
    /// Retired objects the entries name and the reclaimer has yet to finish, as its last pass found
    #[serde(default)]
    pub pending: u64,
    /// Reclamations put off: a holder that did not answer, or a seal that lapsed under it
    #[serde(default)]
    pub deferred: u64,
}

impl ReclaimFigures {
    /// Whether nothing was reclaimed and nothing waits, so a report written before M20 is the same
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Add another's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The figures added
    pub fn absorb(&mut self, other: &ReclaimFigures) {
        self.objects += other.objects;
        self.stripes += other.stripes;
        self.chunks += other.chunks;
        self.floors += other.floors;
        self.released += other.released;
        self.unexplained += other.unexplained;
        self.pending += other.pending;
        self.deferred += other.deferred;
    }
}

impl RecoveryFigures {
    /// Add another's figures to these
    ///
    /// # Arguments
    ///
    /// * `other` - The figures added
    pub fn absorb(&mut self, other: &RecoveryFigures) {
        self.stale += other.stale;
        self.overflowed += other.overflowed;
        self.rebuilt += other.rebuilt;
        self.backfilled += other.backfilled;
        self.moves_switched += other.moves_switched;
        self.moves_aborted += other.moves_aborted;
        self.behind += other.behind;
        self.scrub.absorb(&other.scrub);
        self.reclaim.absorb(&other.reclaim);
    }
}

/// How busy one group a node leads was over the last interval
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GroupRate {
    /// The group
    pub group: u64,
    /// The table it serves, by the name the schema spells it
    pub table: String,
    /// Inserts, updates and deletes applied per second
    pub writes_per_sec: f64,
    /// Bytes of their intents per second
    pub bytes_per_sec: f64,
}

impl NodeStats {
    /// Empty figures for a node
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    #[must_use]
    pub fn empty(node: NodeId) -> Self {
        NodeStats {
            node,
            at_ms: 0,
            observed_ms: 0,
            shards: 0,
            hostname: String::new(),
            tables: Vec::new(),
            total: TableStats::default(),
            stream_sent: Rates::default(),
            stream_received: Rates::default(),
            stream_sent_total: 0,
            stream_received_total: 0,
            free_bytes: 0,
            volatile_bytes: 0,
            hot_groups: Vec::new(),
            memory_bytes: 0,
            memory_budget: 0,
            archive_map_bytes: 0,
            table_index_bytes: 0,
            wal_index_bytes: 0,
            lru_bytes: 0,
            order: OrderStats::default(),
            key_collisions: 0,
            resident_bytes: 0,
            wal_syncs_per_sec: 0.0,
            wal_bytes_per_sec: 0.0,
            wal_segments: 0,
            compacting_segments: 0,
            apply_lag: 0,
            pending_bytes: 0,
            shard_writes_per_sec: Vec::new(),
            shard_groups_led: Vec::new(),
            wal_sync_ms: 0.0,
            wal_appends_per_sync: 0.0,
            wal_sync_sizes: Vec::new(),
            queries: QueryStats::default(),
            hops: HopStats::default(),
            replication_lanes: ReplicationLanes::default(),
            cancels: CancelStats::default(),
            recovery: std::collections::BTreeMap::new(),
            codec: CodecFigures::default(),
            buckets: std::collections::BTreeMap::new(),
            evictions: EvictionFigures::default(),
            scans: ScanFigures::default(),
            scan_steps_by_shard: Vec::new(),
            loop_profile: Vec::new(),
            object_cache: CacheReport::default(),
            objects: ObjectWork::default(),
            write_sheds: WriteSheds::default(),
            levels: LevelsFigures::default(),
        }
    }

    /// These figures narrowed to one table, whose figures become the total
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by the name the schema spells it
    #[must_use]
    pub fn narrowed(&self, table: &str) -> NodeStats {
        // the table's own row, or an empty one if the node has nothing of it
        let row = self
            .tables
            .iter()
            .find(|row| row.table == table)
            .cloned()
            .unwrap_or_else(|| TableStats {
                table: table.to_string(),
                ..TableStats::default()
            });
        NodeStats {
            tables: vec![row.clone()],
            total: TableStats {
                table: String::new(),
                ..row
            },
            ..self.clone()
        }
    }
}

/// One member of the cluster, with its standing and its figures
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberStats {
    /// The member
    pub node: NodeId,
    /// Where clients reach it
    #[serde(default)]
    pub client: String,
    /// Voter or learner
    #[serde(default)]
    pub role: String,
    /// Joining, up or down
    #[serde(default)]
    pub health: String,
    /// Member, leaving, removing or removed
    #[serde(default)]
    pub phase: String,
    /// The one word state a person reads first
    #[serde(default)]
    pub state: String,
    /// Whether an operator suspended the grace a down member is removed after
    #[serde(default)]
    pub maintenance: bool,
    /// How much of a down member's grace is left, if it is in one
    #[serde(default)]
    pub grace_remaining_ms: Option<u64>,
    /// The shards that have failed on it, by index
    #[serde(default)]
    pub shards_failed: Vec<u16>,
    /// How long ago the answering node heard its figures, if it has
    #[serde(default)]
    pub report_age_ms: Option<u64>,
    /// Whether its figures are too old for their rates to be read as current
    #[serde(default)]
    pub stale: bool,
    /// Its figures, if the answering node holds them
    #[serde(default)]
    pub stats: Option<NodeStats>,
}

/// How far a plan has got, and how fast
///
/// Folded from the plan's committed record and the committed records of the moves it issued,
/// whose timings the group leaders that drove them wrote, plus the stream rates of the members
/// the steps move from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanProgress {
    /// The operation
    pub op: Uuid,
    /// Rebalance, decommission, remove or expiry
    #[serde(default)]
    pub kind: String,
    /// Where it stands
    #[serde(default)]
    pub phase: String,
    /// Why it cannot go on, if it cannot
    #[serde(default)]
    pub blocked: Option<String>,
    /// What it came to, once done
    #[serde(default)]
    pub outcome: Option<String>,
    /// How many steps it holds
    #[serde(default)]
    pub steps_total: u64,
    /// Steps not issued yet
    #[serde(default)]
    pub pending: u64,
    /// Steps whose move is running
    #[serde(default)]
    pub moving: u64,
    /// Steps whose move is done
    #[serde(default)]
    pub moved: u64,
    /// Steps whose move failed
    #[serde(default)]
    pub failed: u64,
    /// The bytes every live and moved step held when planned
    #[serde(default)]
    pub bytes_planned: u64,
    /// The planned bytes of the steps that moved
    #[serde(default)]
    pub bytes_moved: u64,
    /// Snapshot bytes the plan's moves streamed, as their records last committed it
    #[serde(default)]
    pub bytes_streamed: u64,
    /// When its first move started, in milliseconds since the epoch
    #[serde(default)]
    pub started_ms: Option<u64>,
    /// How long it has run, or ran
    #[serde(default)]
    pub elapsed_ms: Option<u64>,
    /// How long a finished step took on average
    #[serde(default)]
    pub mean_step_ms: Option<u64>,
    /// The planned bytes moved per second of the plan's elapsed time
    #[serde(default)]
    pub throughput_avg_bps: Option<f64>,
    /// The bytes per second its source members are streaming right now, over a minute
    #[serde(default)]
    pub throughput_now_bps: Option<f64>,
    /// How long it is estimated to have left
    #[serde(default)]
    pub eta_ms: Option<u64>,
}

/// The whole of a `Stats` read's answer
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterStatsView {
    /// `leader` when the answering node leads and holds every member's figures, `local` when it
    /// holds only its own
    pub source: String,
    /// The node that answered
    pub answered_by: NodeId,
    /// The control leader, if one is known
    #[serde(default)]
    pub leader: Option<NodeId>,
    /// Where clients reach the leader, if it is known
    #[serde(default)]
    pub leader_client: Option<String>,
    /// The topology version the answer was built at
    #[serde(default)]
    pub version: u64,
    /// The table the figures were narrowed to, if one was asked for
    #[serde(default)]
    pub table: Option<String>,
    /// When the answer was built, in milliseconds since the epoch by the answering node's clock
    #[serde(default)]
    pub at_ms: u64,
    /// Every member not removed
    #[serde(default)]
    pub members: Vec<MemberStats>,
    /// Every plan the control state holds, open ones first
    #[serde(default)]
    pub plans: Vec<PlanProgress>,
}

impl ClusterStatsView {
    /// Whether the answer holds every member's figures
    #[must_use]
    pub fn is_leader_view(&self) -> bool {
        self.source == "leader"
    }

    /// Every member's figures summed, over the copies each leads, so a row is counted once
    #[must_use]
    pub fn cluster_total(&self) -> TableStats {
        // every member's total is summed as reported
        let mut total = TableStats::default();
        for member in &self.members {
            if let Some(stats) = &member.stats {
                total.absorb(&stats.total);
            }
        }
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A counter below its earlier reading is a reset, and the rest subtract
    #[test]
    fn write_counters_delta_and_absorb() {
        // two readings a few writes apart
        let prev = WriteCounters {
            inserts: 3,
            insert_bytes: 300,
            ..WriteCounters::default()
        };
        let now = WriteCounters {
            inserts: 5,
            insert_bytes: 520,
            deletes: 1,
            delete_bytes: 8,
            ..WriteCounters::default()
        };
        let delta = now.delta(&prev).expect("nothing went back");
        assert_eq!(delta.inserts, 2);
        assert_eq!(delta.insert_bytes, 220);
        assert_eq!(delta.deletes, 1);
        // a reading below the earlier one is a restart
        assert_eq!(prev.delta(&now), None);
        // and absorbing sums every field
        let mut sum = prev;
        sum.absorb(&delta);
        assert_eq!(sum.inserts, 5);
        assert_eq!(sum.delete_bytes, 8);
        assert!(!sum.is_zero());
        assert!(WriteCounters::default().is_zero());
    }

    /// Every stats frame decodes from one that leaves its optional fields out
    #[test]
    fn stats_frames_decode_from_older_shapes() {
        // a view with nothing but its identity
        let node = NodeId(Uuid::new_v4());
        let view: ClusterStatsView = serde_json::from_value(serde_json::json!({
            "source": "local", "answered_by": node
        }))
        .expect("a bare view decodes");
        assert!(view.members.is_empty());
        assert!(!view.is_leader_view());
        // a node's figures with nothing but the node
        let stats: NodeStats =
            serde_json::from_value(serde_json::json!({ "node": node })).expect("decodes");
        assert_eq!(stats, NodeStats::empty(node));
        // and a full one round trips
        let mut full = NodeStats::empty(node);
        full.tables.push(TableStats {
            table: "notes".to_string(),
            partitions: 7,
            ..TableStats::default()
        });
        full.total.partitions = 7;
        full.stream_sent.r1m = 12.5;
        full.hostname = "hyperion".to_string();
        full.queries = QueryStats {
            ops: vec![OpStats {
                op: "get".to_string(),
                rate: Rates {
                    r10s: 40.0,
                    ..Rates::default()
                },
                p50_ms: Some(0.2),
                p99_ms: Some(1.5),
                answers_total: 400,
                bytes_out_total: 40_000,
                ..OpStats::default()
            }],
            bytes_in_total: 9_000,
            p99_ms: Some(1.5),
            sampled_every: 1,
            ..QueryStats::default()
        };
        let json = serde_json::to_value(&full).expect("encodes");
        let back: NodeStats = serde_json::from_value(json).expect("decodes");
        assert_eq!(back, full);
        // a frame without a hostname, as a build from before F64 sends it, names none
        assert!(stats.hostname.is_empty());
        // and one without query figures, as a build from before F65 sends it, has none, where
        // a node from F65 on that has answered nothing still names its sampling
        assert!(stats.queries.is_empty());
        let idle = QueryStats {
            sampled_every: 1,
            ..QueryStats::default()
        };
        assert!(!idle.is_empty());
        assert!(serde_json::to_value(&idle).expect("encodes").get("sampled_every").is_some());
        // and an empty one is left out of the frame rather than sent as an empty string
        let bare = serde_json::to_value(NodeStats::empty(node)).expect("encodes");
        assert!(bare.get("hostname").is_none(), "{bare}");
        // nor are empty query figures, or a percentile nothing was timed for
        assert!(bare.get("queries").is_none(), "{bare}");
        let json = serde_json::to_value(&full.queries).expect("encodes");
        assert!(json.get("p50_ms").is_none(), "{json}");
    }

    /// A node's figures from before F75 carry no cancels, a node nothing was cancelled on leaves
    /// them out, and the counters read a restart whole
    /// ([F75](../../../../docs/src/features/client-cancel.md))
    #[test]
    fn node_stats_from_before_f75_decode() {
        // a frame with no cancels decodes as none
        let node = NodeId(Uuid::new_v4());
        let stats: NodeStats =
            serde_json::from_value(serde_json::json!({ "node": node })).expect("decodes");
        assert!(stats.cancels.is_empty());
        // and none are written back out
        let bare = serde_json::to_value(NodeStats::empty(node)).expect("encodes");
        assert!(bare.get("cancels").is_none(), "{bare}");
        // a node that counted some round trips them
        let mut full = NodeStats::empty(node);
        full.cancels = CancelStats {
            refused: Rates {
                r10s: 3.0,
                ..Rates::default()
            },
            totals: CancelCounters {
                received: 2,
                refused: 30,
                dropped: 4,
                dropped_bytes: 4096,
                cut: 1,
                ..CancelCounters::default()
            },
            ..CancelStats::default()
        };
        let json = serde_json::to_value(&full).expect("encodes");
        assert!(json.get("cancels").is_some(), "{json}");
        let back: NodeStats = serde_json::from_value(json).expect("decodes");
        assert_eq!(back, full);
        // a counter below its earlier reading is a shard that started again
        let prev = full.cancels.totals;
        let now = CancelCounters {
            received: 5,
            refused: 7,
            ..prev
        };
        let gained = now.since(&prev);
        assert_eq!(gained.received, 3);
        assert_eq!(gained.refused, 7);
        assert_eq!(gained.dropped, 0);
        let mut sum = prev;
        sum.absorb(&gained);
        assert_eq!(sum.received, 5);
        assert!(CancelCounters::default().is_zero());
    }

    /// Every answer kind is counted in its own place, and a node's query figures stay small on
    /// the wire
    #[test]
    fn query_figures_name_every_kind_and_stay_small() {
        // every kind has a place of its own, and the reads and writes are among them
        let kinds = [
            ResponseActionNames::Get,
            ResponseActionNames::Exists,
            ResponseActionNames::Insert,
            ResponseActionNames::Update,
            ResponseActionNames::Delete,
            ResponseActionNames::Error,
        ];
        for kind in &kinds {
            let index = query_op_index(kind);
            assert_eq!(QUERY_OPS[index], format!("{kind:?}").to_lowercase());
        }
        assert!(READ_OPS.iter().chain(WRITE_OPS.iter()).all(|op| QUERY_OPS.contains(op)));
        // a node that answered every kind at full precision
        let busy = |op: &str| OpStats {
            op: op.to_string(),
            rate: Rates {
                r10s: 123_456.789_012,
                r1m: 123_456.789_012,
                r5m: 123_456.789_012,
            },
            bytes_out: Rates {
                r10s: 98_765_432.109_876,
                r1m: 98_765_432.109_876,
                r5m: 98_765_432.109_876,
            },
            p50_ms: Some(0.123_456_789),
            p99_ms: Some(12.345_678_9),
            answers_total: u64::MAX / 3,
            bytes_out_total: u64::MAX / 3,
        };
        let queries = QueryStats {
            ops: QUERY_OPS.iter().map(|op| busy(op)).collect(),
            bytes_in: busy("get").rate,
            bytes_in_total: u64::MAX / 3,
            p50_ms: Some(0.123_456_789),
            p99_ms: Some(12.345_678_9),
            sampled_every: 16,
        };
        // rides one status report in four, so it is held to under two and a quarter kilobytes:
        // two until F68's seventh kind, `refused`, which a node that answered every kind at the
        // largest figures takes past two by about a hundred bytes
        let bytes = serde_json::to_vec(&queries).expect("encodes").len();
        assert!(bytes < 2304, "{bytes} bytes");
        // and the rates of several kinds add up
        assert!((queries.rate_of(&READ_OPS) - 2.0 * 123_456.789_012).abs() < 1e-6);
        // and nothing adds up to a zero that is written as one
        assert!(queries.bytes_out_of(&["nothing"]).is_sign_positive());
        assert_eq!(QueryStats::default().rate_of(&READ_OPS).to_string(), "0");
    }

    /// Narrowing keeps one table and makes it the total, and a view sums what members lead
    #[test]
    fn narrowing_and_cluster_totals() {
        // a node with two tables
        let node = NodeId(Uuid::new_v4());
        let mut stats = NodeStats::empty(node);
        stats.tables = vec![
            TableStats {
                table: "a".to_string(),
                partitions: 2,
                ..TableStats::default()
            },
            TableStats {
                table: "b".to_string(),
                partitions: 5,
                ..TableStats::default()
            },
        ];
        stats.total.partitions = 7;
        let narrowed = stats.narrowed("b");
        assert_eq!(narrowed.tables.len(), 1);
        assert_eq!(narrowed.total.partitions, 5);
        assert!(narrowed.total.table.is_empty());
        // a table the node has nothing of narrows to an empty row
        assert_eq!(stats.narrowed("c").total.partitions, 0);
        // a view of two members sums their totals
        let member = |stats: Option<NodeStats>| MemberStats {
            node,
            client: String::new(),
            role: String::new(),
            health: String::new(),
            phase: String::new(),
            state: String::new(),
            maintenance: false,
            grace_remaining_ms: None,
            shards_failed: Vec::new(),
            report_age_ms: None,
            stale: false,
            stats,
        };
        let view = ClusterStatsView {
            source: "leader".to_string(),
            answered_by: node,
            leader: Some(node),
            leader_client: None,
            version: 1,
            table: None,
            at_ms: 0,
            members: vec![
                member(Some(stats.clone())),
                member(Some(stats)),
                member(None),
            ],
            plans: Vec::new(),
        };
        assert_eq!(view.cluster_total().partitions, 14);
    }

    /// A pass of evictions is counted under what began it and shards' figures add up; a node's
    /// figures from a build before F104 read as nothing evicted and no cache (F104)
    #[test]
    fn evictions_are_counted_by_what_began_them() {
        // two passes of one shard, one of each
        let mut shard = EvictionFigures::default();
        assert!(shard.is_zero());
        shard.count(MemoryPressure::Budget, 3, 300);
        shard.count(MemoryPressure::Resident, 5, 500);
        assert_eq!((shard.budget_passes, shard.budget_partitions, shard.budget_bytes), (1, 3, 300));
        assert_eq!(
            (shard.resident_passes, shard.resident_partitions, shard.resident_bytes),
            (1, 5, 500)
        );
        // and a second shard's added to them
        let mut node = shard;
        node.absorb(&shard);
        assert_eq!((node.budget_passes, node.resident_partitions), (2, 10));
        // a node's figures without either field, as a build before F104 sends them
        let mut old = serde_json::to_value(NodeStats::empty(crate::shared::identity::NodeId(uuid::Uuid::nil())))
            .expect("figures as json");
        let fields = old.as_object_mut().expect("an object");
        fields.remove("evictions");
        fields.remove("object_cache");
        let read: NodeStats = serde_json::from_value(old).expect("read without them");
        assert!(read.evictions.is_zero() && read.object_cache.is_zero());
        // and nothing evicted or cached is left out of the frame
        let written = serde_json::to_string(&read).expect("written");
        assert!(!written.contains("evictions") && !written.contains("object_cache"), "{written}");
    }

    /// A shed write is counted under what shed it and shards' figures add up; a node's figures from
    /// a build before item 357's fix read as nothing shed, and nothing shed is left out of the frame
    #[test]
    fn write_sheds_are_counted_by_cause() {
        // one shard's sheds, every cause once and its gate's twice
        let mut shard = WriteSheds::default();
        assert!(shard.is_zero());
        let causes = [
            WriteShedCause::Gate,
            WriteShedCause::PendingBytes,
            WriteShedCause::VolatileLog,
            WriteShedCause::ForgottenIdentity,
            WriteShedCause::ForwardQueue,
            WriteShedCause::Assembly,
            WriteShedCause::PendingWrites,
            WriteShedCause::Parked,
        ];
        for cause in causes {
            shard.count(cause);
        }
        shard.count(WriteShedCause::Gate);
        assert_eq!((shard.gate, shard.parked, shard.total()), (2, 1, 9));
        // every cause has a name of its own
        let names: std::collections::BTreeSet<_> = causes.iter().map(|cause| cause.name()).collect();
        assert_eq!(names.len(), causes.len());
        // and a second shard's added to them
        let mut node = shard;
        node.absorb(&shard);
        assert_eq!((node.gate, node.forward_queue, node.total()), (4, 2, 18));
        // named cause by cause, and only the causes that shed anything
        let mut gate_only = WriteSheds::default();
        gate_only.count(WriteShedCause::Gate);
        assert_eq!(gate_only.named(), vec![("gate", 1)]);
        assert_eq!(node.named().len(), causes.len());
        assert!(WriteSheds::default().named().is_empty());
        // a node's figures without the field, as a build before the fix sends them
        let mut old = serde_json::to_value(NodeStats::empty(crate::shared::identity::NodeId(uuid::Uuid::nil())))
            .expect("figures as json");
        old.as_object_mut().expect("an object").remove("write_sheds");
        let read: NodeStats = serde_json::from_value(old).expect("read without it");
        assert!(read.write_sheds.is_zero());
        // nothing shed is left out of the frame, and a shed is written and read back
        let written = serde_json::to_string(&read).expect("written");
        assert!(!written.contains("write_sheds"), "{written}");
        let shed = NodeStats {
            write_sheds: node,
            ..read
        };
        let back: NodeStats =
            serde_json::from_str(&serde_json::to_string(&shed).expect("written")).expect("read");
        assert_eq!(back.write_sheds, node);
    }

    /// A node's figures by level sum each shard's own requests and waits, take the node's device and budget figures
    /// once, and keep the slower percentile; a frame without them reads as none, and none is left out of a frame
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    #[test]
    fn levels_figures_sum_a_shards_own_and_take_the_nodes_once() {
        use crate::shared::levels::LatencyLevel;
        // a shard that held two Critical messages, one forced, and answered a Bulk page after a queued wait
        let mut one = LevelsFigures::default();
        one.critical.held = 2;
        one.critical.forced = 1;
        one.bulk.pages = 1;
        one.bulk.queued = 1;
        one.bulk.queued_us = 300;
        // the node's devices as this shard read them: Bulk's gate held one take of three, and 40 Standard I/Os
        one.bulk.gate_open = 2;
        one.bulk.gate_shut = 1;
        one.standard.device_ios = 40;
        one.bulk.p99_us = Some(2_000);
        // a second shard, which read the node's figures later
        let mut two = LevelsFigures::default();
        two.critical.held = 3;
        two.bulk.pages = 4;
        two.bulk.shed = 1;
        two.bulk.gate_open = 5;
        two.bulk.gate_shut = 1;
        two.standard.device_ios = 50;
        two.bulk.p99_us = Some(3_000);
        two.critical.p50_us = Some(500);
        let mut node = one;
        node.absorb(&two);
        // each shard's own summed
        assert_eq!((node.critical.held, node.critical.forced), (5, 1));
        assert_eq!((node.bulk.pages, node.bulk.queued, node.bulk.queued_us, node.bulk.shed), (5, 1, 300, 1));
        // the node's taken once, the later read the larger
        assert_eq!((node.bulk.gate_open, node.bulk.gate_shut, node.standard.device_ios), (5, 1, 50));
        // the slower percentile, and a known one over an unknown
        assert_eq!((node.bulk.p99_us, node.critical.p50_us), (Some(3_000), Some(500)));
        assert_eq!(node.of(LatencyLevel::Bulk).pages, 5);
        // a node's figures without the field, as a build before F180 sends them
        let mut old = serde_json::to_value(NodeStats::empty(crate::shared::identity::NodeId(uuid::Uuid::nil())))
            .expect("figures as json");
        old.as_object_mut().expect("an object").remove("levels");
        let read: NodeStats = serde_json::from_value(old).expect("read without it");
        assert!(read.levels.is_zero());
        // nothing counted is left out of the frame, and what was is written and read back
        let written = serde_json::to_string(&read).expect("written");
        assert!(!written.contains("\"levels\""), "{written}");
        let counted = NodeStats { levels: node, ..read };
        let back: NodeStats =
            serde_json::from_str(&serde_json::to_string(&counted).expect("written")).expect("read");
        assert_eq!(back.levels, node);
    }

    /// A step that held its loop so many microseconds, all of them on its own cpu
    ///
    /// # Arguments
    ///
    /// * `us` - How long it held the loop
    fn held(us: u64) -> StepSample {
        StepSample {
            wall_ns: us * 1_000,
            cpu_ns: us * 1_000,
            ..StepSample::default()
        }
    }

    /// A step is counted among its kind's past each bound by the wall and by its own cpu, the long
    /// ones summed apart with what they held, the longest kept whole; every step still counts among
    /// the figures before F130 by the wall as it did, shards' kinds add up with the longer longest
    /// kept, and a node's figures from a build before F130 read as no step of either kind
    /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
    #[test]
    fn a_step_is_counted_by_its_kind_wall_and_own_cpu() {
        let mut figures = WalkClassFigures::default();
        // a short capture, and an encode step held 300 µs by its own work
        figures.step(StepKind::Capture, &StepSample { wall_ns: 40_000, cpu_ns: 38_000, keys: 900, rows: 0, bytes: 0, ..StepSample::default() });
        figures.step(StepKind::Encode, &StepSample { wall_ns: 300_000, cpu_ns: 290_000, keys: 1, rows: 40, bytes: 60_000, ..StepSample::default() });
        // an encode step held 250 µs by the wall, its thread off its cpu for most of it
        figures.step(StepKind::Encode, &StepSample { wall_ns: 250_000, cpu_ns: 30_000, keys: 1, rows: 10, bytes: 9_000, ..StepSample::default() });
        // and one of 2 ms on its own cpu, the longest
        figures.step(StepKind::Encode, &StepSample { wall_ns: 2_000_000, cpu_ns: 1_990_000, keys: 1, rows: 64, bytes: 65_000, ..StepSample::default() });
        // the figures before F130 count every step by the wall alone, as they did
        assert_eq!((figures.steps, figures.steps_past, figures.longest_step_us), (4, [3, 1, 0], 2_000));
        // a capture under every bound
        assert_eq!(figures.captures.all.steps, 1);
        assert_eq!((figures.captures.all.keys, figures.captures.long.steps), (900, 0));
        assert_eq!((figures.captures.past, figures.captures.past_cpu), ([0, 0, 0], [0, 0, 0]));
        // three encode steps past 100 µs by the wall, two by their own cpu, one by the wall alone
        let encodes = figures.encodes;
        assert_eq!((encodes.all.steps, encodes.long.steps), (3, 3));
        assert_eq!((encodes.past, encodes.past_cpu), ([3, 1, 0], [2, 1, 0]));
        assert_eq!(encodes.past_by_wall_alone(), 1);
        assert_eq!((encodes.long.rows, encodes.long.bytes, encodes.long.cpu_ns), (114, 134_000, 2_310_000));
        assert_eq!(encodes.all.wall_ns, 2_550_000);
        assert_eq!(encodes.longest, StepSample { wall_ns: 2_000_000, cpu_ns: 1_990_000, keys: 1, rows: 64, bytes: 65_000, ..StepSample::default() });
        // a bound is judged in whole microseconds, as the figures before F130 judge it
        let mut edge = StepFigures::default();
        edge.count(&StepSample { wall_ns: 100_900, cpu_ns: 100_900, ..StepSample::default() });
        assert_eq!((edge.past, edge.long.steps), ([0, 0, 0], 0));
        // a second shard's: a shorter longest leaves the first's, a longer one replaces it whole
        let mut other = WalkClassFigures::default();
        other.step(StepKind::Encode, &held(150));
        let mut node = figures;
        node.absorb(&other);
        assert_eq!((node.encodes.all.steps, node.encodes.past[0], node.encodes.past_cpu[0]), (4, 4, 3));
        assert_eq!(node.encodes.longest.wall_ns, 2_000_000);
        other.step(StepKind::Encode, &StepSample { wall_ns: 9_000_000, cpu_ns: 100_000, keys: 1, rows: 2, bytes: 3, ..StepSample::default() });
        let mut node = figures;
        node.absorb(&other);
        assert_eq!(node.encodes.longest, StepSample { wall_ns: 9_000_000, cpu_ns: 100_000, keys: 1, rows: 2, bytes: 3, ..StepSample::default() });
        assert_eq!(node.longest_step_us, 9_000);
        // a class's figures from a build before F130 read as no step of either kind
        let mut old = serde_json::to_value(figures).expect("figures as json");
        let fields = old.as_object_mut().expect("an object");
        fields.remove("captures");
        fields.remove("encodes");
        let read: WalkClassFigures = serde_json::from_value(old).expect("read without them");
        assert_eq!((read.steps, read.captures, read.encodes), (4, StepFigures::default(), StepFigures::default()));
    }

    /// What the kernel did inside a step past 100 µs is summed among its kind's long steps: those
    /// past the bound on their own cpu that faulted, those whose thread was switched off its cpu,
    /// and every fault and switch; a short step's events count nowhere, shards' add up, the longest
    /// keeps its own, a shard's kinds are kept by shard with its cpu, and figures from a build
    /// before them read as none
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_long_steps_kernel_events_are_counted() {
        // the events of a step its clock read
        let events = |minor, major, voluntary, involuntary| KernelEvents {
            minor_faults: minor,
            major_faults: major,
            voluntary_switches: voluntary,
            involuntary_switches: involuntary,
        };
        let mut figures = StepFigures::default();
        // a step of 200 µs on its own cpu that took 40 minor faults
        figures.count(&StepSample { wall_ns: 200_000, cpu_ns: 200_000, kernel: events(40, 0, 0, 0), ..StepSample::default() });
        // one of 300 µs on its own cpu that took none: its work's, or its cpu's interrupts'
        figures.count(&StepSample { wall_ns: 300_000, cpu_ns: 300_000, ..StepSample::default() });
        // one of 250 µs by the wall, 20 µs of it on its cpu, preempted twice, with one major fault
        figures.count(&StepSample { wall_ns: 250_000, cpu_ns: 20_000, kernel: events(0, 1, 0, 2), ..StepSample::default() });
        // and a short one whose events, which a clock never reads, would count nowhere
        figures.count(&StepSample { wall_ns: 50_000, cpu_ns: 50_000, kernel: events(9, 0, 1, 0), ..StepSample::default() });
        // two past the bound on their own cpu, one of them faulted; three by the wall, one switched
        assert_eq!((figures.past[0], figures.past_cpu[0]), (3, 2));
        assert_eq!((figures.past_cpu_faulted, figures.past_switched), (1, 1));
        // every long step's events summed, the short one's left out
        assert_eq!(figures.past_kernel, events(40, 1, 0, 2));
        assert_eq!((figures.past_kernel.faults(), figures.past_kernel.switches()), (41, 2));
        // the longest by the wall keeps its own events
        assert_eq!((figures.longest.wall_ns, figures.longest.kernel), (300_000, KernelEvents::default()));
        // a second shard's add up
        let mut other = StepFigures::default();
        other.count(&StepSample { wall_ns: 900_000, cpu_ns: 880_000, kernel: events(3, 0, 1, 0), ..StepSample::default() });
        let mut node = figures;
        node.absorb(&other);
        assert_eq!((node.past_cpu_faulted, node.past_switched, node.past_kernel.minor_faults), (2, 2, 43));
        assert_eq!(node.longest.kernel, events(3, 0, 1, 0));
        // a shard's scan kinds kept apart with its cpu, the driver class's left out
        let mut shard = ScanFigures::default();
        shard.scan.encodes = figures;
        shard.scan.captures.count(&held(30));
        shard.driver.encodes = other;
        let kept = ShardScanSteps::of(2, Some(5), &shard);
        assert_eq!((kept.shard, kept.cpu, kept.captures.steps), (2, Some(5), 1));
        assert_eq!(
            kept.encodes,
            StepCounts {
                steps: 4,
                wall_ns: 800_000,
                cpu_ns: 570_000,
                past: 3,
                past_cpu: 2,
                past_cpu_faulted: 1,
                past_switched: 1,
                past_faults: 41,
            }
        );
        assert!(!kept.is_idle());
        assert!(ShardScanSteps::of(0, None, &ScanFigures::default()).is_idle());
        // figures from a build before them read as no event and no shard
        let mut old = serde_json::to_value(figures).expect("figures as json");
        let fields = old.as_object_mut().expect("an object");
        fields.remove("past_kernel");
        fields.remove("past_cpu_faulted");
        fields.remove("past_switched");
        fields.get_mut("longest").and_then(|longest| longest.as_object_mut()).expect("a longest").remove("kernel");
        let read: StepFigures = serde_json::from_value(old).expect("read without them");
        assert_eq!((read.past_kernel, read.past_cpu_faulted, read.past_switched), (KernelEvents::default(), 0, 0));
        assert_eq!(read.past_cpu, figures.past_cpu);
        let mut stats = NodeStats::empty(crate::shared::identity::NodeId(uuid::Uuid::nil()));
        let written = serde_json::to_string(&stats).expect("written");
        assert!(!written.contains("scan_steps_by_shard"), "{written}");
        stats.scan_steps_by_shard.push(kept);
        let mut old = serde_json::to_value(&stats).expect("figures as json");
        let back: NodeStats = serde_json::from_value(old.clone()).expect("read back");
        assert_eq!(back.scan_steps_by_shard, vec![kept]);
        old.as_object_mut().expect("an object").remove("scan_steps_by_shard");
        let read: NodeStats = serde_json::from_value(old).expect("read without them");
        assert!(read.scan_steps_by_shard.is_empty());
    }

    /// An ordered page's index step is counted among its own kind's beside captures and encode steps and
    /// among every step by the wall, shards' add up, a shard's index steps are kept by shard and make it no
    /// longer idle, and figures from a build before them read as no index step
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    #[test]
    fn an_index_step_is_counted_beside_captures_and_encodes() {
        let mut figures = WalkClassFigures::default();
        // a capture, and two index steps: one short of 256 entries handed out, one of 300 µs on its own cpu
        figures.step(StepKind::Capture, &held(30));
        figures.step(StepKind::Index, &StepSample { wall_ns: 40_000, cpu_ns: 39_000, keys: 260, rows: 256, bytes: 20_000, ..StepSample::default() });
        figures.step(StepKind::Index, &StepSample { wall_ns: 300_000, cpu_ns: 300_000, keys: 256, rows: 256, bytes: 21_000, ..StepSample::default() });
        // every step among every step by the wall, and the kinds' steps summing to them
        assert_eq!((figures.steps, figures.steps_past, figures.longest_step_us), (3, [1, 0, 0], 300));
        assert_eq!(figures.captures.all.steps + figures.encodes.all.steps + figures.indexes.all.steps, figures.steps);
        // the index steps among their own kind's alone, what they looked at and handed out with them
        assert_eq!((figures.indexes.all.steps, figures.indexes.past, figures.indexes.past_cpu), (2, [1, 0, 0], [1, 0, 0]));
        assert_eq!((figures.indexes.all.keys, figures.indexes.all.rows, figures.indexes.all.bytes), (516, 512, 41_000));
        assert_eq!((figures.captures.all.steps, figures.encodes.all.steps), (1, 0));
        assert_eq!(figures.indexes.longest.wall_ns, 300_000);
        // a second shard's add up, its longer longest kept whole
        let mut other = WalkClassFigures::default();
        other.step(StepKind::Index, &StepSample { wall_ns: 900_000, cpu_ns: 100_000, keys: 1, ..StepSample::default() });
        let mut node = figures;
        node.absorb(&other);
        assert_eq!((node.indexes.all.steps, node.indexes.past_by_wall_alone()), (3, 1));
        assert_eq!((node.indexes.longest.keys, node.longest_step_us), (1, 900));
        // a shard with index steps alone is kept by shard, never idle
        let mut shard = ScanFigures::default();
        shard.scan.step(StepKind::Index, &held(20));
        let kept = ShardScanSteps::of(1, Some(3), &shard);
        assert_eq!((kept.indexes.steps, kept.captures.steps, kept.encodes.steps), (1, 0, 0));
        assert!(!kept.is_idle());
        // a class's figures and a shard's kinds from a build before item 450 read as no index step
        let mut old = serde_json::to_value(figures).expect("figures as json");
        old.as_object_mut().expect("an object").remove("indexes");
        let read: WalkClassFigures = serde_json::from_value(old).expect("read without them");
        assert_eq!((read.steps, read.captures.all.steps, read.indexes), (3, 1, StepFigures::default()));
        let mut old = serde_json::to_value(kept).expect("a shard's kinds as json");
        old.as_object_mut().expect("an object").remove("indexes");
        let read: ShardScanSteps = serde_json::from_value(old).expect("read without them");
        assert_eq!(read.indexes, StepCounts::default());
        assert!(read.is_idle());
    }

    /// An ordered page of entries is one page of its class, counted by why it ended as a walk page is, with
    /// the entries and bytes it handed out
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    #[test]
    fn an_ordered_page_is_counted_by_its_end() {
        let mut figures = WalkClassFigures::default();
        figures.count_ordered(ScanEnded::Rows, 17, 1_200);
        figures.count_ordered(ScanEnded::AnswerBytes, 40, 65_536);
        figures.count_ordered(ScanEnded::Tablets, 3, 200);
        for ended in [ScanEnded::Work, ScanEnded::Deadline, ScanEnded::Budget] {
            figures.count_ordered(ended, 0, 0);
        }
        assert_eq!(figures.pages, 6);
        assert_eq!(
            (figures.ended_limit, figures.ended_bytes, figures.ended_range, figures.ended_short),
            (1, 1, 1, 3)
        );
        assert_eq!((figures.rows, figures.bytes), (60, 66_936));
        // it reads no partition and takes no step: its index's steps are counted apart
        assert_eq!((figures.partitions, figures.resident, figures.archived, figures.steps), (0, 0, 0, 0));
    }

    /// A capture's parts are counted among every capture's, and a capture past 100 µs on its own cpu
    /// among the long ones by the part that held it the most; shards' add up with the longest kept
    /// whole, and figures from a build before them read as none
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_captures_parts_are_counted_by_the_part_that_held_it() {
        // one capture's parts, its keys, plan and view in microseconds and its rest from its wall
        let parts = |keys: u64, plan: u64, view: u64, wall: u64| {
            CaptureParts {
                captures: 1,
                keys_ns: keys * 1_000,
                plan_ns: plan * 1_000,
                view_ns: view * 1_000,
                planned: 3,
                delta_entries: 40,
                runs: 2,
                ..CaptureParts::default()
            }
            .with_rest(wall * 1_000)
        };
        // the rest is what the timed parts left of the wall, never below zero
        assert_eq!(parts(5, 3, 2, 14).rest_ns, 4_000);
        assert_eq!(parts(5, 3, 2, 9).rest_ns, 0);
        // the part that took the most, the earlier on a tie
        assert_eq!(parts(5, 3, 190, 200).held_by(), CapturePart::View);
        assert_eq!(parts(5, 160, 2, 200).held_by(), CapturePart::Plan);
        assert_eq!(parts(1, 1, 1, 300).held_by(), CapturePart::Rest);
        assert_eq!(parts(4, 4, 4, 12).held_by(), CapturePart::Keys);
        // a view's parts: its delta, its runs and the rest of it, never below zero
        let view = |delta: u64, runs: u64, view: u64| CaptureParts {
            view_ns: view * 1_000,
            view_delta_ns: delta * 1_000,
            view_runs_ns: runs * 1_000,
            ..CaptureParts::default()
        };
        assert_eq!(view(2, 3, 190).view_part_ns(ViewPart::Rest), 185_000);
        assert_eq!(view(2, 3, 190).view_held_by(), ViewPart::Rest);
        assert_eq!(view(170, 3, 190).view_held_by(), ViewPart::Delta);
        assert_eq!(view(2, 150, 160).view_held_by(), ViewPart::Runs);
        assert_eq!(view(5, 5, 4).view_part_ns(ViewPart::Rest), 0);
        let mut figures = CapturePartFigures::default();
        // a short capture, one past 100 µs on its own cpu held by its view, one held by its plan, and
        // one past it by the wall alone, whose thread was off its cpu, which counts among every one
        figures.count(&parts(5, 3, 2, 14), &held(14));
        figures.count(&parts(5, 3, 190, 200), &held(200));
        figures.count(&parts(5, 160, 2, 170), &held(170));
        figures.count(
            &parts(5, 3, 2, 400),
            &StepSample { wall_ns: 400_000, cpu_ns: 30_000, ..StepSample::default() },
        );
        assert_eq!((figures.all.captures, figures.long.captures), (4, 2));
        assert_eq!(figures.held_by, [0, 1, 1, 0]);
        // the long one its view held, by the rest of its view, its delta and runs untimed
        assert_eq!(figures.view_held_by, [0, 0, 1]);
        assert_eq!((figures.long.view_ns, figures.long.plan_ns), (192_000, 163_000));
        assert_eq!((figures.all.planned, figures.all.delta_entries, figures.all.runs), (12, 160, 8));
        // the longest on its own cpu kept whole, not the longest by the wall
        assert_eq!((figures.longest.view_ns, figures.longest_cpu_ns), (190_000, 200_000));
        // a second shard's add up, its longer capture kept
        let mut other = CapturePartFigures::default();
        other.count(&parts(250, 3, 2, 260), &held(260));
        let mut class = WalkClassFigures::default();
        class.capture_parts = figures;
        let mut node = class;
        node.absorb(&WalkClassFigures { capture_parts: other, ..WalkClassFigures::default() });
        assert_eq!(node.capture_parts.held_by, [1, 1, 1, 0]);
        assert_eq!(node.capture_parts.view_held_by, [0, 0, 1]);
        assert_eq!((node.capture_parts.all.captures, node.capture_parts.long.captures), (5, 3));
        assert_eq!(node.capture_parts.longest.keys_ns, 250_000);
        // figures from a build before them read as no capture taken apart
        let mut old = serde_json::to_value(class).expect("figures as json");
        old.as_object_mut().expect("an object").remove("capture_parts");
        let read: WalkClassFigures = serde_json::from_value(old).expect("read without them");
        assert_eq!(read.capture_parts, CapturePartFigures::default());
        assert_eq!(read.captures, class.captures);
    }

    /// What the pages read of their archive maps adds up over shards, and a class's figures from a
    /// build before item 392 read as no read of a map
    /// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[test]
    fn a_classs_map_reads_are_its_shards_summed() {
        // two shards' reads of their maps
        let one = WalkClassFigures { map_reads: 3, map_bytes: 3 << 16, map_cached: 40, ..WalkClassFigures::default() };
        let two = WalkClassFigures { map_reads: 2, map_bytes: 2 << 16, map_cached: 25, ..WalkClassFigures::default() };
        let mut node = one;
        node.absorb(&two);
        assert_eq!((node.map_reads, node.map_bytes, node.map_cached), (5, 5 << 16, 65));
        // figures from a build before them read as no read of a map
        let mut old = serde_json::to_value(WalkClassFigures { pages: 7, ..WalkClassFigures::default() })
            .expect("figures as json");
        let fields = old.as_object_mut().expect("an object");
        for field in ["map_reads", "map_bytes", "map_cached"] {
            fields.remove(field);
        }
        let read: WalkClassFigures = serde_json::from_value(old).expect("read without them");
        assert_eq!((read.pages, read.map_reads, read.map_bytes, read.map_cached), (7, 0, 0, 0));
    }

    /// A step is counted past every bound it held its loop beyond, shards' classes add up with the
    /// longest step kept, the node's budget and pace are the later read, and a node's figures from a
    /// build before M23 read as no walk at all, a node that walked nothing leaving them out (M23)
    #[test]
    fn a_nodes_scan_figures_are_its_shards_summed() {
        // one shard's steps: under every bound, past the first, past all three
        let mut one = ScanFigures::default();
        assert!(one.is_zero());
        one.scan.step(StepKind::Capture, &held(40));
        one.scan.step(StepKind::Encode, &held(250));
        one.scan.step(StepKind::Encode, &held(12_000));
        one.scan.pages = 3;
        one.driver.pages = 1;
        one.budget_peak = 4 << 20;
        one.idle_bytes = 100;
        assert_eq!((one.scan.steps, one.scan.steps_past, one.scan.longest_step_us), (3, [2, 1, 1], 12_000));
        // a second shard's, read later: more of the budget and the pace seen
        let mut two = ScanFigures::default();
        two.scan.step(StepKind::Capture, &held(500));
        two.scan.pages = 2;
        two.budget_peak = 5 << 20;
        two.idle_bytes = 150;
        // and its devices' cost a byte and waits, read later and so larger (O155), and the reads
        // they took for wakes and those that taught (items 467 and 488)
        (two.cost_ps, two.read_waits, two.read_wait_us, two.take_waits, two.take_wait_us) = (900, 4, 70, 3, 50);
        (two.wake_reads, two.wake_reads_taught) = (6, 5);
        let mut node = one;
        node.absorb(&two);
        assert_eq!((node.scan.pages, node.driver.pages, node.scan.steps), (5, 1, 4));
        assert_eq!((node.scan.steps_past, node.scan.longest_step_us), ([3, 1, 1], 12_000));
        assert_eq!((node.budget_peak, node.idle_bytes), (5 << 20, 150));
        assert_eq!(
            (node.cost_ps, node.read_waits, node.read_wait_us, node.take_waits, node.take_wait_us),
            (900, 4, 70, 3, 50)
        );
        assert_eq!((node.wake_reads, node.wake_reads_taught), (6, 5));
        // a node's figures without them, as a build before M23 sends them, read as none
        let mut old = serde_json::to_value(NodeStats::empty(crate::shared::identity::NodeId(uuid::Uuid::nil())))
            .expect("figures as json");
        old.as_object_mut().expect("an object").remove("scans");
        let read: NodeStats = serde_json::from_value(old).expect("read without them");
        assert!(read.scans.is_zero());
        // and a node that walked nothing leaves them out of its frame
        let written = serde_json::to_string(&read).expect("written");
        assert!(!written.contains("\"scans\""), "{written}");
    }

    /// The pages' own cpu off their loops, their merges' and their tasks', is every shard's summed,
    /// and a class's figures from a build before it read as none of it
    /// ([F157](../../../../docs/src/features/scan-cpu-by-part.md))
    #[test]
    fn a_pages_own_cpu_is_its_shards_summed() {
        // two shards' scan classes, and a driver's merge
        let mut one = ScanFigures::default();
        (one.scan.merge_cpu_ns, one.scan.task_cpu_ns, one.driver.merge_cpu_ns) = (5_000, 7_000, 300);
        let mut two = ScanFigures::default();
        (two.scan.merge_cpu_ns, two.scan.task_cpu_ns) = (1_000, 2_000);
        let mut node = one;
        node.absorb(&two);
        assert_eq!((node.scan.merge_cpu_ns, node.scan.task_cpu_ns), (6_000, 9_000));
        assert_eq!((node.driver.merge_cpu_ns, node.driver.task_cpu_ns), (300, 0));
        // a sum that would pass the largest count stays there
        let mut full = WalkClassFigures {
            task_cpu_ns: u64::MAX - 1,
            ..WalkClassFigures::default()
        };
        full.absorb(&node.scan);
        assert_eq!(full.task_cpu_ns, u64::MAX);
        // a class's figures from a build before them, as written then
        let before: WalkClassFigures = serde_json::from_str(r#"{"pages":4,"map_reads":2}"#).expect("read without them");
        assert_eq!((before.pages, before.map_reads, before.merge_cpu_ns, before.task_cpu_ns), (4, 2, 0, 0));
    }

    /// What pages read on, took kept and let go unused is every shard's summed, and a class's figures from a
    /// build before them read as none of it
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    #[test]
    fn what_pages_read_on_and_kept_is_their_shards_summed() {
        // two shards' scan classes
        let mut one = ScanFigures::default();
        (one.scan.read_on, one.scan.kept, one.scan.kept_dropped) = (40, 35, 2);
        let mut two = ScanFigures::default();
        (two.scan.read_on, two.scan.kept, two.scan.kept_dropped) = (10, 9, 1);
        let mut node = one;
        node.absorb(&two);
        assert_eq!((node.scan.read_on, node.scan.kept, node.scan.kept_dropped), (50, 44, 3));
        assert_eq!(node.driver.read_on, 0);
        // a class's figures from a build before them, as written then
        let before: WalkClassFigures = serde_json::from_str(r#"{"pages":4,"reads":9}"#).expect("read without them");
        assert_eq!((before.reads, before.read_on, before.kept, before.kept_dropped), (9, 0, 0, 0));
    }

    /// A page's polls past each bound by the wall are counted with the longest, apart from their own
    /// cpu, a node's are its shards' summed with the longest the longer, and a class's figures from a
    /// build before them read as none ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    #[test]
    fn a_pages_long_polls_are_counted_by_the_wall() {
        // a merge's polls: short, past 100 µs, past 1 ms on the wall with little cpu, and past 10 ms
        let mut merge = PollHolds::default();
        for (wall_us, cpu_us) in [(40, 40), (150, 150), (2_500, 20), (12_000, 11_000)] {
            merge.count(wall_us * 1_000, cpu_us * 1_000);
        }
        assert_eq!(merge.past, [3, 2, 1], "the polls past each bound by the wall");
        assert_eq!((merge.longest_ns, merge.cpu_ns), (12_000_000, 11_210_000));
        // a bound is passed, never met
        let mut at = PollHolds::default();
        at.count(100_000, 100_000);
        assert_eq!(at.past, [0, 0, 0]);
        // a reader's beside it, one future's polls added to another's
        let mut reader = PollHolds::default();
        reader.count(300_000, 300_000);
        merge.absorb(&reader);
        assert_eq!((merge.past, merge.longest_ns), ([4, 2, 1], 12_000_000));
        // a class counts the polls alone, by part, its cpu counted by its caller where it belongs
        let mut one = ScanFigures::default();
        one.scan.polls.merges.held(&merge);
        assert_eq!((one.scan.polls.merges.past, one.scan.polls.merges.longest_us, one.scan.merge_cpu_ns), ([4, 2, 1], 12_000, 0));
        assert_eq!(one.scan.polls.readers, PollFigures::default());
        // two shards' summed by part, the longest the longer
        let mut two = ScanFigures::default();
        two.scan.polls.merges.held(&reader);
        two.scan.polls.readers.held(&reader);
        two.driver.polls.merges.held(&reader);
        one.absorb(&two);
        assert_eq!((one.scan.polls.merges.past, one.scan.polls.merges.longest_us), ([5, 2, 1], 12_000));
        assert_eq!((one.scan.polls.readers.past, one.scan.polls.readers.longest_us), ([1, 0, 0], 300));
        assert_eq!((one.scan.polls.past_first(), one.scan.polls.longest_us()), (6, 12_000));
        assert_eq!((one.driver.polls.merges.past, one.driver.polls.merges.longest_us), ([1, 0, 0], 300));
        // a class's figures from a build before them, as written then
        let before: WalkClassFigures = serde_json::from_str(r#"{"pages":4}"#).expect("read without them");
        assert_eq!(before.polls, PagePolls::default());
    }

    /// Every poll of a page's part is counted once with its own cpu, each part apart from the others,
    /// a node's the sum of its shards', and figures from a build before them read as none
    /// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    #[test]
    fn a_parts_polls_and_cpu_are_counted_apart() {
        // a merge of three polls, short or long, each counted once whatever bound it passed
        let mut merge = PollHolds::default();
        for (wall_us, cpu_us) in [(5, 4), (150, 120), (2_000, 30)] {
            merge.count(wall_us * 1_000, cpu_us * 1_000);
        }
        assert_eq!((merge.polls, merge.cpu_ns), (3, 154_000));
        // a reader's two polls added to it, one future's to another's
        let mut reader = PollHolds::default();
        reader.count(10_000, 9_000);
        reader.count(20_000, 18_000);
        let mut both = merge;
        both.absorb(&reader);
        assert_eq!((both.polls, both.cpu_ns), (5, 181_000));
        // a class counts each part's polls and cpu apart, and the task's apart from both
        let mut one = ScanFigures::default();
        one.scan.polls.merges.held(&merge);
        one.scan.polls.readers.held(&reader);
        assert_eq!((one.scan.polls.merges.polls, one.scan.polls.merges.cpu_ns), (3, 154_000));
        assert_eq!((one.scan.polls.readers.polls, one.scan.polls.readers.cpu_ns), (2, 27_000));
        assert_eq!((one.scan.polls.tasks.polls, one.scan.polls.tasks.cpu_ns), (0, 0));
        // two pages' merges on one shard summed
        one.scan.polls.merges.held(&merge);
        assert_eq!((one.scan.polls.merges.polls, one.scan.polls.merges.cpu_ns), (6, 308_000));
        // and two shards' summed by part, a driver's apart from a scan's
        let mut two = ScanFigures::default();
        two.scan.polls.readers.held(&reader);
        two.driver.polls.merges.held(&reader);
        one.absorb(&two);
        assert_eq!((one.scan.polls.readers.polls, one.scan.polls.readers.cpu_ns), (4, 54_000));
        assert_eq!((one.scan.polls.merges.polls, one.driver.polls.merges.polls), (6, 2));
        // a part's figures from a build before them, as written then
        let before: PollFigures = serde_json::from_str(r#"{"past":[1,0,0],"longest_us":150}"#).expect("read without them");
        assert_eq!((before.past, before.polls, before.cpu_ns), ([1, 0, 0], 0, 0));
    }

    /// A node's listings are its shards' summed, and figures from a build before them read as none
    /// ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    #[test]
    fn a_nodes_listings_are_its_shards_summed() {
        let mut one = ScanPageFigures::default();
        (one.answered, one.in_rows, one.listings, one.rows, one.entries_listed) = (3, 3, 2, 50, 40);
        let mut two = ScanPageFigures::default();
        (two.answered, two.in_rows, two.listings, two.rows, two.entries_listed) = (1, 1, 1, 7, 7);
        one.absorb(&two);
        assert_eq!((one.listings, one.entries_listed, one.in_rows, one.rows), (3, 47, 4, 57));
        // a shard's pages from a build before listings, as written then
        let before: ScanPageFigures = serde_json::from_str(r#"{"answered":4,"in_rows":4}"#).expect("read without them");
        assert_eq!((before.answered, before.listings, before.entries_listed), (4, 0, 0));
    }

    /// A node's links' paces are its own, which every shard reads alike, so its figures keep the
    /// later read; figures from a build before them read as no link paced, the rest as written
    /// ([F147](../../../../docs/src/features/scan-link-pace.md))
    #[test]
    fn a_nodes_link_paces_are_its_own_and_read_as_none_from_before() {
        // one shard read the links early, another later
        let mut early = ScanFigures::default();
        (early.link_rate, early.link_streaming, early.link_paced, early.link_rates_set) = (31_250_000, 1, 2, 3);
        let mut later = ScanFigures::default();
        (later.link_rate, later.link_streaming, later.link_paced, later.link_rates_set) = (31_250_000, 2, 4, 9);
        later.scan.pages = 1;
        let mut node = early;
        node.absorb(&later);
        assert_eq!(
            (node.link_rate, node.link_streaming, node.link_paced, node.link_rates_set),
            (31_250_000, 2, 4, 9)
        );
        // a pace alone is something to report
        assert!(!early.is_zero());
        // and a build's figures from before them
        let before: ScanFigures = serde_json::from_str(r#"{"budget_peak":7}"#).expect("read without them");
        assert_eq!((before.budget_peak, before.link_rate, before.link_paced), (7, 0, 0));
    }

    /// A node's figures from a build before F108 read as no object work at all, and a node with
    /// none leaves the field out of its frame (F108)
    #[test]
    fn object_work_from_a_build_before_it_reads_as_none() {
        // a node's figures without the field, as a build before F108 sends them
        let mut old = serde_json::to_value(NodeStats::empty(crate::shared::identity::NodeId(
            uuid::Uuid::nil(),
        )))
        .expect("figures as json");
        old.as_object_mut().expect("an object").remove("objects");
        let read: NodeStats = serde_json::from_value(old).expect("read without it");
        assert!(read.objects.is_zero());
        // and a node with no object work writes none
        let written = serde_json::to_string(&read).expect("written");
        assert!(!written.contains("\"objects\""), "{written}");
        // a field this build does not know of yet is read as nothing, the rest as written
        let partial: ObjectWork =
            serde_json::from_str(r#"{"waiting":3,"owed":2}"#).expect("read a part");
        assert_eq!((partial.waiting, partial.owed, partial.tasks), (3, 2, 0));
        assert!(!partial.is_zero());
    }

    /// A check a node's caches answered by giving units back is counted apart from the passes that
    /// evicted rows, shards' counts add up, and figures from a build before F107 read as none
    /// (F107)
    #[test]
    fn a_cache_yield_is_counted_apart_from_evictions() {
        let mut shard = EvictionFigures::default();
        shard.cache_yields += 1;
        assert!(!shard.is_zero(), "a yield alone reads as nothing done");
        let mut node = EvictionFigures::default();
        node.absorb(&shard);
        node.absorb(&shard);
        assert_eq!(node.cache_yields, 2);
        assert_eq!((node.resident_passes, node.resident_partitions), (0, 0));
        let before: EvictionFigures = serde_json::from_str(r#"{"resident_passes":1}"#).expect("read without it");
        assert_eq!((before.resident_passes, before.cache_yields), (1, 0));
    }

    /// A check that found its node past its floor is counted apart from the passes it began, which
    /// are counted under their own cause and never as passes by the node's resident memory;
    /// shards' counts add up, and figures from a build before the floor read as none
    /// ([item 338](../../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    #[test]
    fn a_floor_check_is_counted_apart_from_its_passes() {
        // two checks past the floor, one of which evicted above the shard's reserve
        let mut shard = EvictionFigures::default();
        shard.floor_checks += 2;
        shard.count(MemoryPressure::Floor, 4, 400);
        assert!(!shard.is_zero(), "a check past the floor alone reads as nothing done");
        assert_eq!((shard.floor_passes, shard.floor_partitions, shard.floor_bytes), (1, 4, 400));
        assert_eq!((shard.resident_passes, shard.resident_partitions, shard.resident_bytes), (0, 0, 0));
        // a node's figures are its shards' summed
        let mut node = EvictionFigures::default();
        node.absorb(&shard);
        node.absorb(&shard);
        assert_eq!((node.floor_checks, node.floor_passes, node.floor_partitions, node.floor_bytes), (4, 2, 8, 800));
        // and a build that never counted one reads as having none
        let before: EvictionFigures = serde_json::from_str(r#"{"resident_passes":1,"cache_yields":2}"#).expect("read without it");
        assert_eq!((before.resident_passes, before.floor_checks, before.floor_passes), (1, 0, 0));
    }

    /// A check that returned what a purge budget left owed is counted with its bytes apart from every
    /// pass, shards' counts add up, and figures from a build before it read as none (O219)
    #[test]
    fn an_owed_return_is_counted_apart_from_evictions() {
        // one check that paid 3 MiB owed in three pieces and put its eviction off
        let mut shard = EvictionFigures::default();
        shard.owed_returns += 1;
        shard.owed_bytes += 3 << 20;
        shard.owed_pieces += 3;
        shard.owed_deferrals += 1;
        assert!(!shard.is_zero(), "a return alone reads as nothing done");
        assert_eq!((shard.resident_passes, shard.cache_yields, shard.floor_checks), (0, 0, 0));
        // a node's figures are its shards' summed
        let mut node = EvictionFigures::default();
        node.absorb(&shard);
        node.absorb(&shard);
        assert_eq!((node.owed_returns, node.owed_bytes, node.owed_pieces, node.owed_deferrals), (2, 6 << 20, 6, 2));
        // and a build that never counted one reads as having none
        let before: EvictionFigures = serde_json::from_str(r#"{"resident_passes":1,"floor_checks":2}"#).expect("read without it");
        assert_eq!((before.resident_passes, before.owed_returns, before.owed_bytes), (1, 0, 0));
        // nor a piece or a deferral, which the fourth cell's build never counted
        let whole: EvictionFigures =
            serde_json::from_str(r#"{"owed_returns":1,"owed_bytes":4096}"#).expect("read without pieces");
        assert_eq!((whole.owed_returns, whole.owed_pieces, whole.owed_deferrals), (1, 0, 0));
    }

    /// A tree an eviction handed to its shard's freeing task is counted with its bytes, its pieces and the checks it
    /// put off, apart from every pass; shards' counts add up, and figures from a build before it read as none (O229)
    #[test]
    fn a_freed_tree_is_counted_apart_from_evictions() {
        // one tree of 64 MiB freed in 160 pieces, and one check put off meanwhile
        let mut shard = EvictionFigures::default();
        shard.freed_trees += 1;
        shard.freed_bytes += 64 << 20;
        shard.freed_pieces += 160;
        shard.freeing_deferrals += 1;
        assert!(!shard.is_zero(), "a freed tree alone reads as nothing done");
        assert_eq!((shard.resident_passes, shard.owed_deferrals), (0, 0));
        // a node's figures are its shards' summed
        let mut node = EvictionFigures::default();
        node.absorb(&shard);
        node.absorb(&shard);
        assert_eq!(
            (node.freed_trees, node.freed_bytes, node.freed_pieces, node.freeing_deferrals),
            (2, 128 << 20, 320, 2)
        );
        // and a build that never counted one reads as having none
        let before: EvictionFigures = serde_json::from_str(r#"{"owed_returns":1,"owed_deferrals":2}"#).expect("read without it");
        assert_eq!((before.owed_deferrals, before.freed_trees, before.freeing_deferrals), (2, 0, 0));
    }
}
