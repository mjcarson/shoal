//! Every figure the stats view can chart, and what each one means
//!
//! One catalog is read by the metric list, the chart, the table under it and the help page, so
//! none of them can name a figure the others do not explain
//! ([F64](../../../../docs/src/features/stats-tui.md)). Every column `--basic` prints is named
//! either by a metric here or by a [`Term`], and a test holds the two to that. The home tab
//! charts a handful of them ([`HOME`]) beside a table of each member's figures
//! ([F65](../../../../docs/src/features/query-figures-home-tab.md)).

use shoal::shared::protocol::stats::{
    BucketFigures, ClusterStatsView, NodeStats, QUERY_OPS, QueryStats, READ_OPS, Rates,
    RecoveryFigures, WRITE_OPS, WriteRates,
};

use super::{byte_rate, live, rate};
use crate::cluster::model::bytes;

/// How a metric's values are written
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    /// Events per second
    PerSec,
    /// Bytes per second
    BytesPerSec,
    /// Bytes
    Bytes,
    /// Milliseconds
    Millis,
    /// A count of things
    Count,
    /// One figure over another
    Ratio,
}

impl Unit {
    /// A value as the tables write it
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    #[must_use]
    pub fn format(self, value: f64) -> String {
        match self {
            // a count under a thousand is written whole, and scaled like a rate past it
            Unit::Count if value < 1000.0 => format!("{:.0}", value.max(0.0)),
            Unit::PerSec | Unit::Count => rate(value.max(0.0)),
            Unit::BytesPerSec => byte_rate(value),
            Unit::Bytes => bytes(value.max(0.0) as u64),
            Unit::Millis => format!("{value:.2}ms"),
            Unit::Ratio => format!("{value:.1}"),
        }
    }

    /// The unit in words, as the help page names it
    #[must_use]
    pub fn describe(self) -> &'static str {
        match self {
            Unit::PerSec => "per second",
            Unit::BytesPerSec => "bytes per second",
            Unit::Bytes => "bytes",
            Unit::Millis => "milliseconds",
            Unit::Count => "count",
            Unit::Ratio => "ratio",
        }
    }
}

/// Where a metric's value is read from
#[derive(Debug, Clone, Copy)]
pub enum Reader {
    /// One value per member, from its figures
    Member(fn(&NodeStats) -> f64),
    /// One value for the whole cluster, from the answer
    Cluster(fn(&ClusterStatsView) -> f64),
    /// One value for the whole cluster per kind of query, in the order of [`QUERY_OPS`]
    Kinds(fn(&ClusterStatsView) -> [(&'static str, f64); QUERY_OPS.len()]),
}

/// One figure the view can chart
#[derive(Debug, Clone, Copy)]
pub struct Metric {
    /// A name that never changes, for tests and for keeping a selection
    pub key: &'static str,
    /// What the list and the chart call it
    pub name: &'static str,
    /// The group it is listed under, one of [`GROUPS`]
    pub group: &'static str,
    /// How its values are written
    pub unit: Unit,
    /// The `--basic` columns that print it, if any
    pub columns: &'static [&'static str],
    /// What it measures and how to read it
    pub help: &'static str,
    /// Where its value comes from
    pub read: Reader,
    /// Whether a short run of reads and inserts must move it, or why it may stay at zero
    pub under_load: Expect,
}

/// What a short run of reads and inserts does to a metric
///
/// Judged against one setup: a few seconds of `rw50` on a single node cluster serving
/// bench_dataset's `Catalog`. A metric every such run moves is held to it by
/// `bench-dataset`'s `stats` test against a real node, so a figure that stops reaching the view
/// fails a test rather than drawing a flat line; one that waits on a threshold that run may
/// not cross says why it is let off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expect {
    /// The run moves it off zero; a per kind metric, for each kind the run sends
    Moves,
    /// It may stay at zero under that run, for this reason
    Quiet(&'static str),
}

/// A word the figures use that is not charted, and what it means
#[derive(Debug, Clone, Copy)]
pub struct Term {
    /// The word
    pub name: &'static str,
    /// The section of the help page it is listed in, one of [`TERM_SECTIONS`]
    pub section: &'static str,
    /// The `--basic` columns and titles it explains, if any
    pub columns: &'static [&'static str],
    /// What it means
    pub help: &'static str,
}

/// The groups metrics are listed under, in order, with what each one is about
pub const GROUPS: [(&str, &str); 8] = [
    (
        "queries",
        "What each member's clients sent it and were answered, and how long they waited.",
    ),
    (
        "cluster",
        "The whole cluster, counted once per row through each group's leader.",
    ),
    (
        "writes",
        "What each member applies, over every copy it hosts unless the name says led.",
    ),
    (
        "streams",
        "Snapshot bytes each member sends and receives while sets move.",
    ),
    ("placement", "What each member holds."),
    (
        "memory",
        "What each member holds in memory, and what its eviction budget does and does not count.",
    ),
    (
        "storage",
        "Each member's write-ahead log, compaction and apply pipeline, and the walk pages its \
         scans and drivers read.",
    ),
    (
        "pools",
        "Each member's buckets, its object work in flight, and what recovery, scrubs and \
         reclamation found and did in its pools.",
    ),
];

/// The sections terms are listed in, in order, with their headings
pub const TERM_SECTIONS: [(&str, &str); 4] = [
    ("home", "The home tab"),
    ("figures", "Other words in the figures"),
    ("tables", "The --basic tables"),
    ("plans", "Plans"),
];

/// The three write kinds summed, in rows
///
/// # Arguments
///
/// * `rates` - The write rates
fn rows(rates: &WriteRates) -> f64 {
    rates.inserts.r10s + rates.updates.r10s + rates.deletes.r10s
}

/// The three write kinds' intent bytes summed
///
/// # Arguments
///
/// * `rates` - The write rates
pub fn row_bytes(rates: &WriteRates) -> f64 {
    rates.insert_bytes.r10s + rates.update_bytes.r10s + rates.delete_bytes.r10s
}

/// A rate's ten second window, which is what a chart samples
///
/// # Arguments
///
/// * `rates` - The rate's windows
fn now(rates: &Rates) -> f64 {
    rates.r10s
}

/// A count as a value to chart
///
/// # Arguments
///
/// * `count` - The count
fn count(count: u64) -> f64 {
    count as f64
}

/// A wait that may not be known as a value to chart, which draws a gap where it is not
///
/// # Arguments
///
/// * `millis` - The wait, in milliseconds, if enough answers were timed to say
fn wait(millis: Option<f64>) -> f64 {
    millis.unwrap_or(f64::NAN)
}

/// Why a figure of a member's pools may stay at zero under a run of reads and inserts
const NO_OBJECTS: &str = "a run of reads and inserts on a schema with no bucket stores no object";

/// One of a member's recovery figures summed over its pools
///
/// # Arguments
///
/// * `stats` - The member's figures
/// * `figure` - The figure of one pool
fn pools(stats: &NodeStats, figure: fn(&RecoveryFigures) -> u64) -> f64 {
    count(stats.recovery.values().map(figure).sum())
}

/// One of a member's bucket figures summed over its buckets
///
/// # Arguments
///
/// * `stats` - The member's figures
/// * `figure` - The figure of one bucket
fn buckets(stats: &NodeStats, figure: fn(&BucketFigures) -> u64) -> f64 {
    count(stats.buckets.values().map(figure).sum())
}

/// Every answer a member's clients were written, of every kind, per second
///
/// # Arguments
///
/// * `queries` - The member's query figures
pub fn all_answers(queries: &QueryStats) -> f64 {
    // folded from a positive zero, since an empty sum of floats is a negative one
    queries.ops.iter().fold(0.0, |sum, op| sum + op.rate.r10s)
}

/// Every current member's query figures
///
/// # Arguments
///
/// * `view` - The answer
fn live_queries(view: &ClusterStatsView) -> impl Iterator<Item = &QueryStats> {
    view.members
        .iter()
        .filter_map(live)
        .map(|stats| &stats.queries)
}

/// Each kind's answers per second, summed over the current members
///
/// # Arguments
///
/// * `view` - The answer
fn ops_by_kind(view: &ClusterStatsView) -> [(&'static str, f64); QUERY_OPS.len()] {
    // every kind, zero when nobody answered one, so the lines stay unbroken
    QUERY_OPS.map(|op| {
        let answers = live_queries(view).fold(0.0, |sum, queries| sum + queries.rate_of(&[op]));
        (op, answers)
    })
}

/// Each kind's slowest member's 99th percentile, or a gap for a kind nobody timed
///
/// # Arguments
///
/// * `view` - The answer
fn p99_by_kind(view: &ClusterStatsView) -> [(&'static str, f64); QUERY_OPS.len()] {
    QUERY_OPS.map(|op| {
        let worst = live_queries(view)
            .filter_map(|queries| queries.op(op).and_then(|stats| stats.p99_ms))
            .fold(f64::NAN, f64::max);
        (op, worst)
    })
}

/// Every value a metric reads from one answer, named by member, by `cluster`, or by kind
///
/// A member's value is read only from current figures, the way the chart samples it.
///
/// # Arguments
///
/// * `metric` - The metric
/// * `view` - The answer
#[must_use]
pub fn values(metric: &Metric, view: &ClusterStatsView) -> Vec<(String, f64)> {
    match metric.read {
        // each member with current figures
        Reader::Member(read) => view
            .members
            .iter()
            .filter_map(|member| live(member).map(|stats| (member.node.to_string(), read(stats))))
            .collect(),
        // the cluster as one
        Reader::Cluster(read) => vec![("cluster".to_string(), read(view))],
        // a value per kind of query
        Reader::Kinds(read) => read(view)
            .into_iter()
            .map(|(kind, value)| (kind.to_string(), value))
            .collect(),
    }
}

/// The keys of the metrics the home tab charts, in the order it draws them
pub const HOME: [&str; 6] = [
    "ops_by_kind",
    "queries",
    "bytes_read",
    "bytes_written",
    "p99",
    "resident",
];

/// Every metric the view can chart, in the order it lists them
pub const METRICS: &[Metric] = &[
    // what the clients sent and were answered, counted where they connected
    Metric {
        key: "ops_by_kind",
        name: "ops/s by kind",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Queries answered per second across the cluster, a line per kind: get, exists, \
               insert, update, delete, and error for an answer that failed whatever it asked. \
               Each query is counted once, by the member its client connected to, however \
               many members served it.",
        read: Reader::Kinds(ops_by_kind),
        under_load: Expect::Moves,
    },
    Metric {
        key: "queries",
        name: "queries/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Queries the member answered its clients per second, of every kind. A member is \
               counted for the queries its clients sent it, not for the rows it holds, so a \
               cluster whose clients all connect to one member shows that member busy and the \
               others idle.",
        read: Reader::Member(|stats| all_answers(&stats.queries)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "reads",
        name: "reads/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Gets and exists the member answered its clients per second.",
        read: Reader::Member(|stats| stats.queries.rate_of(&READ_OPS)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "client_writes",
        name: "client writes/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Inserts, updates and deletes the member answered its clients per second. This is \
               what clients asked of this member; the writes tab's applied rates are what its \
               copies applied, which every replica does for every write.",
        read: Reader::Member(|stats| stats.queries.rate_of(&WRITE_OPS)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "errors",
        name: "errors/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Queries the member answered with a failure per second, whatever they asked: a \
               write refused for want of a quorum, a read past its deadline, a row too large to \
               frame. Above zero is worth a look; the clients were told why.",
        read: Reader::Member(|stats| stats.queries.rate_of(&["error"])),
        under_load: Expect::Quiet("only a query that failed moves it, and a healthy run has none"),
    },
    Metric {
        key: "bytes_read",
        name: "read bytes/s",
        group: "queries",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Bytes of the answers to gets and exists the member wrote to its clients per \
               second: the read speed its clients see.",
        read: Reader::Member(|stats| stats.queries.bytes_out_of(&READ_OPS)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "bytes_written",
        name: "write bytes/s",
        group: "queries",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Bytes of write intents per second through the groups the member leads: rows for \
               inserts and updates, keys for deletes. Every row has one leader, so the members' \
               figures add up to the cluster's write speed. The writes tab's bytes in counts \
               them again on every copy.",
        read: Reader::Member(|stats| row_bytes(&stats.total.led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "requests_in",
        name: "requests in/s",
        group: "queries",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Bytes of the bundles the member's clients sent it per second, reads and writes \
               alike: what arrives on its client port.",
        read: Reader::Member(|stats| stats.queries.bytes_in.r10s),
        under_load: Expect::Moves,
    },
    Metric {
        key: "p50",
        name: "p50 ms",
        group: "queries",
        unit: Unit::Millis,
        columns: &[],
        help: "The median time the member took to answer a query, from its bundle's last byte \
               arriving to the answer's last byte going to the socket, over about the last ten \
               seconds, every kind but failures. Waiting on other members is in it; the network \
               to the client is not. No line where too few queries were timed.",
        read: Reader::Member(|stats| wait(stats.queries.p50_ms)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "p99",
        name: "p99 ms",
        group: "queries",
        unit: Unit::Millis,
        columns: &[],
        help: "The 99th percentile of the same wait: one query in a hundred took longer. A p99 \
               far above the p50 on one member is a queue, a slow disk or a busy core there; on \
               every member it is the load.",
        read: Reader::Member(|stats| wait(stats.queries.p99_ms)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "p99_by_kind",
        name: "p99 ms by kind",
        group: "queries",
        unit: Unit::Millis,
        columns: &[],
        help: "Each kind's 99th percentile on the member where it is highest: which kind of \
               query is slow. Writes wait for a quorum's log sync, reads usually do not.",
        read: Reader::Kinds(p99_by_kind),
        under_load: Expect::Moves,
    },
    // the hops the member took for its clients, which a client routing by topology avoids (F74)
    Metric {
        key: "forwarded",
        name: "forwarded/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Queries and shares the member forwarded per second to another member, because it                held no copy of their tablets. A client that routes by topology sends each query                to a member that holds it, so above zero means a client that does not, a map the                client has not caught up with, or a holder the client judged down.",
        read: Reader::Member(|stats| stats.hops.forwarded.r10s),
        under_load: Expect::Quiet(
            "a client routing by topology sends each query where it is served, so nothing is forwarded",
        ),
    },
    Metric {
        key: "proposal_hops",
        name: "proposal hops/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Writes the member proposed per second through their group's leader on another                member: a hop, then the leader's quorum. A client that routes by topology sends a                write to its group's preferred leader, so this stays near zero once every lead                has settled where its members' lead weights put it.",
        read: Reader::Member(|stats| stats.hops.proposals_hopped.r10s),
        under_load: Expect::Quiet(
            "a client routing by topology sends each write to its group's leader",
        ),
    },
    Metric {
        key: "barrier_hops",
        name: "barrier hops/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Strong reads per second whose read barrier the member asked of a leader on another                member. A read at one is served by any copy and never asks; a read at quorum sent                to its group's leader asks nobody.",
        read: Reader::Member(|stats| stats.hops.barriers_hopped.r10s),
        under_load: Expect::Quiet("a read at one takes no barrier, and a short run reads at one"),
    },
    // what the member's clients cancelled and what that saved (F75)
    Metric {
        key: "cancels",
        name: "cancels/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Bundles the member's clients cancelled per second: a result stream dropped, timed \
               out at its deadline or ended by an error before its answers were all in. A client \
               that reads every answer it asks for sends none.",
        read: Reader::Member(|stats| stats.cancels.received.r10s),
        under_load: Expect::Quiet("a run reads every answer it asks for, so nothing is cancelled"),
    },
    Metric {
        key: "cancelled_queries",
        name: "cancelled queries/s",
        group: "queries",
        unit: Unit::PerSec,
        columns: &[],
        help: "Reads the member answered Cancelled per second instead of running them: work a \
               cancel stopped while it still waited on a shard's queue or after a strong read's \
               wait, its own clients' or a peer's. A cancel never stops a write.",
        read: Reader::Member(|stats| stats.cancels.refused.r10s),
        under_load: Expect::Quiet("nothing is cancelled, so nothing is refused"),
    },
    Metric {
        key: "cancelled_bytes",
        name: "cancelled bytes/s",
        group: "queries",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Answer bytes per second the member's connections left unwritten because their \
               bundle was cancelled: answers queued, and the rest of a streamed answer cut short.",
        read: Reader::Member(|stats| stats.cancels.dropped_bytes.r10s),
        under_load: Expect::Quiet("nothing is cancelled, so every answer is written"),
    },
    // the cluster, once per row
    Metric {
        key: "cluster_writes",
        name: "cluster writes/s",
        group: "cluster",
        unit: Unit::PerSec,
        columns: &[],
        help: "Rows inserted, updated and deleted per second across the cluster. It sums \
               the members' led rates, so a row counts once however many copies it has. This \
               is the cluster's real write rate, and it does not spike while a node catches up.",
        read: Reader::Cluster(|view| rows(&view.cluster_total().led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "cluster_bytes",
        name: "cluster bytes/s",
        group: "cluster",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Bytes of write intents per second across the cluster, once per row. An intent \
               is the row for an insert or an update and the key for a delete. It is what the \
               logs carry, not what the archives end up holding.",
        read: Reader::Cluster(|view| row_bytes(&view.cluster_total().led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "cluster_partitions",
        name: "cluster partitions",
        group: "cluster",
        unit: Unit::Count,
        columns: &[],
        help: "Partitions the cluster's archives hold, once per row through each group's \
               leader. A write is only counted once the compactor has merged it into an \
               archive, so a busy cluster reads low until it compacts.",
        read: Reader::Cluster(|view| count(view.cluster_total().partitions_led)),
        under_load: Expect::Quiet("archived partitions are counted, and a write is counted only once the compactor merges it"),
    },
    Metric {
        key: "cluster_archived",
        name: "cluster archived",
        group: "cluster",
        unit: Unit::Bytes,
        columns: &[],
        help: "Bytes the cluster's archives hold, once per row through each group's leader. \
               Like the partitions, it lags a write until the write is compacted.",
        read: Reader::Cluster(|view| count(view.cluster_total().bytes_led)),
        under_load: Expect::Quiet("rows reach an archive only when a table flushes, which a short run may not reach"),
    },
    // what each member applies
    Metric {
        key: "applied",
        name: "applied writes/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &[],
        help: "Rows the member applied per second over every copy it hosts, leader or not. \
               Every replica applies every write, so the members' applied rates add up to the \
               cluster's rate times the replication factor. A node catching up (a learner \
               being fed, or one back from an outage) applies a backlog in a burst, so a \
               spike here on one member is not new load.",
        read: Reader::Member(|stats| rows(&stats.total.applied)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "inserts",
        name: "inserts/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &["insert", "ins/s"],
        help: "Rows inserted per second over every copy the member hosts.",
        read: Reader::Member(|stats| now(&stats.total.applied.inserts)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "updates",
        name: "updates/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &["update", "upd/s"],
        help: "Rows updated per second over every copy the member hosts.",
        read: Reader::Member(|stats| now(&stats.total.applied.updates)),
        under_load: Expect::Quiet("the bench's workloads read and insert; nothing it sends updates"),
    },
    Metric {
        key: "deletes",
        name: "deletes/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &["delete", "del/s"],
        help: "Rows deleted per second over every copy the member hosts.",
        read: Reader::Member(|stats| now(&stats.total.applied.deletes)),
        under_load: Expect::Quiet("the bench's workloads read and insert; nothing it sends deletes"),
    },
    Metric {
        key: "led_writes",
        name: "led writes/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &[],
        help: "Rows written per second through the groups this member leads. A leader \
               proposes, replicates and answers for its groups, so this is the write work the \
               member does as a leader. The members' led rates sum to the cluster's rate. One \
               member far above the others leads more than its share of the busy groups.",
        read: Reader::Member(|stats| rows(&stats.total.led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "bytes_in",
        name: "bytes in/s",
        group: "writes",
        unit: Unit::BytesPerSec,
        columns: &["bytes in", "in B/s"],
        help: "Bytes of write intents the member applied per second over every copy it \
               hosts: rows for inserts and updates, keys for deletes.",
        read: Reader::Member(|stats| row_bytes(&stats.total.applied)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "misses",
        name: "misses/s",
        group: "writes",
        unit: Unit::PerSec,
        columns: &[],
        help: "Updates and deletes per second that found no row to change. A steady rate \
               under an update load means clients are updating keys that do not exist.",
        read: Reader::Member(|stats| now(&stats.total.applied.misses)),
        under_load: Expect::Quiet("only a write to a row that is gone moves it"),
    },
    // snapshot streams
    Metric {
        key: "stream_out",
        name: "stream out/s",
        group: "streams",
        unit: Unit::BytesPerSec,
        columns: &["stream out", "stream/s"],
        help: "Snapshot bytes per second the member sends to other members: moving a set in \
               a rebalance or a rebuild, or feeding a copy that fell behind the log. It is \
               idle otherwise. A copy fed from the log shows little here, so a plan's steps \
               are then the better measure of its progress.",
        read: Reader::Member(|stats| now(&stats.stream_sent)),
        under_load: Expect::Quiet("only a snapshot or a move streams, and those run between members"),
    },
    Metric {
        key: "stream_in",
        name: "stream in/s",
        group: "streams",
        unit: Unit::BytesPerSec,
        columns: &[],
        help: "Snapshot bytes per second the member receives: the other end of stream out, \
               on a member being rebalanced onto or rebuilt.",
        read: Reader::Member(|stats| now(&stats.stream_received)),
        under_load: Expect::Quiet("only a snapshot or a move streams, and those run between members"),
    },
    // what each member holds
    Metric {
        key: "groups",
        name: "groups",
        group: "placement",
        unit: Unit::Count,
        columns: &["groups/led"],
        help: "Tablet groups the member hosts a copy of. A group is one Raft group \
               replicating a set of one table's tablets.",
        read: Reader::Member(|stats| count(stats.total.groups)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "groups_led",
        name: "groups led",
        group: "placement",
        unit: Unit::Count,
        columns: &["groups/led"],
        help: "Tablet groups the member leads. A lead costs a core its group's proposals and \
               replication, so leads should spread across the members in proportion to their \
               lead weights.",
        read: Reader::Member(|stats| count(stats.total.groups_led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "tablets",
        name: "tablets",
        group: "placement",
        unit: Unit::Count,
        columns: &["tablets/led"],
        help: "Tablets in the groups the member hosts a copy of.",
        read: Reader::Member(|stats| count(stats.total.tablets)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "tablets_led",
        name: "tablets led",
        group: "placement",
        unit: Unit::Count,
        columns: &["tablets/led"],
        help: "Tablets in the groups the member leads.",
        read: Reader::Member(|stats| count(stats.total.tablets_led)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "partitions",
        name: "partitions",
        group: "placement",
        unit: Unit::Count,
        columns: &["partitions/led", "partitions"],
        help: "Partitions the member's archives hold over every copy it hosts. Archived \
               figures lag a write until the compactor merges it, and ephemeral tables have \
               no archive, so they report none.",
        read: Reader::Member(|stats| count(stats.total.partitions)),
        under_load: Expect::Quiet("archived partitions are counted, and a write is counted only once the compactor merges it"),
    },
    Metric {
        key: "partitions_led",
        name: "partitions led",
        group: "placement",
        unit: Unit::Count,
        columns: &["partitions/led"],
        help: "Partitions the archives of the groups the member leads hold. Summed over the \
               members this counts each partition once.",
        read: Reader::Member(|stats| count(stats.total.partitions_led)),
        under_load: Expect::Quiet("archived partitions are counted, and a write is counted only once the compactor merges it"),
    },
    Metric {
        key: "archived",
        name: "archived",
        group: "placement",
        unit: Unit::Bytes,
        columns: &["archived"],
        help: "Bytes the member's archives hold over every copy it hosts. It lags a write \
               until the write is compacted, so a freshly fed member reads low until then.",
        read: Reader::Member(|stats| count(stats.total.bytes)),
        under_load: Expect::Quiet("rows reach an archive only when a table flushes, which a short run may not reach"),
    },
    Metric {
        key: "free",
        name: "free",
        group: "placement",
        unit: Unit::Bytes,
        columns: &["free"],
        help: "Free bytes on the member's storage. The rebalance planner and a move's \
               receiver check it against disk_reserve. Zero when the node could not read it.",
        read: Reader::Member(|stats| count(stats.free_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "chained",
        name: "chained",
        group: "placement",
        unit: Unit::Count,
        columns: &["chained"],
        help: "Partitions held as a base record with fragments chained after it (F61): a \
               large sorted partition takes a batch of inserts and deletes as a fragment \
               instead of being rewritten whole. Counted over every copy. An update, a full \
               chain or the archive pass folds a chain back into one record.",
        read: Reader::Member(|stats| count(stats.total.chained)),
        under_load: Expect::Quiet("only a partition grown past its archive's record moves it"),
    },
    // memory
    Metric {
        key: "rows",
        name: "rows memory",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["rows"],
        help: "Bytes of rows the member's shards hold in memory, which their eviction budgets \
               bound. Reaching the budget evicts 40% of what is held.",
        read: Reader::Member(|stats| count(stats.memory_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "budget",
        name: "budget",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["budget"],
        help: "The shards' eviction budgets together: the node's memory less what its object \
               work, its cache of read units and its rings take. Rows memory is read against it.",
        read: Reader::Member(|stats| count(stats.memory_budget)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "archive_maps",
        name: "archive maps",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["archive maps"],
        help: "Bytes the shards' archive maps hold in memory: the index of where every \
               archived partition lives on disk is paged, so this is each map's recent changes, \
               its cached pages and its runs' filters. No budget counts them; they are bounded \
               by the map's settings, apart from about a byte and a quarter a partition of \
               filter.",
        read: Reader::Member(|stats| count(stats.archive_map_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "table_maps",
        name: "table maps",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["table maps"],
        help: "Bytes the tables' in-memory partition indexes hold. No budget counts them.",
        read: Reader::Member(|stats| count(stats.table_index_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "wal_index",
        name: "wal index",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["wal index"],
        help: "Bytes the write-ahead log's index of its retained entries holds. No budget \
               counts it. It grows with the log each group keeps for a slow copy.",
        read: Reader::Member(|stats| count(stats.wal_index_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "lru",
        name: "lru",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["lru"],
        help: "Bytes the eviction lists hold, one entry per evictable partition. No budget \
               counts them.",
        read: Reader::Member(|stats| count(stats.lru_bytes)),
        under_load: Expect::Quiet("only rows read back from an archive enter the cache"),
    },
    Metric {
        key: "resident",
        name: "resident",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["resident"],
        help: "The process's resident memory: the rows, and everything the budget does not \
               count, such as the maps, the logs' caches, the groups' state and every buffer. \
               Resident far above rows plus the indexes points at buffers or the allocator.",
        read: Reader::Member(|stats| count(stats.resident_bytes)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "evicted_budget",
        name: "evicted, budget",
        group: "memory",
        unit: Unit::Count,
        columns: &["evicted, budget"],
        help: "Partitions the shards evicted since they started because their rows passed their \
               own budgets. A pass frees about two fifths of what a shard counts.",
        read: Reader::Member(|stats| count(stats.evictions.budget_partitions)),
        under_load: Expect::Quiet("only rows past a shard's budget are evicted, which a bench's data need not reach"),
    },
    Metric {
        key: "evicted_resident",
        name: "evicted, resident",
        group: "memory",
        unit: Unit::Count,
        columns: &["evicted, resident"],
        help: "Partitions the shards evicted since they started because the process's resident \
               memory passed the node's: rows give way to everything no budget counts, a full \
               cache of read units included.",
        read: Reader::Member(|stats| count(stats.evictions.resident_partitions)),
        under_load: Expect::Quiet("only a process past its node's memory evicts this way"),
    },
    Metric {
        key: "evicted_floor",
        name: "evicted, floor",
        group: "memory",
        unit: Unit::Count,
        columns: &["evicted, floor"],
        help: "Partitions the shards evicted since they started because the node was past its \
               floor - past its memory by more than eviction could free, so no eviction could bring \
               it under - and their evictable rows were above the eighth of their budgets they keep there.",
        read: Reader::Member(|stats| count(stats.evictions.floor_partitions)),
        under_load: Expect::Quiet("only a node whose memory is below its floor evicts this way"),
    },
    Metric {
        key: "floor_checks",
        name: "floor checks",
        group: "memory",
        unit: Unit::Count,
        columns: &["floor checks"],
        help: "Checks of the node's memory, four a second a shard at most, that found it past its \
               floor: its resident set less every row it could evict still past `node_memory`. A node \
               counting these needs more memory than its budget names; each warns of it in its log.",
        read: Reader::Member(|stats| count(stats.evictions.floor_checks)),
        under_load: Expect::Quiet("only a node whose memory is below its floor counts these"),
    },
    Metric {
        key: "cache_held",
        name: "cache held",
        group: "memory",
        unit: Unit::Bytes,
        columns: &["cache held"],
        help: "Bytes the node's caches of read units hold, out of its `object_cache`: the units \
               its object reads verified, answered again without a device.",
        read: Reader::Member(|stats| count(stats.object_cache.held)),
        under_load: Expect::Quiet("only a node that names a cache keeps one, and only object reads fill it"),
    },
    Metric {
        key: "cache_hits",
        name: "cache hits",
        group: "memory",
        unit: Unit::Count,
        columns: &["cache hits"],
        help: "Reads the node's caches of read units answered since it started, every unit of \
               their range held at a label they asked for.",
        read: Reader::Member(|stats| count(stats.object_cache.hits)),
        under_load: Expect::Quiet("only a node that names a cache keeps one, and only object reads ask it"),
    },
    Metric {
        key: "volatile",
        name: "volatile log",
        group: "memory",
        unit: Unit::Bytes,
        columns: &[],
        help: "Bytes the logs of the ephemeral tables' groups hold in memory.",
        read: Reader::Member(|stats| count(stats.volatile_bytes)),
        under_load: Expect::Quiet("only an ephemeral table's rows count, and the bench's workloads may not write one"),
    },
    // the storage pipeline
    Metric {
        key: "wal_syncs",
        name: "wal syncs/s",
        group: "storage",
        unit: Unit::PerSec,
        columns: &["syncs/s"],
        help: "Write-ahead log batches written and synced per second, one fdatasync each. \
               Every committed write waits for one.",
        read: Reader::Member(|stats| stats.wal_syncs_per_sec),
        under_load: Expect::Moves,
    },
    Metric {
        key: "wal_bytes",
        name: "wal bytes/s",
        group: "storage",
        unit: Unit::BytesPerSec,
        columns: &["wal/s"],
        help: "Bytes written to the write-ahead log and synced per second.",
        read: Reader::Member(|stats| stats.wal_bytes_per_sec),
        under_load: Expect::Moves,
    },
    Metric {
        key: "sync_ms",
        name: "sync ms",
        group: "storage",
        unit: Unit::Millis,
        columns: &["sync ms"],
        help: "The mean time one log batch took to write and sync. A device that flushes its \
               cache on every sync shows here, and so does a failing one. Sync time rising \
               while syncs per second stay flat points at the device, not the load.",
        read: Reader::Member(|stats| stats.wal_sync_ms),
        under_load: Expect::Moves,
    },
    Metric {
        key: "per_sync",
        name: "appends/sync",
        group: "storage",
        unit: Unit::Ratio,
        columns: &["per sync"],
        help: "The mean appends one log sync carried, which is how well group commit batches. \
               Near one means each write pays for a whole sync. wal_commit_delay trades \
               latency for larger batches.",
        read: Reader::Member(|stats| stats.wal_appends_per_sync),
        under_load: Expect::Moves,
    },
    Metric {
        key: "segments",
        name: "wal segments",
        group: "storage",
        unit: Unit::Count,
        columns: &["segments"],
        help: "Segments the shards' write-ahead logs hold, sealed and open. Segments are kept \
               until every group has applied and purged past them.",
        read: Reader::Member(|stats| count(stats.wal_segments)),
        under_load: Expect::Moves,
    },
    Metric {
        key: "compacting",
        name: "compacting",
        group: "storage",
        unit: Unit::Count,
        columns: &["compacting"],
        help: "Sealed log segments handed to a compactor and not yet merged by every table in \
               them: the compactors' backlog. A steady climb means the archives cannot keep \
               up with the writes.",
        read: Reader::Member(|stats| count(stats.compacting_segments)),
        under_load: Expect::Quiet("a segment compacts only once it is sealed and every group applied past it"),
    },
    Metric {
        key: "apply_lag",
        name: "apply lag",
        group: "storage",
        unit: Unit::Count,
        columns: &["apply lag"],
        help: "Entries committed and not yet applied, over every copy the member hosts. It is \
               above zero for a moment under load. A lasting lag means a shard cannot apply as \
               fast as its groups commit.",
        read: Reader::Member(|stats| count(stats.apply_lag)),
        under_load: Expect::Quiet("a node keeping up applies what it commits before the figures are read"),
    },
    Metric {
        key: "pending",
        name: "pending",
        group: "storage",
        unit: Unit::Bytes,
        columns: &["pending"],
        help: "Bytes proposed through the member and not yet answered: the writes in flight. \
               Growing means the member takes writes faster than its groups commit them.",
        read: Reader::Member(|stats| count(stats.pending_bytes)),
        under_load: Expect::Quiet("a gauge of the writes in flight at the instant of the read, which a read between bundles finds empty"),
    },
    Metric {
        key: "busiest_shard",
        name: "busiest shard/s",
        group: "storage",
        unit: Unit::PerSec,
        columns: &["shard writes/s"],
        help: "Writes per second the member's busiest shard applied. A shard is one core and \
               every copy it hosts applies on it, so a busiest shard far above the others \
               paces the whole node. --basic prints this as quietest..busiest.",
        read: Reader::Member(|stats| {
            stats.shard_writes_per_sec.iter().copied().fold(0.0, f64::max)
        }),
        under_load: Expect::Moves,
    },
    Metric {
        key: "scan_pages",
        name: "scan pages",
        group: "storage",
        unit: Unit::Count,
        columns: &[],
        help: "Pages of scans the member answered since it started, each a tablet's partitions read \
               from memory and its archives on a shard's scan queue, paced by its device, or an \
               ordered page of entries read from its tablet's order index (item 450).",
        read: Reader::Member(|stats| count(stats.scans.scan.pages)),
        under_load: Expect::Quiet("only a scan asks a scan's pages, which a run of reads and inserts does not"),
    },
    Metric {
        key: "scan_shed",
        name: "scan pages shed",
        group: "storage",
        unit: Unit::Count,
        columns: &[],
        help: "Scan pages the member refused since it started because a shard was reading as many \
               as it admits (`scans.pages_in_flight`); a scan asks them again of another tablet.",
        read: Reader::Member(|stats| count(stats.scans.scan.shed_full)),
        under_load: Expect::Quiet("only a scan asks a scan's pages, which a run of reads and inserts does not"),
    },
    Metric {
        key: "scan_steps_past_budget",
        name: "scan steps past 100 µs",
        group: "storage",
        unit: Unit::Count,
        columns: &[],
        help: "Steps a scan's pages held a shard's loop for longer than 100 µs by the wall since \
               the member started, a capture, an encode or an ordered page's step of its index each, \
               their own cpu or not: the next figure counts those past it on the thread's own cpu.",
        read: Reader::Member(|stats| count(stats.scans.scan.steps_past[0])),
        under_load: Expect::Quiet("only a scan's pages take a scan's steps, which a run of reads and inserts asks none of"),
    },
    Metric {
        key: "scan_steps_past_budget_own",
        name: "scan steps past 100 µs on their cpu",
        group: "storage",
        unit: Unit::Count,
        columns: &[],
        help: "Steps a scan's pages held a shard's loop for longer than 100 µs on the thread's own \
               cpu since the member started (F130): W12's foreground budget fails a scan with any. \
               A step past 100 µs by the wall alone had its thread preempted for part of it. An \
               ordered page's steps of its index are counted since item 450.",
        read: Reader::Member(|stats| {
            let scan = &stats.scans.scan;
            count(
                scan.captures.past_cpu[0]
                    .saturating_add(scan.encodes.past_cpu[0])
                    .saturating_add(scan.indexes.past_cpu[0]),
            )
        }),
        under_load: Expect::Quiet("only a scan's pages take a scan's steps, which a run of reads and inserts asks none of"),
    },
    Metric {
        key: "driver_pages",
        name: "driver walk pages",
        group: "storage",
        unit: Unit::Count,
        columns: &[],
        help: "Pages of a tablet's walk the member answered its drivers since it started: the \
               object store's backfill, copier, light scrub and reclaimer, and an operator's walk.",
        read: Reader::Member(|stats| count(stats.scans.driver.pages)),
        under_load: Expect::Quiet("only an object store's drivers or an operator walk a tablet, and a bench's table rows ask neither"),
    },
    Metric {
        key: "bucket_objects",
        name: "objects",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Live objects in every bucket whose entries the member's shards lead, as of each \
               shard's last reclamation pass, so an object is counted once in the cluster. \
               `buckets` in `shoaladm admin` lists them by bucket.",
        read: Reader::Member(|stats| buckets(stats, |bucket| bucket.objects)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "bucket_bytes",
        name: "object bytes",
        group: "pools",
        unit: Unit::Bytes,
        columns: &[],
        help: "The bytes those objects hold, by their sizes rather than their copies: a \
               pool's redundancy multiplies it on the devices.",
        read: Reader::Member(|stats| buckets(stats, |bucket| bucket.bytes)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "object_ops",
        name: "object ops",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Object operations the member coordinated for its clients since it started, of \
               every kind and bucket: a put, a get, a stat, a write in place. A line that \
               flattens while clients are busy means they reach other members.",
        read: Reader::Member(|stats| {
            count(stats.buckets.values().flat_map(|bucket| bucket.ops.values()).map(|op| op.count).sum())
        }),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "object_refused",
        name: "object refusals",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Of those, the operations answered with a refusal or a failure rather than \
               done, such as an object that is not there, a stale condition, or a stripe \
               refused Behind (runbook 21).",
        read: Reader::Member(|stats| {
            count(stats.buckets.values().flat_map(|bucket| bucket.ops.values()).map(|op| op.refused).sum())
        }),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "object_mean_ms",
        name: "object op ms",
        group: "pools",
        unit: Unit::Millis,
        columns: &[],
        help: "The mean time an object operation took from its frame to its answer since the \
               member started, over every kind. A put's time includes its bytes arriving, so \
               large objects raise it on their own.",
        read: Reader::Member(|stats| {
            let mut total = shoal::shared::protocol::stats::BucketOpFigures::default();
            for op in stats.buckets.values().flat_map(|bucket| bucket.ops.values()) {
                total.absorb(op);
            }
            wait(total.mean_us().map(|micros| micros as f64 / 1000.0))
        }),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "stale_positions",
        name: "stale positions",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Stripe positions the missed records of the groups the member leads name stale: \
               what a rebuild has still to make current. It rises while a device or a node is \
               away and falls to zero once recovery catches up.",
        read: Reader::Member(|stats| pools(stats, |pool| pool.stale)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "moves_behind",
        name: "moves behind",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Placement groups the member's groups have still to move to their pool's target \
               after a device was added, drained or removed. Zero on every member once a pool \
               has settled.",
        read: Reader::Member(|stats| pools(stats, |pool| pool.behind)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "scrub_pending",
        name: "scrub pending",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Placement groups the member's light and deep scrubs have still to pass over, \
               counting a scrub an operator asked of a pool, a bucket, a device or a slice.",
        read: Reader::Member(|stats| {
            pools(stats, |pool| pool.scrub.light_pending + pool.scrub.deep_pending)
        }),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "scrub_findings",
        name: "scrub findings",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Chunks the member's scrubs found corrupt, unexplained, lost, or ahead of their \
               rows since it started. A corrupt chunk is set aside and rebuilt; one ahead of \
               its row is kept for an operator's ResolveStripe.",
        read: Reader::Member(|stats| {
            pools(stats, |pool| {
                pool.scrub.corrupt + pool.scrub.unexplained + pool.scrub.lost + pool.scrub.behind
            })
        }),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "reclaimed",
        name: "objects reclaimed",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Retired objects whose chunks and rows the member's reclaimers removed since it \
               started, once their grace passed. Deletes that never reach here are held by \
               a reader or a pool that cannot seal.",
        read: Reader::Member(|stats| pools(stats, |pool| pool.reclaim.objects)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    // the object work each member has in flight, and what it refused or gave up (F108)
    Metric {
        key: "objects_tasks",
        name: "object tasks",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Object operations running on the member's shards now, each from its arrival to its \
               answer. A shard runs 1,024 at most, and refuses one past that with `Shedding`.",
        read: Reader::Member(|stats| count(stats.objects.tasks)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_tasks_refused",
        name: "object tasks refused",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Object operations the member's shards refused since it started because each already \
               ran as many as it may. Logged at WARN, at most every ten seconds.",
        read: Reader::Member(|stats| count(stats.objects.tasks_refused)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_given_up",
        name: "puts given up",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Puts the member's shards gave up since it started after their stripes failed. Each \
               is retired and answered by name, so its client puts it again under a new identity. \
               Logged at WARN, at most every ten seconds.",
        read: Reader::Member(|stats| count(stats.objects.puts_given_up)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_links",
        name: "object lanes up",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Lanes to other nodes' slices that the member's object executors dialled and are up \
               now, one for each remote slice an executor sends to.",
        read: Reader::Member(|stats| count(stats.objects.links)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_waiting",
        name: "lane requests waiting",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Requests the member sent on its object lanes that are not answered yet. A count that \
               holds while `lane requests sent` stands still is a holder not answering.",
        read: Reader::Member(|stats| count(stats.objects.waiting)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_sent",
        name: "lane requests sent",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Requests the member sent on its object lanes since it started.",
        read: Reader::Member(|stats| count(stats.objects.sent)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_refused",
        name: "lane requests refused",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Requests the member's object lanes refused since it started: a lane that wrote nothing \
               to its holder for five seconds, or a request past its frame. Logged at WARN, at most \
               every ten seconds.",
        read: Reader::Member(|stats| count(stats.objects.refused)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_served_lanes",
        name: "lanes served",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Lanes the member serves now for other nodes' object executors.",
        read: Reader::Member(|stats| count(stats.objects.served_lanes)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_owed",
        name: "lane answers owed",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Answers the member's served lanes owe now: requests read and not yet written back. A \
               lane that owes 256 reads no more of its peer's requests until one is written, and \
               says so at WARN.",
        read: Reader::Member(|stats| count(stats.objects.owed)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_budget_used",
        name: "object budget used",
        group: "pools",
        unit: Unit::Bytes,
        columns: &[],
        help: "Bytes drawn now from the member's object budgets, which `object_memory` carves out of \
               its memory: stages in flight, reads' buffers and streams' windows.",
        read: Reader::Member(|stats| count(stats.objects.budget_used)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_budget_shed",
        name: "object budget shed",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Draws the member's object budgets shed since it started, each one that found no room \
               within a quarter second; its request is refused and its sender tries again. Logged \
               at WARN, at most every ten seconds.",
        read: Reader::Member(|stats| count(stats.objects.budget_shed)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_slice_requests",
        name: "slice requests",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Foreground requests in flight on the member's slices now: the reads, stages and \
               writes its devices serve.",
        read: Reader::Member(|stats| count(stats.objects.foreground)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_staged",
        name: "staged bytes",
        group: "pools",
        unit: Unit::Bytes,
        columns: &[],
        help: "Bytes staged on the member's slices and not yet applied: writes in place waiting for \
               their commits.",
        read: Reader::Member(|stats| count(stats.objects.staged_bytes)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
    Metric {
        key: "objects_applying",
        name: "applies",
        group: "pools",
        unit: Unit::Count,
        columns: &[],
        help: "Applies in flight on the member's slices now.",
        read: Reader::Member(|stats| count(stats.objects.applying)),
        under_load: Expect::Quiet(NO_OBJECTS),
    },
];

/// Every word the figures use that is not a metric, with what it means
pub const TERMS: &[Term] = &[
    Term {
        name: "the totals",
        section: "home",
        columns: &[],
        help: "The line over the home tab's charts sums the current members: queries, reads, \
               writes and errors answered per second, read and write bytes per second, the \
               slowest member's p99, the members' resident memory, and their rows in memory \
               against their budgets together.",
    },
    Term {
        name: "get/s ins/s upd/s del/s ex/s err/s",
        section: "home",
        columns: &[],
        help: "The home tab's table: each member's answers per second by kind, counted where \
               the client connected. The cluster row sums them.",
    },
    Term {
        name: "read/s write/s",
        section: "home",
        columns: &[],
        help: "The home tab's table: the read and write bytes per second of the queries tab. \
               Read is answer bytes of gets and exists; write is intent bytes through the \
               groups the member leads, which sum to the cluster's.",
    },
    Term {
        name: "p50 p99",
        section: "home",
        columns: &[],
        help: "The home tab's table: each member's median and 99th percentile answer time in \
               milliseconds, every kind but failures. The cluster row gives the slowest \
               member's. A dash where too few queries were timed.",
    },
    Term {
        name: "rows/budget",
        section: "home",
        columns: &[],
        help: "The home tab's table: the rows the member holds in memory against its eviction \
               budget. Resident beside it is the process's whole memory.",
    },
    Term {
        name: "member",
        section: "figures",
        columns: &["member"],
        help: "The member's name: the hostname its figures carry, else the name the \
               deployment gave it, else the first eight characters of its node id. A name two \
               members share is written name(id).",
    },
    Term {
        name: "state",
        section: "figures",
        columns: &["state"],
        help: "The one word to read first: up, down, joining, leaving or removing. (m) means \
               an operator suspended the grace after which a down member is removed \
               (maintenance).",
    },
    Term {
        name: "age",
        section: "figures",
        columns: &["age"],
        help: "How long ago the answering node heard the member's figures. A member sends \
               them about every two seconds. The age is marked ! when the figures are stale, \
               three of their intervals old; a stale member's rates are not printed and not \
               charted.",
    },
    Term {
        name: "hosted and led",
        section: "figures",
        columns: &[],
        help: "Most figures are counted twice: over every copy the member hosts, and over \
               the copies whose group it leads. Every row has exactly one leader, so the led \
               figures summed over the members count it once, while the hosted ones count it \
               once per replica. A pair such as groups/led is hosted/led.",
    },
    Term {
        name: "rate windows",
        section: "figures",
        columns: &[],
        help: "Every rate is a trailing average over roughly ten seconds, a minute and five \
               minutes (10s/1m/5m). --basic prints all three. The chart samples the ten \
               second one on every poll, so its history is the chart itself.",
    },
    Term {
        name: "local view",
        section: "figures",
        columns: &[],
        help: "Only the control leader holds every member's figures. A node that is not the \
               leader answers its own and names the leader, which is dialed and asked \
               instead. When that fails the header says why, and the other members show no \
               figures.",
    },
    Term {
        name: "applied/s",
        section: "tables",
        columns: &["applied/s"],
        help: "Each member's rates over every copy it hosts, 10s/1m/5m: rows inserted, updated \
               and deleted, the intent bytes of all three, and snapshot bytes streamed out.",
    },
    Term {
        name: "memory",
        section: "tables",
        columns: &["memory"],
        help: "Each member's rows against its eviction budget, the indexes held beside them \
               that no budget counts, and the process's resident memory.",
    },
    Term {
        name: "storage",
        section: "tables",
        columns: &["storage"],
        help: "Each member's log syncs, compaction backlog, apply lag, writes in flight, and \
               how its shards share the work: what tells a slow node's cause apart.",
    },
    Term {
        name: "sizes <4K..>1M %",
        section: "tables",
        columns: &["sizes <4K..>1M %"],
        help: "The share of the interval's log syncs by batch size, in percent: under 4 KiB, \
               16 KiB, 64 KiB, 256 KiB and 1 MiB, and the rest. A group commit that settles on \
               small batches fills the first buckets.",
    },
    Term {
        name: "led by shard",
        section: "tables",
        columns: &["led by shard"],
        help: "How many groups each shard leads, in shard order. A leader works on its \
               shard's core, so leads bunched on a few shards pace the node however evenly its \
               share is counted.",
    },
    Term {
        name: "busiest groups",
        section: "tables",
        columns: &["busiest groups", "table", "led by", "writes/s", "bytes/s"],
        help: "The groups the members lead that wrote the most over the last interval: the \
               group, the table it serves, the member leading it, and its rows and intent \
               bytes per second. Every member applies every write, so only a leader's own \
               groups say where the work is.",
    },
    Term {
        name: "table",
        section: "tables",
        columns: &[
            "table",
            "partitions",
            "archived",
            "chained",
            "insert/s",
            "update/s",
            "delete/s",
        ],
        help: "Each table summed over the members through its leaders, so a row counts once, \
               with its write rates 10s/1m/5m. Printed when there is more than one table or \
               --table names one. chained is over every copy.",
    },
    Term {
        name: "moved",
        section: "plans",
        columns: &[],
        help: "A plan's steps whose move is done, out of all its steps. moving, pending and \
               failed count the rest: running, not issued yet, and failed.",
    },
    Term {
        name: "bytes",
        section: "plans",
        columns: &[],
        help: "The planned bytes of the steps that moved, out of the bytes every step held \
               when planned. streamed is the snapshot bytes the moves actually sent.",
    },
    Term {
        name: "elapsed and /step",
        section: "plans",
        columns: &[],
        help: "How long the plan has run since its first move started, and how long a \
               finished step took on average. Both use the group leaders' clocks.",
    },
    Term {
        name: "avg and now",
        section: "plans",
        columns: &[],
        help: "avg is the planned bytes moved per second of the plan's elapsed time. now is \
               what the members the running steps move from are streaming, over a minute.",
    },
    Term {
        name: "eta",
        section: "plans",
        columns: &[],
        help: "The larger of two estimates: the bytes left at the current rate, and the steps \
               left at the mean step time. Every step waits out its source's retire_after, so \
               a plan of small sets is paced by steps, not bytes.",
    },
    Term {
        name: "blocked",
        section: "plans",
        columns: &[],
        help: "Why the plan cannot go on, such as no member with room for a step.",
    },
];

/// The indexes into [`METRICS`] of one group's metrics, in the order they are listed
///
/// # Arguments
///
/// * `group` - The group, one of [`GROUPS`]
#[must_use]
pub fn in_group(group: &str) -> Vec<usize> {
    METRICS
        .iter()
        .enumerate()
        .filter(|(_, metric)| metric.group == group)
        .map(|(index, _)| index)
        .collect()
}

/// The index of a metric by its key
///
/// # Arguments
///
/// * `key` - The metric's key
#[must_use]
pub fn index_of(key: &str) -> Option<usize> {
    METRICS.iter().position(|metric| metric.key == key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::stats::{
        APPLIED_COLUMNS, COMPACT_COLUMNS, HOT_COLUMNS, MEMBER_COLUMNS, MEMORY_COLUMNS,
        STORAGE_COLUMNS, TABLE_COLUMNS, TABLE_TITLES,
    };
    use std::collections::HashSet;

    /// Every metric has a key of its own, a known group and help, and every column `--basic`
    /// prints is explained by a metric or a term
    #[test]
    fn every_metric_and_column_has_help() {
        // keys are unique, since a selection is kept by them
        let keys: HashSet<&str> = METRICS.iter().map(|metric| metric.key).collect();
        assert_eq!(keys.len(), METRICS.len());
        // every metric is listed under a group the view draws, and says what it means
        let groups: HashSet<&str> = GROUPS.iter().map(|(group, _)| *group).collect();
        for metric in METRICS {
            assert!(groups.contains(metric.group), "{} has no group", metric.key);
            assert!(metric.help.len() > 20, "{} has no help", metric.key);
        }
        // every group has at least one metric, so no heading is drawn empty
        for (group, _) in GROUPS {
            assert!(METRICS.iter().any(|metric| metric.group == group), "{group} is empty");
        }
        // every term sits in a section the help page draws
        let sections: HashSet<&str> = TERM_SECTIONS.iter().map(|(section, _)| *section).collect();
        for term in TERMS {
            assert!(sections.contains(term.section), "{} has no section", term.name);
            assert!(term.help.len() > 20, "{} has no help", term.name);
        }
        // every column and title of every table is explained somewhere
        let explained: HashSet<&str> = METRICS
            .iter()
            .flat_map(|metric| metric.columns.iter().copied())
            .chain(TERMS.iter().flat_map(|term| term.columns.iter().copied()))
            .collect();
        let printed = MEMBER_COLUMNS
            .iter()
            .chain(APPLIED_COLUMNS.iter())
            .chain(MEMORY_COLUMNS.iter())
            .chain(STORAGE_COLUMNS.iter())
            .chain(HOT_COLUMNS.iter())
            .chain(TABLE_COLUMNS.iter())
            .chain(COMPACT_COLUMNS.iter())
            .chain(TABLE_TITLES.iter());
        for column in printed {
            assert!(explained.contains(column), "the column {column} has no help");
        }
        // every metric is in exactly one group's tab, in the catalog's order
        let mut tabbed: Vec<usize> = GROUPS.iter().flat_map(|(group, _)| in_group(group)).collect();
        tabbed.sort_unstable();
        assert_eq!(tabbed, (0..METRICS.len()).collect::<Vec<_>>());
        assert_eq!(in_group("streams").len(), 2);
        assert_eq!(in_group("queries").len(), 17);
        assert!(in_group("nothing").is_empty());
        // every chart the home tab draws is a metric, and none is drawn twice
        let home: HashSet<&str> = HOME.iter().copied().collect();
        assert_eq!(home.len(), HOME.len());
        for key in HOME {
            assert!(index_of(key).is_some(), "the home tab names {key}, which is no metric");
        }
        // a kind of query is read for every kind, in the order the figures list them
        let view: ClusterStatsView = shoal::serde_json::from_value(shoal::serde_json::json!({
            "source": "leader", "answered_by": "aaaaaaaa-1111-1111-1111-111111111111"
        }))
        .expect("an empty answer decodes");
        let Reader::Kinds(read) = METRICS[index_of("ops_by_kind").expect("the kinds")].read else {
            panic!("ops by kind is read by kind");
        };
        let kinds: Vec<&str> = read(&view).iter().map(|(kind, _)| *kind).collect();
        assert_eq!(kinds, QUERY_OPS);
        // with nobody answering, every kind reads zero and no wait is known
        assert!(read(&view).iter().all(|(_, value)| *value == 0.0));
        let Reader::Kinds(waits) = METRICS[index_of("p99_by_kind").expect("the waits")].read else {
            panic!("p99 by kind is read by kind");
        };
        assert!(waits(&view).iter().all(|(_, value)| value.is_nan()));
        // and a key finds its metric
        assert_eq!(index_of("applied").map(|index| METRICS[index].name), Some("applied writes/s"));
        assert_eq!(index_of("nothing"), None);
    }

    /// Every unit writes its values the way the tables do
    #[test]
    fn units_write_values_as_the_tables_do() {
        assert_eq!(Unit::PerSec.format(12_500.0), "12.5k");
        assert_eq!(Unit::BytesPerSec.format(2048.0), "2.0KiB/s");
        assert_eq!(Unit::Bytes.format(1024.0 * 1024.0), "1.0MiB");
        assert_eq!(Unit::Millis.format(1.5), "1.50ms");
        assert_eq!(Unit::Count.format(3.0), "3");
        assert_eq!(Unit::Count.format(12_500.0), "12.5k");
        assert_eq!(Unit::Ratio.format(2.26), "2.3");
        // a negative reading is never written as one
        assert_eq!(Unit::Bytes.format(-5.0), "0B");
    }
}
