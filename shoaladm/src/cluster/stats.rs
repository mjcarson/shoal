//! A cluster's figures as `shoaladm stats` and the cluster tab show them
//!
//! One `Stats` admin read answers every member's standing, tablets, partitions, bytes and
//! trailing write rates, and every plan's progress ([F52](../../../docs/src/features/cluster-stats.md)).
//! Only the control leader holds every member's figures; any other node answers its own and
//! names the leader's client address, so [`leader_stats`] asks there when the node it reached
//! is not the leader, and keeps that client for the next poll.
//!
//! Since [F64](../../../docs/src/features/stats-tui.md) a member is named by the hostname its
//! figures carry, then by the name the deployment gave it, and by its id only when neither is
//! known; a name two members share is written with each one's id beside it. `shoaladm stats`
//! draws the figures over time in a full screen view ([`tui`]) unless asked for lines.
//!
//! Nothing here draws: the model renders itself to lines, so every decision is testable
//! without a terminal.

pub mod bench;
pub mod history;
pub mod metrics;
pub mod screen;
pub mod tui;
pub mod view;

use shoal::Shoal;
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, AdminResponse};
use shoal::shared::protocol::stats::{
    ClusterStatsView, MemberStats, NodeStats, PlanProgress, Rates, TableStats,
};
use shoal::shared::traits::QuerySupport;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use uuid::Uuid;

use super::model::bytes;

/// How many of the cluster's busiest led groups the view shows
const HOT_GROUPS_SHOWN: usize = 10;

/// How many finished plans the full view lists under the open ones
const DONE_PLANS_SHOWN: usize = 3;

/// The narrowest the member column is drawn, which an eight character id and its padding fit
const MEMBER_WIDTH: usize = 12;

/// The member table's columns after the member, as `--basic` heads them
pub const MEMBER_COLUMNS: [&str; 7] = [
    "state",
    "age",
    "groups/led",
    "tablets/led",
    "partitions/led",
    "archived",
    "free",
];

/// The applied rates table's columns after the member
pub const APPLIED_COLUMNS: [&str; 5] = ["insert", "update", "delete", "bytes in", "stream out"];

/// The memory table's columns after the member
pub const MEMORY_COLUMNS: [&str; 7] = [
    "rows",
    "budget",
    "archive maps",
    "table maps",
    "wal index",
    "lru",
    "resident",
];

/// The storage pipeline table's columns after the member
pub const STORAGE_COLUMNS: [&str; 11] = [
    "syncs/s",
    "wal/s",
    "sync ms",
    "per sync",
    "sizes <4K..>1M %",
    "segments",
    "compacting",
    "apply lag",
    "pending",
    "shard writes/s",
    "led by shard",
];

/// The busiest groups table's columns after the group
pub const HOT_COLUMNS: [&str; 4] = ["table", "led by", "writes/s", "bytes/s"];

/// The table summary's columns after the table
pub const TABLE_COLUMNS: [&str; 6] = [
    "partitions",
    "archived",
    "chained",
    "insert/s",
    "update/s",
    "delete/s",
];

/// The cluster tab's member table's columns after the member
pub const COMPACT_COLUMNS: [&str; 9] = [
    "state",
    "age",
    "partitions/led",
    "archived",
    "ins/s",
    "upd/s",
    "del/s",
    "in B/s",
    "stream/s",
];

/// The words each table's first column is headed by
pub const TABLE_TITLES: [&str; 6] = [
    "member",
    "applied/s",
    "memory",
    "storage",
    "busiest groups",
    "table",
];

/// A `Stats` answer, what the client could not get, and what each member is called
#[derive(Debug, Clone, PartialEq)]
pub struct StatsModel {
    /// The answer
    pub view: ClusterStatsView,
    /// Why the answer holds only the answering node's figures, if it does
    pub note: Option<String>,
    /// What each member is called in every table, resolved once per answer
    pub labels: BTreeMap<NodeId, String>,
    /// The names the deployment gave its nodes, for a member whose figures carry no hostname
    names: BTreeMap<NodeId, String>,
}

impl StatsModel {
    /// A model of an answer, naming each member by its hostname or its id
    ///
    /// # Arguments
    ///
    /// * `view` - The answer
    /// * `note` - Why it holds only the answering node's figures, if it does
    #[must_use]
    pub fn new(view: ClusterStatsView, note: Option<String>) -> Self {
        // no deployment names yet, so a member without a hostname is named by its id
        let names = BTreeMap::new();
        let labels = member_labels(&view, &names);
        StatsModel {
            view,
            note,
            labels,
            names,
        }
    }

    /// This model with the deployment's names for a member whose figures carry no hostname
    ///
    /// # Arguments
    ///
    /// * `names` - The name the deployment gave each node, by its id
    #[must_use]
    pub fn with_names(mut self, names: &BTreeMap<NodeId, String>) -> Self {
        // the labels are resolved again with the names under the hostnames
        self.names = names.clone();
        self.labels = member_labels(&self.view, &self.names);
        self
    }

    /// What a node is called: its label if it is a member, its deployment name, or its id
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    #[must_use]
    pub fn label(&self, node: &NodeId) -> String {
        self.labels
            .get(node)
            .or_else(|| self.names.get(node))
            .cloned()
            .unwrap_or_else(|| short(&node.0.to_string()))
    }

    /// How wide the member column is drawn: the longest label, and never under the id's width
    #[must_use]
    pub fn label_width(&self) -> usize {
        self.labels
            .values()
            .map(|label| label.chars().count())
            .max()
            .unwrap_or(0)
            .max(MEMBER_WIDTH)
    }

    /// Every figure as the lines `shoaladm stats --basic` prints
    #[must_use]
    pub fn render_lines(&self) -> Vec<String> {
        let mut lines = self.header_lines();
        // the member column fits the longest name, so every table lines up under it
        let w = self.label_width();
        // the cluster as a whole, counted once per row through each copy's leader
        let total = self.view.cluster_total();
        lines.push(format!(
            "cluster writes/s (10s/1m/5m): insert {}  update {}  delete {}",
            rates(&total.led.inserts),
            rates(&total.led.updates),
            rates(&total.led.deletes),
        ));
        lines.push(format!(
            "cluster bytes/s  (10s/1m/5m): insert {}  update {}  delete {}",
            byte_rates(&total.led.insert_bytes),
            byte_rates(&total.led.update_bytes),
            byte_rates(&total.led.delete_bytes),
        ));
        lines.push(format!(
            "cluster holds {} partitions in {} archived (once per row; {} and {} over every copy)",
            total.partitions_led,
            bytes(total.bytes_led),
            total.partitions,
            bytes(total.bytes),
        ));
        lines.push(String::new());
        // every member: its standing and what it holds
        let c = MEMBER_COLUMNS;
        lines.push(format!(
            "{:<w$} {:<9} {:>5} {:>11} {:>13} {:>19} {:>10} {:>10}",
            TABLE_TITLES[0], c[0], c[1], c[2], c[3], c[4], c[5], c[6]
        ));
        for member in &self.view.members {
            let stats = member.stats.as_ref();
            let pair = |figure: fn(&TableStats) -> u64, led: fn(&TableStats) -> u64| {
                stats.map_or("-".to_string(), |stats| {
                    format!("{}/{}", figure(&stats.total), led(&stats.total))
                })
            };
            lines.push(format!(
                "{:<w$} {:<9} {:>5} {:>11} {:>13} {:>19} {:>10} {:>10}",
                self.label(&member.node),
                state(member),
                age(member),
                pair(|t| t.groups, |t| t.groups_led),
                pair(|t| t.tablets, |t| t.tablets_led),
                pair(|t| t.partitions, |t| t.partitions_led),
                stats.map_or("-".to_string(), |stats| bytes(stats.total.bytes)),
                stats.map_or("-".to_string(), |stats| bytes(stats.free_bytes)),
            ));
        }
        lines.push(String::new());
        // every member: what it applies, over every copy it hosts
        let c = APPLIED_COLUMNS;
        lines.push(format!(
            "{:<w$} {:>22} {:>22} {:>22} {:>28} {:>28}",
            TABLE_TITLES[1], c[0], c[1], c[2], c[3], c[4]
        ));
        for member in &self.view.members {
            let Some(stats) = live(member) else {
                lines.push(format!("{:<w$} {}", self.label(&member.node), "-"));
                continue;
            };
            let applied = &stats.total.applied;
            let mut written = applied.insert_bytes;
            written.absorb(&applied.update_bytes);
            written.absorb(&applied.delete_bytes);
            lines.push(format!(
                "{:<w$} {:>22} {:>22} {:>22} {:>28} {:>28}",
                self.label(&member.node),
                rates(&applied.inserts),
                rates(&applied.updates),
                rates(&applied.deletes),
                byte_rates(&written),
                byte_rates(&stats.stream_sent),
            ));
        }
        // every member's memory: the rows against the eviction budget, and the whole process
        lines.push(String::new());
        let c = MEMORY_COLUMNS;
        lines.push(format!(
            "{:<w$} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12}",
            TABLE_TITLES[2], c[0], c[1], c[2], c[3], c[4], c[5], c[6]
        ));
        for member in &self.view.members {
            let Some(stats) = live(member) else {
                lines.push(format!("{:<w$} {}", self.label(&member.node), "-"));
                continue;
            };
            // the indexes are held beside the rows, and no budget counts them
            lines.push(format!(
                "{:<w$} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12}",
                self.label(&member.node),
                bytes(stats.memory_bytes),
                bytes(stats.memory_budget),
                bytes(stats.archive_map_bytes),
                bytes(stats.table_index_bytes),
                bytes(stats.wal_index_bytes),
                bytes(stats.lru_bytes),
                bytes(stats.resident_bytes),
            ));
        }
        // every member's storage pipeline: the WAL's syncs, the compactors' backlog, the copies
        // behind their logs and the proposals unanswered, which is what tells a slow node's
        // cause apart (O64)
        lines.push(String::new());
        let c = STORAGE_COLUMNS;
        lines.push(format!(
            "{:<w$} {:>10} {:>12} {:>9} {:>8} {:>22} {:>9} {:>11} {:>10} {:>12} {:>18} {:>14}",
            TABLE_TITLES[3], c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7], c[8], c[9], c[10]
        ));
        for member in &self.view.members {
            let Some(stats) = live(member) else {
                lines.push(format!("{:<w$} {}", self.label(&member.node), "-"));
                continue;
            };
            // the busiest shard against the quietest, which a node's one busy core shows as
            let spread = shard_spread(stats);
            // the groups each shard leads, in shard order
            let led = stats
                .shard_groups_led
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            // the share of the interval's syncs in each size bucket, in percent
            let sizes = if stats.wal_sync_sizes.is_empty() {
                "-".to_string()
            } else {
                stats
                    .wal_sync_sizes
                    .iter()
                    .map(|share| format!("{:.0}", share * 100.0))
                    .collect::<Vec<_>>()
                    .join("/")
            };
            lines.push(format!(
                "{:<w$} {:>10} {:>12} {:>9.2} {:>8.1} {:>22} {:>9} {:>11} {:>10} {:>12} {:>18} {:>14}",
                self.label(&member.node),
                rate(stats.wal_syncs_per_sec),
                byte_rate(stats.wal_bytes_per_sec),
                stats.wal_sync_ms,
                stats.wal_appends_per_sync,
                sizes,
                stats.wal_segments,
                stats.compacting_segments,
                stats.apply_lag,
                bytes(stats.pending_bytes),
                spread,
                led,
            ));
        }
        // the busiest groups each member leads, which is where the cluster's writes go
        let hot: Vec<(String, &shoal::shared::protocol::stats::GroupRate)> = self
            .view
            .members
            .iter()
            .filter_map(|member| live(member).map(|stats| (member, stats)))
            .flat_map(|(member, stats)| {
                let leader = self.label(&member.node);
                stats
                    .hot_groups
                    .iter()
                    .map(move |rate| (leader.clone(), rate))
            })
            .collect();
        if !hot.is_empty() {
            let mut hot = hot;
            hot.sort_by(|a, b| b.1.writes_per_sec.total_cmp(&a.1.writes_per_sec));
            lines.push(String::new());
            let c = HOT_COLUMNS;
            lines.push(format!(
                "{:<18} {:<20} {:<w$} {:>12} {:>12}",
                TABLE_TITLES[4], c[0], c[1], c[2], c[3]
            ));
            for (leader, busy) in hot.iter().take(HOT_GROUPS_SHOWN) {
                lines.push(format!(
                    "{:<18} {:<20} {:<w$} {:>12} {:>12}",
                    format!("{:016x}", busy.group),
                    busy.table,
                    leader,
                    rate(busy.writes_per_sec),
                    byte_rate(busy.bytes_per_sec),
                ));
            }
        }
        // the tables, summed over the members once per row, when there is more than one
        let tables = self.table_totals();
        if tables.len() > 1 || self.view.table.is_some() {
            lines.push(String::new());
            let c = TABLE_COLUMNS;
            lines.push(format!(
                "{:<20} {:>14} {:>10} {:>9} {:>22} {:>22} {:>22}",
                TABLE_TITLES[5], c[0], c[1], c[2], c[3], c[4], c[5]
            ));
            for table in &tables {
                // chained is over every copy: each member writes its own chains (F61)
                lines.push(format!(
                    "{:<20} {:>14} {:>10} {:>9} {:>22} {:>22} {:>22}",
                    table.table,
                    table.partitions_led,
                    bytes(table.bytes_led),
                    table.chained,
                    rates(&table.led.inserts),
                    rates(&table.led.updates),
                    rates(&table.led.deletes),
                ));
            }
        }
        // the plans, open ones first, then the last few done
        lines.push(String::new());
        lines.extend(self.plan_lines(DONE_PLANS_SHOWN));
        lines
    }

    /// The figures as the few lines the cluster tab adds under its model
    #[must_use]
    pub fn compact_lines(&self) -> Vec<String> {
        let mut lines = vec![String::new()];
        lines.extend(self.header_lines());
        // per member: its standing, its rows, and its write and stream rates over ten seconds
        let w = self.label_width();
        let c = COMPACT_COLUMNS;
        lines.push(format!(
            "{:<w$} {:<9} {:>5} {:>15} {:>10} {:>8} {:>8} {:>8} {:>10} {:>10}",
            TABLE_TITLES[0], c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7], c[8]
        ));
        for member in &self.view.members {
            let stats = live(member);
            let figure = |value: Option<String>| value.unwrap_or_else(|| "-".to_string());
            lines.push(format!(
                "{:<w$} {:<9} {:>5} {:>15} {:>10} {:>8} {:>8} {:>8} {:>10} {:>10}",
                self.label(&member.node),
                state(member),
                age(member),
                figure(member.stats.as_ref().map(|stats| {
                    format!("{}/{}", stats.total.partitions, stats.total.partitions_led)
                })),
                figure(member.stats.as_ref().map(|stats| bytes(stats.total.bytes))),
                figure(stats.map(|stats| rate(stats.total.applied.inserts.r10s))),
                figure(stats.map(|stats| rate(stats.total.applied.updates.r10s))),
                figure(stats.map(|stats| rate(stats.total.applied.deletes.r10s))),
                figure(stats.map(|stats| {
                    let applied = &stats.total.applied;
                    byte_rate(
                        applied.insert_bytes.r10s
                            + applied.update_bytes.r10s
                            + applied.delete_bytes.r10s,
                    )
                })),
                figure(stats.map(|stats| byte_rate(stats.stream_sent.r10s))),
            ));
        }
        // and only the open plans, which is what an operator watching a rebalance wants
        let open = self.plan_lines(0);
        if self.view.plans.iter().any(|plan| plan.phase != "done") {
            lines.extend(open);
        }
        lines
    }

    /// The line saying who answered and whose figures these are
    fn header_lines(&self) -> Vec<String> {
        let view = &self.view;
        let mut line = format!(
            "stats from {} at version {}",
            self.label(&view.answered_by),
            view.version
        );
        if let Some(table) = &view.table {
            line.push_str(&format!(", table {table}"));
        }
        let mut lines = vec![line];
        // a view from a follower holds its own figures only, and says where the rest are
        if !view.is_leader_view() {
            let leader = match (&view.leader, &view.leader_client) {
                (Some(leader), Some(client)) => format!("{} at {client}", self.label(leader)),
                (Some(leader), None) => self.label(leader),
                _ => "unknown".to_string(),
            };
            lines.push(format!(
                "local view: only this node's figures; the leader {leader} holds every member's"
            ));
        }
        if let Some(note) = &self.note {
            lines.push(format!("({note})"));
        }
        lines
    }

    /// Every table's figures summed over the members, each row counted through its leader
    fn table_totals(&self) -> Vec<TableStats> {
        let mut tables: Vec<TableStats> = Vec::new();
        for stats in self.view.members.iter().filter_map(|member| member.stats.as_ref()) {
            for row in &stats.tables {
                match tables.iter_mut().find(|table| table.table == row.table) {
                    Some(table) => table.absorb(row),
                    None => tables.push(row.clone()),
                }
            }
        }
        tables.sort_by(|a, b| a.table.cmp(&b.table));
        tables
    }

    /// The open plans' lines, then up to some of the finished ones
    ///
    /// # Arguments
    ///
    /// * `done_shown` - How many finished plans to list after the open ones
    #[must_use]
    pub fn plan_lines(&self, done_shown: usize) -> Vec<String> {
        let (open, done): (Vec<&PlanProgress>, Vec<&PlanProgress>) = self
            .view
            .plans
            .iter()
            .partition(|plan| plan.phase != "done");
        let mut lines = Vec::new();
        if open.is_empty() {
            lines.push("no open plans".to_string());
        } else {
            lines.push("open plans".to_string());
            lines.extend(open.iter().map(|plan| format!("  {}", plan_line(plan))));
        }
        // the finished ones newest last, as the server orders them
        if done_shown > 0 && !done.is_empty() {
            lines.push("finished plans".to_string());
            let skip = done.len().saturating_sub(done_shown);
            lines.extend(done.iter().skip(skip).map(|plan| format!("  {}", plan_line(plan))));
        }
        lines
    }
}

/// What every member of an answer is called
///
/// Each member takes the hostname its figures carry, else the name the deployment gave its id,
/// else its short id. A name two or more members share tells none of them apart, so each of
/// those is written `name(id)` instead.
///
/// # Arguments
///
/// * `view` - The answer
/// * `names` - The name the deployment gave each node, by its id
#[must_use]
pub fn member_labels(
    view: &ClusterStatsView,
    names: &BTreeMap<NodeId, String>,
) -> BTreeMap<NodeId, String> {
    // each member's own name, from the most to the least specific source
    let mut labels: BTreeMap<NodeId, String> = view
        .members
        .iter()
        .map(|member| {
            let reported = member
                .stats
                .as_ref()
                .map(|stats| stats.hostname.trim())
                .filter(|hostname| !hostname.is_empty())
                .map(str::to_string);
            let deployed = names
                .get(&member.node)
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty());
            let label = reported
                .or(deployed)
                .unwrap_or_else(|| short(&member.node.0.to_string()));
            (member.node, label)
        })
        .collect();
    // how many members each name was given to
    let mut counts: HashMap<String, usize> = HashMap::new();
    for label in labels.values() {
        *counts.entry(label.clone()).or_default() += 1;
    }
    // a shared name takes each member's id beside it, so the rows can be told apart
    for (node, label) in &mut labels {
        if counts.get(label.as_str()).copied().unwrap_or(0) > 1 {
            *label = format!("{label}({})", short(&node.0.to_string()));
        }
    }
    labels
}

/// A member's busiest shard's writes against its quietest's, as `quietest..busiest`
///
/// # Arguments
///
/// * `stats` - The member's figures
fn shard_spread(stats: &NodeStats) -> String {
    // a node that reported no shards has no spread to show
    if stats.shard_writes_per_sec.is_empty() {
        return "-".to_string();
    }
    let busiest = stats.shard_writes_per_sec.iter().copied().fold(0.0, f64::max);
    let quietest = stats
        .shard_writes_per_sec
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    format!("{}..{}", rate(quietest), rate(busiest))
}

/// One plan's progress as one line
///
/// # Arguments
///
/// * `plan` - The plan
#[must_use]
pub fn plan_line(plan: &PlanProgress) -> String {
    // what it is and how many of its steps are through
    let mut line = format!(
        "{} {} {} {}/{} moved",
        short(&plan.op.to_string()),
        plan.kind,
        plan.phase,
        plan.moved,
        plan.steps_total
    );
    if plan.moving + plan.pending + plan.failed > 0 {
        line.push_str(&format!(
            " ({} moving, {} pending, {} failed)",
            plan.moving, plan.pending, plan.failed
        ));
    }
    // its bytes, its time and its pace
    line.push_str(&format!(
        "  {} of {}",
        bytes(plan.bytes_moved),
        bytes(plan.bytes_planned)
    ));
    if plan.bytes_streamed > 0 {
        line.push_str(&format!(" (streamed {})", bytes(plan.bytes_streamed)));
    }
    if let Some(elapsed) = plan.elapsed_ms {
        line.push_str(&format!("  elapsed {}", duration(elapsed)));
    }
    if let Some(mean) = plan.mean_step_ms {
        line.push_str(&format!("  {}/step", duration(mean)));
    }
    if let Some(avg) = plan.throughput_avg_bps {
        line.push_str(&format!("  avg {}", byte_rate(avg)));
    }
    if let Some(now) = plan.throughput_now_bps {
        line.push_str(&format!("  now {}", byte_rate(now)));
    }
    if let Some(eta) = plan.eta_ms {
        line.push_str(&format!("  eta {}", duration(eta)));
    }
    if let Some(outcome) = &plan.outcome {
        line.push_str(&format!("  {outcome}"));
    }
    if let Some(blocked) = &plan.blocked {
        line.push_str(&format!(" - blocked: {blocked}"));
    }
    line
}

/// A member's figures, if they are current enough for their rates to be read
///
/// # Arguments
///
/// * `member` - The member
#[must_use]
pub fn live(member: &MemberStats) -> Option<&NodeStats> {
    member.stats.as_ref().filter(|_| !member.stale)
}

/// A member's state, with maintenance said
///
/// # Arguments
///
/// * `member` - The member
#[must_use]
pub fn state(member: &MemberStats) -> String {
    if member.maintenance {
        format!("{} (m)", member.state)
    } else {
        member.state.clone()
    }
}

/// How old a member's figures are, or a dash when none are held
///
/// # Arguments
///
/// * `member` - The member
#[must_use]
pub fn age(member: &MemberStats) -> String {
    match member.report_age_ms {
        Some(ms) if member.stale => format!("{}s!", ms / 1000),
        Some(ms) => format!("{:.1}s", ms as f64 / 1000.0),
        None => "-".to_string(),
    }
}

/// An id's first eight characters, which is how the tab names a node or an operation
///
/// # Arguments
///
/// * `id` - The id
#[must_use]
pub fn short(id: &str) -> String {
    id.chars().take(8).collect()
}

/// A rate per second as a short figure
///
/// # Arguments
///
/// * `value` - The rate
#[must_use]
pub fn rate(value: f64) -> String {
    // thousands, millions and billions past a thousand, a decimal below ten
    const UNITS: [(f64, &str); 3] = [(1e9, "G"), (1e6, "M"), (1e3, "k")];
    for (scale, unit) in UNITS {
        if value >= scale {
            return format!("{:.1}{unit}", value / scale);
        }
    }
    if value >= 10.0 || value == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value:.1}")
    }
}

/// A byte rate per second as a short figure
///
/// # Arguments
///
/// * `value` - The rate
#[must_use]
pub fn byte_rate(value: f64) -> String {
    format!("{}/s", bytes(value.max(0.0) as u64))
}

/// Three windows of a rate as `10s/1m/5m`
///
/// # Arguments
///
/// * `rates` - The windows
fn rates(rates: &Rates) -> String {
    format!("{}/{}/{}", rate(rates.r10s), rate(rates.r1m), rate(rates.r5m))
}

/// Three windows of a byte rate as `10s/1m/5m`
///
/// # Arguments
///
/// * `rates` - The windows
fn byte_rates(rates: &Rates) -> String {
    format!(
        "{}/{}/{}",
        bytes(rates.r10s.max(0.0) as u64),
        bytes(rates.r1m.max(0.0) as u64),
        bytes(rates.r5m.max(0.0) as u64)
    )
}

/// Milliseconds as a short duration
///
/// # Arguments
///
/// * `ms` - The milliseconds
#[must_use]
pub fn duration(ms: u64) -> String {
    // seconds under a minute, minutes and seconds under an hour, hours and minutes past it
    let secs = ms / 1000;
    if secs < 60 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else if secs < 3600 {
        format!("{}m{:02}s", secs / 60, secs % 60)
    } else {
        format!("{}h{:02}m", secs / 3600, (secs % 3600) / 60)
    }
}

/// Read a node's `Stats` answer
///
/// # Arguments
///
/// * `shoal` - The client to ask through
/// * `table` - The table to narrow the figures to, if one
///
/// # Errors
///
/// When the read fails or is refused, as the text to show.
pub async fn read_stats<S>(
    shoal: &Arc<Shoal<S>>,
    table: Option<&str>,
) -> Result<ClusterStatsView, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    // one read, answered as the json the node built for it
    let response = shoal
        .admin(&stats_request(table))
        .await
        .map_err(|error| format!("stats: {error:?}"))?;
    decode_stats(response)
}

/// The admin request a `Stats` read is sent as
///
/// # Arguments
///
/// * `table` - The table to narrow the figures to, if one
fn stats_request(table: Option<&str>) -> AdminRequest {
    AdminRequest {
        op: Uuid::new_v4(),
        expected_version: 0,
        kind: AdminKind::Stats {
            table: table.map(str::to_string),
        },
    }
}

/// The view a node's answer to a `Stats` read holds
///
/// # Arguments
///
/// * `response` - The answer
///
/// # Errors
///
/// When the read was refused or its answer is no view, as the text to show.
fn decode_stats(response: AdminResponse) -> Result<ClusterStatsView, String> {
    match response.outcome {
        Ok(AdminOutcome::Read(value)) => shoal::serde_json::from_value(value)
            .map_err(|error| format!("stats answered a frame this build cannot read: {error}")),
        Ok(other) => Err(format!("stats answered {other:?}")),
        Err(error) => Err(format!("stats: {} ({:?})", error.msg, error.code())),
    }
}

/// Read the leader's `Stats` answer over the connections a client keeps to each node
///
/// The node the client reached is asked first, and the leader it names after it if it does not lead. Those connections
/// prove and encrypt what the client's own do, so nothing has to be known of how it signed in, which a client dialed
/// for the leader alone would need ([Resolved #562](../../../docs/src/appendix/resolved/cluster-tab-leader-signed-in.md)).
/// If the leader cannot be asked the answer is the reached node's own, with a note saying why.
///
/// # Arguments
///
/// * `shoal` - The client to read through, which routes by the topology
///
/// # Errors
///
/// When the node the client reached cannot be read at all.
pub async fn routed_stats<S>(shoal: &Arc<Shoal<S>>) -> Result<StatsModel, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    // the node reached may be the leader
    let view = read_stats(shoal, None).await?;
    if view.is_leader_view() {
        return Ok(StatsModel::new(view, None));
    }
    let Some(leader) = view.leader else {
        return Ok(StatsModel::new(view, Some("no leader is known".to_string())));
    };
    // and if not, the leader is asked by its id
    let answer = match shoal.admin_on(leader, &stats_request(None)).await {
        Ok(response) => decode_stats(response),
        Err(error) => Err(format!("{error:?}")),
    };
    Ok(match answer {
        Ok(whole) if whole.is_leader_view() => StatsModel::new(whole, None),
        Ok(_) => {
            let note = format!("{} no longer leads; asking again next poll", short(&leader.0.to_string()));
            StatsModel::new(view, Some(note))
        }
        Err(error) => {
            let note = format!("the leader {} could not be read: {error}", short(&leader.0.to_string()));
            StatsModel::new(view, Some(note))
        }
    })
}

/// Read the `Stats` answer that holds every member's figures: the leader's
///
/// The node the client reached is asked first unless a leader's client from an earlier poll
/// still answers as the leader. A node that is not the leader names the leader's client
/// address, which is dialed and asked instead and kept for the next poll; if that fails the
/// answer is the node's own, with a note saying why.
///
/// # Arguments
///
/// * `shoal` - The client the operator reached the cluster through
/// * `table` - The table to narrow the figures to, if one
/// * `cache` - The leader's client from an earlier poll, by its address
/// * `dial` - How to reach a node at a client address
///
/// # Errors
///
/// When the node the client reached cannot be read at all.
pub async fn leader_stats<S, D, F>(
    shoal: &Arc<Shoal<S>>,
    table: Option<&str>,
    cache: &mut Option<(String, Arc<Shoal<S>>)>,
    dial: D,
) -> Result<StatsModel, String>
where
    S: QuerySupport + Send + Sync + 'static,
    D: FnOnce(String) -> F,
    F: Future<Output = Result<Arc<Shoal<S>>, String>>,
{
    // the leader from the last poll is asked first, and forgotten once it is not the leader
    if let Some((_, leader)) = cache.as_ref() {
        match read_stats(leader, table).await {
            Ok(view) if view.is_leader_view() => return Ok(StatsModel::new(view, None)),
            _ => *cache = None,
        }
    }
    // then the node the operator reached, which may be the leader
    let view = read_stats(shoal, table).await?;
    if view.is_leader_view() {
        return Ok(StatsModel::new(view, None));
    }
    // a follower names the leader's client address, which is asked instead
    let Some(addr) = view.leader_client.clone() else {
        return Ok(StatsModel::new(view, Some("no leader is known".to_string())));
    };
    let leader = match dial(addr.clone()).await {
        Ok(leader) => leader,
        Err(error) => {
            let note = format!("the leader at {addr} could not be reached: {error}");
            return Ok(StatsModel::new(view, Some(note)));
        }
    };
    match read_stats(&leader, table).await {
        Ok(leader_view) if leader_view.is_leader_view() => {
            *cache = Some((addr, leader));
            Ok(StatsModel::new(leader_view, None))
        }
        Ok(_) => Ok(StatsModel::new(
            view,
            Some(format!("{addr} no longer leads; asking again next poll")),
        )),
        Err(error) => Ok(StatsModel::new(
            view,
            Some(format!("the leader at {addr} could not be read: {error}")),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::serde_json::json;
    use shoal::shared::identity::NodeId;

    /// A server's frame for two members, one in maintenance with no figures, and a plan
    fn frame() -> shoal::serde_json::Value {
        let a = "11111111-1111-1111-1111-111111111111";
        let b = "22222222-2222-2222-2222-222222222222";
        json!({
            "source": "leader",
            "answered_by": a,
            "leader": a,
            "leader_client": "10.0.0.1:12000",
            "version": 31,
            "at_ms": 1000,
            "members": [
                {
                    "node": a, "client": "10.0.0.1:12000", "role": "voter", "health": "up",
                    "phase": "member", "state": "up", "report_age_ms": 400,
                    "stats": {
                        "node": a,
                        "tables": [
                            { "table": "Note", "partitions": 90, "partitions_led": 30,
                              "bytes": 9000, "bytes_led": 3000,
                              "led": { "inserts": { "r10s": 120.0, "r1m": 100.0, "r5m": 80.0 } } },
                            { "table": "Row", "partitions": 0, "groups": 3,
                              "led": { "inserts": { "r10s": 5.0 } } }
                        ],
                        "total": {
                            "groups": 6, "groups_led": 2, "tablets": 4096, "tablets_led": 1365,
                            "partitions": 90, "partitions_led": 30, "bytes": 9000,
                            "bytes_led": 3000,
                            "applied": { "inserts": { "r10s": 360.0, "r1m": 300.0, "r5m": 240.0 } },
                            "led": { "inserts": { "r10s": 125.0, "r1m": 100.0, "r5m": 80.0 } }
                        },
                        "stream_sent": { "r10s": 2048.0, "r1m": 1024.0 },
                        "free_bytes": 1073741824
                    }
                },
                {
                    "node": b, "client": "10.0.0.2:12000", "role": "voter", "health": "down",
                    "phase": "member", "state": "down", "maintenance": true,
                    "grace_remaining_ms": 60000
                }
            ],
            "plans": [
                { "op": "33333333-3333-3333-3333-333333333333", "kind": "rebalance",
                  "phase": "running", "steps_total": 4, "moving": 1, "moved": 2, "pending": 1,
                  "bytes_planned": 4096, "bytes_moved": 2048, "elapsed_ms": 125000,
                  "throughput_now_bps": 1024.0, "eta_ms": 61000 },
                { "op": "44444444-4444-4444-4444-444444444444", "kind": "decommission",
                  "phase": "done", "steps_total": 1, "moved": 1, "outcome": "completed" }
            ]
        })
    }

    /// The full view reads a server frame: the cluster's rows once, the members, the tables and
    /// the plans, open before finished
    #[test]
    fn the_stats_model_reads_a_server_frame() {
        // a frame as the leader writes it
        let view: ClusterStatsView =
            shoal::serde_json::from_value(frame()).expect("a server frame decodes");
        let model = StatsModel::new(view, None);
        let lines = model.render_lines();
        let text = lines.join("\n");
        // the cluster's writes through the leaders, and its partitions once per row
        assert!(text.contains("insert 125/100/80"), "{text}");
        assert!(text.contains("cluster holds 30 partitions"), "{text}");
        // the member with figures, and the one in maintenance without
        let row = |node: &str| {
            lines
                .iter()
                .find(|line| line.starts_with(node))
                .cloned()
                .unwrap_or_default()
        };
        let a = row("11111111");
        assert!(a.contains(" up "), "{text}");
        assert!(a.contains("90/30"), "{text}");
        assert!(a.contains("4096/1365"), "{text}");
        let b = row("22222222");
        assert!(b.contains("down (m)"), "{text}");
        // two tables are listed by name
        assert!(text.contains("Note"), "{text}");
        assert!(text.contains("Row"), "{text}");
        // the open plan before the finished one, with its pace and estimate
        let open = lines.iter().position(|line| line.contains("33333333")).expect("open");
        let done = lines.iter().position(|line| line.contains("44444444")).expect("done");
        assert!(open < done);
        assert!(lines[open].contains("2/4 moved (1 moving, 1 pending, 0 failed)"), "{text}");
        assert!(lines[open].contains("elapsed 2m05s"), "{text}");
        assert!(lines[open].contains("eta 1m01s"), "{text}");
        // the compact lines keep only the open plan
        let compact = model.compact_lines().join("\n");
        assert!(compact.contains("33333333"), "{compact}");
        assert!(!compact.contains("44444444"), "{compact}");
        assert!(compact.contains("360"), "{compact}");
    }

    /// A view from a follower says whose figures it holds, and an empty frame still draws
    #[test]
    fn a_local_view_says_so_and_an_empty_one_draws() {
        // a follower's answer naming the leader
        let node = NodeId(Uuid::new_v4());
        let leader = NodeId(Uuid::new_v4());
        let view: ClusterStatsView = shoal::serde_json::from_value(json!({
            "source": "local", "answered_by": node, "leader": leader,
            "leader_client": "10.0.0.9:12000"
        }))
        .expect("a bare frame decodes");
        let model = StatsModel::new(view, Some("the leader could not be reached".to_string()));
        let text = model.render_lines().join("\n");
        assert!(text.contains("local view"), "{text}");
        assert!(text.contains("10.0.0.9:12000"), "{text}");
        assert!(text.contains("could not be reached"), "{text}");
        assert!(text.contains("no open plans"), "{text}");
    }

    /// A frame of members, each with figures carrying the hostname given, or none
    ///
    /// # Arguments
    ///
    /// * `members` - Each member's id and the hostname its figures carry, if it has figures
    fn named_frame(members: &[(&str, Option<&str>)]) -> ClusterStatsView {
        let rows: Vec<shoal::serde_json::Value> = members
            .iter()
            .map(|(node, hostname)| match hostname {
                Some(hostname) => json!({
                    "node": node, "state": "up", "report_age_ms": 300,
                    "stats": { "node": node, "hostname": hostname }
                }),
                None => json!({ "node": node, "state": "down" }),
            })
            .collect();
        shoal::serde_json::from_value(json!({
            "source": "leader",
            "answered_by": members[0].0,
            "leader": members[0].0,
            "members": rows,
        }))
        .expect("a named frame decodes")
    }

    /// A member is named by its hostname, then by the deployment's name for it, then by its id;
    /// a shared name takes the id beside it, and the tables widen without changing shape
    #[test]
    fn members_are_named_by_hostname_then_record_then_id() {
        let a = "aaaaaaaa-1111-1111-1111-111111111111";
        let b = "bbbbbbbb-2222-2222-2222-222222222222";
        let c = "cccccccc-3333-3333-3333-333333333333";
        let node = |id: &str| NodeId(Uuid::parse_str(id).expect("an id"));
        // a reports its hostname, b reports nothing but the deployment named it, c is unknown
        let view = named_frame(&[(a, Some("hyperion")), (b, None), (c, None)]);
        let mut names = BTreeMap::new();
        names.insert(node(b), "titan".to_string());
        // the deployment's name for a is not used, since a names itself
        names.insert(node(a), "not-this".to_string());
        let model = StatsModel::new(view.clone(), None).with_names(&names);
        assert_eq!(model.label(&node(a)), "hyperion");
        assert_eq!(model.label(&node(b)), "titan");
        assert_eq!(model.label(&node(c)), "cccccccc");
        // the header names the answering node the same way
        let lines = model.render_lines();
        assert_eq!(lines[0], "stats from hyperion at version 0");
        // without the deployment's names, b falls back to its id
        let bare = StatsModel::new(view, None);
        assert_eq!(bare.label(&node(b)), "bbbbbbbb");
        // two members on one machine share its name, so each takes its id beside it
        let shared = StatsModel::new(named_frame(&[(a, Some("europa")), (b, Some("europa"))]), None);
        assert_eq!(shared.label(&node(a)), "europa(aaaaaaaa)");
        assert_eq!(shared.label(&node(b)), "europa(bbbbbbbb)");
        // and a record name that collides with a hostname is told apart the same way
        let mut clash = BTreeMap::new();
        clash.insert(node(b), "europa".to_string());
        let mixed = StatsModel::new(named_frame(&[(a, Some("europa")), (b, None)]), None)
            .with_names(&clash);
        assert_eq!(mixed.label(&node(b)), "europa(bbbbbbbb)");
        // a long name widens the member column and every row stays aligned under it
        let long = "a-rather-long-hostname.lab";
        let wide = StatsModel::new(named_frame(&[(a, Some(long)), (b, Some("titan"))]), None);
        let narrow = StatsModel::new(named_frame(&[(a, Some("x")), (b, Some("y"))]), None);
        assert_eq!(wide.label_width(), long.len());
        assert_eq!(narrow.label_width(), MEMBER_WIDTH);
        let wide_lines = wide.render_lines();
        let narrow_lines = narrow.render_lines();
        // the same lines in the same order, whatever the members are called
        assert_eq!(wide_lines.len(), narrow_lines.len());
        let header = wide_lines
            .iter()
            .find(|line| line.starts_with("member "))
            .expect("the member table");
        let row = wide_lines
            .iter()
            .find(|line| line.starts_with("titan "))
            .expect("titan's row");
        // the state column starts in the same place on the header and on a row
        assert_eq!(header.find("state"), Some(long.len() + 1), "{header}");
        assert_eq!(row.find("up"), Some(long.len() + 1), "{row}");
        // the cluster tab's lines take the names too
        let compact = wide.compact_lines().join("\n");
        assert!(compact.contains(long), "{compact}");
    }

    /// A node is only asked for the figures when its `Members` frame says it answers them,
    /// since a build from before F52 closes the connection on a kind it cannot decode
    #[test]
    fn stats_are_asked_only_of_a_node_that_answers_them() {
        use crate::cluster::ClusterModel;
        // a frame from before F52 carries no admin reads
        let empty = json!({});
        let older = ClusterModel::from_frames(
            &json!({ "cluster": "c", "members": [] }),
            &empty,
            &empty,
            &empty,
            &empty,
            &empty,
        );
        assert!(!older.answers("stats"));
        // one from F52 on lists the read
        let newer = ClusterModel::from_frames(
            &json!({ "cluster": "c", "members": [], "admin_reads": ["stats"] }),
            &empty,
            &empty,
            &empty,
            &empty,
            &empty,
        );
        assert!(newer.answers("stats"));
        // and the lines a poll read are drawn under the model
        let mut drawn = newer.clone();
        drawn.stats = vec!["stats from here".to_string()];
        assert_eq!(
            drawn.render_lines().last().map(String::as_str),
            Some("stats from here")
        );
    }

    /// The short figures read the way an operator expects
    #[test]
    fn figures_are_short() {
        // rates scale by thousands and keep a decimal under ten
        assert_eq!(rate(0.0), "0");
        assert_eq!(rate(2.5), "2.5");
        assert_eq!(rate(250.0), "250");
        assert_eq!(rate(12_500.0), "12.5k");
        assert_eq!(rate(3_000_000.0), "3.0M");
        // durations by their largest unit
        assert_eq!(duration(1_500), "1.5s");
        assert_eq!(duration(125_000), "2m05s");
        assert_eq!(duration(7_380_000), "2h03m");
        // byte rates by the binary units the tab uses
        assert_eq!(byte_rate(2048.0), "2.0KiB/s");
    }
}
