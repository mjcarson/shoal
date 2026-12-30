//! A node's trailing write and stream rates, and how far a plan has got
//!
//! Every shard reports cumulative counters per group ([`GroupReport::writes`]) and the node's
//! control thread holds the newest report of each. On every report tick the
//! [`NodeStatsTracker`] takes each group's change since the tick before, divides it by the time
//! between them, and feeds the rate to three exponentially weighted moving averages - ten
//! seconds, a minute and five minutes - per table, over every copy and over the copies the node
//! leads. An average of a sum is the sum of the averages, so doing this once over the node's
//! summed counters is the same as keeping one per shard and adding them up, at a fraction of the
//! cost; nothing on the shard's apply path does more than add to a `u64`
//! ([F52](../../../../docs/src/features/cluster-stats.md)).
//!
//! # Invariants
//!
//! **A counter going backwards is a reset, never a negative rate.** A shard that started again
//! reports counters from zero; the group's reading is taken as its whole change since the tick
//! before, which is what a fresh group's is too.
//!
//! **Nothing here is committed.** The rates live in the node's memory and ride its status
//! report; a control leader that changes loses nothing but the figures it held of the others,
//! which come back with their next reports.
//!
//! [`GroupReport::writes`]: crate::server::replication::GroupReport::writes

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::instrument;
use uuid::Uuid;

use super::migrate::MoveRecord;
use super::plan::{PlanRecord, StepState};
use crate::server::replication::{QueryCounters, ShardReplication};
use crate::server::shard::meter::{percentile, LATENCY_SAMPLE_EVERY, OPS};
use crate::shared::identity::{GroupId, NodeId};
use crate::shared::levels::LatencyLevel;
use crate::shared::protocol::stats::{
    query_op_index, CancelCounters, CancelStats, GroupRate, HopCounters, HopStats, LevelsFigures, NodeStats,
    OpStats, PlanProgress, QueryStats, Rates, ShardScanSteps, TableStats, WriteCounters, WriteRates,
    QUERY_OPS,
};
use crate::shared::responses::ResponseActionNames;

/// How many status reports in a row one carries the node's figures
///
/// At the default half second report interval, the leader hears a member's figures every two
/// seconds: soon enough for a ten second window to be read as current, and a quarter of the
/// bytes of sending them on every report.
pub const STATS_EVERY_REPORTS: u32 = 4;

/// How many of its figures' intervals a member may miss before its rates are read as stale
pub const STALE_AFTER_INTERVALS: u64 = 3;

/// How long a node that ticks only when read goes unread before its rates start again (F182)
const UNREAD_FOR: Duration = Duration::from_secs(30);

/// The time constants of the three windows, in seconds
const WINDOW_SECS: [f64; 3] = [10.0, 60.0, 300.0];

/// A rate below this is read as nothing, so a table nobody writes to decays out of the figures
const NEGLIGIBLE_RATE: f64 = 1e-6;

/// The time constant the latency percentiles are taken over, in seconds: the rates' shortest
/// window, so a p99 and a rate beside it describe the same stretch of time
const LATENCY_TAU_SECS: f64 = 10.0;

/// Milliseconds since the epoch, for a figure's timestamp and a plan's elapsed time
#[must_use]
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The name this node's machine gives itself, which the admin tools name the member by
///
/// Read with `gethostname` on every figures tick rather than once, so a host renamed while the
/// node runs is named by its new name from the next tick
/// ([F64](../../../../docs/src/features/stats-tui.md)). `None` when the call fails or the
/// name is empty, and the figures then carry none.
#[must_use]
pub fn hostname() -> Option<String> {
    // a buffer longer than any name the kernel holds (HOST_NAME_MAX is 64 on linux)
    let mut buf = [0u8; 256];
    // SAFETY: the pointer and length describe `buf`, which outlives the call
    let result = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if result != 0 {
        return None;
    }
    // the name ends at its NUL, or fills the buffer when the kernel truncated it
    let end = buf.iter().position(|byte| *byte == 0).unwrap_or(buf.len());
    let name = String::from_utf8_lossy(&buf[..end]).trim().to_string();
    // an empty name says nothing, so it is reported as none
    if name.is_empty() { None } else { Some(name) }
}

/// One exponentially weighted moving average of a rate
///
/// Debiased by the weight its samples have accumulated, so the average of the first sample is
/// that sample rather than a fraction of it, and a five minute window is readable a second in.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Ewma {
    /// The weighted sum of the samples, not yet divided by their weight
    value: f64,
    /// How much weight the samples have accumulated, approaching one
    weight: f64,
}

impl Ewma {
    /// Take one sample of the rate, held over an interval
    ///
    /// # Arguments
    ///
    /// * `rate` - The rate over the interval, per second
    /// * `dt` - The interval, in seconds
    /// * `tau` - The average's time constant, in seconds
    fn observe(&mut self, rate: f64, dt: f64, tau: f64) {
        // a longer interval weighs its sample more, the same as that many shorter ones would
        let alpha = 1.0 - (-dt / tau).exp();
        self.value += alpha * (rate - self.value);
        self.weight += alpha * (1.0 - self.weight);
    }

    /// The average, debiased by the weight the samples have accumulated
    fn rate(&self) -> f64 {
        if self.weight > 0.0 {
            self.value / self.weight
        } else {
            0.0
        }
    }
}

/// The three windows of one rate
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Windows([Ewma; 3]);

impl Windows {
    /// Take one sample of the rate in every window
    ///
    /// # Arguments
    ///
    /// * `rate` - The rate over the interval, per second
    /// * `dt` - The interval, in seconds
    fn observe(&mut self, rate: f64, dt: f64) {
        // each window with its own time constant
        for (ewma, tau) in self.0.iter_mut().zip(WINDOW_SECS) {
            ewma.observe(rate, dt, tau);
        }
    }

    /// The three windows as the wire carries them
    fn rates(&self) -> Rates {
        Rates {
            r10s: self.0[0].rate(),
            r1m: self.0[1].rate(),
            r5m: self.0[2].rate(),
        }
    }
}

/// The windows of every write counter
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct WriteWindows {
    /// Rows inserted
    inserts: Windows,
    /// Rows updated
    updates: Windows,
    /// Rows deleted
    deletes: Windows,
    /// Bytes inserted
    insert_bytes: Windows,
    /// Bytes updated
    update_bytes: Windows,
    /// Bytes deleted
    delete_bytes: Windows,
    /// Updates and deletes that found no row
    misses: Windows,
}

impl WriteWindows {
    /// Take one interval's change of every counter as a sample of its rate
    ///
    /// # Arguments
    ///
    /// * `delta` - What each counter gained over the interval
    /// * `dt` - The interval, in seconds
    #[allow(clippy::cast_precision_loss)]
    fn observe(&mut self, delta: &WriteCounters, dt: f64) {
        // every counter's change over the interval is its rate
        self.inserts.observe(delta.inserts as f64 / dt, dt);
        self.updates.observe(delta.updates as f64 / dt, dt);
        self.deletes.observe(delta.deletes as f64 / dt, dt);
        self.insert_bytes
            .observe(delta.insert_bytes as f64 / dt, dt);
        self.update_bytes
            .observe(delta.update_bytes as f64 / dt, dt);
        self.delete_bytes
            .observe(delta.delete_bytes as f64 / dt, dt);
        self.misses.observe(delta.misses as f64 / dt, dt);
    }

    /// Every counter's windows as the wire carries them
    fn rates(&self) -> WriteRates {
        WriteRates {
            inserts: self.inserts.rates(),
            updates: self.updates.rates(),
            deletes: self.deletes.rates(),
            insert_bytes: self.insert_bytes.rates(),
            update_bytes: self.update_bytes.rates(),
            delete_bytes: self.delete_bytes.rates(),
            misses: self.misses.rates(),
        }
    }
}

/// The windows one table keeps: over every copy, and over the copies the node leads
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct TableWindows {
    /// Over every copy the node hosts
    applied: WriteWindows,
    /// Over the copies whose group the node leads
    led: WriteWindows,
}

/// What one tick found of one table, before its rates are taken
#[derive(Debug, Clone, Default)]
struct TableTick {
    /// Placement, size and cumulative figures, with no rates yet
    figures: TableStats,
    /// What the table's copies applied since the tick before
    applied: WriteCounters,
    /// What the copies the node leads applied since the tick before
    led: WriteCounters,
}

/// The windows over what a node's clients were answered
///
/// The rates are the same three windows every other rate keeps. The latency is a histogram per
/// kind in which every tick's timed answers are added and every earlier one's weight decays by
/// its age over [`LATENCY_TAU_SECS`], so a percentile read from it describes about the last ten
/// seconds, and a quiet node's percentiles fade out rather than reading one tick's handful
/// ([F65](../../../../docs/src/features/query-figures-home-tab.md)).
#[derive(Debug, Default)]
struct QueryWindows {
    /// Answers per second, by kind
    answers: [Windows; OPS],
    /// Answer bytes per second, by kind
    bytes_out: [Windows; OPS],
    /// Bytes the clients sent per second
    bytes_in: Windows,
    /// Each kind's timed answers per latency bucket, weighted by their age
    latency: [Vec<f64>; OPS],
    /// Each latency level's timed answers per latency bucket, weighted by their age, Critical's first
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    level_latency: [Vec<f64>; LatencyLevel::ALL.len()],
}

/// Age a set of weighted latency buckets by an interval's decay and add the interval's timed answers at full weight
///
/// # Arguments
///
/// * `buckets` - The weighted buckets
/// * `gained` - The interval's timed answers per bucket
/// * `decay` - What every earlier answer is still worth after the interval
#[allow(clippy::cast_precision_loss)]
fn age_buckets(buckets: &mut Vec<f64>, gained: &[u64], decay: f64) {
    // as long as the longer of the two
    if buckets.len() < gained.len() {
        buckets.resize(gained.len(), 0.0);
    }
    // the earlier waits aged, and this interval's added at full weight
    for bucket in buckets.iter_mut() {
        *bucket *= decay;
    }
    for (bucket, count) in buckets.iter_mut().zip(gained) {
        *bucket += *count as f64;
    }
}

impl QueryWindows {
    /// Take one interval's gains as a sample of every rate, and age the latencies by it
    ///
    /// # Arguments
    ///
    /// * `gained` - What the node's shards counted over the interval
    /// * `dt` - The interval, in seconds
    #[allow(clippy::cast_precision_loss)]
    fn observe(&mut self, gained: &QueryCounters, dt: f64) {
        // what every earlier answer is still worth after this interval
        let decay = (-dt / LATENCY_TAU_SECS).exp();
        for op in 0..OPS {
            // each kind's rates, like any other counter's
            self.answers[op].observe(gained.answers[op] as f64 / dt, dt);
            self.bytes_out[op].observe(gained.bytes_out[op] as f64 / dt, dt);
            // the earlier waits aged, and this interval's added at full weight
            age_buckets(&mut self.latency[op], &gained.latency[op], decay);
        }
        // and each latency level's, the same way (F180)
        for (buckets, gained) in self.level_latency.iter_mut().zip(&gained.level_latency) {
            age_buckets(buckets, gained, decay);
        }
        self.bytes_in.observe(gained.bytes_in as f64 / dt, dt);
    }

    /// Each latency level's answers since the node's shards started and their waits over roughly the last ten
    /// seconds, in whole microseconds, into a node's figures by level
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    ///
    /// # Arguments
    ///
    /// * `totals` - What the node's shards have counted since they started
    /// * `levels` - The node's figures by level, to fill
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn fill_levels(&self, totals: &QueryCounters, levels: &mut LevelsFigures) {
        // a quantile of a level's buckets, rounded to a whole microsecond
        let micros = |buckets: &[f64], quantile: f64| percentile(buckets, quantile).map(|wait| wait.round() as u64);
        for level in LatencyLevel::ALL {
            let figures = levels.of_mut(level);
            figures.answers = totals.level_answers[level.index()];
            figures.p50_us = micros(&self.level_latency[level.index()], 0.5);
            figures.p99_us = micros(&self.level_latency[level.index()], 0.99);
        }
    }

    /// The node's query figures: every kind it has answered, and every kind but failures together
    ///
    /// # Arguments
    ///
    /// * `totals` - What the node's shards have counted since they started
    fn stats(&self, totals: &QueryCounters) -> QueryStats {
        // a quantile of some buckets in milliseconds
        let millis = |buckets: &[f64], quantile: f64| {
            percentile(buckets, quantile).map(|micros| micros / 1000.0)
        };
        // every kind the node has answered since its shards started
        let ops = (0..OPS)
            .filter(|op| totals.answers[*op] > 0)
            .map(|op| OpStats {
                op: QUERY_OPS[op].to_string(),
                rate: self.answers[op].rates(),
                bytes_out: self.bytes_out[op].rates(),
                p50_ms: millis(&self.latency[op], 0.5),
                p99_ms: millis(&self.latency[op], 0.99),
                answers_total: totals.answers[op],
                bytes_out_total: totals.bytes_out[op],
            })
            .collect();
        // every kind but failures together, which answer early and would pull the waits down
        let failed = query_op_index(&ResponseActionNames::Error);
        let mut merged: Vec<f64> = Vec::new();
        for (op, buckets) in self.latency.iter().enumerate() {
            if op == failed {
                continue;
            }
            if merged.len() < buckets.len() {
                merged.resize(buckets.len(), 0.0);
            }
            for (total, weight) in merged.iter_mut().zip(buckets) {
                *total += weight;
            }
        }
        QueryStats {
            ops,
            bytes_in: self.bytes_in.rates(),
            bytes_in_total: totals.bytes_in,
            p50_ms: millis(&merged, 0.5),
            p99_ms: millis(&merged, 0.99),
            sampled_every: u32::try_from(LATENCY_SAMPLE_EVERY).unwrap_or(u32::MAX),
        }
    }
}

/// The windows over the hops a node took for its clients' queries
/// ([F74](../../../../docs/src/features/client-routing.md))
#[derive(Debug, Default)]
struct HopWindows {
    /// Queries and shares forwarded to another node
    forwarded: Windows,
    /// Writes proposed through a leader on another node
    proposals_hopped: Windows,
    /// Read barriers asked of a leader on another node
    barriers_hopped: Windows,
}

impl HopWindows {
    /// Take one interval's gains as a sample of every rate
    ///
    /// # Arguments
    ///
    /// * `gained` - What the node's shards counted over the interval
    /// * `dt` - The interval, in seconds
    #[allow(clippy::cast_precision_loss)]
    fn observe(&mut self, gained: &HopCounters, dt: f64) {
        // every counter's change over the interval is its rate
        self.forwarded.observe(gained.forwarded as f64 / dt, dt);
        self.proposals_hopped
            .observe(gained.proposals_hopped as f64 / dt, dt);
        self.barriers_hopped
            .observe(gained.barriers_hopped as f64 / dt, dt);
    }

    /// The node's hop figures
    ///
    /// # Arguments
    ///
    /// * `totals` - What the node's shards have counted since they started
    fn stats(&self, totals: HopCounters) -> HopStats {
        HopStats {
            forwarded: self.forwarded.rates(),
            proposals_hopped: self.proposals_hopped.rates(),
            barriers_hopped: self.barriers_hopped.rates(),
            totals,
        }
    }
}

/// The windows over what a node's clients cancelled
/// ([F75](../../../../docs/src/features/client-cancel.md))
#[derive(Debug, Default)]
struct CancelWindows {
    /// Cancels the node's clients sent it
    received: Windows,
    /// Queries answered `Cancelled` instead of run
    refused: Windows,
    /// Answer bytes the relays left unwritten
    dropped_bytes: Windows,
}

impl CancelWindows {
    /// Take one interval's gains as a sample of every rate
    ///
    /// # Arguments
    ///
    /// * `gained` - What the node's shards counted over the interval
    /// * `dt` - The interval, in seconds
    #[allow(clippy::cast_precision_loss)]
    fn observe(&mut self, gained: &CancelCounters, dt: f64) {
        // every counter's change over the interval is its rate
        self.received.observe(gained.received as f64 / dt, dt);
        self.refused.observe(gained.refused as f64 / dt, dt);
        self.dropped_bytes
            .observe(gained.dropped_bytes as f64 / dt, dt);
    }

    /// The node's cancel figures
    ///
    /// # Arguments
    ///
    /// * `totals` - What the node's shards have counted since they started
    fn stats(&self, totals: CancelCounters) -> CancelStats {
        CancelStats {
            received: self.received.rates(),
            refused: self.refused.rates(),
            dropped_bytes: self.dropped_bytes.rates(),
            totals,
        }
    }
}

/// A node's trailing rates, derived from its shards' cumulative counters tick by tick
#[derive(Debug, Default)]
pub struct NodeStatsTracker {
    /// When the first tick was taken
    started: Option<Instant>,
    /// When the last tick was taken
    last: Option<Instant>,
    /// Every group's counters as the last tick read them, by the shard hosting it
    prev: HashMap<(usize, GroupId), WriteCounters>,
    /// The node's snapshot bytes sent and received as the last tick read them
    prev_stream: Option<(u64, u64)>,
    /// The node's WAL counters as the last tick read them
    prev_wal: Option<WalTotals>,
    /// Every table's windows, by the name the schema spells it
    tables: BTreeMap<String, TableWindows>,
    /// The windows of every table together
    total: TableWindows,
    /// Snapshot bytes streamed out
    stream_sent: Windows,
    /// Snapshot bytes streamed in
    stream_received: Windows,
    /// Every shard's query counters as the last tick read them
    prev_queries: HashMap<usize, QueryCounters>,
    /// The windows over what the node's clients were answered
    queries: QueryWindows,
    /// Every shard's hop counters as the last tick read them
    prev_hops: HashMap<usize, HopCounters>,
    /// The windows over the hops the node took for its clients
    /// ([F74](../../../../docs/src/features/client-routing.md))
    hops: HopWindows,
    /// Every shard's cancel counters as the last tick read them
    prev_cancels: HashMap<usize, CancelCounters>,
    /// The windows over what the node's clients cancelled
    /// ([F75](../../../../docs/src/features/client-cancel.md))
    cancels: CancelWindows,
}

impl NodeStatsTracker {
    /// Take one tick because somebody asked, on a node that takes none by itself
    ///
    /// A standalone node has no control thread to tick on, so its rates are over the time between
    /// two reads. After [`UNREAD_FOR`] with none the tracker starts again, and the read is a first
    /// one with every rate zero: a ten second window over a quiet hour would be that hour's average
    /// ([F182](../../../../docs/src/features/standalone-stats.md)).
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `now` - When the tick is taken
    /// * `now_ms` - The same, in milliseconds since the epoch, for the figures' timestamp
    /// * `shards` - Every shard's report
    /// * `free_bytes` - The free bytes on the node's storage, zero when it could not read them
    pub fn tick_when_read(
        &mut self,
        node: NodeId,
        now: Instant,
        now_ms: u64,
        shards: &BTreeMap<usize, Arc<ShardReplication>>,
        free_bytes: u64,
    ) -> NodeStats {
        // nobody has read these for so long that the readings before say nothing of now
        if self.last.is_some_and(|last| now.saturating_duration_since(last) > UNREAD_FOR) {
            *self = NodeStatsTracker::default();
        }
        self.tick(node, now, now_ms, shards, free_bytes)
    }

    /// Take one tick: read every shard's newest report and derive the node's figures
    ///
    /// The first tick only records where the counters stand, and reports every rate as zero.
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `now` - When the tick is taken
    /// * `now_ms` - The same, in milliseconds since the epoch, for the figures' timestamp
    /// * `shards` - Every shard's newest report
    /// * `free_bytes` - The free bytes on the node's storage, zero when it could not read them
    #[instrument(name = "NodeStatsTracker::tick", skip_all)]
    pub fn tick(
        &mut self,
        node: NodeId,
        now: Instant,
        now_ms: u64,
        shards: &BTreeMap<usize, Arc<ShardReplication>>,
        free_bytes: u64,
    ) -> NodeStats {
        // the interval since the tick before, or none on the first
        let dt = self
            .last
            .map(|last| now.saturating_duration_since(last).as_secs_f64())
            .filter(|dt| *dt > 0.0);
        let started = *self.started.get_or_insert(now);
        self.last = Some(now);
        // what every table holds and gained since the tick before
        let mut ticks: BTreeMap<String, TableTick> = BTreeMap::new();
        let mut seen: HashMap<(usize, GroupId), WriteCounters> = HashMap::new();
        // what every group this node leads gained, for the busiest of them
        let mut led_gains: Vec<(GroupId, String, WriteCounters)> = Vec::new();
        // what every shard applied, over every copy it hosts
        let mut shard_gains: BTreeMap<usize, u64> = BTreeMap::new();
        for (shard, report) in shards {
            for group in &report.groups {
                // a group this tick has not seen before gained everything it counts, and so
                // did a group whose shard started again
                let key = (*shard, group.group);
                let gained = match self.prev.get(&key) {
                    Some(prev) => group.writes.delta(prev).unwrap_or(group.writes),
                    None => group.writes,
                };
                seen.insert(key, group.writes);
                *shard_gains.entry(*shard).or_default() +=
                    gained.inserts + gained.updates + gained.deletes;
                let tick = ticks.entry(group.table_name.clone()).or_default();
                // placement and size, over every copy and over the copies led
                let tablets = u64::from(group.tablets);
                tick.figures.groups += 1;
                tick.figures.tablets += tablets;
                tick.figures.partitions += group.partitions;
                tick.figures.chained += group.chained;
                tick.figures.bytes += group.bytes;
                tick.figures.applied_total.absorb(&group.writes);
                tick.applied.absorb(&gained);
                if group.is_leader {
                    tick.figures.groups_led += 1;
                    tick.figures.tablets_led += tablets;
                    tick.figures.partitions_led += group.partitions;
                    tick.figures.bytes_led += group.bytes;
                    tick.figures.led_total.absorb(&group.writes);
                    tick.led.absorb(&gained);
                    led_gains.push((group.group, group.table_name.clone(), gained));
                }
            }
            // a shard that hosts no groups says what it holds a table at a time, and leads all of it,
            // since nobody else holds a copy; its writes are not counted by table (F182)
            for held in &report.tables {
                let figures = &mut ticks.entry(held.table.clone()).or_default().figures;
                figures.tablets += held.tablets;
                figures.tablets_led += held.tablets;
                figures.partitions += held.partitions;
                figures.partitions_led += held.partitions;
                figures.chained += held.chained;
                figures.bytes += held.bytes;
                figures.bytes_led += held.bytes;
            }
        }
        // the groups gone since the tick before are forgotten with it
        self.prev = seen;
        // the node's snapshot streams, gained since the tick before
        let (sent, received) = shards
            .values()
            .fold((0u64, 0u64), |(sent, received), report| {
                (
                    sent.saturating_add(report.snapshots.bytes_sent),
                    received.saturating_add(report.snapshots.bytes_received),
                )
            });
        let stream_gained = match self.prev_stream {
            Some((prev_sent, prev_received)) => (
                sent.checked_sub(prev_sent).unwrap_or(sent),
                received.checked_sub(prev_received).unwrap_or(received),
            ),
            None => (sent, received),
        };
        self.prev_stream = Some((sent, received));
        // the rates only move once there is an interval to divide by
        if let Some(dt) = dt {
            self.observe(&ticks, stream_gained, dt);
        }
        // the figures, each table's with its rates, and their sum
        let mut stats = NodeStats::empty(node);
        // what every shard's recovery found and did, by pool (F88)
        for report in shards.values() {
            for (pool, figures) in &report.recovery {
                stats.recovery.entry(pool.clone()).or_default().absorb(figures);
            }
            // and what each bucket holds and its clients were answered, by bucket (F93)
            for (bucket, figures) in &report.buckets {
                stats.buckets.entry(bucket.clone()).or_default().absorb(figures);
            }
        }
        // the rows every shard evicted, by what began each pass (F104)
        for report in shards.values() {
            stats.evictions.absorb(&report.evictions);
        }
        // and the writes every shard shed, by what shed each
        // ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
        for report in shards.values() {
            stats.write_sheds.absorb(&report.write_sheds);
        }
        // and what every shard's walk pages did, by class, beside the node's scan budget and pace
        // (M23)
        for report in shards.values() {
            stats.scans.absorb(&report.scans);
        }
        // and what every shard's requests at each latency level came to, beside the node's devices and scan budget
        // by level ([F180](../../../../docs/src/features/bench-latency-levels.md))
        for report in shards.values() {
            stats.levels.absorb(&report.levels);
        }
        // each shard's scan steps kept apart with the cpu its executor is pinned to, in shard order,
        // so a long step can be read beside that cpu's interrupts; none while no shard took one
        // ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
        let by_shard = shards
            .values()
            .map(|report| {
                ShardScanSteps::of(u32::try_from(report.shard).unwrap_or(u32::MAX), report.cpu, &report.scans)
            })
            .collect::<Vec<_>>();
        if by_shard.iter().any(|shard| !shard.is_idle()) {
            stats.scan_steps_by_shard = by_shard;
        }
        // each shard's loop profile, in shard order, from a `loop-profile` build alone (O140)
        stats.loop_profile = shards
            .values()
            .filter_map(|report| report.loop_profile.clone())
            .collect();
        // the node's caches of read units, which every shard reads from one store: the latest (F104)
        if let Some(cache) = shards
            .values()
            .map(|report| report.object_cache)
            .max_by_key(|cache| cache.hits + cache.misses + cache.filled)
        {
            stats.object_cache = cache;
        }
        // the node's erasure code figures, which every shard reads from one store: the latest (F90)
        if let Some(codec) = shards.values().map(|report| &report.codec).max_by_key(|codec| {
            codec.encoded_bytes + codec.decoded_bytes + codec.folded_bytes + codec.summarised_bytes
        }) {
            stats.codec = codec.clone();
        }
        // the node's object work, which every shard reads from one store: the latest copy, the one
        // with the most requests sent and served, with every shard's own tasks, refusals and puts
        // given up added up (F108)
        if let Some(work) = shards
            .values()
            .map(|report| report.objects)
            .max_by_key(|work| work.sent + work.served + work.budget_shed + work.refused)
        {
            stats.objects = crate::shared::protocol::stats::ObjectWork {
                tasks: shards.values().map(|report| report.objects.tasks).sum(),
                tasks_refused: shards
                    .values()
                    .map(|report| report.objects.tasks_refused)
                    .sum(),
                puts_given_up: shards
                    .values()
                    .map(|report| report.objects.puts_given_up)
                    .sum(),
                ..work
            };
        }
        stats.at_ms = now_ms;
        stats.observed_ms =
            u64::try_from(now.saturating_duration_since(started).as_millis()).unwrap_or(u64::MAX);
        stats.shards = u64::try_from(shards.len()).unwrap_or(u64::MAX);
        stats.free_bytes = free_bytes;
        stats.volatile_bytes = shards
            .values()
            .map(|report| u64::try_from(report.volatile_bytes).unwrap_or(u64::MAX))
            .sum();
        // the rows the shards hold in memory against their budgets
        stats.memory_bytes = shards.values().map(|report| report.memory_bytes).sum();
        stats.memory_budget = shards.values().map(|report| report.memory_budget).sum();
        // and the indexes beside them, which no budget counts
        stats.archive_map_bytes = shards.values().map(|report| report.archive_map_bytes).sum();
        stats.table_index_bytes = shards.values().map(|report| report.table_index_bytes).sum();
        stats.wal_index_bytes = shards.values().map(|report| report.wal_index_bytes).sum();
        stats.lru_bytes = shards.values().map(|report| report.lru_bytes).sum();
        // and what the shards' order indexes hold and have done (F164)
        stats.order = shards.values().fold(Default::default(), |mut order: crate::shared::protocol::stats::OrderStats, report| {
            order.absorb(&report.order);
            order
        });
        // and the writes of every other table they refused as another key's (item 453)
        stats.key_collisions = shards.values().map(|report| report.key_collisions).sum();
        // the busiest groups this node leads over the interval, once there is one to divide by
        if let Some(dt) = dt {
            stats.hot_groups = hot_groups(led_gains, dt);
            // and each shard's applied rate, since one busy core can pace a node
            #[allow(clippy::cast_precision_loss)]
            {
                stats.shard_writes_per_sec = shard_gains
                    .values()
                    .map(|gained| *gained as f64 / dt)
                    .collect();
            }
        }
        // what the WALs synced over the interval, and what they and the compactors hold now
        // ([O64](../../../../docs/src/appendix/optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab))
        let wal = shards.values().fold(WalTotals::default(), |mut totals, report| {
            totals.add(report);
            totals
        });
        if let (Some(dt), Some(prev)) = (dt, self.prev_wal.as_ref()) {
            // a shard that started again counts from zero, which reads as its whole count
            let gained = wal.since(prev);
            #[allow(clippy::cast_precision_loss)]
            {
                stats.wal_syncs_per_sec = gained.syncs as f64 / dt;
                stats.wal_bytes_per_sec = gained.bytes as f64 / dt;
                // what one sync cost and carried over the interval, and how big they were
                if gained.syncs > 0 {
                    let syncs = gained.syncs as f64;
                    stats.wal_sync_ms = gained.micros as f64 / syncs / 1000.0;
                    stats.wal_appends_per_sync = gained.appends as f64 / syncs;
                    stats.wal_sync_sizes = gained
                        .sizes
                        .iter()
                        .map(|count| *count as f64 / syncs)
                        .collect();
                }
            }
        }
        self.prev_wal = Some(wal);
        // what the node's clients were answered, read shard by shard so a shard that started
        // again is read whole rather than as a loss (F65)
        let mut query_gained = QueryCounters::default();
        let mut query_totals = QueryCounters::default();
        let mut query_seen = HashMap::with_capacity(shards.len());
        for (shard, report) in shards {
            let gained = match self.prev_queries.get(shard) {
                Some(prev) => report.queries.since(prev),
                None => report.queries.clone(),
            };
            query_gained.absorb(&gained);
            query_totals.absorb(&report.queries);
            query_seen.insert(*shard, report.queries.clone());
        }
        self.prev_queries = query_seen;
        // the rates and waits only move once there is an interval to divide by
        if let Some(dt) = dt {
            self.queries.observe(&query_gained, dt);
        }
        stats.queries = self.queries.stats(&query_totals);
        // and each latency level's answers and waits beside its other figures (F180)
        self.queries.fill_levels(&query_totals, &mut stats.levels);
        // the hops the node took for its clients, read shard by shard the same way (F74)
        let mut hop_gained = HopCounters::default();
        let mut hop_totals = HopCounters::default();
        let mut hop_seen = HashMap::with_capacity(shards.len());
        for (shard, report) in shards {
            let gained = match self.prev_hops.get(shard) {
                Some(prev) => report.hops.since(prev),
                None => report.hops,
            };
            hop_gained.absorb(&gained);
            hop_totals.absorb(&report.hops);
            hop_seen.insert(*shard, report.hops);
        }
        self.prev_hops = hop_seen;
        if let Some(dt) = dt {
            self.hops.observe(&hop_gained, dt);
        }
        stats.hops = self.hops.stats(hop_totals);
        // where the node's replication lanes were read, totals alone (F84)
        stats.replication_lanes = shards.values().fold(
            crate::shared::protocol::stats::ReplicationLanes::default(),
            |mut folded, report| {
                folded.absorb(&report.lanes);
                folded
            },
        );
        // what the node's clients cancelled, read shard by shard the same way (F75)
        let mut cancel_gained = CancelCounters::default();
        let mut cancel_totals = CancelCounters::default();
        let mut cancel_seen = HashMap::with_capacity(shards.len());
        for (shard, report) in shards {
            let gained = match self.prev_cancels.get(shard) {
                Some(prev) => report.cancels.since(prev),
                None => report.cancels,
            };
            cancel_gained.absorb(&gained);
            cancel_totals.absorb(&report.cancels);
            cancel_seen.insert(*shard, report.cancels);
        }
        self.prev_cancels = cancel_seen;
        if let Some(dt) = dt {
            self.cancels.observe(&cancel_gained, dt);
        }
        stats.cancels = self.cancels.stats(cancel_totals);
        stats.wal_segments = shards
            .values()
            .map(|report| u64::try_from(report.segments).unwrap_or(u64::MAX))
            .sum();
        stats.compacting_segments = shards
            .values()
            .map(|report| u64::try_from(report.compacting.len()).unwrap_or(u64::MAX))
            .sum();
        // every copy's committed entries not yet applied, which a copy behind its log shows
        stats.apply_lag = shards
            .values()
            .flat_map(|report| report.groups.iter())
            .map(|group| group.committed.saturating_sub(group.applied))
            .sum();
        // the groups each shard leads, since leading is work on that shard's one core
        stats.shard_groups_led = shards
            .values()
            .map(|report| {
                u32::try_from(report.groups.iter().filter(|group| group.is_leader).count())
                    .unwrap_or(u32::MAX)
            })
            .collect();
        stats.pending_bytes = shards
            .values()
            .map(|report| u64::try_from(report.pending_bytes).unwrap_or(u64::MAX))
            .sum();
        stats.stream_sent = self.stream_sent.rates();
        stats.stream_received = self.stream_received.rates();
        stats.stream_sent_total = sent;
        stats.stream_received_total = received;
        for (table, windows) in &self.tables {
            let mut row = ticks
                .remove(table)
                .map(|tick| tick.figures)
                .unwrap_or_default();
            row.table.clone_from(table);
            row.applied = windows.applied.rates();
            row.led = windows.led.rates();
            stats.total.absorb(&row);
            stats.tables.push(row);
        }
        // a table nobody has written to yet still has its placement counted
        for (table, tick) in ticks {
            let mut row = tick.figures;
            row.table = table;
            stats.total.absorb(&row);
            stats.tables.push(row);
        }
        stats.tables.sort_by(|a, b| a.table.cmp(&b.table));
        // the total's rates are its own windows', which are the tables' summed as they came in
        stats.total.applied = self.total.applied.rates();
        stats.total.led = self.total.led.rates();
        // a table holding and doing nothing says nothing
        stats.tables.retain(|row| !row.is_idle());
        stats
    }

    /// Feed one interval's gains to every window
    ///
    /// # Arguments
    ///
    /// * `ticks` - What every table gained over the interval
    /// * `stream_gained` - The snapshot bytes sent and received over the interval
    /// * `dt` - The interval, in seconds
    #[allow(clippy::cast_precision_loss)]
    fn observe(&mut self, ticks: &BTreeMap<String, TableTick>, stream_gained: (u64, u64), dt: f64) {
        // every table this tick saw gets a window if it had none
        for table in ticks.keys() {
            self.tables.entry(table.clone()).or_default();
        }
        // every table's windows see its gain, or nothing if it gained nothing
        let mut applied = WriteCounters::default();
        let mut led = WriteCounters::default();
        for (table, windows) in &mut self.tables {
            let (table_applied, table_led) = ticks
                .get(table)
                .map(|tick| (tick.applied, tick.led))
                .unwrap_or_default();
            windows.applied.observe(&table_applied, dt);
            windows.led.observe(&table_led, dt);
            applied.absorb(&table_applied);
            led.absorb(&table_led);
        }
        // a table no group of which is here any more and whose rates decayed away is dropped
        self.tables.retain(|table, windows| {
            ticks.contains_key(table) || !is_negligible(&windows.applied.rates())
        });
        // the node's own windows see the sum
        self.total.applied.observe(&applied, dt);
        self.total.led.observe(&led, dt);
        self.stream_sent.observe(stream_gained.0 as f64 / dt, dt);
        self.stream_received
            .observe(stream_gained.1 as f64 / dt, dt);
    }
}

/// How many of a node's busiest led groups its figures name
const HOT_GROUPS: usize = 8;

/// The busiest groups of those a node leads, by writes a second over one interval
///
/// # Arguments
///
/// * `gains` - What each group the node leads gained over the interval

/// A node's WAL counters summed over its shards, as one tick read them
#[derive(Debug, Clone, Default)]
struct WalTotals {
    /// Batches synced
    syncs: u64,
    /// Bytes they held
    bytes: u64,
    /// Appends they carried
    appends: u64,
    /// Microseconds spent writing and syncing them
    micros: u64,
    /// How many fell in each size bucket
    sizes: Vec<u64>,
}

impl WalTotals {
    /// Add one shard's counters
    ///
    /// # Arguments
    ///
    /// * `report` - The shard's report
    fn add(&mut self, report: &ShardReplication) {
        self.syncs = self.syncs.saturating_add(report.wal_syncs);
        self.bytes = self.bytes.saturating_add(report.wal_bytes);
        self.appends = self.appends.saturating_add(report.wal_appends);
        self.micros = self.micros.saturating_add(report.wal_sync_micros);
        // the buckets grow to the longest a shard reports
        if self.sizes.len() < report.wal_sync_sizes.len() {
            self.sizes.resize(report.wal_sync_sizes.len(), 0);
        }
        for (total, count) in self.sizes.iter_mut().zip(&report.wal_sync_sizes) {
            *total = total.saturating_add(*count);
        }
    }

    /// What was gained since an earlier read, each counter that went backwards read whole
    ///
    /// # Arguments
    ///
    /// * `prev` - The earlier read
    fn since(&self, prev: &WalTotals) -> WalTotals {
        // a counter that went backwards belongs to a shard that started again
        let gained = |now: u64, then: u64| now.checked_sub(then).unwrap_or(now);
        WalTotals {
            syncs: gained(self.syncs, prev.syncs),
            bytes: gained(self.bytes, prev.bytes),
            appends: gained(self.appends, prev.appends),
            micros: gained(self.micros, prev.micros),
            sizes: self
                .sizes
                .iter()
                .enumerate()
                .map(|(bucket, now)| gained(*now, prev.sizes.get(bucket).copied().unwrap_or(0)))
                .collect(),
        }
    }
}

/// * `dt` - The interval, in seconds
#[allow(clippy::cast_precision_loss)]
fn hot_groups(gains: Vec<(GroupId, String, WriteCounters)>, dt: f64) -> Vec<GroupRate> {
    // every group's rates over the interval, the idle ones left out
    let mut rates: Vec<GroupRate> = gains
        .into_iter()
        .map(|(group, table, gained)| GroupRate {
            group: group.0,
            table,
            writes_per_sec: (gained.inserts + gained.updates + gained.deletes) as f64 / dt,
            bytes_per_sec: (gained.insert_bytes + gained.update_bytes + gained.delete_bytes) as f64
                / dt,
        })
        .filter(|rate| rate.writes_per_sec > 0.0)
        .collect();
    // the busiest first, and only so many
    rates.sort_by(|a, b| b.writes_per_sec.total_cmp(&a.writes_per_sec));
    rates.truncate(HOT_GROUPS);
    rates
}

/// Whether every window of every rate has decayed below what is worth reporting
///
/// # Arguments
///
/// * `rates` - The rates
fn is_negligible(rates: &WriteRates) -> bool {
    // the five minute window is the last to decay, and the byte rates the largest figures
    [
        rates.inserts,
        rates.updates,
        rates.deletes,
        rates.insert_bytes,
        rates.update_bytes,
        rates.delete_bytes,
        rates.misses,
    ]
    .iter()
    .all(|rate| {
        rate.r10s <= NEGLIGIBLE_RATE && rate.r1m <= NEGLIGIBLE_RATE && rate.r5m <= NEGLIGIBLE_RATE
    })
}

/// When one step's move started and, once done, finished, in milliseconds since the epoch
///
/// Read off the committed move record: every group's `since` is when it entered its current
/// phase and `phase_ms` is what each earlier phase took, so a group started at their
/// difference. The step spans its earliest group's start to its latest group's end.
///
/// # Arguments
///
/// * `record` - The move the step issued
fn step_span(record: &MoveRecord) -> (Option<u64>, Option<u64>) {
    // a group nobody has driven has no timings yet
    let started = record
        .groups
        .values()
        .filter(|group| group.stats.since > 0)
        .map(|group| {
            let spent: u64 = group.stats.phase_ms.values().sum();
            group.stats.since.saturating_sub(spent)
        })
        .min();
    // a move is finished once every group is, and it finished when the last one entered Done
    let finished = if record.is_done() && record.groups.values().all(|group| group.is_done()) {
        record
            .groups
            .values()
            .map(|group| group.stats.since)
            .max()
            .filter(|since| *since > 0)
    } else {
        None
    };
    (started, finished)
}

/// How far a plan has got, and how fast
///
/// The counts and bytes come from the plan's steps, the timings and streamed bytes from the
/// committed records of the moves they issued, and the current throughput from the stream
/// rates of the members the running steps move from. The estimate of what is left is the
/// larger of two: the bytes left at the current throughput, and the steps left at the pace
/// finished steps kept - the second because every step waits out its source's retirement
/// however few bytes it holds.
///
/// # Arguments
///
/// * `record` - The plan
/// * `moves` - Every move record the control state holds, by operation
/// * `now_ms` - Now, in milliseconds since the epoch
/// * `stream_rate` - The one minute rate a member streams out at, if its figures are held
pub fn plan_progress<F>(
    record: &PlanRecord,
    moves: &BTreeMap<Uuid, MoveRecord>,
    now_ms: u64,
    stream_rate: F,
) -> PlanProgress
where
    F: Fn(NodeId) -> Option<f64>,
{
    // the steps by where they stand
    let mut progress = PlanProgress {
        op: record.op,
        kind: record.kind.name().to_string(),
        phase: record.phase.name().to_string(),
        blocked: record
            .blocked
            .as_ref()
            .map(|blocked| blocked.reason.clone()),
        outcome: record
            .outcome
            .as_ref()
            .map(|outcome| outcome.name().to_string()),
        steps_total: 0,
        pending: 0,
        moving: 0,
        moved: 0,
        failed: 0,
        bytes_planned: 0,
        bytes_moved: 0,
        bytes_streamed: 0,
        started_ms: None,
        elapsed_ms: None,
        mean_step_ms: None,
        throughput_avg_bps: None,
        throughput_now_bps: None,
        eta_ms: None,
    };
    let mut finished_steps: Vec<u64> = Vec::new();
    let mut last_finish: Option<u64> = None;
    let mut sources: Vec<NodeId> = Vec::new();
    for step in &record.steps {
        progress.steps_total += 1;
        // what the step stands at, and what its bytes count towards
        match step.state {
            StepState::Pending => progress.pending += 1,
            StepState::Moving => {
                progress.moving += 1;
                if !sources.contains(&step.from) {
                    sources.push(step.from);
                }
            }
            StepState::Moved => {
                progress.moved += 1;
                progress.bytes_moved += step.bytes;
            }
            StepState::Failed { .. } => progress.failed += 1,
        }
        if !matches!(step.state, StepState::Failed { .. }) {
            progress.bytes_planned += step.bytes;
        }
        // the move's committed timings and streamed bytes, while its record is kept
        let Some(record) = step.op.and_then(|op| moves.get(&op)) else {
            continue;
        };
        progress.bytes_streamed += record
            .groups
            .values()
            .map(|group| group.stats.bytes)
            .sum::<u64>();
        let (started, finished) = step_span(record);
        if let Some(started) = started {
            progress.started_ms = Some(progress.started_ms.map_or(started, |s| s.min(started)));
            if let Some(finished) = finished {
                finished_steps.push(finished.saturating_sub(started));
                last_finish = Some(last_finish.map_or(finished, |f| f.max(finished)));
            }
        }
    }
    // how long it has run: to now while open, to its last step's end once done
    let end = if record.is_done() {
        last_finish
    } else {
        Some(now_ms)
    };
    progress.elapsed_ms = match (progress.started_ms, end) {
        (Some(started), Some(end)) => Some(end.saturating_sub(started)),
        _ => None,
    };
    // the pace finished steps kept, and the bytes moved per second of the whole
    if !finished_steps.is_empty() {
        let count = u64::try_from(finished_steps.len()).unwrap_or(u64::MAX);
        progress.mean_step_ms = Some(finished_steps.iter().sum::<u64>() / count);
    }
    #[allow(clippy::cast_precision_loss)]
    if let Some(elapsed) = progress.elapsed_ms.filter(|elapsed| *elapsed > 0) {
        progress.throughput_avg_bps = Some(progress.bytes_moved as f64 * 1000.0 / elapsed as f64);
    }
    // an open plan's current throughput is what its running steps' sources stream out
    if !record.is_done() && !sources.is_empty() {
        let rates: Vec<f64> = sources
            .iter()
            .filter_map(|node| stream_rate(*node))
            .collect();
        if !rates.is_empty() {
            progress.throughput_now_bps = Some(rates.iter().sum());
        }
    }
    // what is left, by bytes at the current throughput and by steps at the finished pace
    if !record.is_done() {
        progress.eta_ms = eta_ms(&progress);
    }
    progress
}

/// How long an open plan is estimated to have left, if anything can be estimated
///
/// # Arguments
///
/// * `progress` - The plan's progress, with every other figure filled in
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn eta_ms(progress: &PlanProgress) -> Option<u64> {
    // the bytes of the steps not yet moved at the rate the sources stream now
    let left_bytes = progress.bytes_planned.saturating_sub(progress.bytes_moved);
    let by_bytes = progress
        .throughput_now_bps
        .filter(|rate| *rate > 0.0)
        .map(|rate| (left_bytes as f64 / rate * 1000.0) as u64);
    // the steps not yet moved, run as many at a time as are running now, at the finished pace
    let left_steps = progress.pending + progress.moving;
    let by_steps = progress.mean_step_ms.map(|mean| {
        let at_once = progress.moving.max(1);
        left_steps.div_ceil(at_once) * mean
    });
    // nothing left is nothing to wait for
    if left_steps == 0 {
        return Some(0);
    }
    match (by_bytes, by_steps) {
        (Some(bytes), Some(steps)) => Some(bytes.max(steps)),
        (one, other) => one.or(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::control::migrate::{GroupMove, MovePhase, MoveStats};
    use crate::server::control::plan::{PlanKind, PlanPhase, PlanStep};
    use crate::server::replication::{GroupReport, TableHolding};
    use crate::shared::identity::{ShardAddr, TableId};

    /// A group report for one table with cumulative counters
    ///
    /// # Arguments
    ///
    /// * `id` - The group's number
    /// * `table` - The table's name
    /// * `inserts` - Rows inserted so far
    /// * `is_leader` - Whether this copy leads
    fn group(id: u64, table: &str, inserts: u64, is_leader: bool) -> GroupReport {
        GroupReport {
            group: GroupId(id),
            table: TableId(0),
            table_name: table.to_string(),
            tablets: 2,
            tablet_ids: vec![0, 1],
            members: Vec::new(),
            leader: None,
            is_leader,
            applied: 0,
            committed: 0,
            last_log: 0,
            checkpoint: 0,
            checkpoint_durable: true,
            purged: 0,
            pending_bytes: 0,
            volatile: false,
            up: true,
            installing: false,
            voters: Vec::new(),
            learner: false,
            quarantined: None,
            bytes: 1000,
            core_dead: None,
            stalled: false,
            floor: None,
            term: 1,
            partitions: 10,
            chained: 0,
            writes: WriteCounters {
                inserts,
                insert_bytes: inserts * 100,
                ..WriteCounters::default()
            },
        }
    }

    /// Shards' reports by shard, each shared as a shard shares the report it sends its control
    /// thread ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// # Arguments
    ///
    /// * `reports` - Each shard and its report
    fn shared<const N: usize>(reports: [(usize, ShardReplication); N]) -> BTreeMap<usize, Arc<ShardReplication>> {
        // each report behind an `Arc` of its own
        reports
            .into_iter()
            .map(|(shard, report)| (shard, Arc::new(report)))
            .collect()
    }

    /// One shard's report holding some groups
    ///
    /// # Arguments
    ///
    /// * `groups` - The groups
    fn shards(groups: Vec<GroupReport>) -> BTreeMap<usize, Arc<ShardReplication>> {
        shared([(
            0,
            ShardReplication {
                shard: 0,
                groups,
                ..ShardReplication::default()
            },
        )])
    }

    /// What two shards that host no groups hold is one table's, hosted and led alike (F182)
    #[test]
    fn a_table_held_with_no_groups_is_summed_over_the_shards() {
        // each shard's share of one table, the second's with a chain
        let report = |shard: usize, partitions: u64, chained: u64| ShardReplication {
            shard,
            tables: vec![TableHolding {
                table: "Film".to_string(),
                tablets: 2048,
                bytes: partitions * 100,
                partitions,
                chained,
            }],
            ..ShardReplication::default()
        };
        let shards = shared([(0, report(0, 35, 0)), (1, report(1, 25, 3))]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shards, 0);
        assert_eq!(stats.tables.len(), 1);
        // the table's own row, and the node's total, which is that one table's
        for held in [&stats.tables[0], &stats.total] {
            assert_eq!((held.partitions, held.bytes, held.tablets, held.chained), (60, 6000, 4096, 3));
            assert_eq!((held.partitions_led, held.bytes_led, held.tablets_led), (60, 6000, 4096));
            assert_eq!((held.groups, held.groups_led), (0, 0));
        }
    }

    /// A tracker ticked only when read has rates between two reads, and none at the first after a long quiet (F182)
    #[test]
    fn a_tracker_long_unread_starts_again() {
        let answered = |inserts: u64| {
            let mut queries = QueryCounters::default();
            queries.answers[0] = inserts;
            shared([(0, ShardReplication { queries, ..ShardReplication::default() })])
        };
        let mut tracker = NodeStatsTracker::default();
        let (node, start) = (NodeId(Uuid::new_v4()), Instant::now());
        let mut rate = |secs: u64, inserts: u64| {
            let at = start + Duration::from_secs(secs);
            let stats = tracker.tick_when_read(node, at, 1, &answered(inserts), 0);
            stats.queries.ops.first().map_or(0.0, |op| op.rate.r10s)
        };
        assert_eq!(rate(0, 100), 0.0);
        assert!((rate(2, 300) - 100.0).abs() < 1e-6);
        // an hour on, what was answered meanwhile is no rate of now's, and the next read has one again
        assert_eq!(rate(3602, 900_000), 0.0);
        assert!((rate(3604, 900_100) - 50.0).abs() < 1e-6);
    }

    /// The busiest led groups come busiest first, idle ones left out, and no more than the cap
    #[test]
    fn hot_groups_are_ranked_and_capped() {
        // a dozen groups, each writing its index's worth over a two second interval, one idle
        let gains: Vec<(GroupId, String, WriteCounters)> = (0..12u64)
            .map(|index| {
                let mut gained = WriteCounters::default();
                gained.inserts = index * 2;
                gained.insert_bytes = index * 200;
                (GroupId(index), "Note".to_string(), gained)
            })
            .collect();
        let hot = super::hot_groups(gains, 2.0);
        // capped, the busiest first, at its rate per second
        assert_eq!(hot.len(), super::HOT_GROUPS);
        assert_eq!(hot[0].group, 11);
        assert!((hot[0].writes_per_sec - 11.0).abs() < 1e-9);
        assert!((hot[0].bytes_per_sec - 1100.0).abs() < 1e-9);
        assert!(hot.windows(2).all(|pair| pair[0].writes_per_sec >= pair[1].writes_per_sec));
        // the idle group is never named
        assert!(hot.iter().all(|rate| rate.group != 0));
    }

    /// A node's WAL figures are its shards' counters summed, and each sync's cost, load and
    /// size bucket follow from what the interval gained
    #[test]
    fn wal_totals_sum_shards_and_read_resets_whole() {
        // two shards, one of which counts one more bucket than the other
        let report = |syncs: u64, micros: u64, sizes: Vec<u64>| ShardReplication {
            wal_syncs: syncs,
            wal_bytes: syncs * 1000,
            wal_appends: syncs * 3,
            wal_sync_micros: micros,
            wal_sync_sizes: sizes,
            ..ShardReplication::default()
        };
        let mut before = WalTotals::default();
        before.add(&report(10, 20_000, vec![10, 0]));
        before.add(&report(5, 10_000, vec![5, 0, 0]));
        assert_eq!(before.syncs, 15);
        assert_eq!(before.sizes, vec![15, 0, 0]);
        // the next tick: one shard went on, the other started again from zero
        let mut after = WalTotals::default();
        after.add(&report(30, 80_000, vec![20, 10]));
        after.add(&report(2, 4_000, vec![0, 0, 2]));
        let gained = after.since(&before);
        // the reset shard's counters went backwards, so its whole count is read
        assert_eq!(gained.syncs, 32 - 15);
        assert_eq!(gained.micros, 84_000 - 30_000);
        assert_eq!(gained.sizes, vec![20 - 15, 10, 2]);
    }

    /// A batch's bytes land in the bucket whose bound is the first above them
    #[test]
    fn sync_sizes_fall_in_their_buckets() {
        use crate::server::wal::{sync_size_bucket, SYNC_SIZE_BUCKETS};
        assert_eq!(sync_size_bucket(0), 0);
        assert_eq!(sync_size_bucket(4095), 0);
        assert_eq!(sync_size_bucket(4096), 1);
        assert_eq!(sync_size_bucket(64 * 4096), 4);
        assert_eq!(sync_size_bucket(1024 * 1024), SYNC_SIZE_BUCKETS - 1);
        assert_eq!(sync_size_bucket(usize::MAX), SYNC_SIZE_BUCKETS - 1);
    }

    /// The hostname a node reports is the one the kernel holds for its machine
    #[test]
    fn hostname_matches_the_kernel() {
        // the kernel's own copy of the name, which gethostname reads
        let kernel = std::fs::read_to_string("/proc/sys/kernel/hostname")
            .expect("the kernel's hostname is readable");
        let kernel = kernel.trim();
        // a machine with a name reports it whole, and one without reports none
        if kernel.is_empty() {
            assert_eq!(hostname(), None);
        } else {
            assert_eq!(hostname().as_deref(), Some(kernel));
        }
    }

    /// The first sample of a debiased average is the sample, and a constant rate converges
    #[test]
    fn ewma_is_debiased_and_converges() {
        // one sample of any length reads as itself
        let mut ewma = Ewma::default();
        ewma.observe(50.0, 0.5, 300.0);
        assert!((ewma.rate() - 50.0).abs() < 1e-9);
        // a step change reaches most of the new rate within five time constants
        let mut ewma = Ewma::default();
        for _ in 0..20 {
            ewma.observe(10.0, 0.5, 10.0);
        }
        for _ in 0..100 {
            ewma.observe(100.0, 0.5, 10.0);
        }
        assert!((ewma.rate() - 100.0).abs() < 1.0, "{}", ewma.rate());
        // irregular intervals weigh by their length: one long interval is many short ones
        let (mut long, mut short) = (Ewma::default(), Ewma::default());
        long.observe(1.0, 1.0, 10.0);
        long.observe(5.0, 4.0, 10.0);
        short.observe(1.0, 1.0, 10.0);
        for _ in 0..4 {
            short.observe(5.0, 1.0, 10.0);
        }
        assert!((long.rate() - short.rate()).abs() < 1e-9);
    }

    /// A node's rates are its counters' change over time, split by leadership, and survive a reset
    #[test]
    fn tracker_derives_rates_from_counters() {
        let node = NodeId(Uuid::new_v4());
        let mut tracker = NodeStatsTracker::default();
        let start = Instant::now();
        // the first tick is a baseline: figures but no rates
        let first = tracker.tick(
            node,
            start,
            1,
            &shards(vec![
                group(1, "notes", 100, true),
                group(2, "notes", 50, false),
            ]),
            7,
        );
        assert_eq!(first.total.applied.inserts.r10s, 0.0);
        assert_eq!(first.total.groups, 2);
        assert_eq!(first.total.groups_led, 1);
        assert_eq!(first.total.partitions, 20);
        assert_eq!(first.total.partitions_led, 10);
        assert_eq!(first.total.applied_total.inserts, 150);
        assert_eq!(first.total.led_total.inserts, 100);
        assert_eq!(first.free_bytes, 7);
        // a second later, 10 rows on the led copy and 20 on the other
        let second = tracker.tick(
            node,
            start + Duration::from_secs(1),
            2,
            &shards(vec![
                group(1, "notes", 110, true),
                group(2, "notes", 70, false),
            ]),
            7,
        );
        assert!((second.total.applied.inserts.r10s - 30.0).abs() < 1e-9);
        assert!((second.total.led.inserts.r10s - 10.0).abs() < 1e-9);
        assert!((second.total.applied.insert_bytes.r5m - 3000.0).abs() < 1e-6);
        assert_eq!(second.tables.len(), 1);
        assert!((second.tables[0].applied.inserts.r1m - 30.0).abs() < 1e-9);
        assert_eq!(second.observed_ms, 1000);
        // a counter below its last reading is a restarted shard: its reading is its gain
        let third = tracker.tick(
            node,
            start + Duration::from_secs(2),
            3,
            &shards(vec![
                group(1, "notes", 5, true),
                group(2, "notes", 70, false),
            ]),
            7,
        );
        let r10s = third.total.applied.inserts.r10s;
        assert!(r10s > 5.0 && r10s < 30.0, "{r10s}");
        // a group gone is forgotten, and its table decays rather than jumping
        let fourth = tracker.tick(
            node,
            start + Duration::from_secs(3),
            4,
            &shards(vec![group(1, "notes", 5, true)]),
            7,
        );
        assert_eq!(fourth.total.groups, 1);
        assert!(fourth.total.applied.inserts.r10s < r10s);
        assert!(fourth.total.applied.inserts.r10s > 0.0);
    }

    /// Two shards whose clients were answered gets: a count, answer bytes, and waits of
    /// `micros` each timed
    ///
    /// # Arguments
    ///
    /// * `gets` - Each shard's gets answered since it started
    /// * `micros` - What each timed get waited, in microseconds
    fn answering(gets: [u64; 2], micros: u64) -> BTreeMap<usize, Arc<ShardReplication>> {
        use crate::server::shard::meter::bucket_of;
        (0..2)
            .map(|shard| {
                // every get timed, each in the one bucket its wait falls in
                let mut latency = vec![0; bucket_of(micros) + 1];
                latency[bucket_of(micros)] = gets[shard];
                let mut queries = QueryCounters {
                    bytes_in: gets[shard] * 50,
                    ..QueryCounters::default()
                };
                queries.answers[0] = gets[shard];
                queries.bytes_out[0] = gets[shard] * 100;
                queries.latency[0] = latency;
                let report = ShardReplication {
                    shard,
                    queries,
                    ..ShardReplication::default()
                };
                (shard, Arc::new(report))
            })
            .collect()
    }

    /// Answers become rates by kind, their waits percentiles, a restarted shard is read whole,
    /// and a node that stops answering keeps its totals while its percentiles fade out
    #[test]
    fn tracker_derives_query_rates_and_percentiles() {
        let node = NodeId(Uuid::new_v4());
        let mut tracker = NodeStatsTracker::default();
        let start = Instant::now();
        // the first tick is a baseline: totals, but no rates or waits yet
        let first = tracker.tick(node, start, 1, &answering([100, 50], 200), 0);
        let get = first.queries.op("get").expect("gets were answered");
        assert_eq!(get.answers_total, 150);
        assert_eq!(get.bytes_out_total, 15_000);
        assert_eq!(get.rate.r10s, 0.0);
        assert_eq!(get.p99_ms, None);
        assert_eq!(first.queries.bytes_in_total, 7_500);
        assert_eq!(first.queries.sampled_every, 1);
        // only the kinds answered are listed
        assert_eq!(first.queries.ops.len(), 1);
        // a second later each shard answered 100 more gets of 2ms
        let second = tracker.tick(
            node,
            start + Duration::from_secs(1),
            2,
            &answering([200, 150], 2000),
            0,
        );
        let get = second.queries.op("get").expect("gets were answered");
        assert!((get.rate.r10s - 200.0).abs() < 1e-9, "{:?}", get.rate);
        assert!((get.bytes_out.r5m - 20_000.0).abs() < 1e-6);
        assert!((second.queries.bytes_in.r1m - 10_000.0).abs() < 1e-6);
        // every wait timed this interval was 2ms, which its bucket holds to within a quarter
        let p99 = get.p99_ms.expect("a p99");
        assert!((1.5..=2.5).contains(&p99), "{p99}");
        assert_eq!(second.queries.p99_ms, get.p99_ms);
        assert!(second.queries.rate_of(&["get"]) > 0.0);
        // a shard that started again reads its counters whole rather than as a loss
        let third = tracker.tick(
            node,
            start + Duration::from_secs(2),
            3,
            &answering([10, 150], 2000),
            0,
        );
        let get = third.queries.op("get").expect("gets were answered");
        assert_eq!(get.answers_total, 160);
        assert!(get.rate.r10s > 0.0);
        // a minute with nothing answered: the totals stay and the waits fade out
        let quiet = tracker.tick(
            node,
            start + Duration::from_secs(62),
            4,
            &answering([10, 150], 2000),
            0,
        );
        let get = quiet.queries.op("get").expect("gets were answered once");
        assert_eq!(get.answers_total, 160);
        assert_eq!(get.p99_ms, None, "a quiet node's waits fade out");
        assert_eq!(quiet.queries.p50_ms, None);
    }

    /// Each latency level's answers have their own count and percentiles, apart from every other level's, and every
    /// shard's requests by level are the node's beside them
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    #[test]
    fn each_levels_answers_have_their_own_percentiles() {
        use crate::server::shard::meter::bucket_of;
        // two shards: Critical answers waiting `critical` microseconds and Bulk ones `bulk`, each shard holding two
        // Critical messages in its inbox
        let leveled = |answered: u64, critical: u64, bulk: u64| -> BTreeMap<usize, Arc<ShardReplication>> {
            (0..2usize)
                .map(|shard| {
                    let mut queries = QueryCounters::default();
                    queries.level_answers = [answered, 0, answered];
                    let mut fast = vec![0; bucket_of(critical) + 1];
                    fast[bucket_of(critical)] = answered;
                    let mut slow = vec![0; bucket_of(bulk) + 1];
                    slow[bucket_of(bulk)] = answered;
                    queries.level_latency = [fast, Vec::new(), slow];
                    let mut levels = LevelsFigures::default();
                    levels.critical.held = 2;
                    let report = ShardReplication {
                        shard,
                        queries,
                        levels,
                        ..ShardReplication::default()
                    };
                    (shard, Arc::new(report))
                })
                .collect()
        };
        let node = NodeId(Uuid::new_v4());
        let mut tracker = NodeStatsTracker::default();
        let start = Instant::now();
        // a baseline, then a second of 100 Critical answers of 200 us and 100 Bulk ones of 8 ms a shard
        tracker.tick(node, start, 1, &leveled(0, 200, 8_000), 0);
        let stats = tracker.tick(node, start + Duration::from_secs(1), 2, &leveled(100, 200, 8_000), 0);
        // each level counted on its own, Standard's at none
        let levels = stats.levels;
        assert_eq!((levels.critical.answers, levels.standard.answers, levels.bulk.answers), (200, 0, 200));
        // and each with its own waits, each within its bucket's quarter
        let critical = levels.critical.p99_us.expect("a Critical p99");
        let bulk = levels.bulk.p99_us.expect("a Bulk p99");
        assert!((150..=250).contains(&critical), "{critical}");
        assert!((6_000..=10_000).contains(&bulk), "{bulk}");
        assert_eq!(levels.standard.p99_us, None, "no Standard answer was timed");
        // and every shard's held messages are the node's
        assert_eq!(levels.critical.held, 4);
    }

    /// Every shard's hops become the node's rates, and nothing hopped leaves them out of the frame
    ///
    /// The figures a client routing by topology is judged by: zero on every node it routes
    /// well ([F74](../../../../docs/src/features/client-routing.md)).
    #[test]
    fn tracker_derives_hop_rates() {
        let node = NodeId(Uuid::new_v4());
        let mut tracker = NodeStatsTracker::default();
        let start = Instant::now();
        // two shards, each with the hops it took so far
        let hopping = |forwarded: u64, proposals: u64, barriers: u64| {
            (0..2usize)
                .map(|shard| {
                    let report = ShardReplication {
                        shard,
                        hops: HopCounters {
                            forwarded,
                            proposals_hopped: proposals,
                            barriers_hopped: barriers,
                        },
                        ..ShardReplication::default()
                    };
                    (shard, Arc::new(report))
                })
                .collect::<BTreeMap<_, _>>()
        };
        // a node nothing ever hopped on writes no hop figures at all
        let idle = tracker.tick(node, start, 1, &hopping(0, 0, 0), 0);
        assert!(idle.hops.is_empty());
        let json = serde_json::to_string(&idle).expect("figures are json");
        assert!(!json.contains("hops"), "{json}");
        // a second later each shard forwarded 10, hopped 30 proposals and 4 barriers
        let second = tracker.tick(
            node,
            start + Duration::from_secs(1),
            2,
            &hopping(10, 30, 4),
            0,
        );
        assert_eq!(second.hops.totals.forwarded, 20);
        assert_eq!(second.hops.totals.proposals_hopped, 60);
        assert_eq!(second.hops.totals.barriers_hopped, 8);
        assert!((second.hops.forwarded.r10s - 20.0).abs() < 1e-9);
        assert!((second.hops.proposals_hopped.r10s - 60.0).abs() < 1e-9);
        assert!((second.hops.per_sec() - 88.0).abs() < 1e-9);
        // a shard that started again is read whole rather than as a loss
        let third = tracker.tick(
            node,
            start + Duration::from_secs(2),
            3,
            &hopping(1, 30, 4),
            0,
        );
        assert_eq!(third.hops.totals.forwarded, 2);
        assert!(third.hops.forwarded.r10s > 0.0);
    }

    /// Every shard's cancels become the node's rates, and nothing cancelled leaves them out of
    /// the frame ([F75](../../../../docs/src/features/client-cancel.md))
    #[test]
    fn tracker_derives_cancel_rates() {
        let node = NodeId(Uuid::new_v4());
        let mut tracker = NodeStatsTracker::default();
        let start = Instant::now();
        // two shards, each with what its clients cancelled so far
        let cancelling = |received: u64, refused: u64, dropped_bytes: u64| {
            (0..2usize)
                .map(|shard| {
                    let report = ShardReplication {
                        shard,
                        cancels: CancelCounters {
                            received,
                            refused,
                            dropped_bytes,
                            ..CancelCounters::default()
                        },
                        ..ShardReplication::default()
                    };
                    (shard, Arc::new(report))
                })
                .collect::<BTreeMap<_, _>>()
        };
        // a node nothing was ever cancelled on writes no cancel figures at all
        let idle = tracker.tick(node, start, 1, &cancelling(0, 0, 0), 0);
        assert!(idle.cancels.is_empty());
        let json = serde_json::to_string(&idle).expect("figures are json");
        assert!(!json.contains("cancels"), "{json}");
        // a second later each shard read 3 cancels, refused 12 queries and kept 4 KiB back
        let second = tracker.tick(
            node,
            start + Duration::from_secs(1),
            2,
            &cancelling(3, 12, 4096),
            0,
        );
        assert_eq!(second.cancels.totals.received, 6);
        assert_eq!(second.cancels.totals.refused, 24);
        assert_eq!(second.cancels.totals.dropped_bytes, 8192);
        assert!((second.cancels.received.r10s - 6.0).abs() < 1e-9);
        assert!((second.cancels.refused.r10s - 24.0).abs() < 1e-9);
        assert!((second.cancels.dropped_bytes.r10s - 8192.0).abs() < 1e-9);
        // a shard that started again is read whole rather than as a loss
        let third = tracker.tick(
            node,
            start + Duration::from_secs(2),
            3,
            &cancelling(1, 12, 4096),
            0,
        );
        assert_eq!(third.cancels.totals.received, 2);
        assert!(third.cancels.received.r10s > 0.0);
    }

    /// A step's move record gives its start and end, and an open plan its estimate
    #[test]
    fn plan_progress_from_steps_and_moves() {
        let (a, b, c) = (
            NodeId(Uuid::new_v4()),
            NodeId(Uuid::new_v4()),
            NodeId(Uuid::new_v4()),
        );
        // a move that took 10s of phases and finished at 20_000
        let move_of = |op: Uuid, since: u64, spent: u64, phase: MovePhase| {
            let mut stats = MoveStats {
                bytes: 400,
                since,
                ..MoveStats::default()
            };
            stats.phase_ms.insert("learner".to_string(), spent);
            let done = phase == MovePhase::Done;
            MoveRecord {
                op,
                tablets: vec![0],
                from: ShardAddr::new(a, 0),
                to: ShardAddr::new(c, 0),
                expected: Vec::new(),
                target: Vec::new(),
                phase: phase.clone(),
                groups: BTreeMap::from([(
                    GroupId(1),
                    GroupMove {
                        phase,
                        stats,
                        ..GroupMove::default()
                    },
                )]),
                principal: String::new(),
                requested_at: 0,
                outcome: done.then_some(super::super::migrate::MoveOutcome::Moved),
            }
        };
        let (done_op, running_op) = (Uuid::new_v4(), Uuid::new_v4());
        let moves = BTreeMap::from([
            (done_op, move_of(done_op, 20_000, 10_000, MovePhase::Done)),
            (
                running_op,
                move_of(running_op, 25_000, 3_000, MovePhase::CatchingUp),
            ),
        ]);
        let step = |op: Option<Uuid>, from: NodeId, state: StepState| PlanStep {
            tablet: 0,
            from,
            to: c,
            bytes: 1_000_000,
            op,
            state,
        };
        let mut plan = PlanRecord::new(Uuid::new_v4(), PlanKind::Rebalance, "admin", 1);
        plan.phase = PlanPhase::Running;
        plan.steps = vec![
            step(Some(done_op), a, StepState::Moved),
            step(Some(running_op), b, StepState::Moving),
            step(None, a, StepState::Pending),
            step(
                None,
                a,
                StepState::Failed {
                    reason: "gone".to_string(),
                },
            ),
        ];
        // b streams at 100 kB/s, and a's figures are not held
        let rate = |node: NodeId| (node == b).then_some(100_000.0);
        let progress = plan_progress(&plan, &moves, 30_000, rate);
        assert_eq!(progress.steps_total, 4);
        assert_eq!(
            (
                progress.pending,
                progress.moving,
                progress.moved,
                progress.failed
            ),
            (1, 1, 1, 1)
        );
        assert_eq!(progress.bytes_planned, 3_000_000);
        assert_eq!(progress.bytes_moved, 1_000_000);
        assert_eq!(progress.bytes_streamed, 800);
        assert_eq!(progress.started_ms, Some(10_000));
        assert_eq!(progress.elapsed_ms, Some(20_000));
        assert_eq!(progress.mean_step_ms, Some(10_000));
        assert_eq!(progress.throughput_avg_bps, Some(50_000.0));
        assert_eq!(progress.throughput_now_bps, Some(100_000.0));
        // 2 MB at 100 kB/s is 20s, and two steps one at a time at 10s each is 20s too; the
        // larger wins, so a slower step pace would have
        assert_eq!(progress.eta_ms, Some(20_000));
        // a done plan runs to its last step's end and has nothing left
        plan.phase = PlanPhase::Done;
        let done = plan_progress(&plan, &moves, 99_000, rate);
        assert_eq!(done.elapsed_ms, Some(10_000));
        assert_eq!(done.eta_ms, None);
        assert_eq!(done.throughput_now_bps, None);
    }

    /// A node's walk pages are its shards' summed by class, the longest step the longest of them,
    /// and its scan budget's and pace's figures the ones its shards read from the node's one budget
    /// and paces (M23)
    #[test]
    fn a_nodes_walk_figures_are_its_shards() {
        use crate::shared::protocol::stats::{ScanFigures, StepKind, StepSample};
        // two shards, each with pages of its own, both reading the node's one budget
        let report = |pages: u64, held_us: u64, peak: u64| {
            let mut scans = ScanFigures::default();
            scans.scan.pages = pages;
            let held = StepSample {
                wall_ns: held_us * 1_000,
                cpu_ns: held_us * 1_000,
                ..StepSample::default()
            };
            scans.scan.step(StepKind::Encode, &held);
            scans.driver.pages = 1;
            scans.budget_peak = peak;
            ShardReplication {
                scans,
                ..ShardReplication::default()
            }
        };
        let shards = shared([(0, report(4, 90, 1 << 20)), (1, report(6, 2_000, 3 << 20))]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shards, 0);
        // the pages summed by class, the steps past each bound with them, the longest kept
        assert_eq!((stats.scans.scan.pages, stats.scans.driver.pages), (10, 2));
        assert_eq!((stats.scans.scan.steps, stats.scans.scan.steps_past), (2, [1, 1, 0]));
        assert_eq!(stats.scans.scan.longest_step_us, 2_000);
        // each kind's steps with them, the longest kept whole (F130)
        assert_eq!((stats.scans.scan.encodes.all.steps, stats.scans.scan.encodes.past_cpu), (2, [1, 1, 0]));
        assert_eq!(stats.scans.scan.encodes.longest.wall_ns, 2_000_000);
        // and the node's budget the later read of it
        assert_eq!(stats.scans.budget_peak, 3 << 20);
    }

    /// A node keeps each shard's scan steps apart, in shard order, with the cpu its executor is
    /// pinned to and what the kernel did to its long steps; a node whose shards took no scan step
    /// keeps none, and a driver's steps are left to the node's sums
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_nodes_scan_steps_are_kept_by_shard() {
        use crate::shared::protocol::stats::{KernelEvents, ScanFigures, StepKind, StepSample};
        // a shard on a cpu, with a capture and an encode step of `held_us` that faulted `faults` times
        let report = |shard: usize, cpu: Option<u32>, held_us: u64, faults: u64| {
            let mut scans = ScanFigures::default();
            let kernel = KernelEvents {
                minor_faults: faults,
                ..KernelEvents::default()
            };
            scans.scan.step(StepKind::Capture, &StepSample { wall_ns: 30_000, cpu_ns: 30_000, ..StepSample::default() });
            scans.scan.step(
                StepKind::Encode,
                &StepSample { wall_ns: held_us * 1_000, cpu_ns: held_us * 1_000, kernel, ..StepSample::default() },
            );
            ShardReplication {
                shard,
                cpu,
                scans,
                ..ShardReplication::default()
            }
        };
        // three shards: one held past 100 µs with faults, one past it with none, one unpinned
        let shards = shared([
            (0, report(0, Some(2), 180, 12)),
            (1, report(1, Some(5), 260, 0)),
            (2, report(2, None, 40, 0)),
        ]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shards, 0);
        let kept = &stats.scan_steps_by_shard;
        assert_eq!(kept.len(), 3);
        // each in shard order with its cpu, its kinds' steps and the long ones' events
        assert_eq!(kept.iter().map(|shard| (shard.shard, shard.cpu)).collect::<Vec<_>>(), [(0, Some(2)), (1, Some(5)), (2, None)]);
        assert_eq!((kept[0].captures.steps, kept[0].encodes.steps), (1, 1));
        assert_eq!((kept[0].encodes.past_cpu, kept[0].encodes.past_cpu_faulted, kept[0].encodes.past_faults), (1, 1, 12));
        assert_eq!((kept[1].encodes.past_cpu, kept[1].encodes.past_cpu_faulted), (1, 0));
        assert_eq!((kept[2].encodes.past, kept[2].encodes.wall_ns), (0, 40_000));
        // the node's sums are unchanged by them
        assert_eq!((stats.scans.scan.encodes.past_cpu[0], stats.scans.scan.encodes.past_cpu_faulted), (2, 1));
        // a node whose shards took only a driver's steps keeps none by shard
        let mut driver = ShardReplication {
            cpu: Some(3),
            ..ShardReplication::default()
        };
        driver.scans.driver.step(StepKind::Encode, &StepSample { wall_ns: 500_000, cpu_ns: 500_000, ..StepSample::default() });
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shared([(0, driver)]), 0);
        assert!(stats.scan_steps_by_shard.is_empty());
        assert_eq!(stats.scans.driver.encodes.past[0], 1);
        // a node whose shard took only an ordered page's index steps keeps it by shard, its steps summed
        // ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
        let mut ordered = ShardReplication {
            shard: 1,
            cpu: Some(4),
            ..ShardReplication::default()
        };
        ordered.scans.scan.step(StepKind::Index, &StepSample { wall_ns: 150_000, cpu_ns: 140_000, ..StepSample::default() });
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shared([(1, ordered)]), 0);
        let kept = &stats.scan_steps_by_shard;
        assert_eq!(kept.len(), 1);
        assert_eq!((kept[0].shard, kept[0].cpu, kept[0].indexes.steps, kept[0].indexes.past_cpu), (1, Some(4), 1, 1));
        assert_eq!((stats.scans.scan.steps, stats.scans.scan.indexes.past[0]), (1, 1));
    }

    /// A node's evictions are its shards' summed, and its cache's figures are the ones every shard
    /// read from its one store (F104)
    #[test]
    fn a_nodes_evictions_and_cache_are_its_shards() {
        use crate::shared::protocol::stats::{CacheReport, EvictionFigures, MemoryPressure};
        // two shards, each with a pass of its own, both reading the node's one cache
        let cache = CacheReport {
            hits: 7,
            misses: 3,
            filled: 12,
            held: 4 << 20,
            limit: 64 << 20,
            ..CacheReport::default()
        };
        let report = |pressure: MemoryPressure, partitions: u64| {
            let mut evictions = EvictionFigures::default();
            evictions.count(pressure, partitions, partitions * 100);
            ShardReplication {
                evictions,
                object_cache: cache,
                ..ShardReplication::default()
            }
        };
        let shards = shared([
            (0, report(MemoryPressure::Budget, 2)),
            (1, report(MemoryPressure::Resident, 9)),
        ]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shards, 0);
        // the passes summed under what began each, and the cache counted once
        assert_eq!((stats.evictions.budget_passes, stats.evictions.budget_partitions), (1, 2));
        assert_eq!((stats.evictions.resident_passes, stats.evictions.resident_bytes), (1, 900));
        assert_eq!(stats.object_cache, cache);
    }

    /// A node's write sheds are its shards' summed, cause by cause, and a node that shed nothing
    /// carries none ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
    #[test]
    fn a_nodes_write_sheds_are_its_shards() {
        use crate::shared::protocol::stats::{WriteShedCause, WriteSheds};
        // two shards, one whose gate shed three writes and one a forward and a gate's
        let report = |causes: &[WriteShedCause]| {
            let mut write_sheds = WriteSheds::default();
            for cause in causes {
                write_sheds.count(*cause);
            }
            ShardReplication {
                write_sheds,
                ..ShardReplication::default()
            }
        };
        let shards = shared([
            (0, report(&[WriteShedCause::Gate, WriteShedCause::Gate, WriteShedCause::Gate])),
            (1, report(&[WriteShedCause::ForwardQueue, WriteShedCause::Gate])),
        ]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &shards, 0);
        // summed under each cause
        assert_eq!((stats.write_sheds.gate, stats.write_sheds.forward_queue), (4, 1));
        assert_eq!(stats.write_sheds.total(), 5);
        // and shards that shed nothing make a node that shed nothing
        let quiet = shared([(0, report(&[])), (1, report(&[]))]);
        let stats = NodeStatsTracker::default().tick(NodeId(Uuid::new_v4()), Instant::now(), 1, &quiet, 0);
        assert!(stats.write_sheds.is_zero());
    }
}
