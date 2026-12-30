//! A standalone node's figures, said by the shard an admin request reached
//! ([F182](../../../../docs/src/features/standalone-stats.md))
//!
//! A cluster node's control thread holds its shards' newest reports and derives its figures on a tick. A standalone
//! node has no such thread, so each shard is asked for its report by a message when somebody reads the figures, and a
//! task puts the reports together with the same [`NodeStatsTracker`](crate::server::control::stats::NodeStatsTracker).
//! Nothing is counted, sent or kept for a node nobody reads.
//!
//! # Invariants
//!
//! **A sum that is missing a shard is never answered.** It would make a table look smaller than it is, and nothing in
//! the frame says so. The read is refused instead, naming the shards, and a reader keeps the figures it had.
//!
//! **A shard's loop never waits for another's report.** The shards are waited for by a task, for [`SHARDS_WAIT`] at most.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use kanal::AsyncSender;
use rkyv::Archive;
use shoal_channel::KeptReceiver;
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::{control_reply, process_resident_bytes, Shard};
use crate::server::control::{capacity, stats};
use crate::server::database::ShoalDatabase;
use crate::server::messages::{Reply, ReplyKind, ServerMsg};
use crate::server::replication::ShardReplication;
use crate::shared::capacity::tightest;
use crate::shared::protocol::admin::{AdminError, AdminOutcome, AdminResponse};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::stats::{ClusterStatsView, MemberStats, NodeStats};
use crate::shared::traits::QuerySupport;

/// How long the shards are waited for before the read is refused
const SHARDS_WAIT: Duration = Duration::from_secs(2);

/// The view of a cluster that is one standalone node, which is every member's figures and so a leader's
///
/// # Arguments
///
/// * `stats` - The node's figures
/// * `version` - The version of the map its shards route by
/// * `table` - The table to narrow the figures to, if one
fn view_of(stats: NodeStats, version: u64, table: Option<String>) -> ClusterStatsView {
    let (node, at_ms) = (stats.node, stats.at_ms);
    let stats = match &table {
        Some(table) => stats.narrowed(table),
        None => stats,
    };
    ClusterStatsView {
        source: "leader".to_string(),
        answered_by: node,
        leader: Some(node),
        leader_client: None,
        version,
        table,
        at_ms,
        members: vec![MemberStats {
            node,
            client: String::new(),
            role: "standalone".to_string(),
            health: "up".to_string(),
            phase: "member".to_string(),
            state: "up".to_string(),
            maintenance: false,
            grace_remaining_ms: None,
            shards_failed: Vec::new(),
            report_age_ms: Some(0),
            stale: false,
            stats: Some(stats),
        }],
        plans: Vec::new(),
    }
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Answer a standalone node's figures from its shards' reports (F182)
    ///
    /// Open to whoever may connect, as a cluster node's `Stats` is.
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay
    /// * `id` - The id the request was sent under
    /// * `table` - The table to narrow the figures to, if one
    #[instrument(name = "Shard::admin_stats", skip_all)]
    pub(super) fn admin_stats(&mut self, tx: AsyncSender<Reply>, id: Uuid, table: Option<String>) {
        let (node, topology_version) = (self.node_id(), self.map.get().version);
        let answer = move |outcome: Result<AdminOutcome, AdminError>| AdminResponse {
            node,
            topology_version,
            outcome,
        };
        // a table is resolved by name against what the node serves, as a cluster's is
        let served = <D::ClientType as QuerySupport>::table_names();
        if let Some(table) = table.as_deref().filter(|table| !served.contains(table)) {
            let why = format!("no table is named {table}; the node serves {served:?}");
            self.answer_admin(&tx, id, &answer(Err(AdminError::new(ErrorCode::Internal, why))));
            return;
        }
        // every shard at once, this one too, each through its own loop
        let shards = self.comms.shard_count();
        let (reply, reports) = kanal::bounded(shards.max(1));
        for shard in 0..shards {
            // a shard whose loop is gone answers nothing, and the read is refused for it
            if let Ok((shard_tx, _)) = self.comms.get_shards_channels(shard) {
                let _ = shard_tx.try_send(ServerMsg::Figures(reply.clone()));
            }
        }
        drop(reply);
        let (figures, roots) = (self.comms.figures().clone(), self.conf.storage.root_uses());
        glommio::spawn_local(async move {
            let mut held: BTreeMap<usize, Arc<ShardReplication>> = BTreeMap::new();
            let until = Instant::now() + SHARDS_WAIT;
            // the receive is kept, never raced bare (Resolved #152)
            let mut reports = KeptReceiver::new(reports.to_async());
            while held.len() < shards {
                let left = until.saturating_duration_since(Instant::now());
                let Ok(Ok(report)) = glommio::timer::timeout(left, async { Ok(reports.next().await) }).await else {
                    break;
                };
                held.insert(report.shard, Arc::new(report));
            }
            let silent: Vec<usize> = (0..shards).filter(|shard| !held.contains_key(shard)).collect();
            let outcome = if silent.is_empty() {
                // every root's free bytes, of which the least is the node's, as a member reports it (F82)
                let free_bytes = tightest(&capacity::measure(&roots)).map_or(0, |root| root.free_bytes);
                let mut stats = figures
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .tick_when_read(node, Instant::now(), stats::now_ms(), &held, free_bytes);
                // and what no shard counts: the process's memory and the machine's name
                stats.resident_bytes = process_resident_bytes()
                    .and_then(|bytes| u64::try_from(bytes).ok())
                    .unwrap_or(0);
                stats.hostname = stats::hostname().unwrap_or_default();
                serde_json::to_value(view_of(stats, topology_version, table))
                    .map(AdminOutcome::Read)
                    .map_err(|error| AdminError::new(ErrorCode::Internal, format!("the figures did not encode: {error}")))
            } else {
                let why = format!("shards {silent:?} did not say what they hold within {SHARDS_WAIT:?}");
                Err(AdminError::new(ErrorCode::Timeout, why))
            };
            match serde_json::to_vec(&answer(outcome)) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "an admin answer did not encode", ?error),
            }
        })
        .detach();
    }

    /// Say what this shard holds and counts (F182)
    ///
    /// # Arguments
    ///
    /// * `reply` - Where the report goes
    #[instrument(name = "Shard::handle_figures", skip_all)]
    pub(super) fn handle_figures(&self, reply: &kanal::Sender<ShardReplication>) {
        // whoever asked may have stopped waiting, which is nobody to tell
        let _ = reply.try_send(self.replication_report());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::identity::NodeId;
    use crate::shared::protocol::stats::TableStats;

    /// The view is a leader's of one member that is up, narrowed where a table is asked for
    #[test]
    fn a_standalone_node_is_a_cluster_of_one() {
        let mut stats = NodeStats::empty(NodeId::default());
        for (table, partitions_led) in [("Film", 60), ("Event", 25)] {
            stats.tables.push(TableStats { table: table.to_string(), partitions_led, ..TableStats::default() });
        }
        let whole = view_of(stats.clone(), 7, None);
        assert!(whole.is_leader_view() && whole.plans.is_empty());
        assert_eq!((whole.members.len(), whole.version), (1, 7));
        assert_eq!(whole.members[0].stats, Some(stats.clone()));
        // one table's alone, and the total its own
        let film = view_of(stats, 7, Some("Film".to_string()));
        let held = film.members[0].stats.as_ref().expect("its figures");
        assert_eq!((held.tables.len(), held.total.partitions_led), (1, 60));
        assert_eq!(film.table.as_deref(), Some("Film"));
    }
}
