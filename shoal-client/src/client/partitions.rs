//! A table's largest partitions, and those its queries name most, over every member
//! ([F193](../../../docs/src/features/hot-partitions.md))
//!
//! Each member says what it knows of its own copy and its own queries, and this puts them together. A partition's
//! copies hold the same rows, so it is as large as the largest of them; a query is served by one member, so its
//! queries are every member's.

use std::collections::BTreeMap;
use std::time::Duration;

use shoal_proto::serde_json;
use shoal_proto::shared::identity::NodeId;
use shoal_proto::shared::protocol::admin::AdminKind;
use shoal_proto::shared::protocol::partitions::{
    PartitionRow, PartitionsAnswer, PartitionsAsk, PartitionsBy, PARTITIONS_MAX_LIMIT,
};
use shoal_proto::shared::protocol::PARTITIONS_WIRE_VERSION;
use shoal_proto::shared::queries::ShqlShow;
use shoal_proto::shared::traits::QuerySupport;
use tracing::instrument;

use super::running::Gate;
use super::{Errors, Shoal};

/// How much longer than its pass or its count a member is waited for: for its shards, and then for their keys
const ANSWER_WAIT: Duration = Duration::from_secs(15);

/// The fewest partitions each member is asked for by its queries, which another member may have served more of
const LEAST_BY_QUERIES: u32 = 100;

/// A table's largest partitions or its busiest, as every member that answered knows them
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterPartitions {
    /// The partitions, those with the most first
    pub rows: Vec<PartitionRow>,
    /// The longest any member counted queries for, in milliseconds, zero for a pass
    pub window_ms: u32,
    /// The most queries any partition may have beyond what is said of it, zero where every one is counted
    pub undercount: u64,
    /// The members whose pass ran out of time, and how many tablets each left
    pub tablets_left: Vec<(NodeId, u32)>,
    /// The shards that said nothing in time, by their member
    pub silent_shards: Vec<(NodeId, usize)>,
    /// The members that did not answer, and why
    pub unreached: Vec<(NodeId, String)>,
}

/// Put every member's answer together
///
/// # Arguments
///
/// * `answers` - What each member said
/// * `unreached` - The members that did not
/// * `limit` - The most partitions to keep
fn fold(answers: Vec<(NodeId, PartitionsAnswer)>, unreached: Vec<(NodeId, String)>, limit: u32) -> ClusterPartitions {
    let mut found = ClusterPartitions {
        unreached,
        ..ClusterPartitions::default()
    };
    // what one member left out matters only where another may have said the same partition
    let several = answers.len() > 1;
    let mut rows: BTreeMap<u64, PartitionRow> = BTreeMap::new();
    for (node, answer) in answers {
        found.window_ms = found.window_ms.max(answer.window_ms);
        // a member that counts nothing has nothing to be short of
        if answer.window_ms > 0 {
            let left_out = if several { answer.left_out } else { 0 };
            found.undercount = found.undercount.saturating_add(answer.undercount).saturating_add(left_out);
        }
        if answer.tablets_left > 0 {
            found.tablets_left.push((node, answer.tablets_left));
        }
        found.silent_shards.extend(answer.silent_shards.into_iter().map(|shard| (node, shard)));
        for row in answer.rows {
            match rows.entry(row.id) {
                std::collections::btree_map::Entry::Occupied(mut held) => {
                    let held = held.get_mut();
                    held.weight.absorb(row.weight);
                    // its key is the same on every member that could read it
                    held.key = held.key.take().or(row.key);
                }
                std::collections::btree_map::Entry::Vacant(free) => {
                    free.insert(row);
                }
            }
        }
    }
    // those with as much as one another by their identity, so an answer asked twice is in one order
    found.rows = rows.into_values().collect();
    found.rows.sort_by_key(|row| (std::cmp::Reverse(row.weight.rank()), row.id));
    found.rows.truncate(limit as usize);
    found
}

impl<S: QuerySupport> Shoal<S> {
    /// Ask every member for a table's largest partitions, or for those its queries name most from now on
    ///
    /// The largest are found by a pass over each member's index of the table, and the busiest are counted from when
    /// the members are asked, so this takes as long as the ask says. A member the cluster holds down is not asked,
    /// and is named as unreached. Dropping what this returns leaves the members to finish: they stop early only
    /// once this client's connection is gone.
    ///
    /// # Arguments
    ///
    /// * `ask` - The table, what its partitions are ranked by, and how many to say
    ///
    /// # Errors
    ///
    /// Fails if the ask is out of bounds, if the cluster has not activated [`PARTITIONS_WIRE_VERSION`], if this
    /// client may not scan the table, and with the first member's error if no member answered.
    #[instrument(name = "Shoal::partitions", skip_all, err(Debug))]
    pub async fn partitions(&self, ask: PartitionsAsk) -> Result<ClusterPartitions, Errors> {
        if let Some(why) = ask.refusal() {
            return Err(Errors::Config(why));
        }
        // a member's own busiest may not be the cluster's, so each is asked for more than are shown
        let (each, takes) = match ask.by {
            PartitionsBy::Bytes { within_ms } => (ask.limit, within_ms),
            PartitionsBy::Queries { window_ms } => {
                (ask.limit.saturating_mul(4).clamp(LEAST_BY_QUERIES, PARTITIONS_MAX_LIMIT), window_ms)
            }
        };
        let gate = Gate {
            wire: PARTITIONS_WIRE_VERSION,
            what: "a table's largest and busiest partitions are said",
        };
        let wait = Duration::from_millis(u64::from(takes)) + ANSWER_WAIT;
        let kind = AdminKind::Partitions(PartitionsAsk { limit: each, ..ask });
        let (answers, unreached) = self
            .ask_members(kind, false, gate, wait, serde_json::from_value::<PartitionsAnswer>)
            .await?;
        Ok(fold(answers, unreached, ask.limit))
    }

    /// Run a SHQL `SHOW LARGEST PARTITIONS OF` or `SHOW BUSIEST PARTITIONS OF`
    ///
    /// Each partition is drawn as the statement's row by [`ShqlShow::row`].
    ///
    /// # Arguments
    ///
    /// * `show` - The statement, from `ShqlShow::parse`
    /// * `within` - How long a pass over the partitions may take, which a count has no use for
    ///
    /// # Errors
    ///
    /// As [`Shoal::partitions`] does.
    pub async fn show_shql(&self, show: &ShqlShow, within: Duration) -> Result<ClusterPartitions, Errors> {
        self.partitions(show.ask(within)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal_proto::shared::protocol::partitions::PartitionWeight;
    use uuid::Uuid;

    /// A partition as a member says it
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    /// * `key` - Its key, where the member read it
    /// * `weight` - How much it has there
    fn row(id: u64, key: Option<&str>, weight: PartitionWeight) -> PartitionRow {
        PartitionRow { id, key: key.map(|key| vec![key.to_owned()]), weight }
    }

    /// Three copies of a partition are as large as the largest, not as all of them, and one member's key names it
    #[test]
    fn copies_are_one_partition() {
        let nodes: Vec<NodeId> = (1..=3).map(|at| NodeId(Uuid::from_u128(at))).collect();
        let said = |rows, tablets_left| PartitionsAnswer { rows, tablets_left, silent_shards: vec![4], ..PartitionsAnswer::default() };
        let bytes = PartitionWeight::Bytes;
        let answers = vec![
            (nodes[0], said(vec![row(1, None, bytes(100)), row(2, Some("b"), bytes(70))], 0)),
            (nodes[1], said(vec![row(1, Some("a"), bytes(90)), row(3, Some("c"), bytes(80))], 5)),
        ];
        let found = fold(answers, vec![(nodes[2], "gone".to_owned())], 2);
        assert_eq!(found.rows, [row(1, Some("a"), bytes(100)), row(3, Some("c"), bytes(80))]);
        assert_eq!(found.tablets_left, [(nodes[1], 5)]);
        assert_eq!(found.silent_shards, [(nodes[0], 4), (nodes[1], 4)]);
        assert_eq!(found.unreached, [(nodes[2], "gone".to_owned())]);
        assert_eq!(found.undercount, 0);
    }

    /// A partition's queries are every member's, and what members may have missed of it is said
    #[test]
    fn queries_are_added_over_the_members() {
        let nodes: Vec<NodeId> = (1..=2).map(|at| NodeId(Uuid::from_u128(at))).collect();
        let queries = |reads, writes| PartitionWeight::Queries { reads, writes };
        let said = |rows, window_ms| PartitionsAnswer { rows, window_ms, undercount: 1, left_out: 3, ..PartitionsAnswer::default() };
        let first = (nodes[0], said(vec![row(1, None, queries(5, 0)), row(2, None, queries(4, 0))], 1000));
        let second = (nodes[1], said(vec![row(2, None, queries(2, 6))], 1002));
        let found = fold(vec![first.clone(), second], Vec::new(), 10);
        assert_eq!(found.rows, [row(2, None, queries(6, 6)), row(1, None, queries(5, 0))]);
        assert_eq!((found.window_ms, found.undercount), (1002, 8));
        // one member alone left out nothing that another may have said
        assert_eq!(fold(vec![first], Vec::new(), 10).undercount, 1);
    }
}
