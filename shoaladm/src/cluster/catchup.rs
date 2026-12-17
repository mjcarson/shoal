//! Whether a node that came back has caught up, judged by its copies against every other member's
//!
//! A copy's `committed` is the commit its group's leader last sent it, so a node's own
//! committed-to-applied gap (`lag_max`) reads zero until each leader has reached it, and a few
//! entries on most polls under steady writes: it cannot say the node caught up. What can is each
//! of the node's copies' applied index against the commit the other members' copies reported a
//! poll before. A copy that applied what they had committed then is within one poll of its group
//! ([Resolved #209, #379](../../../docs/src/appendix/resolved/bench-catch-up-on-the-victim.md)).
//!
//! The reads are the `Replication` admin read's answer as a node builds it: its node's
//! replication, with every shard's report and every group in it. A read is what its node's shards
//! last reported, up to a detector tick old (500 ms by default), so two nodes' reads of one poll
//! differ by up to a tick of a steady load: the reads judged against are a poll older than the
//! node's own, and a poll is longer than a tick.
//!
//! [`Judge`] is that poll by poll, shared by the bench's catch-up and shoaladm's upgrade, rollback
//! and reconfigure, which wait on a restarted node the same way
//! ([Resolved #483](../../../docs/src/appendix/resolved/upgrade-judged-against-the-others.md)).

use shoal::Shoal;
use shoal::serde_json::Value;
use shoal::shared::protocol::admin::AdminKind;
use shoal::shared::traits::QuerySupport;
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

/// One copy of a group, as a member's `Replication` read reports it
#[derive(Debug, Clone, PartialEq, Eq)]
struct Copy {
    /// The group
    group: u64,
    /// The nodes its members are on, primary first
    members: Vec<Uuid>,
    /// The last index this copy applied
    applied: u64,
    /// The last index this copy was told the group committed
    committed: u64,
    /// Whether the copy's handle is up
    up: bool,
    /// Whether a snapshot is being installed for it
    installing: bool,
}

/// Every copy a member's `Replication` read reports, over every shard
///
/// # Arguments
///
/// * `read` - The member's `Replication` read
fn copies(read: &Value) -> Vec<Copy> {
    read["shards"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|shard| shard["groups"].as_array().into_iter().flatten())
        .filter_map(|group| {
            // a group with no id is no group to judge
            let id = group["group"].as_u64()?;
            // the nodes its members are on, each as its shard address names it
            let members = group["members"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|member| member["node"].as_str().and_then(|node| Uuid::parse_str(node).ok()))
                .collect();
            Some(Copy {
                group: id,
                members,
                applied: group["applied"].as_u64().unwrap_or(0),
                committed: group["committed"].as_u64().unwrap_or(0),
                up: group["up"].as_bool().unwrap_or(false),
                installing: group["installing"].as_bool().unwrap_or(false),
            })
        })
        .collect()
}

/// How many entries a node that came back is behind, judged against every other member, or none
/// while it cannot be judged
///
/// It is the most entries any of its copies applied short of the largest commit the other
/// members' copies of that group reported, read a poll before its own; zero is caught up. A copy
/// installing a snapshot is at least one behind. It cannot be judged while:
///
/// - the node has reported no shard, or has groups still starting;
/// - a group the other members say it hosts is missing from its report, or its copy is not up;
/// - a group has members elsewhere and no other member reported a copy of it, which is every
///   such group when nothing answered for the other members.
///
/// A group whose every member is on the node is judged by its own commit, since no other copy
/// can say more. So a node whose every group lives on it alone, as a one-node deployment's do, is
/// judged with no other member read at all
/// ([Resolved #483](../../../docs/src/appendix/resolved/upgrade-judged-against-the-others.md)).
///
/// # Arguments
///
/// * `node` - The node that came back
/// * `itself` - Its own `Replication` read
/// * `others` - The other members' `Replication` reads, taken a poll before its own
#[must_use]
pub fn behind(node: Uuid, itself: &Value, others: &[Value]) -> Option<u64> {
    // a node that has not reported a shard, or still starts a group, is not back yet
    let shards = itself["shards"].as_array()?;
    if shards.is_empty() || itself["starting"].as_u64().unwrap_or(0) > 0 {
        return None;
    }
    // the largest commit the other members' copies reported for each group, and the groups they
    // say this node hosts a copy of
    let mut committed: BTreeMap<u64, u64> = BTreeMap::new();
    let mut expected = Vec::new();
    for copy in others.iter().flat_map(copies) {
        let largest = committed.entry(copy.group).or_insert(0);
        *largest = (*largest).max(copy.committed);
        if copy.members.contains(&node) {
            expected.push(copy.group);
        }
    }
    // this node's own copies, by group
    let own: BTreeMap<u64, Copy> = copies(itself).into_iter().map(|copy| (copy.group, copy)).collect();
    // every group the others say it hosts has to be in its report
    if expected.iter().any(|group| !own.contains_key(group)) {
        return None;
    }
    // the most entries any of its copies is short of what the others committed
    let mut worst = 0;
    for (group, copy) in &own {
        // a copy whose handle is not up says nothing of where it is
        if !copy.up {
            return None;
        }
        let reference = match committed.get(group) {
            Some(largest) => *largest,
            // a group with no member elsewhere is judged by its own commit
            None if copy.members.iter().all(|member| *member == node) => copy.committed,
            // one with members elsewhere that none of them reported cannot be judged
            None => return None,
        };
        let mut gap = reference.saturating_sub(copy.applied);
        // a copy installing a snapshot has not caught up, whatever its applied index says
        if copy.installing {
            gap = gap.max(1);
        }
        worst = worst.max(gap);
    }
    Some(worst)
}

/// Judges a node that came back, poll by poll, against what the other members' copies had
/// committed a poll before
///
/// Each poll reads every other member, then the node, and judges the node against the others'
/// reads from the poll before ([`behind`]), keeping this poll's for the next. So the first poll is
/// never judged, and the reads judged against are always a poll older than the node's own, which
/// holds only while a poll is longer than a member's report tick (500 ms by default).
#[derive(Debug, Clone)]
pub struct Judge {
    /// The node that came back
    node: Uuid,
    /// What the other members that answered reported at the poll before, once there was one
    earlier: Option<Vec<Value>>,
}

impl Judge {
    /// A judge of a node that came back, with no poll taken yet
    ///
    /// # Arguments
    ///
    /// * `node` - The node that came back
    #[must_use]
    pub fn new(node: Uuid) -> Self {
        Judge { node, earlier: None }
    }

    /// Judge one poll from its reads, and keep the other members' for the next poll
    ///
    /// The node's own read is judged against the other members' reads of the poll before, never
    /// against `others_now`, so the first poll, or one whose own read failed, is unjudged.
    ///
    /// # Arguments
    ///
    /// * `others_now` - The `Replication` reads of the other members that answered at this poll
    /// * `own` - The node's own `Replication` read at this poll, if it answered
    pub fn judge(&mut self, others_now: Vec<Value>, own: Option<&Value>) -> Option<u64> {
        // the node against what the others had committed at the poll before, if both were read
        let gap = match (&self.earlier, own) {
            (Some(earlier), Some(own)) => behind(self.node, own, earlier),
            _ => None,
        };
        // and the others as they are now, for the next poll to judge against
        self.earlier = Some(others_now);
        gap
    }

    /// Take one poll: read every other member, then the node, and judge it
    ///
    /// A member that does not answer is left out of this poll, so a group it alone holds a copy
    /// of elsewhere leaves the next poll unjudged. The node itself is read only once there is a
    /// poll before to judge it against.
    ///
    /// # Arguments
    ///
    /// * `itself` - An admin client of the node that came back
    /// * `others` - Admin clients of the other members
    pub async fn sample<S>(&mut self, itself: &Arc<Shoal<S>>, others: &[Arc<Shoal<S>>]) -> Option<u64>
    where
        S: QuerySupport + Send + Sync + 'static,
    {
        // every other member that answers, read now for the next poll to judge against
        let mut now = Vec::with_capacity(others.len());
        for other in others {
            if let Ok(read) = super::read(other, AdminKind::Replication).await {
                now.push(read);
            }
        }
        // the node's own copies, read after the others and only once there is a poll to judge by
        let own = if self.earlier.is_some() {
            super::read(itself, AdminKind::Replication).await.ok()
        } else {
            None
        };
        // judged against the poll before, keeping this poll's reads for the next
        self.judge(now, own.as_ref())
    }
}

#[cfg(test)]
pub(crate) mod fixtures {
    //! `Replication` reads as a node builds them, for the tests here and the upgrade's

    use shoal::serde_json::{json, Value};
    use uuid::Uuid;

    /// A copy of a group as a node's `Replication` read reports it: up, not installing
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `members` - The nodes its members are on
    /// * `applied` - The last index the copy applied
    /// * `committed` - The last index it was told the group committed
    pub(crate) fn copy(group: u64, members: &[Uuid], applied: u64, committed: u64) -> Value {
        // each member as the shard address the report names it by
        let members: Vec<Value> = members
            .iter()
            .map(|node| json!({ "node": node.to_string(), "shard": 1 }))
            .collect();
        json!({
            "group": group,
            "members": members,
            "leader": null,
            "is_leader": false,
            "applied": applied,
            "committed": committed,
            "last_log": committed,
            "up": true,
            "installing": false,
        })
    }

    /// A node's `Replication` read of one shard holding these copies, with nothing starting
    ///
    /// # Arguments
    ///
    /// * `groups` - The copies its shard reports
    pub(crate) fn read(groups: Vec<Value>) -> Value {
        // the node's own gap, as each copy reports it
        let lag_max = groups
            .iter()
            .map(|group| {
                let committed = group["committed"].as_u64().unwrap_or(0);
                committed.saturating_sub(group["applied"].as_u64().unwrap_or(0))
            })
            .max()
            .unwrap_or(0);
        json!({
            "groups": groups.len(),
            "lag_max": lag_max,
            "installing": 0,
            "starting": 0,
            "shards": [{ "shard": 1, "groups": groups }],
        })
    }

    /// Three nodes, the first the one that came back
    pub(crate) fn nodes() -> [Uuid; 3] {
        [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()]
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{copy, nodes, read};
    use super::{behind, Judge};
    use shoal::serde_json::json;

    /// A node is behind by the most entries any copy applied short of the others' commit
    #[test]
    fn behind_by_the_gap_to_the_others_commit() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        // two groups, the others at 900 and 500; the node at 850 and 100
        let others = [read(vec![copy(1, &all, 900, 900), copy(2, &all, 500, 500)]), read(vec![copy(1, &all, 890, 900), copy(2, &all, 480, 490)])];
        let itself = read(vec![copy(1, &all, 850, 850), copy(2, &all, 100, 100)]);
        // the worse group decides, against the largest commit either member reported
        assert_eq!(behind(back, &itself, &others), Some(400));
    }

    /// A node that applied what the others had committed is caught up, though they moved on since
    #[test]
    fn caught_up_once_it_applied_what_they_committed() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        let others = [read(vec![copy(1, &all, 900, 900)]), read(vec![copy(1, &all, 900, 900)])];
        // applied past what they had committed when they were read
        let itself = read(vec![copy(1, &all, 905, 910)]);
        assert_eq!(behind(back, &itself, &others), Some(0));
        // and exactly at it
        let itself = read(vec![copy(1, &all, 900, 900)]);
        assert_eq!(behind(back, &itself, &others), Some(0));
    }

    /// The members that stayed up lag nothing, which says nothing of the node that came back: the
    /// shape items 209 and 379 measured, a mark of caught up a second after the restart
    #[test]
    fn the_survivors_lag_says_nothing_of_the_victim() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        // the survivors at no lag of their own, as the old catch up read one of them
        let others = [read(vec![copy(1, &all, 60_000, 60_000)]), read(vec![copy(1, &all, 60_000, 60_000)])];
        assert_eq!(others[0]["lag_max"], json!(0));
        // the node that came back, told only of what it was sent: no lag of its own either
        let itself = read(vec![copy(1, &all, 10_000, 10_000)]);
        assert_eq!(itself["lag_max"], json!(0));
        // yet 50,000 entries behind what the group committed
        assert_eq!(behind(back, &itself, &others), Some(50_000));
    }

    /// A group the others say the node hosts and that it does not report, or reports not up, or
    /// a node still starting a group or with no shard reported, cannot be judged
    #[test]
    fn a_group_it_should_host_and_does_not_report_is_unjudged() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        let others = [read(vec![copy(1, &all, 900, 900), copy(2, &all, 500, 500)])];
        // group 2 is missing from its report, though group 1 has caught up
        let itself = read(vec![copy(1, &all, 900, 900)]);
        assert_eq!(behind(back, &itself, &others), None);
        // group 2 is there, its handle not up
        let mut down = copy(2, &all, 500, 500);
        down["up"] = json!(false);
        let itself = read(vec![copy(1, &all, 900, 900), down]);
        assert_eq!(behind(back, &itself, &others), None);
        // every group there and caught up, but another still starting
        let mut starting = read(vec![copy(1, &all, 900, 900), copy(2, &all, 500, 500)]);
        starting["starting"] = json!(1);
        assert_eq!(behind(back, &starting, &others), None);
        // a node that has reported no shard yet
        let empty = json!({ "groups": 0, "lag_max": 0, "starting": 0, "shards": [] });
        assert_eq!(behind(back, &empty, &others), None);
        // and every group there, up and caught up, is judged
        let itself = read(vec![copy(1, &all, 900, 900), copy(2, &all, 500, 500)]);
        assert_eq!(behind(back, &itself, &others), Some(0));
    }

    /// A copy installing a snapshot has not caught up, whatever its applied index says
    #[test]
    fn an_installing_copy_is_never_caught_up() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        let others = [read(vec![copy(1, &all, 900, 900)])];
        let mut installing = copy(1, &all, 900, 900);
        installing["installing"] = json!(true);
        let itself = read(vec![installing]);
        assert_eq!(behind(back, &itself, &others), Some(1));
    }

    /// A group with members elsewhere that no other member reported cannot be judged, nor can a
    /// node when nothing answered for the others
    #[test]
    fn a_group_no_other_copy_answered_is_unjudged() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        // the only member that answered hosts group 1 alone; group 2's other copies said nothing
        let others = [read(vec![copy(1, &all, 900, 900)])];
        let itself = read(vec![copy(1, &all, 900, 900), copy(2, &[back, c], 500, 500)]);
        assert_eq!(behind(back, &itself, &others), None);
        // and nothing read for the others at all, its group having members elsewhere
        let itself = read(vec![copy(1, &all, 900, 900)]);
        assert_eq!(behind(back, &itself, &[]), None);
    }

    /// A node whose every group lives on it alone, as a one-node deployment's do, is judged by
    /// its own commit with no other member read (item 483)
    #[test]
    fn a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read() {
        let [back, _, _] = nodes();
        // two groups on the node alone, one with two entries committed and not applied
        let itself = read(vec![copy(1, &[back], 900, 900), copy(2, &[back], 498, 500)]);
        assert_eq!(behind(back, &itself, &[]), Some(2));
        // and caught up once it applied them
        let itself = read(vec![copy(1, &[back], 900, 900), copy(2, &[back], 500, 500)]);
        assert_eq!(behind(back, &itself, &[]), Some(0));
        // still never while a group starts
        let mut starting = read(vec![copy(1, &[back], 900, 900)]);
        starting["starting"] = json!(1);
        assert_eq!(behind(back, &starting, &[]), None);
    }

    /// A judge never judges its first poll, and judges each later one against the other members'
    /// reads of the poll before, not its own (item 483)
    #[test]
    fn a_judge_reads_the_node_against_the_poll_before() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        let mut judge = Judge::new(back);
        // the first poll: the others at 1,000, and nothing before it to judge the node by
        let first = vec![read(vec![copy(1, &all, 1_000, 1_000)])];
        let itself = read(vec![copy(1, &all, 1_000, 1_000)]);
        assert_eq!(judge.judge(first, Some(&itself)), None);
        // the second: the others moved on to 1,500, the node applied the 1,000 they had committed
        // at the first; judged against the first poll, it is caught up
        let second = vec![read(vec![copy(1, &all, 1_500, 1_500)])];
        assert_eq!(judge.judge(second, Some(&itself)), Some(0));
        // the third: the others at 2,000 and the node still at 1,000; judged against the second
        // poll's 1,500 it is 500 behind, not the 1,000 short of this poll's reads
        let third = vec![read(vec![copy(1, &all, 2_000, 2_000)])];
        assert_eq!(judge.judge(third, Some(&itself)), Some(500));
        // a poll whose own read failed is unjudged, though its others' reads are kept
        let fourth = vec![read(vec![copy(1, &all, 2_500, 2_500)])];
        assert_eq!(judge.judge(fourth, None), None);
        // and the poll after it is judged by them: at 2,500 it is caught up
        let at = read(vec![copy(1, &all, 2_500, 2_500)]);
        assert_eq!(judge.judge(Vec::new(), Some(&at)), Some(0));
    }

    /// A group whose every member is on the node is judged by its own commit
    #[test]
    fn a_group_with_no_copy_elsewhere_is_judged_by_its_own_commit() {
        let [back, b, c] = nodes();
        let all = [back, b, c];
        let others = [read(vec![copy(1, &all, 900, 900)])];
        // group 2 lives on the node alone, two entries committed and not applied
        let itself = read(vec![copy(1, &all, 900, 900), copy(2, &[back], 498, 500)]);
        assert_eq!(behind(back, &itself, &others), Some(2));
        // and caught up once it applied them
        let itself = read(vec![copy(1, &all, 900, 900), copy(2, &[back], 500, 500)]);
        assert_eq!(behind(back, &itself, &others), Some(0));
    }
}
