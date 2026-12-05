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

use shoal::serde_json::Value;
use std::collections::BTreeMap;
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
/// - nothing answered for the other members;
/// - the node has reported no shard, or has groups still starting;
/// - a group the other members say it hosts is missing from its report, or its copy is not up;
/// - a group has members elsewhere and no other member reported a copy of it.
///
/// A group whose every member is on the node is judged by its own commit, since no other copy
/// can say more.
///
/// # Arguments
///
/// * `node` - The node that came back
/// * `itself` - Its own `Replication` read
/// * `others` - The other members' `Replication` reads, taken a poll before its own
#[must_use]
pub fn behind(node: Uuid, itself: &Value, others: &[Value]) -> Option<u64> {
    // with nothing read for the other members there is nothing to judge it against
    if others.is_empty() {
        return None;
    }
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

#[cfg(test)]
mod tests {
    use super::behind;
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
    fn copy(group: u64, members: &[Uuid], applied: u64, committed: u64) -> Value {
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
    fn read(groups: Vec<Value>) -> Value {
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
    fn nodes() -> [Uuid; 3] {
        [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()]
    }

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
        // and nothing read for the others at all
        let itself = read(vec![copy(1, &all, 900, 900)]);
        assert_eq!(behind(back, &itself, &[]), None);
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
