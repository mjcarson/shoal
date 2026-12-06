//! What a control member records about its elections and its consensus answers
//!
//! A cluster's start under load once went fifteen seconds with no control leader, both voters
//! reachable, and nothing it printed could say whether the voters stood and split, granted votes
//! answered too late to count, or followed a leader that committed nothing (item 432). This keeps
//! what tells those apart, on the control thread and off every data path: each change of the
//! member's standing in its group, how long each consensus request took to answer on either end of
//! the lane, and how long granting a vote took to make durable. The pool reads it whole as a
//! [`ControlMetricsView`].

use openraft::RaftMetrics;
use serde::{Deserialize, Serialize};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use super::stats::now_ms;
use super::types::ControlConfig;
use crate::shared::identity::NodeId;

/// How many changes of standing a member keeps, the oldest dropped first
///
/// An election is a few changes, so this holds the last dozen or so elections: enough to read a
/// fifteen second window of them, a few kilobytes at most.
pub const KEPT_TRANSITIONS: usize = 64;

/// How long a vote's durable save may take before it is counted late
///
/// openraft's lowest election timeout, 150 ms, which the control group runs and which is all the
/// time a candidate gives a vote's answer: a grant saved slower than that cannot reach the
/// candidate in time.
pub const VOTE_SAVE_BUDGET: Duration = Duration::from_millis(150);

/// A member's standing in its control group at one moment
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlTransition {
    /// When it was seen, in milliseconds since the epoch
    pub at_ms: u64,
    /// The member's role: leader, candidate, follower, learner or shutdown
    pub state: String,
    /// The term it is at
    pub term: u64,
    /// The term of the vote it holds
    pub vote_term: u64,
    /// Whom it voted for, or whom it follows once the vote is committed
    pub vote_node: NodeId,
    /// Whether that vote was granted by a quorum, so the node named leads
    pub vote_committed: bool,
    /// The leader it knows, if any
    pub leader: Option<NodeId>,
    /// The last index its log holds
    pub last_log_index: Option<u64>,
    /// The last index it knows committed, which its state machine may apply
    pub committed: Option<u64>,
    /// The last index a quorum acknowledged, as its leader last said
    pub cluster_committed: Option<u64>,
    /// The voters of the configuration in effect, every one of a joint configuration's halves
    pub voters: Vec<NodeId>,
    /// Whether that configuration is joint, a change half way through
    pub joint: bool,
}

impl ControlTransition {
    /// The standing a group's metrics describe
    ///
    /// # Arguments
    ///
    /// * `metrics` - The group's metrics
    /// * `at_ms` - When they were seen, in milliseconds since the epoch
    #[must_use]
    pub fn of(metrics: &RaftMetrics<ControlConfig>, at_ms: u64) -> Self {
        // the membership in effect, which is the one an election is held under
        let membership = metrics.membership_config.membership();
        ControlTransition {
            at_ms,
            state: format!("{:?}", metrics.state).to_lowercase(),
            term: metrics.current_term,
            vote_term: metrics.vote.leader_id().term,
            vote_node: metrics.vote.leader_id().node_id,
            vote_committed: metrics.vote.is_committed(),
            leader: metrics.current_leader,
            last_log_index: metrics.last_log_index,
            committed: metrics.local_committed.as_ref().map(|log_id| log_id.index),
            cluster_committed: metrics.cluster_committed.as_ref().map(|log_id| log_id.index),
            voters: membership.voter_ids().collect(),
            joint: membership.get_joint_config().len() > 1,
        }
    }

    /// Whether another moment's standing is the same as this one's, its log aside
    ///
    /// The log grows with every append and the commit with every quorum, neither of which is a
    /// change of standing; recording them would fill the record in a second on a busy leader.
    ///
    /// # Arguments
    ///
    /// * `other` - The other moment's standing
    #[must_use]
    pub fn same_standing(&self, other: &ControlTransition) -> bool {
        self.state == other.state
            && self.term == other.term
            && self.vote_term == other.vote_term
            && self.vote_node == other.vote_node
            && self.vote_committed == other.vote_committed
            && self.leader == other.leader
            && self.voters == other.voters
            && self.joint == other.joint
    }
}

/// How the requests of one kind were answered, on one end of the control lane
///
/// On the answering end, `late` counts answers that took longer than their asker said it would
/// wait, which the asker threw away; on the asking end, requests given up at their budget with no
/// answer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerTimes {
    /// How many were answered or given up
    pub count: u64,
    /// How many took past their budget
    pub late: u64,
    /// The slowest, in microseconds
    pub slowest_us: u64,
    /// When the slowest ended, in milliseconds since the epoch
    pub slowest_at_ms: u64,
    /// When the last late one ended, in milliseconds since the epoch
    pub last_late_at_ms: u64,
}

impl AnswerTimes {
    /// Count one request
    ///
    /// # Arguments
    ///
    /// * `took` - How long it took, to its answer or to being given up
    /// * `late` - Whether that was past its budget
    /// * `at_ms` - When it ended, in milliseconds since the epoch
    pub fn note(&mut self, took: Duration, late: bool, at_ms: u64) {
        // every request counts once
        self.count += 1;
        // the slowest, and when it was
        let took_us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        if took_us >= self.slowest_us {
            self.slowest_us = took_us;
            self.slowest_at_ms = at_ms;
        }
        // and the late ones
        if late {
            self.late += 1;
            self.last_late_at_ms = at_ms;
        }
    }
}

/// What one control member records, shared by its loop, its network, its listener and its log
///
/// Every holder is on the control thread, so cells are the whole of what sharing it needs.
#[derive(Debug, Default)]
pub struct ElectionRecord {
    /// The changes of standing, oldest first
    transitions: RefCell<VecDeque<ControlTransition>>,
    /// How many changes were dropped off the front
    dropped: Cell<u64>,
    /// How this member answered its peers' consensus requests, by kind
    answered: RefCell<BTreeMap<&'static str, AnswerTimes>>,
    /// How its peers answered its own, by kind
    asked: RefCell<BTreeMap<&'static str, AnswerTimes>>,
    /// How long making a vote durable took
    vote_saves: RefCell<AnswerTimes>,
}

impl ElectionRecord {
    /// Note the group's metrics, keeping them if the member's standing changed
    ///
    /// # Arguments
    ///
    /// * `metrics` - The group's metrics
    pub fn observe(&self, metrics: &RaftMetrics<ControlConfig>) {
        // the standing now
        let now = ControlTransition::of(metrics, now_ms());
        let mut transitions = self.transitions.borrow_mut();
        // the same standing as the last kept is no change
        if transitions.back().is_some_and(|last| last.same_standing(&now)) {
            return;
        }
        // the oldest goes once the record is full
        if transitions.len() >= KEPT_TRANSITIONS {
            transitions.pop_front();
            self.dropped.set(self.dropped.get() + 1);
        }
        transitions.push_back(now);
    }

    /// Note how long this member took to answer a peer's consensus request
    ///
    /// # Arguments
    ///
    /// * `kind` - The request's kind
    /// * `took` - From its arrival to its answer
    /// * `budget` - How long its asker said it would wait
    pub fn answered(&self, kind: &'static str, took: Duration, budget: Duration) {
        // past the asker's wait, the answer was thrown away
        self.answered
            .borrow_mut()
            .entry(kind)
            .or_default()
            .note(took, took > budget, now_ms());
    }

    /// Note how a peer answered this member's consensus request
    ///
    /// # Arguments
    ///
    /// * `kind` - The request's kind
    /// * `took` - From its sending to its answer, or to its budget
    /// * `timed_out` - Whether it was given up at its budget with no answer
    pub fn asked(&self, kind: &'static str, took: Duration, timed_out: bool) {
        // a request given up with no answer is the asking end's late one
        self.asked
            .borrow_mut()
            .entry(kind)
            .or_default()
            .note(took, timed_out, now_ms());
    }

    /// Note how long making a vote durable took
    ///
    /// # Arguments
    ///
    /// * `took` - From the save's start to its end
    pub fn vote_saved(&self, took: Duration) {
        // past the lowest election timeout, the grant could not reach its candidate in time
        self.vote_saves
            .borrow_mut()
            .note(took, took > VOTE_SAVE_BUDGET, now_ms());
    }

    /// Everything recorded, with the standing the group's metrics describe now
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `metrics` - The group's metrics, if any have been seen
    #[must_use]
    pub fn view(&self, node: NodeId, metrics: Option<&RaftMetrics<ControlConfig>>) -> ControlMetricsView {
        // the moment it is read
        let at_ms = now_ms();
        // a map keyed by kind, as the view names them
        let by_name = |map: &BTreeMap<&'static str, AnswerTimes>| {
            map.iter()
                .map(|(kind, times)| ((*kind).to_string(), times.clone()))
                .collect::<BTreeMap<String, AnswerTimes>>()
        };
        ControlMetricsView {
            node,
            at_ms,
            now: metrics.map(|metrics| ControlTransition::of(metrics, at_ms)),
            applied: metrics.and_then(|metrics| metrics.last_applied.as_ref().map(|id| id.index)),
            learners: metrics
                .map(|metrics| metrics.membership_config.membership().learner_ids().collect())
                .unwrap_or_default(),
            millis_since_quorum_ack: metrics
                .and_then(|metrics| metrics.last_quorum_acked.as_ref())
                .map(|acked| u64::try_from(acked.elapsed().as_millis()).unwrap_or(u64::MAX)),
            matched: metrics
                .and_then(|metrics| metrics.replication.as_ref())
                .map(|replication| {
                    replication
                        .iter()
                        .map(|(peer, matched)| (*peer, matched.as_ref().map(|id| id.index)))
                        .collect()
                })
                .unwrap_or_default(),
            transitions: self.transitions.borrow().iter().cloned().collect(),
            dropped_transitions: self.dropped.get(),
            answered: by_name(&self.answered.borrow()),
            asked: by_name(&self.asked.borrow()),
            vote_saves: self.vote_saves.borrow().clone(),
        }
    }
}

/// A control member's elections and consensus answers, as the pool reads them
///
/// For a test or an operator reading why a group named no leader: whether its members stood and
/// how often, whether the votes they granted were answered in time, and whether a leader stood
/// that heard its followers ([item 432](../../../../docs/src/appendix/known-issues.md)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControlMetricsView {
    /// The member reporting
    pub node: NodeId,
    /// When it was read, in milliseconds since the epoch
    pub at_ms: u64,
    /// Its standing now, if its group has reported any metrics yet
    pub now: Option<ControlTransition>,
    /// The last index it applied
    pub applied: Option<u64>,
    /// The learners of the configuration in effect
    pub learners: Vec<NodeId>,
    /// On a leader, how long since a quorum last acknowledged it
    pub millis_since_quorum_ack: Option<u64>,
    /// On a leader, the last index each follower matched
    pub matched: BTreeMap<NodeId, Option<u64>>,
    /// Its changes of standing, oldest first
    pub transitions: Vec<ControlTransition>,
    /// How many older changes were dropped from the record
    pub dropped_transitions: u64,
    /// How it answered its peers' consensus requests, by kind
    pub answered: BTreeMap<String, AnswerTimes>,
    /// How its peers answered its own, by kind
    pub asked: BTreeMap<String, AnswerTimes>,
    /// How long making its votes durable took
    pub vote_saves: AnswerTimes,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A standing with these fields and everything else at rest
    ///
    /// # Arguments
    ///
    /// * `term` - Its term
    /// * `last_log_index` - Its last log index
    fn standing(term: u64, last_log_index: u64) -> ControlTransition {
        ControlTransition {
            at_ms: 0,
            state: "follower".to_string(),
            term,
            vote_term: term,
            vote_node: NodeId::default(),
            vote_committed: false,
            leader: None,
            last_log_index: Some(last_log_index),
            committed: None,
            cluster_committed: None,
            voters: Vec::new(),
            joint: false,
        }
    }

    /// A log that grew is the same standing, and a term that moved is not
    #[test]
    fn a_standing_changes_with_its_term_and_never_with_its_log() {
        let first = standing(3, 10);
        // the log alone moved
        assert!(first.same_standing(&standing(3, 11)));
        // the term moved
        assert!(!first.same_standing(&standing(4, 10)));
    }

    /// The slowest answer and the late ones are counted, and the slowest keeps its moment
    #[test]
    fn answer_times_keep_the_slowest_and_count_the_late() {
        let mut times = AnswerTimes::default();
        times.note(Duration::from_millis(20), false, 1);
        times.note(Duration::from_millis(200), true, 2);
        times.note(Duration::from_millis(30), false, 3);
        assert_eq!(times.count, 3);
        assert_eq!(times.late, 1);
        assert_eq!(times.slowest_us, 200_000);
        assert_eq!(times.slowest_at_ms, 2);
        assert_eq!(times.last_late_at_ms, 2);
    }

    /// An answer past its asker's budget is late on the answering end, and one inside it is not
    #[test]
    fn an_answer_past_its_askers_budget_is_late() {
        let record = ElectionRecord::default();
        record.answered("vote", Duration::from_millis(200), Duration::from_millis(150));
        record.answered("vote", Duration::from_millis(100), Duration::from_millis(150));
        let view = record.view(NodeId::default(), None);
        assert_eq!(view.answered["vote"].count, 2);
        assert_eq!(view.answered["vote"].late, 1);
        // no metrics seen, so no standing
        assert!(view.now.is_none());
    }
}
