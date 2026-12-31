//! The progress check, beside the oracles
//!
//! The oracles are about safety. W26 adds one check about progress
//! ([W26](../../../docs/src/future-work/volumes/model.md#what-it-checks)): with the network healed
//! and no crash for a bound, every write is answered, every takeover completes and every marked
//! position is rebuilt. A generated run names the step its faults stop at; the check finds the
//! first step at or after it with the network whole and every node up, and from there (or from its
//! own start, if later) each write, takeover and mark has `progress_bound` steps. One whose bound
//! runs past the end of the run is not judged. A run that breaks one records the bound it broke, not
//! a property.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::volume::group::GroupCommand;
use crate::volume::history::{Fact, OpKind};
use crate::volume::row::RowCommand;
use crate::volume::truth::Truth;

/// A progress bound a run broke
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeProgressFailure {
    /// Which bound: `write`, `takeover` or `mark`
    pub bound: String,
    /// Its limit, in steps
    pub limit: u64,
    /// What happened, never naming a step
    pub detail: String,
}

/// Judge a run's calm phase against the progress bounds
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn judge_progress(truth: &Truth) -> Option<VolumeProgressFailure> {
    let params = truth.params;
    let layout = truth.layout();
    // a run with no calm phase promises no progress
    if params.calm_from == 0 {
        return None;
    }
    let limit = u64::from(params.progress_bound);
    let calm = u64::from(params.calm_from);
    // the first step at or after the calm with the network whole and every node up
    let mut candidates: BTreeSet<u64> = BTreeSet::from([calm]);
    candidates.extend(truth.split_changes().into_iter().filter(|step| *step >= calm));
    candidates.extend(truth.node_changes().into_iter().filter(|step| *step >= calm));
    let settled = candidates
        .into_iter()
        .find(|step| !truth.split_at(*step) && layout.node_ids().into_iter().all(|node| truth.up_at(node, *step)))?;
    // the step each piece of work begun at a step must be done by
    let due = |start: u64| start.max(settled) + limit;
    let failure = |bound: &str, detail: String| {
        Some(VolumeProgressFailure {
            bound: bound.to_string(),
            limit,
            detail,
        })
    };
    // every write and discard is answered
    for (op, record) in truth.ops() {
        if !matches!(record.kind, OpKind::Write { .. } | OpKind::Discard { .. }) {
            continue;
        }
        let deadline = due(record.invoke);
        if deadline >= truth.end {
            continue;
        }
        if record.complete.is_none_or(|step| step > deadline) {
            return failure(
                "write",
                format!("{:?} {} was not answered within {limit} steps of the calm or its start", record.kind, op.0),
            );
        }
    }
    let facts = &truth.history.facts;
    for (step, fact) in facts {
        match fact {
            // every committed takeover of a writer still running completes
            Fact::RowCommitted { volume, cmd: RowCommand::Takeover { writer, .. }, .. } => {
                let deadline = due(*step);
                if deadline >= truth.end {
                    continue;
                }
                let finished = facts.iter().any(|(at, other)| {
                    *at <= deadline
                        && match other {
                            // it completed, its process died, or it was superseded or detached
                            Fact::TakeoverComplete { writer: done, .. } => done == writer,
                            Fact::WriterCrashed { writer: dead } => dead == writer,
                            Fact::RowCommitted { volume: other_volume, cmd: later, .. } => {
                                *at > *step
                                    && other_volume == volume
                                    && matches!(later, RowCommand::Attach { .. } | RowCommand::Takeover { .. } | RowCommand::Detach { .. })
                            }
                            _ => false,
                        }
                });
                if !finished {
                    return failure(
                        "takeover",
                        format!("writer {}'s takeover of volume {} did not complete within {limit} steps", writer.0, volume.0),
                    );
                }
            }
            // every committed mark is lifted
            Fact::GroupCommitted { group, cmd: GroupCommand::Mark { pg, pos, .. } } => {
                let deadline = due(*step);
                if deadline >= truth.end {
                    continue;
                }
                let lifted = truth
                    .group_timeline(*group)
                    .versions()
                    .iter()
                    .any(|(at, state)| *at > *step && *at <= deadline && !state.pg(*pg).marks.contains_key(pos));
                if !lifted {
                    return failure(
                        "mark",
                        format!("position {} of group {} was not rebuilt within {limit} steps of its mark", pos.0, pg.0),
                    );
                }
            }
            _ => {}
        }
    }
    None
}
