//! The rows of a grid that were deleted, or are being, and why any was not
//!
//! A deleted row stays in its grid, struck through, so no row moves as the answers come and its values can still be
//! copied into a form.

use std::collections::BTreeMap;
use std::time::Instant;
use uuid::Uuid;

use super::round::Round;

/// What has become of a row's delete
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteState {
    /// It was sent, and has yet to be answered
    Sending,
    /// It landed, and the row is gone
    Deleted,
    /// It did not land, or is not known to have, and why
    Refused(String),
}

/// Every row of a grid a delete was sent for, by its number
#[derive(Debug, Clone, Default)]
pub struct Deletes {
    /// What became of each
    rows: BTreeMap<u64, DeleteState>,
    /// The deletes being sent, if any are
    round: Option<Round>,
}

impl Deletes {
    /// What became of a row's delete, if one was sent for it
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number
    #[must_use]
    pub fn at(&self, row: u64) -> Option<&DeleteState> {
        self.rows.get(&row)
    }

    /// Whether a row was deleted
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number
    #[must_use]
    pub fn deleted(&self, row: u64) -> bool {
        self.at(row) == Some(&DeleteState::Deleted)
    }

    /// How many rows were deleted, from one on
    ///
    /// # Arguments
    ///
    /// * `first` - The number of the first row counted, those before it no longer held
    #[must_use]
    pub fn gone(&self, first: u64) -> u64 {
        self.rows.range(first..).filter(|(_, state)| **state == DeleteState::Deleted).count() as u64
    }

    /// Those that landed, and none that was refused or is yet to be answered
    pub(super) fn landed(&self) -> Self {
        let landed = self.rows.iter().filter(|(_, state)| **state == DeleteState::Deleted);
        Deletes { rows: landed.map(|(row, state)| (*row, state.clone())).collect(), round: None }
    }

    /// Mark rows as sent, returning the round their outcomes come under
    ///
    /// # Arguments
    ///
    /// * `rows` - Their numbers
    pub fn sent(&mut self, rows: &[u64]) -> Uuid {
        self.rows.extend(rows.iter().map(|row| (*row, DeleteState::Sending)));
        let round = Round::sent("delete", "deleted", rows.len());
        let id = round.id();
        self.round = Some(round);
        id
    }

    /// When the deletes being sent were, and what to say of them, if any are
    #[must_use]
    pub fn sending(&self) -> Option<(Instant, String)> {
        self.round.as_ref().map(Round::sending)
    }

    /// Whether an outcome is of the deletes being waited for
    ///
    /// # Arguments
    ///
    /// * `round` - The round it came under
    #[must_use]
    pub fn waits_for(&self, round: Uuid) -> bool {
        self.round.as_ref().is_some_and(|waited| waited.id() == round)
    }

    /// Take in what came of a row's delete, returning what to say once every row has been answered, and whether any
    /// went other than it should have
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number
    /// * `outcome` - Whether it landed, or why it did not
    pub fn settle(&mut self, row: u64, outcome: &Result<(), String>) -> Option<(String, bool)> {
        let round = self.round.as_mut()?;
        round.answered(outcome.is_ok(), outcome.as_ref().err().map(|why| format!("row {row}: {why}")));
        let state = match outcome {
            Ok(()) => DeleteState::Deleted,
            Err(why) => DeleteState::Refused(why.clone()),
        };
        self.rows.insert(row, state);
        // the rest are still waited for
        if self.rows.values().any(|state| *state == DeleteState::Sending) {
            return None;
        }
        self.round.take().map(Round::summary)
    }

    /// Stop waiting for the deletes being sent, which may still land, returning whether any were
    pub fn stop_waiting(&mut self) -> bool {
        if self.round.take().is_none() {
            return false;
        }
        // nothing says whether they did, so each says that
        for state in self.rows.values_mut().filter(|state| **state == DeleteState::Sending) {
            *state = DeleteState::Refused("nobody waited for its answer, so it may still be deleted".to_owned());
        }
        true
    }
}
