//! The lane's rules, as the volumes' pages state them
//!
//! W26 makes every rule the review found necessary a setting that turns it off, each with a saved
//! schedule that breaks a property when it is off
//! ([W26](../../../docs/src/future-work/volumes/model.md#the-settings)). The actors implement the
//! safe policy, the rules as written; the thirteen unsafe settings are `x23-schedules`'s to add,
//! each as a knob here whose first variant is the rule. Until then the policy is the safe one alone,
//! and a schedule saves it so that a file from before a knob replays as it did.

use serde::{Deserialize, Serialize};

/// The rules a run is held to
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct VolumePolicy {}

impl VolumePolicy {
    /// The rules as the pages state them
    pub fn safe() -> Self {
        Self {}
    }
}
