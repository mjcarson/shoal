//! The identifiers the volume model names things by
//!
//! Newtypes over small integers, as the other models' are, so a schedule file stays readable and a
//! slice cannot be handed where a placement group was meant. A host operation's identity is the
//! tablet model's [`OpId`] and a node is its [`NodeId`]; everything here is the writer lane's own
//! vocabulary ([W16](../../../docs/src/future-work/volumes/volumes-and-rows.md) to
//! [W21](../../../docs/src/future-work/volumes/snapshots-and-clones.md)).

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ids::NodeId;

/// A volume, numbered from zero
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VolumeIx(pub u8);

/// A stripe of a volume, numbered from zero within it
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StripeIx(pub u8);

/// A stripe of one volume: what a lane chunk's identity names, beside its allocation count
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StripeRef {
    /// The volume
    pub volume: VolumeIx,
    /// The stripe within it
    pub stripe: StripeIx,
}

impl StripeRef {
    /// Name a stripe of a volume
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `stripe` - The stripe within it
    pub const fn new(volume: VolumeIx, stripe: StripeIx) -> Self {
        Self { volume, stripe }
    }
}

impl fmt::Display for StripeRef {
    /// Written as `v0/s1`
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}/s{}", self.volume.0, self.stripe.0)
    }
}

/// A 4 KiB block of a stripe, numbered from zero within it
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BlockIx(pub u8);

/// A tract of a volume: a run of stripes one bit of the row's bitmap covers
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Tract(pub u8);

/// A placement group, whose positions every stripe placed in it shares
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PgIx(pub u8);

/// A tablet group of the stripe table, holding some placement groups' state and every volume's bar
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GroupIx(pub u8);

/// A position in a placement group
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Pos(pub u8);

/// A slice: one device's share of the pool, the holder of one chunk of every stripe placed on it
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SliceId(pub u8);

/// A host outside the cluster, where a writer runs
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HostId(pub u8);

/// A writer process: one attachment's server, whatever writer number the row gives it
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WriterId(pub u8);

/// A writer number: raised by every attach and takeover, never reused, never lowered
/// ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md))
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(transparent)]
pub struct WriterNo(pub u32);

impl WriterNo {
    /// The number after this one
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// A write number, counting from one under each writer number
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(transparent)]
pub struct WriteNo(pub u32);

/// A block's label: the writer number and write number of the write that left it
///
/// Labels compare as pairs, writer number first, which the field order gives the derived order
/// ([W17](../../../docs/src/future-work/volumes/writer-lane.md#overlapping-writes)). `(0, 0)` is
/// a block never written, which reads as zeros.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Label {
    /// The writer number
    pub writer: WriterNo,
    /// The write number under it
    pub write: WriteNo,
}

impl Label {
    /// A block never written
    pub const ABSENT: Label = Label {
        writer: WriterNo(0),
        write: WriteNo(0),
    };

    /// Name a label
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer number
    /// * `write` - The write number under it
    pub const fn new(writer: u32, write: u32) -> Self {
        Self {
            writer: WriterNo(writer),
            write: WriteNo(write),
        }
    }

    /// Whether this is a block never written
    pub fn is_absent(self) -> bool {
        self == Label::ABSENT
    }
}

impl fmt::Display for Label {
    /// Written as `writer.write`, the way the pages write it
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.writer.0, self.write.0)
    }
}

/// A placement group's epoch, which every move's begin, switch and abort moves
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(transparent)]
pub struct Epoch(pub u32);

impl Epoch {
    /// The epoch after this one
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// A stripe's allocation count, moved by every whole discard of it
/// ([W19](../../../docs/src/future-work/volumes/lane-chunks.md#the-allocation-count))
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(transparent)]
pub struct AllocCount(pub u32);

impl AllocCount {
    /// The count after this one
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// A snapshot of a volume, numbered from zero in the order its row committed them
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SnapshotIx(pub u8);

/// Where an actor runs, which a partition puts on one side or the other
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    /// A node of the cluster: its slices, and its replicas of tablet groups
    Node(NodeId),
    /// A host outside the cluster, where a writer runs
    Host(HostId),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Labels compare writer number first, so a new writer's first write beats any of the old one's
    #[test]
    fn labels_compare_writer_number_first() {
        // a later writer's first write is above every write of the one before it
        assert!(Label::new(8, 1) > Label::new(7, 9_999));
        // within one writer number the higher write number wins
        assert!(Label::new(7, 1_043) > Label::new(7, 1_042));
        // and a block never written is below every write
        assert!(Label::ABSENT < Label::new(1, 1));
        assert!(Label::ABSENT.is_absent());
    }
}
