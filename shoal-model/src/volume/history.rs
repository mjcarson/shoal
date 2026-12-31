//! The history: every operation the hosts, the operators and the drivers asked for, what each was
//! told, and the facts the oracles judge them by
//!
//! A write acknowledged names the label it was given; a read names the label it returned and where
//! from. Beside the operations, the facts are what the actors did that no host was told: a slice
//! accepting a write, a first touch, every committed row and group change, a crash. Nothing here
//! judges anything; `x23-oracles` holds the history to P27 to P34. Two runs of one schedule make
//! equal histories, which is what makes a seed worth saving.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ids::{NodeId, OpId};
use crate::volume::event::{Refusal, Role};
use crate::volume::group::GroupCommand;
use crate::volume::ids::{
    AllocCount, BlockIx, Epoch, GroupIx, Label, PgIx, Place, Pos, SliceId, SnapshotIx, StripeIx,
    StripeRef, VolumeIx, WriterId, WriterNo,
};
use crate::volume::layout::BLOCKS;
use crate::volume::row::RowCommand;

/// What an operation asked for
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    /// The host writes blocks of a stripe
    Write {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The blocks
        blocks: Vec<BlockIx>,
    },
    /// The host reads a block
    Read {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The block
        block: BlockIx,
    },
    /// The host sends a FLUSH
    Flush {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
    },
    /// The host takes a snapshot
    Snapshot {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
    },
    /// The host discards a whole stripe
    Discard {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
    },
    /// The host detaches
    Detach {
        /// The writer it asked
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
    },
    /// An operator attaches a free volume
    Attach {
        /// The new writer process
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
    },
    /// An operator takes a volume from an attachment
    Takeover {
        /// The new writer process
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// The attachment superseded
        from: WriterId,
    },
    /// A read-only attachment reads a block of a snapshot
    SnapshotRead {
        /// The volume
        volume: VolumeIx,
        /// The snapshot
        snapshot: SnapshotIx,
        /// The stripe
        stripe: StripeIx,
        /// The block
        block: BlockIx,
    },
    /// A placement group's leader rebuilds a marked position
    Rebuild {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
    },
    /// A placement group's leader moves a position
    Move {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
    },
}

/// Where a read was served from
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadFrom {
    /// The writer's own buffer: the block's last write was still in flight
    Buffer,
    /// A slice
    Slice(SliceId),
}

/// Why an operation was refused before it could take effect
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Declined {
    /// The volume is attached to another writer, or not to the one superseded
    Attached,
    /// No position would serve the read
    Unreadable,
    /// The snapshot is not complete
    Incomplete,
    /// The move was given up
    Aborted,
    /// The rebuild found nothing to copy from, or its commit was refused
    NotRebuilt,
    /// The placement group changed under the driver
    Moved,
    /// The writer is detaching, detached or not yet serving
    NotServing,
}

/// What an operation was told
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// A write or a discard acknowledged, under its label
    Written {
        /// The label it was given
        label: Label,
    },
    /// A read's answer
    Read {
        /// The label of the block it returned; absent reads as zeros
        label: Label,
        /// Where from
        from: ReadFrom,
    },
    /// A FLUSH completed
    Flushed {
        /// The acknowledged prefix it covers
        through: Label,
    },
    /// A snapshot named by the row, pending until completed
    Snapshot {
        /// Its number
        id: SnapshotIx,
        /// Its boundary
        boundary: Label,
    },
    /// An attach, takeover, detach, rebuild or move that finished
    Done,
    /// Refused before it took effect
    Declined(Declined),
    /// A slice refused it by name, and the writer gave up asking
    Refused(Refusal),
    /// The writer learned it is superseded and failed the host's operation
    Barred,
    /// Its writer or driver died: it may or may not have taken effect
    Unknown,
}

/// One operation's record
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpRecord {
    /// What it asked for
    pub kind: OpKind,
    /// The step it was asked at
    pub invoke: u64,
    /// The step it was answered at, if it has been
    pub complete: Option<u64>,
    /// What it was told, once it was
    pub outcome: Option<Outcome>,
}

/// What a slice holds of one stripe: its allocation count and every block's label
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    /// The allocation count
    pub alloc: AllocCount,
    /// Every block's label, absent for one never written
    pub blocks: Vec<Label>,
}

impl Held {
    /// A stripe a slice never held: every block absent at the first count
    pub fn empty() -> Self {
        Self {
            alloc: AllocCount(0),
            blocks: vec![Label::ABSENT; usize::from(BLOCKS)],
        }
    }
}

/// Something an actor did that the oracles judge by
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "fact", rename_all = "snake_case")]
pub enum Fact {
    /// A slice journalled a lane write
    Accepted {
        /// The slice
        slice: SliceId,
        /// The stripe
        stripe: StripeRef,
        /// The write's label
        label: Label,
        /// The allocation count it carried
        alloc: AllocCount,
        /// The blocks it wrote
        blocks: Vec<BlockIx>,
        /// Whether it discarded the stripe
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        discard: bool,
    },
    /// A slice answered a lane write `Superseded`: it is past the write's allocation count
    Superseded {
        /// The slice
        slice: SliceId,
        /// The stripe
        stripe: StripeRef,
        /// The write's label
        label: Label,
        /// The allocation count it carried
        alloc: AllocCount,
    },
    /// What a slice holds of a stripe, recorded at the end of every step that changed it
    ///
    /// The oracles judge what slices hold by these alone, never by laying the records themselves,
    /// so a slice that merges wrongly shows as positions that differ.
    Holds {
        /// The slice
        slice: SliceId,
        /// The stripe
        stripe: StripeRef,
        /// What a read sees: the chunk with every record laid over it
        written: Held,
        /// What a crash would leave: the chunk with the synced records alone laid over it
        durable: Held,
    },
    /// A slice refused a lane write by name
    WriteRefused {
        /// The slice
        slice: SliceId,
        /// The stripe
        stripe: StripeRef,
        /// The write's label
        label: Label,
        /// Why
        refusal: Refusal,
    },
    /// A slice raised its bar for a volume
    BarRaised {
        /// The slice
        slice: SliceId,
        /// The volume
        volume: VolumeIx,
        /// The new bar
        to: WriterNo,
    },
    /// A slice laid a copy by the one rule
    Copied {
        /// The slice
        slice: SliceId,
        /// The stripe
        stripe: StripeRef,
        /// Every block's label after it
        blocks: Vec<Label>,
    },
    /// A slice installed an epoch
    Installed {
        /// The slice
        slice: SliceId,
        /// The placement group
        pg: PgIx,
        /// The epoch
        epoch: Epoch,
        /// Its part at it
        role: Role,
    },
    /// A slice synced its journal
    Synced {
        /// The slice
        slice: SliceId,
    },
    /// A writer finished a stripe's first touch
    Touched {
        /// The writer
        writer: WriterId,
        /// Its number
        number: WriterNo,
        /// The stripe
        stripe: StripeRef,
    },
    /// A takeover reconciled every dirty tract
    TakeoverComplete {
        /// The writer
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// Its number
        number: WriterNo,
    },
    /// A volume row's group committed a change
    RowCommitted {
        /// The volume
        volume: VolumeIx,
        /// The command
        cmd: RowCommand,
        /// The row's version after it
        version: u32,
    },
    /// A tablet group of the stripe table committed a change
    GroupCommitted {
        /// The group
        group: GroupIx,
        /// The command
        cmd: GroupCommand,
    },
    /// A node crashed
    Crashed {
        /// The node
        node: NodeId,
    },
    /// A node restarted
    Restarted {
        /// The node
        node: NodeId,
    },
    /// A writer process died
    WriterCrashed {
        /// The writer
        writer: WriterId,
    },
    /// The network split
    Partitioned {
        /// One side
        side: Vec<Place>,
    },
    /// The network healed
    Healed,
}

/// Every operation and fact of a run
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeHistory {
    /// Each operation, by identity
    pub ops: BTreeMap<OpId, OpRecord>,
    /// Each fact, with the step it happened at
    pub facts: Vec<(u64, Fact)>,
}

impl VolumeHistory {
    /// Record an operation being asked for; an identity already used is refused
    ///
    /// # Arguments
    ///
    /// * `op` - Its identity
    /// * `kind` - What it asks for
    /// * `step` - When
    pub fn invoke(&mut self, op: OpId, kind: OpKind, step: u64) -> bool {
        // an identity names one operation for the whole run
        if self.ops.contains_key(&op) {
            return false;
        }
        self.ops.insert(
            op,
            OpRecord {
                kind,
                invoke: step,
                complete: None,
                outcome: None,
            },
        );
        true
    }

    /// Record what an operation was told; only its first answer counts
    ///
    /// # Arguments
    ///
    /// * `op` - Its identity
    /// * `outcome` - What it was told
    /// * `step` - When
    pub fn complete(&mut self, op: OpId, outcome: Outcome, step: u64) {
        if let Some(record) = self.ops.get_mut(&op) {
            // a host hears once; anything after is the actor tidying up
            if record.outcome.is_none() {
                record.outcome = Some(outcome);
                record.complete = Some(step);
            }
        }
    }

    /// Whether an operation has been answered
    ///
    /// # Arguments
    ///
    /// * `op` - Its identity
    pub fn answered(&self, op: OpId) -> bool {
        self.ops.get(&op).is_some_and(|record| record.outcome.is_some())
    }

    /// Record a fact
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `fact` - What happened
    pub fn fact(&mut self, step: u64, fact: Fact) {
        self.facts.push((step, fact));
    }
}
