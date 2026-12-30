//! The data plane's replication: tablet groups on the shards
//!
//! Every tablet is served by an embedded Raft group on the data shards
//! ([F40](../../../../docs/src/features/replication.md)): tablets whose replicas land on the
//! same ordered list of shards share one group, a write is a [`Command`](crate::shared::protocol::peer::Command)
//! the group's leader proposes and every member applies in committed order, and the group's log
//! is the shard's WAL ([`wal`](crate::server::wal)). This module holds the type configuration
//! the groups run under, the state machine that hands committed entries to the shard loop, and
//! the network that carries the group's RPCs over the replication lane.

pub mod admission;
pub mod digest;
pub mod install;
pub mod lease;
pub mod machine;
pub mod network;
pub mod proposal;
pub mod report;
pub mod snapshot;
pub mod types;

pub use admission::{ProposalGate, ProposalPermit};
pub use digest::{
    ArchivedCut, DigestAnswer, DigestIntegrity, DigestReport, LostArchive, PartitionDigest,
    PendingDigest,
};
pub use install::{crash_point, Assembler, CrashPoint, Partial};
pub use lease::Lease;
pub use machine::{GroupMachine, MachineState, SnapshotData, Stall};
pub use network::{GroupNetwork, GroupPeer, ReplicationLink, RpcFailure, ShardNetwork, ShardPeer};
pub use proposal::{BarrierAnswer, PlacementAnswer, ProposalOutcome};
pub use report::{
    ApplyWaitEnd, ApplyWaits, GroupReport, IntegrityStats, MemberAppends, NodeReplication, OrderCheck,
    QueryCounters, ReadStats, ReadVerb, ReplicationVerb, RoundStats, ShardReplication, SnapshotStats, TableHolding,
};
pub use snapshot::{BuiltSnapshot, SnapshotAnswer, SnapshotManifest, SnapshotRpc};
pub use types::{ApplyOutcome, CommandResult, DataConfig, Remembered, ResultKind};
