//! A pure, deterministic model of the volumes' writer lane
//!
//! The third model in this crate, beside the tablet model and the stripe model, held to their
//! rules: no clock, no file read at runtime, no random source but the seeded
//! [`SplitMix64`](crate::rng::SplitMix64), and no shoal crate in its graph. It is spike X23's
//! model ([W26](../../../docs/src/future-work/volumes/model.md)): the writer lane, where one
//! attached writer orders every write of a volume and no write commits, held to the volume
//! contract's P27 to P34 (`docs/src/future-work/volumes/contract.md`).
//!
//! Nothing here is shared with the stripe model but the seeded generator and the identifiers of an
//! operation and a node.
//!
//! # What it models
//!
//! - [`row`]: each volume row's group, an atomic object: its writer number, attachment, dirty
//!   tracts and snapshots, every change conditioned on its version or writer number.
//! - [`group`]: the stripe table's tablet groups, atomic objects too: each placement group's epoch,
//!   positions, move and marks, and every volume's bar.
//! - [`holder`]: nodes and slices: a journal of lane records applied by label into chunks, durable
//!   bars, installed epochs and flushed labels, and what a crash loses.
//! - [`writer`]: writer processes: attach and takeover, writes and their acknowledgement, marks,
//!   reads, first touch, tracts, FLUSH, snapshots, discards and detach.
//! - [`drivers`]: the placement group leader's rebuild, recovery and move, and the read-only
//!   attachments that read snapshots.
//! - [`world`]: the network, its partitions, and `apply`, which is total: an event that does not
//!   fit is skipped and counted.
//! - [`schedule`]: the generator, the builder and saved schedules, under `schedules/volume/`.
//!
//! # What it checks
//!
//! - [`truth`]: the ground truth, rebuilt from a history alone: every row and group from the
//!   commands they committed, what every slice holds from its `Holds` facts.
//! - [`oracle`]: an oracle for each of P27 to P34 over a history, and [`oracle::judge`], which runs
//!   them all.
//! - [`progress`]: with the network healed and every node up, every write is answered, every
//!   takeover completes and every mark is lifted within a bound.
//!
//! The safe policy is the pages' rules as written, and across the seeds it still breaks P27, P28,
//! P30 and P33, and the progress bound: each break is held in `tests/volume_model.rs` by the found
//! node of X23 whose hole explains it, or by its triage node.
//!
//! Bytes are not modelled: a block's content is its label. Clones, the light scrub, the
//! forwarding of large writes and FUA are not modelled either (decided 2026-12-30).

pub mod coverage;
pub mod drivers;
pub mod event;
pub mod group;
pub mod history;
pub mod holder;
pub mod ids;
pub mod layout;
pub mod oracle;
pub mod pairs;
pub mod policy;
pub mod progress;
pub mod row;
pub mod schedule;
pub mod truth;
pub mod world;
pub mod writer;
