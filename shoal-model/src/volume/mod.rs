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

pub mod group;
pub mod ids;
pub mod layout;
pub mod row;
