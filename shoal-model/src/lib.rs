//! A pure, deterministic model of Shoal's replication protocol
//!
//! This crate is the executable form of the protocol contract that gates distributed Shoal:
//! the six properties P1-P6 in `docs/src/distributed/protocol.md`. It models one replicated
//! tablet group the way the contract describes it - a Raft-shaped protocol with stable storage
//! kept apart from volatile state - and drives it through explicit events, so that a schedule is
//! a list a test can save, replay, and minimize.
//!
//! Three things live here, and each is judged by the others:
//!
//! - [`raft`] is the protocol. Its [`policy::Policy`] has a safe setting, which is the contract,
//!   and seven unsafe settings, each of which is one of the violations the contract table says the
//!   model must reject. The unsafe settings exist so that the checks below can be shown to fire.
//! - [`invariants`] checks every transition against the `P` numbers, computing what is committed
//!   from durable facts alone rather than trusting any node's own opinion.
//! - [`oracle`] judges the history a schedule produced against a sequential state machine, with
//!   successful, rejected and unknown outcomes held to their different contracts.
//!
//! Nothing here reads a clock, a file at runtime, or a random source other than the seeded
//! [`rng::SplitMix64`], and nothing depends on a shoal crate. That is what makes a saved schedule
//! reproduce the same violation forever, and what lets this run while the engine does not build.
//! The chosen consensus library (C13 Q1, still open) is not modeled: this is the contract the
//! adapter around it will be held to, not the library.
//!
//! A second model lives beside the first in [`stripe`]: the object store's stripe protocol (stage,
//! a conditional commit of the stripe's row, apply), held to P7-P13 and P15-P17 of
//! `docs/src/object-storage/contract.md` with the tablet groups as atomic objects that keep P1-P6.
//! It has its own world, events, checker, oracle, schedules and minimizer, shares only the seeded
//! generator and the identifiers of an operation and a node, and saves its schedules under
//! `schedules/stripe/`, where the tablet model's loader never looks.
//!
//! A third model lives in [`volume`]: the volumes' writer lane (X23), where one attached writer
//! orders every write of a volume and no write commits, with its volume rows and the stripe
//! table's groups as atomic objects, slices that journal and apply by label, writers with their
//! bars, marks and tracts, and the placement groups' rebuild and move. It shares only the seeded
//! generator and the identifiers of an operation and a node, and will save its schedules under
//! `schedules/volume/`. Its oracles judge a history against P27 to P34 of
//! `docs/src/future-work/volumes/contract.md` from what every slice was recorded to hold, with a
//! progress check beside them; across the seeds its safe policy, the pages' rules as written, still
//! breaks what the holes filed under X23 explain.
//!
//! [`bytes`] is the byte ledger S16 asks the fixture for (M11): a test records every range of an
//! object it writes, with a checksum of each granule and the outcome it was told, and every read
//! with the bytes it was answered, and the ledger judges each read against the writes under the
//! three outcomes' contracts. It judges real bytes from a real cluster where [`stripe`]'s oracle
//! judges symbols, and it lives here because nothing here names a shoal crate, so it can share no
//! code with what it judges.
//!
//! [`scan`] is the scan oracle M22 asks the fixture for: a scan's pages judged against every
//! committed write, P20 to P22 of `docs/src/future-work/scans/contract.md` for each tablet group
//! alone and nothing across groups, which is P23 kept as the oracle's own scope.

pub mod bytes;
pub mod event;
pub mod ids;
pub mod invariants;
pub mod minimize;
pub mod observer;
pub mod oracle;
pub mod policy;
pub mod raft;
pub mod rng;
pub mod scan;
pub mod schedule;
pub mod storage;
pub mod stripe;
pub mod volume;
pub mod world;

pub use bytes::ByteLedger;
pub use event::{Actor, Body, ClientOp, Effect, Event, Message, MutationOp, OpResult};
pub use ids::{Attempt, Key, LogIndex, NodeId, OpId, TableId, TabletId, Term, Value};
pub use invariants::{Coverage, Property, Violation};
pub use oracle::{Ledger, OracleError, Outcome};
pub use policy::Policy;
pub use scan::{ScanHistory, ScanPage, ScanViolation, ScanWrite};
pub use schedule::{Builder, Schedule, ScheduleParams};
pub use world::{RunOutcome, World};
