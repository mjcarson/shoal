//! Spike X24's holder: lane records journalled, answered, applied and read back
//! ([X24](../../docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways))
//!
//! X24 asks what a 4 KiB write costs through the object store as built, through the writer lane
//! write-through, and through the lane write-back with a FLUSH every N writes, and from what size
//! forwarding by one holder beats fanning out from the host (Q46). Nothing answered a lane record
//! before this crate, so there was nothing to time. This is the holder, one glommio executor a host
//! doing what [W17](../../docs/src/future-work/volumes/writer-lane.md) and
//! [W19](../../docs/src/future-work/volumes/lane-chunks.md) ask of a slice:
//!
//! - **a write** is a lane record: a head naming the volume, the stripe, its first block and how
//!   many, its label `(writer number, write number)`, the epoch and the allocation count, then the
//!   blocks' new values. The holder reads the payload straight into one buffer for direct I/O behind
//!   the record's block, takes room in its journal ([`holder::journal::Ring`]), writes the record
//!   in one write and answers once the write completes (write-back) or once the committer's next
//!   sync covers it (FUA, write-through);
//! - **a flush** waits for the committer's next sync, which covers every write whose journal write
//!   completed before it;
//! - **an apply** runs in the background ([`holder::apply`]): every record ready, grouped by chunk,
//!   each block laid only where the record's label is higher than the chunk's entry for it, then the
//!   chunks synced (`each`) or one shared flush (`batch`); only then is the record's journal room
//!   released and its bytes dropped from memory;
//! - **a read** answers each block from the highest label among the records not yet applied and the
//!   chunk's entry: from memory, from the chunk (verified against the entry's checksum), or as zeros
//!   with label `(0, 0)` and no device read;
//! - **stats** and **probe**: the holder's counters ([`wire::HolderStats`]) and its device's sync
//!   floor, as X8's holder had them.
//!
//! A lane chunk is W19's format at the preferred geometry: a header block, two entry blocks of 24
//! bytes a block (its label and its unit's CRC-64/NVME), then 256 units of 4 KiB, a 1 MiB stripe
//! ([`holder::chunk`]). Lanes are the product's mutual kTLS when certificates are given and plain
//! TCP when they are not, Nagle off either way, one request at a time a lane as X8's are. The record,
//! the head and the socket are fixed-layout ([`wire`]), since X26, X27, X28 and X35 drive this same
//! holder; a writer drives it through [`lane::Pool`].
//!
//! # Left out on purpose
//!
//! - **Forwarding**, numbering, fan-out and the flush every N writes are x24-writer's.
//! - **Bars, epochs and the allocation count are carried and never checked.** The head keeps
//!   reserved bytes for X26's bars; a chunk records the allocation count of its first write.
//! - **A holder never restarts on its journal**, so nothing classifies records at a start, and a
//!   fresh directory is required: a holder refuses one that holds anything, so nothing is ever wiped.
//! - **No header summary is rewritten**: W19's highest label a chunk, for listings, is not kept.
//! - The lab run, its predictions and its report are x24-run's.
//!
//! Like every spike's code this is thrown away; nothing here is a format the product reads.

pub mod bytes;
pub mod holder;
pub mod lane;
pub mod wire;
