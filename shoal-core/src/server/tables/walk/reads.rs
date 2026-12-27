//! A scan page's archive reads, several in flight and in runs in disk order
//! ([F125](../../../../../docs/src/features/page-reads-in-runs.md))
//!
//! A page's merge hands its partitions out in key order, and a page that read each archived one
//! as its merge reached it waited out a device's latency for every partition. A scan's page
//! instead plans the archived partitions it could still hand out before it reads any of them, a
//! wave at a time: their whole records sorted by where they lie and cut into runs across gaps of
//! a few KiB, each run one read, and a partition written as fragments or in pieces read alone, a
//! record at a time, each verified apart and none folded, so its merge folds one bounded record a
//! step ([F133](../../../../../docs/src/features/bounded-records.md)). The wave is
//! drawn from the page's budget before any of it is read, and a reader of the page's own, off its
//! merge, issues the reads in the order the merge needs them, each group of them paced by its
//! device before any of it is issued and at most sixteen in flight, and sends each read's records
//! to the merge once read, which takes them in key order
//! ([W5](../../../../../docs/src/future-work/scans/tablet-reader.md#3-read-archives-in-the-order-they-lie-on-disk)).
//! A group is as many reads as the device holds in flight, within what one take of its pace holds,
//! so a page its pace holds back still reaches its device a group at a time, the group's reads
//! overlapping there ([item 346](../../../../../docs/src/appendix/resolved/paced-reads-alone.md)).
//!
//! # Invariants
//!
//! **A record read in a run is verified as a read of it alone is**, and a run that cannot be read
//! whole is read again a record at a time, by the merge as it reaches each, so a record's outcome
//! never depends on the run it was read in.
//!
//! **A wave is drawn from the page's budget before any of its reads is issued**, and each read is
//! paced by its device before it is, a group of them together: **never pace a read alone while
//! the reads after it would fit the same take**, or the device's time a byte is learned as one
//! read's whole latency and its share gives a fraction of what it means to (item 346).
//!
//! **Only a partition no resident copy shadows is planned, from the page's view of its archive.**
//! A resident partition's archive is read as its encode step leaves the map, never as the plan's
//! view had it.
//!
//! **A wave is planned only once every partition of the one before it was taken**, so one reader
//! at a time answers a page, and the answers of a wave name partitions still ahead of its merge.
//!
//! **A wave draws the heap buffers its reads fill, never less**: each read's span aligned out to
//! its map's read alignment, and the copies its reader makes, a run's whose records fill less than
//! half its buffer and a record's that lies off a sixteen byte boundary
//! ([F134](../../../../../docs/src/features/walked-records-uncopied.md)). Every other record is
//! handed out where its read put it, and its buffer is held as long as any of them is.
//!
//! **Reading on never adds a read.** A scan page's last wave of a walk may read on through its page's
//! next tablets' records that lie right after a run it makes already, within the run's gap and span
//! and short of its next run, and its page keeps them, each verified and in a buffer of its own, for
//! the walk of their tablet
//! ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
//! What it reads on is drawn apart and never waited for: a budget that has no room for it at once cuts
//! the runs back to the walk's own records. **A walk takes a kept record only where its own view names
//! that very place**, which an archive never rewrites, and plans every other as it would.

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::StreamExt;
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tracing::{event, Level};

use super::{
    aligned, chain_bytes, chain_need, misaligned_copy, walk_before, ArchivedWalk, PageDraws, PageMapReads, PendingWalk,
    WalkRows,
};
use crate::server::budget::{Permit, Shed};
use crate::server::errors::ShoalError;
use crate::server::faults;
use crate::server::scans::{PagePace, PageWatch, ReadAt};
use crate::server::step_clock::{CountedCpu, PollClock, PollTime};
use crate::shared::protocol::stats::PollHolds;
use crate::server::tables::partitions::RecordBytes;
use crate::server::tables::storage::fs::index::RunReads;
use crate::server::tables::storage::fs::map::{run_ranges, tablet_range, ArchiveEntry};
use crate::server::tables::storage::fs::{ArchiveMap, ChainEntry, ChainRead};
use crate::server::ServerError;

/// The widest gap of other bytes a page's run reads through rather than start a new read: X17's,
/// over merges written in key order, never a snapshot cut's 128 KiB, which over a tablet's sparse
/// records reads several times its bytes to spare a few of its reads
/// ([W42](../../../../../docs/src/future-work/scans/scan-speed.md))
pub const RUN_GAP: u64 = 4 << 10;

/// The most bytes one read of a page spans, other partitions' bytes between its records included
pub const RUN_SPAN: u64 = 1 << 20;

/// The most reads a page keeps in flight: X17's sixteen, faster than two and a fifth cheaper a
/// partition ([X17](../../../../../docs/src/future-work/scans/page-rebuilt.md#what-it-says-for-the-design))
pub const READS_IN_FLIGHT: usize = 16;

/// The bytes ahead of a record's payload that a verified read of it reads too: its checksum
pub(super) const RECORD_LEAD: u64 = 8;

/// The most tablets past its own a walk's look-on view reads the map of: far more than one walk's
/// rows left reach, so the view's copy of the delta stays small whatever its page asks
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
const LOOK_ON_TABLETS: usize = 64;

/// The share of the scan budget a page's kept records may hold at most, as its fraction's divisor: a
/// quarter, so a page that keeps what it read on never holds what its own reads and answer draw (O191)
const KEPT_SHARE: u64 = 4;

/// Where the read of an archived partition a page looked ahead to stands
#[derive(Debug)]
pub(super) enum ReadState {
    /// In no wave: a driver's page reads it alone as its merge reaches it, a scan's plans a wave
    /// from it
    Unplanned,
    /// In a wave, its read not answered yet
    Planned,
    /// Read in a run: its payload, or why it was refused, as a read of it alone would answer, where
    /// the run's read put it or copied out of a run its records fill little of (F134)
    Record(Result<RecordBytes, ServerError>),
    /// Read alone as a chain: every record of it, each verified apart and none folded, or none if
    /// the map no longer holds it, and whether it was looked up again
    /// ([F133](../../../../../docs/src/features/bounded-records.md))
    Chain(Result<(Option<ChainRead<RecordBytes>>, bool), ServerError>),
    /// Its run could not be read whole, so its merge reads it alone
    Alone,
    /// Counted from its entry on a page that counts its rows alone, in no wave and never read: the live
    /// rows its table says its entry holds
    /// ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    Counted {
        /// Its live rows
        rows: u32,
    },
    /// Read on by an earlier wave of its page and kept, at the very place its view names: taken from its
    /// walk's store once the merge hands it out, so a walk that ends first leaves it kept
    /// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    Kept,
}

impl ReadState {
    /// Whether the page's reader read this partition, so its merge reads nothing of it again
    #[must_use]
    pub(super) fn is_read(&self) -> bool {
        // a run's record, a chain read alone by the reader, or a record its page kept (O191)
        matches!(self, ReadState::Record(_) | ReadState::Chain(_) | ReadState::Kept)
    }

    /// Whether this partition was counted from its entry, so nothing reads it (O185)
    #[must_use]
    pub(super) fn is_counted(&self) -> bool {
        // its rows are its entry's, and its records are never read
        matches!(self, ReadState::Counted { .. })
    }
}

/// An archived partition of a page's range, looked ahead to
#[derive(Debug)]
pub(super) struct Ahead {
    /// Its key
    pub(super) key: u64,
    /// Where the page's view says its records are
    pub(super) chain: ChainEntry,
    /// Where its read stands
    pub(super) state: ReadState,
}

/// One read a wave issues
#[derive(Debug)]
enum Issue {
    /// A run of whole records, as a range of the wave's records in disk order
    Run {
        /// Its records, as a range of the wave's records in disk order
        run: Range<usize>,
        /// How many of them, from its first, are the walk's own; those after them it reads on (O191)
        own: usize,
        /// Whether its own records fill so little of its buffer that its reader copies them out and
        /// lets the buffer go (F134)
        copy: bool,
        /// The bytes of the heap buffer its read fills
        buffer: u64,
        /// What its wave drew for it: its buffer and the copies its reader makes
        drawn: u64,
    },
    /// A partition written as fragments or in pieces, read alone a record at a time
    Chain {
        /// Its number among the partitions the page looked ahead to
        seq: u64,
        /// Its key
        key: u64,
        /// Where its records are
        chain: ChainEntry,
    },
}

impl Issue {
    /// The bytes this read takes from its device: a run's span, the bytes between its records
    /// included, or a chain's records, each in the whole blocks of its map's read alignment a direct read
    /// reads, which its device's pace is charged and taught by
    /// ([item 449](../../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md))
    ///
    /// # Arguments
    ///
    /// * `entries` - The wave's whole records in disk order
    /// * `alignment` - The map's read alignment
    fn bytes(&self, entries: &[ArchiveEntry], alignment: u64) -> u64 {
        // a run from its first record's checksum to its last record's end, rounded out to its blocks
        match self {
            Issue::Run { run, .. } => {
                let records = &entries[run.clone()];
                let start = span_start(records);
                super::device_bytes(start, start + span_of(records), alignment)
            }
            Issue::Chain { chain, .. } => super::chain_device_bytes(chain, alignment),
        }
    }
}

/// Where one read of a run starts: its lowest record's checksum
///
/// # Arguments
///
/// * `run` - The run's records
fn span_start(run: &[ArchiveEntry]) -> u64 {
    // the records of a run are in offset order, but its start is taken whatever their order
    run.iter()
        .map(|entry| entry.offset.saturating_sub(RECORD_LEAD))
        .min()
        .unwrap_or(0)
}

/// The bytes one read of a run spans, from its first record's checksum to its furthest end
///
/// # Arguments
///
/// * `run` - The run's records
fn span_of(run: &[ArchiveEntry]) -> u64 {
    // the records of a run are in offset order, but the span is taken whatever their order
    let start = run.iter().map(|entry| entry.offset.saturating_sub(RECORD_LEAD)).min();
    let end = run.iter().map(|entry| entry.offset + entry.size as u64).max();
    match (start, end) {
        (Some(start), Some(end)) => end - start,
        _ => 0,
    }
}

/// What one of a wave's records in disk order is for: a partition the walk looked ahead to, or a
/// record it reads on for its page's later walks
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
#[derive(Debug, Clone, Copy)]
enum Slot {
    /// A partition, by its number among those the walk looked ahead to
    Partition(u64),
    /// A record of a later tablet of the page, by where its look-on view found it
    ReadOn(ArchiveEntry),
}

/// Verified records a scan page's waves read on past their walks' tablets, kept for the walks of their
/// own tablets
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
///
/// Each record is in a buffer of its own and holds exactly its bytes. Between walks its page holds the
/// permits that cover them, never beside the answer's; a walk holds none, its page's draws counting the
/// bytes of those it was handed and those it reads on, and its page splits them off again as it ends.
#[derive(Debug, Default)]
pub struct KeptRecords {
    /// The records by key, each with the place its read found it
    records: BTreeMap<u64, (ArchiveEntry, RecordBytes)>,
    /// The bytes they hold
    bytes: u64,
    /// The permits that cover their bytes while their page holds them between walks
    permits: Vec<Permit>,
}

impl KeptRecords {
    /// How many records are kept
    #[must_use]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether none is kept
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// The bytes the kept records hold
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The keys kept, ascending
    #[must_use]
    pub fn keys(&self) -> Vec<u64> {
        self.records.keys().copied().collect()
    }

    /// The bytes the permits held cover
    fn covered(&self) -> u64 {
        self.permits.iter().map(Permit::bytes).sum()
    }

    /// Give back some of what the permits cover, from the last, as records holding those bytes are let go
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes let go
    fn uncover(&mut self, mut bytes: u64) {
        // the last permits first, each shrunk or let go
        while bytes > 0 {
            let Some(last) = self.permits.last_mut() else {
                break;
            };
            let held = last.bytes();
            if held > bytes {
                last.shrink_to(held - bytes);
                break;
            }
            bytes -= held;
            self.permits.pop();
        }
    }

    /// Keep a record read on, verified, in a buffer of its own
    ///
    /// Returns the bytes of a record kept already at its key, which this one replaces, for its page to
    /// count as held no longer.
    ///
    /// # Arguments
    ///
    /// * `entry` - Where its read found it
    /// * `bytes` - Its bytes
    fn insert(&mut self, entry: ArchiveEntry, bytes: RecordBytes) -> Option<u64> {
        // its own bytes, the record it replaces' let go
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        let replaced = self.records.insert(entry.key, (entry, bytes)).map(|(_, old)| old.len() as u64);
        if let Some(old) = replaced {
            self.bytes = self.bytes.saturating_sub(old);
        }
        replaced
    }

    /// The place a key's kept record was read at, if one is kept
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn place_of(&self, key: u64) -> Option<&ArchiveEntry> {
        self.records.get(&key).map(|(entry, _)| entry)
    }

    /// Whether a key has a record kept
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn holds(&self, key: u64) -> bool {
        self.records.contains_key(&key)
    }

    /// Take a key's kept record out, its bytes counted no longer
    ///
    /// Returns its bytes, or none if no record is kept at the key.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn remove(&mut self, key: u64) -> Option<RecordBytes> {
        // its bytes leave the count with it, and so does what covers them
        let (_, bytes) = self.records.remove(&key)?;
        self.bytes = self.bytes.saturating_sub(bytes.len() as u64);
        let over = self.covered().saturating_sub(self.bytes);
        self.uncover(over);
        Some(bytes)
    }

    /// Take out the kept records of one tablet, with permits split off to cover exactly their bytes:
    /// what a walk of that tablet is handed
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn split_tablet(&mut self, tablet: u16) -> KeptRecords {
        let (low, high) = tablet_range(tablet);
        let keys: Vec<u64> = self.records.range(low..=high).map(|(key, _)| *key).collect();
        let mut own = KeptRecords::default();
        for key in keys {
            if let Some((entry, bytes)) = self.records.remove(&key) {
                self.bytes = self.bytes.saturating_sub(bytes.len() as u64);
                own.insert(entry, bytes);
            }
        }
        // the tablet's bytes moved off the permits, from the last, the budget's use left as it is
        let mut moving = own.bytes;
        while moving > 0 {
            let Some(last) = self.permits.last_mut() else {
                break;
            };
            let part = last.split_off(moving);
            moving -= part.bytes();
            if last.bytes() == 0 {
                self.permits.pop();
            }
            own.permits.push(part);
        }
        own
    }

    /// Let go of the kept records of keys before one, their permits shrunk by exactly their bytes: the
    /// tablets its page has passed
    ///
    /// Returns how many were let go.
    ///
    /// # Arguments
    ///
    /// * `key` - The first key still to be walked
    pub fn forget_before(&mut self, key: u64) -> u64 {
        // every record below the key, its bytes off the count and off the permits
        let kept = self.records.split_off(&key);
        let passed = std::mem::replace(&mut self.records, kept);
        let bytes: u64 = passed.values().map(|(_, bytes)| bytes.len() as u64).sum();
        self.bytes = self.bytes.saturating_sub(bytes);
        self.uncover(bytes);
        passed.len() as u64
    }

    /// Let go of every kept record and the permits that cover them
    ///
    /// Returns how many were let go.
    pub fn forget_all(&mut self) -> u64 {
        // the records and their room together
        let forgotten = self.records.len() as u64;
        self.records.clear();
        self.permits.clear();
        self.bytes = 0;
        forgotten
    }

    /// Take another store's records and permits into this one, a key kept in both kept once
    ///
    /// Returns how many records were let go as kept twice.
    ///
    /// # Arguments
    ///
    /// * `other` - The other store, its permits covering its bytes
    pub fn merge(&mut self, mut other: KeptRecords) -> u64 {
        // the other's room first, then its records, a record kept twice giving its room back
        self.permits.append(&mut other.permits);
        let mut twice = 0;
        for (_, (entry, bytes)) in std::mem::take(&mut other.records) {
            if let Some(old) = self.insert(entry, bytes) {
                self.uncover(old);
                twice += 1;
            }
        }
        twice
    }

    /// The permits that cover the kept records, taken out: a walk's page draws them as its own while the
    /// walk holds the records
    #[must_use]
    pub fn take_permits(&mut self) -> Vec<Permit> {
        std::mem::take(&mut self.permits)
    }

    /// Cover the kept records' bytes from a walk's draws as the walk ends: their bytes split off its
    /// permits into this store's own, so its answer's draws hold what its partitions do
    ///
    /// Its draws hold what it holds, and what it holds the kept records among it; a store its draws are
    /// ever short of lets records go, its last first, until they cover it.
    ///
    /// Returns what the walk holds besides the kept records.
    ///
    /// # Arguments
    ///
    /// * `drawn` - The walk's permits, its admission's, its capture's and its reads'
    /// * `held` - The bytes its draws count it as holding
    pub fn cover_from(&mut self, drawn: &mut Vec<Permit>, held: u64) -> u64 {
        // what no permit of this store covers yet, which the walk's draws hold
        let total: u64 = drawn.iter().map(Permit::bytes).sum();
        debug_assert!(total >= held, "a walk held {held} of {total} drawn");
        debug_assert!(held >= self.bytes.saturating_sub(self.covered()), "a walk held {held}, its store {}", self.bytes);
        let mut need = self.bytes.saturating_sub(self.covered());
        while need > held.min(total) {
            let Some((&key, _)) = self.records.iter().next_back() else {
                break;
            };
            if let Some((_, bytes)) = self.records.remove(&key) {
                self.bytes = self.bytes.saturating_sub(bytes.len() as u64);
            }
            need = self.bytes.saturating_sub(self.covered());
        }
        // split off the walk's permits from the last, the budget's use left as it is
        let mut moving = need;
        while moving > 0 {
            let Some(last) = drawn.last_mut() else {
                break;
            };
            let part = last.split_off(moving);
            moving -= part.bytes();
            if last.bytes() == 0 {
                drawn.pop();
            }
            if part.bytes() > 0 {
                self.permits.push(part);
            }
        }
        held.saturating_sub(need)
    }
}

/// What a walk of a scan's page is handed of what its page keeps
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
///
/// Its own tablet's kept records alone travel with it: those of its page's later tablets never enter
/// a walk, whose bound on what a page may hold would count them.
#[derive(Debug, Default)]
pub struct WalkKept {
    /// Its tablet's kept records, with the permits that cover them
    pub own: KeptRecords,
    /// The keys its page keeps of its other tablets, ascending, which it reads none of on
    pub elsewhere: Vec<u64>,
    /// Their bytes, which the cap on what its page keeps counts
    pub elsewhere_bytes: u64,
    /// The kept records its page let go unused since its last walk, which this walk's figures count
    pub dropped: u64,
}

/// What one of a wave's reads answered, sent to the page's merge once read
#[derive(Debug)]
enum Answer {
    /// A run's records, each payload or refusal in the run's order
    Run {
        /// Where the run starts among the wave's records in disk order
        first: usize,
        /// Each record's payload, or why it was refused
        records: Vec<Result<RecordBytes, ServerError>>,
        /// The bytes its reader let go: its buffer, once its records were copied out of it (F134)
        freed: u64,
    },
    /// A run that could not be read whole, whose records the merge reads alone
    Failed {
        /// Where the run starts among the wave's records in disk order
        first: usize,
        /// How many records it holds
        len: usize,
        /// What its wave drew for it, which nothing holds now, so the merge's reads of its records
        /// alone find the room (F134)
        freed: u64,
    },
    /// A chain read alone
    Chain {
        /// Its number among the partitions the page looked ahead to
        seq: u64,
        /// Its records, or none if the map no longer holds it, and whether it was looked up again
        read: Result<(Option<ChainRead<RecordBytes>>, bool), ServerError>,
    },
}

/// What a page's readers counted, read by its merge once the page ends
#[derive(Debug, Default)]
struct ReaderFigures {
    /// Archive reads issued: a run each, a chain's records a read each
    issued: Cell<u64>,
    /// How long the readers waited for their device
    paced: Cell<Duration>,
    /// The readers' polls: their own cpu, every poll of each wave's reader counted as it ends
    /// ([F157](../../../../../docs/src/features/scan-cpu-by-part.md)), and those that held their shard
    /// past each bound by the wall with the longest ([Resolved #375](../../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    holds: Cell<PollHolds>,
}

/// A page's archive reads: the partitions it looked ahead to, and the wave being read
#[derive(Default)]
pub(super) struct PageReads {
    /// The archived partitions looked ahead to, in key order, the merge's next at the front
    ahead: VecDeque<Ahead>,
    /// The number of the partition at the front, every partition numbered as it is looked ahead to
    front: u64,
    /// What each of the wave's whole records in disk order is for: a partition by its number, or a
    /// record read on (O191)
    slots: Vec<Slot>,
    /// Where the wave's reads are answered
    answers: Option<UnboundedReceiver<Answer>>,
    /// The wave's reader, cancelled with the page
    reader: Option<glommio::Task<()>>,
    /// What the page's readers counted, made with its first wave, so a page's capture allocates
    /// none on its shard's loop
    /// ([O154](../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop))
    figures: Option<Rc<ReaderFigures>>,
    /// The bytes the page's readers let go since its merge last asked, which the page holds no
    /// longer (F134)
    freed: u64,
    /// The records the walk was handed and those its waves read on, kept for its page (O191)
    kept: KeptRecords,
    /// The keys its page keeps of its other tablets, ascending, which its waves read none of on
    elsewhere: Vec<u64>,
    /// Their bytes
    elsewhere_bytes: u64,
    /// Whether its page keeps what its waves read on: a scan's page over several tablets, by its number
    keeps: bool,
    /// The records its waves read on and kept
    read_on: u64,
    /// The archived partitions it took from what its page kept, with no read
    kept_taken: u64,
    /// The kept records let go unused, its page's since its last walk among them
    kept_dropped: u64,
}

impl std::fmt::Debug for PageReads {
    /// How far the page looked ahead and where its reader stands, since its records hold buffers
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PageReads")
            .field("ahead", &self.ahead.len())
            .field("front", &self.front)
            .field("reading", &self.reader.is_some())
            .finish()
    }
}

impl PageReads {
    /// The key of the archived partition at the front, looked ahead to if none is
    ///
    /// # Arguments
    ///
    /// * `archived` - The page's view of its archive
    /// * `reads` - What a read of the map's runs waits for and holds
    ///
    /// # Errors
    ///
    /// Fails if the archive map's pages cannot be read, or the page's budget or its waiter refuses
    /// a read of them.
    pub(super) async fn head<R: RunReads>(
        &mut self,
        archived: &mut ArchivedWalk,
        reads: &mut R,
    ) -> Result<Option<u64>, ServerError> {
        // the merge's next archived partition, read from the view only once it is needed, any read
        // of the map's runs it makes admitted by the page first
        // ([item 392](../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
        if self.ahead.is_empty() {
            if let Some((key, chain)) = archived.next_with(reads).await? {
                self.ahead.push_back(Ahead {
                    key,
                    chain,
                    state: ReadState::Unplanned,
                });
            }
        }
        Ok(self.ahead.front().map(|ahead| ahead.key))
    }

    /// The key of the archived partition at the front, looked ahead to if none is, as
    /// [`PageReads::head`] finds it, if the view's cursors have it at hand with no read of the map's runs;
    /// none where one would read, for the awaited step to take
    /// ([O189](../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    ///
    /// # Arguments
    ///
    /// * `archived` - The page's view of its archive
    pub(super) fn head_now(&mut self, archived: &mut ArchivedWalk) -> Option<Option<u64>> {
        // the merge's next archived partition, read from the view only once it is needed
        if self.ahead.is_empty() {
            if let Some((key, chain)) = archived.try_next()? {
                self.ahead.push_back(Ahead {
                    key,
                    chain,
                    state: ReadState::Unplanned,
                });
            }
        }
        Some(self.ahead.front().map(|ahead| ahead.key))
    }

    /// Take the archived partition at the front
    pub(super) fn pop(&mut self) -> Option<Ahead> {
        // the partition behind it is the front's number now
        let ahead = self.ahead.pop_front()?;
        self.front += 1;
        Some(ahead)
    }

    /// Whether a wave's reads are still ahead of the merge, planned or read and not taken yet,
    /// which a page ending now would throw away after paying its device for them (F128)
    #[must_use]
    pub(super) fn holds_reads(&self) -> bool {
        // a partition in no wave, one its merge reads alone, or one counted from its entry was paid for
        // by nothing (O185)
        self.ahead.iter().any(|ahead| {
            !matches!(
                ahead.state,
                ReadState::Unplanned | ReadState::Alone | ReadState::Counted { .. }
            )
        })
    }

    /// Whether the archived partition at the front is in no wave yet
    #[must_use]
    pub(super) fn front_unplanned(&self) -> bool {
        // a partition a run failed to read is read alone, never planned again
        matches!(
            self.ahead.front(),
            Some(Ahead {
                state: ReadState::Unplanned,
                ..
            })
        )
    }

    /// Wait until the read of the partition at the front is answered, taking every answer that
    /// comes before it
    ///
    /// # Errors
    ///
    /// Fails if the page's reader ended with the front's read unanswered.
    pub(super) async fn wait_front(&mut self) -> Result<(), ServerError> {
        // the answers come in the order the reads finish, which is not the merge's
        while matches!(
            self.ahead.front(),
            Some(Ahead {
                state: ReadState::Planned,
                ..
            })
        ) {
            let answer = match self.answers.as_mut() {
                Some(answers) => answers.next().await,
                None => None,
            };
            let Some(answer) = answer else {
                return Err(ServerError::GlommioGeneric(
                    "a scan page's reader ended before its reads were answered".into(),
                ));
            };
            self.take(answer);
        }
        Ok(())
    }

    /// Put a read's answer on the partitions that wait for it
    ///
    /// # Arguments
    ///
    /// * `answer` - What the read answered
    fn take(&mut self, answer: Answer) {
        match answer {
            // each record of a run on its partition, verified as a read of it alone would be
            Answer::Run { first, records, freed } => {
                self.freed = self.freed.saturating_add(freed);
                for (at, record) in records.into_iter().enumerate() {
                    match self.slots.get(first + at).copied() {
                        Some(Slot::Partition(seq)) => {
                            if let Some(ahead) = self.numbered(seq) {
                                ahead.state = ReadState::Record(record);
                            }
                        }
                        // a record read on is kept for its own tablet's walk, and one its run refused is
                        // dropped, never the walk's to fail on (O191)
                        Some(Slot::ReadOn(entry)) => {
                            if let Ok(bytes) = record {
                                self.keep(entry, bytes);
                            }
                        }
                        None => {}
                    }
                }
            }
            // a run that failed whole leaves each of its records to be read alone, in the room
            // its read held
            Answer::Failed { first, len, freed } => {
                self.freed = self.freed.saturating_add(freed);
                for at in first..first + len {
                    // a record read on of it is read by nothing (O191)
                    if let Some(ahead) = self.slot(at) {
                        ahead.state = ReadState::Alone;
                    }
                }
            }
            // a chain read alone
            Answer::Chain { seq, read } => {
                if let Some(ahead) = self.numbered(seq) {
                    ahead.state = ReadState::Chain(read);
                }
            }
        }
    }

    /// The partition of one of the wave's records, by its place among them in disk order, none for a
    /// record read on
    ///
    /// # Arguments
    ///
    /// * `at` - The record's place
    fn slot(&mut self, at: usize) -> Option<&mut Ahead> {
        // a place the wave does not have names nothing, nor does a record read on
        match *self.slots.get(at)? {
            Slot::Partition(seq) => self.numbered(seq),
            Slot::ReadOn(_) => None,
        }
    }

    /// Keep a record a wave read on, a record kept already at its key giving its room back (O191)
    ///
    /// # Arguments
    ///
    /// * `entry` - Where its read found it
    /// * `bytes` - Its bytes, in a buffer of its own
    fn keep(&mut self, entry: ArchiveEntry, bytes: RecordBytes) {
        // counted once a key, the one it replaced let go
        match self.kept.insert(entry, bytes) {
            Some(replaced) => self.freed = self.freed.saturating_add(replaced),
            None => self.read_on += 1,
        }
    }

    /// Hand the walk what its page keeps: its tablet's records, whose bytes its page's draws count from
    /// here, and the keys it keeps of its other tablets (O191)
    ///
    /// # Arguments
    ///
    /// * `kept` - What the page hands it, its permits taken out already
    pub(super) fn hand(&mut self, kept: WalkKept) {
        let WalkKept {
            own,
            elsewhere,
            elsewhere_bytes,
            dropped,
        } = kept;
        self.kept = own;
        self.elsewhere = elsewhere;
        self.elsewhere_bytes = elsewhere_bytes;
        self.kept_dropped = dropped;
        self.keeps = true;
    }

    /// Whether the walk's page keeps what its waves read on (O191)
    #[must_use]
    pub(super) fn keeps(&self) -> bool {
        self.keeps
    }

    /// The place a partition's kept record was read at, if the walk holds one (O191)
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn kept_place(&self, key: u64) -> Option<ArchiveEntry> {
        self.kept.place_of(key).copied()
    }

    /// Let go of a partition's kept record, unused, its place no longer the one the walk's view names
    /// (O191)
    ///
    /// Returns its bytes, which the walk's page holds no longer.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn drop_kept(&mut self, key: u64) -> u64 {
        // counted as let go unused
        match self.kept.remove(key) {
            Some(bytes) => {
                self.kept_dropped += 1;
                bytes.len() as u64
            }
            None => 0,
        }
    }

    /// Take the record kept at a partition's place out of the store, as the merge hands it out (O191)
    ///
    /// # Arguments
    ///
    /// * `entry` - The place the walk's view names
    pub(super) fn take_kept(&mut self, entry: &ArchiveEntry) -> Option<RecordBytes> {
        // only the very place the view names
        if self.kept.place_of(entry.key) != Some(entry) {
            return None;
        }
        let record = self.kept.remove(entry.key)?;
        self.kept_taken += 1;
        Some(record)
    }

    /// Take the answers already in that the merge never took, their records read on kept, and hand the
    /// store out with what the walk counted of it, as the walk ends (O191)
    ///
    /// Returns the store, and the records read on, taken from it and let go unused.
    pub(super) fn ended(&mut self) -> (KeptRecords, u64, u64, u64) {
        // every answer already in, its partitions the walk's no longer and its records read on kept
        let mut answers = Vec::new();
        if let Some(waiting) = self.answers.as_mut() {
            while let Ok(Some(answer)) = waiting.try_next() {
                answers.push(answer);
            }
        }
        for answer in answers {
            if let Answer::Run { first, records, freed } = answer {
                self.freed = self.freed.saturating_add(freed);
                for (at, record) in records.into_iter().enumerate() {
                    if let (Some(Slot::ReadOn(entry)), Ok(bytes)) = (self.slots.get(first + at).copied(), record) {
                        self.keep(entry, bytes);
                    }
                }
            }
        }
        let store = std::mem::take(&mut self.kept);
        (store, self.read_on, self.kept_taken, self.kept_dropped)
    }

    /// The partition of a number, if it is still ahead of the merge
    ///
    /// # Arguments
    ///
    /// * `seq` - The partition's number
    fn numbered(&mut self, seq: u64) -> Option<&mut Ahead> {
        // a number behind the front was taken already
        let at = usize::try_from(seq.checked_sub(self.front)?).ok()?;
        self.ahead.get_mut(at)
    }

    /// The bytes the page's readers let go since this was last asked, which the page's draws count
    /// as held no longer (F134)
    pub(super) fn take_freed(&mut self) -> u64 {
        // each byte let go counted once
        std::mem::take(&mut self.freed)
    }

    /// The archive reads the page's readers issued
    #[must_use]
    pub(super) fn issued(&self) -> u64 {
        // a page that read no wave issued nothing
        self.figures.as_ref().map_or(0, |figures| figures.issued.get())
    }

    /// How long the page's readers waited for their device
    #[must_use]
    pub(super) fn paced(&self) -> Duration {
        // a page that read no wave waited for nothing
        self.figures.as_ref().map_or(Duration::ZERO, |figures| figures.paced.get())
    }

    /// The page's readers' polls so far: their own cpu
    /// ([F157](../../../../../docs/src/features/scan-cpu-by-part.md)) and those past each bound by the
    /// wall with the longest ([Resolved #375](../../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    #[must_use]
    pub(super) fn holds(&self) -> PollHolds {
        // a page that read no wave spent nothing reading
        self.figures.as_ref().map_or_else(PollHolds::default, |figures| figures.holds.get())
    }
}

impl PendingWalk {
    /// Plan a wave of a scan page's archive reads from the partition at the front of what it
    /// looked ahead to, draw it from the page's budget, and set its reader going
    ///
    /// The wave holds the archived partitions no resident copy shadows that the page could still
    /// hand out, counted with the resident partitions between them as the merge will count them,
    /// until the page's bounds of partitions or bytes are met. Their whole records are sorted by
    /// where they lie and cut into runs, a partition written as fragments is read alone, and the
    /// reads are issued in the order the merge needs them.
    ///
    /// Returns what the budget shed, if it had no room for the wave.
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    ///
    /// # Errors
    ///
    /// Fails if the archive map's pages cannot be read.
    pub(super) async fn plan_reads(
        &mut self,
        page: &WalkRows,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<Result<(), Shed>, ServerError> {
        // nothing is archived without a map, so there is nothing to read ahead of the merge
        let Some(map) = self.archived.inner.as_ref().map(|(map, _)| map.clone()) else {
            if let Some(front) = self.reads.ahead.front_mut() {
                front.state = ReadState::Alone;
            }
            return Ok(Ok(()));
        };
        let limit = self.bounds.limit.max(1);
        // the walk's order, which its resident partitions are compared with its archived ones by (O197)
        let named = self.bounds.keys.clone();
        // what the page holds already, counted as its merge counts it, the dead partitions it read
        // past among its bytes (item 371) and the partitions a count's walk counted by their rows among its
        // partitions (O231)
        let mut count = page.handed();
        let mut bytes = page.bytes.saturating_add(page.passed);
        let mut resident = self.resident.iter().peekable();
        // the wave's whole records with their partitions' numbers, and its reads by when needed
        let mut records: Vec<(ArchiveEntry, u64)> = Vec::new();
        let mut issue: Vec<(u64, Issue)> = Vec::new();
        // what the wave holds once read: the heap buffers its reads fill and the copies its readers
        // make; and the pieces its merge's folds over fragments will make (F134)
        let mut wave_bytes = 0u64;
        let mut copy_bytes = 0u64;
        // what the planned partitions may hold at most, for item 370's judgement of the next
        let mut planned_need = 0u64;
        // a wave holds at most what its device gives its scans in a second, so a page its device
        // holds back reads no further ahead than it can hand out soon (F128), counted in the bytes its
        // reads take of the device, as its pace charges them (item 449)
        // a Standard or Critical page's are never held, so no second of its device's bounds its wave (F175)
        let second = pace
            .as_deref()
            .filter(|pace| pace.read_at().gives_way())
            .map(|pace| pace.device().second_bytes());
        let alignment = map.read_alignment();
        let (mut planned, mut planned_bytes) = (0usize, 0u64);
        // whether the walk's own view ended in this wave, which is when it may read on, and whether it
        // takes what its page kept (O191)
        let mut view_ended = false;
        let takes_kept = self.reads.keeps() && !faults::read_on_held();
        let mut at = 0usize;
        loop {
            // the next partition looked ahead to, looked further for once every one is
            if at == self.reads.ahead.len() {
                // with no await where the view's cursors have it at hand (O189), and a read of the map's
                // runs it makes drawn and paced as the page's reads are (item 392)
                let next = match self.archived.try_next() {
                    Some(next) => Ok(next),
                    None => {
                        let mut map_reads =
                            PageMapReads::new(self.map_pace.as_mut().or(pace.as_deref_mut()), draws.as_deref_mut());
                        self.archived.next_with(&mut map_reads).await
                    }
                };
                let next = match next {
                    // and one its budget has no room for is the wave's shed (item 392)
                    Err(ServerError::Shoal(ShoalError::ScanBudget { needed, limit, .. })) => {
                        return Ok(Err(Shed { needed, limit }));
                    }
                    next => next?,
                };
                match next {
                    Some((key, chain)) => self.reads.ahead.push_back(Ahead {
                        key,
                        chain,
                        state: ReadState::Unplanned,
                    }),
                    None => {
                        view_ended = true;
                        break;
                    }
                }
            }
            let key = self.reads.ahead[at].key;
            // the resident partitions before it in the walk's order are handed out first, and one at its
            // key shadows it (O197)
            let mut shadowed = false;
            while let Some((resident_key, captured)) = resident.peek() {
                if walk_before(named.as_deref(), key, *resident_key) {
                    break;
                }
                if captured.is_certain() {
                    count += 1;
                    bytes = bytes.saturating_add(captured.bound_bytes());
                }
                shadowed |= *resident_key == key;
                resident.next();
            }
            // nothing past the page's bounds is planned, nor past its device's second once one
            // partition is
            let past_second = second.is_some_and(|second| planned > 0 && planned_bytes >= second);
            if count >= limit || bytes >= self.bounds.max_bytes || past_second {
                break;
            }
            let seq = self.reads.front + at as u64;
            // the live rows its entry counts, where the page counts its rows alone and nothing resident
            // shadows it (O185, [O203](../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
            let counted = if !shadowed && matches!(self.reads.ahead[at].state, ReadState::Unplanned) {
                self.entry_counted(&self.reads.ahead[at].chain)
            } else {
                None
            };
            let ahead = &mut self.reads.ahead[at];
            // a page that may cut a partition reads none ahead that it will not hand out whole: the
            // one it goes on inside, one too large for any page, and one that does not fit what it
            // has left, which its merge judges when it reaches it
            // ([F142](../../../../../docs/src/features/split-partitions.md)); one its entry counts is
            // counted whole however large, and never read (O203)
            if self.bounds.cut && !shadowed && matches!(ahead.state, ReadState::Unplanned) {
                let partition_bytes = chain_bytes(&ahead.chain);
                let resumed = self.bounds.resume.is_some() && key == self.bounds.start;
                let oversize = self.sort_keys.is_some()
                    && !ahead.chain.is_single()
                    && partition_bytes > self.bounds.max_bytes
                    && counted.is_none();
                let unfit = (count > 0 || bytes > 0)
                    && bytes.saturating_add(partition_bytes) > self.bounds.max_bytes;
                if resumed || oversize || unfit {
                    // the merge's next is its own to read, or to judge where its entry counts it, and
                    // anything further waits for it
                    if at == 0 {
                        ahead.state = match counted {
                            Some(rows) if !resumed => ReadState::Counted { rows },
                            _ => ReadState::Alone,
                        };
                    }
                    break;
                }
            }
            // a count's partition its table counts from its entry goes into no wave: nothing is drawn,
            // paced or read for it, and it counts toward the page's bounds as its merge will count it, at
            // its records' size, so a count's pages end where they would had it been read
            // ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
            if !shadowed && matches!(self.reads.ahead[at].state, ReadState::Unplanned) {
                if let Some(rows) = counted {
                    let ahead = &mut self.reads.ahead[at];
                    ahead.state = ReadState::Counted { rows };
                    count += 1;
                    bytes = bytes.saturating_add(chain_bytes(&ahead.chain));
                    at += 1;
                    continue;
                }
            }
            // a record its page kept at the very place its view names is taken from the store as the merge
            // reaches it, with no read, and counts toward the wave's bounds as a planned one; one kept at
            // another place is let go, and its partition planned as any is
            // ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
            if takes_kept && !shadowed && matches!(self.reads.ahead[at].state, ReadState::Unplanned) {
                let chain = &self.reads.ahead[at].chain;
                if let Some(place) = self.reads.kept_place(key) {
                    if chain.is_single() && place == chain.base {
                        let partition_bytes = chain_bytes(chain);
                        self.reads.ahead[at].state = ReadState::Kept;
                        count += 1;
                        bytes = bytes.saturating_add(partition_bytes);
                        planned += 1;
                        at += 1;
                        continue;
                    }
                    // its page holds it no longer
                    let freed = self.reads.drop_kept(key);
                    if let Some(draws) = draws.as_deref_mut() {
                        draws.release(freed);
                    }
                }
            }
            let ahead = &mut self.reads.ahead[at];
            if !shadowed && matches!(ahead.state, ReadState::Unplanned) {
                // a whole record goes into a run, and a chain is read alone
                let partition_bytes = chain_bytes(&ahead.chain);
                // what it may hold at most: its records' buffers as if each were read alone, with a
                // run's gap, and the room a fold over its fragments makes its pieces in, which no
                // other record of it needs since each is handed out where its read put it (F134): a
                // record's room and the fragments', since the fold gives each record's read back once
                // it has read past it, never a copy of the whole (O168), or a lone row's fragment's
                // where the fragments' could never fit the budget beside its reads (item 481)
                let own = chain_need(&map, &ahead.chain);
                let limit = draws.as_deref().map_or(u64::MAX, PageDraws::limit);
                let folded = super::fold_room(&ahead.chain, self.archived.bound()).beside(own, limit);
                let need = own.saturating_add(folded).saturating_add(RUN_GAP);
                // past the wave's first partition, none the budget could not hold with the rest: a
                // wave read ahead of a first partition the budget holds alone left it no room, and
                // the page was shed on every ask (item 370)
                let wave_need = planned_need.saturating_add(need);
                if planned > 0 && draws.as_deref().is_some_and(|draws| !draws.could_hold(wave_need)) {
                    break;
                }
                planned_need = wave_need;
                copy_bytes = copy_bytes.saturating_add(folded);
                // a partition in pieces is read alone as a chain is, never as its base in a run,
                // which would hand out its first record's rows alone (F133)
                if ahead.chain.is_single() {
                    records.push((ahead.chain.base, seq));
                } else {
                    // a record a buffer, each handed out where its read put it
                    wave_bytes = wave_bytes.saturating_add(chain_need(&map, &ahead.chain));
                    issue.push((
                        seq,
                        Issue::Chain {
                            seq,
                            key,
                            chain: ahead.chain.clone(),
                        },
                    ));
                }
                ahead.state = ReadState::Planned;
                count += 1;
                bytes = bytes.saturating_add(partition_bytes);
                planned += 1;
                planned_bytes = planned_bytes.saturating_add(super::chain_device_bytes(&ahead.chain, alignment));
            }
            at += 1;
        }
        // the resident partitions past the view's end, which the walk hands out after its archived ones,
        // counted as its merge will count them, so what it reads on leaves them room (O191)
        let reads_on = view_ended && !records.is_empty() && draws.is_some() && pace.is_some() && self.reads_on();
        let (rest, rest_bytes) = if reads_on {
            resident
                .filter(|(_, captured)| captured.is_certain())
                .fold((0usize, 0u64), |(rest, bytes), (_, captured)| (rest + 1, bytes.saturating_add(captured.bound_bytes())))
        } else {
            (0, 0)
        };
        // the whole records in disk order, cut into runs across a few KiB at most
        records.sort_unstable_by_key(|(entry, _)| (entry.archive, entry.offset));
        let (entries, seqs): (Vec<ArchiveEntry>, Vec<u64>) = records.into_iter().unzip();
        let runs = run_ranges(&entries, RUN_GAP, RUN_SPAN);
        let mut cut = own_reads(&map, entries, &seqs, &runs);
        wave_bytes = wave_bytes.saturating_add(cut.drawn);
        // the whole wave drawn before any of it is read, so no buffer is read past the budget (F118),
        // and the pieces its merge's folds will make with it, so a page never holds its reads while it
        // waits for room for what its folds make
        // ([item 374](../../../../../docs/src/appendix/resolved/scan-draws-held-and-waited.md)); a
        // record handed out where its read put it needs no more (F134)
        if let Some(draws) = draws.as_deref_mut() {
            if let Err(shed) = draws.cover_ahead(wave_bytes, copy_bytes).await {
                return Ok(Err(shed));
            }
        }
        // the wave's last runs read on through its page's later tablets' records lying right after them,
        // within what the page may still hand out, what its device gives its scans in a second and what its
        // page may keep; drawn apart once its own runs are, and never waited for: a budget with no room
        // for it at once leaves the runs the walk's own
        // ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
        if let (true, Some(draws)) = (reads_on, draws.as_deref_mut()) {
            let rows_left = limit.saturating_sub(count.saturating_add(rest));
            let bytes_left = self.bounds.max_bytes.saturating_sub(bytes.saturating_add(rest_bytes));
            let on = self.look_on(&map, rows_left, bytes_left).await;
            if !on.is_empty() {
                let device_room = second.map_or(u64::MAX, |second| second.saturating_sub(planned_bytes));
                let cap = second.unwrap_or(u64::MAX).min(draws.limit() / KEPT_SHARE);
                let kept_room = cap.saturating_sub(self.reads.elsewhere_bytes.saturating_add(self.reads.kept.bytes()));
                let wider = cut_reads(&map, &cut.entries, &seqs, &runs, &on, device_room, kept_room);
                let extra = wider.drawn.saturating_sub(cut.drawn);
                if extra > 0 && draws.try_cover(extra) {
                    cut = wider;
                }
            }
        }
        let CutReads {
            entries,
            slots,
            issue: runs_issued,
            ..
        } = cut;
        issue.extend(runs_issued);
        // issued in the order the merge needs them, so its next partition is never queued behind
        // ones it reaches later
        issue.sort_unstable_by_key(|(need, _)| *need);
        // its reader set going off the merge, the wave before it done with
        let (answers, answered) = futures::channel::mpsc::unbounded();
        // made with the page's first wave (O154)
        let figures = self.reads.figures.get_or_insert_with(Rc::default).clone();
        let reader = read_wave(
            map,
            entries.into(),
            issue.into_iter().map(|(_, issue)| issue).collect(),
            pace.as_deref().map(PagePace::beside),
            answers,
            figures.clone(),
        );
        // its own cpu and its wall counted at every poll, so a reader its page drops still says what
        // it took (F157) and how long each poll held its shard (item 375), its own cpu by the wall
        // unless a test asked for its thread's clock (O212)
        let reader = CountedCpu::with_clock(Box::pin(reader), PollClock::of_pages(), move |time: PollTime| {
            let mut holds = figures.holds.get();
            holds.count(time.wall_ns, time.cpu_ns);
            figures.holds.set(holds);
        });
        self.reads.slots = slots;
        self.reads.answers = Some(answered);
        // at the I/O priority its page's task runs at, which a spawned task never takes by itself, so a Standard or
        // Critical page's partition reads never carry the scan queue's Bulk priority
        // ([Resolved #520](../../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
        let priority = glommio::executor().io_priority();
        self.reads.reader = Some(glommio::spawn_local(glommio::io::with_io_priority(priority, reader)));
        Ok(Ok(()))
    }
}

impl PendingWalk {
    /// Whether this walk's waves may read on into its page's later tablets: a scan's page over several
    /// tablets that keeps what it reads on, of a span of keys its capture covered to its tablet's end, and
    /// neither ordered nor counting its rows alone
    /// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    fn reads_on(&self) -> bool {
        // a page that keeps nothing, an ordered page's walk of named keys, a count's partitions never read,
        // a walk whose own view ends before its tablet does, and a test that holds it read nothing on
        self.reads.keeps()
            && self.bounds.plan
            && self.bounds.keys.is_none()
            && !self.bounds.counts
            && !self.more_past_end()
            && !faults::read_on_held()
    }

    /// The records of the page's later tablets a wave may read on into, in disk order: each partition of
    /// one record in key order, as a view of their ranges made now hands them out, within the rows and
    /// bytes the walk may still hand out, none its page keeps already (O191)
    ///
    /// The view reads the map only through the pages the scans' cache holds, which the walk's own view
    /// read ahead into (O181): a page it does not hold ends it, as does any error, and it reads nothing of
    /// the device ([`CachedOnly`]). It is made here, off the loop, and dropped here, so its runs never
    /// outlive this wave.
    ///
    /// # Arguments
    ///
    /// * `map` - The table's archive map
    /// * `rows_left` - The partitions the walk may still hand out
    /// * `bytes_left` - The bytes it may still hand out
    async fn look_on(&self, map: &Arc<ArchiveMap>, rows_left: usize, bytes_left: u64) -> Vec<ArchiveEntry> {
        // the page's tablets after this walk's, a few dozen at most
        let Some(then) = self.bounds.read_on.then.as_deref() else {
            return Vec::new();
        };
        let past = then.partition_point(|tablet| *tablet <= self.bounds.tablet);
        let ranges: Vec<(u64, u64)> = then[past..].iter().take(LOOK_ON_TABLETS).map(|tablet| tablet_range(*tablet)).collect();
        if ranges.is_empty() || rows_left == 0 {
            return Vec::new();
        }
        // a view of them that reads fields records where the walk's own does
        let mut view = ArchivedWalk::new(map.clone(), map.scan_look_on(ranges))
            .fields_only(self.archived.reads_fields())
            .record_bound(self.archived.bound());
        let (mut rows, mut bytes) = (rows_left, bytes_left);
        let mut on = Vec::new();
        // every partition the cache's pages name, in key order, counted as the page's later walks will
        // count it; a record of one, kept nowhere yet, read on
        while let Ok(Some((key, chain))) = view.next_with(&mut CachedOnly).await {
            let partition_bytes = chain_bytes(&chain);
            if rows == 0 || partition_bytes > bytes {
                break;
            }
            rows -= 1;
            bytes -= partition_bytes;
            let kept = self.reads.kept.holds(key) || self.reads.elsewhere.binary_search(&key).is_ok();
            if chain.is_single() && !kept {
                on.push(chain.base);
            }
        }
        on.sort_unstable_by_key(|entry| (entry.archive, entry.offset));
        on
    }
}

/// The reads of a walk's look-on view: none of the device, so a page of the map the scans' cache does not
/// hold ends the view, never paced, drawn or waited for in the wave's path
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
struct CachedOnly;

impl RunReads for CachedOnly {
    /// Refuse every read of the device
    ///
    /// # Arguments
    ///
    /// * `_bytes` - What the read would read
    ///
    /// # Errors
    ///
    /// Always, so nothing is read.
    async fn admit(&mut self, _bytes: u64) -> Result<(), ServerError> {
        Err(ServerError::GlommioGeneric("a walk's look-on view reads nothing of the device".into()))
    }

    /// Nothing was admitted, so nothing is let go
    ///
    /// # Arguments
    ///
    /// * `_bytes` - What it read
    fn done(&mut self, _bytes: u64) {}
}

/// A wave's runs as they are issued: its whole records in disk order, what each is for, each run's read,
/// and what they draw
struct CutReads {
    /// The records the runs read, in disk order, each run's own first and those it reads on after
    entries: Vec<ArchiveEntry>,
    /// What each record is for
    slots: Vec<Slot>,
    /// Each run's read, by the number of the partition the merge needs first from it
    issue: Vec<(u64, Issue)>,
    /// What the runs draw: their buffers and the copies their readers make
    drawn: u64,
}

/// A wave's runs over its own records alone, as every wave read before O191: its records moved in as
/// they are, each for its partition
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `entries` - The wave's own whole records, in disk order
/// * `seqs` - Each one's partition's number
/// * `runs` - Their runs
fn own_reads(map: &ArchiveMap, entries: Vec<ArchiveEntry>, seqs: &[u64], runs: &[Range<usize>]) -> CutReads {
    // each run read alone, needed from its first partition in key order
    let mut drawn = 0u64;
    let mut issue = Vec::with_capacity(runs.len());
    for run in runs {
        let (copy, buffer, run_drawn) = run_cut(map, &entries[run.clone()], run.len());
        drawn = drawn.saturating_add(run_drawn);
        let need = seqs[run.clone()].iter().copied().min().unwrap_or(u64::MAX);
        issue.push((
            need,
            Issue::Run {
                run: run.clone(),
                own: run.len(),
                copy,
                buffer,
                drawn: run_drawn,
            },
        ));
    }
    CutReads {
        entries,
        slots: seqs.iter().map(|seq| Slot::Partition(*seq)).collect(),
        issue,
        drawn,
    }
}

/// Cut a wave's runs over its own records, each read on through the records of its page's later tablets
/// that lie right after it in its archive: within the run gap of the last, the run's span and short of
/// the wave's next run, so no run is added and none grows into another, and within what the device and
/// the page's store have room for
/// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
///
/// With no record to read on, every run is the walk's own as [`own_reads`] cuts it.
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `entries` - The wave's own whole records, in disk order
/// * `seqs` - Each one's partition's number
/// * `runs` - Their runs
/// * `on` - The records the wave may read on into, in disk order
/// * `device_room` - The device's bytes the runs may grow by
/// * `kept_room` - The bytes the page's store may grow by
fn cut_reads(
    map: &ArchiveMap,
    entries: &[ArchiveEntry],
    seqs: &[u64],
    runs: &[Range<usize>],
    on: &[ArchiveEntry],
    mut device_room: u64,
    mut kept_room: u64,
) -> CutReads {
    let alignment = map.read_alignment();
    let mut cut = CutReads {
        entries: Vec::with_capacity(entries.len()),
        slots: Vec::with_capacity(entries.len()),
        issue: Vec::with_capacity(runs.len()),
        drawn: 0,
    };
    let mut next_on = 0usize;
    for (at, run) in runs.iter().enumerate() {
        let own = &entries[run.clone()];
        let Some(first) = own.first() else {
            continue;
        };
        // its own records first, each for its partition, needed from its first partition in key order
        let from = cut.entries.len();
        cut.entries.extend_from_slice(own);
        cut.slots.extend(seqs[run.clone()].iter().map(|seq| Slot::Partition(*seq)));
        let need = seqs[run.clone()].iter().copied().min().unwrap_or(u64::MAX);
        // where its read starts and ends, and where the wave's next run begins in its archive
        let archive = first.archive;
        let start = span_start(own);
        let mut end = start + span_of(own);
        let next_start = runs
            .get(at + 1)
            .map(|next| &entries[next.clone()])
            .filter(|next| next.first().is_some_and(|next| next.archive == archive))
            .map_or(u64::MAX, span_start);
        // a record to read on before this run's end lies in no run's tail
        while on.get(next_on).is_some_and(|record| (record.archive, record.offset) < (archive, end)) {
            next_on += 1;
        }
        // then each that lies right after it, while it is within the run's gap, its span, the next run's
        // start, the device's room and the store's
        while let Some(record) = on.get(next_on) {
            let record_end = record.offset + record.size as u64;
            let gap = record.offset.saturating_sub(RECORD_LEAD).saturating_sub(end);
            if record.archive != archive || gap > RUN_GAP || record_end - start > RUN_SPAN || record_end > next_start {
                break;
            }
            let more = super::device_bytes(start, record_end, alignment).saturating_sub(super::device_bytes(start, end, alignment));
            if more > device_room || record.size as u64 > kept_room {
                break;
            }
            device_room -= more;
            kept_room -= record.size as u64;
            cut.entries.push(*record);
            cut.slots.push(Slot::ReadOn(*record));
            end = record_end;
            next_on += 1;
        }
        // its buffer, whether its own records are copied out of it, and what it draws
        let (copy, buffer, drawn) = run_cut(map, &cut.entries[from..], own.len());
        cut.drawn = cut.drawn.saturating_add(drawn);
        cut.issue.push((
            need,
            Issue::Run {
                run: from..cut.entries.len(),
                own: own.len(),
                copy,
                buffer,
                drawn,
            },
        ));
    }
    cut
}

/// The heap buffer a run's read fills, whether its reader copies its own records out of it, and what its
/// wave draws for it: its buffer, the copies of its own records it makes, and a copy of each record it
/// reads on (F134, O191)
///
/// A run whose own records fill less than half its buffer is copied out and its buffer let go, so a page
/// of scattered small records holds their bytes, never a block each; any other's own records are handed
/// out where the read put them, but for a record that lies off a boundary, which is copied. A record read
/// on is always copied into a buffer of its own, which is the only copy made of it, so each kept record
/// holds exactly its bytes.
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `records` - The run's records, its own first
/// * `own` - How many of them are the walk's own
fn run_cut(map: &ArchiveMap, records: &[ArchiveEntry], own: usize) -> (bool, u64, u64) {
    let own = own.min(records.len());
    let buffer = map.read_buffer_len(span_start(records), span_of(records));
    // judged on the walk's own bytes against the whole buffer
    let mine = &records[..own];
    let held: u64 = mine.iter().map(|entry| entry.size as u64).sum();
    let copy = held.saturating_mul(2) < buffer;
    let copies: u64 = if copy { held } else { mine.iter().map(misaligned_copy).sum() };
    let read_on: u64 = records[own..].iter().map(|entry| entry.size as u64).sum();
    (copy, buffer, buffer.saturating_add(copies).saturating_add(read_on))
}

/// Read a wave's reads, each paced by its device before it is issued and at most
/// [`READS_IN_FLIGHT`] at once, and send each one's answer to the page's merge once read
///
/// # Arguments
///
/// * `map` - The archive map the reads go through
/// * `entries` - The wave's whole records in disk order
/// * `issue` - The reads, in the order the merge needs them
/// * `pace` - The page's pace through its device, none for a page its node does not pace
/// * `answers` - Where each read's answer goes
/// * `figures` - What the page's readers count
async fn read_wave(
    map: Arc<ArchiveMap>,
    entries: Rc<[ArchiveEntry]>,
    issue: Vec<Issue>,
    pace: Option<PagePace>,
    answers: UnboundedSender<Answer>,
    figures: Rc<ReaderFigures>,
) {
    // the device whose scan reads in flight each read holds its place among (F128), and whether
    // anything still waits for the page, which its reads' waits look at (item 355)
    let device = pace.as_ref().map(|pace| pace.device().clone());
    let watch = pace.as_ref().and_then(PagePace::watch);
    // and the page's level, so only a Bulk page's reads take places among them (F175)
    let at = pace.as_ref().map_or(ReadAt::bulk(0), PagePace::read_at);
    // and the whole blocks of the map's alignment each read takes of the device (item 449)
    let alignment = map.read_alignment();
    // the reads paced a group at a time in the order they are issued, so the page's credit carries
    // from one group to the next and each group reaches its device together (item 346)
    let paced = futures::stream::unfold((issue.into_iter().peekable(), pace), {
        let (entries, figures) = (entries.clone(), figures.clone());
        move |(mut issue, mut pace)| {
            let (entries, figures) = (entries.clone(), figures.clone());
            async move {
                let first = issue.next()?;
                let mut group = vec![first];
                if let Some(pace) = pace.as_mut() {
                    let bytes = group_of(&mut issue, &mut group, pace, &entries, alignment);
                    let before = pace.waited();
                    let taken = pace.take(bytes).await;
                    figures.paced.set(figures.paced.get() + pace.waited().saturating_sub(before));
                    // a page nobody waits for any more issues nothing more, and its merge ends at its
                    // next step (item 355)
                    if !taken {
                        return None;
                    }
                }
                Some((futures::stream::iter(group), (issue, pace)))
            }
        }
    })
    .flatten();
    // at most READS_IN_FLIGHT read at once, each holding its place among its device's scan reads
    // in flight while it reads, and answered as soon as it is read
    paced
        .map(|next| read_one(map.clone(), entries.clone(), next, figures.clone(), device.clone(), watch.clone(), at))
        .buffer_unordered(READS_IN_FLIGHT)
        .for_each(|answer| {
            // a page that ended takes no more answers, and cancels its reader as it drops
            let _ = answers.unbounded_send(answer);
            futures::future::ready(())
        })
        .await;
}

/// Gather the reads a paced group takes its device's credit for at once: after its first, the
/// next ones while the group holds fewer than its device holds in flight and they fit what one
/// take of its pace holds, so the group's reads reach the device together and overlap there,
/// where a disk, one take of which holds about a read, still reads them one at a time (item 346)
///
/// Returns the group's bytes.
///
/// # Arguments
///
/// * `issue` - The wave's reads not issued yet, in the order the merge needs them
/// * `group` - The group, its first read in it
/// * `pace` - The page's pace through its device
/// * `entries` - The wave's whole records in disk order
/// * `alignment` - The map's read alignment, whose whole blocks each read takes of its device
fn group_of(
    issue: &mut std::iter::Peekable<std::vec::IntoIter<Issue>>,
    group: &mut Vec<Issue>,
    pace: &PagePace,
    entries: &[ArchiveEntry],
    alignment: u64,
) -> u64 {
    // as many as the device holds in flight, within what one take of its pace holds
    let bound = usize::try_from(pace.device().reads_bound()).unwrap_or(usize::MAX);
    let room = pace.device().chunk();
    let mut bytes: u64 = group.iter().map(|read| read.bytes(entries, alignment)).sum();
    while group.len() < bound {
        let Some(next) = issue.peek() else {
            break;
        };
        let more = next.bytes(entries, alignment);
        if bytes.saturating_add(more) > room {
            break;
        }
        bytes += more;
        group.extend(issue.next());
    }
    bytes
}

/// Issue one of a wave's reads and say what it answered
///
/// # Arguments
///
/// * `map` - The archive map the read goes through
/// * `entries` - The wave's whole records in disk order
/// * `issue` - The read
/// * `figures` - What the page's readers count
/// * `device` - The device's pace, whose scan reads in flight the read holds a place among, none
///   for a page its node does not pace
/// * `watch` - Whether anything still waits for the page, none for a page nothing waits on with a
///   deadline (item 355)
/// * `at` - The page's level and the shard it is read on: only a Bulk page's read takes a place, a
///   higher one's counted as its device's I/O instead ([F175](../../../../../docs/src/features/latency-levels-at-a-device.md))
async fn read_one(
    map: Arc<ArchiveMap>,
    entries: Rc<[ArchiveEntry]>,
    issue: Issue,
    figures: Rc<ReaderFigures>,
    device: Option<Arc<crate::server::scans::TablePace>>,
    watch: Option<Arc<PageWatch>>,
    at: ReadAt,
) -> Answer {
    // a test may lengthen its reader's poll at each read it issues (item 375), and hold a page's
    // reads once they are drawn and paced
    faults::stretch_page_poll(faults::PagePoll::Reader);
    faults::wait_page_reads(map.table_name()).await;
    // what priority its reads carry, for a test of a page's level (Resolved #520)
    #[cfg(test)]
    tests::READ_PRIORITIES.with(|seen| seen.borrow_mut().push(glommio::executor().io_priority()));
    // what the read takes of its device, which its place among the device's scan reads counts and teaches it
    let bytes = issue.bytes(&entries, map.read_alignment());
    match issue {
        Issue::Run {
            run,
            own,
            copy,
            buffer,
            drawn,
        } => {
            figures.issued.set(figures.issued.get() + 1);
            let records = &entries[run.clone()];
            // one read of the run, every record in it verified apart, its archive let go whether
            // or not the read worked
            let read = async {
                let Some(first) = records.first() else {
                    return Ok(Vec::new());
                };
                let archive = map.get_archive(&first.archive).await?;
                // a place among the device's scan reads in flight, held for the read alone, its
                // time the scans' busy time on the device, so the archive's open and its release
                // are no part of it (F128, item 346); none for a page given up while it waited,
                // which reads nothing (item 355)
                let place = match &device {
                    Some(device) => match device.read_at(bytes, watch.as_deref(), at).await {
                        Some(place) => Some(place),
                        None => {
                            archive.release().await?;
                            return Err(super::given_up());
                        }
                    },
                    None => None,
                };
                // into a buffer of the heap's, whose records cross with the page (F134)
                let read = map.read_run_shared(&archive, records).await;
                drop(place);
                let released = archive.release().await;
                let read = read?;
                released?;
                Ok::<_, ServerError>(read)
            }
            .await;
            match read {
                Ok(mut records) => {
                    // a run its own records fill little of is copied out, its buffer let go with the last
                    // of its records (F134); each record read on is copied into a buffer of its own unless
                    // its misalignment copied it already, and one refused gives its copy's room back (O191)
                    let mut freed = if copy { buffer } else { 0 };
                    for (at, record) in records.iter_mut().enumerate() {
                        let read_on = at >= own;
                        match record {
                            Ok(bytes) if (copy || read_on) && bytes.is_read() => *bytes = RecordBytes::from(aligned(bytes)),
                            Ok(_) => {}
                            Err(_) if read_on => {
                                freed = freed.saturating_add(entries.get(run.start + at).map_or(0, |entry| entry.size as u64));
                            }
                            Err(_) => {}
                        }
                    }
                    Answer::Run {
                        first: run.start,
                        records,
                        freed,
                    }
                }
                // an archive gone under the page, or a read that failed whole: each record is
                // read alone as the merge reaches it, followed to where it moved as a read of it
                // alone would be
                Err(error) => {
                    event!(Level::DEBUG, msg = "a scan page's run could not be read whole; its records are read alone", table = map.table_name(), records = run.len(), error = ?error);
                    Answer::Failed {
                        first: run.start,
                        len: run.len(),
                        freed: drawn,
                    }
                }
            }
        }
        // a chain's records a read each, each verified apart and none folded, followed if it
        // moved, all of them under one place among the device's scan reads, since they are read one
        // at a time (F133)
        Issue::Chain { seq, key, chain } => {
            figures
                .issued
                .set(figures.issued.get() + (1 + chain.pieces.len() + chain.fragments.len()) as u64);
            let _place = match &device {
                Some(device) => match device.read_at(bytes, watch.as_deref(), at).await {
                    Some(place) => Some(place),
                    // a page given up while it waited reads nothing, and its merge ends on this
                    // answer, the page counted as given up whatever it came to (item 355)
                    None => {
                        return Answer::Chain {
                            seq,
                            read: Err(super::given_up()),
                        }
                    }
                },
                None => None,
            };
            Answer::Chain {
                seq,
                read: map.read_records_from::<RecordBytes>(key, chain).await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{run_ranges, ArchiveEntry, READS_IN_FLIGHT, RUN_GAP, RUN_SPAN};
    use crate::server::level_queues::{at_level, io_priority};
    use crate::shared::levels::LatencyLevel;
    use glommio::io::IoPriority;
    use std::cell::RefCell;

    thread_local! {
        /// The I/O priority each of a page's reads ran at, on this thread (Resolved #520)
        pub(super) static READ_PRIORITIES: RefCell<Vec<IoPriority>> = const { RefCell::new(Vec::new()) };
    }
    use crate::server::budget::Budget;
    use crate::server::errors::ShoalError;
    use crate::server::faults;
    use crate::server::scans::{PagePace, ReadAt, TablePace};
    use crate::server::steps::Steps;
    use crate::server::tables::storage::fs::conf::{
        FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
    };
    use crate::server::tables::storage::fs::map::write_record;
    use crate::server::tables::storage::fs::ArchiveMap;
    use crate::server::tables::walk::{
        aligned, ArchivedWalk, Captured, CountedPartitions, Folded, KeptRecords, NamedKeys, PageDraws, PendingWalk,
        ReadOn, WalkBounds, WalkKept, WalkRows, PACED_BOUND,
    };
    use crate::server::tables::partitions::RecordBytes;
    use crate::server::tables::storage::fs::map::tablet_range;
    use crate::server::ServerError;
    use crate::shared::identity::TableId;
    use futures::AsyncWriteExt;
    use glommio::LocalExecutor;
    use rkyv::util::AlignedVec;
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;
    use uuid::Uuid;

    /// The table these rows read, a name of their own since the hold on a page's reads is keyed
    /// by table
    const TABLE: &str = "PageReadsTest";

    /// Held by each row for its whole length: two of them hold this table's reads, and the count
    /// of reads waiting is process wide
    static SERIAL: Mutex<()> = Mutex::new(());

    /// Take a row's turn, whichever row before it panicked, with no read of the table held
    fn turn() -> MutexGuard<'static, ()> {
        let turn = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        faults::hold_page_reads(TableId::of(TABLE).0, false);
        faults::hold_read_on(false);
        turn
    }

    /// A directory on a filesystem that reads directly, under cargo's target dir rather than a
    /// tmpfs, where glommio reads through the page cache
    fn test_dir() -> TempDir {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
        std::fs::create_dir_all(&base).expect("a test directory");
        TempDir::new_in(&base).expect("a test directory")
    }

    /// An archive map of this module's table, its directories in place
    ///
    /// # Arguments
    ///
    /// * `temp_dir` - The directory to keep the table's storage in
    // shared as a table's storage shares its map, on one executor
    #[allow(clippy::arc_with_non_send_sync)]
    async fn archive_map(temp_dir: &TempDir) -> (FileSystemTableConf, Arc<ArchiveMap>) {
        let conf = FileSystemTableConf::builder()
            .latency_sensitive(FileSystemLatencyWriterConf::default().path(temp_dir.path()))
            .throughput_sensitive(FileSystemThroughputWriterConf::default().path(temp_dir.path()));
        conf.setup_paths(TABLE).await.unwrap();
        let map = ArchiveMap::new("shard-0", TABLE, &conf).await.unwrap();
        (conf, Arc::new(map))
    }

    /// The payload of a partition at a version
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `version` - Its version
    /// * `size` - Its length
    fn payload_of(key: u64, version: u64, size: usize) -> Vec<u8> {
        (0..size).map(|at| (key.wrapping_add(version * 7).wrapping_add(at as u64) % 251) as u8).collect()
    }

    /// Write records into the map's active archive one after another, each keyed one set in the
    /// map over whatever it held; a record of no key is another partition's bytes the walks never
    /// name
    ///
    /// Returns each record's entry, in the order written.
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `records` - Each record's key and payload length
    /// * `version` - The version every payload is written at
    async fn write(map: &ArchiveMap, records: &[(Option<u64>, usize)], version: u64) -> Vec<ArchiveEntry> {
        let mut writer = map.get_active_writer().await.unwrap();
        let archive = *map.active.borrow();
        let mut entries = Vec::with_capacity(records.len());
        for (key, size) in records {
            let named = key.unwrap_or(u64::MAX);
            let offset = write_record(&mut writer, &payload_of(named, version, *size)).await.unwrap();
            let entry = ArchiveEntry {
                key: named,
                archive,
                offset,
                size: *size,
            };
            if let Some(key) = key {
                let old = map.chain_of(*key).await.unwrap();
                map.set_partition(*key, entry, old.as_ref());
            }
            entries.push(entry);
        }
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        entries
    }

    /// Flip one byte in the middle of a record's payload on disk
    ///
    /// # Arguments
    ///
    /// * `conf` - The table's settings, for its archive's path
    /// * `entry` - The record
    fn flip_a_byte(conf: &FileSystemTableConf, entry: &ArchiveEntry) {
        use std::io::{Read, Seek, SeekFrom, Write};
        let path = conf.get_archive_path(TABLE).join(entry.archive.to_string());
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let at = entry.offset + entry.size as u64 / 2;
        file.seek(SeekFrom::Start(at)).unwrap();
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x40;
        file.seek(SeekFrom::Start(at)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
    }

    /// The test table's partition from what was read: its archived bytes as they are
    fn fold(
        _key: u64,
        archived: Option<crate::server::tables::walk::Look<'_>>,
        _resident: Option<&[u8]>,
    ) -> Result<Option<Folded>, ServerError> {
        // every archived record handed out as it lies, as a table's fold hands one out (F134)
        Ok(archived.map(|_| Folded::AsItLies(1)))
    }

    /// A page of the table's archived partitions in a range, nothing resident
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `low` - The first key of the range
    /// * `high` - The last key of the range
    /// * `scan` - Whether it is a scan's page, which reads in runs, or a driver's
    fn page_of(map: &Arc<ArchiveMap>, low: u64, high: u64, scan: bool) -> PendingWalk {
        let bounds = WalkBounds {
            tablet: 0,
            start: low,
            high,
            limit: 1000,
            max_bytes: 1 << 20,
            plan: scan,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // the view a table's walk takes, its cursors reading the map ahead to the page's high end
        let archived = ArchivedWalk::new(map.clone(), map.scan_walk(low, high, high, None));
        PendingWalk::new(bounds, high, VecDeque::new(), archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
    }

    /// A scan's page of the table's archived partitions in a range that reads fields records where
    /// partitions have them, nothing resident (F155)
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `low` - The first key of the range
    /// * `high` - The last key of the range
    fn fields_page_of(map: &Arc<ArchiveMap>, low: u64, high: u64) -> PendingWalk {
        let bounds = WalkBounds {
            tablet: 0,
            start: low,
            high,
            limit: 1000,
            max_bytes: 1 << 20,
            plan: true,
            cut: false,
            resume: None,
            fields: true,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // the view a table's walk of fields alone takes
        let archived = ArchivedWalk::new(map.clone(), map.scan_walk(low, high, high, None)).fields_only(true);
        PendingWalk::new(bounds, high, VecDeque::new(), archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
    }

    /// Write partitions' whole records and then, after all of them, a fields record beside each one
    /// named, with one writer as a merge's stretch lies, and set each partition's chain (F155)
    ///
    /// Returns each whole record's entry and each fields record's, in the order written.
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `records` - Each partition's key, its whole record's length, and whether it has a fields
    ///   record, its whole record's payload written at version 1
    /// * `size` - Each fields record's length, its payload written at version 2
    async fn write_with_fields(map: &ArchiveMap, records: &[(u64, usize, bool)], size: usize) -> (Vec<ArchiveEntry>, Vec<ArchiveEntry>) {
        use crate::server::tables::storage::fs::ChainEntry;
        let mut writer = map.get_active_writer().await.unwrap();
        let archive = *map.active.borrow();
        // every whole record first
        let mut bases = Vec::with_capacity(records.len());
        for (key, len, _) in records {
            let offset = write_record(&mut writer, &payload_of(*key, 1, *len)).await.unwrap();
            bases.push(ArchiveEntry {
                key: *key,
                archive,
                offset,
                size: *len,
            });
        }
        // then the fields records of those that have one
        let mut written = Vec::new();
        for (base, (_, _, fielded)) in bases.iter().zip(records) {
            let fields = if *fielded {
                let offset = write_record(&mut writer, &payload_of(base.key, 2, size)).await.unwrap();
                let fields = ArchiveEntry {
                    key: base.key,
                    archive,
                    offset,
                    size,
                };
                written.push(fields);
                Some(fields)
            } else {
                None
            };
            let old = map.chain_of(base.key).await.unwrap();
            map.set_chain(ChainEntry::single(*base).with_fields(fields), old.as_ref());
        }
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        (bases, written)
    }

    /// A scan's page of fields alone reads each partition's fields record where it has one, those of
    /// a merge's stretch in one run, and the whole record of a partition with none; a page of whole
    /// records reads the bases as it always did (F155)
    #[test]
    fn a_fields_page_reads_fields_records_in_runs() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // six partitions' whole records of sixteen kibibytes, and one of a kibibyte with no fields
            // record, then the six's fields records after them all
            let records = [10, 20, 30, 40, 50, 60, 70].map(|key| (key, if key == 40 { 1024 } else { 16 << 10 }, key != 40));
            write_with_fields(&map, &records, 300).await;
            // fields alone: the fields records at version 2, the partition with none whole at 1
            let fields = fields_page_of(&map, 0, 1000)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page of fields alone");
            assert_eq!(keys_of(&fields, |key| if key == 40 { 1 } else { 2 }), vec![10, 20, 30, 40, 50, 60, 70]);
            let read: usize = fields.partitions.iter().map(|partition| partition.bytes.len()).sum();
            assert_eq!(read, 6 * 300 + 1024, "a page of fields alone read more than the fields");
            assert_eq!(fields.reads, 2, "the stretch of fields records and the whole record, a run each");
            // whole records: every base at version 1, as before
            let whole = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page of whole records");
            assert_eq!(keys_of(&whole, |_| 1), vec![10, 20, 30, 40, 50, 60, 70]);
            let read: usize = whole.partitions.iter().map(|partition| partition.bytes.len()).sum();
            assert_eq!(read, 6 * (16 << 10) + 1024);
            map.close_all().await.unwrap();
        });
    }

    /// A key of a tablet, some way into its range
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `at` - How far into its range
    fn key_in(tablet: u16, at: u64) -> u64 {
        // a tablet is a key's top twelve bits
        tablet_range(tablet).0 | at
    }

    /// Write three tablets' records as two merge jobs lay them: each job's in key order, tablet 0's three
    /// rows' first, and the jobs 64 KiB of other bytes apart; then a third job of one of tablet 1's rows
    /// alone, which no run of tablet 0 reaches
    /// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// Returns each record's entry, in the order written.
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    async fn write_jobs(map: &ArchiveMap) -> Vec<ArchiveEntry> {
        let records = [
            (Some(key_in(0, 1)), 300),
            (Some(key_in(0, 2)), 300),
            (Some(key_in(1, 1)), 300),
            (Some(key_in(1, 2)), 300),
            (Some(key_in(2, 1)), 300),
            (Some(key_in(2, 2)), 300),
            (None, 64 << 10),
            (Some(key_in(0, 3)), 300),
            (Some(key_in(1, 3)), 300),
            (Some(key_in(2, 3)), 300),
            (None, 64 << 10),
            (Some(key_in(1, 4)), 300),
        ];
        write(map, &records, 1).await
    }

    /// A scan page's walk of one tablet, its page reading some tablets, at most `limit` partitions,
    /// nothing resident
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `tablet` - The tablet walked
    /// * `then` - The tablets its page reads, ascending
    /// * `limit` - The most partitions it holds
    fn tablet_walk(map: &Arc<ArchiveMap>, tablet: u16, then: &[u16], limit: usize) -> PendingWalk {
        let (low, high) = tablet_range(tablet);
        let then: Arc<[u16]> = Arc::from(then);
        let bounds = WalkBounds {
            tablet,
            start: low,
            high,
            limit,
            max_bytes: 1 << 20,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::scan(high, Some(then.clone())),
            counts: false,
            spec: None,
        };
        // the view a scan page's walk of a tablet takes
        let archived = ArchivedWalk::new(map.clone(), map.scan_walk(low, high, high, Some(then)));
        PendingWalk::new(bounds, high, VecDeque::new(), archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
    }

    /// Read a scan page's walk of one tablet as its page reads it: handed the records its page keeps of
    /// its tablet and the keys it keeps of the rest, with a budget and a device, what it leaves kept taken
    /// back into the page's store (O191)
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `tablet` - The tablet walked
    /// * `limit` - The most partitions it holds
    /// * `store` - What the page keeps
    /// * `budget` - The node's scan budget
    /// * `device` - The device's pace
    async fn walk_kept(
        map: &Arc<ArchiveMap>,
        tablet: u16,
        limit: usize,
        store: &mut KeptRecords,
        budget: &Arc<Budget>,
        device: &Arc<TablePace>,
    ) -> Result<WalkRows, ServerError> {
        let mut walk = tablet_walk(map, tablet, &[0, 1, 2], limit);
        // its tablet's records, whose bytes its draws hold, and the keys of the rest
        let own = store.split_tablet(tablet);
        let held = own.bytes();
        walk.hand_kept(WalkKept {
            elsewhere: store.keys(),
            elsewhere_bytes: store.bytes(),
            own,
            dropped: 0,
        });
        let mut page = walk
            .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, held, held)), Some(PagePace::new(device.clone())))
            .await?;
        store.merge(std::mem::take(&mut page.store));
        Ok(page)
    }

    /// A budget and a device that hold back no page of these rows
    fn roomy() -> (Arc<Budget>, Arc<TablePace>) {
        let budget = Budget::new("a test's scan budget", 64 << 20);
        let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
        (budget, device)
    }

    /// A Critical page's reads of a map on another device than its archives take nothing of the maps' device's pace,
    /// as its reads of its archives take nothing of theirs, where a Bulk page's take every byte they read
    /// ([Resolved #519](../../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
    #[test]
    fn a_critical_pages_map_reads_take_nothing_of_the_maps_device() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // 3,000 records, their entries committed into a run of the map
            let records: Vec<(Option<u64>, usize)> = (1..=3_000u64).map(|key| (Some(key * 10), 64)).collect();
            write(&map, &records, 1).await;
            map.commit().await.unwrap();
            // the map on a device of its own, another than the archives' device 0
            let maps = Arc::new(TablePace::new(1, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            map.set_maps_pace(maps.clone());
            let taken = || maps.idle_bytes() + maps.trickled_bytes();
            // a scan's page over every key, each resident with no live row, so it reads its map and no record
            let page_over = || {
                let bounds = WalkBounds {
                    tablet: 0,
                    start: 0,
                    high: u64::MAX,
                    limit: 1000,
                    max_bytes: 1 << 20,
                    plan: true,
                    cut: false,
                    resume: None,
                    fields: false,
                    keys: None,
                    read_on: ReadOn::driver(),
                    counts: false,
                    spec: None,
                };
                let resident: VecDeque<(u64, Captured)> =
                    (1..=3_000u64).map(|key| (key * 10, Captured::Shadow)).collect();
                let archived = ArchivedWalk::new(map.clone(), map.scan_walk(0, u64::MAX, u64::MAX, None));
                PendingWalk::new(bounds, u64::MAX, resident, archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
            };
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            // a Critical page reads its map and takes nothing of the maps' device
            let critical = ReadAt {
                level: LatencyLevel::Critical,
                slot: 0,
            };
            let draws = PageDraws::new(budget.clone(), LatencyLevel::Critical, 0, 0);
            let page = page_over()
                .finish(Steps::yielding(), Some(draws), Some(PagePace::new(device.clone()).at(critical)))
                .await
                .expect("a Critical page");
            assert!(page.map_bytes > 0, "the Critical page read nothing of its map");
            assert_eq!(taken(), 0, "a Critical page's map reads were paced as Bulk's");
            drop(page);
            // a Bulk page takes every byte of its map reads from the maps' device
            let draws = PageDraws::new(budget.clone(), LatencyLevel::Bulk, 0, 0);
            let page = page_over()
                .finish(Steps::yielding(), Some(draws), Some(PagePace::new(device.clone())))
                .await
                .expect("a Bulk page");
            assert!(page.map_bytes > 0, "the Bulk page read nothing of its map");
            assert_eq!(taken(), page.map_bytes, "a Bulk page's map reads were not paced by their device");
            drop(page);
            map.close_all().await.unwrap();
        });
    }

    /// A Critical page's partition reads carry Critical's I/O priority, the read wave's task taking its page's, never
    /// the queue's it is spawned in ([Resolved #520](../../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
    #[test]
    fn a_pages_reads_carry_its_levels_io_priority() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            write_jobs(&map).await;
            let (budget, device) = roomy();
            READ_PRIORITIES.with(|seen| seen.borrow_mut().clear());
            // the page's task at Critical's priority, as a Critical page's walk runs
            let mut store = KeptRecords::default();
            at_level(LatencyLevel::Critical, walk_kept(&map, 0, 1000, &mut store, &budget, &device))
                .await
                .expect("a walk");
            let seen = READ_PRIORITIES.with(|seen| std::mem::take(&mut *seen.borrow_mut()));
            assert!(!seen.is_empty(), "the walk read nothing");
            assert!(
                seen.iter().all(|priority| *priority == io_priority(LatencyLevel::Critical)),
                "a Critical page's reads ran at {seen:?}"
            );
        });
    }

    /// A wave reads on only through the tails of the runs it makes already, issuing as many reads as it
    /// does with reading on held; and the later walks of its page take what it kept with no read, reading
    /// alone what no run of the first reached
    /// ([O191](../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    #[test]
    fn a_wave_reads_on_only_through_the_tails_of_its_runs() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            write_jobs(&map).await;
            let (budget, device) = roomy();
            let zero = vec![key_in(0, 1), key_in(0, 2), key_in(0, 3)];
            // held: tablet 0's two runs, a job each, and nothing read on
            faults::hold_read_on(true);
            let mut store = KeptRecords::default();
            let held = walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk");
            faults::hold_read_on(false);
            assert_eq!(keys_of(&held, |_| 1), zero);
            assert_eq!((held.reads, held.read_on), (2, 0));
            assert!(store.is_empty(), "a held walk kept {:?}", store.keys());
            // on: the same two reads, each run reading on through tablets 1's and 2's records right after it,
            // and none of the third job's, which no run of tablet 0 reaches
            let on = walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk");
            assert_eq!(keys_of(&on, |_| 1), zero);
            assert_eq!((on.reads, on.read_on), (2, 6), "reading on added reads, or read on what no run reaches");
            let kept = vec![key_in(1, 1), key_in(1, 2), key_in(1, 3), key_in(2, 1), key_in(2, 2), key_in(2, 3)];
            assert_eq!(store.keys(), kept);
            // tablet 1's walk takes its three with no read, reads the fourth alone, and reads nothing on, its
            // tail's tablet 2 records kept already
            let one = walk_kept(&map, 1, 1000, &mut store, &budget, &device).await.expect("a walk");
            assert_eq!(keys_of(&one, |_| 1), vec![key_in(1, 1), key_in(1, 2), key_in(1, 3), key_in(1, 4)]);
            assert_eq!((one.reads, one.kept, one.read_on, one.archived), (1, 3, 0, 4));
            // and tablet 2's takes every one of its own with no read at all
            let two = walk_kept(&map, 2, 1000, &mut store, &budget, &device).await.expect("a walk");
            assert_eq!(keys_of(&two, |_| 1), vec![key_in(2, 1), key_in(2, 2), key_in(2, 3)]);
            assert_eq!((two.reads, two.kept), (0, 3));
            assert!(store.is_empty(), "records were left kept: {:?}", store.keys());
            map.close_all().await.unwrap();
        });
    }

    /// A later walk takes a kept record only where its own view names it: one a merge rewrote elsewhere
    /// since it was kept is let go and read where it moved, as a page reads a record compacted under it
    /// (O191, `a_compaction_under_a_page_is_read_where_it_moved`)
    #[test]
    fn a_later_walk_takes_a_kept_record_only_where_its_view_names_it() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            write_jobs(&map).await;
            let (budget, device) = roomy();
            let mut store = KeptRecords::default();
            walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk");
            assert!(store.keys().contains(&key_in(1, 2)));
            // a merge rewrites one of tablet 1's kept partitions into a new archive and repoints it
            *map.active.borrow_mut() = Uuid::new_v4();
            write(&map, &[(Some(key_in(1, 2)), 300)], 2).await;
            // its walk takes the two kept where its view names them, and reads the moved one where it is now
            let one = walk_kept(&map, 1, 1000, &mut store, &budget, &device).await.expect("a walk");
            let version = |key: u64| if key == key_in(1, 2) { 2 } else { 1 };
            assert_eq!(keys_of(&one, version), vec![key_in(1, 1), key_in(1, 2), key_in(1, 3), key_in(1, 4)]);
            assert_eq!((one.kept, one.kept_dropped), (2, 1));
            assert_eq!(one.reads, 2, "the moved record and the fourth, a read each");
            map.close_all().await.unwrap();
        });
    }

    /// A record read on that fails its checksum is never kept and never fails the walk that read it on,
    /// whose own tablet is all it answers for; its own tablet's walk reads it alone, refused as a read of
    /// it alone is (O191)
    #[test]
    fn a_refused_record_read_on_is_never_kept() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (conf, map) = archive_map(&temp_dir).await;
            let written = write_jobs(&map).await;
            // tablet 2's first record flipped on disk
            flip_a_byte(&conf, &written[4]);
            let (budget, device) = roomy();
            let mut store = KeptRecords::default();
            let zero = walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk beside a corrupt record");
            assert_eq!(keys_of(&zero, |_| 1), vec![key_in(0, 1), key_in(0, 2), key_in(0, 3)]);
            assert_eq!(zero.read_on, 5);
            assert!(!store.keys().contains(&key_in(2, 1)), "a refused record was kept");
            // tablet 2's walk reads it alone and is refused by it, naming it
            let refused = walk_kept(&map, 2, 1000, &mut store, &budget, &device)
                .await
                .expect_err("a corrupt record was handed out");
            assert!(
                matches!(refused, ServerError::Shoal(ShoalError::CorruptArchive { partition_id, .. }) if partition_id == key_in(2, 1)),
                "{refused:?}"
            );
            map.close_all().await.unwrap();
        });
    }

    /// A wave whose budget has no room at once for what it would read on reads its own runs alone, as
    /// it would with reading on held, waiting for nothing: what it reads on is never what sheds or slows
    /// it (O191)
    #[test]
    fn a_wave_with_no_room_to_read_on_reads_its_own_runs_alone() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            write_jobs(&map).await;
            let (budget, device) = roomy();
            // what tablet 0's own runs draw, read with reading on held
            faults::hold_read_on(true);
            let mut store = KeptRecords::default();
            drop(walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk"));
            faults::hold_read_on(false);
            let own = budget.peak();
            // a page that drew exactly that at its admission, on a budget with no room left for anything more
            let full = Budget::new("a test's full scan budget", 64 << 20);
            let _rest = full.try_draw(crate::shared::levels::LatencyLevel::Bulk, 64 << 20).expect("fits");
            let mut walk = tablet_walk(&map, 0, &[0, 1, 2], 1000);
            walk.hand_kept(WalkKept::default());
            let started = Instant::now();
            let mut page = walk
                .finish(Steps::yielding(), Some(PageDraws::new(full.clone(), crate::shared::levels::LatencyLevel::Bulk, own, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect("a walk");
            assert_eq!(keys_of(&page, |_| 1), vec![key_in(0, 1), key_in(0, 2), key_in(0, 3)]);
            assert_eq!((page.reads, page.read_on), (2, 0));
            assert!(page.store.is_empty(), "a wave with no room read on {:?}", page.store.keys());
            assert!(started.elapsed() < Duration::from_millis(200), "the wave waited for room to read on");
            store.merge(std::mem::take(&mut page.store));
            map.close_all().await.unwrap();
        });
    }

    /// A walk that ends at its bounds before a kept record leaves it kept, for its next walk (O191)
    #[test]
    fn a_walk_that_ends_at_its_bounds_leaves_its_kept_records_kept() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            write_jobs(&map).await;
            let (budget, device) = roomy();
            let mut store = KeptRecords::default();
            walk_kept(&map, 0, 1000, &mut store, &budget, &device).await.expect("a walk");
            // a walk of tablet 1 bounded to one partition takes its first kept record and ends
            let one = walk_kept(&map, 1, 1, &mut store, &budget, &device).await.expect("a walk");
            assert_eq!(keys_of(&one, |_| 1), vec![key_in(1, 1)]);
            assert_eq!((one.kept, one.reads, one.next), (1, 0, Some(key_in(1, 1))));
            // the rest of its tablet's are kept still, beside tablet 2's
            assert_eq!(
                store.keys(),
                vec![key_in(1, 2), key_in(1, 3), key_in(2, 1), key_in(2, 2), key_in(2, 3)]
            );
            map.close_all().await.unwrap();
        });
    }

    /// A page's kept records hold permits covering exactly their bytes: split off a walk's draws as it
    /// ends, a tablet's split off them for its walk, and given back as they are let go, the budget's use
    /// moving only as records go (O191)
    #[test]
    fn kept_records_hold_permits_covering_exactly_their_bytes() {
        let budget = Budget::new("a test's scan budget", 1 << 20);
        let record = |tablet: u16, at: u64| {
            let entry = ArchiveEntry {
                key: key_in(tablet, at),
                archive: Uuid::nil(),
                offset: at * 512,
                size: 300,
            };
            (entry, RecordBytes::from(aligned(&[7u8; 300])))
        };
        // three records a walk read on, its draws holding them among 4 KiB
        let mut walked = KeptRecords::default();
        for (tablet, at) in [(1, 1), (1, 2), (2, 1)] {
            let (entry, bytes) = record(tablet, at);
            assert!(walked.insert(entry, bytes).is_none());
        }
        let mut drawn = vec![budget.try_draw(crate::shared::levels::LatencyLevel::Bulk, 4096).expect("fits")];
        let held = walked.cover_from(&mut drawn, 4096);
        assert_eq!(held, 4096 - 900, "the walk held its store's bytes besides its own");
        assert_eq!(drawn.iter().map(|permit| permit.bytes()).sum::<u64>(), 4096 - 900);
        assert_eq!(budget.used(), 4096, "covering a store drew or gave back");
        // the page keeps it; tablet 1's split off for its walk, the budget's use as it was
        let mut store = KeptRecords::default();
        assert_eq!(store.merge(walked), 0);
        let mut one = store.split_tablet(1);
        assert_eq!((one.len(), one.bytes(), store.len(), store.bytes()), (2, 600, 1, 300));
        assert_eq!(budget.used(), 4096);
        // the walk's permits taken as its own draws, its records the page's again with them
        let permits = one.take_permits();
        assert_eq!(permits.iter().map(|permit| permit.bytes()).sum::<u64>(), 600);
        drop(permits);
        assert_eq!(budget.used(), 4096 - 600);
        // a record kept twice keeps one, its second permit's bytes given back
        let mut twice = KeptRecords::default();
        let (entry, bytes) = record(2, 1);
        twice.insert(entry, bytes);
        let mut more = vec![budget.try_draw(crate::shared::levels::LatencyLevel::Bulk, 300).expect("fits")];
        twice.cover_from(&mut more, 300);
        assert_eq!(store.merge(twice), 1);
        assert_eq!((store.len(), budget.used()), (1, 4096 - 600));
        // a tablet passed lets its records go, and a page that waits lets go of every one
        assert_eq!(store.forget_before(key_in(3, 0)), 1);
        assert_eq!(budget.used(), 4096 - 900);
        assert_eq!(store.forget_all(), 0);
        drop(drawn);
        assert_eq!(budget.used(), 0);
    }

    /// A fields record that fails its checksum, or whose archive is gone while the map names it, is
    /// read as its whole record, counted and said once: a page of fields alone never fails or leaves
    /// out a partition for its fields record (F155)
    #[test]
    fn a_lost_or_corrupt_fields_record_falls_back_to_its_base() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (conf, map) = archive_map(&temp_dir).await;
            // the first two with their fields records beside them, the second's flipped on disk, and
            // the third's whole record alone
            let (bases, fields) =
                write_with_fields(&map, &[(10, 8 << 10, true), (20, 8 << 10, true), (30, 8 << 10, false)], 300).await;
            flip_a_byte(&conf, &fields[1]);
            // then the third's fields record in an archive of its own, gone before anything reads it
            *map.active.borrow_mut() = Uuid::new_v4();
            let mut writer = map.get_active_writer().await.unwrap();
            let gone = *map.active.borrow();
            let offset = write_record(&mut writer, &payload_of(30, 2, 300)).await.unwrap();
            writer.sync().await.unwrap();
            writer.close().await.unwrap();
            let lost = ArchiveEntry {
                key: 30,
                archive: gone,
                offset,
                size: 300,
            };
            let old = map.chain_of(30).await.unwrap();
            map.set_chain(crate::server::tables::storage::fs::ChainEntry::single(bases[2]).with_fields(Some(lost)), old.as_ref());
            // its file gone and every handle the map held on it let go, as a lost archive is
            std::fs::remove_file(conf.get_archive_path(TABLE).join(gone.to_string())).unwrap();
            map.remove_archive(&gone).await;
            // every partition handed out: the first's fields, the others whole
            let page = fields_page_of(&map, 0, 1000)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page of fields alone reads around what it cannot");
            assert_eq!(keys_of(&page, |key| if key == 10 { 2 } else { 1 }), vec![10, 20, 30]);
            assert_eq!(map.integrity.fields_fallbacks.get(), 2, "each fall back to a whole record is counted");
            map.close_all().await.unwrap();
        });
    }

    /// The keys a page handed out, each checked against its payload at a version
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `version` - The version each partition was written at, by key
    fn keys_of(page: &WalkRows, version: impl Fn(u64) -> u64) -> Vec<u64> {
        page.partitions
            .iter()
            .map(|partition| {
                let expected = payload_of(partition.key, version(partition.key), partition.bytes.len());
                assert_eq!(&partition.bytes[..], &expected[..], "partition {}", partition.key);
                partition.key
            })
            .collect()
    }

    /// Wait until a number of page reads are held, or fail the row after ten seconds
    ///
    /// # Arguments
    ///
    /// * `held` - How many
    async fn held_reads(held: u64) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while faults::page_reads_waiting() < held {
            assert!(Instant::now() < deadline, "{} reads held of {held}", faults::page_reads_waiting());
            glommio::timer::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Records a few KiB apart are read in one run and records far apart alone, and every record
    /// is handed out in key order
    /// ([W5](../../../../../docs/src/future-work/scans/tablet-reader.md#acceptance-tests), M23)
    #[test]
    fn a_page_reads_its_archives_in_runs() {
        let _turn = turn();
        // the rule alone: a gap of exactly the run gap is read through and one byte more parts the
        // records, and no run spans more than the span or two archives
        let archive = Uuid::new_v4();
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: offset,
            archive,
            offset,
            size,
        };
        assert_eq!(run_ranges(&[at(8, 100), at(116 + RUN_GAP, 100)], RUN_GAP, RUN_SPAN), vec![0..2]);
        assert_eq!(run_ranges(&[at(8, 100), at(117 + RUN_GAP, 100)], RUN_GAP, RUN_SPAN), vec![0..1, 1..2]);
        let wide = [at(8, 600 << 10), at((600 << 10) + 16, 600 << 10)];
        assert_eq!(run_ranges(&wide, RUN_GAP, RUN_SPAN), vec![0..1, 1..2]);
        let other = ArchiveEntry {
            archive: Uuid::new_v4(),
            ..at(116, 100)
        };
        assert_eq!(run_ranges(&[at(8, 100), other], RUN_GAP, RUN_SPAN), vec![0..1, 1..2]);
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // four records side by side in no key order, 64 KiB of a partition the walk never
            // names, and two records past it
            let records = [
                (Some(50), 4096),
                (Some(30), 4096),
                (Some(90), 4096),
                (Some(10), 4096),
                (None, 64 << 10),
                (Some(20), 4096),
                (Some(80), 4096),
            ];
            write(&map, &records, 1).await;
            // a scan's page reads the four in one read and the two in another, and hands every
            // partition out in key order
            let scan = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a scan's page");
            assert_eq!(keys_of(&scan, |_| 1), vec![10, 20, 30, 50, 80, 90]);
            assert_eq!(scan.reads, 2, "the page did not read its records in two runs");
            assert_eq!(scan.archived, 6);
            // a driver's page reads the same partitions, a read each
            let driver = page_of(&map, 0, 1000, false)
                .finish(Steps::unyielding(), None, None)
                .await
                .expect("a driver's page");
            assert_eq!(keys_of(&driver, |_| 1), vec![10, 20, 30, 50, 80, 90]);
            assert_eq!(driver.reads, 6);
            map.close_all().await.unwrap();
        });
    }

    /// A walk of some named keys, nothing of them resident but a tombstone of 40, at most `limit` partitions
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `named` - The keys, in the order the walk hands them out
    /// * `limit` - The most partitions the page holds
    fn named_page_of(map: &Arc<ArchiveMap>, named: &Arc<NamedKeys>, limit: usize) -> PendingWalk {
        let bounds = WalkBounds {
            tablet: 0,
            start: named.least().expect("a key"),
            high: named.greatest().expect("a key"),
            limit,
            max_bytes: 1 << 20,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: Some(named.clone()),
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // the view a table's walk of named keys takes, in their order, and a resident tombstone of 40
        let archived = ArchivedWalk::new(map.clone(), map.scan_walk_points(named.sorted().clone())).in_order(named.clone());
        let resident = VecDeque::from([(40, Captured::Shadow)]);
        let end = named.last().expect("a key");
        PendingWalk::new(bounds, end, resident, archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
    }

    /// A captured page lowered to fewer partitions and bytes before it is read ends at them, as a page
    /// captured at them would, its next the last it handed out; and it is never raised past what its capture
    /// took, a refused lowering changing nothing
    /// ([O174](../../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    #[test]
    fn a_lowered_page_ends_at_its_lower_bound_and_is_never_raised() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // five records side by side in key order
            let records = [10, 20, 30, 40, 50].map(|key| (Some(key), 4096));
            write(&map, &records, 1).await;
            // captured at a thousand partitions and a mebibyte, as a page's first walk of a tablet is
            let mut page = page_of(&map, 0, 1000, true);
            // raised past either bound, it is refused and left as it was
            assert!(!page.lower_to(1001, 1 << 20), "a page's limit was raised");
            assert!(!page.lower_to(2, (1 << 20) + 1), "a page's bytes were raised");
            // lowered to two partitions, it hands out its first two and is left at the second
            assert!(page.lower_to(2, 1 << 20));
            let read = page.finish(Steps::yielding(), None, None).await.expect("a lowered page");
            assert_eq!(keys_of(&read, |_| 1), vec![10, 20]);
            assert_eq!(read.next, Some(20));
            // and lowered to one record's bytes, it hands out its first alone
            let mut page = page_of(&map, 0, 1000, true);
            assert!(page.lower_to(1000, 1));
            let read = page.finish(Steps::yielding(), None, None).await.expect("a lowered page");
            assert_eq!(keys_of(&read, |_| 1), vec![10]);
            assert_eq!(read.next, Some(10));
            // a page left as captured reads every record
            let read = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page");
            assert_eq!(keys_of(&read, |_| 1), vec![10, 20, 30, 40, 50]);
            assert_eq!(read.next, None);
            map.close_all().await.unwrap();
        });
    }

    /// A walk of named keys hands its partitions out in the order it names them, whatever their keys'
    /// order, reads its records in runs in disk order as any scan's page reads them, and a resident tombstone
    /// it names shadows its archived copy; stopped by its bound, it has covered a prefix of its keys in their
    /// order, its next the last of them
    /// ([O197](../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    #[test]
    fn a_named_walk_hands_out_its_partitions_in_its_order() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // seven records side by side in key order
            let records = [10, 20, 30, 40, 50, 60, 70].map(|key| (Some(key), 4096));
            write(&map, &records, 1).await;
            // five of them named out of key order, beside a key the map does not hold; 40 is a tombstone
            let named = Arc::new(NamedKeys::new([50, 20, 99, 60, 10, 40]));
            let page = named_page_of(&map, &named, 1000)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a walk of named keys");
            assert_eq!(keys_of(&page, |_| 1), vec![50, 20, 60, 10]);
            // 10 and 20 lie side by side and so do 50 and 60: two runs, in disk order
            assert_eq!(page.reads, 2, "the walk did not read its records in two runs");
            assert_eq!(page.next, None, "a walk of every key it names has nothing past it");
            // bounded by two, it covers the first two it names and is left at the second
            let page = named_page_of(&map, &named, 2)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a walk of named keys");
            assert_eq!(keys_of(&page, |_| 1), vec![50, 20]);
            assert_eq!(page.next, Some(20));
            map.close_all().await.unwrap();
        });
    }

    /// A scan's page reads its archive map's runs as it reads records: each read's buffer drawn from
    /// its budget, its bytes taken from its device's pace and its place held among the device's scan
    /// reads, and counted as the page's own, even where every partition it walks is resident and
    /// none of its records is read; a driver's page reads its map unpaced, and counts it too
    /// ([item 392](../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[test]
    fn a_scan_pages_reads_of_its_map_are_drawn_paced_and_counted() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // 3,000 records, their entries committed into a run of the map
            let records: Vec<(Option<u64>, usize)> = (1..=3_000u64).map(|key| (Some(key * 10), 64)).collect();
            write(&map, &records, 1).await;
            map.commit().await.unwrap();
            // a page over every key, each resident with no live row, so no record of it is read and
            // the page walks them all to its range's end
            let page_over = |scan: bool| {
                let bounds = WalkBounds {
                    tablet: 0,
                    start: 0,
                    high: u64::MAX,
                    limit: 1000,
                    max_bytes: 1 << 20,
                    plan: scan,
                    cut: false,
                    resume: None,
                    fields: false,
                    keys: None,
                    read_on: ReadOn::driver(),
                    counts: false,
                    spec: None,
                };
                let resident: VecDeque<(u64, Captured)> =
                    (1..=3_000u64).map(|key| (key * 10, Captured::Shadow)).collect();
                let archived = ArchivedWalk::new(map.clone(), map.scan_walk(0, u64::MAX, u64::MAX, None));
                PendingWalk::new(bounds, u64::MAX, resident, archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
            };
            // a scan's page, with a budget and a device of its own
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            let page = page_over(true)
                .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect("a scan's page");
            assert!(page.partitions.is_empty() && page.reads == 0, "the page read {} records", page.reads);
            // it read its map, sixteen pages a read, and counted every read
            assert!(page.map_reads > 0, "the page counted no read of its map");
            assert!(page.map_bytes >= page.map_reads * 4096 && page.map_bytes <= page.map_reads * 16 * 4096);
            // every byte of them taken from its device's pace, each read held among its device's scan
            // reads, and its buffers drawn from its budget and given back
            assert_eq!(device.idle_bytes(), page.map_bytes, "the page's map reads were not paced by their device");
            assert!(device.peak_reads() >= 1 && device.busy_time() > Duration::ZERO);
            assert!(budget.peak() >= 4096, "the page drew {} for its map reads", budget.peak());
            drop(page);
            assert_eq!(budget.used(), 0);
            // a driver's page over the same keys reads the map unpaced, and counts it too
            let paced = device.idle_bytes();
            let driver = page_over(false).finish(Steps::yielding(), None, None).await.expect("a driver's page");
            assert!(driver.map_reads > 0 || driver.map_cached > 0, "the driver's page counted no read of its map");
            assert_eq!(device.idle_bytes(), paced);
            map.close_all().await.unwrap();
        });
    }

    /// A scan's page whose budget has no room for a read of its archive map reads none of it: a page
    /// that covered no key is refused by its budget, its device untouched and nothing left drawn
    /// ([item 392](../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[test]
    fn a_scan_page_with_no_room_for_a_read_of_its_map_reads_none() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // 3,000 records, their entries committed into a run of the map
            let records: Vec<(Option<u64>, usize)> = (1..=3_000u64).map(|key| (Some(key * 10), 64)).collect();
            write(&map, &records, 1).await;
            map.commit().await.unwrap();
            // a budget smaller than one read of the map's pages, and a device of the page's own
            let budget = Budget::new("a test's scan budget", 8 << 10);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            let refused = page_of(&map, 0, u64::MAX, true)
                .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect_err("a page with no room for its map read was answered");
            assert!(
                matches!(refused, ServerError::Shoal(ShoalError::ScanBudget { needed, limit: 8192, .. }) if needed > 8192),
                "the page was refused {refused:?}"
            );
            // its device gave it nothing, and it holds nothing of its budget
            assert_eq!(device.idle_bytes(), 0);
            assert_eq!(budget.used(), 0);
            map.close_all().await.unwrap();
        });
    }

    /// A scan's page its device holds back plans a second of its device's pace a wave, and once it
    /// has waited its bound for its device ends short at what it holds, well inside its answer's
    /// deadline ([F128](../../../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_page_its_device_holds_back_ends_short_at_its_bound() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // sixty four records, each 64 KiB of other bytes from the next, so each is a run of its own
            let mut records = Vec::new();
            for key in 1..=64u64 {
                records.push((Some(key * 10), 4096));
                records.push((None, 64 << 10));
            }
            write(&map, &records, 1).await;
            // a device that gives its scans 60 KiB a second, a credit of 64 KiB held to start, so a
            // wave of 64 KiB of its reads waits past its bound for its pace (item 449)
            let device = Arc::new(TablePace::new(0, 1, 60 << 10, 60 << 10, Duration::from_secs(1), 4));
            let started = Instant::now();
            let page = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, Some(PagePace::new(device)))
                .await
                .expect("a scan's page");
            let took = started.elapsed();
            // waves of eight, a second of its device's pace each, since each record's read with its
            // checksum spans two of its device's pages (item 449): the first from what the device held,
            // the second paced a second, and no third, where its bounds allow all sixty four
            let keys = keys_of(&page, |_| 1);
            assert_eq!(keys.len(), 16, "the page handed out {} partitions", keys.len());
            assert_eq!(page.next, keys.last().copied(), "the page did not end short at what it held");
            assert!(page.paced >= PACED_BOUND, "the page ended short paced only {:?}", page.paced);
            assert!(took < Duration::from_secs(3), "the page took {took:?}");
            map.close_all().await.unwrap();
        });
    }

    /// A page its device's share holds back sends its reads to the device a group at a time, as
    /// many as the device holds in flight, so they overlap there: a read paced alone waits for its
    /// own credit and goes out alone, and the device's time a byte is then learned as one read's
    /// whole latency ([item 346](../../../../../docs/src/appendix/resolved/paced-reads-alone.md))
    #[test]
    fn a_paced_pages_reads_go_to_their_device_together() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // eight records, each 64 KiB of other bytes from the next, so each is a run of its own
            let mut records = Vec::new();
            for key in 1..=8u64 {
                records.push((Some(key * 10), 4096));
                records.push((None, 64 << 10));
            }
            let written = write(&map, &records, 1).await;
            // the archive opened before the page, so no read of it waits on its open
            let archive = map.get_archive(&written[0].archive).await.unwrap();
            archive.release().await.unwrap();
            // a device whose share holds the page back from its first read: a byte costs 200 ns of
            // its time, its scans may take 100 ms of it a second, and its burst is spent
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(100), 4));
            device.set_cost(200_000);
            assert_eq!(device.take(1, 10_000_000), Ok(()), "the share's burst was not spent");
            let page = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, Some(PagePace::new(device.clone())))
                .await
                .expect("a scan's page");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30, 40, 50, 60, 70, 80]);
            assert_eq!(page.reads, 8);
            // two groups of four, each in flight together, where reads paced alone went one by one
            assert_eq!(device.peak_reads(), 4, "the page's reads reached their device {} at a time", device.peak_reads());
            map.close_all().await.unwrap();
        });
    }

    /// A scan's page issues several reads before the first is answered, each drawn from its
    /// budget and paced by its device first
    /// ([W42](../../../../../docs/src/future-work/scans/scan-speed.md#acceptance-tests), M23)
    #[test]
    fn a_scan_page_keeps_its_reads_in_flight() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // six records, each 64 KiB of other bytes from the next, so each is a run of its own
            let mut records = Vec::new();
            for key in 1..=6u64 {
                records.push((Some(key * 10), 4096));
                records.push((None, 64 << 10));
            }
            let written = write(&map, &records, 1).await;
            // the heap buffer each run's read fills: its record and checksum in whole blocks (F134)
            let buffers: u64 = written
                .iter()
                .filter(|entry| entry.key != u64::MAX)
                .map(|entry| map.read_buffer_len(entry.offset - 8, entry.size as u64 + 8))
                .sum();
            // a budget and a device of the page's own, and its reads held once drawn and paced
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            faults::hold_page_reads(TableId::of(TABLE).0, true);
            let before = faults::page_reads_waiting();
            let reading = glommio::spawn_local({
                let (map, budget, device) = (map.clone(), budget.clone(), device.clone());
                async move {
                    let draws = PageDraws::new(budget, crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                    page_of(&map, 0, 1000, true)
                        .finish(Steps::yielding(), Some(draws), Some(PagePace::new(device)))
                        .await
                }
            });
            // every one of the six is in flight before any is answered
            const { assert!(READS_IN_FLIGHT >= 6) };
            held_reads(before + 6).await;
            // the wave was drawn whole before any of it was read, a record and its checksum a run in
            // the heap buffer its read fills, and nothing for a copy, since each record is handed out
            // where its read put it (F134)
            let spans = 6 * (4096 + 8);
            assert_eq!(budget.used(), buffers, "the page's reads were not drawn as the buffers they fill before they were issued");
            // and each read was paced by its device before it was issued
            assert!(device.idle_bytes() >= spans, "{} paced of {spans}", device.idle_bytes());
            faults::hold_page_reads(TableId::of(TABLE).0, false);
            let page = reading.await.expect("the page");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30, 40, 50, 60]);
            assert_eq!(page.reads, 6);
            // every partition handed out where its read put it, never copied, and the wave's draw
            // given back once the page's bytes drop
            assert!(page.partitions.iter().all(|partition| partition.bytes.is_read()));
            assert_eq!(budget.used(), buffers);
            drop(page);
            assert_eq!(budget.used(), 0);
            map.close_all().await.unwrap();
        });
    }

    /// A run with one corrupt record refuses that record as a read of it alone would, counted
    /// once, and hands on the others
    /// ([W42](../../../../../docs/src/future-work/scans/scan-speed.md#acceptance-tests), M23)
    #[test]
    fn a_record_in_a_run_is_verified_as_a_lone_read_is() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (conf, map) = archive_map(&temp_dir).await;
            // three records side by side, the one between the others corrupt and last in key order
            let written = write(&map, &[(Some(10), 4096), (Some(30), 1024), (Some(20), 4096)], 1).await;
            flip_a_byte(&conf, &written[1]);
            // read as one run, each record verified apart: the corrupt one refused as a read of it
            // alone refuses it and counted once, the one after it on disk handed on
            let failures = map.integrity.checksum_failures.get();
            let archive = map.get_archive(&written[0].archive).await.unwrap();
            let records = map.read_run_each(&archive, &written).await.expect("the run was read");
            assert_eq!(map.integrity.checksum_failures.get(), failures + 1);
            // and the read a walk makes into a buffer of the heap's judges each record the same,
            // counted once more and refused with the same error (F134)
            let shared = map.read_run_shared(&archive, &written).await.expect("the run was read");
            archive.release().await.unwrap();
            assert_eq!(map.integrity.checksum_failures.get(), failures + 2);
            let shared_refused = shared[1].as_ref().expect_err("a flipped byte read as valid in a shared run");
            assert_eq!(format!("{shared_refused:?}"), format!("{:?}", records[1].as_ref().unwrap_err()));
            for (entry, record) in [(&written[0], &shared[0]), (&written[2], &shared[2])] {
                let payload = record.as_ref().expect("a sound record beside a corrupt one");
                assert_eq!(&payload[..], &payload_of(entry.key, 1, entry.size)[..]);
                assert!(payload.is_read(), "a sound record of a shared run was copied");
            }
            let lone = map.read_record(&written[1]).await.expect_err("a flipped byte read as valid");
            let refused = records[1].as_ref().expect_err("a flipped byte read as valid in a run");
            assert!(
                matches!(refused, ServerError::Shoal(ShoalError::CorruptArchive { partition_id: 30, .. })),
                "{refused:?}"
            );
            assert_eq!(format!("{refused:?}"), format!("{lone:?}"));
            for (entry, record) in [(&written[0], &records[0]), (&written[2], &records[2])] {
                let payload = record.as_ref().expect("a sound record beside a corrupt one");
                assert_eq!(&payload[..], &payload_of(entry.key, 1, entry.size)[..]);
            }
            // a scan's page over the three fails naming it, counted once, as a driver's page
            // reading each alone fails
            let failures = map.integrity.checksum_failures.get();
            let scan = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect_err("a scan's page handed out a corrupt record");
            assert_eq!(map.integrity.checksum_failures.get(), failures + 1);
            let driver = page_of(&map, 0, 1000, false)
                .finish(Steps::unyielding(), None, None)
                .await
                .expect_err("a driver's page handed out a corrupt record");
            assert_eq!(format!("{scan:?}"), format!("{driver:?}"));
            // and a page whose range stops short of it reads the other two in one run across its
            // bytes, which nothing verifies, and hands both out
            let short = page_of(&map, 0, 25, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page beside a corrupt record");
            assert_eq!(keys_of(&short, |_| 1), vec![10, 20]);
            assert_eq!(short.reads, 1);
            map.close_all().await.unwrap();
        });
    }

    /// The records of one run are handed out where the run's one read put them: each in the same
    /// buffer, at its own offset's place in it, at a sixteen byte boundary, never copied, and the
    /// page draws the buffer and nothing more
    /// ([F134](../../../../../docs/src/features/walked-records-uncopied.md))
    #[test]
    fn a_runs_records_are_handed_out_from_its_one_buffer() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // four records side by side, so they are one run, and each fills most of its share
            let written = write(&map, &[(Some(10), 3000), (Some(20), 1000), (Some(30), 5000), (Some(40), 2000)], 1).await;
            let start = written[0].offset - 8;
            let end = written[3].offset + written[3].size as u64;
            let buffer = map.read_buffer_len(start, end - start);
            // a scan's page of them, drawn from a budget of its own
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
            let page = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), Some(draws), None)
                .await
                .expect("the page");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30, 40]);
            assert_eq!(page.reads, 1, "the four were not read as one run");
            // each where the read put it: one buffer, each record at its own offset's place in it
            let first = page.partitions[0].bytes.as_ptr() as u64;
            for (partition, entry) in page.partitions.iter().zip(&written) {
                assert!(partition.bytes.is_read(), "partition {} was copied", partition.key);
                assert_eq!(partition.bytes.as_ptr() as usize % 16, 0, "partition {} lies off a boundary", partition.key);
                let at = partition.bytes.as_ptr() as u64 - first;
                assert_eq!(at, entry.offset - written[0].offset, "partition {} is not in its run's buffer", partition.key);
            }
            // the page drew the buffer its read filled, and no copy
            assert_eq!(budget.used(), buffer);
            drop(page);
            assert_eq!(budget.used(), 0);
            map.close_all().await.unwrap();
        });
    }

    /// A run whose records fill less than half the buffer its read fills is copied out by its
    /// reader and its buffer let go, so a page of scattered small records holds their bytes, never a
    /// block each; the page draws the buffer and the copies before it reads
    /// ([F134](../../../../../docs/src/features/walked-records-uncopied.md))
    #[test]
    fn a_run_its_records_fill_little_of_is_copied_out() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // three records of 64 bytes, each 64 KiB of other bytes from the next, a run each
            let mut records = Vec::new();
            for key in 1..=3u64 {
                records.push((Some(key * 10), 64));
                records.push((None, 64 << 10));
            }
            let written = write(&map, &records, 1).await;
            let drawn: u64 = written
                .iter()
                .filter(|entry| entry.key != u64::MAX)
                .map(|entry| map.read_buffer_len(entry.offset - 8, entry.size as u64 + 8) + entry.size as u64)
                .sum();
            // a scan's page of them
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
            let page = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), Some(draws), None)
                .await
                .expect("the page");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30]);
            // each a copy of its own, its bytes the record's, at a boundary
            for partition in &page.partitions {
                assert!(!partition.bytes.is_read(), "partition {} pins a block for 64 bytes", partition.key);
                assert_eq!(partition.bytes.as_ptr() as usize % 16, 0);
            }
            // drawn as each buffer and its copy, before any was read, and given back with the page
            assert_eq!(budget.used(), drawn);
            drop(page);
            assert_eq!(budget.used(), 0);
            map.close_all().await.unwrap();
        });
    }

    /// Records an archive pass moves, or a merge rewrites, between a page's plan and its read are
    /// found, each at or after the page's boundary
    /// ([W5](../../../../../docs/src/future-work/scans/tablet-reader.md#acceptance-tests), M23)
    #[test]
    fn a_compaction_under_a_page_is_read_where_it_moved() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (conf, map) = archive_map(&temp_dir).await;
            let table = TableId::of(TABLE).0;
            let records = [(Some(10), 4096), (Some(20), 4096), (Some(30), 4096)];
            let written = write(&map, &records, 1).await;
            // a scan's page planned, its run held once drawn and paced
            faults::hold_page_reads(table, true);
            let before = faults::page_reads_waiting();
            let reading = glommio::spawn_local({
                let map = map.clone();
                async move { page_of(&map, 0, 1000, true).finish(Steps::yielding(), None, None).await }
            });
            held_reads(before + 1).await;
            // an archive pass under it: the records copied into a new active archive, the map
            // repointed over them, and the old archive taken out and unlinked
            *map.active.borrow_mut() = Uuid::new_v4();
            write(&map, &records, 1).await;
            map.remove_archive(&written[0].archive).await;
            std::fs::remove_file(conf.get_archive_path(TABLE).join(written[0].archive.to_string())).unwrap();
            faults::hold_page_reads(table, false);
            // the run found its archive gone, and each record was read where it moved
            let page = reading.await.expect("a page whose records a pass moved");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30]);
            assert_eq!(page.reprobed, 3);
            // a merge under the next page rewrites a partition into a new archive and repoints it,
            // its old record left where it was: the page reads the record its view names, the
            // partition as it stood at its boundary
            faults::hold_page_reads(table, true);
            let before = faults::page_reads_waiting();
            let reading = glommio::spawn_local({
                let map = map.clone();
                async move { page_of(&map, 0, 1000, true).finish(Steps::yielding(), None, None).await }
            });
            held_reads(before + 1).await;
            *map.active.borrow_mut() = Uuid::new_v4();
            write(&map, &[(Some(20), 4096)], 2).await;
            faults::hold_page_reads(table, false);
            let page = reading.await.expect("a page beside a merge");
            assert_eq!(keys_of(&page, |_| 1), vec![10, 20, 30]);
            assert_eq!(page.reprobed, 0);
            // and a page after the merge reads the new version
            let after = page_of(&map, 0, 1000, true)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page after a merge");
            assert_eq!(keys_of(&after, |key| if key == 20 { 2 } else { 1 }), vec![10, 20, 30]);
            map.close_all().await.unwrap();
        });
    }

    /// A count's page over the table's archived partitions with some resident partitions counted at its
    /// capture, at most `max_bytes` of its bounds
    /// ([O184](../../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `start` - The first key the page may hand out
    /// * `resident` - The resident partitions, each counted at its capture, in key order
    /// * `max_bytes` - The page's bound of bytes
    /// * `resume` - Where the page goes on inside the partition at `start`, if an earlier page left it there
    fn count_page_of(
        map: &Arc<ArchiveMap>,
        start: u64,
        resident: VecDeque<(u64, Captured)>,
        max_bytes: u64,
        resume: Option<Vec<u8>>,
    ) -> PendingWalk {
        let bounds = WalkBounds {
            tablet: 0,
            start,
            high: 1000,
            limit: 1000,
            max_bytes,
            plan: true,
            cut: true,
            resume,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: true,
            spec: None,
        };
        // the view a table's walk takes, its cursors reading the map ahead to the page's high end
        let archived = ArchivedWalk::new(map.clone(), map.scan_walk(start, 1000, 1000, None));
        PendingWalk::new(bounds, 1000, resident, archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
            .with_sort_keys(unread_sort_keys())
    }

    /// A table's sort keys that are never read: a page that cuts nothing and goes on inside a partition
    /// only through a step that finds it deleted reads none
    fn unread_sort_keys() -> crate::server::tables::walk::SortKeys {
        use crate::server::tables::walk::{Look, SortKeys, Span};
        /// How two sort keys order, never asked
        fn order(_key: u64, _first: &[u8], _second: &[u8]) -> Result<std::cmp::Ordering, ServerError> {
            Err(ServerError::GlommioGeneric("no sort key is compared".into()))
        }
        /// A record's first and last sort keys, never asked
        fn span(_key: u64, _record: Look<'_>) -> Result<Span, ServerError> {
            Err(ServerError::GlommioGeneric("no record's span is read".into()))
        }
        SortKeys { order, span }
    }

    /// The keys a page's encode steps were asked for and the sort key each asked from, as its loop saw them
    type Asked = std::rc::Rc<std::cell::RefCell<Vec<(Vec<u64>, Option<Vec<u8>>)>>>;

    /// A page's way to a loop whose every step finds its partition deleted since its page's capture, and
    /// keeps what it was asked
    ///
    /// # Arguments
    ///
    /// * `asked` - Where each step's keys and the sort key it asked from are kept
    fn deleting_loop(asked: &Asked) -> crate::server::tables::walk::Encoder {
        use crate::server::tables::walk::{EncodeAsk, Encoder};
        let seen = asked.clone();
        Encoder(Box::new(move |ask: EncodeAsk| {
            // kept, and answered at once with every key it asked deleted
            seen.borrow_mut().push((ask.keys.clone(), ask.after.as_ref().map(|after| after.to_vec())));
            let deleted = ask.keys.iter().map(|_| Some(Captured::Shadow)).collect();
            let _ = ask.reply.send(deleted);
            Box::pin(async { true })
        }))
    }

    /// A count's page hands each partition counted at its capture out by its live rows alone, with no
    /// bytes, in key order among its archived ones: a whole one over its archived copy, which it hides and
    /// is never read, and new rows over no archived record, which are the whole partition, none of them
    /// live handing nothing out. Each stands in the page's bound at its table's count of it, as its encoded
    /// copy did, so the page ends where a page of rows would; and no encode step is asked, the page having
    /// no way to one
    /// ([O184](../../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)).
    /// The page counts them and their rows, and makes no partition of them
    /// ([O231](../../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
    #[test]
    fn a_counted_partition_is_handed_out_by_its_rows_and_hides_its_archive() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // three archived partitions of 4 KiB, 20 among them
            write(&map, &[(Some(10), 4096), (Some(20), 4096), (Some(30), 4096)], 1).await;
            // 20 counted whole over its archive, 25 new rows over no archived record, and 27 new rows of
            // which none lives
            let resident = || {
                VecDeque::from([
                    (20, Captured::Counted { rows: 5, overlay: false, estimate: 3000 }),
                    (25, Captured::Counted { rows: 3, overlay: true, estimate: 2000 }),
                    (27, Captured::Counted { rows: 0, overlay: true, estimate: 500 }),
                ])
            };
            // a page with room for everything: the archived ones as they lie, and the counted ones by their
            // rows alone, 20's and 25's, none of 27's living (O231)
            let page = count_page_of(&map, 0, resident(), 1 << 20, None)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a count's page");
            let walked: Vec<(u64, u32, usize)> = page
                .partitions
                .iter()
                .map(|partition| (partition.key, partition.rows, partition.bytes.len()))
                .collect();
            assert_eq!(walked, vec![(10, 1, 4096), (30, 1, 4096)]);
            assert_eq!(page.counted, CountedPartitions { partitions: 2, rows: 8 });
            // 20's archive hidden, unread: 10 and 30 a read each, the record between them read by none
            assert_eq!((page.resident, page.archived, page.reads), (3, 2, 2));
            // the counted ones stand in its bound at their estimates, and those handed out in its memory,
            // beside the archived records it read, and nothing was encoded
            assert_eq!((page.bytes, page.passed), (2 * 4096, 5500));
            assert_eq!((page.from_archives, page.from_memory), (2 * 4096, 5000));
            assert_eq!((page.planned, page.encode_steps), (0, 0));
            assert_eq!(page.next, None);
            // a page whose bound the counted ones meet ends at 25, as a page of rows would have
            let bounded = count_page_of(&map, 0, resident(), 4096 + 5000, None)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a bounded count's page");
            let keys: Vec<u64> = bounded.partitions.iter().map(|partition| partition.key).collect();
            assert_eq!((keys, bounded.counted), (vec![10], CountedPartitions { partitions: 2, rows: 8 }));
            assert_eq!(bounded.next, Some(25));
            // and one that has covered 10 has no room for 20's estimate, so it ends before it
            let short = count_page_of(&map, 0, resident(), 4096 + 1000, None)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a short count's page");
            let keys: Vec<u64> = short.partitions.iter().map(|partition| partition.key).collect();
            assert_eq!((keys, short.counted), (vec![10], CountedPartitions::default()));
            assert!(short.full, "the page ended for want of room for 20");
            map.close_all().await.unwrap();
        });
    }

    /// A partition counted at its capture that its page goes on inside, past a position an earlier page
    /// left in it, is planned and asked of an encode step from the position, never counted whole again
    /// ([O184](../../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    #[test]
    fn a_counted_partition_a_page_goes_on_inside_is_planned_again() {
        use crate::server::tables::walk::Position;
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // an earlier page left partition 20 at a sort key, which this page's capture counted whole,
            // with 25 after it
            let mut sort = AlignedVec::new();
            sort.extend_from_slice(&[7u8; 8]);
            let position = Position { sort, hint: 0, stamp: 0 }.encode();
            let resident = VecDeque::from([
                (20, Captured::Counted { rows: 9, overlay: false, estimate: 3000 }),
                (25, Captured::Counted { rows: 3, overlay: false, estimate: 2000 }),
            ]);
            let mut walk = count_page_of(&map, 20, resident, 1 << 20, Some(position));
            // a loop whose steps find the partition deleted since
            let asked = Asked::default();
            walk.set_encoder(deleting_loop(&asked));
            let page = walk.finish(Steps::yielding(), None, None).await.expect("a count's page");
            // 20 planned and asked of a step from its position alone, which found nothing of it left
            assert_eq!(asked.borrow().clone(), vec![(vec![20], Some(vec![7u8; 8]))]);
            assert_eq!(page.planned, 1);
            // so only 25 is counted, by its rows alone and handed out as no partition (O231)
            assert!(page.partitions.is_empty(), "a counted partition was handed out as one");
            assert_eq!(page.counted, CountedPartitions { partitions: 1, rows: 3 });
            map.close_all().await.unwrap();
        });
    }

    /// New rows a count's capture counted over an archive whose record the page's view holds are planned
    /// and asked of an encode step, to be folded over their archive as a page of rows's are, never handed
    /// out by their own count; and their step takes the counted overlays after them as it takes planned
    /// ones, so a count's overlays take no more steps than a page of rows's, but new rows over no archived
    /// record are their count whatever a step took of them
    /// ([O184](../../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    #[test]
    fn a_counted_overlay_over_an_archived_record_is_planned_again() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // two archived partitions, 10 and 20
            write(&map, &[(Some(10), 4096), (Some(20), 4096)], 1).await;
            // new rows counted over 20's archived record, and over no record at 25
            let resident = VecDeque::from([
                (20, Captured::Counted { rows: 4, overlay: true, estimate: 1000 }),
                (25, Captured::Counted { rows: 2, overlay: true, estimate: 1000 }),
            ]);
            let mut walk = count_page_of(&map, 0, resident, 1 << 20, None);
            // a loop whose steps find the partition deleted since
            let asked = Asked::default();
            walk.set_encoder(deleting_loop(&asked));
            let page = walk.finish(Steps::yielding(), None, None).await.expect("a count's page");
            // 20 planned and asked of a step from its first row, which took 25's rows beside it as it
            // takes a planned overlay's, and found both deleted
            assert_eq!(asked.borrow().clone(), vec![(vec![20, 25], None)]);
            assert_eq!((page.planned, page.encode_steps), (1, 1));
            // so 10 as it lies and 25 by its count alone, handed out as no partition (O231), the step's answer
            // for it let go
            let walked: Vec<(u64, u32)> = page.partitions.iter().map(|partition| (partition.key, partition.rows)).collect();
            assert_eq!(walked, vec![(10, 1)]);
            assert_eq!(page.counted, CountedPartitions { partitions: 1, rows: 2 });
            map.close_all().await.unwrap();
        });
    }

    /// A table's count of an archived partition from its entry: one row for a whole record, and none,
    /// read, for anything else, as an unsorted table counts them
    /// ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the page's view says the partition's records are
    fn one_row_a_record(chain: &crate::server::tables::storage::fs::ChainEntry) -> Option<u32> {
        // a whole record is the one row an unsorted partition is
        chain.is_single().then_some(1)
    }

    /// A count's page hands each archived partition its table counts from its entry out by its rows
    /// alone, with no bytes: no read issued, no byte of a record paced by its device or drawn from the
    /// page's budget, nothing said to come from its archives or its memory. Each stands in the page's
    /// bound at its record's size, so a page whose bound its records meet ends where a page that read
    /// them ends
    /// ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    #[test]
    fn an_archived_partition_counted_from_its_entry_is_never_read() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // three archived partitions of 4 KiB, nothing resident
            write(&map, &[(Some(10), 4096), (Some(20), 4096), (Some(30), 4096)], 1).await;
            // a count's page with a budget and a device of its own, counting from its entries
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            let page = count_page_of(&map, 0, VecDeque::new(), 1 << 20, None)
                .with_entry_rows(one_row_a_record)
                .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect("a count's page");
            // each counted by its rows alone, and none handed out as a partition (O231)
            assert!(page.partitions.is_empty(), "a partition counted from its entry was handed out as one");
            assert_eq!(page.counted, CountedPartitions { partitions: 3, rows: 3 });
            // every one from its archive, and none of them read
            assert_eq!((page.resident, page.archived, page.reads), (0, 3, 0));
            assert_eq!((page.from_archives, page.from_memory, page.bytes), (0, 0, 0));
            // each standing in its bound at its record's size
            assert_eq!(page.passed, 3 * 4096);
            // its device paced nothing but its map's reads, and its budget held nothing at the end
            assert_eq!(device.idle_bytes(), page.map_bytes, "a counted record's bytes were paced");
            assert!(
                page.map_reads > 0 || budget.peak() == 0,
                "the page drew {} with nothing to read",
                budget.peak()
            );
            drop(page);
            assert_eq!(budget.used(), 0);
            // a page whose bound the records meet ends at 20, where a page that read them ends
            let counted = count_page_of(&map, 0, VecDeque::new(), 2 * 4096, None)
                .with_entry_rows(one_row_a_record)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a bounded count's page");
            let read = count_page_of(&map, 0, VecDeque::new(), 2 * 4096, None)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a bounded count's page that reads");
            let keys = |page: &WalkRows| page.partitions.iter().map(|partition| partition.key).collect::<Vec<u64>>();
            // the counted page's two by their rows alone, where the page that read them hands both out (O231)
            assert_eq!((counted.partitions.len(), counted.counted), (0, CountedPartitions { partitions: 2, rows: 2 }));
            assert_eq!(keys(&read), vec![10, 20]);
            assert_eq!((counted.handed(), counted.next), (read.partitions.len(), read.next));
            assert_eq!((counted.reads, read.reads > 0), (0, true));
            map.close_all().await.unwrap();
        });
    }

    /// A count's walk hands out none of the partitions it counts, at its capture or from their entries, as a
    /// partition, nor gives them room: it counts them and their live rows, and its bound of partitions counts
    /// them as it counts any, so a walk of a count's limit of them ends there having allocated nothing for them
    /// ([O231](../../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
    #[test]
    fn a_counts_walk_counts_its_counted_partitions_and_hands_none_out() {
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // four archived partitions their entries count, and two resident ones their capture counted between
            write(&map, &[(Some(10), 4096), (Some(20), 4096), (Some(30), 4096), (Some(40), 4096)], 1).await;
            let resident = || {
                VecDeque::from([
                    (15, Captured::Counted { rows: 4, overlay: false, estimate: 100 }),
                    (25, Captured::Counted { rows: 6, overlay: false, estimate: 100 }),
                ])
            };
            // a count's page of at most `limit` partitions, counting from its entries
            let bounded = |limit| {
                let bounds = WalkBounds {
                    tablet: 0,
                    start: 0,
                    high: 1000,
                    limit,
                    max_bytes: 1 << 20,
                    plan: true,
                    cut: true,
                    resume: None,
                    fields: false,
                    keys: None,
                    read_on: ReadOn::driver(),
                    counts: true,
                    spec: None,
                };
                let archived = ArchivedWalk::new(map.clone(), map.scan_walk(0, 1000, 1000, None));
                PendingWalk::new(bounds, 1000, resident(), archived, fold, |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) }))
                    .with_sort_keys(unread_sort_keys())
                    .with_entry_rows(one_row_a_record)
            };
            let page = bounded(5).finish(Steps::yielding(), None, None).await.expect("a count's page");
            // 10, 15, 20, 25 and 30 counted, none made a partition nor given room, and the page ended at its bound
            // with 40 left to read
            assert_eq!((page.partitions.len(), page.partitions.capacity()), (0, 0));
            assert_eq!(page.counted, CountedPartitions { partitions: 5, rows: 1 + 4 + 1 + 6 + 1 });
            assert_eq!((page.handed(), page.next), (5, Some(30)));
            assert_eq!((page.resident, page.archived, page.reads), (2, 3, 0));
            // and a page past them all counts every one, its range done
            let whole = bounded(1000).finish(Steps::yielding(), None, None).await.expect("a whole count's page");
            assert_eq!(whole.counted, CountedPartitions { partitions: 6, rows: 14 });
            assert_eq!((whole.partitions.capacity(), whole.next), (0, None));
            map.close_all().await.unwrap();
        });
    }

    /// A sorted table's count of an archived partition from its entry: the live rows its slot keeps, where
    /// nothing was written over the base and pieces they count, and none, read, for anything else, as
    /// `PersistentSortedTable` counts them
    /// ([O203](../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the page's view says the partition's records are
    fn rows_its_slot_keeps(chain: &crate::server::tables::storage::fs::ChainEntry) -> Option<u32> {
        // the count its writer kept, where no fragment lies over what it counted
        chain.rows.filter(|_| chain.fragments.is_empty())
    }

    /// A sorted table's count's page hands each archived partition whose slot keeps its live rows out by them,
    /// a whole record and one in pieces past the page's bytes alike, with nothing read or drawn and never cut,
    /// each standing in the page's bound at its records' size, so the page ends before a partition it has no
    /// room left for; one nothing counted is read, and one a resident copy counted at its capture shadows is
    /// taken from the capture, as before
    /// ([O203](../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    #[test]
    fn an_archived_sorted_partition_counted_from_its_entry_is_never_read() {
        use crate::server::tables::storage::fs::ChainEntry;
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // 4 KiB records: 10 whole, 20 a base and two pieces, 30 whole and nothing counted, 40 whole
            let written = write(
                &map,
                &[(Some(10), 4096), (Some(20), 4096), (None, 4096), (None, 4096), (Some(30), 4096), (Some(40), 4096)],
                1,
            )
            .await;
            // the rows each slot keeps, set over what was written: 10 seven, 20 thirty over its three records,
            // 40 nine; 30 none
            let counted = [
                ChainEntry::single(written[0]).with_rows(Some(7)),
                ChainEntry {
                    base: written[1],
                    pieces: vec![ArchiveEntry { key: 20, ..written[2] }, ArchiveEntry { key: 20, ..written[3] }],
                    fragments: Vec::new(),
                    fields: None,
                    rows: Some(30),
                },
                ChainEntry::single(written[5]).with_rows(Some(9)),
            ];
            for chain in counted {
                let old = map.chain_of(chain.base.key).await.unwrap();
                map.set_chain(chain, old.as_ref());
            }
            // a page of 8 KiB counts 10 from its slot and ends before 20, whose 12 KiB it has no room left for
            let budget = Budget::new("a test's scan budget", 64 << 20);
            let device = Arc::new(TablePace::new(0, 1, 1 << 30, 1 << 30, Duration::from_millis(1_000), 4));
            let walked = |page: &WalkRows| -> Vec<(u64, u32, usize)> {
                page.partitions
                    .iter()
                    .map(|partition| (partition.key, partition.rows, partition.bytes.len()))
                    .collect()
            };
            let first = count_page_of(&map, 0, VecDeque::new(), 2 * 4096, None)
                .with_entry_rows(rows_its_slot_keeps)
                .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect("a count's first page");
            // counted by its rows alone, handed out as no partition (O231)
            assert_eq!((walked(&first), first.counted), (vec![], CountedPartitions { partitions: 1, rows: 7 }));
            assert_eq!((first.reads, first.passed, first.next), (0, 4096, Some(10)));
            // the next page counts 20 whole from its slot, past the page's bytes, cut nowhere and read never
            let second = count_page_of(&map, 20, VecDeque::new(), 2 * 4096, None)
                .with_entry_rows(rows_its_slot_keeps)
                .finish(Steps::yielding(), Some(PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0)), Some(PagePace::new(device.clone())))
                .await
                .expect("a count's second page");
            assert_eq!((walked(&second), second.counted), (vec![], CountedPartitions { partitions: 1, rows: 30 }));
            assert_eq!((second.reads, second.passed, second.position.is_none()), (0, 3 * 4096, true));
            assert_eq!((second.resident, second.archived, second.from_archives), (0, 1, 0));
            // its device paced nothing but its map's reads, and its budget held nothing once the pages went
            assert_eq!(device.idle_bytes(), first.map_bytes + second.map_bytes, "a counted record's bytes were paced");
            drop((first, second));
            assert_eq!(budget.used(), 0);
            // the last page reads 30, which nothing counted, and takes 40 from the copy counted at its capture
            let resident = VecDeque::from([(40, Captured::Counted { rows: 5, overlay: false, estimate: 3000 })]);
            let last = count_page_of(&map, 30, resident, 1 << 20, None)
                .with_entry_rows(rows_its_slot_keeps)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a count's last page");
            assert_eq!((walked(&last), last.counted), (vec![(30, 1, 4096)], CountedPartitions { partitions: 1, rows: 5 }));
            assert_eq!((last.resident, last.archived, last.reads), (1, 1, 1));
            map.close_all().await.unwrap();
        });
    }

    /// An archived partition is read and counted as it always was where its entry is not counted: one its
    /// table's count refuses, one a resident copy counted at its capture shadows, and every one of them on
    /// a page that does not count its rows alone, whose table's count is never asked
    /// ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    #[test]
    fn an_archived_partition_its_entry_does_not_count_is_read() {
        /// A table's count that refuses 30's entry, as an unsorted table refuses a chain of more than a
        /// record
        ///
        /// # Arguments
        ///
        /// * `chain` - Where the page's view says the partition's records are
        fn refusing_30(chain: &crate::server::tables::storage::fs::ChainEntry) -> Option<u32> {
            // every whole record but 30's is its one row
            (chain.base.key != 30).then(|| one_row_a_record(chain)).flatten()
        }
        let _turn = turn();
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let (_conf, map) = archive_map(&temp_dir).await;
            // four archived partitions of 4 KiB, 20 counted whole at its capture over its archive
            write(&map, &[(Some(10), 4096), (Some(20), 4096), (Some(30), 4096), (Some(40), 4096)], 1).await;
            let resident = VecDeque::from([(20, Captured::Counted { rows: 5, overlay: false, estimate: 3000 })]);
            let page = count_page_of(&map, 0, resident, 1 << 20, None)
                .with_entry_rows(refusing_30)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a count's page");
            let walked: Vec<(u64, u32, usize)> = page
                .partitions
                .iter()
                .map(|partition| (partition.key, partition.rows, partition.bytes.len()))
                .collect();
            // 10 and 40 by their entries, 20 by its capture, its archive hidden, all three by their rows alone
            // (O231), and 30 read
            assert_eq!(walked, vec![(30, 1, 4096)]);
            assert_eq!(page.counted, CountedPartitions { partitions: 3, rows: 7 });
            assert_eq!((page.resident, page.archived, page.reads), (1, 3, 1));
            assert_eq!(page.from_archives, 4096);
            // a page that hands its rows out reads every record, whatever its table could count
            let rows = page_of(&map, 0, 1000, true)
                .with_entry_rows(one_row_a_record)
                .finish(Steps::yielding(), None, None)
                .await
                .expect("a page of rows");
            let walked: Vec<(u64, usize)> = rows
                .partitions
                .iter()
                .map(|partition| (partition.key, partition.bytes.len()))
                .collect();
            assert_eq!(walked, vec![(10, 4096), (20, 4096), (30, 4096), (40, 4096)]);
            assert!(rows.reads > 0, "a page of rows read no record");
            assert_eq!(rows.from_archives, 4 * 4096);
            map.close_all().await.unwrap();
        });
    }
}
