//! The shard's shared WAL: one physical log, every tablet group's logical log inside it
//!
//! On a cluster node the Raft log *is* the WAL ([F40](../../../../docs/src/features/replication.md)).
//! Every tablet group a shard hosts appends its entries here, one [`frame`] each, into segments
//! under `<latency_sensitive.path>/wal/Shard-N/`:
//!
//! ```text
//! wal/Shard-0/
//!   000000000000000001.wal   frames, appended in batches, one fdatasync per batch
//!   000000000000000002.wal   the active segment, once the first rotated
//!   checkpoint.json          per group, the log id its table's archives are complete to
//!   retries.bin              per group, the retry table as of that checkpoint
//!   retries.next.bin         the next checkpoint's retry table, until that checkpoint lands
//! ```
//!
//! # Group commit across groups
//!
//! An append from any group lands in the batch that is open; the writer task takes a whole
//! batch, writes it with one `write_at`, syncs it with one `fdatasync`, and only then completes
//! every [`IOFlushed`] in it - which is what openraft's quorum counts, and what
//! [P3](../../../../docs/src/distributed/protocol.md) requires of a durable vote. One batch is in
//! flight at a time; everything appended meanwhile becomes the next one. That is
//! [Q2](../../../../docs/src/distributed/protocol.md)'s answer to fan-in: a shard hosting
//! sixty-four groups pays one sync per batch, not sixty-four.
//!
//! # Invariants
//!
//! **`append` returns before the flush, and the cache holds the unflushed tail.** openraft reads
//! an entry the moment `append` returns - to replicate it, and on a follower to apply it once the
//! cluster commits it, which can happen before the follower's own sync - so every entry stays in
//! the cache at least until its bytes are durable, and is only ever read from the file below the
//! durable watermark.
//!
//! **Frames are replayed in file order, and a later frame wins.** A truncate frame drops every
//! index above its log id at the point it appears; an entry appended after it at one of those
//! indexes supersedes the old frame. An open rebuilds the index by walking every segment in
//! generation order, which is why nothing is ever edited in place.
//!
//! **A segment is deleted by the shard loop and nobody else.** The store records what was purged
//! and drops index entries; whether a file can go depends on every group in it and on the
//! compactor, which only the loop sees.
//!
//! **Nothing here holds a `RefCell` borrow across an `.await`.** The writer task, openraft's
//! core, its state machine worker and the shard loop all share one executor and this one cell.

pub mod direct;
pub mod flush;
pub mod frame;
pub mod kept;
pub mod memory;
#[cfg(test)]
pub(crate) mod tests;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, Bound, HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::future::Future;
use std::io;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use glommio::io::{BufferedFile, Directory, OpenOptions};
use openraft::entry::RaftEntry as _;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::StoredMembershipOf;
use openraft::{EntryPayload, Membership, OptionalSend, StoredMembership};
use serde::{Deserialize, Serialize};
use tracing::{event, Level};

use crate::server::replication::{DataConfig, Remembered};
use crate::server::scans::{HeldIo, IoKind, TablePace};
use crate::shared::levels::LatencyLevel;
use crate::shared::identity::{GroupId, ShardAddr};
use crate::shared::placement_state::PlacementState;
use crate::shared::protocol::peer::RequestId;
use crate::shared::scrub::ScrubShortfall;
pub use frame::{Entry, LeaderId, Vote, WalLogId};
pub use memory::MemoryWal;

/// The directory under the latency sensitive path the WAL lives in
pub const WAL_DIR: &str = "wal";

/// The most bytes one read of a group's frames spans, other groups' frames between included
///
/// A lagging member is fed a run of a group's entries a call, and the run is read in spans of
/// at most this many bytes ([Resolved #170](../../../docs/src/appendix/resolved/uncached-log-reads.md)).
/// Twelve groups interleaved, three hundred entries of a few kilobytes each is a few megabytes.
const MAX_READ_SPAN: u64 = 4 << 20;

/// The checkpoint file's name
pub const CHECKPOINT_FILE: &str = "checkpoint.json";

/// The retry sidecar's name, beside the checkpoint file
///
/// Every persistent group's remembered requests as of the checkpoint on disk
/// ([F42](../../../../docs/src/features/primary-failover.md)). Replaced only once the checkpoint
/// it describes has landed; until then the new one is [`RETRIES_NEXT_FILE`]
/// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
pub const RETRIES_FILE: &str = "retries.bin";

/// The retry sidecar staged for a checkpoint that is not on disk yet
///
/// Written before the checkpoint file and renamed over [`RETRIES_FILE`] after it, so a crash
/// anywhere in a checkpoint write leaves one of the two describing the checkpoint on disk
/// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
pub const RETRIES_NEXT_FILE: &str = "retries.next.bin";

/// The magic a checksummed retry sidecar begins with
///
/// A sidecar from before [F44](../../../../docs/src/features/repair.md) begins with postcard's
/// count of its groups, which is never these eight bytes, so the first bytes of the file say
/// whether a checksum follows them.
pub const RETRIES_MAGIC: &[u8; 8] = b"SHOALRTY";

/// Hash bytes the way every checksummed file on this node does
///
/// # Arguments
///
/// * `bytes` - The bytes to hash
#[must_use]
pub fn checksum_of(bytes: &[u8]) -> u64 {
    // one hasher describes every checksum on disk
    let mut hasher = gxhash::GxHasher::default();
    std::hash::Hasher::write(&mut hasher, bytes);
    std::hash::Hasher::finish(&hasher)
}

/// Turn a glommio error into the io error openraft wants
///
/// # Arguments
///
/// * `error` - The glommio error
fn io<T>(error: glommio::GlommioError<T>) -> io::Error {
    match error {
        glommio::GlommioError::IoError(error) => error,
        glommio::GlommioError::EnhancedIoError {
            source, op, path, ..
        } => io::Error::new(
            source.kind(),
            format!(
                "{op} {}: {source}",
                path.map(|p| p.display().to_string()).unwrap_or_default()
            ),
        ),
        other => io::Error::other(other.to_string()),
    }
}

/// Where a frame lies: which segment, at what offset, and how long
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Loc {
    /// The segment's generation
    pub generation: u64,
    /// The frame's offset in it
    pub offset: u64,
    /// How many bytes the frame takes, prefix included
    pub len: u32,
}

/// One frame the compactor is to read: which entry it is and where it lies
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameRef {
    /// The group the entry belongs to
    pub group: GroupId,
    /// The entry's index
    pub index: u64,
    /// The frame's offset in the segment
    pub offset: u64,
    /// How many bytes the frame takes
    pub len: u32,
}

/// One index entry of a group's log: where the frame is and who led when it was written
#[derive(Debug, Clone)]
struct Slot {
    /// Where the frame lies
    loc: Loc,
    /// The leader id of the entry's log id, so the log id can be rebuilt without the frame
    leader: LeaderId,
    /// Whether the entry carries a command, which is what a compactor is handed
    ///
    /// A blank or a membership entry is log alone: it moves a checkpoint and reaches no archive.
    command: bool,
}

/// One group's logical log within the shared file
#[derive(Debug, Default)]
struct GroupLog {
    /// Every entry, by index, with where its frame lies
    index: BTreeMap<u64, Slot>,
    /// The last vote granted
    vote: Option<Vote>,
    /// The last committed log id recorded
    committed: Option<WalLogId>,
    /// The last purged log id recorded
    purged: Option<WalLogId>,
    /// The purge point a durable marker holds, which is what a segment may be deleted behind
    ///
    /// `purged` moves when a purge is staged; this only once the batch holding its marker is
    /// synced. A segment deleted behind a staged purge that a crash then lost left a restart
    /// with its old purge point and the entries after it gone
    /// ([Resolved #151](../../../../docs/src/appendix/resolved/purge-ahead-of-its-marker.md)).
    purged_durable: Option<u64>,
    /// Staged purges not yet durable: where each marker ends, and the index it purges through
    purge_pending: Vec<(u64, u64, u64)>,
    /// The entries held in memory, by index
    cache: BTreeMap<u64, Entry>,
}

impl GroupLog {
    /// The log id of an index, from the index's slot
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    fn log_id_at(&self, index: u64) -> Option<WalLogId> {
        self.index
            .get(&index)
            .map(|slot| openraft::LogId::new(slot.leader.clone(), index))
    }

    /// The last log id, from the index or from what was purged
    fn last_log_id(&self) -> Option<WalLogId> {
        self.index
            .keys()
            .next_back()
            .and_then(|index| self.log_id_at(*index))
            .or_else(|| self.purged.clone())
    }
}

/// What one sealed or active segment holds, as far as the shard loop needs to know
#[derive(Debug, Clone, Default)]
pub struct SegmentView {
    /// The segment's generation
    pub generation: u64,
    /// Whether it is sealed: the writer moved on, and nothing more lands in it
    pub sealed: bool,
    /// Whether the loop has handed it to the compactors
    pub handed: bool,
    /// The last entry of each group with frames in it, as the index stands now
    pub last: HashMap<GroupId, WalLogId>,
    /// How many bytes the file holds, as of its seal or its open
    ///
    /// What the retention budget is judged against ([F43](../../../../docs/src/features/node-recovery.md)):
    /// a sealed segment's size is fixed, and the active one's is not counted.
    pub bytes: u64,
}

/// A batch of frames waiting to be written, or being written
struct Batch {
    /// The segment the batch goes into
    generation: u64,
    /// Where in that segment it begins
    base: u64,
    /// The frames, back to back
    bytes: Vec<u8>,
    /// The flush callbacks to complete once the batch is durable, each with its group
    callbacks: Vec<(GroupId, IOFlushed<DataConfig>)>,
    /// Whoever is waiting for this batch to be durable
    waiters: Vec<oneshot::Sender<io::Result<()>>>,
}

impl Batch {
    /// A fresh batch at the tail of a segment
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `base` - Where in it the batch begins
    fn new(generation: u64, base: u64) -> Self {
        Batch {
            generation,
            base,
            bytes: Vec::with_capacity(64 * 1024),
            callbacks: Vec::new(),
            waiters: Vec::new(),
        }
    }

    /// Where the batch ends
    fn end(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
}

/// How many size buckets a batch's sync is counted in
pub const SYNC_SIZE_BUCKETS: usize = 6;

/// The upper bound, exclusive, of every size bucket but the last, in bytes
///
/// A batch under a page, under four, sixteen and sixty-four pages, under a megabyte, and the
/// rest: enough to see whether a WAL syncs batches that stay small or ones that grow
/// ([O64](../../../../docs/src/appendix/optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)).
pub const SYNC_SIZE_BOUNDS: [usize; SYNC_SIZE_BUCKETS - 1] =
    [4096, 4 * 4096, 16 * 4096, 64 * 4096, 1024 * 1024];

/// The size bucket a batch of this many bytes is counted in
///
/// # Arguments
///
/// * `bytes` - The batch's bytes
#[must_use]
pub fn sync_size_bucket(bytes: usize) -> usize {
    SYNC_SIZE_BOUNDS
        .iter()
        .position(|bound| bytes < *bound)
        .unwrap_or(SYNC_SIZE_BUCKETS - 1)
}

/// How a shard's WAL writes its segments and makes them durable
/// ([F138](../../../../docs/src/features/wal-segments-written-ahead.md))
///
/// A node's shards all take the one `cluster.replication.wal_mode` it is configured with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WalMode {
    /// Appended through the page cache, each batch synced on its own file: every sync that grows
    /// the file commits the filesystem's journal too
    #[default]
    Buffered,
    /// Written directly into segments zero filled ahead, each batch synced on its own file: a
    /// sync carries the device's flush and no journal commit
    Direct,
    /// Written directly into segments zero filled ahead, every shard of the node on a device
    /// sharing one device flush between them ([`flush::FlushGroup`])
    Shared,
}

/// The store's state, shared by every handle on this shard
struct WalInner {
    /// The directory the segments are in
    dir: PathBuf,
    /// The most the writer waits after a sync before it takes the next batch: it waits no longer
    /// than its last batch took to write and sync
    /// ([O61](../../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page),
    /// [F98](../../../../docs/src/features/commit-delay-bounded-by-the-sync.md))
    commit_delay: Duration,
    /// How segments are written and synced
    /// ([F138](../../../../docs/src/features/wal-segments-written-ahead.md))
    mode: WalMode,
    /// How long each sync is held past the device's own, so a test can stand a slow device in
    #[cfg(test)]
    sync_hold: Duration,
    /// How many batches have been written and synced
    synced_batches: u64,
    /// How many bytes those batches held
    synced_bytes: u64,
    /// How many appends those batches carried, one per flush a group asked for
    synced_appends: u64,
    /// Microseconds the writer spent writing and syncing those batches
    sync_micros: u64,
    /// How many of those batches fell in each size bucket ([`SYNC_SIZE_BOUNDS`])
    sync_sizes: [u64; SYNC_SIZE_BUCKETS],
    /// Every group's logical log
    groups: HashMap<GroupId, GroupLog>,
    /// The generation appends go to
    generation: u64,
    /// The offset the next frame is assigned in it
    next_offset: u64,
    /// The batch accepting appends, if one is open
    open: Option<Batch>,
    /// Closed batches waiting for the writer, in order
    queued: VecDeque<Batch>,
    /// Whether the writer has a batch in flight
    writing: bool,
    /// Everything below this is durable: the generation and the offset within it
    durable: (u64, u64),
    /// Every segment, by generation
    segments: BTreeMap<u64, SegmentView>,
    /// How many bytes the cache may hold before durable entries are evicted
    cache_bound: usize,
    /// How many bytes the cache holds
    cache_bytes: usize,
    /// The cached entries in insertion order, for eviction
    cache_order: VecDeque<(GroupId, u64, usize)>,
    /// How many bytes a segment grows to before the next append opens a new one
    segment_bytes: u64,
    /// The groups whose flush completions are held back, for a test
    stalled: HashSet<GroupId>,
    /// The completions held back, with their groups
    held: Vec<(GroupId, IOFlushed<DataConfig>)>,
    /// The groups whose flush completions are released one at a time after a delay, for a test
    ///
    /// What gives a group a commit rate the fixture chooses: a follower whose every append
    /// completes this long after its sync, and never two at once
    /// ([Resolved #129](../../../../docs/src/appendix/resolved/overload-sheds.md)).
    slowed: HashMap<GroupId, Duration>,
    /// The slowed groups' completions waiting for their turn, oldest first
    slow_queue: VecDeque<(GroupId, IOFlushed<DataConfig>)>,
    /// Whether a task is releasing the slowed completions
    slow_draining: bool,
    /// Who to wake when a batch is ready for the writer
    waker: Option<Waker>,
    /// Whoever is waiting for the queue to drain
    idle_waiters: Vec<oneshot::Sender<()>>,
    /// Whether the store is closing
    closed: bool,
    /// The first write error, which fails every append after it
    error: Option<String>,
    /// Who to tell when a segment is sealed
    on_sealed: Option<Rc<dyn Fn(u64)>>,
    /// Open read handles on segments, by generation
    readers: HashMap<u64, BufferedFile>,
    /// The pace of the device the segments are on and this shard's slot there, which counts every
    /// batch's write and sync as Standard I/O, so a scan's Bulk reads of the device give way to it;
    /// none on a node that answers no scans
    /// ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
    pace: Option<(Arc<TablePace>, usize)>,
}

impl WalInner {
    /// The group's log, creating an empty one on first sight
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    fn group(&mut self, group: GroupId) -> &mut GroupLog {
        self.groups.entry(group).or_default()
    }

    /// Whether a location is durable
    ///
    /// # Arguments
    ///
    /// * `loc` - The location
    fn is_durable(&self, loc: &Loc) -> bool {
        loc.generation < self.durable.0
            || (loc.generation == self.durable.0
                && loc.offset + u64::from(loc.len) <= self.durable.1)
    }

    /// The batch to append into, opening one at the tail if none is open
    ///
    /// Rotation happens here: once the active segment has grown past its bound the next append
    /// opens a batch in the next generation, and the writer seals the old one when it gets there.
    fn open_batch(&mut self) -> &mut Batch {
        if self.next_offset >= self.segment_bytes {
            self.rotate();
        }
        if self.open.is_none() {
            self.open = Some(Batch::new(self.generation, self.next_offset));
        }
        self.open.as_mut().expect("a batch was just opened")
    }

    /// Move appends to the next generation
    ///
    /// The open batch, if any, is closed so nothing more lands in the old segment; the writer
    /// seals the file when it reaches the first batch of the new generation. Every group's
    /// vote, committed and purged markers are written again at the head of the new segment,
    /// so a sealed segment is never the only place a marker lives: a segment that held only
    /// a group's newest purge marker would otherwise be deleted as empty, and the group would
    /// open with its purge point forgotten and its log starting at an index it no longer has
    /// ([F43](../../../../docs/src/features/node-recovery.md)).
    fn rotate(&mut self) {
        self.close_open();
        // the segment being left is as large as it will ever be
        let size = self.next_offset;
        if let Some(segment) = self.segments.get_mut(&self.generation) {
            segment.bytes = size;
        }
        self.generation += 1;
        self.next_offset = 0;
        self.segments.insert(
            self.generation,
            SegmentView {
                generation: self.generation,
                ..SegmentView::default()
            },
        );
        self.carry_markers();
    }

    /// Write every group's current markers into the active segment
    ///
    /// Called right after a rotation, so the new segment carries the state the old one held
    /// whatever happens to the old one afterwards.
    fn carry_markers(&mut self) {
        let mut frames = Vec::new();
        for (group, log) in &self.groups {
            if let Some(vote) = &log.vote {
                if let Ok(frame) = frame::encode_vote(*group, vote) {
                    frames.push(frame);
                }
            }
            if log.committed.is_some() {
                if let Ok(frame) = frame::encode_marker(
                    frame::FrameKind::Committed,
                    *group,
                    log.committed.as_ref(),
                ) {
                    frames.push(frame);
                }
            }
            if log.purged.is_some() {
                if let Ok(frame) =
                    frame::encode_marker(frame::FrameKind::Purged, *group, log.purged.as_ref())
                {
                    frames.push(frame);
                }
            }
        }
        // straight into the open batch of the new generation, ahead of every append
        for frame in frames {
            self.put(&frame);
        }
    }

    /// Close the open batch, handing it to the writer
    fn close_open(&mut self) {
        if let Some(batch) = self.open.take() {
            if batch.bytes.is_empty() && batch.waiters.is_empty() {
                return;
            }
            self.queued.push_back(batch);
        }
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    /// Put a frame into the open batch, assigning it a location
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame's bytes
    fn put(&mut self, frame: &[u8]) -> Loc {
        // truncation cannot happen: a frame's length is a u32 by construction
        #[allow(clippy::cast_possible_truncation)]
        let len = frame.len() as u32;
        let batch = self.open_batch();
        let loc = Loc {
            generation: batch.generation,
            offset: batch.end(),
            len,
        };
        batch.bytes.extend_from_slice(frame);
        self.next_offset = loc.offset + u64::from(len);
        loc
    }

    /// Record an entry's slot in its group's index and the segment's last log id
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `log_id` - The entry's log id
    /// * `command` - Whether the entry carries a command
    /// * `loc` - Where its frame lies
    fn index_entry(&mut self, group: GroupId, log_id: &WalLogId, command: bool, loc: Loc) {
        self.group(group).index.insert(
            log_id.index,
            Slot {
                loc,
                leader: log_id.leader_id.clone(),
                command,
            },
        );
        let segment = self
            .segments
            .entry(loc.generation)
            .or_insert_with(|| SegmentView {
                generation: loc.generation,
                ..SegmentView::default()
            });
        let last = segment.last.entry(group).or_insert_with(|| log_id.clone());
        if log_id.index >= last.index {
            *last = log_id.clone();
        }
    }

    /// Put an entry in the cache, evicting durable entries past the bound
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `entry` - The entry
    /// * `len` - How many bytes its frame takes
    fn cache_entry(&mut self, group: GroupId, entry: Entry, len: usize) {
        let index = entry.index();
        if self.group(group).cache.insert(index, entry).is_none() {
            self.cache_bytes += len;
            self.cache_order.push_back((group, index, len));
        }
        self.evict();
    }

    /// Evict the oldest durable entries until the cache is under its bound
    fn evict(&mut self) {
        while self.cache_bytes > self.cache_bound {
            let Some((group, index, len)) = self.cache_order.front().copied() else {
                break;
            };
            let Some(log) = self.groups.get(&group) else {
                self.cache_order.pop_front();
                continue;
            };
            // an entry still in the cache has to be durable to go; one already dropped by a
            // truncate or a purge only has its order record left to drop
            match log.index.get(&index) {
                Some(slot) if log.cache.contains_key(&index) => {
                    if !self.is_durable(&slot.loc) {
                        break;
                    }
                }
                _ => {}
            }
            self.cache_order.pop_front();
            if self
                .groups
                .get_mut(&group)
                .and_then(|log| log.cache.remove(&index))
                .is_some()
            {
                self.cache_bytes = self.cache_bytes.saturating_sub(len);
            }
        }
    }

    /// Drop a group's index and cache entries above a log id, and fix the segments' lasts
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `keep_after` - The last index kept, or none for nothing kept
    fn truncate_index(&mut self, group: GroupId, keep_after: Option<u64>) {
        let log = self.group(group);
        let dropped: Vec<u64> = log
            .index
            .keys()
            .filter(|index| keep_after.is_none_or(|keep| **index > keep))
            .copied()
            .collect();
        let mut touched = HashSet::new();
        for index in &dropped {
            if let Some(slot) = log.index.remove(index) {
                touched.insert(slot.loc.generation);
            }
            log.cache.remove(index);
        }
        // the segments those frames were in have to say what the group's last entry is now
        for generation in touched {
            let last = self.groups.get(&group).and_then(|log| {
                log.index
                    .iter()
                    .filter(|(_, slot)| slot.loc.generation == generation)
                    .map(|(index, _)| *index)
                    .max()
                    .and_then(|index| log.log_id_at(index))
            });
            if let Some(segment) = self.segments.get_mut(&generation) {
                match last {
                    Some(last) => {
                        segment.last.insert(group, last);
                    }
                    None => {
                        segment.last.remove(&group);
                    }
                }
            }
        }
    }

    /// Drop a group's index and cache entries up to a log id
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `upto` - The last index dropped
    fn purge_index(&mut self, group: GroupId, upto: u64) {
        let log = self.group(group);
        let dropped: Vec<u64> = log.index.range(..=upto).map(|(index, _)| *index).collect();
        for index in dropped {
            log.index.remove(&index);
            log.cache.remove(&index);
        }
    }

    /// Apply one decoded frame to the state, as a replay at open does
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame
    /// * `loc` - Where it lies
    fn replay(&mut self, frame: frame::Frame, loc: Loc) {
        match frame {
            frame::Frame::Entry { group, entry } => {
                // a replayed entry supersedes whatever the index held at that position
                let log_id = entry.log_id();
                // a scrub or a placement command is log alone, like a blank: it reaches no archive
                // ([F44](../../../../docs/src/features/repair.md), [F88](../../../../docs/src/features/recovery-and-moves.md))
                let command = matches!(&entry.payload, EntryPayload::Normal(command) if !command.is_group_command());
                self.index_entry(group, &log_id, command, loc);
            }
            frame::Frame::Vote { group, vote } => self.group(group).vote = Some(vote),
            frame::Frame::Committed { group, log_id } => self.group(group).committed = log_id,
            frame::Frame::Purged { group, log_id } => {
                let index = log_id.index;
                self.group(group).purged = Some(log_id);
                // a marker read back from disk is durable by being there
                self.group(group).purged_durable = Some(index);
                self.purge_index(group, index);
            }
            frame::Frame::Truncate { group, keep_after } => {
                self.truncate_index(group, keep_after.map(|log_id| log_id.index));
            }
            // a forgotten group: its state and every segment's memory of it are gone, and
            // the frames before this one are dead ([F45](../../../../docs/src/features/replica-migration.md))
            frame::Frame::Forget { group } => self.forget_group(group),
        }
    }

    /// Drop a group's state whole, and every segment's memory of its frames
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    fn forget_group(&mut self, group: GroupId) {
        self.groups.remove(&group);
        for segment in self.segments.values_mut() {
            segment.last.remove(&group);
        }
    }
}

/// The name of a segment file
///
/// # Arguments
///
/// * `generation` - The segment's generation
fn segment_name(generation: u64) -> String {
    format!("{generation:018}.wal")
}

/// Open a segment for reading and appending, creating it if it is not there
///
/// # Arguments
///
/// * `path` - The segment
async fn open_segment(path: &Path) -> io::Result<BufferedFile> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .buffered_open(path)
        .await
        .map_err(io)
}

/// Read a whole file
///
/// # Arguments
///
/// * `path` - The file
async fn read_whole(path: &Path) -> io::Result<Vec<u8>> {
    let file = BufferedFile::open(path).await.map_err(io)?;
    let size = file.file_size().await.map_err(io)?;
    let bytes = if size == 0 {
        Vec::new()
    } else {
        // `usize` from `u64` is a lossless conversion on every target this runs on
        file.read_at(0, size as usize).await.map_err(io)?.to_vec()
    };
    file.close().await.map_err(io)?;
    Ok(bytes)
}

/// Replace a file so that a crash leaves the old one or the new one
///
/// # Arguments
///
/// * `dir` - The directory the file is in
/// * `name` - The file's name
/// * `bytes` - What it should hold
pub async fn write_atomic(dir: &Path, name: &str, bytes: Vec<u8>) -> io::Result<()> {
    let staged = dir.join(format!("{name}.tmp"));
    let mut file = BufferedFile::create(&staged).await.map_err(io)?;
    if !bytes.is_empty() {
        file.write_at(bytes, 0).await.map_err(io)?;
    }
    file.fdatasync().await.map_err(io)?;
    file.rename(dir.join(name)).await.map_err(io)?;
    file.close().await.map_err(io)?;
    sync_dir(dir).await
}

/// Sync a directory, so a rename or a removal in it survives a crash
///
/// # Arguments
///
/// * `dir` - The directory
async fn sync_dir(dir: &Path) -> io::Result<()> {
    let directory = Directory::open(dir).await.map_err(io)?;
    directory.sync().await.map_err(io)?;
    directory.close().await.map_err(io)?;
    Ok(())
}

/// What the checkpoint file records for one group
///
/// The membership is spelled out as lists rather than as openraft's type, whose node map is
/// keyed by a shard address and so has no JSON form.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GroupCheckpoint {
    /// The last log id whose effect the table's archives hold
    pub applied: Option<WalLogId>,
    /// The log id of the membership as of that point, if one was ever committed
    pub membership_at: Option<WalLogId>,
    /// The joint configuration then: the voters of each config
    pub configs: Vec<Vec<ShardAddr>>,
    /// Every member then, learners included
    pub members: Vec<ShardAddr>,
    /// The log index the retry sidecar's entries for this group are complete to
    ///
    /// The checkpoint's own index once a sidecar was written for it; zero from a file written
    /// before there was one, which seeds nothing.
    #[serde(default)]
    pub retries_at: u64,
    /// The lowest applied index the retry table still remembered, or zero
    ///
    /// The low-water mark: a retry of an identity applied below it is applied as new
    /// ([F45](../../../../docs/src/features/replica-migration.md) refuses by the identity's
    /// own time instead, since an index says nothing a client can compare its retry to).
    #[serde(default)]
    pub retry_floor: u64,
    /// The newest time-ordered identity the retry table had forgotten, in milliseconds since
    /// the epoch; zero for none, and from a file written before there was one
    /// ([F45](../../../../docs/src/features/replica-migration.md))
    #[serde(default)]
    pub expired_before: u64,
}

impl GroupCheckpoint {
    /// Record a checkpoint and the membership as of it
    ///
    /// # Arguments
    ///
    /// * `applied` - The checkpoint
    /// * `membership` - The membership as of it
    #[must_use]
    pub fn new(applied: Option<WalLogId>, membership: &StoredMembershipOf<DataConfig>) -> Self {
        GroupCheckpoint {
            applied,
            membership_at: membership.log_id().clone(),
            configs: membership
                .membership()
                .get_joint_config()
                .iter()
                .map(|config| config.iter().copied().collect())
                .collect(),
            members: membership
                .membership()
                .nodes()
                .map(|(addr, _)| *addr)
                .collect(),
            retries_at: 0,
            retry_floor: 0,
            expired_before: 0,
        }
    }

    /// Record the newest time-ordered identity the retry table had forgotten
    ///
    /// # Arguments
    ///
    /// * `expired_before` - Its timestamp, in milliseconds since the epoch
    #[must_use]
    pub fn expired_before(mut self, expired_before: u64) -> Self {
        self.expired_before = expired_before;
        self
    }

    /// Record which retry sidecar goes with this checkpoint, and the table's low-water mark
    ///
    /// # Arguments
    ///
    /// * `retries_at` - The index the sidecar's entries are complete to
    /// * `retry_floor` - The lowest applied index still remembered
    #[must_use]
    pub fn retries(mut self, retries_at: u64, retry_floor: u64) -> Self {
        self.retries_at = retries_at;
        self.retry_floor = retry_floor;
        self
    }

    /// The membership as openraft holds it
    #[must_use]
    pub fn membership(&self) -> StoredMembershipOf<DataConfig> {
        let configs: Vec<BTreeSet<ShardAddr>> = self
            .configs
            .iter()
            .map(|config| config.iter().copied().collect())
            .collect();
        let nodes: BTreeMap<ShardAddr, ShardAddr> =
            self.members.iter().map(|addr| (*addr, *addr)).collect();
        // a configuration read back from a file this node wrote is one openraft accepted
        let membership = Membership::new(configs, nodes).unwrap_or_default();
        StoredMembership::new(self.membership_at.clone(), membership)
    }
}

/// The checkpoint file: every group's boundary
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Per group, by its identity rendered in hex
    pub groups: BTreeMap<String, GroupCheckpoint>,
}

/// The checkpoint file as it lies on disk: the groups and a checksum over them
///
/// The checksum is gxhash64 over the compact JSON of `groups`, which is canonical because the
/// map is ordered and nothing in it is skipped. Zero is a file from before
/// [F44](../../../../docs/src/features/repair.md), which is read unchecked; any other value has
/// to match, since a checkpoint that cannot be trusted is not a state to start a group from.
#[derive(Debug, Serialize, Deserialize)]
struct CheckpointFile {
    /// The checkpoint itself
    #[serde(flatten)]
    checkpoint: Checkpoint,
    /// The checksum over the groups, or zero
    #[serde(default)]
    checksum: u64,
}

impl Checkpoint {
    /// The checksum a checkpoint file carries for these groups
    fn checksum(&self) -> io::Result<u64> {
        // the compact JSON of the ordered map is the canonical form
        Ok(checksum_of(&serde_json::to_vec(&self.groups)?))
    }

    /// Read the checkpoint file, or an empty one if there is none
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn read(dir: &Path) -> io::Result<Self> {
        let path = dir.join(CHECKPOINT_FILE);
        if !path.exists() {
            return Ok(Checkpoint::default());
        }
        let bytes = read_whole(&path).await?;
        let file: CheckpointFile = serde_json::from_slice(&bytes)?;
        // a file with a checksum has to hash to it; one without is from before there was one
        if file.checksum != 0 {
            let found = file.checkpoint.checksum()?;
            if found != file.checksum {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{} does not hash to its checksum: expected {:016x}, found {found:016x}",
                        path.display(),
                        file.checksum
                    ),
                ));
            }
        } else {
            event!(Level::WARN, msg = "read a checkpoint file with no checksum", path = %path.display());
        }
        Ok(file.checkpoint)
    }

    /// Write the checkpoint file atomically, with a checksum over its groups
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn write(&self, dir: &Path) -> io::Result<()> {
        let file = CheckpointFile {
            checksum: self.checksum()?,
            checkpoint: self.clone(),
        };
        write_atomic(dir, CHECKPOINT_FILE, serde_json::to_vec_pretty(&file)?).await
    }

    /// One group's boundary, if it has one
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn get(&self, group: GroupId) -> Option<&GroupCheckpoint> {
        self.groups.get(&group.to_string())
    }
}

/// One group's remembered requests as of a checkpoint
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GroupRetries {
    /// The log index the entries are complete to: the checkpoint they were written for
    pub retries_at: u64,
    /// The entries, oldest first
    pub entries: Vec<(RequestId, Remembered)>,
    /// Every placement group's state as of the same checkpoint (M16)
    ///
    /// Kept here rather than in a file of its own so one rename makes both durable, and every
    /// path that carries a group's sidecar - the stage and promote, the recovery, a rehome -
    /// carries its placement state with it ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    pub placement: PlacementState,
}

/// The retry sidecar: every persistent group's remembered requests as of its checkpoint
///
/// Staged as [`RETRIES_NEXT_FILE`] before the checkpoint file on the same trigger and renamed
/// over [`RETRIES_FILE`] once the checkpoint landed, so whatever point a crash stops a write at,
/// one of the two files holds a sidecar for exactly the checkpoint on disk and
/// [`Retries::recover`] finds it. The sidecar used to be written in place before the checkpoint,
/// and a crash between the two left only a sidecar ahead of its checkpoint, which the seed rule
/// refuses: the group opened remembering nothing at or below its checkpoint
/// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
/// Postcard rather than JSON: a request identity is sixteen bytes and an index, and there are up
/// to four thousand a group.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Retries {
    /// Per group, by its identity rendered in hex
    pub groups: BTreeMap<String, GroupRetries>,
}

impl Retries {
    /// Read the retry sidecar, or an empty one if there is none
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn read(dir: &Path) -> io::Result<Self> {
        Self::read_file(dir, RETRIES_FILE).await
    }

    /// Read one retry sidecar file, or an empty one if there is none
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    /// * `name` - Which of the two sidecar files
    async fn read_file(dir: &Path, name: &str) -> io::Result<Self> {
        let path = dir.join(name);
        if !path.exists() {
            return Ok(Retries::default());
        }
        let bytes = read_whole(&path).await?;
        // a sidecar from before F44 has no magic and no checksum, and is read as it was
        let Some(rest) = bytes.strip_prefix(RETRIES_MAGIC) else {
            event!(Level::WARN, msg = "read a retry sidecar with no checksum", path = %path.display());
            return postcard::from_bytes(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error));
        };
        // the checksum follows the magic, and the payload has to hash to it
        if rest.len() < 8 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is too short to hold its checksum", path.display()),
            ));
        }
        let expected = u64::from_le_bytes(rest[..8].try_into().expect("eight bytes"));
        let found = checksum_of(&rest[8..]);
        if expected != found {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} does not hash to its checksum: expected {expected:016x}, found {found:016x}", path.display()),
            ));
        }
        Self::decode_payload(&rest[8..])
    }

    /// Read a checksummed sidecar's payload: its groups, then each group's scrub shortfalls if any
    /// follow them ([F172](../../../../docs/src/features/scrub-shortfall.md))
    ///
    /// A build before F172 reads the groups alone and stops there, since postcard's reader leaves
    /// what follows a value unread, so the shortfalls ride past it to any build that reads them.
    ///
    /// # Arguments
    ///
    /// * `payload` - The bytes after the magic and the checksum
    pub(crate) fn decode_payload(payload: &[u8]) -> io::Result<Self> {
        // the groups, as every build since F44 writes and reads them
        let (mut retries, rest): (Retries, &[u8]) = postcard::take_from_bytes(payload)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        // nothing past them: a sidecar a build before F172 wrote, or one with no shortfall to keep
        if rest.is_empty() {
            return Ok(retries);
        }
        // each group's shortfalls, back on its cursors
        let shortfalls: Shortfalls =
            postcard::from_bytes(rest).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        for (group, (light, deep)) in shortfalls {
            if let Some(kept) = retries.groups.get_mut(&group) {
                kept.placement.scrub.light.shortfall = light;
                kept.placement.scrub.deep.shortfall = deep;
            }
        }
        Ok(retries)
    }

    /// Read the retry sidecar that describes the checkpoint on disk, and settle it as `retries.bin`
    ///
    /// Per group, the entries of whichever file was written for exactly that group's checkpoint:
    /// `retries.bin` when the last checkpoint write finished or never reached its checkpoint
    /// file, `retries.next.bin` when it stopped between the checkpoint file and the rename. A
    /// staged file found here is folded into `retries.bin` and removed before anything else
    /// runs, so the next checkpoint write cannot stage over the only sidecar describing the
    /// checkpoint on disk
    /// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    /// * `checkpoint` - The checkpoint file as read from the same directory
    pub async fn recover(dir: &Path, checkpoint: &Checkpoint) -> io::Result<Self> {
        let mut retries = Self::read_file(dir, RETRIES_FILE).await?;
        // nothing staged is the common case: the last write finished
        if !dir.join(RETRIES_NEXT_FILE).exists() {
            return Ok(retries);
        }
        let staged = Self::read_file(dir, RETRIES_NEXT_FILE).await?;
        for (group, next) in staged.groups {
            // only a group whose checkpoint on disk is the one the staged file was written for
            let Some(point) = checkpoint.groups.get(&group) else {
                continue;
            };
            let settled = retries
                .groups
                .get(&group)
                .is_some_and(|current| current.retries_at == point.retries_at);
            if !settled && next.retries_at == point.retries_at {
                retries.groups.insert(group, next);
            }
        }
        // settled as the one file, and the staged one gone with it
        retries.write(dir).await?;
        Ok(retries)
    }

    /// The bytes of a sidecar file: the magic, a checksum, then the entries, and each group's scrub
    /// shortfalls past them ([F172](../../../../docs/src/features/scrub-shortfall.md))
    pub(crate) fn encode(&self) -> io::Result<Vec<u8>> {
        let mut payload = postcard::to_allocvec(self)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        // the shortfalls past the groups, which a build before F172 leaves unread
        payload.extend_from_slice(&shortfall_trailer(self)?);
        // the magic says a checksum follows, and the checksum says what the payload has to be
        let mut bytes = Vec::with_capacity(16 + payload.len());
        bytes.extend_from_slice(RETRIES_MAGIC);
        bytes.extend_from_slice(&checksum_of(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);
        Ok(bytes)
    }

    /// Write the retry sidecar atomically as `retries.bin`, and drop any staged one
    ///
    /// For a writer that holds the whole of what the directory's checkpoint is described by -
    /// a rehome, and [`Retries::recover`] - rather than a checkpoint write, which stages.
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn write(&self, dir: &Path) -> io::Result<()> {
        write_atomic(dir, RETRIES_FILE, self.encode()?).await?;
        // a staged file left behind describes nothing this one does not
        let staged = dir.join(RETRIES_NEXT_FILE);
        if staged.exists() {
            glommio::io::remove(&staged).await.map_err(io)?;
            sync_dir(dir).await?;
        }
        Ok(())
    }

    /// Stage the retry sidecar for a checkpoint that is about to be written
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn stage(&self, dir: &Path) -> io::Result<()> {
        write_atomic(dir, RETRIES_NEXT_FILE, self.encode()?).await
    }

    /// Stage a sidecar file's bytes, encoded already, for a checkpoint about to be written
    ///
    /// A checkpoint write encodes its sidecar a group at a time with [`RetriesEncoder`], so the
    /// bytes it stages are made before it is called (O159).
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    /// * `bytes` - The file's bytes, as [`RetriesEncoder::finish`] made them
    pub async fn stage_encoded(dir: &Path, bytes: Vec<u8>) -> io::Result<()> {
        write_atomic(dir, RETRIES_NEXT_FILE, bytes).await
    }

    /// Make the staged sidecar the one, once the checkpoint it describes has landed
    ///
    /// # Arguments
    ///
    /// * `dir` - The WAL directory
    pub async fn promote(dir: &Path) -> io::Result<()> {
        let mut file = BufferedFile::open(dir.join(RETRIES_NEXT_FILE))
            .await
            .map_err(io)?;
        file.rename(dir.join(RETRIES_FILE)).await.map_err(io)?;
        file.close().await.map_err(io)?;
        sync_dir(dir).await
    }

    /// The entries to seed a group's retry table with at open
    ///
    /// Only when the sidecar was written for exactly the checkpoint the group starts from, and
    /// only the entries applied at or below it: an entry above the checkpoint is re-derived by
    /// the replay of the log, and seeding it would make the replay answer `Duplicate` and skip
    /// the apply the table needs.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `point` - The checkpoint it starts from
    #[must_use]
    pub fn seed_for(
        &self,
        group: GroupId,
        point: &GroupCheckpoint,
    ) -> Vec<(RequestId, Remembered)> {
        // a checkpoint from before the sidecar existed names no sidecar
        if point.retries_at == 0 {
            return Vec::new();
        }
        let Some(retries) = self.groups.get(&group.to_string()) else {
            return Vec::new();
        };
        // a sidecar written for another checkpoint is not this one's
        if retries.retries_at != point.retries_at {
            return Vec::new();
        }
        retries
            .entries
            .iter()
            .filter(|(_, remembered)| remembered.applied <= point.retries_at)
            .copied()
            .collect()
    }

    /// The placement state to start a group from at open, if the sidecar describes its checkpoint
    ///
    /// None when the sidecar was written for another checkpoint or holds nothing for the group:
    /// the state as of the checkpoint is then unknown, and a copy that assumed its base would judge
    /// claims its peers refuse ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `point` - The checkpoint it starts from
    #[must_use]
    pub fn placement_for(&self, group: GroupId, point: &GroupCheckpoint) -> Option<PlacementState> {
        // a checkpoint from before the sidecar existed had no placement state to keep
        if point.retries_at == 0 {
            return Some(PlacementState::default());
        }
        self.groups
            .get(&group.to_string())
            .filter(|retries| retries.retries_at == point.retries_at)
            .map(|retries| retries.placement.clone())
    }
}

/// Each group's scrub shortfalls, light then deep, by its identity as the sidecar names it
/// ([F172](../../../../docs/src/features/scrub-shortfall.md))
type Shortfalls = BTreeMap<String, (ScrubShortfall, ScrubShortfall)>;

/// The bytes a sidecar carries past its payload: the scrub shortfalls of each group with any, or
/// nothing if no group has one, so such a sidecar's bytes are the ones a build before F172 writes
/// ([F172](../../../../docs/src/features/scrub-shortfall.md))
///
/// A cursor's serde never writes its shortfall, since the sidecar is postcard, which names no field:
/// a field of the cursor's own would be read as the next one's bytes by a build before it. Past the
/// payload such a build reads nothing, as postcard's reader leaves what follows a value.
///
/// # Arguments
///
/// * `retries` - The sidecar
fn shortfall_trailer(retries: &Retries) -> io::Result<Vec<u8>> {
    // the groups with a shortfall to keep; one at the default knows nothing to keep
    let shortfalls: Shortfalls = retries
        .groups
        .iter()
        .map(|(group, kept)| {
            (group.clone(), (kept.placement.scrub.light.shortfall, kept.placement.scrub.deep.shortfall))
        })
        .filter(|(_, pair)| *pair != (ScrubShortfall::default(), ScrubShortfall::default()))
        .collect();
    // nothing to keep writes nothing at all
    if shortfalls.is_empty() {
        return Ok(Vec::new());
    }
    postcard::to_allocvec(&shortfalls).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// A retry sidecar file's bytes, encoded a group at a time
///
/// A sidecar holds up to 4,096 identities for every persistent group of its shard, about 2.4 MB a
/// shard on the lab's nodes, and encoded whole it held its shard's thread for about 6 ms on a Zen1
/// host at every compacted segment (O159). postcard writes a struct of one field as that field and
/// a map as its length and then each key and value in turn, so a group at a time writes exactly the
/// bytes [`Retries`]'s own encoding does, which `the_sidecar_encoded_in_steps_is_the_sidecar_encoded_whole`
/// holds; the payload is written after room for its checksum, so it is never copied to make the file.
pub struct RetriesEncoder<'a> {
    /// The sidecar, whose groups' scrub shortfalls follow its payload (F172)
    retries: &'a Retries,
    /// The groups still to encode, in the map's order
    groups: std::collections::btree_map::Iter<'a, String, GroupRetries>,
    /// The file so far: the magic, room for the checksum, then the payload
    bytes: Vec<u8>,
}

impl<'a> RetriesEncoder<'a> {
    /// Start a sidecar's bytes: the magic, room for the checksum, and the map's length
    ///
    /// # Arguments
    ///
    /// * `retries` - The sidecar to encode
    /// * `capacity` - The bytes to make room for at once, a guess at the file's length
    ///
    /// # Errors
    ///
    /// Fails if postcard cannot encode the map's length, which it always can.
    pub fn new(retries: &'a Retries, capacity: usize) -> io::Result<Self> {
        // the magic says a checksum follows, and the checksum is known once the payload is whole
        let mut bytes = Vec::with_capacity(16 + capacity);
        bytes.extend_from_slice(RETRIES_MAGIC);
        bytes.extend_from_slice(&[0; 8]);
        // the map's length, as postcard writes it ahead of a map's entries
        let bytes = postcard::to_extend(&retries.groups.len(), bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(RetriesEncoder {
            retries,
            groups: retries.groups.iter(),
            bytes,
        })
    }

    /// Encode the next group, returning whether there was one
    ///
    /// # Errors
    ///
    /// Fails if postcard cannot encode the group, which it always can.
    pub fn step(&mut self) -> io::Result<bool> {
        // nothing left to encode
        let Some(group) = self.groups.next() else {
            return Ok(false);
        };
        // its key and then its value, as postcard writes a map's entry
        let bytes = std::mem::take(&mut self.bytes);
        self.bytes = postcard::to_extend(&group, bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(true)
    }

    /// The file's bytes, every group encoded and its checksum filled in
    ///
    /// # Errors
    ///
    /// Fails if a group left to encode cannot be, which it always can.
    pub fn finish(mut self) -> io::Result<Vec<u8>> {
        // any group not encoded yet
        while self.step()? {}
        // the groups' scrub shortfalls past them, as the whole sidecar's encoding writes them (F172)
        let trailer = shortfall_trailer(self.retries)?;
        self.bytes.extend_from_slice(&trailer);
        // the checksum over the payload, in the room left for it
        let checksum = checksum_of(&self.bytes[16..]);
        self.bytes[8..16].copy_from_slice(&checksum.to_le_bytes());
        Ok(self.bytes)
    }
}

/// A future that resolves with the next batch for the writer, or none once the store closed
struct NextBatch {
    /// The store
    inner: Rc<RefCell<WalInner>>,
}

impl Future for NextBatch {
    type Output = Option<Batch>;

    /// Take a queued batch, else the open one, else park until something is queued
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut inner = self.inner.borrow_mut();
        if let Some(batch) = inner.queued.pop_front() {
            inner.writing = true;
            return Poll::Ready(Some(batch));
        }
        if inner
            .open
            .as_ref()
            .is_some_and(|batch| !batch.bytes.is_empty() || !batch.waiters.is_empty())
        {
            let batch = inner.open.take().expect("checked above");
            inner.writing = true;
            return Poll::Ready(Some(batch));
        }
        // nothing to write: whoever waits for idleness can go, and a close ends the task
        for waiter in inner.idle_waiters.drain(..) {
            let _ = waiter.send(());
        }
        if inner.closed {
            return Poll::Ready(None);
        }
        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// The file the writer appends to
enum Held {
    /// A segment written through the page cache and synced on its own
    Buffered(BufferedFile),
    /// A prepared segment written directly, synced on its own or through its device's shared
    /// flush ([F138](../../../../docs/src/features/wal-segments-written-ahead.md))
    Direct(direct::DirectSegment),
}

impl Held {
    /// Write a batch at its base and make it durable
    ///
    /// # Arguments
    ///
    /// * `batch` - The batch
    async fn append(&mut self, batch: &Batch) -> io::Result<()> {
        match self {
            Held::Buffered(file) => {
                // the write, and the sync that makes it durable
                if !batch.bytes.is_empty() {
                    file.write_at(batch.bytes.clone(), batch.base)
                        .await
                        .map_err(io)?;
                }
                file.fdatasync().await.map_err(io)
            }
            Held::Direct(segment) => segment.append(batch.base, &batch.bytes).await,
        }
    }

    /// Seal the file: durable, cut to what was written if it was prepared, and closed
    async fn seal(self) -> io::Result<()> {
        match self {
            Held::Buffered(file) => {
                let synced = file.fdatasync().await.map_err(io);
                let _ = file.close().await;
                synced
            }
            Held::Direct(segment) => segment.seal().await,
        }
    }

    /// Sync and close the file, for a store that is closing
    async fn close(self) {
        match self {
            Held::Buffered(file) => {
                let _ = file.fdatasync().await;
                let _ = file.close().await;
            }
            Held::Direct(segment) => {
                let _ = segment.close().await;
            }
        }
    }
}

/// The task preparing the segment of a generation ahead of its first batch, with its generation
type Preparing = Option<(u64, glommio::Task<io::Result<()>>)>;

/// Open the file a batch is written into: a prepared direct segment, or a buffered one
///
/// A direct segment is prepared before it is opened, by the task the writer started when it opened
/// the one before, or here. A batch that does not start its segment is written buffered, since the
/// blocks before it were not written directly; a direct mode moves a recovered segment's appends to
/// a new generation for this reason ([`ShardWal::set_mode`]).
///
/// # Arguments
///
/// * `inner` - The store
/// * `dir` - The directory the segments are in
/// * `batch` - The first batch the file takes
/// * `prepared` - The task preparing the next generation, if one was started
async fn open_held(
    inner: &Rc<RefCell<WalInner>>,
    dir: &Path,
    batch: &Batch,
    prepared: &mut Preparing,
) -> io::Result<Held> {
    let path = dir.join(segment_name(batch.generation));
    let (mode, capacity) = {
        let guard = inner.borrow();
        (guard.mode, guard.segment_bytes + direct::SEGMENT_SLACK)
    };
    // buffered by its mode, or since the segment holds frames this writer did not write directly
    if mode == WalMode::Buffered || batch.base != 0 {
        return Ok(Held::Buffered(open_segment(&path).await?));
    }
    // the preparation started for this generation, or one now, a preparation's writes and sync counted as
    // Standard I/O on its device as a batch's are (Resolved #521)
    match prepared.take() {
        Some((generation, task)) if generation == batch.generation => task.await?,
        // one for another generation is left to finish first, so no two write one path at once
        Some((_, task)) => {
            let _ = task.await;
            let _io = standard_write(inner);
            direct::prepare(&path, capacity).await?;
        }
        None => {
            let _io = standard_write(inner);
            direct::prepare(&path, capacity).await?;
        }
    }
    let segment = direct::DirectSegment::open(&path, capacity, mode == WalMode::Shared).await?;
    // the next generation prepared while this one fills, counted in flight until its task ends
    let next = batch.generation + 1;
    let next_path = dir.join(segment_name(next));
    let io = standard_write(inner);
    *prepared = Some((
        next,
        glommio::spawn_local(async move {
            let prepared = direct::prepare(&next_path, capacity).await;
            drop(io);
            prepared
        }),
    ));
    Ok(Held::Direct(segment))
}

/// Count a write of the segments on their device as Standard I/O, in flight until the guard drops, so a scan's Bulk
/// reads of the device give way to it as they do to a batch; none where the node paces nothing there
/// ([Resolved #521](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
///
/// # Arguments
///
/// * `inner` - The store
fn standard_write(inner: &Rc<RefCell<WalInner>>) -> Option<HeldIo> {
    // the pace cloned out, so no borrow is held across the I/O the guard counts
    let pace = inner.borrow().pace.clone();
    pace.map(|(pace, slot)| pace.io_held(slot, LatencyLevel::Standard, IoKind::Write))
}

/// The writer task: write and sync one batch at a time, sealing segments as it crosses them
///
/// # Arguments
///
/// * `inner` - The store
async fn writer(inner: Rc<RefCell<WalInner>>) {
    // the file the writer holds, and which generation it is
    let mut file: Option<(u64, Held)> = None;
    // the next generation's preparation, when segments are written directly (F138)
    let mut prepared: Preparing = None;
    while let Some(batch) = (NextBatch {
        inner: inner.clone(),
    })
    .await
    {
        let dir = inner.borrow().dir.clone();
        // a batch in a new generation seals the file before it
        if file
            .as_ref()
            .is_some_and(|(generation, _)| *generation != batch.generation)
        {
            let (sealed, old) = file.take().expect("checked above");
            // durable, and a prepared segment cut to its frames, before anything is judged by it, counted as
            // Standard I/O on its device while it is, as a batch is
            // ([Resolved #521](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
            let io = standard_write(&inner);
            let seal = old.seal().await;
            drop(io);
            if let Err(error) = seal {
                fail_batch(&inner, batch, error);
                continue;
            }
            let hook = {
                let mut guard = inner.borrow_mut();
                if let Some(segment) = guard.segments.get_mut(&sealed) {
                    segment.sealed = true;
                }
                guard.on_sealed.clone()
            };
            if let Some(hook) = hook {
                hook(sealed);
            }
        }
        // a segment older than this batch that the writer never held - the one a restart
        // recovered, when a rotation came before anything was appended to it - is sealed now,
        // or the sweep stops at it for good (item 187)
        if file.is_none() {
            if let Err(error) = seal_unheld(&inner, &dir, batch.generation).await {
                fail_batch(&inner, batch, error);
                continue;
            }
        }
        // open the file for this generation if the writer does not hold it
        if file.is_none() {
            match open_held(&inner, &dir, &batch, &mut prepared).await {
                Ok(opened) => file = Some((batch.generation, opened)),
                Err(error) => {
                    fail_batch(&inner, batch, error);
                    continue;
                }
            }
        }
        let (_, handle) = file.as_mut().expect("opened above");
        // the batch counted as Standard I/O on its device from its write until it is durable, so a
        // scan's Bulk reads of the device give way to it (F175); the pace cloned out, no borrow held
        // across the write
        let pace = inner.borrow().pace.clone();
        let io = pace.as_ref().map(|(pace, slot)| pace.io(*slot, LatencyLevel::Standard, IoKind::Write));
        // the write, at the batch's base, and the sync that makes it durable, timed together: the
        // file's own sync, or a shared flush of its device begun after the write completed (F138)
        let started = Instant::now();
        let synced = handle.append(&batch).await;
        drop(io);
        // a test may stand a slow device in by holding each sync a while longer
        #[cfg(test)]
        {
            let hold = inner.borrow().sync_hold;
            if !hold.is_zero() {
                glommio::timer::sleep(hold).await;
            }
        }
        let took = started.elapsed();
        match synced {
            Ok(()) => complete_batch(&inner, batch, took),
            Err(error) => fail_batch(&inner, batch, error),
        }
        // a group commit: after a sync, let the appends that arrive for a moment join the next
        // batch rather than sync each on its own. Only a writer that just synced waits, so an
        // append after an idle spell is still written at once
        // ([O61](../../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
        // It waits no longer than the batch took, so a device that syncs in a fraction of a
        // millisecond is never held for the whole delay, and a slow one still groups (F98)
        let delay = inner.borrow().commit_delay.min(took);
        if !delay.is_zero() {
            glommio::timer::sleep(delay).await;
        }
    }
    // closing: sync whatever file is open and let it go
    if let Some((_, handle)) = file.take() {
        handle.close().await;
    }
    // a preparation still running is left to finish; its file is an empty segment of zeros, which
    // the next open reads as one with no frames
    if let Some((_, task)) = prepared.take() {
        let _ = task.await;
    }
}

/// Seal every segment older than a generation that is still unsealed, syncing each first
///
/// The writer seals the file it holds when a batch for a newer generation arrives. A segment it
/// never held - the last one a restart recovered, which a rotation moved past before anything
/// was appended to it - was never sealed. The sweep hands sealed segments to the compactors in
/// order and stops at the first unsealed one, so nothing on the shard was compacted again and no
/// group's checkpoint moved ([Resolved #187](../../../../docs/src/appendix/resolved/recovered-segment-never-sealed.md)).
///
/// # Arguments
///
/// * `inner` - The store
/// * `dir` - The directory the segments are in
/// * `before` - The generation the writer is about to write into
async fn seal_unheld(inner: &Rc<RefCell<WalInner>>, dir: &Path, before: u64) -> io::Result<()> {
    // every older segment still open, oldest first
    let unsealed: Vec<u64> = inner
        .borrow()
        .segments
        .values()
        .filter(|segment| !segment.sealed && segment.generation < before)
        .map(|segment| segment.generation)
        .collect();
    for generation in unsealed {
        // what it holds is on disk before anything is judged by it, its sync counted as Standard I/O on its
        // device (Resolved #521)
        let file = open_segment(&dir.join(segment_name(generation))).await?;
        let held = standard_write(inner);
        let synced = file.fdatasync().await.map_err(io);
        drop(held);
        let _ = file.close().await;
        synced?;
        // sealed, and said so, the way the writer seals a file it held
        let hook = {
            let mut guard = inner.borrow_mut();
            if let Some(segment) = guard.segments.get_mut(&generation) {
                segment.sealed = true;
            }
            guard.on_sealed.clone()
        };
        if let Some(hook) = hook {
            hook(generation);
        }
    }
    Ok(())
}

/// Complete a batch that is durable: move the watermark, fire the callbacks, evict
///
/// # Arguments
///
/// * `inner` - The store
/// * `batch` - The batch
/// * `took` - How long its write and sync took
fn complete_batch(inner: &Rc<RefCell<WalInner>>, batch: Batch, took: Duration) {
    let mut fire = Vec::new();
    let mut drain = false;
    {
        let mut guard = inner.borrow_mut();
        guard.durable = (batch.generation, batch.end());
        guard.writing = false;
        // every staged purge the watermark has now passed is durable (Resolved #151)
        let durable = guard.durable;
        for log in guard.groups.values_mut() {
            let mut reached = None;
            log.purge_pending.retain(|(generation, end, index)| {
                let passed = (*generation, *end) <= durable;
                if passed {
                    reached = reached.max(Some(*index));
                }
                !passed
            });
            if let Some(index) = reached {
                log.purged_durable = log.purged_durable.max(Some(index));
            }
        }
        guard.synced_batches += 1;
        guard.synced_bytes += batch.bytes.len() as u64;
        // what the sync carried and what it cost, which tell a slow device from small batches
        // ([O64](../../../../docs/src/appendix/optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab))
        guard.synced_appends += batch.callbacks.len() as u64 + batch.waiters.len() as u64;
        guard.sync_micros += u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        guard.sync_sizes[sync_size_bucket(batch.bytes.len())] += 1;
        // a stalled group's completions are held, a slowed group's wait their turn, and
        // everybody else's fire now
        for (group, callback) in batch.callbacks {
            if guard.stalled.contains(&group) {
                guard.held.push((group, callback));
            } else if guard.slowed.contains_key(&group) {
                guard.slow_queue.push_back((group, callback));
            } else {
                fire.push(callback);
            }
        }
        // the slowed completions are released by one task, so they stay in order
        if !guard.slow_queue.is_empty() && !guard.slow_draining {
            guard.slow_draining = true;
            drain = true;
        }
        guard.evict();
    }
    // spawned with the borrow let go, since the task may run before this returns
    if drain {
        glommio::spawn_local(drain_slowed(inner.clone())).detach();
    }
    for callback in fire {
        callback.io_completed(Ok(()));
    }
    for waiter in batch.waiters {
        let _ = waiter.send(Ok(()));
    }
}

/// Release the slowed groups' completions one at a time, each after its group's delay
///
/// # Arguments
///
/// * `inner` - The store
async fn drain_slowed(inner: Rc<RefCell<WalInner>>) {
    loop {
        // the next completion's delay, or the end of the queue
        let delay = {
            let mut guard = inner.borrow_mut();
            match guard.slow_queue.front() {
                Some((group, _)) => guard.slowed.get(group).copied().unwrap_or_default(),
                None => {
                    guard.slow_draining = false;
                    return;
                }
            }
        };
        // wait out the delay with no borrow held, then release the completion
        glommio::timer::sleep(delay).await;
        let next = inner.borrow_mut().slow_queue.pop_front();
        if let Some((_, callback)) = next {
            callback.io_completed(Ok(()));
        }
    }
}

/// Fail a batch: record the error, fail the callbacks and the waiters
///
/// # Arguments
///
/// * `inner` - The store
/// * `batch` - The batch
/// * `error` - What went wrong
fn fail_batch(inner: &Rc<RefCell<WalInner>>, batch: Batch, error: io::Error) {
    event!(Level::ERROR, msg = "a wal batch failed", ?error);
    {
        let mut guard = inner.borrow_mut();
        guard.writing = false;
        guard.error.get_or_insert_with(|| error.to_string());
    }
    for (_, callback) in batch.callbacks {
        callback.io_completed(Err(io::Error::new(error.kind(), error.to_string())));
    }
    for waiter in batch.waiters {
        let _ = waiter.send(Err(io::Error::new(error.kind(), error.to_string())));
    }
}

/// The shard's WAL, as one handle every group store on the shard clones
#[derive(Clone)]
pub struct ShardWal {
    /// The shared state
    inner: Rc<RefCell<WalInner>>,
}

impl ShardWal {
    /// Open the WAL under a shard's directory, recovering every segment in it
    ///
    /// # Arguments
    ///
    /// * `dir` - The shard's WAL directory
    /// * `segment_bytes` - How large a segment grows before the next append rotates
    /// * `cache_bound` - How many bytes of entries to hold in memory past the durable tail
    ///
    /// # Errors
    ///
    /// Fails if the directory cannot be created or a segment cannot be read.
    pub async fn open(dir: &Path, segment_bytes: u64, cache_bound: usize) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        // every segment, in generation order
        let mut generations = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(stem) = name.strip_suffix(".wal") {
                if let Ok(generation) = stem.parse::<u64>() {
                    generations.push(generation);
                }
            }
        }
        generations.sort_unstable();
        let mut inner = WalInner {
            dir: dir.to_path_buf(),
            commit_delay: Duration::ZERO,
            mode: WalMode::Buffered,
            #[cfg(test)]
            sync_hold: Duration::ZERO,
            synced_batches: 0,
            synced_bytes: 0,
            synced_appends: 0,
            sync_micros: 0,
            sync_sizes: [0; SYNC_SIZE_BUCKETS],
            groups: HashMap::new(),
            generation: 1,
            next_offset: 0,
            open: None,
            queued: VecDeque::new(),
            writing: false,
            durable: (1, 0),
            segments: BTreeMap::new(),
            cache_bound,
            cache_bytes: 0,
            cache_order: VecDeque::new(),
            segment_bytes,
            stalled: HashSet::new(),
            held: Vec::new(),
            slowed: HashMap::new(),
            slow_queue: VecDeque::new(),
            slow_draining: false,
            waker: None,
            idle_waiters: Vec::new(),
            closed: false,
            error: None,
            on_sealed: None,
            readers: HashMap::new(),
            pace: None,
        };
        // replay every frame of every segment, in file order, cutting a torn tail
        let last = generations.last().copied();
        for generation in &generations {
            let path = dir.join(segment_name(*generation));
            let bytes = read_whole(&path).await?;
            let (frames, whole) = frame::decode_all(&bytes);
            inner.segments.insert(
                *generation,
                SegmentView {
                    generation: *generation,
                    sealed: Some(*generation) != last,
                    bytes: whole,
                    ..SegmentView::default()
                },
            );
            for (offset, len, decoded) in frames {
                inner.replay(
                    decoded,
                    Loc {
                        generation: *generation,
                        offset,
                        len,
                    },
                );
            }
            if whole < bytes.len() as u64 {
                // zeros past the last frame are a prepared segment's unused blocks, not a write
                // that tore ([F138](../../../../docs/src/features/wal-segments-written-ahead.md))
                // truncation cannot happen: `whole` is at most the file's length
                #[allow(clippy::cast_possible_truncation)]
                let zeros = bytes[whole as usize..].iter().all(|byte| *byte == 0);
                if zeros {
                    event!(
                        Level::DEBUG,
                        msg = "cutting a prepared wal segment's unused blocks",
                        generation,
                        from = whole,
                        length = bytes.len()
                    );
                } else {
                    event!(
                        Level::WARN,
                        msg = "truncating a torn tail off a wal segment",
                        generation,
                        torn_from = whole,
                        length = bytes.len()
                    );
                }
                let file = open_segment(&path).await?;
                file.truncate(whole).await.map_err(io)?;
                file.fdatasync().await.map_err(io)?;
                file.close().await.map_err(io)?;
            }
            if Some(*generation) == last {
                inner.generation = *generation;
                inner.next_offset = whole;
                inner.durable = (*generation, whole);
            }
        }
        if generations.is_empty() {
            inner.segments.insert(
                1,
                SegmentView {
                    generation: 1,
                    ..SegmentView::default()
                },
            );
        }
        let inner = Rc::new(RefCell::new(inner));
        // the writer, which lives until the store closes
        glommio::spawn_local(writer(inner.clone())).detach();
        Ok(ShardWal { inner })
    }

    /// The directory the segments are in
    #[must_use]
    pub fn dir(&self) -> PathBuf {
        self.inner.borrow().dir.clone()
    }

    /// The generation appends currently go to
    #[must_use]
    pub fn active_generation(&self) -> u64 {
        self.inner.borrow().generation
    }

    /// Hear about every sealed segment, by generation
    ///
    /// # Arguments
    ///
    /// * `hook` - Called on the writer's task once the old file is synced and closed
    pub fn on_sealed(&self, hook: Rc<dyn Fn(u64)>) {
        self.inner.borrow_mut().on_sealed = Some(hook);
    }

    /// The segment an entry's frame lies in, if the index knows the entry
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `index` - The entry's index
    #[must_use]
    pub fn generation_of(&self, group: GroupId, index: u64) -> Option<u64> {
        self.inner
            .borrow()
            .groups
            .get(&group)
            .and_then(|log| log.index.get(&index))
            .map(|slot| slot.loc.generation)
    }

    /// The bytes every group's index of its retained entries holds, estimated
    ///
    /// An entry costs its key and slot in a B-tree node, which is about two thirds full, so the
    /// estimate is half as much again as the pairs. Nothing else counts it, and on a loaded lab node
    /// a heap profile found 0.54 GiB of it
    /// ([#196](../../../../docs/src/appendix/known-issues.md#196-the-eviction-budget-undercounts-what-a-node-holds)).
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        let entry = std::mem::size_of::<(u64, Slot)>();
        let entries: usize = self
            .inner
            .borrow()
            .groups
            .values()
            .map(|log| log.index.len())
            .sum();
        entries.saturating_mul(entry) / 2 * 3
    }

    /// Every segment, in generation order
    #[must_use]
    pub fn segments(&self) -> Vec<SegmentView> {
        self.inner.borrow().segments.values().cloned().collect()
    }

    /// How many segments there are, none of them copied
    ///
    /// What `segments().len()` gives, for a report that wants only the count
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.inner.borrow().segments.len()
    }

    /// Forget a group's log whole: a marker frame, then its state and every segment's memory of it
    ///
    /// A retired copy's log is dead history: its frames stay in the sealed segments until they
    /// are reclaimed with everything else in them, are never handed to a compactor again, and
    /// a replay past the marker rebuilds nothing from them, so a copy of the same group added
    /// to this shard later starts with no log, no vote and no committed position of its own
    /// ([F45](../../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    ///
    /// # Errors
    ///
    /// Fails if the marker could not be staged.
    pub fn forget(&self, group: GroupId) -> io::Result<()> {
        let frame = frame::encode_marker(frame::FrameKind::Forget, group, None)?;
        self.stage(&frame, group, None)?;
        self.inner.borrow_mut().forget_group(group);
        Ok(())
    }

    /// Note that the loop handed a segment to the compactors
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    pub fn mark_handed(&self, generation: u64) {
        if let Some(segment) = self.inner.borrow_mut().segments.get_mut(&generation) {
            segment.handed = true;
        }
    }

    /// The oldest segment not yet handed to the compactors, sealed or not, and only it copied
    ///
    /// What a hand-off judges next, without copying every segment's view to reach it
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    #[must_use]
    pub fn next_unhanded(&self) -> Option<SegmentView> {
        // segments are kept by generation, so the first unhanded one is the oldest
        self.inner
            .borrow()
            .segments
            .values()
            .find(|segment| !segment.handed)
            .cloned()
    }

    /// A group's last entry in a segment, as the index stands now
    ///
    /// None for a segment gone or one that holds none of the group's frames, a forgotten
    /// group's among them, since forgetting a group takes it from every segment.
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `group` - The group
    #[must_use]
    pub fn segment_last(&self, generation: u64, group: GroupId) -> Option<WalLogId> {
        // one lookup of the segment and one of the group
        self.inner
            .borrow()
            .segments
            .get(&generation)
            .and_then(|segment| segment.last.get(&group))
            .cloned()
    }

    /// The command frames of some groups that lie in a segment, in index order per group
    ///
    /// Only the frames above each group's checkpoint: a frame at or below it is one the
    /// archives already hold the effect of, and merging it again would put an older write over
    /// a newer one once the partition is read back from disk
    /// ([Resolved #104](../../../../docs/src/appendix/resolved/segments-recompacted-after-restart.md)).
    /// Each group's walk ends at its last entry in the segment, so no later segment's entries are
    /// walked ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `groups` - The groups, each with the index its archives are complete to
    #[must_use]
    pub fn frames_in(&self, generation: u64, groups: &[(GroupId, u64)]) -> Vec<FrameRef> {
        let mut frames = Vec::new();
        for (group, since) in groups {
            // a group the segment holds none of has nothing in it
            let Some(last) = self.segment_last(generation, *group) else {
                continue;
            };
            // the whole of the group's walk, in one step
            let mut budget = usize::MAX;
            let _ = self.frames_step(generation, *group, *since, last.index, &mut budget, &mut frames);
        }
        frames
    }

    /// One step of a group's walk through a segment's command frames, in index order
    ///
    /// Walks the group's index after `after` through `through`, charging the budget one for each
    /// entry it visits whatever segment the entry lies in, and pushes each of `generation`'s that
    /// carries a command. A hand-off takes a segment's frames in steps so no step holds the shard's
    /// loop long; each step resumes where the last stopped
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    ///
    /// Returns the index the next step resumes after when the budget ran out first, or none once
    /// the group is walked through.
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `group` - The group
    /// * `after` - The index the walk resumes after: the group's checkpoint, or where the last step stopped
    /// * `through` - The last index walked, the group's last entry in the segment
    /// * `budget` - How many more entries this step may visit, spent as it goes
    /// * `out` - Where the frames found are pushed
    pub fn frames_step(
        &self,
        generation: u64,
        group: GroupId,
        after: u64,
        through: u64,
        budget: &mut usize,
        out: &mut Vec<FrameRef>,
    ) -> Option<u64> {
        let inner = self.inner.borrow();
        // a group with no log has nothing left in any segment
        let log = inner.groups.get(&group)?;
        // nothing past the walk's end
        if after >= through {
            return None;
        }
        // the last entry this step visited, which the next resumes after
        let mut visited = after;
        for (index, slot) in log.index.range((Bound::Excluded(after), Bound::Included(through))) {
            // the budget spent: the next step resumes after the last entry visited
            if *budget == 0 {
                return Some(visited);
            }
            *budget -= 1;
            visited = *index;
            // a blank or a membership entry has nothing for an archive
            if slot.command && slot.loc.generation == generation {
                out.push(FrameRef {
                    group,
                    index: *index,
                    offset: slot.loc.offset,
                    len: slot.loc.len,
                });
            }
        }
        None
    }

    /// Keep one applied entry's frame from ever reaching an archive
    ///
    /// For a stripe commit its group refused for its placement claim: the apply wrote nothing,
    /// and a compactor that merged the frame would judge only its row's condition and fold a row
    /// the group never committed ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    /// The mark lives in the index alone, so a replay at open indexes the frame as a command
    /// again; the group's replay applies it again before any segment holding it is handed on,
    /// and the refusal marks it again.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `index` - The entry's log index
    pub fn exclude(&self, group: GroupId, index: u64) {
        let mut inner = self.inner.borrow_mut();
        if let Some(slot) = inner
            .groups
            .get_mut(&group)
            .and_then(|log| log.index.get_mut(&index))
        {
            slot.command = false;
        }
    }

    /// The path of a segment
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    #[must_use]
    pub fn segment_path(&self, generation: u64) -> PathBuf {
        self.inner.borrow().dir.join(segment_name(generation))
    }

    /// Delete a sealed segment, forgetting it
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    ///
    /// # Errors
    ///
    /// Fails if the file cannot be removed.
    pub async fn delete_segment(&self, generation: u64) -> io::Result<()> {
        let (path, reader) = {
            let mut inner = self.inner.borrow_mut();
            if inner
                .segments
                .get(&generation)
                .is_none_or(|segment| !segment.sealed)
            {
                return Ok(());
            }
            inner.segments.remove(&generation);
            (
                inner.dir.join(segment_name(generation)),
                inner.readers.remove(&generation),
            )
        };
        if let Some(reader) = reader {
            let _ = reader.close().await;
        }
        glommio::io::remove(&path).await.map_err(io)
    }

    /// Force the next append into a new segment, for a test
    pub fn rotate(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.rotate();
        // the markers carried into the new generation are a batch in it, which is what makes
        // the writer seal the old one; a store with no groups yet gets an empty batch for it
        if inner.open.is_none() {
            let generation = inner.generation;
            inner.queued.push_back(Batch::new(generation, 0));
        } else {
            inner.close_open();
        }
        if let Some(waker) = inner.waker.take() {
            waker.wake();
        }
    }

    /// Hold back a group's flush completions, for a test of a slow follower
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn stall(&self, group: GroupId) {
        self.inner.borrow_mut().stalled.insert(group);
    }

    /// Release a group's held completions
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn release(&self, group: GroupId) {
        let held = {
            let mut inner = self.inner.borrow_mut();
            inner.stalled.remove(&group);
            let (release, keep): (Vec<_>, Vec<_>) =
                inner.held.drain(..).partition(|(held, _)| *held == group);
            inner.held = keep;
            release
        };
        for (_, callback) in held {
            callback.io_completed(Ok(()));
        }
    }

    /// Release a group's flush completions one at a time, each this long after the last
    ///
    /// Zero lifts it: what is queued is released at once, in order, by the task already
    /// draining it.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `delay` - How long each completion waits for its turn
    pub fn slow(&self, group: GroupId, delay: Duration) {
        let mut inner = self.inner.borrow_mut();
        if delay.is_zero() {
            inner.slowed.remove(&group);
        } else {
            inner.slowed.insert(group, delay);
        }
    }

    /// How many completions are held back
    #[must_use]
    pub fn held(&self) -> usize {
        self.inner.borrow().held.len()
    }

    /// Set the most the writer waits after a sync before it takes the next batch
    ///
    /// Zero takes the next batch at once, which is the default
    /// ([O61](../../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
    /// The writer waits no longer than its last batch took to write and sync, so the delay groups
    /// appends on a slow device and costs a fast one no more than a sync
    /// ([F98](../../../../docs/src/features/commit-delay-bounded-by-the-sync.md)).
    ///
    /// # Arguments
    ///
    /// * `delay` - The most the writer waits
    pub fn set_commit_delay(&self, delay: Duration) {
        self.inner.borrow_mut().commit_delay = delay;
    }

    /// Count every batch's write and sync as Standard I/O on the device the segments are on, in this
    /// shard's slot, so a scan's Bulk reads of it give way to the WAL
    /// ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `pace` - The pace of the device the segments are on
    /// * `slot` - This shard's slot, its id on this node
    pub fn set_pace(&self, pace: Arc<TablePace>, slot: usize) {
        self.inner.borrow_mut().pace = Some((pace, slot));
    }

    /// Choose how segments are written and made durable, before the first append
    ///
    /// A segment recovered with frames in it was written through the page cache, or was cut to its
    /// frames, and may end in a torn tail, so a direct mode moves appends to a new generation,
    /// which is prepared before its first batch; the recovered one is sealed as it stands when the
    /// writer reaches that batch ([F138](../../../../docs/src/features/wal-segments-written-ahead.md)).
    ///
    /// # Arguments
    ///
    /// * `mode` - The mode
    ///
    /// # Errors
    ///
    /// When the mode is shared and the WAL's filesystem may not overwrite in place
    /// ([`flush::check_filesystem`]); the mode is left as it was.
    pub fn set_mode(&self, mode: WalMode) -> io::Result<()> {
        // a shared flush covers only writes that overwrote their blocks in place
        if mode == WalMode::Shared {
            let dir = self.inner.borrow().dir.clone();
            flush::check_filesystem(&dir)?;
        }
        let mut inner = self.inner.borrow_mut();
        inner.mode = mode;
        // a recovered segment is never appended to directly
        if mode != WalMode::Buffered && inner.next_offset > 0 {
            inner.rotate();
        }
        Ok(())
    }

    /// How segments are written and made durable
    #[must_use]
    pub fn mode(&self) -> WalMode {
        self.inner.borrow().mode
    }

    /// Hold each sync this much longer than the device takes, standing a slow device in for a test
    ///
    /// # Arguments
    ///
    /// * `hold` - How long each sync is held past its own
    #[cfg(test)]
    pub fn set_sync_hold(&self, hold: Duration) {
        self.inner.borrow_mut().sync_hold = hold;
    }

    /// Why a write or sync of this WAL failed, if one has
    ///
    /// Once one has, nothing more is taken, and the state past the durable watermark is not
    /// known: a failed `fdatasync` in particular says nothing about which pages reached the
    /// device. The shard stops on it, and a restart recovers from what the segments hold
    /// ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)).
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        self.inner.borrow().error.clone()
    }

    /// How many batches have been written and synced since the WAL was opened
    #[must_use]
    pub fn synced_batches(&self) -> u64 {
        self.inner.borrow().synced_batches
    }

    /// How many bytes the synced batches held
    #[must_use]
    pub fn synced_bytes(&self) -> u64 {
        self.inner.borrow().synced_bytes
    }

    /// How many appends the synced batches carried
    #[must_use]
    pub fn synced_appends(&self) -> u64 {
        self.inner.borrow().synced_appends
    }

    /// Microseconds spent writing and syncing the synced batches
    #[must_use]
    pub fn sync_micros(&self) -> u64 {
        self.inner.borrow().sync_micros
    }

    /// How many synced batches fell in each size bucket ([`SYNC_SIZE_BOUNDS`])
    #[must_use]
    pub fn sync_sizes(&self) -> [u64; SYNC_SIZE_BUCKETS] {
        self.inner.borrow().sync_sizes
    }

    /// Wait until every queued batch is durable
    pub async fn flush(&self) -> io::Result<()> {
        let rx = {
            let mut inner = self.inner.borrow_mut();
            inner.close_open();
            if inner.queued.is_empty() && !inner.writing {
                return match &inner.error {
                    Some(error) => Err(io::Error::other(error.clone())),
                    None => Ok(()),
                };
            }
            let (tx, rx) = oneshot::channel();
            inner.idle_waiters.push(tx);
            rx
        };
        let _ = rx.await;
        match &self.inner.borrow().error {
            Some(error) => Err(io::Error::other(error.clone())),
            None => Ok(()),
        }
    }

    /// Close the store: flush what is queued and stop the writer
    pub async fn close(&self) -> io::Result<()> {
        let outcome = self.flush().await;
        {
            let mut inner = self.inner.borrow_mut();
            inner.closed = true;
            if let Some(waker) = inner.waker.take() {
                waker.wake();
            }
        }
        outcome
    }

    /// A store for one group over this WAL
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// The last log id this WAL holds for a group, from its index or from what was purged
    ///
    /// None is a group the WAL has no frame of at all - not an entry, not a purge, not a
    /// vote's log - which for a group whose checkpoint names an applied index is a log that
    /// was lost ([Resolved #99](../../../../docs/src/appendix/resolved/durable-log-reversion.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn last_log_id_of(&self, group: GroupId) -> Option<WalLogId> {
        self.inner
            .borrow()
            .groups
            .get(&group)
            .and_then(GroupLog::last_log_id)
    }

    #[must_use]
    pub fn store(&self, group: GroupId) -> GroupStore {
        GroupStore {
            backend: Backend::Shared(self.clone()),
            group,
            batch_bytes: DEFAULT_APPEND_BATCH_BYTES,
        }
    }

    /// Every group this WAL holds a log, a vote or a marker for
    ///
    /// What a rehome moves out of a vanishing executor's WAL
    /// ([F47](../../../../docs/src/features/local-rehome.md)).
    #[must_use]
    pub fn groups(&self) -> Vec<GroupId> {
        let mut groups: Vec<GroupId> = self.inner.borrow().groups.keys().copied().collect();
        groups.sort_unstable();
        groups
    }

    /// The last vote a group granted, for a test
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn vote_of(&self, group: GroupId) -> Option<Vote> {
        self.inner
            .borrow()
            .groups
            .get(&group)
            .and_then(|log| log.vote.clone())
    }

    /// How many bytes of frames a group's log holds past its purge point
    ///
    /// What a new copy fed from the log would be sent, near enough: the frames' lengths, prefixes
    /// included ([Resolved #170](../../../../docs/src/appendix/resolved/uncached-log-reads.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn log_bytes(&self, group: GroupId) -> u64 {
        self.inner.borrow().groups.get(&group).map_or(0, |log| {
            // the index holds only what is past the purge point
            log.index
                .values()
                .map(|slot| u64::from(slot.loc.len))
                .sum()
        })
    }

    /// The indexes a group's log holds, for a test
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn indexes_of(&self, group: GroupId) -> Vec<u64> {
        self.inner
            .borrow()
            .groups
            .get(&group)
            .map(|log| log.index.keys().copied().collect())
            .unwrap_or_default()
    }

    /// The first run of indexes missing from a group's log, if its log has a hole
    ///
    /// A log runs without a gap from past its purge point, or from its first entry when nothing
    /// was purged, to its last entry. A hole is what a lost or deleted segment leaves behind,
    /// and a replay over one skips its entries in silence: openraft checks only the ends of each
    /// chunk it reads ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn hole_of(&self, group: GroupId) -> Option<(u64, u64)> {
        let inner = self.inner.borrow();
        let log = inner.groups.get(&group)?;
        // the index the log should start at: just past its purge point, or its first entry
        let mut expected = match &log.purged {
            Some(purged) => purged.index + 1,
            None => *log.index.keys().next()?,
        };
        // the first index past the last one expected that the index does not hold
        for index in log.index.keys() {
            if *index > expected {
                return Some((expected, index - 1));
            }
            expected = expected.max(index + 1);
        }
        None
    }

    /// Purge a group's log through a log id, staged into the open batch
    ///
    /// The purge is durable once the batch holding its marker is, and nothing is deleted behind
    /// it before then ([Resolved #151](../../../../docs/src/appendix/resolved/purge-ahead-of-its-marker.md)).
    /// A purge never moves the boundary backwards.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `log_id` - The last log id purged
    ///
    /// # Errors
    ///
    /// Fails if the marker could not be staged.
    pub fn stage_purge(&self, group: GroupId, log_id: WalLogId) -> io::Result<()> {
        // a purge never moves the boundary backwards
        let purged = {
            let inner = self.inner.borrow();
            match inner.groups.get(&group).and_then(|log| log.purged.clone()) {
                Some(existing) if existing.index >= log_id.index => existing,
                _ => log_id,
            }
        };
        let frame = frame::encode_marker(frame::FrameKind::Purged, group, Some(&purged))?;
        let loc = self.stage(&frame, group, None)?;
        let mut inner = self.inner.borrow_mut();
        let index = purged.index;
        // durable once the batch holding this marker is: until then nothing may be deleted
        // behind it (Resolved #151)
        inner
            .group(group)
            .purge_pending
            .push((loc.generation, loc.offset + u64::from(loc.len), index));
        inner.group(group).purged = Some(purged);
        inner.purge_index(group, index);
        Ok(())
    }

    /// Record a vote a group granted before its log was forgotten, staged into the open batch
    ///
    /// A copy whose log is forgotten keeps the term it voted in, so it cannot vote twice in one
    /// term ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
    /// Durable with the batch, which the next vote this copy grants waits for.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `vote` - The vote
    ///
    /// # Errors
    ///
    /// Fails if the frame could not be staged.
    pub fn restore_vote(&self, group: GroupId, vote: &Vote) -> io::Result<()> {
        let frame = frame::encode_vote(group, vote)?;
        self.stage(&frame, group, None)?;
        self.inner.borrow_mut().group(group).vote = Some(vote.clone());
        Ok(())
    }

    /// Put a frame into the open batch and wake the writer
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame
    /// * `callback` - A flush callback to complete once the frame is durable, if any
    fn stage(
        &self,
        frame: &[u8],
        group: GroupId,
        callback: Option<IOFlushed<DataConfig>>,
    ) -> io::Result<Loc> {
        let mut inner = self.inner.borrow_mut();
        if let Some(error) = &inner.error {
            return Err(io::Error::other(error.clone()));
        }
        if inner.closed {
            return Err(io::Error::other("the wal is closed"));
        }
        let loc = inner.put(frame);
        if let Some(callback) = callback {
            inner
                .open
                .as_mut()
                .expect("put opened a batch")
                .callbacks
                .push((group, callback));
        }
        if let Some(waker) = inner.waker.take() {
            waker.wake();
        }
        Ok(loc)
    }

    /// Put a frame into the open batch and wait until it is durable
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame
    async fn stage_and_wait(&self, frame: &[u8], group: GroupId) -> io::Result<Loc> {
        let (tx, rx) = oneshot::channel();
        let loc = {
            let loc = self.stage(frame, group, None)?;
            let mut inner = self.inner.borrow_mut();
            inner
                .open
                .as_mut()
                .expect("stage opened a batch")
                .waiters
                .push(tx);
            inner.close_open();
            loc
        };
        match rx.await {
            Ok(outcome) => outcome.map(|()| loc),
            Err(_) => Err(io::Error::other("the wal writer went away")),
        }
    }

    /// Read the entries of several frames in one segment with as few reads as the span allows
    ///
    /// A run of one group's frames lies in its segment in append order, interleaved with the
    /// other groups', so one read from the first frame's start to the last frame's end holds all
    /// of them. A lagging member is fed hundreds of entries a call, and one read each waited a
    /// reactor turn apiece on a busy shard: ten entries a second in the experiment, and a move's
    /// catch-up that never finished on the lab
    /// ([Resolved #170](../../../docs/src/appendix/resolved/uncached-log-reads.md)). A span is
    /// capped at [`MAX_READ_SPAN`], so the frames of another group between two of ours cost a
    /// bounded read, never a segment's worth.
    ///
    /// # Arguments
    ///
    /// * `locs` - Where the frames lie, all in one generation, in ascending offset order
    async fn read_entries(&self, locs: &[Loc]) -> io::Result<Vec<Entry>> {
        let mut entries = Vec::with_capacity(locs.len());
        let mut at = 0;
        while at < locs.len() {
            // extend the span over every following frame it can take under the cap
            let start = locs[at].offset;
            let mut end = at + 1;
            while end < locs.len()
                && locs[end].offset + u64::from(locs[end].len) - start <= MAX_READ_SPAN
            {
                end += 1;
            }
            let last = locs[end - 1];
            let span = last.offset + u64::from(last.len) - start;
            // one read for the whole span, on the segment's reader
            let bytes = self.read_bytes(locs[at].generation, start, span as usize).await?;
            // and every frame of the run decoded out of it
            for loc in &locs[at..end] {
                let offset = (loc.offset - start) as usize;
                match frame::decode_at(&bytes, offset) {
                    Some((frame::Frame::Entry { entry, .. }, _)) => entries.push(entry),
                    _ => {
                        return Err(io::Error::other(format!(
                            "the frame at {}:{} is not a whole entry",
                            loc.generation, loc.offset
                        )))
                    }
                }
            }
            at = end;
        }
        Ok(entries)
    }

    /// Read a range of bytes from a segment, on the segment's cached reader
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `offset` - Where the range begins
    /// * `len` - How many bytes it holds
    async fn read_bytes(
        &self,
        generation: u64,
        offset: u64,
        len: usize,
    ) -> io::Result<glommio::io::ReadResult> {
        // take a reader on the segment, or open one
        let taken = self.inner.borrow_mut().readers.remove(&generation);
        let path = self.segment_path(generation);
        let reader = match taken {
            Some(reader) => reader,
            None => BufferedFile::open(&path).await.map_err(io)?,
        };
        let read = reader.read_at(offset, len).await.map_err(io);
        // hand the reader back for the next read of this segment
        self.inner.borrow_mut().readers.insert(generation, reader);
        read
    }

    /// Read a frame's entry from its segment
    ///
    /// # Arguments
    ///
    /// * `loc` - Where the frame lies
    async fn read_entry(&self, loc: Loc) -> io::Result<Entry> {
        // the frame's bytes alone
        let bytes = self
            .read_bytes(loc.generation, loc.offset, loc.len as usize)
            .await?;
        match frame::decode_at(&bytes, 0) {
            Some((frame::Frame::Entry { entry, .. }, _)) => Ok(entry),
            _ => Err(io::Error::other(format!(
                "the frame at {}:{} is not a whole entry",
                loc.generation, loc.offset
            ))),
        }
    }
}

/// Which log a group store writes to
#[derive(Clone)]
enum Backend {
    /// The shard's shared file
    Shared(ShardWal),
    /// A volatile log in memory, for an ephemeral table's group
    Memory(MemoryWal),
}

/// One group's log store: openraft's log storage over the shard's WAL, or over memory
///
/// Cloneable, and every clone is the same log: openraft asks for a reader and a store and
/// drives them from different tasks, and on one thread an `Rc` is the whole of what that needs.
#[derive(Clone)]
pub struct GroupStore {
    /// Where the log lives
    backend: Backend,
    /// The group
    group: GroupId,
    /// The most bytes of entries one append to a member carries
    ///
    /// openraft bounds a batch only in entries, so this is where it is bounded in bytes
    /// ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
    batch_bytes: usize,
}

impl GroupStore {
    /// The group this store is for
    #[must_use]
    pub fn group(&self) -> GroupId {
        self.group
    }

    /// Bound the bytes of entries one append to a member carries
    ///
    /// # Arguments
    ///
    /// * `bytes` - The most bytes of log frames a batch may hold; a batch still carries one
    ///   entry when that entry alone is larger
    #[must_use]
    pub fn batch_bytes(mut self, bytes: usize) -> Self {
        self.batch_bytes = bytes;
        self
    }

    /// Where a batch of this group's entries from an index ends, if it is to fit the bound
    ///
    /// The index one past the longest run from `start` whose frames weigh no more than the
    /// store's bound, and never fewer than one entry. A shared log weighs each entry by the
    /// frame its slot records, which is never less than the entry weighs in an append
    /// ([`frame::frame_len`]).
    ///
    /// # Arguments
    ///
    /// * `start` - The first index of the batch
    /// * `end` - The index one past the most the batch may hold
    fn batch_end(&self, start: u64, end: u64) -> u64 {
        match &self.backend {
            Backend::Memory(memory) => memory.batch_end(self.group, start, end, self.batch_bytes),
            Backend::Shared(wal) => {
                let inner = wal.inner.borrow();
                let Some(log) = inner.groups.get(&self.group) else {
                    return end;
                };
                // weigh the slots in order until the next would pass the bound
                let mut weight = 0usize;
                let mut stop = start;
                for (index, slot) in log.index.range(start..end) {
                    let frame = slot.loc.len as usize;
                    if stop > start && weight + frame > self.batch_bytes {
                        break;
                    }
                    weight += frame;
                    stop = index + 1;
                }
                // a range the index does not hold is left whole, for the read to report
                if stop == start {
                    end
                } else {
                    stop
                }
            }
        }
    }

    /// Whether this store keeps nothing across a restart
    #[must_use]
    pub fn is_volatile(&self) -> bool {
        matches!(self.backend, Backend::Memory(_))
    }

    /// The index this group's log is durably purged through: what a segment may be deleted behind
    ///
    /// A purge moves [`Self::purged_index`] when its marker is staged, and this only once the
    /// batch holding the marker is synced. A segment deleted behind a staged purge that a crash
    /// lost left the restart's log with a hole after its purge point, and the group could not be
    /// built again ([Resolved #151](../../../../docs/src/appendix/resolved/purge-ahead-of-its-marker.md)).
    #[must_use]
    pub fn durable_purged_index(&self) -> Option<u64> {
        match &self.backend {
            // the durable marker, never the staged one: what a segment may be deleted behind
            Backend::Shared(wal) => wal
                .inner
                .borrow()
                .groups
                .get(&self.group)
                .and_then(|log| log.purged_durable),
            // a volatile log keeps nothing on disk, so what it purged is all there is
            Backend::Memory(memory) => memory
                .log_state(self.group)
                .last_purged_log_id
                .map(|log_id| log_id.index),
        }
    }

    /// The index this group's log is purged through, as staged
    #[must_use]
    pub fn purged_index(&self) -> Option<u64> {
        match &self.backend {
            Backend::Shared(wal) => wal
                .inner
                .borrow()
                .groups
                .get(&self.group)
                .and_then(|log| log.purged.as_ref().map(|log_id| log_id.index)),
            Backend::Memory(memory) => memory
                .log_state(self.group)
                .last_purged_log_id
                .map(|log_id| log_id.index),
        }
    }

    /// How many bytes of entries this group holds, for admission against a volatile bound
    #[must_use]
    pub fn bytes(&self) -> usize {
        match &self.backend {
            Backend::Shared(_) => 0,
            Backend::Memory(memory) => memory.bytes(),
        }
    }
}

/// A reader over a group's log, which is the store itself
pub type GroupLogReader = GroupStore;

/// The most bytes of entries one append to a member carries, unless a configuration says
///
/// `cluster.replication.append_batch_bytes`'s default
/// ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
pub const DEFAULT_APPEND_BATCH_BYTES: usize = 8 * 1024 * 1024;

impl RaftLogReader<DataConfig> for GroupStore {
    /// The entries in a range of indexes
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        // the range as the maps take it
        let start = match range.start_bound() {
            Bound::Included(start) => *start,
            Bound::Excluded(start) => start.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(end) => Some(*end),
            Bound::Excluded(end) => end.checked_sub(1),
            Bound::Unbounded => None,
        };
        // an empty or inverted range names nothing
        if end.is_some_and(|end| end < start) {
            return Ok(Vec::new());
        }
        match &self.backend {
            Backend::Memory(memory) => Ok(memory.entries(self.group, start, end)),
            Backend::Shared(wal) => {
                // every index in range, from the cache where it is there
                let (indexes, cached): (Vec<(u64, Loc)>, HashMap<u64, Entry>) = {
                    let inner = wal.inner.borrow();
                    let Some(log) = inner.groups.get(&self.group) else {
                        return Ok(Vec::new());
                    };
                    let upper = match end {
                        Some(end) => Bound::Included(end),
                        None => Bound::Unbounded,
                    };
                    let indexes = log
                        .index
                        .range((Bound::Included(start), upper))
                        .map(|(index, slot)| (*index, slot.loc))
                        .collect::<Vec<_>>();
                    // a gap inside the range is a lost entry, never one to skip: openraft
                    // checks only a read's ends, and a replay over a hole applied the entries
                    // around it and not the ones in it
                    // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
                    if let Some(pair) = indexes.windows(2).find(|pair| pair[1].0 != pair[0].0 + 1) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "the log of group {} has no entries from {} to {}",
                                self.group,
                                pair[0].0 + 1,
                                pair[1].0 - 1
                            ),
                        ));
                    }
                    let cached = indexes
                        .iter()
                        .filter_map(|(index, _)| {
                            log.cache.get(index).map(|entry| (*index, entry.clone()))
                        })
                        .collect();
                    (indexes, cached)
                };
                let mut entries = Vec::with_capacity(indexes.len());
                // the uncached frames of one segment in a row, read together
                let mut run: Vec<Loc> = Vec::new();
                for (index, loc) in indexes {
                    // a frame in another segment, or a cached entry, ends the run
                    let cached_entry = cached.get(&index);
                    if run
                        .last()
                        .is_some_and(|last| cached_entry.is_some() || last.generation != loc.generation)
                    {
                        entries.extend(wal.read_entries(&run).await?);
                        run.clear();
                    }
                    match cached_entry {
                        Some(entry) => entries.push(entry.clone()),
                        None => run.push(loc),
                    }
                }
                // and the last run
                if !run.is_empty() {
                    entries.extend(wal.read_entries(&run).await?);
                }
                Ok(entries)
            }
        }
    }

    /// The entries of a batch to send a member, bounded in bytes as well as in entries
    ///
    /// openraft asks for `[start, end)` with `end` at most `max_payload_entries` past `start`,
    /// whatever the entries weigh, and a request past the link's frame bound is not sent: the
    /// member is reported unreachable and the same range is asked for again, so a member behind
    /// a run of wide rows was never fed. This returns the longest prefix of the range whose
    /// frames fit the store's bound, and always one entry, which is all openraft asks of it
    /// ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
    ///
    /// # Arguments
    ///
    /// * `start` - The first index wanted
    /// * `end` - The index one past the last wanted
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry>, io::Error> {
        // cut the range where the bound falls, then read it as any other range is read
        let stop = self.batch_end(start, end);
        self.try_get_log_entries(start..stop).await
    }

    /// The last vote granted
    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(match &self.backend {
            Backend::Memory(memory) => memory.vote(self.group),
            Backend::Shared(wal) => wal
                .inner
                .borrow()
                .groups
                .get(&self.group)
                .and_then(|log| log.vote.clone()),
        })
    }
}

impl RaftLogStorage<DataConfig> for GroupStore {
    type LogReader = GroupLogReader;

    /// Where the log begins and ends
    async fn get_log_state(&mut self) -> Result<LogState<DataConfig>, io::Error> {
        Ok(match &self.backend {
            Backend::Memory(memory) => memory.log_state(self.group),
            Backend::Shared(wal) => {
                let inner = wal.inner.borrow();
                match inner.groups.get(&self.group) {
                    Some(log) => LogState {
                        last_purged_log_id: log.purged.clone(),
                        last_log_id: log.last_log_id(),
                    },
                    None => LogState {
                        last_purged_log_id: None,
                        last_log_id: None,
                    },
                }
            }
        })
    }

    /// A reader, which shares the log
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    /// Record a vote, durably, before it is answered
    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        match &self.backend {
            Backend::Memory(memory) => {
                memory.save_vote(self.group, vote.clone());
                Ok(())
            }
            Backend::Shared(wal) => {
                let frame = frame::encode_vote(self.group, vote)?;
                wal.stage_and_wait(&frame, self.group).await?;
                wal.inner.borrow_mut().group(self.group).vote = Some(vote.clone());
                Ok(())
            }
        }
    }

    /// Record the committed log id, folded into the next batch
    async fn save_committed(&mut self, committed: Option<WalLogId>) -> Result<(), io::Error> {
        match &self.backend {
            Backend::Memory(memory) => memory.save_committed(self.group, committed),
            Backend::Shared(wal) => {
                let frame = frame::encode_marker(
                    frame::FrameKind::Committed,
                    self.group,
                    committed.as_ref(),
                )?;
                wal.stage(&frame, self.group, None)?;
                wal.inner.borrow_mut().group(self.group).committed = committed;
            }
        }
        Ok(())
    }

    /// The committed log id last recorded
    async fn read_committed(&mut self) -> Result<Option<WalLogId>, io::Error> {
        Ok(match &self.backend {
            Backend::Memory(memory) => memory.committed(self.group),
            Backend::Shared(wal) => wal
                .inner
                .borrow()
                .groups
                .get(&self.group)
                .and_then(|log| log.committed.clone()),
        })
    }

    /// Append entries into the open batch, completing the callback once they are durable
    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<DataConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        match &self.backend {
            Backend::Memory(memory) => {
                memory.append(self.group, entries);
                // memory is as durable as it will ever be, so the callback fires at once
                callback.io_completed(Ok(()));
                Ok(())
            }
            Backend::Shared(wal) => {
                // the callback rides with the last frame, so it fires once all are durable
                let mut callback_slot = Some(callback);
                // every frame into the batch, each indexed and cached as it goes
                let mut frames = Vec::with_capacity(entries.len());
                for entry in &entries {
                    frames.push(frame::encode_entry(self.group, entry)?);
                }
                let last = entries.len().saturating_sub(1);
                for (at, (entry, encoded)) in entries.into_iter().zip(frames).enumerate() {
                    let callback = (at == last).then(|| callback_slot.take()).flatten();
                    let loc = wal.stage(&encoded, self.group, callback)?;
                    let log_id = entry.log_id();
                    // a scrub or a placement command is log alone, like a blank: it reaches no archive
                    let command = matches!(&entry.payload, EntryPayload::Normal(command) if !command.is_group_command());
                    let mut inner = wal.inner.borrow_mut();
                    inner.index_entry(self.group, &log_id, command, loc);
                    inner.cache_entry(self.group, entry, encoded.len());
                }
                // an empty append is durable already
                if let Some(callback) = callback_slot.take() {
                    callback.io_completed(Ok(()));
                }
                Ok(())
            }
        }
    }

    /// Drop every entry after a log id
    async fn truncate_after(&mut self, last_log_id: Option<WalLogId>) -> Result<(), io::Error> {
        match &self.backend {
            Backend::Memory(memory) => {
                memory.truncate_after(self.group, last_log_id.map(|log_id| log_id.index));
                Ok(())
            }
            Backend::Shared(wal) => {
                let frame = frame::encode_marker(
                    frame::FrameKind::Truncate,
                    self.group,
                    last_log_id.as_ref(),
                )?;
                wal.stage_and_wait(&frame, self.group).await?;
                wal.inner
                    .borrow_mut()
                    .truncate_index(self.group, last_log_id.map(|log_id| log_id.index));
                Ok(())
            }
        }
    }

    /// Drop every entry up to and including a log id
    async fn purge(&mut self, log_id: WalLogId) -> Result<(), io::Error> {
        match &self.backend {
            Backend::Memory(memory) => {
                memory.purge(self.group, log_id);
                Ok(())
            }
            Backend::Shared(wal) => wal.stage_purge(self.group, log_id),
        }
    }
}
