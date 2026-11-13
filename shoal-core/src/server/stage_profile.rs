//! Per query stage timings for the macro benchmark
//!
//! This exists to answer where a query's latency went, not to serve queries. It is off
//! unless the `stage-profile` feature is on, and a build with it on is an attribution build
//! whose absolute latencies are not comparable to one without it — the same rule that already
//! applies to `hotpath`. See `docs/src/operations/benchmarking.md`.
//!
//! The whole design rests on one thing: [`StageStamps`] is a zero sized type when the feature
//! is off. That is what lets a stamp ride along in every response tuple without a `#[cfg]` at
//! each of the fifty places those tuples are built or destructured — the arity never changes,
//! only what one of the elements costs. Do not delete the feature-off definition without also
//! unwinding all of that plumbing.
//!
//! Call sites never touch a field. They call a marker method per stage and a setter per flag,
//! and both forms of every one of those is generated from the same list below, so the two
//! forms cannot drift apart.

use uuid::Uuid;

// The clock both peers read. It lives in the protocol crate so a client can hold a stamp without
// linking an engine, and is re-exported here so the rest of the profiler names it unchanged.
pub use shoal_proto::stamps::{Offset, Stamp};

/// The kind of query a stage record came from
///
/// This keeps the split [`crate::shared::responses::ResponseAction`] already makes, because
/// pooling the kinds makes a percentile report where the boundary between two distributions
/// landed rather than anything about either one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageOp {
    /// A row was written
    Insert,
    /// Rows were read back
    Get,
    /// A partition was asked whether it holds a row
    Exists,
    /// A row was tombstoned
    Delete,
    /// A row's fields were changed
    Update,
    /// Some other query we do not break out
    Other,
}

impl StageOp {
    /// The byte this op travels as when a peer reports what it served
    ///
    /// Zero is [`StageOp::Other`], so a peer that recorded nothing reads as unclassified.
    #[must_use]
    pub fn as_byte(self) -> u8 {
        match self {
            StageOp::Other => 0,
            StageOp::Insert => 1,
            StageOp::Get => 2,
            StageOp::Exists => 3,
            StageOp::Delete => 4,
            StageOp::Update => 5,
        }
    }

    /// The op a byte names; anything unknown is [`StageOp::Other`]
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte a peer sent
    #[must_use]
    pub fn from_byte(raw: u8) -> Self {
        match raw {
            1 => StageOp::Insert,
            2 => StageOp::Get,
            3 => StageOp::Exists,
            4 => StageOp::Delete,
            5 => StageOp::Update,
            _ => StageOp::Other,
        }
    }

    /// Get the name this op is reported under
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            StageOp::Insert => "insert",
            StageOp::Get => "get",
            StageOp::Exists => "exists",
            StageOp::Delete => "delete",
            StageOp::Update => "update",
            StageOp::Other => "other",
        }
    }
}

/// Where a query was executed relative to the shard that accepted it
///
/// The kernel picks which shard's listener a connection lands on, so a query's hop is a property
/// of the query and its connection rather than of a workload: the same arm produces records of
/// two kinds and a report that pooled them would hide the hop it exists to measure
/// ([F38](../../../docs/src/features/inter-node-transport.md)). A record carries which it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageHop {
    /// Executed on the shard that accepted the connection
    #[default]
    Same,
    /// Executed on another shard of the same node, over the kanal mesh
    LocalShard,
    /// Executed on another node, over a peer link
    RemoteNode,
}

impl StageHop {
    /// Get the name this hop is reported under
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            StageHop::Same => "same",
            StageHop::LocalShard => "local",
            StageHop::RemoteNode => "remote",
        }
    }
}

/// How the intent log a query wrote to is made durable
///
/// Under [`StageDurability::Async`] there is no fdatasync stage at all, so a report that
/// showed one would be fiction. A record carries which mode it ran under rather than letting
/// the reader assume the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageDurability {
    /// This query waited on an fdatasync covering its bytes
    Fsync,
    /// This query was acknowledged once its write landed, with no sync
    Async,
    /// This query never touched the intent log
    None,
}

impl StageDurability {
    /// The code this mode travels as when a peer reports what it served
    #[must_use]
    pub fn as_byte(self) -> u8 {
        match self {
            StageDurability::None => 0,
            StageDurability::Fsync => 1,
            StageDurability::Async => 2,
        }
    }

    /// The mode a code names; anything unknown is [`StageDurability::None`]
    ///
    /// # Arguments
    ///
    /// * `raw` - The code a peer sent
    #[must_use]
    pub fn from_byte(raw: u8) -> Self {
        match raw {
            1 => StageDurability::Fsync,
            2 => StageDurability::Async,
            _ => StageDurability::None,
        }
    }

    /// Get the name this durability mode is reported under
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            StageDurability::Fsync => "fsync",
            StageDurability::Async => "async",
            StageDurability::None => "none",
        }
    }
}

/// What a query was, and what happened to it on the way
#[derive(Debug, Clone, Copy)]
pub struct StageFlags {
    /// The kind of query this was
    pub op: StageOp,
    /// How the write behind this query was made durable
    pub durability: StageDurability,
    /// The shard that executed this query
    pub shard: u16,
    /// Where that shard was, relative to the one that accepted the connection
    pub hop: StageHop,
    /// Whether this record was made on a node that served the query for a peer
    ///
    /// The origin holds the client's half of the join, so a record made on the other node
    /// has nothing to join to and is reported as its own population, never counted twice.
    pub served_for_peer: bool,
    /// This query's position in the batch it arrived in
    ///
    /// Uninterpretable without [`StageFlags::batch_len`] beside it — position four means
    /// something very different in a batch of five than in a batch of five hundred.
    pub batch_pos: u16,
    /// How many queries were in that batch
    pub batch_len: u16,
    /// Whether this response was released by a log rotation rather than by a watermark
    ///
    /// A rotation restarts positions at zero and its durability windows go with the old file,
    /// so these records carry no durability stages and are reported as their own population
    /// rather than interpolated.
    pub rotated: bool,
    /// Whether this query had to wait on a partition being read from disk
    pub loaded_from_disk: bool,
    /// Whether this record is one shard's share of a query split across shards
    ///
    /// A split query produces one of these per shard plus one client visible record, so a
    /// report that counted them all would multiply count it.
    pub share_of_gathered: bool,
    /// Whether this query's durability window had already been evicted when it was released
    ///
    /// Counted rather than guessed at. A run with many of these needs a bigger window deque
    /// before its durability numbers mean anything.
    pub window_missing: bool,
}

impl Default for StageFlags {
    fn default() -> Self {
        StageFlags {
            op: StageOp::Other,
            durability: StageDurability::None,
            shard: 0,
            hop: StageHop::Same,
            served_for_peer: false,
            batch_pos: 0,
            batch_len: 0,
            rotated: false,
            loaded_from_disk: false,
            share_of_gathered: false,
            window_missing: false,
        }
    }
}

/// Declare a stage marker method in the form the feature asks for
///
/// A marker takes no arguments and records that its stage was reached now. Generating both
/// forms from one invocation is what keeps the profiling build and the shipping build from
/// drifting apart as stages are added.
macro_rules! stage_marker {
    ($(#[$meta:meta])* $name:ident => $field:ident) => {
        $(#[$meta])*
        #[cfg(feature = "stage-profile")]
        pub fn $name(&mut self) {
            // measure how far past our base this stage landed
            self.$field = Offset::between(self.base, Stamp::now());
        }

        $(#[$meta])*
        #[cfg(not(feature = "stage-profile"))]
        #[inline(always)]
        pub fn $name(&mut self) {}
    };
}

/// Declare a stage setter that takes the moment the stage was reached
///
/// The durability phases are intervals of the intent log rather than properties of a query,
/// so they are looked up after the fact from a stamp taken when they actually happened. A
/// marker method cannot express that, because by the time a response knows it is durable the
/// sync that made it so has already returned.
macro_rules! stage_at {
    ($(#[$meta:meta])* $name:ident => $field:ident) => {
        $(#[$meta])*
        #[cfg(feature = "stage-profile")]
        pub fn $name(&mut self, at: Stamp) {
            // measure how far past our base this stage landed
            self.$field = Offset::between(self.base, at);
        }

        $(#[$meta])*
        #[cfg(not(feature = "stage-profile"))]
        #[inline(always)]
        pub fn $name(&mut self, _at: Stamp) {}
    };
}

/// Declare a flag setter in the form the feature asks for
///
/// The same reasoning as [`stage_marker`], for the fields that carry what happened to a query
/// rather than when it happened.
macro_rules! stage_setter {
    ($(#[$meta:meta])* $name:ident($ty:ty) => $field:ident) => {
        $(#[$meta])*
        #[cfg(feature = "stage-profile")]
        pub fn $name(&mut self, value: $ty) {
            self.flags.$field = value;
        }

        $(#[$meta])*
        #[cfg(not(feature = "stage-profile"))]
        #[inline(always)]
        pub fn $name(&mut self, _value: $ty) {}
    };
}

/// When a query reached each server side stage
///
/// This holds one base [`Stamp`] and a set of `u32` offsets from it rather than a stamp per
/// stage. [`crate::server::messages::QueryMetadata`] is cloned unconditionally for every
/// query and again for every partition a query blocks on, so a dozen instants here would make
/// those clones cost more than the work hanging off them.
#[cfg(feature = "stage-profile")]
#[derive(Debug, Clone, Copy)]
pub struct StageStamps {
    /// The clock reading every offset in here is measured from
    ///
    /// Taken when this query's bundle finished being read off the socket, which is the first
    /// moment the server knows the query exists.
    pub base: Stamp,
    /// When the shard dequeued the bundle this query arrived in
    pub bundle_dequeued: Offset,
    /// When that bundle finished being deserialized
    pub decoded: Offset,
    /// When this query was handed to the shard that owns its partitions
    pub routed: Offset,
    /// When that shard dequeued it
    pub exec_dequeued: Offset,
    /// When that shard finished turning its bytes into a query it can execute
    ///
    /// The coordinator hands on the bundle's buffer rather than a deserialized query
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)), so this is where a
    /// query's own rows and filters are copied out of it. It is the per query half of what
    /// `decoded` used to hold whole, and unlike `decoded` it is not shared with the rest of
    /// the bundle.
    pub query_decoded: Offset,
    /// When the shard picked this query back up after a partition it named was read
    ///
    /// A get whose partition has to come off disk parks and is replayed once that read
    /// lands, so it is dequeued twice and only the second dequeue precedes the work that
    /// answers it. `exec_dequeued` stays on the first, because that is what `query_decode`
    /// is measured from and a query is only ever decoded once
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)). This is unset for
    /// every query that finished in a single pass, which is nearly all of them.
    pub exec_resumed: Offset,
    /// When its synchronous work finished
    ///
    /// For a get that is where the response was built. For a write that is where `commit`
    /// returned, so the write behind backpressure inside it lands in this stage rather than
    /// in a durability one.
    pub exec_done: Offset,
    /// When the write carrying this query was handed to io_uring
    ///
    /// The gap between this and `exec_done` is time the query spent sitting in the DMA
    /// staging buffer, unsubmitted, which nothing before this measured.
    pub write_submitted: Offset,
    /// When that write landed
    pub write_completed: Offset,
    /// When the fdatasync covering this query claimed its slot
    pub sync_issued: Offset,
    /// When that fdatasync returned
    pub sync_completed: Offset,
    /// When this query's response was released back to the shard
    pub released: Offset,
    /// When the response finished being serialized
    pub replied: Offset,
    /// When it was queued to the client relay
    pub queued_to_client: Offset,
    /// When its last byte was handed to the socket
    pub socket_written: Offset,
    /// The intent log offset this query becomes durable at
    ///
    /// This is what matches a parked response back to the write that carried it, since the
    /// durability phases are intervals of the log rather than properties of a query.
    pub commit_pos: u64,
    /// This query's index within the stream it arrived in
    ///
    /// Half of the key a record is joined on. It rides here rather than beside the response
    /// in the reply channel so that a build with the feature off does not pay eight bytes per
    /// response for something only the profile ever reads.
    pub index: usize,
    /// Nanoseconds this read spent obtaining its barriers, saturated at four seconds
    ///
    /// A wait rather than an offset: it sits inside `exec_queue` on the record, and is
    /// carried separately so a strong read's barrier can be told apart from a queue
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    pub barrier_wait: u32,
    /// Nanoseconds this read spent waiting for its replica to apply through a barrier or past
    /// a token, saturated the same way
    pub apply_wait: u32,
    /// What this query was, and what happened to it on the way
    pub flags: StageFlags,
}

/// When a query reached each server side stage
///
/// This is the form the stamps take when the `stage-profile` feature is off: a zero sized
/// type whose every method is a no-op. Carrying it through the response tuples costs nothing
/// at runtime, which is what makes the plumbing acceptable in a build nobody is profiling.
#[cfg(not(feature = "stage-profile"))]
#[derive(Debug, Clone, Copy, Default)]
pub struct StageStamps;

// carrying a stamp through every response tuple is only free if the feature-off form really
// is free, so this is checked rather than assumed
#[cfg(not(feature = "stage-profile"))]
const _: () = assert!(
    std::mem::size_of::<StageStamps>() == 0,
    "StageStamps must be zero sized when the stage-profile feature is off"
);

impl StageStamps {
    /// Start a new set of stamps from the moment a bundle finished being read
    ///
    /// # Arguments
    ///
    /// * `base` - The stamp every offset in these is measured from
    #[cfg(feature = "stage-profile")]
    #[must_use]
    pub fn new(base: Stamp) -> Self {
        StageStamps {
            base,
            bundle_dequeued: Offset::UNSET,
            decoded: Offset::UNSET,
            routed: Offset::UNSET,
            exec_dequeued: Offset::UNSET,
            query_decoded: Offset::UNSET,
            exec_resumed: Offset::UNSET,
            exec_done: Offset::UNSET,
            write_submitted: Offset::UNSET,
            write_completed: Offset::UNSET,
            sync_issued: Offset::UNSET,
            sync_completed: Offset::UNSET,
            released: Offset::UNSET,
            index: 0,
            replied: Offset::UNSET,
            queued_to_client: Offset::UNSET,
            socket_written: Offset::UNSET,
            commit_pos: 0,
            barrier_wait: 0,
            apply_wait: 0,
            flags: StageFlags::default(),
        }
    }

    /// Record what a strong or session read waited on before it ran
    ///
    /// # Arguments
    ///
    /// * `barrier_ns` - Nanoseconds spent obtaining barriers
    /// * `apply_ns` - Nanoseconds spent waiting for the replica to apply far enough
    #[cfg(feature = "stage-profile")]
    pub fn set_read_waits(&mut self, barrier_ns: u64, apply_ns: u64) {
        self.barrier_wait = u32::try_from(barrier_ns).unwrap_or(u32::MAX);
        self.apply_wait = u32::try_from(apply_ns).unwrap_or(u32::MAX);
    }

    /// Record what a read waited on, which does nothing in this build
    ///
    /// # Arguments
    ///
    /// * `barrier_ns` - Ignored, since there is nothing to record it on
    /// * `apply_ns` - Ignored, for the same reason
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    pub fn set_read_waits(&mut self, _barrier_ns: u64, _apply_ns: u64) {}

    /// Start a new set of stamps, which records nothing in this build
    ///
    /// # Arguments
    ///
    /// * `base` - Ignored, since nothing is measured from it here
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    #[must_use]
    pub fn new(_base: Stamp) -> Self {
        StageStamps
    }

    stage_marker!(
        /// Record that the shard dequeued the bundle this query arrived in
        mark_bundle_dequeued => bundle_dequeued
    );
    stage_marker!(
        /// Record that this query's bundle finished being deserialized
        mark_decoded => decoded
    );
    stage_marker!(
        /// Record that this query was handed to the shard that owns its partitions
        mark_routed => routed
    );
    stage_marker!(
        /// Record that the executing shard dequeued this query
        mark_exec_dequeued => exec_dequeued
    );
    stage_marker!(
        /// Record that this query finished being deserialized on the shard executing it
        mark_query_decoded => query_decoded
    );
    stage_marker!(
        /// Record that the shard picked this query back up after a partition read landed
        ///
        /// Kept apart from [`Self::mark_exec_dequeued`] so that replaying a parked query
        /// does not overwrite the moment its decode was measured from.
        mark_exec_resumed => exec_resumed
    );
    stage_marker!(
        /// Record that this query's synchronous work finished
        mark_exec_done => exec_done
    );
    stage_at!(
        /// Record when the write carrying this query was handed to io_uring
        set_write_submitted => write_submitted
    );
    stage_at!(
        /// Record when the write carrying this query landed
        set_write_completed => write_completed
    );
    stage_at!(
        /// Record when the fdatasync covering this query claimed its slot
        set_sync_issued => sync_issued
    );
    stage_at!(
        /// Record when the fdatasync covering this query returned
        set_sync_completed => sync_completed
    );
    stage_marker!(
        /// Record that this query's response was released back to the shard
        mark_released => released
    );
    stage_marker!(
        /// Record that this query's response finished being serialized
        mark_replied => replied
    );
    stage_marker!(
        /// Record that this query's response was queued to the client relay
        mark_queued_to_client => queued_to_client
    );
    stage_marker!(
        /// Record that this query's response was handed to the socket
        mark_socket_written => socket_written
    );

    stage_setter!(
        /// Record what kind of query this was
        set_op(StageOp) => op
    );
    stage_setter!(
        /// Record how the write behind this query is made durable
        set_durability(StageDurability) => durability
    );
    stage_setter!(
        /// Record which shard executed this query
        set_shard(u16) => shard
    );
    stage_setter!(
        /// Record where this query was executed relative to the shard that accepted it
        set_hop(StageHop) => hop
    );
    stage_setter!(
        /// Record that this node served the query for a peer, so the record has no client half
        set_served_for_peer(bool) => served_for_peer
    );

    /// What this node knows about a query it served for a peer, as one byte for the answer
    ///
    /// The op in the low nibble and the durability in the high one. The origin forwarded bytes
    /// it never decoded, so its own record of the query knows neither until the answer says
    /// ([F38](../../../docs/src/features/inter-node-transport.md)).
    #[cfg(feature = "stage-profile")]
    #[must_use]
    pub fn served_byte(&self) -> u8 {
        self.flags.op.as_byte() | (self.flags.durability.as_byte() << 4)
    }

    /// What this node knows about a query it served, which in this build is nothing
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    #[must_use]
    pub fn served_byte(&self) -> u8 {
        0
    }

    /// Take a peer's classification of a query this node forwarded onto this record
    ///
    /// # Arguments
    ///
    /// * `served` - The byte the peer's [`StageStamps::served_byte`] produced
    #[cfg(feature = "stage-profile")]
    pub fn adopt_served(&mut self, served: u8) {
        self.flags.op = StageOp::from_byte(served & 0x0f);
        self.flags.durability = StageDurability::from_byte(served >> 4);
    }

    /// Take a peer's classification, which does nothing in this build
    ///
    /// # Arguments
    ///
    /// * `served` - Ignored, since there is nothing to record it on
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    pub fn adopt_served(&mut self, _served: u8) {}
    stage_setter!(
        /// Record that this response was released by a rotation, not by a watermark
        set_rotated(bool) => rotated
    );
    stage_setter!(
        /// Record that this query waited on a partition being read from disk
        set_loaded_from_disk(bool) => loaded_from_disk
    );
    stage_setter!(
        /// Record that this is one shard's share of a query split across shards
        set_share_of_gathered(bool) => share_of_gathered
    );
    stage_setter!(
        /// Record that this query's durability window had already been evicted
        set_window_missing(bool) => window_missing
    );

    /// Record where in its batch this query arrived
    ///
    /// A position is uninterpretable without the length beside it, so the two are set
    /// together rather than through separate setters that could be called apart.
    ///
    /// # Arguments
    ///
    /// * `pos` - This query's index within its batch
    /// * `len` - How many queries that batch held
    #[cfg(feature = "stage-profile")]
    pub fn set_batch(&mut self, pos: usize, len: usize) {
        // a batch larger than a u16 would wrap into a small number, which reads as a query
        // near the head of its batch rather than as an unrepresentable one
        self.flags.batch_pos = u16::try_from(pos).unwrap_or(u16::MAX);
        self.flags.batch_len = u16::try_from(len).unwrap_or(u16::MAX);
    }

    /// Record where in its batch this query arrived, which does nothing in this build
    ///
    /// # Arguments
    ///
    /// * `pos` - Ignored, since there is nothing to record it on
    /// * `len` - Ignored, for the same reason
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    pub fn set_batch(&mut self, _pos: usize, _len: usize) {}

    /// Record the intent log offset this query becomes durable at
    ///
    /// # Arguments
    ///
    /// * `pos` - The offset all of this query's bytes are below
    #[cfg(feature = "stage-profile")]
    pub fn set_commit_pos(&mut self, pos: u64) {
        self.commit_pos = pos;
    }

    /// Record this query's durable offset, which does nothing in this build
    ///
    /// # Arguments
    ///
    /// * `pos` - Ignored, since there is nothing to record it on
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    pub fn set_commit_pos(&mut self, _pos: u64) {}

    /// Get the intent log offset this query becomes durable at
    #[cfg(feature = "stage-profile")]
    #[must_use]
    pub fn commit_pos(&self) -> u64 {
        self.commit_pos
    }

    /// Record this query's index within the stream it arrived in
    ///
    /// # Arguments
    ///
    /// * `index` - The index this query answers under
    #[cfg(feature = "stage-profile")]
    pub fn set_index(&mut self, index: usize) {
        self.index = index;
    }

    /// Record this query's index, which does nothing in this build
    ///
    /// # Arguments
    ///
    /// * `index` - Ignored, since there is nothing to record it on
    #[cfg(not(feature = "stage-profile"))]
    #[inline(always)]
    pub fn set_index(&mut self, _index: usize) {}
}

/// One query's journey, as it left the server
///
/// Emitted from the client relay after the response bytes are handed to the socket, which is
/// the last moment the server knows anything about the query.
#[cfg(feature = "stage-profile")]
#[derive(Debug, Clone, Copy)]
pub struct StageRecord {
    /// Which phase of the run this record came from
    ///
    /// A harness warms up before it measures, and the warmup's records have to be thrown
    /// away with the warmup's samples. Threads buffer records locally before handing them
    /// over, so by the time a phase ends most of its records are not yet reachable to be
    /// dropped — carrying the phase on the record is what lets them be discarded whenever
    /// they do arrive.
    pub epoch: u64,
    /// The stream this query belonged to
    ///
    /// Every query in a worker's stream shares one `id`, so this and the index the stamps
    /// carry are together the key — the same pair the tables' pending maps and the shard's
    /// gather map are keyed on.
    pub id: Uuid,
    /// When this query reached each stage
    pub stamps: StageStamps,
}

#[cfg(feature = "stage-profile")]
mod sink {
    use super::{StageRecord, StageStamps};
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};
    use uuid::Uuid;

    /// How many records a thread buffers before handing them to the global collector, unless
    /// [`FLUSH_AT_ENV`] names fewer
    ///
    /// Bounded so a long run does not grow one unbounded vec per shard, and so the collector
    /// holds nearly everything by the time the run ends rather than only at shutdown.
    const FLUSH_AT: usize = 8192;

    /// The environment variable that names a smaller hand-over, so a node read each second while
    /// it serves sees each shard's records within seconds of its queries (item 391's lab run)
    pub const FLUSH_AT_ENV: &str = "SHOAL_STAGE_FLUSH_AT";

    /// How many records a thread buffers before handing them over in this run
    static FLUSH_EVERY: OnceLock<usize> = OnceLock::new();

    /// Get the hand-over this run was started with: [`FLUSH_AT`], or fewer where the
    /// environment names a number from one to it
    fn flush_at() -> usize {
        *FLUSH_EVERY.get_or_init(|| {
            // an unset, unparseable, zero or larger number keeps the default
            std::env::var(FLUSH_AT_ENV)
                .ok()
                .and_then(|raw| raw.parse::<usize>().ok())
                .filter(|at| (1..=FLUSH_AT).contains(at))
                .unwrap_or(FLUSH_AT)
        })
    }

    /// The environment variable that sets how many queries to keep one record for
    ///
    /// This arrives as an environment variable rather than through the config because it is
    /// a property of a benchmark run rather than of a database, and because the client half
    /// of the sample has to be decided by the harness with the identical rule. A config
    /// field would be a permanent knob for something only a profiling build reads.
    pub const SAMPLE_ENV: &str = "SHOAL_STAGE_SAMPLE";

    /// How many queries this run keeps one record for
    static SAMPLE: OnceLock<usize> = OnceLock::new();

    /// Get the sample rate this run was started with
    ///
    /// Read once and cached. A rate of one keeps everything, which is the default.
    fn sample_rate() -> usize {
        *SAMPLE.get_or_init(|| {
            // an unset, unparseable, or zero rate all mean "keep everything", since a rate
            // of zero would otherwise divide by zero and a partial profile is worse than a
            // large one
            std::env::var(SAMPLE_ENV)
                .ok()
                .and_then(|raw| raw.parse::<usize>().ok())
                .filter(|rate| *rate > 0)
                .unwrap_or(1)
        })
    }

    thread_local! {
        /// The records this thread has emitted but not yet handed over
        ///
        /// A glommio executor is one thread, so a shard, its client relay, and its writer
        /// tasks all share this with no handle plumbing at all.
        static LOCAL: RefCell<Vec<StageRecord>> = const { RefCell::new(Vec::new()) };
    }

    /// Every record every thread has handed over so far
    static COLLECTED: OnceLock<Mutex<Vec<StageRecord>>> = OnceLock::new();

    /// Which phase of the run is currently being recorded
    static EPOCH: AtomicU64 = AtomicU64::new(0);

    /// Discard everything recorded so far and start a new phase
    ///
    /// Called at the end of a warmup, so the measured run's report holds only its own
    /// queries. Records already buffered on a thread carry the old epoch and are dropped
    /// when that thread eventually hands them over, which is what makes this correct without
    /// having to reach into every thread's buffer.
    pub fn reset() {
        // move to the next phase before clearing, so a record emitted concurrently with this
        // lands in the new phase rather than in one that is being thrown away
        EPOCH.fetch_add(1, Ordering::SeqCst);
        // drop everything the old phase already handed over
        if let Ok(mut collected) = collected().lock() {
            collected.clear();
        }
    }

    /// Get the global collector, creating it on first use
    fn collected() -> &'static Mutex<Vec<StageRecord>> {
        COLLECTED.get_or_init(|| Mutex::new(Vec::new()))
    }

    /// Record one query's journey
    ///
    /// # Arguments
    ///
    /// * `id` - The stream this query belonged to
    /// * `stamps` - When this query reached each stage, and the index it answers under
    pub fn emit(id: Uuid, stamps: StageStamps) {
        // drop this record if it is not one of the sampled queries
        //
        // the sample is taken on the index rather than at random so the client half of the
        // harness keeps exactly the same queries. Two sides sampling independently would
        // leave almost nothing to join.
        if stamps.index % sample_rate() != 0 {
            return;
        }
        LOCAL.with(|local| {
            // buffer on our own thread first, since the global collector is behind a mutex
            // that every shard would otherwise contend on once per query
            let mut local = local.borrow_mut();
            local.push(StageRecord {
                epoch: EPOCH.load(Ordering::Relaxed),
                id,
                stamps,
            });
            // hand our buffer over once it is full enough to be worth taking the lock
            if local.len() >= flush_at() {
                flush_local(&mut local);
            }
        });
    }

    /// Hand one thread's buffered records to the global collector
    ///
    /// # Arguments
    ///
    /// * `local` - The buffer to drain
    fn flush_local(local: &mut Vec<StageRecord>) {
        // a poisoned collector means another thread panicked mid flush, and losing the
        // profile is not worth turning that into a second panic here
        match collected().lock() {
            Ok(mut collected) => collected.append(local),
            // we still have to clear our buffer, or every later flush retries these records
            Err(_) => local.clear(),
        }
    }

    /// Hand this thread's buffered records over without waiting for it to fill
    ///
    /// Called when a shard shuts down, so the tail of a run is not lost.
    pub fn flush() {
        LOCAL.with(|local| flush_local(&mut local.borrow_mut()));
    }

    /// Take every record collected so far
    ///
    /// This only sees what threads have already handed over, so it has to be called after the
    /// pool has exited. Called before then it returns a partial profile with no sign that it
    /// is one.
    #[must_use]
    pub fn drain_stage_records() -> Vec<StageRecord> {
        // take everything that has been handed over
        let mut records = match collected().lock() {
            Ok(mut collected) => std::mem::take(&mut *collected),
            // a poisoned collector still holds every record written before the panic
            Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
        };
        // drop anything left over from a phase that was thrown away
        //
        // a warmup's records trickle in long after the warmup ends, since threads buffer
        // before handing over. Without this they would arrive as unjoinable records and make
        // a healthy run look like one that lost half its client side.
        let epoch = EPOCH.load(Ordering::SeqCst);
        records.retain(|record| record.epoch == epoch);
        records
    }
}

#[cfg(feature = "stage-profile")]
pub use sink::{drain_stage_records, emit, flush, reset, SAMPLE_ENV};

/// Record one query's journey, which does nothing in this build
///
/// # Arguments
///
/// * `id` - Ignored, since nothing is collected here
/// * `stamps` - Ignored, for the same reason
#[cfg(not(feature = "stage-profile"))]
#[inline(always)]
pub fn emit(_id: Uuid, _stamps: StageStamps) {}

/// Hand this thread's records over, which does nothing in this build
#[cfg(not(feature = "stage-profile"))]
#[inline(always)]
pub fn flush() {}

#[cfg(test)]
mod tests {
    use super::{Offset, Stamp};

    #[test]
    /// An unset stage is not a stage that took no time
    fn unset_is_not_zero() {
        // a stage that landed in the same nanosecond as its base is a real measurement
        let base = Stamp::now();
        let immediate = Offset::between(base, base);
        assert_eq!(immediate.nanos(), Some(0));
        assert!(immediate.is_set());
        // a stage nothing reached is not, and must not read as a fast one
        assert!(!Offset::UNSET.is_set());
        assert_eq!(Offset::UNSET.nanos(), None);
        // which is also what defaulting gives us
        assert!(!Offset::default().is_set());
    }

    #[test]
    /// An offset too large to hold is saturated rather than truncated
    fn a_long_stage_saturates() {
        // a truncated offset is indistinguishable from a genuinely fast stage, so the
        // sentinel is kept apart from both a real measurement and from unset
        assert!(Offset::SATURATED.is_saturated());
        assert_eq!(Offset::SATURATED.nanos(), None);
        assert!(Offset::SATURATED.is_set());
        // and it is not the same value as unset, or a report could not tell them apart
        assert_ne!(Offset::SATURATED, Offset::UNSET);
    }

    #[test]
    /// A stamp taken later never measures as earlier
    fn stamps_are_monotonic() {
        let first = Stamp::now();
        let second = Stamp::now();
        // the clock only moves forward, and a stamp measured against a later one saturates
        // to zero rather than wrapping into a huge interval
        assert!(second.since(first) < u64::MAX);
        assert_eq!(first.since(second), 0);
    }

    #[test]
    /// Measuring the clock's own cost gives a usable floor
    fn clock_overhead_is_measurable() {
        // several stages here are queue hops of the same order as a clock read, so the
        // report needs this number to mark them as being at the floor
        let overhead = Stamp::measure_overhead(1024);
        // a read that measured as free would mean the clock has no resolution at all
        assert!(overhead > 0, "a clock read should cost something");
        // and one that took a microsecond means we are not on a vDSO clock
        assert!(
            overhead < 1_000,
            "a clock read should not cost {overhead}ns"
        );
        // asking for nothing measures nothing rather than panicking on an empty median
        assert_eq!(Stamp::measure_overhead(0), 0);
    }
}
