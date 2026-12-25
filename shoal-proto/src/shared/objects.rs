//! What a bucket's generated rows hold
//!
//! A bucket declared in a schema ([S2](../../../docs/src/object-storage/buckets.md)) generates
//! two persistent unsorted tables, `{Marker}ObjectMeta` and `{Marker}StripeMeta`, whose rows the
//! `#[shoal::db]` macro writes into the schema's own module. The rows' fields are of the types on
//! this page, so their layout is defined once, here, and not in every schema that declares a
//! bucket ([F79](../../../docs/src/features/bucket-schema.md)).
//!
//! The layout follows [S3](../../../docs/src/object-storage/objects.md#the-two-rows) as the
//! contract's decisions left it:
//!
//! - an object's entry keeps its whole path, compared on every read, since the row is keyed by a
//!   hash of the path and two paths can share one ([P14](../../../docs/src/object-storage/contract.md));
//! - an entry keeps a content version, which an ETag is derived from, and a bounded set of
//!   attributes (X14, [Q32](../../../docs/src/object-storage/contract.md));
//! - a stripe's row keeps a label for each chunk, its truncate stamp, a fence and a tombstone (X1)
//!   and the bytes of small writes that rode its commits (X8,
//!   [Q27](../../../docs/src/object-storage/contract.md));
//! - and nothing else: no chunk digest (X1 found no fault one catches), no record of which
//!   holders missed a write (the tablet group derives it, [S10](../../../docs/src/object-storage/recovery.md)),
//!   and no placement group's generation or positions, which are the group's state and not a row's.
//!
//! # Invariants
//!
//! **A generated row is persisted from the first object on.** A change to any type here, or to
//! how [`path_key`] hashes a path, is a change to what every bucket has on disk. The layout is
//! folded into every schema's fingerprint through [`OBJECT_ROWS_LAYOUT`], and
//! `generated_rows_archive_to_frozen_bytes` fails on a change that keeps every type's size;
//! either failing means the change is a new layout, and [`OBJECT_ROWS_VERSION`] moves with it.
//!
//! **The bounds are the object store's to enforce, not the row's.** An unsorted table holds
//! whatever row it is given. The bounds below are what M13's and M15's operations refuse past,
//! named here so the layout and its limits are read in one place.

use std::marker::PhantomData;

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};

use crate::shared::identity::BucketId;
use crate::shared::protocol::error::ErrorCode;
use crate::shared::queries::ConditionRefusal;
use crate::shared::protocol::fingerprint::{mix_str, mix_type, mix_u64, SEED};
use crate::shared::traits::{QuerySupport, ShoalUnsortedTable};

/// The longest path an object can have, in bytes
///
/// S3 bounds a key at 1,024 bytes ([X14](../../../docs/src/object-storage/ceph-and-s3-sources.md)),
/// and so does this.
pub const MAX_PATH_BYTES: usize = 1024;

/// The most bytes of user metadata an object's attributes hold, keys and values together
///
/// S3's bound on user metadata ([Q32](../../../docs/src/object-storage/contract.md)).
pub const MAX_USER_METADATA_BYTES: usize = 2048;

/// The most tags an object can carry
///
/// S3's bound ([Q32](../../../docs/src/object-storage/contract.md)).
pub const MAX_TAGS: usize = 10;

/// The most floors an object's entry keeps before a truncate waits for reclamation
///
/// A floor goes once reclamation has reclaimed the stripes it hides, so the list stays short; a
/// truncate that would push it past this waits ([S3](../../../docs/src/object-storage/objects.md#size-holes-and-truncate)).
pub const MAX_FLOORS: usize = 16;

/// The inline threshold a storage pool takes when its operator names none
///
/// An object at or under its pool's threshold is held in its entry and has no stripes. 16 KiB is
/// the bottom of the knee X10 measured on the lab's cluster
/// ([Q25](../../../docs/src/object-storage/contract.md#q25-in-part-the-metadata-rows-2026-10-04)).
pub const DEFAULT_INLINE_THRESHOLD: usize = 16 * 1024;

/// The largest small write whose bytes ride in its stripe's commit
///
/// Below it, on a device whose sync flushes its cache, a write's bytes are committed into the
/// stripe's row rather than staged, and a row's pending bytes are bounded by it
/// ([Q27](../../../docs/src/object-storage/contract.md#q27-and-q14-in-part-one-small-write-three-ways-2026-10-08)).
pub const SMALL_WRITE_THRESHOLD: usize = 64 * 1024;

/// How many units a stripe chunk's file holds while its chunk holds a length: its class
///
/// The fewest units a power of two that hold the length, never fewer than one and never more than
/// the whole chunk's. A short stripe's chunk is a file of about its own length rather than of the
/// whole chunk's, and a write that keeps a chunk inside its class is staged as units in place while
/// one that takes it past is staged whole, so a chunk grown by appends is written whole at most once
/// a doubling ([F96](../../../docs/src/features/chunk-file-classes.md)).
///
/// # Arguments
///
/// * `length` - How much of the chunk holds bytes
/// * `unit_bytes` - The bytes of a unit
/// * `chunk_units` - The units of the whole chunk
#[must_use]
pub const fn class_units(length: u64, unit_bytes: u32, chunk_units: u32) -> u32 {
    // the units that hold bytes, and never none
    let unit = if unit_bytes == 0 { 1 } else { unit_bytes as u64 };
    let held = length.div_ceil(unit);
    let held = if held == 0 { 1 } else { held };
    // the next power of two, no larger than the chunk
    let class = held.next_power_of_two();
    if class > chunk_units as u64 {
        chunk_units
    } else {
        class as u32
    }
}

/// The seed a path is hashed under to key its object's row
///
/// Frozen: an object's row lives under the hash of its path, so a changed seed loses every object
/// ever written. Zero, as every other seed of a persisted key is.
pub const PATH_KEY_SEED: i64 = 0;

/// The version of the generated rows' layout, moved by hand with every change to it
///
/// [`OBJECT_ROWS_LAYOUT`] already moves when a type here changes size or alignment. This moves
/// for a change that does neither - two fields of one type swapped, a field's meaning changed - so
/// that a schema built before it and one built after refuse each other at the hello.
pub const OBJECT_ROWS_VERSION: u64 = 4;

/// The partition key of the `ObjectMeta` row an object's entry lives in
///
/// The hash of the whole path, which the row stores too: two paths with one key are two entries
/// of one row, told apart by the path ([S3](../../../docs/src/object-storage/objects.md#path-identity)).
///
/// # Arguments
///
/// * `path` - The object's path
#[must_use]
pub fn path_key(path: &str) -> u64 {
    // the path's bytes under the frozen seed, which is the key its row is written under
    gxhash::gxhash64(path.as_bytes(), PATH_KEY_SEED)
}

/// An object's ETag: its id and the version every change of its content moves, in hex
///
/// Derived, never a hash of the object's bytes ([Q32](../../../docs/src/object-storage/contract.md#q32-and-q14-q20-q28-in-part-ceph-and-s3-at-the-source-2026-10-05)):
/// a change of content moves the version and a replacement mints a new id, so either changes the
/// ETag, and a change of attributes alone moves neither. A stat and a listing both derive it here,
/// so a listed object's ETag is its stat's (M26). Opaque to a caller, which compares it whole.
///
/// # Arguments
///
/// * `object` - The object's id
/// * `content_version` - The object's content version
#[must_use]
pub fn etag(object: u128, content_version: u64) -> String {
    // the id at its full width, so two objects never share an ETag, then the version
    format!("{object:032x}-{content_version:x}")
}

/// The partition key of a stripe's `StripeMeta` row: its consumer, its object and its index
///
/// Exactly what the generated row hashes - each partition field in declaration order through
/// `GxHasher::default()` - so a stripe's placement group, cut from this key by
/// [`pg_of`](crate::shared::pool_placement::pg_of), is a sub-range of the tablet whose group orders
/// the stripe's writes ([S5](../../../docs/src/object-storage/placement.md#a-placement-group-is-a-sub-range-of-a-tablet)).
/// Frozen, as every persisted key is: `stripe_key_is_frozen` holds it, and
/// `stripe_key_is_the_stripe_rows_partition_key` holds it to a generated row.
///
/// # Arguments
///
/// * `consumer` - The consumer the stripe's bucket is bound as
/// * `object` - The object's id
/// * `stripe` - The stripe's index in its object
#[must_use]
pub fn stripe_key(consumer: u64, object: u128, stripe: u64) -> u64 {
    use std::hash::{Hash, Hasher};
    // the three fields in the row's declaration order, as its derive hashes them
    let mut hasher = gxhash::GxHasher::default();
    consumer.hash(&mut hasher);
    object.hash(&mut hasher);
    stripe.hash(&mut hasher);
    hasher.finish()
}

/// How an object's bytes are laid out in stripes, fixed when the object is created
///
/// A replicated pool is `data: 1` and `parity` one less than its copies: a replicated stripe is
/// the same protocol with `k = 1` and no arithmetic.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct Geometry {
    /// The bytes of the object each stripe holds
    pub stripe_bytes: u32,
    /// The unit a stripe chunk is checksummed and written in
    pub unit_bytes: u32,
    /// The data chunks of a stripe, `k`
    pub data: u8,
    /// The parity chunks of a stripe, `m`
    pub parity: u8,
}

impl Geometry {
    /// Whether a stripe's chunks are erasure coded, rather than whole copies of it
    ///
    /// A pool of one data chunk is copies ([`crate::shared::pools::PoolSpec::check`] refuses an
    /// erasure code of one), so `data` alone says which ([F90](../../../docs/src/features/erasure-coded-pools.md)).
    #[must_use]
    pub const fn is_erasure(&self) -> bool {
        self.data > 1
    }

    /// How many positions a stripe has: `k + m`, or the copies of a replicated stripe
    #[must_use]
    pub const fn width(&self) -> usize {
        self.data as usize + self.parity as usize
    }

    /// The bytes of one stripe chunk: the stripe over its data chunks
    #[must_use]
    pub const fn chunk_bytes(&self) -> u64 {
        // a data count of zero is no geometry a pool has, and is read as one
        let data = if self.data == 0 { 1 } else { self.data as u64 };
        self.stripe_bytes as u64 / data
    }

    /// Whether a position holds data, as opposed to parity; every copy of a replicated stripe does
    ///
    /// # Arguments
    ///
    /// * `position` - The position
    #[must_use]
    pub const fn is_data(&self, position: usize) -> bool {
        !self.is_erasure() || position < self.data as usize
    }

    /// How much of a position's chunk holds bytes, given how much of its stripe does
    ///
    /// The layout is contiguous: data chunk `j` holds bytes `[j·C, (j+1)·C)` of the stripe, and a
    /// parity chunk is as long as data chunk zero, the longest. A data chunk past the stripe's
    /// bytes holds none and is never stored ([F90](../../../docs/src/features/erasure-coded-pools.md)).
    ///
    /// # Arguments
    ///
    /// * `stripe_length` - How much of the stripe holds bytes
    /// * `position` - The position
    #[must_use]
    pub const fn chunk_length(&self, stripe_length: u64, position: usize) -> u64 {
        let chunk = self.chunk_bytes();
        // a copy, and a parity chunk, are as long as the stripe's first chunk
        if !self.is_data(position) || !self.is_erasure() {
            return if stripe_length < chunk { stripe_length } else { chunk };
        }
        // a data chunk holds its share of the stripe, from its start, or nothing
        let start = position as u64 * chunk;
        if stripe_length <= start {
            0
        } else if stripe_length - start < chunk {
            stripe_length - start
        } else {
            chunk
        }
    }

    /// The units of one whole stripe chunk
    #[must_use]
    pub const fn chunk_units(&self) -> u32 {
        // a unit of zero is no geometry a pool has, and is read as one byte
        let unit = if self.unit_bytes == 0 { 1 } else { self.unit_bytes as u64 };
        (self.chunk_bytes() / unit) as u32
    }

    /// How many units a position's chunk file holds while its stripe holds a length
    /// ([`class_units`])
    ///
    /// # Arguments
    ///
    /// * `stripe_length` - How much of the stripe holds bytes
    /// * `position` - The position
    #[must_use]
    pub const fn class_of(&self, stripe_length: u64, position: usize) -> u32 {
        class_units(self.chunk_length(stripe_length, position), self.unit_bytes, self.chunk_units())
    }

    /// Whether a write that takes a stripe from one length to another takes a chunk that holds
    /// bytes past its file's class, so the write is staged whole rather than as units
    /// ([F96](../../../docs/src/features/chunk-file-classes.md))
    ///
    /// A chunk that held nothing is staged whole whatever its class, so it never outgrows one.
    ///
    /// # Arguments
    ///
    /// * `before` - How much of the stripe held bytes before the write
    /// * `after` - How much does after it
    #[must_use]
    pub fn outgrows(&self, before: u64, after: u64) -> bool {
        (0..self.width()).any(|position| {
            self.chunk_length(before, position) > 0 && self.class_of(after, position) > self.class_of(before, position)
        })
    }

    /// The parts of a range of a stripe that each data chunk holds, in order
    ///
    /// Each is the data position, where in its chunk the part starts, and how long it is. A
    /// replicated stripe's range is one part, at position zero, which any copy holds.
    ///
    /// # Arguments
    ///
    /// * `at` - Where in the stripe the range starts
    /// * `len` - How long it is
    #[must_use]
    pub fn split(&self, at: u64, len: u64) -> Vec<(usize, u64, u64)> {
        // a copy holds the whole range where it falls in the stripe
        if !self.is_erasure() {
            return if len == 0 { Vec::new() } else { vec![(0, at, len)] };
        }
        let chunk = self.chunk_bytes();
        let mut parts = Vec::new();
        let end = at + len;
        let mut from = at;
        // each data chunk's share of the range, cut at the chunks' bounds
        while from < end {
            let position = (from / chunk) as usize;
            let to = end.min((position as u64 + 1) * chunk);
            parts.push((position, from - position as u64 * chunk, to - from));
            from = to;
        }
        parts
    }
}

/// A mark a truncate leaves: a stripe past `length` stamped below `epoch` is a hole
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct Floor {
    /// Where the cut was
    pub length: u64,
    /// The epoch the truncate moved the object to
    pub epoch: u64,
}

/// The floors an entry keeps once a truncate leaves a new one: every older floor whose cut is short
/// of the new one's, and the new one last
///
/// An older floor cut at or past the new one hides nothing the new one does not, since the new one
/// hides every stripe stamped below its epoch from its own shorter cut; so it goes at once, and an
/// entry truncated again and again keeps floors only for cuts that keep getting longer (X1's
/// `FloorPrune::Subsumed`, held to the model by `stripe_model_conformance`, M20).
///
/// # Arguments
///
/// * `floors` - The floors the entry keeps now
/// * `floor` - The floor the truncate leaves
#[must_use]
pub fn floors_after(floors: &[Floor], floor: Floor) -> Vec<Floor> {
    let mut kept: Vec<Floor> = floors.iter().filter(|older| older.length < floor.length).cloned().collect();
    kept.push(floor);
    kept
}

/// Where an entry's objects stand
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct ObjectState {
    /// Whether the entry's object is current; false once it is deleted
    pub live: bool,
    /// The object a replace is writing, registered before any of its stripe chunks is, with the
    /// bytes its put will write
    pub replacing: Option<Retired>,
    /// Objects replaced, deleted or given up whose stripes are not yet reclaimed, each with how
    /// far its stripes may reach ([M20](../../../docs/src/object-storage/recovery.md#reclamation))
    pub retired: Vec<Retired>,
}

/// An object an entry names but no longer serves, or not yet: what reclamation needs of it
///
/// Its id, and how many of its bytes its stripes may reach, so the reclaimer names each stripe's
/// key without walking the stripe table. A stripe past it - an extension whose size commit was lost
/// - is found by a light scrub instead. Zero for an object held inline, which has no stripes.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct Retired {
    /// The object
    pub object: u128,
    /// How many of its bytes its stripes may reach
    pub extent: u64,
}

impl ObjectState {
    /// Whether an object is named here as in flight or retired: a put of an id the entry retired
    /// is refused, never registered again (M20)
    ///
    /// # Arguments
    ///
    /// * `object` - The object
    #[must_use]
    pub fn names(&self, object: u128) -> bool {
        self.replacing.is_some_and(|replacing| replacing.object == object)
            || self.retired.iter().any(|retired| retired.object == object)
    }

    /// Whether an object is named here as retired
    ///
    /// # Arguments
    ///
    /// * `object` - The object
    #[must_use]
    pub fn retires(&self, object: u128) -> bool {
        self.retired.iter().any(|retired| retired.object == object)
    }

    /// The object in flight, by its id alone
    #[must_use]
    pub fn replacing_id(&self) -> Option<u128> {
        self.replacing.map(|replacing| replacing.object)
    }

    /// Retire an object, once: a second retirement of one id keeps the first
    ///
    /// # Arguments
    ///
    /// * `retired` - The object and its extent
    pub fn retire(&mut self, retired: Retired) {
        match self.retired.iter_mut().find(|held| held.object == retired.object) {
            Some(held) => held.extent = held.extent.max(retired.extent),
            None => self.retired.push(retired),
        }
    }
}

/// What an object says about itself, for people and for a gateway
///
/// Returned on every stat and changed without a new content version, as S3's are on a change of
/// tags ([Q32](../../../docs/src/object-storage/contract.md)). An empty string is an attribute
/// that was never set.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct Attributes {
    /// The media type of the object's bytes
    pub content_type: String,
    /// The encoding applied to the object's bytes
    pub content_encoding: String,
    /// How long a cache may keep the object
    pub cache_control: String,
    /// The caller's own metadata, bounded by [`MAX_USER_METADATA_BYTES`]
    pub user: Vec<(String, String)>,
    /// The object's tags, bounded by [`MAX_TAGS`]
    pub tags: Vec<(String, String)>,
}

/// One object at one path: the entry an `ObjectMeta` row holds a list of
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct ObjectEntry {
    /// The whole path, compared on every read
    pub path: String,
    /// The object at this path, minted when it was created and never reused
    pub object: u128,
    /// Moved by every change to the object's content, and what its ETag is derived from
    pub content_version: u64,
    /// The object's length in bytes
    pub size: u64,
    /// How much of the object the put that created it wrote, cut by every truncate since
    ///
    /// A stripe with no row past it is a hole and nothing is read for it.
    pub put_length: u64,
    /// How the object's bytes are laid out, fixed for its life
    pub geometry: Geometry,
    /// The truncate epoch, which every truncate moves
    pub epoch: u64,
    /// The floors of truncates whose stripes are not yet reclaimed, bounded by [`MAX_FLOORS`]
    pub floors: Vec<Floor>,
    /// Whether the object is live, being replaced, or retired
    pub state: ObjectState,
    /// When the object was created, in milliseconds since the Unix epoch, for people only
    pub created_ms: u64,
    /// When the object was last changed, in milliseconds since the Unix epoch, for people only
    pub modified_ms: u64,
    /// What the object says about itself
    pub attributes: Attributes,
    /// The whole object, when it is no larger than its pool's inline threshold
    pub inline: Option<Vec<u8>>,
    /// The most bytes the object's stripes have reached: raised by every put, extension and append,
    /// never lowered by a truncate, so a retired object names every stripe it may have (M20)
    pub extent: u64,
}

impl ObjectEntry {
    /// The current object as reclamation would retire it: its id, and how far its stripes reach,
    /// none for an object held inline
    #[must_use]
    pub fn as_retired(&self) -> Retired {
        let extent = if self.inline.is_some() {
            0
        } else {
            self.extent.max(self.size).max(self.put_length)
        };
        Retired {
            object: self.object,
            extent,
        }
    }
}

/// What a stripe chunk is labelled with: the sequence a write committed at and the write's tag
///
/// A sequence alone cannot label a chunk: two writers staged against one row both make "the next
/// sequence" with different bytes ([S18](../../../docs/src/object-storage/contract.md#identity-and-progress)).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct Label {
    /// The row's sequence the write committed at
    pub sequence: u64,
    /// A tag derived from the write's request identity, zero for the put that created the object
    pub tag: u64,
}

/// The bit of a tag that marks a position as having missed the write its label names
///
/// No write's tag has it set ([`crate::shared::stripes::write_tag`] clears it), so a label with it
/// set names a state no holder can hold: the row's record that the position's holder did not
/// take the write, and a reader's sign to read another copy without asking
/// ([F86](../../../docs/src/features/replicated-pools.md)).
pub const MISSED_BIT: u64 = 1 << 63;

impl Label {
    /// Whether a holder's label is past the one a row names, rather than behind it or it
    ///
    /// Another label at the row's sequence or later. A label is applied only after its commit,
    /// so a holder holding one the row does not name, and not an older one, holds a write the
    /// row has not seen: the row moved under its reader, or the row is behind its chunks after a
    /// `force_recover` that lost a write its holders applied. The same sequence under another
    /// tag counts, which a sequence alone does not see: the survivor of a recovery may name a
    /// try that lost at the majority ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    ///
    /// # Arguments
    ///
    /// * `named` - The label the row names
    #[must_use]
    pub fn ahead_of(self, named: Label) -> bool {
        self != named && self.sequence >= named.sequence
    }

    /// The label every stripe chunk of an object's put carries: sequence zero, tag zero
    ///
    /// A chunk's id names its object, so one label serves every object's put.
    pub const PUT: Label = Label {
        sequence: 0,
        tag: 0,
    };

    /// This label, marked as one its position's holder missed
    #[must_use]
    pub const fn marked(self) -> Label {
        Label {
            sequence: self.sequence,
            tag: self.tag | MISSED_BIT,
        }
    }

    /// This label with any mark taken off: the write it names
    #[must_use]
    pub const fn unmarked(self) -> Label {
        Label {
            sequence: self.sequence,
            tag: self.tag & !MISSED_BIT,
        }
    }

    /// Whether this label is marked: its position's holder missed the write it names
    #[must_use]
    pub const fn is_missed(self) -> bool {
        self.tag & MISSED_BIT != 0
    }
}

/// What a stripe commit changed of its chunks, for the missed record (M16)
///
/// The positions it acted on, and the units of their chunks it changed: a write's touched
/// positions and the units its range covers, a clear's every position and the units its pending
/// bytes cover, a mark's one position and the whole chunk. Every replica derives the record from
/// this and the row's marks alone ([F88](../../../docs/src/features/recovery-and-moves.md)). Too
/// many units is always safe - a rebuild writes current bytes over current bytes - and too few
/// never is, so a range that cannot be named exactly is widened, and past a chunk it is whole.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct ChangedUnits {
    /// A bit for each position the commit acted on
    pub positions: u32,
    /// The first unit of a chunk it changed
    pub first: u32,
    /// How many units from it: zero for none, [`ChangedUnits::WHOLE_COUNT`] for the whole chunk
    pub count: u32,
}

impl ChangedUnits {
    /// The count that means the whole chunk
    pub const WHOLE_COUNT: u32 = u32::MAX;

    /// A commit that changed no chunk: a no-op, a fence, a rebuild that made a chunk current
    pub const NONE: ChangedUnits = ChangedUnits {
        positions: 0,
        first: 0,
        count: 0,
    };

    /// The whole chunk at some positions
    ///
    /// # Arguments
    ///
    /// * `positions` - A bit for each position
    #[must_use]
    pub const fn whole(positions: u32) -> Self {
        ChangedUnits {
            positions,
            first: 0,
            count: Self::WHOLE_COUNT,
        }
    }

    /// A run of units at some positions
    ///
    /// # Arguments
    ///
    /// * `positions` - A bit for each position
    /// * `first` - The first unit
    /// * `count` - How many units
    #[must_use]
    pub const fn units(positions: u32, first: u32, count: u32) -> Self {
        ChangedUnits {
            positions,
            first,
            count,
        }
    }

    /// The units covering some unit indexes, widened to one run from the least to the greatest
    ///
    /// # Arguments
    ///
    /// * `positions` - A bit for each position
    /// * `indexes` - The units changed
    #[must_use]
    pub fn covering(positions: u32, indexes: impl IntoIterator<Item = u32>) -> Self {
        // the least and the greatest, so every unit between is covered too
        let mut range: Option<(u32, u32)> = None;
        for index in indexes {
            range = Some(match range {
                Some((low, high)) => (low.min(index), high.max(index)),
                None => (index, index),
            });
        }
        match range {
            Some((low, high)) => Self::units(positions, low, high - low + 1),
            None => ChangedUnits { positions, ..Self::NONE },
        }
    }

    /// A bit for every one of a stripe's positions
    ///
    /// # Arguments
    ///
    /// * `width` - How many positions it has
    #[must_use]
    pub fn every(width: usize) -> u32 {
        // a stripe has at most thirty two positions, so a u32 holds a bit for each
        if width >= 32 {
            u32::MAX
        } else {
            (1u32 << width) - 1
        }
    }

    /// A bit for each of some positions
    ///
    /// An erasure coded write acts on the positions it touched alone, so a stale position it left
    /// untouched keeps its entry in the missed record, or its absence, as the model's does
    /// ([F90](../../../docs/src/features/erasure-coded-pools.md)).
    ///
    /// # Arguments
    ///
    /// * `positions` - The positions
    #[must_use]
    pub fn mask(positions: impl IntoIterator<Item = usize>) -> u32 {
        positions
            .into_iter()
            .filter(|pos| *pos < 32)
            .fold(0, |mask, pos| mask | (1 << pos))
    }

    /// Whether the commit acted on a position
    ///
    /// # Arguments
    ///
    /// * `pos` - The position
    #[must_use]
    pub fn acted_on(&self, pos: usize) -> bool {
        pos < 32 && self.positions & (1 << pos) != 0
    }

    /// Whether it changed the whole chunk
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.count == Self::WHOLE_COUNT
    }

    /// Whether it changed no unit at all
    #[must_use]
    pub fn is_none(&self) -> bool {
        self.count == 0
    }
}

/// One data unit of a small write, by its index within the stripe
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct PendingUnit {
    /// The unit's index within the stripe
    pub index: u32,
    /// The unit's new bytes
    pub bytes: Vec<u8>,
}

/// The bytes of small writes that rode in their commits and not every holder has folded
///
/// A later small write merges its units in, so a holder still at the base, or at the label of an
/// earlier write merged here, makes the latest label from them. They leave the row only by a
/// commit: the leader's clear once `k + f` holders hold the label, a staged write that carried
/// them, or a reclamation ([X1](../../../docs/src/object-storage/stripe-model.md#a-small-write-in-its-commit)).
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    DeepSizeOf,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct PendingBytes {
    /// The label they make: the last small write's
    pub label: Label,
    /// The label each position's chunk carried when the first of them committed
    pub base: Vec<Label>,
    /// The labels of the earlier small writes merged here, which a holder may have made already
    pub chain: Vec<Label>,
    /// The data units and their new values, bounded by [`SMALL_WRITE_THRESHOLD`] in all
    pub units: Vec<PendingUnit>,
}

/// The generated rows' layout, folded into the fingerprint of every schema that declares a bucket
///
/// A generated row's own fingerprint folds each field's spelling and archived size, and a
/// `Vec<ObjectEntry>` is spelled and sized the same whatever an entry holds. This carries what
/// the row's cannot: the archived size and alignment of every type a row nests, and
/// [`OBJECT_ROWS_VERSION`] for every change those miss ([S2](../../../docs/src/object-storage/buckets.md#what-the-macro-generates)).
pub const OBJECT_ROWS_LAYOUT: u64 = {
    // the hand moved version first, so a change that keeps every size still moves this
    let hash = mix_u64(mix_str(SEED, "shoal-object-rows"), OBJECT_ROWS_VERSION);
    // then every type a generated row nests, by what it archives to
    let hash = mix_type(
        hash,
        "Geometry",
        size_of::<ArchivedGeometry>(),
        align_of::<ArchivedGeometry>(),
    );
    let hash = mix_type(
        hash,
        "Floor",
        size_of::<ArchivedFloor>(),
        align_of::<ArchivedFloor>(),
    );
    let hash = mix_type(
        hash,
        "ObjectState",
        size_of::<ArchivedObjectState>(),
        align_of::<ArchivedObjectState>(),
    );
    let hash = mix_type(
        hash,
        "Retired",
        size_of::<ArchivedRetired>(),
        align_of::<ArchivedRetired>(),
    );
    let hash = mix_type(
        hash,
        "Attributes",
        size_of::<ArchivedAttributes>(),
        align_of::<ArchivedAttributes>(),
    );
    let hash = mix_type(
        hash,
        "ObjectEntry",
        size_of::<ArchivedObjectEntry>(),
        align_of::<ArchivedObjectEntry>(),
    );
    let hash = mix_type(
        hash,
        "Label",
        size_of::<ArchivedLabel>(),
        align_of::<ArchivedLabel>(),
    );
    let hash = mix_type(
        hash,
        "PendingUnit",
        size_of::<ArchivedPendingUnit>(),
        align_of::<ArchivedPendingUnit>(),
    );
    let hash = mix_type(
        hash,
        "ChangedUnits",
        size_of::<ArchivedChangedUnits>(),
        align_of::<ArchivedChangedUnits>(),
    );
    mix_type(
        hash,
        "PendingBytes",
        size_of::<ArchivedPendingBytes>(),
        align_of::<ArchivedPendingBytes>(),
    )
};

impl crate::shared::traits::BytesApart for Vec<ObjectEntry> {
    /// Every entry with its inline bytes left out, an inline object's still marked inline, or none
    /// when no entry holds a byte inline
    ///
    /// An entry keeps `inline: Some` with nothing in it, so a reader of fields alone still tells an
    /// inline object from a striped one, as `ObjectEntry::as_retired` does
    /// ([F155](../../../docs/src/features/listing-fields-apart.md)).
    fn without_bytes(&self) -> Option<Self> {
        // a row of striped objects, or of empty inline ones, is its own fields
        let holds = self
            .iter()
            .any(|entry| entry.inline.as_ref().is_some_and(|bytes| !bytes.is_empty()));
        if !holds {
            return None;
        }
        // each entry field by field, so a field added to an entry is a compile error here rather
        // than one left out of every listing
        Some(
            self.iter()
                .map(|entry| {
                    let ObjectEntry {
                        path,
                        object,
                        content_version,
                        size,
                        put_length,
                        geometry,
                        epoch,
                        floors,
                        state,
                        created_ms,
                        modified_ms,
                        attributes,
                        inline,
                        extent,
                    } = entry;
                    ObjectEntry {
                        path: path.clone(),
                        object: *object,
                        content_version: *content_version,
                        size: *size,
                        put_length: *put_length,
                        geometry: *geometry,
                        epoch: *epoch,
                        floors: floors.clone(),
                        state: state.clone(),
                        created_ms: *created_ms,
                        modified_ms: *modified_ms,
                        attributes: attributes.clone(),
                        // held inline, its bytes in the row's whole record
                        inline: inline.as_ref().map(|_| Vec::new()),
                        extent: *extent,
                    }
                })
                .collect(),
        )
    }

    /// Every entry with its inline bytes left out, made from where the entries lie archived: what
    /// [`without_bytes`](Self::without_bytes) makes of them deserialized, never deserializing an inline
    /// byte ([O190](../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page))
    ///
    /// # Arguments
    ///
    /// * `archived` - The entries, archived
    ///
    /// # Errors
    ///
    /// Fails if a field an entry keeps cannot be deserialized.
    fn without_bytes_archived(archived: &Self::Archived) -> Result<Option<Self>, rkyv::rancor::Error> {
        // a row of striped objects, or of empty inline ones, is its own fields, as it is loaded
        let holds = archived
            .iter()
            .any(|entry| entry.inline.as_ref().is_some_and(|bytes| !bytes.is_empty()));
        if !holds {
            return Ok(None);
        }
        // each entry field by field, as `without_bytes` takes it, so a field added to an entry is a
        // compile error here too
        let mut entries = Vec::with_capacity(archived.len());
        for entry in archived.iter() {
            let ArchivedObjectEntry {
                path,
                object,
                content_version,
                size,
                put_length,
                geometry,
                epoch,
                floors,
                state,
                created_ms,
                modified_ms,
                attributes,
                inline,
                extent,
            } = entry;
            // every field deserialized but the inline bytes, which are only marked as held
            entries.push(ObjectEntry {
                path: rkyv::deserialize::<String, rkyv::rancor::Error>(path)?,
                object: object.to_native(),
                content_version: content_version.to_native(),
                size: size.to_native(),
                put_length: put_length.to_native(),
                geometry: rkyv::deserialize::<Geometry, rkyv::rancor::Error>(geometry)?,
                epoch: epoch.to_native(),
                floors: rkyv::deserialize::<Vec<Floor>, rkyv::rancor::Error>(floors)?,
                state: rkyv::deserialize::<ObjectState, rkyv::rancor::Error>(state)?,
                created_ms: created_ms.to_native(),
                modified_ms: modified_ms.to_native(),
                attributes: rkyv::deserialize::<Attributes, rkyv::rancor::Error>(attributes)?,
                // held inline, its bytes in the row's whole record, never read here
                inline: inline.as_ref().map(|_| Vec::new()),
                extent: extent.to_native(),
            });
        }
        Ok(Some(entries))
    }
}

/// A bucket's marker, which names the bucket and the two rows it generated
///
/// The `#[shoal::db]` macro implements this for every marker a schema declares a bucket of, in
/// both halves of the schema. It is not generic over the schema, so one marker in two schemas is
/// two conflicting impls, which is the compile error it should be: a marker names one bucket.
pub trait BucketRows: 'static {
    /// The bucket's name, which is its marker's
    const NAME: &'static str;

    /// The client of the schema that declares this bucket
    type Client: QuerySupport;

    /// The row of the bucket's object metadata table, `{Marker}ObjectMeta`
    type ObjectMeta: ShoalUnsortedTable;

    /// The row of the bucket's stripe metadata table, `{Marker}StripeMeta`
    type StripeMeta: ShoalUnsortedTable;

    /// The bucket's stable identity, the hash of its name
    #[must_use]
    fn id() -> BucketId {
        BucketId::of(Self::NAME)
    }
}

/// One `ObjectMeta` row apart from the schema that generated its type
///
/// What the object layer reads and writes: the row's key, its version and its entries, the three
/// fields every bucket's `{Marker}ObjectMeta` has ([F79](../../../docs/src/features/bucket-schema.md)).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjectRow {
    /// The hash of the paths whose entries the row holds, [`path_key`]
    pub key: u64,
    /// Moved by every committed change to the row, and what a change is conditional on
    pub version: u64,
    /// One entry for each path that hashes to the key
    pub entries: Vec<ObjectEntry>,
}

impl ObjectRow {
    /// The entry of a path, compared whole ([P14](../../../docs/src/object-storage/contract.md))
    ///
    /// # Arguments
    ///
    /// * `path` - The path
    #[must_use]
    pub fn entry(&self, path: &str) -> Option<&ObjectEntry> {
        self.entries.iter().find(|entry| entry.path == path)
    }

    /// Where a path's entry is in the row, compared whole
    ///
    /// # Arguments
    ///
    /// * `path` - The path
    #[must_use]
    pub fn position(&self, path: &str) -> Option<usize> {
        self.entries.iter().position(|entry| entry.path == path)
    }
}

/// What a query of a bucket's `ObjectMeta` table came back as
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaAnswer {
    /// A get's rows, none if the key holds no row
    Rows(Vec<ObjectRow>),
    /// A write that applied
    Written,
    /// A conditional write whose condition did not hold, which changed nothing
    Refused(ConditionRefusal),
    /// The query failed rather than answering
    Failed(ErrorCode, String),
    /// An answer that is none of these, which the object layer treats as a failure
    Unexpected(&'static str),
}

/// What a query of a bucket's `StripeMeta` table came back as
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StripeAnswer {
    /// A get's rows, one for each key that holds one
    Rows(Vec<crate::shared::stripes::StripeRow>),
    /// A write that applied
    Written,
    /// A conditional write whose condition did not hold, which changed nothing
    Refused(ConditionRefusal),
    /// The query failed rather than answering
    Failed(ErrorCode, String),
    /// An answer that is none of these, which the object layer treats as a failure
    Unexpected(&'static str),
}

/// The queries the object layer runs on one bucket's `ObjectMeta` table
///
/// `#[shoal::db]` implements this for every marker a schema declares a bucket of, with the
/// generated row's own query types, so the object layer builds and reads them without naming a
/// schema ([F80](../../../docs/src/features/object-wire.md)). A bucket's tables are reached by
/// these and by nothing a client sends: the front door refuses a client's query of either.
pub trait ObjectQueries: BucketRows {
    /// A get of the row under a key
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key, a path's [`path_key`]
    fn get(key: u64) -> <Self::Client as QuerySupport>::QueryKinds;

    /// An insert of a row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn create(row: ObjectRow) -> <Self::Client as QuerySupport>::QueryKinds;

    /// An insert of a row over the one stored, if that one is still at `version`
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `version` - The version of the row its writer read
    fn replace(row: ObjectRow, version: u64) -> <Self::Client as QuerySupport>::QueryKinds;

    /// A delete of the row under a key, if it is still at `version`
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    /// * `version` - The version of the row its writer read
    fn remove(key: u64, version: u64) -> <Self::Client as QuerySupport>::QueryKinds;

    /// Read what one of these queries came back as
    ///
    /// # Arguments
    ///
    /// * `response` - The archived answer
    fn answer(
        response: &<<Self::Client as QuerySupport>::ResponseKinds as Archive>::Archived,
    ) -> MetaAnswer;

    /// Validate an answer's bytes and read what it came back as
    ///
    /// The object layer's answers can be a peer's bytes passed on unread, so they are validated
    /// here, where the schema's response type is known, and never read unchecked.
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn answer_bytes(raw: &[u8]) -> MetaAnswer;

    /// The hash an `ObjectMeta` row's key is placed by, which a client routes the row's
    /// operations by ([F74](../../../docs/src/features/client-routing.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key, a path's [`path_key`]
    fn route_key(key: u64) -> u64;

    /// A get of the `StripeMeta` rows of some stripes, one key each
    ///
    /// # Arguments
    ///
    /// * `keys` - Each stripe's consumer, object and index
    fn stripe_get(keys: Vec<(u64, u128, u64)>) -> <Self::Client as QuerySupport>::QueryKinds;

    /// An insert of a stripe's row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn stripe_create(row: crate::shared::stripes::StripeRow) -> <Self::Client as QuerySupport>::QueryKinds;

    /// An insert of a stripe's row over the one stored, if that one is still at `sequence`
    ///
    /// The whole next row, computed from the one read: the group compares the sequence and
    /// nothing else ([F86](../../../docs/src/features/replicated-pools.md)).
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `sequence` - The sequence of the row its writer read
    fn stripe_commit(
        row: crate::shared::stripes::StripeRow,
        sequence: u64,
    ) -> <Self::Client as QuerySupport>::QueryKinds;

    /// A delete of a stripe's row, if it is still at `sequence`: a retired object's, which
    /// reclamation removes once its chunks are gone (M20)
    ///
    /// # Arguments
    ///
    /// * `key` - The stripe's consumer, object and index
    /// * `sequence` - The sequence of the row its remover read
    fn stripe_remove(key: (u64, u128, u64), sequence: u64) -> <Self::Client as QuerySupport>::QueryKinds;

    /// An `ObjectMeta` row as the object layer reasons about it, from its archived form: what a
    /// walk of the bucket's object table reads (M20)
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row, validated
    fn object_row(row: &<Self::ObjectMeta as Archive>::Archived) -> ObjectRow;

    /// An `ObjectMeta` row's entries where they lie archived: what a listing reads each live object's
    /// fields from, copying none of them it does not hand out
    /// ([F158](../../../docs/src/features/bucket-listing-on-the-shard.md))
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row, validated
    fn object_entries(row: &<Self::ObjectMeta as Archive>::Archived) -> &rkyv::vec::ArchivedVec<ArchivedObjectEntry>;

    /// Validate a `StripeMeta` answer's bytes and read what it came back as
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn stripe_answer_bytes(raw: &[u8]) -> StripeAnswer;

    /// A `StripeMeta` row as the object layer reasons about it, from its archived form
    ///
    /// What an answer's rows and a walk's partitions are both read by, so the two cannot read a
    /// row differently ([F87](../../../docs/src/features/tablet-walk.md)).
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row, validated
    fn stripe_row(
        row: &<Self::StripeMeta as Archive>::Archived,
    ) -> crate::shared::stripes::StripeRow;
}

/// A bucket's [`ObjectQueries`] as an object, so the object layer finds a bucket by its id
///
/// The generated `QuerySupport::object_queries` hands one out for each bucket a schema declares.
pub trait ObjectOps<S: QuerySupport>: Send + Sync {
    /// The bucket's name
    fn name(&self) -> &'static str;

    /// The bucket's identity
    fn bucket(&self) -> BucketId;

    /// The name of the bucket's `ObjectMeta` table
    fn object_table(&self) -> &'static str;

    /// The name of the bucket's `StripeMeta` table, which a walk of its stripe rows names
    /// ([F87](../../../docs/src/features/tablet-walk.md))
    fn stripe_table(&self) -> &'static str;

    /// A get of the row under a key
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    fn get(&self, key: u64) -> S::QueryKinds;

    /// An insert of a row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn create(&self, row: ObjectRow) -> S::QueryKinds;

    /// An insert of a row over the one stored, if that one is still at `version`
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `version` - The version its writer read
    fn replace(&self, row: ObjectRow, version: u64) -> S::QueryKinds;

    /// A delete of the row under a key, if it is still at `version`
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    /// * `version` - The version its writer read
    fn remove(&self, key: u64, version: u64) -> S::QueryKinds;

    /// Read what one of these queries came back as
    ///
    /// # Arguments
    ///
    /// * `response` - The archived answer
    fn answer(&self, response: &<S::ResponseKinds as Archive>::Archived) -> MetaAnswer;

    /// Validate an answer's bytes and read what it came back as
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn answer_bytes(&self, raw: &[u8]) -> MetaAnswer;

    /// The hash an `ObjectMeta` row's key is placed by
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    fn route_key(&self, key: u64) -> u64;

    /// What an `ObjectMeta` row's key is placed by, as a function a listing's reader holds each entry
    /// to its row by ([item 431](../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md))
    fn router(&self) -> fn(u64) -> u64;

    /// A get of the `StripeMeta` rows of some stripes
    ///
    /// # Arguments
    ///
    /// * `keys` - Each stripe's consumer, object and index
    fn stripe_get(&self, keys: Vec<(u64, u128, u64)>) -> S::QueryKinds;

    /// An insert of a stripe's row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn stripe_create(&self, row: crate::shared::stripes::StripeRow) -> S::QueryKinds;

    /// An insert of a stripe's row over the one stored, if that one is still at `sequence`
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `sequence` - The sequence its writer read
    fn stripe_commit(&self, row: crate::shared::stripes::StripeRow, sequence: u64) -> S::QueryKinds;

    /// A delete of a stripe's row, if it is still at `sequence` (M20)
    ///
    /// # Arguments
    ///
    /// * `key` - The stripe's consumer, object and index
    /// * `sequence` - The sequence its remover read
    fn stripe_remove(&self, key: (u64, u128, u64), sequence: u64) -> S::QueryKinds;

    /// Validate a `StripeMeta` answer's bytes and read what it came back as
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn stripe_answer_bytes(&self, raw: &[u8]) -> StripeAnswer;
}

/// The [`ObjectOps`] of one marker, which the generated code keeps as a static
pub struct MarkerOps<M>(PhantomData<fn() -> M>);

impl<M> MarkerOps<M> {
    /// The ops of a marker
    #[must_use]
    pub const fn new() -> Self {
        MarkerOps(PhantomData)
    }
}

impl<M> Default for MarkerOps<M> {
    /// The ops of a marker
    fn default() -> Self {
        MarkerOps::new()
    }
}

impl<M: ObjectQueries> ObjectOps<M::Client> for MarkerOps<M> {
    /// The bucket's name
    fn name(&self) -> &'static str {
        M::NAME
    }

    /// The bucket's identity
    fn bucket(&self) -> BucketId {
        M::id()
    }

    /// The name of the bucket's `ObjectMeta` table
    fn object_table(&self) -> &'static str {
        <M::ObjectMeta as crate::shared::traits::PartitionKeySupport>::name()
    }

    /// The name of the bucket's `StripeMeta` table
    fn stripe_table(&self) -> &'static str {
        <M::StripeMeta as crate::shared::traits::PartitionKeySupport>::name()
    }

    /// A get of the row under a key
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    fn get(&self, key: u64) -> <M::Client as QuerySupport>::QueryKinds {
        M::get(key)
    }

    /// An insert of a row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn create(&self, row: ObjectRow) -> <M::Client as QuerySupport>::QueryKinds {
        M::create(row)
    }

    /// An insert of a row over the one stored, if that one is still at `version`
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `version` - The version its writer read
    fn replace(&self, row: ObjectRow, version: u64) -> <M::Client as QuerySupport>::QueryKinds {
        M::replace(row, version)
    }

    /// A delete of the row under a key, if it is still at `version`
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    /// * `version` - The version its writer read
    fn remove(&self, key: u64, version: u64) -> <M::Client as QuerySupport>::QueryKinds {
        M::remove(key, version)
    }

    /// Read what one of these queries came back as
    ///
    /// # Arguments
    ///
    /// * `response` - The archived answer
    fn answer(
        &self,
        response: &<<M::Client as QuerySupport>::ResponseKinds as Archive>::Archived,
    ) -> MetaAnswer {
        M::answer(response)
    }

    /// Validate an answer's bytes and read what it came back as
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn answer_bytes(&self, raw: &[u8]) -> MetaAnswer {
        M::answer_bytes(raw)
    }

    /// The hash an `ObjectMeta` row's key is placed by
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    fn route_key(&self, key: u64) -> u64 {
        M::route_key(key)
    }

    /// What an `ObjectMeta` row's key is placed by, as a function
    fn router(&self) -> fn(u64) -> u64 {
        M::route_key
    }

    /// A get of the `StripeMeta` rows of some stripes
    ///
    /// # Arguments
    ///
    /// * `keys` - Each stripe's consumer, object and index
    fn stripe_get(&self, keys: Vec<(u64, u128, u64)>) -> <M::Client as QuerySupport>::QueryKinds {
        M::stripe_get(keys)
    }

    /// An insert of a stripe's row where none is stored
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn stripe_create(
        &self,
        row: crate::shared::stripes::StripeRow,
    ) -> <M::Client as QuerySupport>::QueryKinds {
        M::stripe_create(row)
    }

    /// An insert of a stripe's row over the one stored, if that one is still at `sequence`
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    /// * `sequence` - The sequence its writer read
    fn stripe_commit(
        &self,
        row: crate::shared::stripes::StripeRow,
        sequence: u64,
    ) -> <M::Client as QuerySupport>::QueryKinds {
        M::stripe_commit(row, sequence)
    }

    /// A delete of a stripe's row, if it is still at `sequence`
    ///
    /// # Arguments
    ///
    /// * `key` - The stripe's consumer, object and index
    /// * `sequence` - The sequence its remover read
    fn stripe_remove(&self, key: (u64, u128, u64), sequence: u64) -> <M::Client as QuerySupport>::QueryKinds {
        M::stripe_remove(key, sequence)
    }

    /// Validate a `StripeMeta` answer's bytes and read what it came back as
    ///
    /// # Arguments
    ///
    /// * `raw` - The answer's archived bytes
    fn stripe_answer_bytes(&self, raw: &[u8]) -> StripeAnswer {
        M::stripe_answer_bytes(raw)
    }
}

/// Run a reader over bytes aligned for an archive, copying them only if they are not
///
/// An answer's bytes are aligned when this node archived them and may not be when a peer's
/// arrived inside a frame, and a validated access refuses misaligned bytes rather than reading
/// them.
///
/// # Arguments
///
/// * `raw` - The bytes
/// * `read` - What to do with them once aligned
pub fn with_aligned<R>(raw: &[u8], read: impl FnOnce(&[u8]) -> R) -> R {
    // sixteen is the alignment every archive in the tree is written at
    if (raw.as_ptr() as usize).is_multiple_of(16) {
        read(raw)
    } else {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        read(&aligned)
    }
}

/// The object id a put mints for a path
///
/// The put's own time, from its v7 identity, then eighty bits of a hash of the identity and the
/// path ([F80](../../../docs/src/features/object-wire.md)). Time-ordered as
/// [S3](../../../docs/src/object-storage/objects.md#object-id) asks; the same put retried mints
/// the same id, so a retry finds its own object in the entry and is the same write; and an identity
/// a client reuses on another path still mints another id.
///
/// # Arguments
///
/// * `op` - The put's identity, a v7 UUID
/// * `path` - The object's path
#[must_use]
pub fn object_id(op: &uuid::Uuid, path: &str) -> u128 {
    // the identity's top 48 bits are its Unix time in milliseconds
    let time = op.as_u128() >> 80;
    // the identity and the path hashed together under a frozen seed
    let mut bytes = Vec::with_capacity(16 + path.len());
    bytes.extend_from_slice(op.as_bytes());
    bytes.extend_from_slice(path.as_bytes());
    let spread = gxhash::gxhash128(&bytes, OBJECT_ID_SEED) & ((1u128 << 80) - 1);
    (time << 80) | spread
}

/// The seed a put's identity and path are hashed under to mint its object's id
///
/// Frozen: the same retried put has to mint the same id on every node and every build.
pub const OBJECT_ID_SEED: i64 = 0x4f42_4a45_4354; // "OBJECT"

/// Read a generated `ObjectMeta` table's answer, for the generated [`ObjectQueries::answer`]
///
/// # Arguments
///
/// * `response` - The archived answer of the table's own response type
/// * `row` - Turn one archived row into an [`ObjectRow`]
pub fn meta_answer<T: Archive>(
    response: &<crate::shared::responses::Response<T> as Archive>::Archived,
    row: impl Fn(&T::Archived) -> ObjectRow,
) -> MetaAnswer {
    use crate::shared::responses::ArchivedResponseAction;
    // every answer a get, an insert or a delete of the table can give
    match &response.data {
        ArchivedResponseAction::Get(rows) => match rows.as_ref() {
            // a key that holds no row answers with none
            None => MetaAnswer::Rows(Vec::new()),
            Some(rows) => MetaAnswer::Rows(rows.rows.iter().map(row).collect()),
        },
        ArchivedResponseAction::Insert(_)
        | ArchivedResponseAction::Delete(_)
        | ArchivedResponseAction::Update(_) => MetaAnswer::Written,
        ArchivedResponseAction::Refused(reason) => MetaAnswer::Refused(reason.to_native()),
        ArchivedResponseAction::Error(error) => {
            MetaAnswer::Failed(error.code(), error.msg().to_string())
        }
        ArchivedResponseAction::Exists(_) => MetaAnswer::Unexpected("an exists answered"),
        ArchivedResponseAction::Total(_) => MetaAnswer::Unexpected("a total answered"),
    }
}

/// Read a generated `StripeMeta` table's answer, for the generated
/// [`ObjectQueries::stripe_answer_bytes`]
///
/// # Arguments
///
/// * `response` - The archived answer of the table's own response type
/// * `row` - Turn one archived row into a [`crate::shared::stripes::StripeRow`]
pub fn stripe_answer<T: Archive>(
    response: &<crate::shared::responses::Response<T> as Archive>::Archived,
    row: impl Fn(&T::Archived) -> crate::shared::stripes::StripeRow,
) -> StripeAnswer {
    use crate::shared::responses::ArchivedResponseAction;
    // every answer a get or a conditional insert of the table can give
    match &response.data {
        ArchivedResponseAction::Get(rows) => match rows.as_ref() {
            None => StripeAnswer::Rows(Vec::new()),
            Some(rows) => StripeAnswer::Rows(rows.rows.iter().map(row).collect()),
        },
        ArchivedResponseAction::Insert(_)
        | ArchivedResponseAction::Delete(_)
        | ArchivedResponseAction::Update(_) => StripeAnswer::Written,
        ArchivedResponseAction::Refused(reason) => StripeAnswer::Refused(reason.to_native()),
        ArchivedResponseAction::Error(error) => {
            StripeAnswer::Failed(error.code(), error.msg().to_string())
        }
        ArchivedResponseAction::Exists(_) => StripeAnswer::Unexpected("an exists answered"),
        ArchivedResponseAction::Total(_) => StripeAnswer::Unexpected("a total answered"),
    }
}

/// Turn an archived stripe row's labels and pending bytes into owned ones, for the generated
/// row readers
///
/// # Arguments
///
/// * `labels` - The archived labels
/// * `pending` - The archived pending bytes, if any
#[must_use]
pub fn owned_stripe_parts(
    labels: &rkyv::vec::ArchivedVec<ArchivedLabel>,
    pending: &rkyv::option::ArchivedOption<rkyv::boxed::ArchivedBox<ArchivedPendingBytes>>,
) -> (Vec<Label>, Option<Box<PendingBytes>>) {
    // every label is two integers, and the pending bytes deserialize from bytes the server archived
    let labels = labels
        .iter()
        .map(|label| Label {
            sequence: label.sequence.to_native(),
            tag: label.tag.to_native(),
        })
        .collect();
    let pending = pending.as_ref().map(|pending| {
        Box::new(
            rkyv::deserialize::<PendingBytes, rkyv::rancor::Error>(pending.get())
                .expect("archived pending bytes deserialize"),
        )
    });
    (labels, pending)
}

/// Read an archived label, for the generated row readers
///
/// # Arguments
///
/// * `label` - The archived label
#[must_use]
pub fn owned_label(label: &ArchivedLabel) -> Label {
    Label {
        sequence: label.sequence.to_native(),
        tag: label.tag.to_native(),
    }
}

/// Read what an archived commit changed, for the generated row readers
///
/// # Arguments
///
/// * `changed` - The archived changed units
#[must_use]
pub fn owned_changed(changed: &ArchivedChangedUnits) -> ChangedUnits {
    ChangedUnits {
        positions: changed.positions.to_native(),
        first: changed.first.to_native(),
        count: changed.count.to_native(),
    }
}

/// Turn an archived entry list into owned entries, for the generated row readers
///
/// # Arguments
///
/// * `entries` - The archived entries
#[must_use]
pub fn owned_entries(entries: &rkyv::vec::ArchivedVec<ArchivedObjectEntry>) -> Vec<ObjectEntry> {
    // every entry deserializes from bytes the server itself archived
    entries
        .iter()
        .map(|entry| {
            rkyv::deserialize::<ObjectEntry, rkyv::rancor::Error>(entry)
                .expect("an archived entry deserializes")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{
        path_key, Attributes, Floor, Geometry, Label, ObjectEntry, ObjectState, PendingBytes,
        PendingUnit, Retired, OBJECT_ROWS_LAYOUT, OBJECT_ROWS_VERSION,
    };
    use crate::shared::protocol::fingerprint::{mix_bytes, SEED};

    /// An entry with every field set, so every field reaches the archived bytes
    fn canonical_entry() -> ObjectEntry {
        ObjectEntry {
            path: "alien/one-sheet.png".to_string(),
            object: 0x0192_6f1e_7a00_7000_8000_0000_0000_0001,
            content_version: 3,
            size: 9_000_000,
            put_length: 8_388_608,
            geometry: Geometry {
                stripe_bytes: 4 << 20,
                unit_bytes: 64 << 10,
                data: 4,
                parity: 2,
            },
            epoch: 1,
            floors: vec![Floor {
                length: 4 << 20,
                epoch: 1,
            }],
            state: ObjectState {
                live: true,
                replacing: Some(Retired {
                    object: 7,
                    extent: 4 << 20,
                }),
                retired: vec![
                    Retired {
                        object: 5,
                        extent: 8 << 20,
                    },
                    Retired { object: 6, extent: 0 },
                ],
            },
            created_ms: 1_791_000_000_000,
            modified_ms: 1_791_000_000_500,
            attributes: Attributes {
                content_type: "image/png".to_string(),
                content_encoding: "identity".to_string(),
                cache_control: "max-age=60".to_string(),
                user: vec![("film".to_string(), "alien".to_string())],
                tags: vec![("kind".to_string(), "poster".to_string())],
            },
            inline: Some(vec![1, 2, 3]),
            extent: 9_000_000,
        }
    }

    /// A row's entries without their inline bytes keep every other field, an inline object still
    /// marked inline and so still retired with no stripes to reach, and a row of striped objects
    /// keeps nothing apart (F155)
    #[test]
    fn an_entrys_fields_are_every_field_but_its_inline_bytes() {
        use crate::shared::traits::BytesApart;
        let inline = canonical_entry();
        let striped = ObjectEntry {
            path: "alien/trailer.mp4".to_string(),
            inline: None,
            ..canonical_entry()
        };
        let empty = ObjectEntry {
            path: "alien/empty".to_string(),
            inline: Some(Vec::new()),
            ..canonical_entry()
        };
        let row = vec![inline.clone(), striped.clone(), empty.clone()];
        let fields = row.without_bytes().expect("a row holding inline bytes keeps them apart");
        // the inline entry holds no bytes and still says it is held inline
        assert_eq!(fields[0], ObjectEntry { inline: Some(Vec::new()), ..inline.clone() });
        assert_eq!(fields[0].as_retired(), inline.as_retired());
        // and the others are as they were
        assert_eq!(fields[1], striped);
        assert_eq!(fields[2], empty);
        // a row of striped or empty inline objects holds no bytes to keep apart
        assert_eq!(vec![striped.clone(), empty.clone()].without_bytes(), None);
        assert_eq!(Vec::<ObjectEntry>::new().without_bytes(), None);
    }

    /// Pending bytes with every field set
    fn canonical_pending() -> PendingBytes {
        PendingBytes {
            label: Label {
                sequence: 4,
                tag: 99,
            },
            base: vec![Label::default(); 6],
            chain: vec![Label {
                sequence: 3,
                tag: 42,
            }],
            units: vec![PendingUnit {
                index: 2,
                bytes: vec![9; 16],
            }],
        }
    }

    /// A holder is ahead of its row at another label of the row's sequence or a later one, and
    /// never at the row's own label or an older one (F93)
    #[test]
    fn a_label_is_ahead_at_another_tag_or_a_later_sequence() {
        let named = Label { sequence: 3, tag: 7 };
        assert!(!named.ahead_of(named));
        assert!(Label { sequence: 4, tag: 7 }.ahead_of(named));
        // the same sequence under another tag: a try that lost at the majority, named by a
        // survivor's row after a recovery, which a sequence alone does not see
        assert!(Label { sequence: 3, tag: 8 }.ahead_of(named));
        assert!(!Label { sequence: 2, tag: 9 }.ahead_of(named));
        assert!(Label { sequence: 1, tag: 5 }.ahead_of(Label::PUT));
    }

    /// The generated rows' nested types archive to the same bytes they always have
    ///
    /// `OBJECT_ROWS_LAYOUT` sees each type's size and alignment, and nothing else: two fields of
    /// one type swapped keep both. This sees the bytes. If it fails, the layout changed, and the
    /// change is a new one: move `OBJECT_ROWS_VERSION` and these values together.
    #[test]
    fn generated_rows_archive_to_frozen_bytes() {
        // archive a canonical entry and pending bytes, and hash what came out
        let entry =
            rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_entry()).expect("an entry archives");
        let pending = rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_pending())
            .expect("pending bytes archive");
        let frozen = [
            // version 3 (M20): a retired and an in-flight object keep their extent, and the
            // entry the most its stripes reached
            ("entry length", entry.len() as u64, 432),
            (
                "entry bytes",
                mix_bytes(SEED, &entry),
                183_225_970_651_470_762,
            ),
            ("pending length", pending.len() as u64, 184),
            (
                "pending bytes",
                mix_bytes(SEED, &pending),
                16_789_441_284_745_714_531,
            ),
            // version 2 (M16): a stripe row carries what its commit changed, `ChangedUnits`;
            // version 3 (M20): `Retired`, and a stripe row the key its owner is recorded under;
            // version 4 (M21): a stripe row's `lost`, an operator's `ResolveStripe` (F93)
            ("layout", OBJECT_ROWS_LAYOUT, 14_640_057_830_219_955_768),
            ("version", OBJECT_ROWS_VERSION, 4),
        ];
        // every value that moved, so one run names all of them
        let moved: Vec<String> = frozen
            .iter()
            .filter(|(_, now, then)| now != then)
            .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
            .collect();
        assert!(
            moved.is_empty(),
            "the generated rows' layout moved: {moved:#?}"
        );
    }

    /// An object's id is its put's time then a hash of the put and the path, and is frozen
    #[test]
    fn object_ids_follow_their_put_and_path_and_are_frozen() {
        // a fixed v7 identity, so the value can be frozen
        let op = uuid::Uuid::from_u128(0x0192_6f1e_7a00_7000_8000_0000_0000_0001);
        let id = super::object_id(&op, "alien/one-sheet.png");
        // the same put and path mint the same id, and its top bits are the put's time
        assert_eq!(id, super::object_id(&op, "alien/one-sheet.png"));
        assert_eq!(id >> 80, op.as_u128() >> 80);
        // another path or another put mints another id
        assert_ne!(id, super::object_id(&op, "alien/one-sheet.PNG"));
        let other = uuid::Uuid::from_u128(0x0192_6f1e_7a00_7000_8000_0000_0000_0002);
        assert_ne!(id, super::object_id(&other, "alien/one-sheet.png"));
        // and the value is frozen
        assert_eq!(id, FROZEN_OBJECT_ID, "object_id moved: {id:#x}");
    }

    /// The id `object_ids_follow_their_put_and_path_and_are_frozen` mints
    const FROZEN_OBJECT_ID: u128 = 0x0192_6f1e_7a00_c0a6_b17d_16be_2555_72a0;

    /// A row finds a path's entry by the whole path, never by a prefix or its key
    #[test]
    fn a_row_finds_an_entry_by_its_whole_path() {
        let entry = |path: &str| ObjectEntry {
            path: path.to_string(),
            ..ObjectEntry::default()
        };
        let row = super::ObjectRow {
            key: 7,
            version: 1,
            entries: vec![entry("a/b"), entry("a/bc")],
        };
        assert_eq!(row.position("a/bc"), Some(1));
        assert_eq!(row.entry("a/b").map(|e| e.path.as_str()), Some("a/b"));
        assert!(row.entry("a").is_none());
        assert!(row.entry("a/b/").is_none());
    }

    /// A path's key is the hash of its bytes under a frozen seed
    ///
    /// An object's row lives under this, so a change to it loses every object written before it.
    #[test]
    fn path_keys_are_frozen() {
        // the same path is the same key, and a different one is another
        assert_eq!(
            path_key("alien/one-sheet.png"),
            path_key("alien/one-sheet.png")
        );
        assert_ne!(
            path_key("alien/one-sheet.png"),
            path_key("alien/one-sheet.PNG")
        );
        // a path is opaque bytes: no normalization makes two spellings one
        assert_ne!(path_key("a/b"), path_key("a//b"));
        // and the values are frozen
        assert_eq!(
            path_key("alien/one-sheet.png"),
            910_729_460_091_452_015,
            "path_key moved"
        );
        assert_eq!(
            path_key("posters/a.png"),
            2_562_422_579_418_951_358,
            "path_key moved"
        );
    }

    /// The path of a point of the collision search: a prefix and the point in sixteen hex digits
    ///
    /// # Arguments
    ///
    /// * `point` - The point
    fn colliding_path(point: u64) -> [u8; 24] {
        // the prefix, then each nibble from the top as a lowercase hex digit
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut path = *b"collide/0000000000000000";
        for (at, byte) in path[8..].iter_mut().enumerate() {
            *byte = HEX[((point >> (60 - 4 * at)) & 0xf) as usize];
        }
        path
    }

    /// The next point of a search's walk: the key of the point's path
    ///
    /// # Arguments
    ///
    /// * `point` - The point
    fn next_point(point: u64) -> u64 {
        // the path's bytes hashed as every path's are
        gxhash::gxhash64(&colliding_path(point), super::PATH_KEY_SEED)
    }

    /// Two points whose paths share a key, from two walks that met at one distinguished point, if they
    /// are two
    ///
    /// # Arguments
    ///
    /// * `first` - One walk's start and its length to the point
    /// * `second` - The other's
    fn where_walks_met(first: (u64, u64), second: (u64, u64)) -> Option<(u64, u64)> {
        // the longer walk stepped on until both are as far from the point
        let (mut long, mut short) = if first.1 >= second.1 { (first, second) } else { (second, first) };
        for _ in 0..long.1 - short.1 {
            long.0 = next_point(long.0);
        }
        // one walk's start on the other walk is no collision
        if long.0 == short.0 {
            return None;
        }
        // step both until their next points are one: the two before it are the pair
        loop {
            let (next_long, next_short) = (next_point(long.0), next_point(short.0));
            if next_long == next_short {
                return Some((long.0, short.0));
            }
            long.0 = next_long;
            short.0 = next_short;
        }
    }

    /// Find two paths whose keys collide, the pair `shoal/tests/listings.rs`'s
    /// `colliding_paths_are_each_listed` lists, and print them
    ///
    /// A 64 bit hash collides after about 2^32 paths, found here by Pollard's rho with distinguished
    /// points, one walk a thread: each steps from a start through the keys of its points' paths until a
    /// point whose low 22 bits are zero, and two walks that end at one such point merged somewhere before
    /// it ([item 431](../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)). It found
    /// `collide/22d356801e60df65` and `collide/5345c5fb411b3ed4` in 2.4 s of 30 threads in release, which
    /// pairs differ from run to run with the threads' timing:
    /// `cargo test -p shoal-proto --release --lib find_two_colliding_paths -- --ignored --nocapture`.
    #[test]
    #[ignore = "a search of about 2^32 hashes, run by hand to find a pair again"]
    fn find_two_colliding_paths() {
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::sync::Mutex;
        // a point is distinguished when its low bits are zero, and a walk four times as long as one is
        // expected to be has looped and is dropped
        const DISTINGUISHED: u64 = (1 << 22) - 1;
        const LONGEST: u64 = 4 << 22;
        let points: Mutex<HashMap<u64, (u64, u64)>> = Mutex::new(HashMap::new());
        let found: Mutex<Option<(u64, u64)>> = Mutex::new(None);
        let done = AtomicBool::new(false);
        let starts = AtomicU64::new(1);
        let threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        // a fresh start, spread over the space by splitmix64's finalizer
                        let mut start = starts.fetch_add(1, Ordering::Relaxed).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                        start = (start ^ (start >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                        start = (start ^ (start >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                        start ^= start >> 31;
                        // walk to a distinguished point, or give the walk up
                        let (mut point, mut len) = (start, 0u64);
                        while point & DISTINGUISHED != 0 && len < LONGEST {
                            point = next_point(point);
                            len += 1;
                        }
                        if point & DISTINGUISHED != 0 {
                            continue;
                        }
                        // a point another walk ended at too is where the two merged, at or before it
                        let other = points
                            .lock()
                            .unwrap()
                            .insert(point, (start, len));
                        if let Some(other) = other {
                            if let Some(pair) = where_walks_met((start, len), other) {
                                *found.lock().unwrap() = Some(pair);
                                done.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });
        // the pair, checked as the listing's test checks it
        let (first, second) = found.into_inner().unwrap().expect("a pair was found");
        let first = String::from_utf8(colliding_path(first).to_vec()).unwrap();
        let second = String::from_utf8(colliding_path(second).to_vec()).unwrap();
        assert_ne!(first, second);
        assert_eq!(super::path_key(&first), super::path_key(&second));
        println!("{first} and {second} share the key {:#018x}", super::path_key(&first));
    }

    /// A 4+2 stripe of 4 MiB in units of 64 KiB
    fn four_plus_two() -> Geometry {
        Geometry {
            stripe_bytes: 4 << 20,
            unit_bytes: 64 << 10,
            data: 4,
            parity: 2,
        }
    }

    /// Each position's chunk holds its contiguous share of the stripe, and parity is as long as
    /// data chunk zero (F90)
    #[test]
    fn a_chunks_length_is_its_share_of_the_stripe() {
        let geometry = four_plus_two();
        let mib = 1u64 << 20;
        assert_eq!(geometry.chunk_bytes(), mib);
        assert!(geometry.is_erasure());
        assert_eq!(geometry.width(), 6);
        // a whole stripe: every chunk full
        for position in 0..6 {
            assert_eq!(geometry.chunk_length(4 * mib, position), mib);
        }
        // a stripe and a half chunk: D0 full, D1 half, D2 and D3 hold nothing, parity as D0
        let half = mib + mib / 2;
        let lengths: Vec<u64> = (0..6).map(|position| geometry.chunk_length(half, position)).collect();
        assert_eq!(lengths, vec![mib, mib / 2, 0, 0, mib, mib]);
        // a stripe shorter than a unit: one data chunk and the parity, each its own length
        let short: Vec<u64> = (0..6).map(|position| geometry.chunk_length(20_000, position)).collect();
        assert_eq!(short, vec![20_000, 0, 0, 0, 20_000, 20_000]);
        // a replicated stripe's every copy is the stripe
        let copies = Geometry {
            stripe_bytes: 4 << 20,
            unit_bytes: 64 << 10,
            data: 1,
            parity: 2,
        };
        assert!(!copies.is_erasure());
        assert_eq!(copies.chunk_bytes(), 4 * mib);
        for position in 0..3 {
            assert_eq!(copies.chunk_length(half, position), half);
            assert!(copies.is_data(position));
        }
    }

    /// A chunk's file holds the fewest units a power of two that hold its bytes, at least one and
    /// at most the chunk's, and a write outgrows a stripe only where a chunk holding bytes passes
    /// its class (F96)
    #[test]
    fn a_chunks_file_is_its_class() {
        let unit = 64u64 << 10;
        // (length, units of the chunk, units of its file)
        for (length, chunk_units, class) in [
            (0, 64, 1),
            (1, 64, 1),
            (unit, 64, 1),
            (unit + 1, 64, 2),
            (2 * unit, 64, 2),
            (2 * unit + 1, 64, 4),
            (16 * unit, 64, 16),
            (16 * unit + 1, 64, 32),
            (64 * unit, 64, 64),
            // a chunk of units no power of two takes its own count as its last class
            (33 * unit, 48, 48),
            (48 * unit, 48, 48),
            (5 * unit, 48, 8),
        ] {
            assert_eq!(super::class_units(length, unit as u32, chunk_units), class, "{length} of {chunk_units} units");
        }
        // copies of a 4 MiB stripe: 64 KiB to 100 KiB outgrows one unit, 100 KiB to 128 KiB does not
        let copies = Geometry {
            stripe_bytes: 4 << 20,
            unit_bytes: 64 << 10,
            data: 1,
            parity: 2,
        };
        assert_eq!(copies.chunk_units(), 64);
        assert!(copies.outgrows(unit, 100 << 10));
        assert!(!copies.outgrows(100 << 10, 2 * unit));
        assert!(!copies.outgrows(4 << 20, 4 << 20));
        // a stripe that held nothing is written whole, and outgrows nothing
        assert!(!copies.outgrows(0, 1 << 20));
        // 4+2: a stripe of 1.5 MiB grown by two units takes data chunk one from 8 units to 10, past
        // its class, and one of 1 MiB and three units and a byte to four units stays in its class;
        // parity's class follows chunk zero's
        let geometry = four_plus_two();
        let mib = 1u64 << 20;
        assert_eq!(geometry.chunk_units(), 16);
        assert!(geometry.outgrows(mib + mib / 2, mib + mib / 2 + 2 * unit));
        assert!(!geometry.outgrows(mib + 3 * unit + 1, mib + 4 * unit));
        assert!(geometry.outgrows(20_000, 2 * unit));
        assert!(!geometry.outgrows(20_000, 40_000));
        assert_eq!(geometry.class_of(20_000, 5), 1);
        assert_eq!(geometry.class_of(2 * unit + 1, 4), 4);
    }

    /// A range of a stripe is cut at the data chunks' bounds, each part in its chunk's own
    /// offsets; a copy's is one part (F90)
    #[test]
    fn a_stripes_range_splits_at_its_chunks() {
        let geometry = four_plus_two();
        let mib = 1u64 << 20;
        // inside one chunk
        assert_eq!(geometry.split(mib + 10, 100), vec![(1, 10, 100)]);
        // across three
        assert_eq!(
            geometry.split(mib - 4, 2 * mib + 8),
            vec![(0, mib - 4, 4), (1, 0, mib), (2, 0, mib), (3, 0, 4)]
        );
        // nothing is no part
        assert!(geometry.split(5, 0).is_empty());
        let copies = Geometry {
            data: 1,
            ..geometry
        };
        assert_eq!(copies.split(mib - 4, 2 * mib), vec![(0, mib - 4, 2 * mib)]);
    }
}
