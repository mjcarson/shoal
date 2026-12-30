//! A partition is a collection of data in shoal accesible by a partition key

use crate::server::faults::PollPart;
use crate::server::step_clock::within_poll_part;
use crate::server::tables::persistent::RowSink;
use crate::server::tables::walk::StepCopy;
use deepsize2::DeepSizeOf;
use glommio::io::ReadResult;
use gxhash::GxHashSet;
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::{Source, Strategy};
use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::with::Skip;
use rkyv::{Archive, Deserialize, Serialize};
use std::any::TypeId;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::ops::{Bound, Deref};
use std::time::Instant;

use crate::shared::aggregates::{AggregateError, Partial};
use crate::shared::key_names::KeyEncodings;
use crate::shared::partitions::{ArchivedSortedPartitionLayout, ArchivedUnsortedPartitionLayout};
use crate::shared::queries::{
    ConditionRefusal, SortRange, SortSelect, SortedExists, SortedGet, SortedUpdate, UnsortedGet,
    UnsortedUpdate, WriteCondition,
};
use crate::shared::responses::ResponseAction;
use crate::shared::traits::{
    RkyvSupport, ShoalProjection, ShoalSortedTable, ShoalTableSupport, ShoalUnsortedTable, SortKey,
};

/// A query's filter held for lookup, once for every row it reads on this shard
/// ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
///
/// A query that reads one row at most is left to search its filter in a line, as a conditional write
/// and an unsorted exists always are: a lookup built for one row costs more than the search it saves
/// (`what_a_lookup_costs`, about 2.4 ns a title built against 2 ns a title searched).
///
/// # Arguments
///
/// * `filters` - The query's filter, if it names one
/// * `rows_past_one` - Whether the query may read more than one row here
pub fn filter_set_for<R: ShoalTableSupport>(filters: Option<&R::Filters>, rows_past_one: bool) -> R::FilterSet {
    // only a filter held to more than one row is worth a lookup
    match filters {
        Some(filter) if rows_past_one => R::filter_set(filter),
        _ => R::FilterSet::default(),
    }
}

/// Why a total over a field that does not aggregate fails, which its terms are judged for before any row is read
const NO_AGGREGATE: AggregateError = AggregateError::Mismatch("a total named a field that does not aggregate");

/// Fold a resident row into a total, if the total's filter keeps it
/// ([F195](../../../../docs/src/features/partition-totals.md))
///
/// # Arguments
///
/// * `filters` - The total's filter, if it has one
/// * `set` - The filter held for lookup
/// * `row` - The row
/// * `total` - The total so far
///
/// # Errors
///
/// A sum past 128 bits, or a field no aggregate may name.
fn fold_row<R: ShoalTableSupport>(
    filters: Option<&R::Filters>,
    set: &R::FilterSet,
    row: &R,
    total: &mut Partial,
) -> Result<(), AggregateError> {
    // skip a row the filter does not keep
    if filters.is_some_and(|filter| !R::is_filtered_by(filter, set, row)) {
        return Ok(());
    }
    total.add_row(|field| row.aggregate_native(field).ok_or(NO_AGGREGATE))
}

/// Fold an archived row into a total where it lies, if the total's filter keeps it
/// ([F195](../../../../docs/src/features/partition-totals.md))
///
/// # Arguments
///
/// * `filters` - The total's filter, if it has one
/// * `set` - The filter held for lookup
/// * `row` - The row
/// * `total` - The total so far
///
/// # Errors
///
/// A sum past 128 bits, or a field no aggregate may name.
fn fold_archived<R: ShoalTableSupport>(
    filters: Option<&R::Filters>,
    set: &R::FilterSet,
    row: &<R as Archive>::Archived,
    total: &mut Partial,
) -> Result<(), AggregateError> {
    // skip a row the filter does not keep
    if filters.is_some_and(|filter| !R::is_filtered_archived_by(filter, set, row)) {
        return Ok(());
    }
    total.add_row(|field| R::aggregate_value(field, row).ok_or(NO_AGGREGATE))
}

/// Whether an update would grow a row past a bound: the row it leaves measures past the bound and more
/// than the row did before it ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
///
/// The row is measured with the update's values swapped in and swapped back out, so both come back as they
/// were with nothing cloned, and a row already past the bound may still take an update that leaves it no
/// larger. Its measure is the same on every copy that holds the row, so every copy judges alike.
///
/// # Arguments
///
/// * `row` - The row the update is to
/// * `update` - The update's values
/// * `bound` - The largest row the update may leave
///
/// # Errors
///
/// A row whose archive cannot be written, with the row and the update left as they were.
pub fn row_grows_past<R: ShoalTableSupport>(
    row: &mut R,
    update: &mut R::UpdateData,
    bound: u64,
) -> Result<bool, rkyv::rancor::Error> {
    // the row as the update would leave it, measured between two swaps so neither is changed
    row.swap_update(update);
    let after = row.archived_len();
    row.swap_update(update);
    let after = after? as u64;
    // a row within the bound is never refused, whatever it was before
    if after <= bound {
        return Ok(false);
    }
    // past it, an update is refused only if it grows the row
    let before = row.archived_len()? as u64;
    Ok(after > before)
}

/// What an update held to a row bound did to its partition (item 378)
#[derive(Debug)]
pub enum Bounded<P> {
    /// The update would grow its row past the bound, so nothing was changed
    TooLarge,
    /// The update was applied, with the partition an accessible one was read into to replace it, if
    /// it was one
    Updated(Option<P>),
}

/// A partition a table holds, whatever its kind
pub trait PartitionSupport {
    /// What a partition read where it lies is held as: one validated archive, or for a sorted
    /// partition the validated archives of the records a large one is written in
    /// ([F133](../../../../docs/src/features/bounded-records.md))
    ///
    /// A type of its own for each kind, so a reader of a sorted partition held in place cannot read
    /// its first record and miss the rest: it has no single archive to read.
    type Resident<B>: Resident;

    /// Get this partitions size
    ///
    /// Each kind keeps its own figure as its rows change, so this reads it and walks nothing. It
    /// used to default to a `DeepSizeOf` walk, which neither kind ever used; that default made a
    /// sorted partition need `DeepSizeOf`, and so its sort key, which a `Uuid` cannot be
    /// ([Resolved #207](../../../../docs/src/appendix/resolved/sort-keys-of-any-type.md)).
    fn size(&self) -> usize;

    /// A partition of one record, validated, as this kind holds it in place
    ///
    /// # Arguments
    ///
    /// * `archive` - The record's validated archive
    fn resident<B>(archive: ValidatedArchive<Self, B>) -> Self::Resident<B>
    where
        Self: Sized;
}

/// What a partition held where it lies answers for every kind: the bytes it holds
pub trait Resident: std::fmt::Debug {
    /// The archived bytes held, which memory accounting charges for
    fn len(&self) -> usize;

    /// Whether nothing is held, which no validated archive is
    fn is_empty(&self) -> bool {
        // an archive is never empty
        self.len() == 0
    }
}

/// A buffer of archived bytes that never move and never change
///
/// An archive is read where it lies rather than copied out, so whatever holds those bytes
/// has to keep handing back the same ones. A partition read off disk is always a glommio
/// [`ReadResult`]; an [`AlignedVec`] is what a sort key archived for a seek lives in, and
/// what a test or a benchmark builds a partition archive in, since a `ReadResult` can only
/// come from a live reactor.
///
/// # Safety
///
/// `deref` must return the same base pointer and the same length on every call for the
/// life of the value, and the bytes behind it must never change.
pub unsafe trait StableBytes: Deref<Target = [u8]> {}

// SAFETY: a `ReadResult` holds its pointer and length in fields that are only ever read
// through `&self`, and the DMA buffer behind them is never written to after the read
// completes, so every deref yields the same bytes.
unsafe impl StableBytes for ReadResult {}

// SAFETY: a `bytes::Bytes` changes its pointer or length only through `&mut self`, which a
// `ValidatedArchive` and a `SharedRecord` never hand out, and the buffer behind one is never written
// through it: its storage is reached through `&self` alone. Its clone is another handle to that buffer.
unsafe impl StableBytes for bytes::Bytes {}

/// Stable bytes whose clone is another handle to the very same bytes, never a copy of them, which a
/// look kept with an archive's bytes may travel with
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
///
/// # Safety
///
/// A clone must deref to the same pointer and length as the value it was cloned from, for as long as
/// either lives.
pub unsafe trait SharedBytes: StableBytes + Clone {}

// SAFETY: a `ReadResult`'s clone is another handle to its DMA buffer, its pointer and length copied
unsafe impl SharedBytes for ReadResult {}

// SAFETY: a `bytes::Bytes`'s clone is another handle to its buffer, its pointer and length copied
unsafe impl SharedBytes for bytes::Bytes {}

// SAFETY: an `AlignedVec` only moves its buffer through `&mut self`, and a
// `ValidatedArchive` never hands one out, so every deref yields the same bytes.
//
// This is what a sort key archived for a seek is held in - see `SeekBytes` - and it is also
// how a test or a benchmark builds a partition archive, since a `ReadResult` needs a reactor.
unsafe impl StableBytes for AlignedVec {}

// SAFETY: a `StepCopy` derefs to its `AlignedVec`'s bytes, and moves or empties that buffer only in its
// drop and in `into_vec`, which takes it by value, so every deref yields the same bytes (O202).
unsafe impl StableBytes for StepCopy {}

/// A whole partition's archived bytes, as read from its archive or folded from its chain
///
/// Almost every partition is one record, and its bytes are the read that fetched them. A
/// partition written as fragments ([F61](../../../../docs/src/features/fragmented-partitions.md))
/// is its base record with each fragment folded over it and archived again, so every reader
/// that wants a partition - a get's load, a snapshot cut, a scrub, an export - is handed the
/// bytes of one whole partition either way and never learns the chain.
#[derive(Debug)]
pub enum PartitionBytes {
    /// One record, read where it lies
    Record(ReadResult),
    /// A chain folded into one partition and archived again
    Folded(AlignedVec),
}

impl Deref for PartitionBytes {
    type Target = [u8];

    /// The archived bytes of the whole partition
    fn deref(&self) -> &[u8] {
        match self {
            PartitionBytes::Record(read) => read,
            PartitionBytes::Folded(folded) => folded,
        }
    }
}

impl Clone for PartitionBytes {
    /// Another handle to the same bytes for a record, or a copy of a folded partition's
    fn clone(&self) -> Self {
        match self {
            PartitionBytes::Record(read) => PartitionBytes::Record(read.clone()),
            PartitionBytes::Folded(folded) => PartitionBytes::Folded(folded.clone()),
        }
    }
}

// SAFETY: both arms are `StableBytes`, and which arm a value is never changes
unsafe impl StableBytes for PartitionBytes {}

/// The boundary a record read where it lies is handed out at, the widest rkyv aligns any archived
/// type to, which every archive record starts at since
/// [item 228](../../../../docs/src/appendix/resolved/aligned-records.md)
pub const RECORD_BYTES_ALIGN: usize = 16;

/// A record's archived bytes as a walk hands them out, which may cross to another thread
/// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
///
/// A record is either where its read put it, a range of a buffer of the heap's that the read filled
/// and every other record of that read shares, or bytes of its own: a copy, or what a fold or a
/// capture made. A glommio [`ReadResult`] never leaves its executor, so a walk's reads fill heap
/// buffers instead, whose records cross with the page that hands them out.
///
/// A record keeps what the first look a walk took at it found: that its bytes validated as an
/// archived type, and where that archive's root lies. Every later look at it as that type reads it
/// where it lies, with no validation: its table's span and fold, a fold over its pieces and its page's
/// encoder
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)).
///
/// A record its read verified against the checksum the engine wrote with it ([`RecordBytes::verified`])
/// is never validated at all: its first look keeps it as the type the walk asks for, on the checksum's
/// word that these are the bytes the engine serialized as that type, at about a tenth of a validated
/// look's cost
/// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)).
/// A get and a cut read archives as their own validated types, and validate as they did.
///
/// # Invariants
///
/// **A read record is always at a [`RECORD_BYTES_ALIGN`] boundary.** [`RecordBytes::read`] is the
/// only way to make one, and it copies a record that does not lie at one, so a reader in process
/// accesses either kind where it lies.
///
/// **A read record holds its whole read buffer**, other records' bytes included, until the last
/// record of that read is dropped; a page's draw on its scan budget covers the buffer for as long as
/// the page holds any of them.
///
/// **A kept look is what validating these very bytes found**, or, for a verified record, what their
/// checksum vouches for (O225). [`RecordBytes::check`] is the only way to set one, and it validates
/// first unless the record is verified; every constructor sets none; the bytes never change
/// ([`StableBytes`]) and `held` is never assigned after a record is made; and a clone keeps it only
/// for a read record, whose clone is a handle to the same buffer. A copy of bytes of their own is
/// other bytes, at another address, and keeps none (O173).
///
/// **Only a read that verified a record's checksum makes it verified** (O225): [`RecordBytes::verified`]
/// alone sets it, which the archive map calls for a format 2 record whose checksum it checked. A
/// format 1 archive's record, and bytes a fold, a capture or an encode step made, are never verified,
/// and every look validates them as it did before O225. A clone keeps it, since a copy holds the very
/// bytes the checksum covered.
///
/// **A verified record is read as whatever type its walk asks for**, so a walk reads its table's
/// records only as that table's partition types, which its archives were written as. A record too
/// short or too misaligned for the type's root is no archive the engine wrote, and is validated, which
/// refuses it.
#[derive(Default)]
pub struct RecordBytes {
    /// What holds the bytes, private so a read record is made only by [`RecordBytes::read`]
    held: HeldBytes,
    /// What a look that validated these bytes found, private so only [`RecordBytes::check`] sets it
    /// (O173)
    kept: Option<Kept>,
    /// Whether the read that made these bytes verified them against the checksum the engine wrote with
    /// them, private so only [`RecordBytes::verified`] sets it
    /// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
    verified: bool,
}

/// What holds a [`RecordBytes`]'s bytes
#[derive(Clone)]
enum HeldBytes {
    /// A range of a heap buffer a read filled, at a sixteen byte boundary, shared with that read's
    /// other records
    Read(bytes::Bytes),
    /// Bytes of their own
    Owned(AlignedVec),
    /// An encode step's copy, in room its thread keeps, which goes back to that room when the record
    /// is dropped on that thread
    /// ([O202](../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
    Step(StepCopy),
}

impl Default for HeldBytes {
    /// No bytes, of their own
    fn default() -> Self {
        HeldBytes::Owned(AlignedVec::new())
    }
}

/// What validating a record's bytes as an archived type found: the type, and where its root lies,
/// kept with the bytes so no later look at them as that type validates them again
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
///
/// Private, and made only by [`Kept::validate`] or, for a record its read verified against its checksum,
/// [`Kept::verified`] (O225), so one that exists was found by validating the bytes it was kept with, as
/// [`CheckedRecord`]'s check was, or is vouched for by their checksum.
#[derive(Debug, Clone, Copy)]
struct Kept {
    /// The archived type the bytes validated as
    kind: TypeId,
    /// The offset of the archive's root, from the length validation saw
    root_pos: usize,
}

impl Kept {
    /// Validate bytes as an archived type, counted as a validation on a walk's path, and keep what it
    /// found
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's bytes
    fn validate<T>(bytes: &[u8]) -> Result<Kept, rkyv::rancor::Error>
    where
        T: rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
    {
        // every byte validated, the one time a look validates them, as a part of its own inside the
        // look's in a long poll a test records (O225)
        within_poll_part(PollPart::Validate, || rkyv::access::<T, rkyv::rancor::Error>(bytes))?;
        count_walk_validated(bytes.len());
        Ok(Kept {
            kind: TypeId::of::<T>(),
            root_pos: rkyv::api::root_position::<T>(bytes.len()),
        })
    }

    /// Keep bytes a read verified against the checksum the engine wrote with them as an archived type,
    /// with no validation, as what the engine serialized as that type; bytes too short or too misaligned
    /// to hold that type's root are no archive the engine wrote, and are validated, which refuses them
    /// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's bytes, verified against their checksum by the read that made them
    ///
    /// # Errors
    ///
    /// Bytes that cannot hold the type's root and do not validate as it.
    fn verified<T>(bytes: &[u8]) -> Result<Kept, rkyv::rancor::Error>
    where
        T: rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
    {
        // the root where rkyv's own access looks for it, from the length the checksum covered
        let root_pos = rkyv::api::root_position::<T>(bytes.len());
        // a root the bytes cannot hold whole, or one off its type's alignment, is no archive the engine
        // wrote: validated, which refuses it
        let fits = bytes.len() >= std::mem::size_of::<T>();
        let aligned = (bytes.as_ptr() as usize).wrapping_add(root_pos) % std::mem::align_of::<T>() == 0;
        if !fits || !aligned {
            return Self::validate::<T>(bytes);
        }
        // kept as the type its walk asks for, on the checksum's word, with no validation and no count of one
        Ok(Kept {
            kind: TypeId::of::<T>(),
            root_pos,
        })
    }

    /// Whether the bytes were found an archive of this type
    fn is<T: 'static>(&self) -> bool {
        // the very type, never one of the same layout
        self.kind == TypeId::of::<T>()
    }

    /// Read bytes as the archived type they were found to be, where they lie, with no validation
    ///
    /// # Safety
    ///
    /// `bytes` must be the very bytes [`Kept::validate`] found this of, or that a read verified against
    /// their checksum and [`Kept::verified`] kept this of (O225), unchanged since, and `T` the type it
    /// found or kept them as ([`Kept::is`]). `rkyv::access` is a check of the root's position followed
    /// by `access_pos_unchecked` at it, so this is the second half of a call that already succeeded, as
    /// [`ValidatedArchive::archived`] is; for a verified record the first half is the checksum's word that
    /// these are the bytes the engine serialized as `T`, which its walk reads only as its table's types.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes it was found of
    unsafe fn read<'b, T: rkyv::Portable>(&self, bytes: &'b [u8]) -> &'b T {
        // SAFETY: the caller's, above
        unsafe { rkyv::api::access_pos_unchecked::<T>(bytes, self.root_pos) }
    }
}

/// Read bytes as an archived type, validating them, counted as a validation on a walk's path
/// (O173)
///
/// # Arguments
///
/// * `bytes` - The record's bytes
fn validated_walked<T>(bytes: &[u8]) -> Result<&T, rkyv::rancor::Error>
where
    T: rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
{
    // validated, and counted, but kept nowhere
    let archived = rkyv::access::<T, rkyv::rancor::Error>(bytes)?;
    count_walk_validated(bytes.len());
    Ok(archived)
}

impl RecordBytes {
    /// A record where its read put it, or a copy of it if it does not lie at a sixteen byte boundary
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's range of the buffer its read filled
    #[must_use]
    pub fn read(bytes: bytes::Bytes) -> Self {
        // a record written before item 228, or by a format 1 archive, may lie anywhere: copied so
        // every reader can access it in place
        if (bytes.as_ptr() as usize) % RECORD_BYTES_ALIGN != 0 {
            let mut owned = AlignedVec::with_capacity(bytes.len());
            owned.extend_from_slice(&bytes);
            return RecordBytes {
                held: HeldBytes::Owned(owned),
                kept: None,
                verified: false,
            };
        }
        RecordBytes {
            held: HeldBytes::Read(bytes),
            kept: None,
            verified: false,
        }
    }

    /// A record its read verified against the checksum the engine wrote with it, where its read put it
    /// or a copy of it if it does not lie at a sixteen byte boundary, as [`RecordBytes::read`] makes
    /// one; a look reads it as its type with no validation
    /// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's range of the buffer its read filled, its checksum verified
    #[must_use]
    pub fn verified(bytes: bytes::Bytes) -> Self {
        // the record as any read makes it, the same bytes wherever they are held
        let mut record = Self::read(bytes);
        // and what its read found of them
        record.verified = true;
        record
    }

    /// Whether the read that made these bytes verified them against their checksum (O225)
    #[must_use]
    pub fn is_verified(&self) -> bool {
        // set only by the constructor a verified read calls
        self.verified
    }

    /// The record's bytes as a part of a range a connection's writer streams, where they lie: a read
    /// record as its range of its read's buffer, bytes of their own moved whole, neither copied nor
    /// given an owner of its own
    /// ([O175](../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part))
    #[must_use]
    pub fn into_chunk(self) -> crate::shared::protocol::peer::chunk::ChunkBytes {
        use crate::shared::protocol::peer::chunk::ChunkBytes;
        // what holds the bytes becomes the part, and what a look kept goes with the record
        match self.held {
            HeldBytes::Read(read) => ChunkBytes::Shared(read),
            HeldBytes::Owned(owned) => ChunkBytes::Framed { body: owned, at: 0 },
            // a step's copy leaves its thread's keeping: a connection's writer may free it on another
            // thread, once its frames are written (O202)
            HeldBytes::Step(copy) => ChunkBytes::Framed {
                body: copy.into_vec(),
                at: 0,
            },
        }
    }

    /// Whether these are a record where its read put it, never copied
    #[must_use]
    pub fn is_read(&self) -> bool {
        // a read record is a range of its read's buffer
        matches!(self.held, HeldBytes::Read(_))
    }

    /// Whether a look validated these bytes and kept that it did, as any type (O173)
    #[must_use]
    pub fn is_kept(&self) -> bool {
        // a look keeps what it found only when it validated
        self.kept.is_some()
    }

    /// Read the record as an archived type, validating it the first time, unless its read verified it
    /// against its checksum (O225), and keeping that it did, so every later look at it as that type
    /// reads it where it lies
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// # Errors
    ///
    /// Bytes that do not validate as the type, which keep nothing.
    pub fn check<T>(&mut self) -> Result<&T, rkyv::rancor::Error>
    where
        T: rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
    {
        // validated only if no look kept that these bytes are this type and no read verified them
        let kept = match self.kept.filter(Kept::is::<T>) {
            Some(kept) => kept,
            None => {
                // a record its read verified kept as the type on its checksum's word (O225), any other
                // validated
                let kept = if self.verified {
                    Kept::verified::<T>(self)?
                } else {
                    Kept::validate::<T>(self)?
                };
                self.kept = Some(kept);
                kept
            }
        };
        // SAFETY: `kept` was found, or kept on their verified checksum's word, of these very bytes,
        // which never change and are never replaced (this type's invariants), as `T`
        Ok(unsafe { kept.read::<T>(self) })
    }

    /// Read the record as an archived type: where it lies if a look kept that it validated as that
    /// type or its read verified it (O225), and validated otherwise, keeping nothing (O173)
    ///
    /// # Errors
    ///
    /// Bytes that do not validate as the type.
    pub fn archived<T>(&self) -> Result<&T, rkyv::rancor::Error>
    where
        T: rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
    {
        match self.kept.filter(Kept::is::<T>) {
            // SAFETY: `kept` was found of these very bytes, which never change and are never
            // replaced (this type's invariants), as `T`
            Some(kept) => Ok(unsafe { kept.read::<T>(self) }),
            // a record its read verified, read as the type on its checksum's word and kept nowhere (O225)
            None if self.verified => {
                let kept = Kept::verified::<T>(self)?;
                // SAFETY: `kept` was kept of these very bytes, which their read verified against their
                // checksum and which never change, as `T`
                Ok(unsafe { kept.read::<T>(self) })
            }
            None => validated_walked::<T>(self),
        }
    }
}

impl Clone for RecordBytes {
    /// Another handle to a read record's buffer, which keeps what a look found of it, or a copy of
    /// bytes of their own, which keeps nothing: it is other bytes (O173); either keeps whether its read
    /// verified them, since a copy holds the very bytes it verified (O225)
    fn clone(&self) -> Self {
        match &self.held {
            HeldBytes::Read(read) => RecordBytes {
                held: HeldBytes::Read(read.clone()),
                kept: self.kept,
                verified: self.verified,
            },
            HeldBytes::Owned(owned) => RecordBytes {
                held: HeldBytes::Owned(owned.clone()),
                kept: None,
                verified: self.verified,
            },
            // a copy of a step's copy is bytes of their own, which no thread keeps (O202), and no read
            // verified
            HeldBytes::Step(copy) => RecordBytes {
                held: HeldBytes::Owned(crate::server::tables::walk::aligned(copy)),
                kept: None,
                verified: false,
            },
        }
    }
}

impl From<AlignedVec> for RecordBytes {
    /// Bytes of their own, as a fold or a capture made them, which no look has validated yet and no
    /// read verified
    fn from(owned: AlignedVec) -> Self {
        RecordBytes {
            held: HeldBytes::Owned(owned),
            kept: None,
            verified: false,
        }
    }
}

impl From<StepCopy> for RecordBytes {
    /// An encode step's copy, which no look has validated yet and no read verified, its room kept by
    /// its thread once the record is dropped there (O202)
    fn from(copy: StepCopy) -> Self {
        RecordBytes {
            held: HeldBytes::Step(copy),
            kept: None,
            verified: false,
        }
    }
}

impl Deref for RecordBytes {
    type Target = [u8];

    /// The record's archived bytes, where they lie
    fn deref(&self) -> &[u8] {
        match &self.held {
            HeldBytes::Read(read) => read,
            HeldBytes::Owned(owned) => owned,
            HeldBytes::Step(copy) => copy,
        }
    }
}

impl std::fmt::Debug for RecordBytes {
    /// Its length and whether it is where its read put it, never its bytes
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RecordBytes")
            .field("len", &self.len())
            .field("read", &self.is_read())
            .finish()
    }
}

// SAFETY: a `bytes::Bytes` changes its pointer or length only through `&mut self`, which a
// `RecordBytes` never hands out, and the heap buffer behind one a read filled is never written once
// the read is done: `Bytes::from_owner` reaches it through `AsRef` alone. An `AlignedVec` moves its
// buffer only through `&mut self` too. Which arm a value is never changes.
unsafe impl StableBytes for RecordBytes {}

/// A record of a partition held resident as its archive's records, shared with a walk from the
/// archive its load validated, and keeping that it did: no look a walk takes at it validates it again
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
///
/// What it keeps comes only from [`ValidatedArchive::shared_record`], so it was found of its bytes;
/// [`SharedRecord::unkept`] keeps nothing, and every look at one validates it. A walk hands out a copy
/// of it, since its bytes are its table's and never leave its shard's thread, and the copy keeps
/// nothing. It is never cloned: a clone of bytes of their own would be a copy.
pub struct SharedRecord<B = PartitionBytes> {
    /// The archive's bytes, another handle to them, private and never handed out by `&mut`
    raw: B,
    /// What the archive's validation found of them, as an archived type, if they were validated
    kept: Option<Kept>,
}

impl SharedRecord<PartitionBytes> {
    /// A resident record no validation is kept for, which every look at it validates: a fake
    /// capture's in a test
    ///
    /// # Arguments
    ///
    /// * `raw` - The record's bytes
    #[must_use]
    pub fn unkept(raw: PartitionBytes) -> Self {
        // nothing found, so nothing kept
        SharedRecord { raw, kept: None }
    }
}

impl From<SharedRecord<ReadResult>> for SharedRecord<PartitionBytes> {
    /// The same handle to the same bytes as a partition's, keeping what their validation found
    fn from(record: SharedRecord<ReadResult>) -> Self {
        // a record's arm derefs to the very read it holds
        SharedRecord {
            raw: PartitionBytes::Record(record.raw),
            kept: record.kept,
        }
    }
}

impl<B: StableBytes> Deref for SharedRecord<B> {
    type Target = [u8];

    /// The record's archived bytes, where its load put them
    fn deref(&self) -> &[u8] {
        &self.raw
    }
}

impl<B: StableBytes> std::fmt::Debug for SharedRecord<B> {
    /// Its length, never its bytes
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SharedRecord").field("len", &self.raw.len()).finish()
    }
}

/// One record of a partition as a walk hands it to its table to read, and what an earlier look at
/// it found
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
///
/// Its fields are private, and each constructor borrows what it reads from for as long as the look
/// lives, so a look that reads a record where it lies reads the very bytes a validation found it of.
pub struct Look<'a> {
    /// What it reads, and what it knows of it
    at: LookAt<'a>,
}

/// What a [`Look`] reads
enum LookAt<'a> {
    /// A record a walk read or made, which keeps what a look that validates it finds
    Record(&'a mut RecordBytes),
    /// Bytes whose archive was validated, and what that found
    Kept(&'a [u8], Kept),
    /// Bytes no look is kept for, validated every time: a resident copy or a part's own rows
    Bytes(&'a [u8]),
}

impl<'a> Look<'a> {
    /// A look at a record a walk read or made, which keeps what it finds if it validates it
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    pub fn record(record: &'a mut RecordBytes) -> Self {
        Look {
            at: LookAt::Record(record),
        }
    }

    /// A look at a resident record shared from its validated archive, which validates nothing
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    pub fn shared<B: StableBytes>(record: &'a SharedRecord<B>) -> Self {
        // what its archive's validation found, if it was validated
        match record.kept {
            Some(kept) => Look {
                at: LookAt::Kept(&record.raw, kept),
            },
            None => Look {
                at: LookAt::Bytes(&record.raw),
            },
        }
    }

    /// A look at bytes no look is kept for, which validates them each time
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    pub fn bytes(bytes: &'a [u8]) -> Self {
        Look {
            at: LookAt::Bytes(bytes),
        }
    }

    /// The bytes it reads
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        // whatever holds them
        match &self.at {
            LookAt::Record(record) => record,
            LookAt::Kept(bytes, _) | LookAt::Bytes(bytes) => bytes,
        }
    }

    /// Read the record as an archived type: where it lies if an earlier look found it that type, and
    /// validated otherwise, which a record keeps
    ///
    /// # Errors
    ///
    /// Bytes that do not validate as the type.
    pub fn archived<T>(self) -> Result<&'a T, rkyv::rancor::Error>
    where
        T: rkyv::Portable + for<'v> CheckBytes<crate::shared::partitions::PartitionValidator<'v>> + 'static,
    {
        match self.at {
            // validated once, and kept with the record
            LookAt::Record(record) => record.check::<T>(),
            // SAFETY: `kept` was found of these very bytes by their archive's validation, as
            // `SharedRecord` and `ValidatedArchive` keep them, and they are borrowed from it unchanged
            LookAt::Kept(bytes, kept) if kept.is::<T>() => Ok(unsafe { kept.read::<T>(bytes) }),
            // nothing kept for them as this type
            LookAt::Kept(bytes, _) | LookAt::Bytes(bytes) => validated_walked::<T>(bytes),
        }
    }
}

thread_local! {
    /// The partition records this thread validated on a walk's path since it started, and their
    /// bytes: its walks' looks, their tables' folds and its pages' encoders'
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// A shard's walks and its pages' tasks all run on its executor's thread, so this is the shard's.
    static WALK_VALIDATED: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// Count one partition record validated on a walk's path, which its shard's scan figures report
/// (O173)
///
/// # Arguments
///
/// * `bytes` - The record's length
pub fn count_walk_validated(bytes: usize) {
    // one more record, and its bytes
    WALK_VALIDATED.with(|validated| {
        let (records, total) = validated.get();
        validated.set((records + 1, total.saturating_add(bytes as u64)));
    });
}

/// The partition records this thread validated on a walk's path since it started, and their bytes
/// (O173)
#[must_use]
pub fn walk_validated() -> (u64, u64) {
    // the thread's own count, as its shard reports it
    WALK_VALIDATED.with(std::cell::Cell::get)
}

/// A partition read for a get, as the table holds it
/// ([F133](../../../../docs/src/features/bounded-records.md))
///
/// Cloned only by [`Self::try_clone`], which refuses a decoded read: that holds the only copy of what it
/// decoded.
#[derive(Debug)]
pub enum PartitionRead {
    /// One whole partition: its one record, or its chain folded
    Whole(PartitionBytes),
    /// The records of a partition in pieces with no fragment over them, in sort order, each
    /// verified against its checksum and held as it lies, more than one, and each checked as the
    /// table's partition type in the loader's task, a step between each (O165); a check that failed
    /// is the last, since the loader checks no further
    Pieces(Vec<CheckedRecord>),
    /// The records of a partition in pieces read for a merge under its resident rows, each checked
    /// and then deserialized in the loader's task, a step each, and joined as they came into one
    /// partition of the table's type, its size counted; or why one could not be deserialized
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)).
    /// Also the records of a partition in pieces with fragments over them, whatever the read: its pieces
    /// decoded and joined so, then each fragment checked and folded over them, a step each, its size
    /// counted from each fragment's rows
    /// ([O228](../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    Decoded(Result<DecodedPieces, CheckRefused>),
}

impl PartitionRead {
    /// A copy of a read that holds its bytes, or none for a decoded one, which holds the only copy of what
    /// it decoded (O201)
    #[must_use]
    pub fn try_clone(&self) -> Option<Self> {
        // the bytes are shared buffers, so a copy is a refcount each
        match self {
            PartitionRead::Whole(bytes) => Some(PartitionRead::Whole(bytes.clone())),
            PartitionRead::Pieces(pieces) => Some(PartitionRead::Pieces(pieces.clone())),
            PartitionRead::Decoded(_) => None,
        }
    }

    /// The bytes of each record read, in sort order: the whole partition's alone, or every piece's;
    /// a decoded read holds no bytes, its records dropped as each was decoded
    #[must_use]
    pub fn records(&self) -> Vec<&[u8]> {
        // a whole partition is one record's bytes, folded or not
        match self {
            PartitionRead::Whole(bytes) => vec![&bytes[..]],
            PartitionRead::Pieces(pieces) => pieces.iter().map(CheckedRecord::as_bytes).collect(),
            PartitionRead::Decoded(_) => Vec::new(),
        }
    }
}

/// A partition the loader's task deserialized a piece at a time, as its table's partition type, held
/// by a task that knows no partition type
/// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
///
/// The loader joins each piece onto it through the decode its table gave the archive map, as O165's
/// check is given, and the table takes it back as its own type with [`Self::into_partition`].
pub struct DecodedPieces(Box<dyn std::any::Any>);

impl DecodedPieces {
    /// Hold a partition the loader deserialized
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    #[must_use]
    pub fn of<P: 'static>(partition: P) -> Self {
        // boxed once, and never copied after
        DecodedPieces(Box::new(partition))
    }

    /// The partition as the type it was decoded as, or none if it was decoded as another
    #[must_use]
    pub fn into_partition<P: 'static>(self) -> Option<P> {
        // only the type the decode named reads it back
        self.0.downcast::<P>().ok().map(|partition| *partition)
    }
}

impl std::fmt::Debug for DecodedPieces {
    /// That it is a decoded partition, never its rows
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DecodedPieces")
    }
}

/// An archive whose bytes were validated when they were read, and are not validated again
///
/// `rkyv::access` is the checked entry point: it runs `bytecheck` over the whole buffer
/// before it will hand back a reference into it, which is O(bytes) and has to happen before
/// anything can be sought. Holding the *reference* it returns is not possible - it borrows
/// from the buffer beside it, which is self referential - so the archive of a partition used
/// to be re-validated by every query that touched it, and a get naming one row paid for the
/// size of the partition it landed in.
///
/// This holds the bytes and the *fact* that they were validated instead. [`Self::new`] is the
/// only way to build one and it validates; [`Self::archived`] then reads without validating.
/// Nothing is validated less often in total - a corrupt archive is still caught, at the read
/// that produced it rather than at every query afterwards.
///
/// See [F4](../../../../docs/src/features/validated-archives.md).
pub struct ValidatedArchive<P, B = ReadResult> {
    /// The archived bytes, validated exactly once by [`Self::new`]
    ///
    /// Private, and never handed out by reference or by `&mut`. That is what makes the
    /// unchecked read in [`Self::archived`] sound, so it must stay that way.
    raw: B,
    /// The number of bytes validation saw, and what memory accounting charges for
    len: usize,
    /// The offset of the archives root, computed from the length validation saw
    ///
    /// Pinned here rather than recomputed per read so that the length can play no part in
    /// the safety argument: a root position derived once from validated bytes cannot drift.
    root_pos: usize,
    /// The type these bytes are an archive of
    kind: PhantomData<fn() -> P>,
}

impl<P, B: StableBytes> ValidatedArchive<P, B> {
    /// Validate a buffer of archived bytes, once
    ///
    /// ~~This is the only constructor, which is the invariant everything else here rests on.~~
    /// This is the only constructor that validates; [`Self::from_checked`] takes a record a
    /// [`CheckedRecord::check`] of this same type validated, which is the invariant everything else
    /// here rests on: every archive's bytes were validated as `P` (O165).
    /// It is also where a misaligned buffer is caught - the unchecked read below only
    /// `debug_assert!`s alignment, so in a release build nothing else would.
    ///
    /// # Arguments
    ///
    /// * `raw` - The archived bytes to validate
    pub fn new(raw: B) -> Result<Self, rkyv::rancor::Error>
    where
        P: RkyvSupport,
        for<'a> <P as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // validate every byte of this archive, which is the only time it is validated
        P::access(&raw)?;
        // record what validation saw so no later read has to derive it again
        let len = raw.len();
        let root_pos = rkyv::api::root_position::<<P as Archive>::Archived>(len);
        Ok(ValidatedArchive {
            raw,
            len,
            root_pos,
            kind: PhantomData,
        })
    }

    /// Read this archive without validating it again
    ///
    /// # Safety
    ///
    /// This is safe because [`Self::new`], or the [`CheckedRecord::check`] that
    /// [`Self::from_checked`] took, already validated these exact bytes as `P` and nothing can have
    /// changed them since. `rkyv::access` is `check_pos_with_context` followed by
    /// `access_pos_unchecked` on the same buffer and the same position, so this is the second
    /// half of a call that already succeeded. Three things keep that true, and all three are
    /// things to preserve rather than facts to rely on blindly:
    ///
    /// * ~~`new` is the only constructor~~ `new` validates, and `from_checked` takes only a record
    ///   checked as this same `P` (its `TypeId`) over the same length, so a `ValidatedArchive` that
    ///   exists was validated (O165). `CheckedRecord` keeps its bytes as privately as this does.
    ///   [`Self::from_record`] takes a walk's record only where a look kept that it validated as
    ///   `P`'s archived type, and validates it otherwise (O173); `RecordBytes` keeps its bytes and
    ///   its look as privately.
    /// * `raw` is private and is never exposed by reference or by `&mut`, so the bytes behind
    ///   it are the bytes validation saw.
    /// * [`StableBytes`] requires every deref to yield that same pointer and length.
    pub fn archived(&self) -> &<P as Archive>::Archived
    where
        P: Archive,
    {
        // SAFETY: see the note above - these bytes passed `bytecheck` in `new`, they are
        // immutable for the life of this value, and `root_pos` came from the length that
        // validation saw
        unsafe {
            rkyv::api::access_pos_unchecked::<<P as Archive>::Archived>(&self.raw, self.root_pos)
        }
    }
}

impl<P, B: StableBytes> ValidatedArchive<P, B> {
    /// The archived bytes, as validation saw them
    ///
    /// A shared slice, so nothing can change the bytes through it and the argument in
    /// [`Self::archived`] holds. What a snapshot copies an archived partition out as
    /// ([F43](../../../../docs/src/features/node-recovery.md)).
    pub fn as_bytes(&self) -> &[u8] {
        &self.raw
    }

    /// Another handle to the same validated bytes, for a scan's page that reads them off the loop
    /// rather than copying them on it (M23)
    ///
    /// A handle only derefs to a shared slice, so nothing can change the bytes through it and the
    /// argument in [`Self::archived`] holds for every handle as for this one.
    pub fn shared(&self) -> B
    where
        B: Clone,
    {
        // a buffer that never moves and never changes, shared rather than copied
        self.raw.clone()
    }

    /// Give up the validated bytes themselves, which a walk's fold hands out where they lie rather
    /// than reading them again
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    ///
    /// Taking them consumes the archive, so no unchecked read of them is left behind to outlive the
    /// argument in [`Self::archived`].
    pub fn into_raw(self) -> B {
        // the bytes validation saw, moved out whole
        self.raw
    }

    /// Another handle to the same validated bytes as a walk's record, keeping that they validated as
    /// `P`'s archived type, so no look a walk takes at them validates them again
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// Only for bytes whose clone is a handle to the very same bytes ([`SharedBytes`]): a copy is
    /// other bytes, which no validation of these found anything of.
    pub fn shared_record(&self) -> SharedRecord<B>
    where
        B: SharedBytes,
        P: Archive,
        <P as Archive>::Archived: 'static,
    {
        // the archive's validation, kept with a handle to the bytes it saw
        SharedRecord {
            raw: self.raw.clone(),
            kept: Some(Kept {
                kind: TypeId::of::<<P as Archive>::Archived>(),
                root_pos: self.root_pos,
            }),
        }
    }
}

impl<P> ValidatedArchive<P, RecordBytes> {
    /// The archive of a record a walk read, which validates nothing where a look kept that the record
    /// validated as `P`'s archived type or where its read verified it against its checksum
    /// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)),
    /// and validates it otherwise, as [`Self::new`] would
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    ///
    /// # Errors
    ///
    /// A record no look kept as the type whose bytes do not validate as it.
    pub fn from_record(mut record: RecordBytes) -> Result<Self, rkyv::rancor::Error>
    where
        P: Archive,
        <P as Archive>::Archived:
            rkyv::Portable + for<'a> CheckBytes<crate::shared::partitions::PartitionValidator<'a>> + 'static,
    {
        // validated only if no look kept that these bytes are this type
        record.check::<<P as Archive>::Archived>()?;
        let kept = record.kept.ok_or_else(|| rkyv::rancor::Error::new(CheckRefused("a checked record kept nothing".into())))?;
        let len = record.len();
        Ok(ValidatedArchive {
            raw: record,
            len,
            root_pos: kept.root_pos,
            kind: PhantomData,
        })
    }
}

impl<P, B> Resident for ValidatedArchive<P, B> {
    /// The bytes validation saw
    fn len(&self) -> usize {
        // the inherent figure, recorded once
        ValidatedArchive::len(self)
    }
}

impl<P: 'static, B: StableBytes> ValidatedArchive<P, B> {
    /// The archive of a record a task that knew no partition type checked as this one
    /// ([O165](../../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
    ///
    /// Validates nothing: it takes the root position the check found, so a get's pieces are
    /// validated in the loader's task a step at a time and made archives on the loop at no cost.
    /// Refuses a record that did not validate, with why, and one checked as another type, which
    /// only a map given another table's check could make.
    ///
    /// # Arguments
    ///
    /// * `record` - The checked record
    pub fn from_checked(record: CheckedRecord<B>) -> Result<Self, rkyv::rancor::Error> {
        let CheckedRecord { raw, check } = record;
        match check {
            // validated as this very type, over these very bytes
            Check::Valid { kind, len, root_pos } if kind == TypeId::of::<P>() && len == raw.len() => {
                Ok(ValidatedArchive {
                    raw,
                    len,
                    root_pos,
                    kind: PhantomData,
                })
            }
            // validated, but as another type, so nothing here may read it as this one
            Check::Valid { .. } => Err(rkyv::rancor::Error::new(CheckRefused(format!(
                "a record checked as another type is no archive of {}",
                std::any::type_name::<P>()
            )))),
            // it did not validate at all
            Check::Invalid(refused) => Err(rkyv::rancor::Error::new(refused)),
        }
    }

    /// This archive's record again as its check found it, a handle to the very same bytes, so a task that knows no
    /// partition type can hand it back to be made this archive with nothing validated again
    /// ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// Only for bytes whose clone is a handle to the very same bytes ([`SharedBytes`]): a copy is other bytes,
    /// which no validation of these found anything of.
    #[must_use]
    pub fn checked_again(&self) -> CheckedRecord<B>
    where
        B: SharedBytes,
    {
        // this archive's validation, kept with a handle to the bytes it saw
        CheckedRecord {
            raw: self.raw.clone(),
            check: Check::Valid {
                kind: TypeId::of::<P>(),
                len: self.len,
                root_pos: self.root_pos,
            },
        }
    }
}

/// Why a record's check refused it, kept as its message so a checked record can be cloned
#[derive(Debug, Clone)]
pub struct CheckRefused(String);

impl CheckRefused {
    /// Why a record that checked could still not be read as its type, as a decode of it said (O201)
    ///
    /// # Arguments
    ///
    /// * `error` - What refused it
    #[must_use]
    pub fn of(error: &impl std::fmt::Display) -> Self {
        // kept as its message, as a failed check keeps its own
        CheckRefused(error.to_string())
    }
}

impl std::fmt::Display for CheckRefused {
    /// What the check said
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CheckRefused {}

/// What checking a record's bytes as a type found
#[derive(Debug, Clone)]
enum Check {
    /// They validated as the type named, whose root is where validation found it
    Valid {
        /// The type they validated as
        kind: TypeId,
        /// The bytes validation saw
        len: usize,
        /// The offset of the archive's root, computed from that length
        root_pos: usize,
    },
    /// They did not validate, and this is why
    Invalid(CheckRefused),
}

/// A record checked as a partition type by a task that holds no partition type, the loader's
/// ([O165](../../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
///
/// A get's load of a partition in pieces checks each piece in the loader's task, through the check
/// its table gave the archive map, and gives its queue up between pieces, so the shard's loop is held
/// for one bounded record's validation at most. The table then makes each a [`ValidatedArchive`] by
/// [`ValidatedArchive::from_checked`], which validates nothing.
///
/// # Invariants
///
/// **[`Self::check`] is the only constructor that validates**, and [`ValidatedArchive::checked_again`] the
/// only other, which keeps an archive's own validation over a handle to its very bytes (O227). The bytes are
/// private and never handed out by `&mut`, so a record that says it validated as a type did, over the bytes it
/// holds.
#[derive(Clone)]
pub struct CheckedRecord<B = ReadResult> {
    /// The record's bytes, as its check saw them
    raw: B,
    /// What checking them found
    check: Check,
}

impl<B: StableBytes> CheckedRecord<B> {
    /// Check a record's bytes as an archive of a type, once
    ///
    /// # Arguments
    ///
    /// * `raw` - The record's bytes
    pub fn check<P>(raw: B) -> Self
    where
        P: RkyvSupport + 'static,
        for<'a> <P as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // validate every byte, which is the only time these bytes are validated
        let check = match P::access(&raw) {
            Ok(_) => {
                // record what validation saw, as a validated archive records it
                let len = raw.len();
                Check::Valid {
                    kind: TypeId::of::<P>(),
                    len,
                    root_pos: rkyv::api::root_position::<<P as Archive>::Archived>(len),
                }
            }
            // kept as its message, which the table reports as it reports any failed validation
            Err(error) => Check::Invalid(CheckRefused(error.to_string())),
        };
        CheckedRecord { raw, check }
    }

    /// Whether these bytes validated, as any type
    #[must_use]
    pub fn is_valid(&self) -> bool {
        matches!(self.check, Check::Valid { .. })
    }

    /// The record's bytes, as its check saw them
    ///
    /// A shared slice, so nothing can change the bytes through it.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.raw
    }
}

impl<B: StableBytes> std::fmt::Debug for CheckedRecord<B> {
    /// Its length and whether it validated, never its bytes
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckedRecord")
            .field("len", &self.raw.len())
            .field("valid", &self.is_valid())
            .finish()
    }
}

/// A sorted partition held where it lies: the validated archive of its one record, or of every
/// record a large one is written in, in sort order
/// ([F133](../../../../docs/src/features/bounded-records.md))
///
/// Each record was validated by its own [`ValidatedArchive::new`], so nothing here is unsafe; a
/// reader takes every piece through [`Self::pieces`], and there is no single archive to read. Never
/// empty: its constructors are the only way to build one, and both hold at least one record.
pub struct ValidatedPieces<P, B = ReadResult>(Held<P, B>);

/// How a sorted partition's records are held: one inline, as almost every partition is, or several
/// behind one allocation, so a table's map holds no wider entry for the few that are large
enum Held<P, B> {
    /// A partition of one record
    One(ValidatedArchive<P, B>),
    /// A partition in pieces: its base's archive and each piece's after it, at least two
    Many(Box<[ValidatedArchive<P, B>]>),
}

impl<P, B> ValidatedPieces<P, B> {
    /// A partition of one record
    ///
    /// # Arguments
    ///
    /// * `archive` - Its record's validated archive
    #[must_use]
    pub fn one(archive: ValidatedArchive<P, B>) -> Self {
        // held inline, with nothing allocated
        ValidatedPieces(Held::One(archive))
    }

    /// A partition of the records given, one record held as one
    ///
    /// Returns nothing for no records, which no partition is.
    ///
    /// # Arguments
    ///
    /// * `pieces` - Each record's validated archive, in sort order
    #[must_use]
    pub fn from_pieces(mut pieces: Vec<ValidatedArchive<P, B>>) -> Option<Self> {
        // one record needs no allocation of its own
        match pieces.len() {
            0 => None,
            1 => pieces.pop().map(Self::one),
            _ => Some(ValidatedPieces(Held::Many(pieces.into_boxed_slice()))),
        }
    }

    /// Every record's validated archive, in sort order, never empty
    #[must_use]
    pub fn pieces(&self) -> &[ValidatedArchive<P, B>] {
        // one record is a slice of one, borrowed in place
        match &self.0 {
            Held::One(archive) => std::slice::from_ref(archive),
            Held::Many(pieces) => pieces,
        }
    }
}

impl<P, B> Resident for ValidatedPieces<P, B> {
    /// Every record's bytes
    fn len(&self) -> usize {
        // what validation saw of each piece
        self.pieces().iter().map(ValidatedArchive::len).sum()
    }
}

impl<P, B> std::fmt::Debug for ValidatedPieces<P, B> {
    /// How many records and how many bytes, never the bytes
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValidatedPieces")
            .field("pieces", &self.pieces().len())
            .field("len", &Resident::len(self))
            .finish()
    }
}

impl<P, B> ValidatedArchive<P, B> {
    /// Get the number of archived bytes this holds
    ///
    /// Deliberately answered from the length recorded at construction rather than from the
    /// buffer, so that this needs none of the bounds reading the archive does.
    pub fn len(&self) -> usize {
        self.len
    }
}

/// Print what an archive is rather than what is in it
///
/// Derived `Debug` would bound `P` and `B` on `Debug` and would print every byte of the
/// buffer, which is not useful for a partition sized archive.
impl<P, B> std::fmt::Debug for ValidatedArchive<P, B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValidatedArchive")
            .field("len", &self.len)
            .finish()
    }
}

/// A partition that may be fully loaded into memory or accesible as an archive
///
/// The buffer an archive is held in is a type parameter rather than a [`ReadResult`]
/// because a `ReadResult` can only come from a real DMA read - its constructors are
/// private to glommio - which left this whole arm unreachable from a test or a benchmark.
/// Production never names `B`, since it defaults to the type the loader produces.
#[derive(Debug)]
pub enum MaybeLoaded<P: PartitionSupport, B = ReadResult> {
    /// A fully loaded partition
    ///
    /// Boxed, because a table's map holds this enum inline in every bucket, empty ones included,
    /// and a row inline is hundreds of bytes: a map sized for its peak held gigabytes the memory
    /// budget never counted
    /// ([Resolved #150](../../../../docs/src/appendix/resolved/inline-partition-buckets.md)).
    Loaded { partition: Box<P>, generation: u64 },
    /// An accessible but not fully loaded partition
    ///
    /// Held as its kind holds a partition in place: one archive for an unsorted one, and every
    /// record's archive for a sorted one ([F133](../../../../docs/src/features/bounded-records.md)).
    Accessible(P::Resident<B>),
}

impl<P: PartitionSupport, B> MaybeLoaded<P, B> {
    /// Get this partitions size
    pub fn size(&self) -> usize {
        match self {
            Self::Loaded { partition, .. } => partition.size(),
            Self::Accessible(archive) => archive.len(),
        }
    }

    ///  Check if this partition is evictable or not
    pub fn is_evictable(&self, flushed_generation: u64) -> bool {
        match self {
            Self::Loaded { generation, .. } => *generation <= flushed_generation,
            Self::Accessible(_) => true,
        }
    }
}

/// A row that may exist or may be a tombstone of a deleted row, which `shoal-proto` defines so a
/// client reads a partition's rows as the engine wrote them
/// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md))
pub use crate::shared::partitions::{ArchivedMaybeRow, MaybeRow};

/// The archived form of an unsorted partition: `shoal-proto`'s layout, which it archives as
pub type ArchivedUnsortedPartition<R> = ArchivedUnsortedPartitionLayout<R>;

/// The archived form of a sorted partition: `shoal-proto`'s layout over the table's sort key
pub type ArchivedSortedPartition<T> =
    ArchivedSortedPartitionLayout<<T as ShoalSortedTable>::Sort, T>;

/// A partition of an unsorted table: one row, or the tombstone of its deleted row
///
/// It archives as `shoal-proto`'s [`ArchivedUnsortedPartitionLayout`], the one archived
/// definition a client reads a scan's partitions through
/// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)). Never give it an
/// `archived =`, a `derive(..)` or a `bytecheck(..)` of rkyv's, which `as` refuses: put them on the
/// layout, and keep its fields this struct's, in this order.
#[derive(Debug, Archive, Serialize, Deserialize, DeepSizeOf)]
#[rkyv(as = ArchivedUnsortedPartitionLayout<R>)]
pub struct UnsortedPartition<R: ShoalUnsortedTable> {
    /// This partitions key
    pub key: u64,
    /// The data in this partition or the tombstone of its deleted row
    pub row: MaybeRow<R>,
    /// The size of this partition
    pub size: usize,
}

impl<R: ShoalUnsortedTable> UnsortedPartition<R> {
    /// Create a new partition
    ///
    /// # Arguments
    ///
    /// * `key` - The key to this partition
    /// * `row` - The row this partition contains
    pub fn new(key: u64, row: R) -> Self {
        // get the size of this row + 17 bytes (8 for key, 8 for size, 1 for evictable)
        let size = row.deep_size_of() + 17;
        UnsortedPartition {
            key,
            row: MaybeRow::Row(row),
            size,
        }
    }

    /// Create the tombstone of a deleted partition
    ///
    /// An unsorted partition holds exactly one row, so deleting that row cannot
    /// simply drop the partition from memory: the pre-delete copy may still be
    /// sitting in an archive, and any later read would load it back. The
    /// tombstone shadows that copy until compaction prunes it for real.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to this partition
    pub fn tombstone(key: u64) -> Self {
        // a tombstone carries no row data so it only costs its fixed overhead
        UnsortedPartition {
            key,
            row: MaybeRow::Tombstone,
            size: 17,
        }
    }

    /// Check if this partitions row has been deleted
    pub fn is_tombstoned(&self) -> bool {
        matches!(self.row, MaybeRow::Tombstone)
    }

    /// Judge a conditional write's condition against this partition's row
    ///
    /// A tombstone is no row, so a write expecting none is applied over it
    /// ([F68](../../../../docs/src/features/conditional-writes.md)).
    ///
    /// # Arguments
    ///
    /// * `condition` - What the write expects to find
    ///
    /// # Errors
    ///
    /// Returns why the write is refused if the row is not as the condition expects.
    pub fn judge(&self, condition: &WriteCondition<R>) -> Result<(), ConditionRefusal> {
        // a deleted row is judged as no row at all
        match &self.row {
            MaybeRow::Row(row) => condition.judge(Some(row)),
            MaybeRow::Tombstone => condition.judge(None),
        }
    }

    /// Get some rows from this partition
    ///
    /// Returns true if data was returned and false if it wasn't
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `found` - Where to record the row this partition answers with
    pub fn get<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &UnsortedGet<R>,
        found: &mut RowSink<'a, P>,
    ) -> bool {
        // a set that holds nothing searches the filter in a line, as a get of one row does
        self.get_by(params, &R::FilterSet::default(), found)
    }

    /// Get some rows from this partition, its get's long filter fields looked up in their set
    /// ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// Returns true if data was returned and false if it wasn't
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `set` - The get's filter held for lookup, built from its own filter
    /// * `found` - Where to record the row this partition answers with
    pub fn get_by<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &UnsortedGet<R>,
        set: &R::FilterSet,
        found: &mut RowSink<'a, P>,
    ) -> bool {
        // a get that already holds every row it asked for has nothing to take from us
        if params.limit_reached(found.len()) {
            return false;
        }
        // a deleted row has no data to return
        let MaybeRow::Row(row) = &self.row else {
            return false;
        };
        // skip any rows that don't match our filter
        if let Some(filter) = &params.filters {
            // check if this row should be filtered out
            if !R::is_filtered_by(filter, set, row) {
                // skip this row since it doesn't match our filteri
                return false;
            }
        }
        // answer with the row this partition is holding, if that is what this get asked for
        //
        // an unprojected get asks for the whole row, and a resident whole row is already the
        // answer - so it is pointed at rather than cloned
        // ([O2](../../../docs/src/appendix/optimizations.md)). A projection is a strict subset
        // of its row and still has to be built
        match P::IDENTITY {
            Some(identity) => found.push_resident(identity(row)),
            None => found.push_built(P::from_row(row)),
        }
        true
    }

    /// Fold the row a get would answer with into a total, where it lies
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `params` - The get whose row is folded
    /// * `set` - Its filter held for lookup, built from its own filter
    /// * `total` - The total so far
    ///
    /// # Errors
    ///
    /// A sum past 128 bits, or a field no aggregate may name.
    pub fn fold_by(
        &self,
        params: &UnsortedGet<R>,
        set: &R::FilterSet,
        total: &mut Partial,
    ) -> Result<(), AggregateError> {
        // a deleted row is folded into nothing
        let MaybeRow::Row(row) = &self.row else {
            return Ok(());
        };
        fold_row(params.filters.as_deref(), set, row, total)
    }

    /// Update a row in this partition
    ///
    /// Returns true if a row was updated and false if this partition has been
    /// deleted and so has nothing to update.
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    pub fn update(&mut self, update: &UnsortedUpdate<R>) -> bool {
        // a deleted row cannot be updated
        let MaybeRow::Row(row) = &mut self.row else {
            return false;
        };
        // update this rows data
        row.update(&update);
        // update the size of our row
        self.size = self.deep_size_of();
        true
    }

    /// Whether an update would grow this partition's row past a bound, a deleted row never
    /// ([`row_grows_past`], item 378)
    ///
    /// # Arguments
    ///
    /// * `update` - The update, its values swapped in and back out
    /// * `bound` - The largest row the update may leave
    ///
    /// # Errors
    ///
    /// A row whose archive cannot be written.
    pub fn grows_past(&mut self, update: &mut UnsortedUpdate<R>, bound: u64) -> Result<bool, rkyv::rancor::Error> {
        // a deleted row takes no update, so none grows it
        let MaybeRow::Row(row) = &mut self.row else {
            return Ok(false);
        };
        row_grows_past(row, &mut update.update, bound)
    }

    /// Apply an update unless it would grow this partition's row past a bound (item 378)
    ///
    /// Returns whether a row was updated, or `None` with nothing changed when the update would grow its
    /// row past the bound.
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    /// * `bound` - The largest row the update may leave, if it is held to one
    ///
    /// # Errors
    ///
    /// A row whose archive cannot be written, with nothing changed.
    pub fn update_within(&mut self, update: &mut UnsortedUpdate<R>, bound: Option<u64>) -> Result<Option<bool>, rkyv::rancor::Error> {
        // an update that would grow its row past its bound changes nothing
        if let Some(bound) = bound {
            if self.grows_past(update, bound)? {
                return Ok(None);
            }
        }
        Ok(Some(self.update(update)))
    }
}

impl<R: ShoalUnsortedTable, B: StableBytes> MaybeLoaded<UnsortedPartition<R>, B>
where
    for<'a> <R as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// Write this partition's order index entry, its live row's encoding and cover, where it lies;
    /// false for a tombstone or a table that declares no order
    /// ([F164](../../../../docs/src/features/order-index-at-apply.md))
    ///
    /// # Arguments
    ///
    /// * `key` - Where its encoding is written
    /// * `cover` - Where its covered fields' bytes are written
    ///
    /// # Errors
    ///
    /// An encoding or a cover past its bound, by name.
    pub fn order_entry(
        &self,
        key: &mut Vec<u8>,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // a live row in whichever form it is held, and a deleted one has no entry
        match self {
            MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                MaybeRow::Row(row) => row.order_entry(partition.key, key, cover),
                MaybeRow::Tombstone => Ok(false),
            },
            MaybeLoaded::Accessible(read) => {
                let access = read.archived();
                match &access.row {
                    ArchivedMaybeRow::Row(row) => R::order_entry_archived(row, access.key.to_native(), key, cover),
                    ArchivedMaybeRow::Tombstone => Ok(false),
                }
            }
        }
    }

    /// Whether this partition's live row is a key a query names beside its identity
    ///
    /// Always for a tombstone, which no query reads or writes as a row. Two keys may share an identity, a
    /// declared table's in a tablet and every other table's by its whole 64-bit hash, so a live row is held to
    /// the names by its key's name, written where it lies into a buffer the thread keeps
    /// ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md),
    /// [item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    ///
    /// # Arguments
    ///
    /// * `names` - What the query names its keys by
    pub fn is_named(&self, names: &KeyEncodings) -> bool {
        crate::shared::order::with_scratch(|key| match self.live_key_name(key) {
            // a live row's key, named or not
            Some(id) => names.names(id, key),
            // a tombstone is named by every query of its identity
            None => true,
        })
    }

    /// Write the name of this partition's live row's key, read where it lies, and return its identity; none for
    /// a tombstone ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Arguments
    ///
    /// * `out` - Where its key's name is written
    pub fn live_key_name(&self, out: &mut Vec<u8>) -> Option<u64> {
        match self {
            // a resident row's key
            MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                MaybeRow::Row(row) => {
                    row.key_name(partition.key, out);
                    Some(partition.key)
                }
                MaybeRow::Tombstone => None,
            },
            // an archived row's, where it lies
            MaybeLoaded::Accessible(read) => {
                let access = read.archived();
                match &access.row {
                    ArchivedMaybeRow::Row(row) => {
                        let id = access.key.to_native();
                        R::key_name_archived(row, id, out);
                        Some(id)
                    }
                    ArchivedMaybeRow::Tombstone => None,
                }
            }
        }
    }

    /// Get some rows from this partition
    ///
    /// Returns true if data was returned and false if it wasn't
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `found` - Where to record the row this partition answers with
    pub fn get<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &UnsortedGet<R>,
        found: &mut RowSink<'a, P>,
    ) -> bool {
        // a set that holds nothing searches the filter in a line, as a get of one row does
        self.get_by(params, &R::FilterSet::default(), found)
    }

    /// Get some rows from this partition, its get's long filter fields looked up in their set
    /// ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// Returns true if data was returned and false if it wasn't
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `set` - The get's filter held for lookup, built from its own filter
    /// * `found` - Where to record the row this partition answers with
    pub fn get_by<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &UnsortedGet<R>,
        set: &R::FilterSet,
        found: &mut RowSink<'a, P>,
    ) -> bool {
        // a get that already holds every row it asked for has nothing to take from us
        if params.limit_reached(found.len()) {
            return false;
        }
        // another key's row of this identity is not a row this get named (items 441 and 453)
        if !self.is_named(&params.names) {
            return false;
        }
        // if this row is loaded then use the get on the row
        match self {
            MaybeLoaded::Loaded { partition, .. } => partition.get_by(params, set, found),
            MaybeLoaded::Accessible(read) => {
                // access our data
                let access = read.archived();
                // a deleted row has no data to return
                let ArchivedMaybeRow::Row(archived) = &access.row else {
                    return false;
                };
                // skip any rows that don't match our filter
                if let Some(filter) = &params.filters {
                    // check if this row should be filtered out
                    if !R::is_filtered_archived_by(filter, set, archived) {
                        // skip this row since it doesn't match our filteri
                        return false;
                    }
                }
                // answer with the fields this get asked for, straight out of the archive
                //
                // an unprojected get asks for the whole row, and the whole row is already
                // sitting here in the layout the wire wants, so point at it and let the
                // response serialize it where it lies. A projection names a strict subset of
                // the rows fields, so it has no archive of its own to point at and is built
                // the way it always was
                match P::ARCHIVED_IDENTITY {
                    Some(_) => found.push_archived(archived),
                    None => found.push_built(P::from_archived(archived)),
                }
                true
            }
        }
    }

    /// Fold the row a get would answer with into a total, whether this partition is loaded or still an archive
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// The twin of [`Self::get_by`]: another key's row of a named identity is folded into nothing (item 453).
    ///
    /// # Arguments
    ///
    /// * `params` - The get whose row is folded
    /// * `set` - Its filter held for lookup, built from its own filter
    /// * `total` - The total so far
    ///
    /// # Errors
    ///
    /// A sum past 128 bits, or a field no aggregate may name.
    pub fn fold_by(
        &self,
        params: &UnsortedGet<R>,
        set: &R::FilterSet,
        total: &mut Partial,
    ) -> Result<(), AggregateError> {
        // another key's row of this identity is not a row this total is of
        if !self.is_named(&params.names) {
            return Ok(());
        }
        match self {
            MaybeLoaded::Loaded { partition, .. } => partition.fold_by(params, set, total),
            // the row is folded out of the archive, with nothing of it read into memory
            MaybeLoaded::Accessible(read) => match &read.archived().row {
                ArchivedMaybeRow::Row(row) => fold_archived::<R>(params.filters.as_deref(), set, row, total),
                ArchivedMaybeRow::Tombstone => Ok(()),
            },
        }
    }

    /// Judge a conditional write's condition against this partition's row, where it lies
    ///
    /// A partition still in the archive it was read from is judged in its archived form, so a
    /// refused write never pays to read the row into memory.
    ///
    /// # Arguments
    ///
    /// * `condition` - What the write expects to find
    ///
    /// # Errors
    ///
    /// Returns why the write is refused if the row is not as the condition expects.
    pub fn judge(&self, condition: &WriteCondition<R>) -> Result<(), ConditionRefusal> {
        // judge the row in whichever form this partition holds it
        match self {
            MaybeLoaded::Loaded { partition, .. } => partition.judge(condition),
            MaybeLoaded::Accessible(read) => match &read.archived().row {
                // a live archived row is judged without being deserialized
                ArchivedMaybeRow::Row(row) => condition.judge_archived(Some(row)),
                // a deleted row is judged as no row at all
                ArchivedMaybeRow::Tombstone => condition.judge_archived(None),
            },
        }
    }

    /// Check if this partitions row has been deleted
    pub fn is_tombstoned(&self) -> bool {
        match self {
            MaybeLoaded::Loaded { partition, .. } => partition.is_tombstoned(),
            MaybeLoaded::Accessible(read) => {
                // access our data
                let access = read.archived();
                // check if this archived row is a tombstone
                matches!(access.row, ArchivedMaybeRow::Tombstone)
            }
        }
    }

    /// Whether an update would grow this partition's row past a bound, reading an accessible partition
    /// into rows to measure it and leaving it as it lies ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// # Arguments
    ///
    /// * `update` - The update, its values swapped in and back out
    /// * `bound` - The largest row the update may leave
    ///
    /// # Errors
    ///
    /// Fails if an accessible partition's archive does not deserialize, or a row's archive cannot be
    /// written, having changed nothing.
    pub fn grows_past(&mut self, update: &mut UnsortedUpdate<R>, bound: u64) -> Result<bool, rkyv::rancor::Error> {
        match self {
            // a loaded row is measured where it lies
            MaybeLoaded::Loaded { partition, .. } => partition.grows_past(update, bound),
            // an archived row is read into rows to be measured, and left archived
            MaybeLoaded::Accessible(read) => UnsortedPartition::<R>::deserialize(&read.archived())?.grows_past(update, bound),
        }
    }

    /// Update a row in this partition unless the update would grow it past a bound
    /// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// Answers the deserialized partition if this update forced us to deserialize it, so our caller
    /// can replace their accessible partition with it, or that the update would grow its row past the
    /// bound, with nothing changed. An update held to no bound is always applied.
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply, its values swapped in and back out to measure it
    /// * `bound` - The largest row the update may leave, if it is held to one
    ///
    /// # Errors
    ///
    /// Fails if an accessible partition's archive does not deserialize, or a row's archive cannot be
    /// written, having changed nothing ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    pub fn update_bounded(
        &mut self,
        update: &mut UnsortedUpdate<R>,
        bound: Option<u64>,
    ) -> Result<Bounded<UnsortedPartition<R>>, rkyv::rancor::Error> {
        match self {
            MaybeLoaded::Loaded { partition, .. } => {
                // a loaded row is judged and updated where it lies
                match partition.update_within(update, bound)? {
                    Some(_) => Ok(Bounded::Updated(None)),
                    None => Ok(Bounded::TooLarge),
                }
            }
            MaybeLoaded::Accessible(read) => {
                // an archived row is read into rows, judged there, and replaces the archive if updated
                let mut loaded = UnsortedPartition::<R>::deserialize(&read.archived())?;
                match loaded.update_within(update, bound)? {
                    Some(_) => Ok(Bounded::Updated(Some(loaded))),
                    None => Ok(Bounded::TooLarge),
                }
            }
        }
    }

    /// Apply an update to this partition's row, reading an accessible partition into rows first
    ///
    /// Returns the partition an accessible one was read into, to replace it.
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    ///
    /// # Errors
    ///
    /// Fails if an accessible partition's archive does not deserialize, having changed nothing
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    pub fn update(
        &mut self,
        update: &UnsortedUpdate<R>,
    ) -> Result<Option<UnsortedPartition<R>>, rkyv::rancor::Error> {
        // get our row or deserialize it
        match self {
            MaybeLoaded::Loaded { partition, .. } => {
                // this row is already loaded so just update it in place
                partition.update(update);
                // we don't need to replace our wrapped row so return none
                Ok(None)
            }
            MaybeLoaded::Accessible(read) => {
                // access our data
                let access = read.archived();
                // deserialize our row
                let mut loaded = UnsortedPartition::<R>::deserialize(&access)?;
                // update this rows data
                loaded.update(&update);
                // we loaded an updated our row so return it
                Ok(Some(loaded))
            }
        }
    }

    /// Update the row of a partition that is already loaded, in place
    ///
    /// An accessible partition is left as it is: the caller reads its archive into rows first,
    /// before it commits the update, so a copy that cannot be read commits nothing
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// The partition is stamped with the generation the update was committed in, since that is
    /// the log whose compaction makes it evictable again. Leaving the stamp at its insert's let
    /// the older log's compaction evict an update that was only in the current one
    /// ([Resolved #124](../../../docs/src/appendix/resolved/unsorted-update-generation.md)).
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    /// * `generation` - The generation of the intent log the update was committed to
    pub fn update_loaded(&mut self, update: &UnsortedUpdate<R>, generation: u64) {
        // only a loaded row can be updated where it lies
        if let MaybeLoaded::Loaded {
            partition,
            generation: stamped,
        } = self
        {
            // apply the update to the row
            partition.update(update);
            // and hold the partition until the log carrying the update is archived
            *stamped = generation;
        }
    }

    /// Get the data from a loaded partition or deserialize it from an accesible one
    pub fn deserialize(self) -> Result<UnsortedPartition<R>, rkyv::rancor::Error> {
        match self {
            MaybeLoaded::Loaded { partition, .. } => Ok(*partition),
            MaybeLoaded::Accessible(read) => {
                // access our data
                let access = read.archived();
                // deserialize our row
                UnsortedPartition::<R>::deserialize(&access)
            }
        }
    }
}

impl<T: ShoalUnsortedTable> RkyvSupport for UnsortedPartition<T> {}

impl<R: ShoalUnsortedTable> PartitionSupport for UnsortedPartition<R> {
    /// A row is one record, held as its one archive
    type Resident<B> = ValidatedArchive<Self, B>;

    fn size(&self) -> usize {
        self.size
    }

    /// A row's one archive is how it is held
    fn resident<B>(archive: ValidatedArchive<Self, B>) -> Self::Resident<B> {
        archive
    }
}

#[cfg(test)]
thread_local! {
    /// How many rows this thread's recounts of sorted partitions walked, for the tests that hold a fold
    /// to a walk of its rows (item 474)
    pub(crate) static RECOUNTED_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A partition that can contain multiple sorted rows
///
/// Not `DeepSizeOf`, since its sort key need not be: it keeps its own size as its rows change,
/// each key's heap counted by [`SortKey::heap_bytes`]
/// ([Resolved #207](../../../../docs/src/appendix/resolved/sort-keys-of-any-type.md)).
///
/// It archives as `shoal-proto`'s [`ArchivedSortedPartitionLayout`] over its sort key, the one
/// archived definition a client reads a scan's partitions through
/// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)). Never give it an
/// `archived =`, a `derive(..)` or a `bytecheck(..)` of rkyv's, which `as` refuses: put them on the
/// layout, and keep its fields this struct's, in this order, `tombstones` skipped on both.
#[derive(Debug, Archive, Serialize, Deserialize)]
#[rkyv(as = ArchivedSortedPartitionLayout<T::Sort, T>)]
pub struct SortedPartition<T: ShoalSortedTable> {
    /// This partitions key
    key: u64,
    /// The data in this partition
    pub rows: BTreeMap<T::Sort, MaybeRow<T>>,
    /// The size of this partition
    size: usize,
    /// Whether this partition might have data on disk
    ///
    /// True for a partition a write started where an archive of its key could not be ruled out, false for one started
    /// where the archive map ruled it out (O210), and cleared once what disk holds of it is merged in or known absent.
    pub check_disk: bool,
    /// How many of our rows are tombstones
    ///
    /// This is never written to an archive because compaction removes deleted rows
    /// outright instead of tombstoning them, so a partition read back from disk has
    /// none. It exists only so that sweeping dead tombstones does not have to walk
    /// every row of every partition to find out there are none.
    #[rkyv(with = Skip)]
    tombstones: usize,
}

/// How many rows a piece copies between reads of the clock: a piece runs at most three rows past
/// its deadline, and a piece bounded to fewer rows never reads it
/// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
pub(crate) const PIECE_CLOCK_ROWS: usize = 4;

/// A piece of a sorted partition as an encode step takes it, its rows borrowed where the partition
/// holds them and archived as a partition of those rows alone
/// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
///
/// It archives as [`SortedPartition`] archives: its key, its rows as a tree, its size and whether it
/// may have rows on disk, in the layout's order, so its bytes are those of the partition a copy of its
/// rows makes, as `rows.rs`'s `RowsRef` writes a chunk where its rows lie.
pub struct PieceRef<'a, T: ShoalSortedTable> {
    /// The partition it is a piece of
    partition: &'a SortedPartition<T>,
    /// The sort key it starts after, none from the partition's first row
    after: Option<&'a T::Sort>,
    /// How many rows it takes
    rows: usize,
    /// Its size, counted as a copy of its rows is
    size: usize,
    /// Its last row's sort key, none for a piece of no rows
    last: Option<&'a T::Sort>,
}

impl<'a, T: ShoalSortedTable> PieceRef<'a, T> {
    /// How many rows it takes, tombstones among them
    #[must_use]
    pub fn rows(&self) -> usize {
        self.rows
    }


    /// Its size, counted as a copy of its rows is, which its bytes are set beside (O163)
    #[must_use]
    pub fn size(&self) -> usize {
        self.size
    }

    /// Its last row's sort key, where the next piece starts after
    #[must_use]
    pub fn last(&self) -> Option<&'a T::Sort> {
        self.last
    }

    /// Its rows in sort order, as many as it takes
    fn entries(&self) -> ExactRows<'a, T> {
        // the partition's rows past the cursor, no more than the piece takes
        ExactRows {
            range: self.partition.rows_after(self.after),
            left: self.rows,
        }
    }
}

/// A piece's rows in sort order, as many as it takes, which a tree is archived from knowing its length
struct ExactRows<'a, T: ShoalSortedTable> {
    /// The partition's rows past the piece's cursor
    range: std::collections::btree_map::Range<'a, T::Sort, MaybeRow<T>>,
    /// How many of them are still to come
    left: usize,
}

impl<'a, T: ShoalSortedTable> Iterator for ExactRows<'a, T> {
    type Item = (&'a T::Sort, &'a MaybeRow<T>);

    /// The next row, until the piece's count of them is reached
    fn next(&mut self) -> Option<Self::Item> {
        // none past the piece's last row
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        self.range.next()
    }

    /// Exactly the rows still to come, which the partition holds at least
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl<T: ShoalSortedTable> ExactSizeIterator for ExactRows<'_, T> {}

impl<T: ShoalSortedTable> Archive for PieceRef<'_, T>
where
    <T::Sort as Archive>::Archived: Ord,
{
    type Archived = ArchivedSortedPartitionLayout<T::Sort, T>;
    /// Where its rows' tree was written
    type Resolver = rkyv::collections::btree_map::BTreeMapResolver;

    /// Write the piece's root, as a partition of its rows alone writes its own
    ///
    /// # Arguments
    ///
    /// * `resolver` - Where its rows' tree was written
    /// * `out` - Where the root belongs
    fn resolve(&self, resolver: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        rkyv::munge::munge!(let ArchivedSortedPartitionLayout { key, rows, size, check_disk, tombstones: _ } = out);
        // its partition's key and flag, its own rows and size
        self.partition.key.resolve((), key);
        rkyv::collections::btree_map::ArchivedBTreeMap::resolve_from_len(self.rows, resolver, rows);
        self.size.resolve((), size);
        self.partition.check_disk.resolve((), check_disk);
    }
}

impl<T, S> Serialize<S> for PieceRef<'_, T>
where
    T: ShoalSortedTable + Serialize<S>,
    T::Sort: Serialize<S>,
    <T::Sort as Archive>::Archived: Ord,
    S: rkyv::rancor::Fallible + rkyv::ser::Allocator + rkyv::ser::Writer + ?Sized,
    S::Error: Source,
{
    /// Write the piece's rows as a tree, each from where its partition holds it
    ///
    /// # Arguments
    ///
    /// * `serializer` - Where they go
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        // the rows borrowed in sort order, as the partition's own tree writes them
        rkyv::collections::btree_map::ArchivedBTreeMap::<
            <T::Sort as Archive>::Archived,
            <MaybeRow<T> as Archive>::Archived,
        >::serialize_from_ordered_iter::<_, _, _, T::Sort, MaybeRow<T>, _>(self.entries(), serializer)
    }
}

impl<T: ShoalSortedTable> SortedPartition<T> {
    /// A B-tree node's bytes: eleven slots of a key and a row, and a header
    ///
    /// A `BTreeMap` keeps its entries inline in nodes of eleven slots. What a partition's
    /// tree holds beyond its rows' and keys' heap blocks is its nodes, whole, and a small
    /// partition's one node is mostly empty: on the lab 58,418 keyword partitions held about
    /// a million rows in 252 MiB of nodes, 250 bytes a row where a full slot is 112
    /// ([Resolved #196](../../../../docs/src/appendix/resolved/row-charge-undercount.md)).
    const NODE_BYTES: usize = std::mem::size_of::<(T::Sort, MaybeRow<T>)>() * 11 + 16;

    /// Create a new partition that may have rows on disk nobody has read yet (`check_disk`)
    ///
    /// What a write starts where it cannot rule out an archive of the key, which a later read merges under it.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to this partition
    pub fn new(key: u64) -> Self {
        SortedPartition {
            key,
            rows: BTreeMap::default(),
            size: 0,
            check_disk: true,
            tombstones: 0,
        }
    }

    /// Create a new partition nothing of which is on disk, so what it holds is the whole partition
    ///
    /// What a write starts where the archive map rules its key out and nothing of it is resident: every row a merge
    /// later archives of it passes through this copy first, so it stays whole once archived
    /// ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive),
    /// [Resolved #80](../../../../docs/src/appendix/resolved/never-flushed-partitions.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The key to this partition
    #[must_use]
    pub fn whole(key: u64) -> Self {
        // a new partition, with nothing left on disk to read
        SortedPartition {
            check_disk: false,
            ..Self::new(key)
        }
    }

    /// About how many nodes a tree of this many entries holds
    ///
    /// One node for any entries at all, and one more for every eight after: a node is eleven
    /// slots, and a tree grown by inserts in no particular order runs about two thirds full.
    ///
    /// # Arguments
    ///
    /// * `len` - How many entries the tree holds, tombstones included
    #[must_use]
    pub fn nodes(len: usize) -> usize {
        len.div_ceil(8)
    }

    /// What a sort key's heap costs beyond the slot its node gives it
    ///
    /// Charged once when a key enters the tree, as a row or as a tombstone, and released when
    /// it leaves; a row that becomes a tombstone keeps its key, so only the row goes
    /// ([Resolved #196](../../../../docs/src/appendix/resolved/row-charge-undercount.md)).
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key
    #[must_use]
    pub fn key_heap(sort: &T::Sort) -> usize {
        // the key reports its own heap, which for a string is what deepsize2 counted for it
        sort.heap_bytes()
    }

    /// What a live row's heap costs beyond the slot its node gives it
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    #[must_use]
    pub fn row_heap(row: &T) -> usize {
        row.deep_size_of().saturating_sub(std::mem::size_of::<T>())
    }

    /// What this partition's rows, keys and nodes take, counted from what it holds
    ///
    /// Every live row costs its heap, every tombstone the heap of the key it shadows with, and
    /// the tree its nodes. The one way a size is derived rather than maintained by delta, used
    /// where the tree was rebuilt from two copies and by the tests that pin the deltas.
    #[must_use]
    pub fn recounted(&self) -> usize {
        // every row a recount walks, counted for the tests that hold a fold to one walk (item 474)
        #[cfg(test)]
        RECOUNTED_ROWS.with(|rows| rows.set(rows.get() + self.rows.len() as u64));
        let heap: usize = self
            .rows
            .iter()
            .map(|(sort, row)| Self::entry_heap(sort, row))
            .sum();
        heap + Self::nodes(self.rows.len()) * Self::NODE_BYTES
    }

    /// What an entry's row costs beyond its slot and its key: a live row's heap, or nothing for a
    /// tombstone, which costs only the key it shadows with
    ///
    /// # Arguments
    ///
    /// * `row` - The entry
    fn row_part(row: &MaybeRow<T>) -> usize {
        // a tombstone holds no row
        match row {
            MaybeRow::Row(row) => Self::row_heap(row),
            MaybeRow::Tombstone => 0,
        }
    }

    /// What one entry costs beyond its slot: its key's heap and its row's, as a recount counts it
    ///
    /// # Arguments
    ///
    /// * `sort` - The entry's sort key
    /// * `row` - The entry
    fn entry_heap(sort: &T::Sort, row: &MaybeRow<T>) -> usize {
        // every entry keeps its key, and a live one its row
        Self::key_heap(sort) + Self::row_part(row)
    }

    /// Recount this partition's size from the rows it holds
    fn recount(&mut self) {
        self.size = self.recounted();
    }

    /// Join the next record of a partition in pieces onto the records joined so far, as the loader
    /// decodes a merge read's pieces one at a time: its rows added, all past ours, and the size kept
    /// from that record's rows alone, so no step walks more than its own piece
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    ///
    /// The first record is recounted as it comes, and each later one adds its entries' heap and the
    /// nodes they grow the tree by, so the joined partition's size is what its recount would be without
    /// a walk of it. Each row goes in at the tree's right edge, `O(log n)` a row, where [`Self::join`]
    /// builds the tree once from every record's rows. Grown so, the tree's nodes are about half full,
    /// where a built one's are full and the size model counts two thirds.
    ///
    /// # Arguments
    ///
    /// * `joined` - The records joined so far, none for the first
    /// * `later` - The next record, every row of it past theirs
    #[must_use]
    pub fn append_piece(joined: Option<Self>, mut later: Self) -> Self {
        // the first record is the partition as far as it goes, counted once
        let Some(mut joined) = joined else {
            later.recount();
            return later;
        };
        // what the next record's entries cost, each added as it goes in
        let before = joined.rows.len();
        let mut heap = 0isize;
        for (sort, row) in later.rows {
            let key = Self::key_heap(&sort).cast_signed();
            let part = Self::row_part(&row).cast_signed();
            // a key no record before held is new to the tree, and one that was replaces its row; pieces
            // never share a key, but a count that assumed so would drift if one did
            match joined.rows.insert(sort, row) {
                Some(old) => heap += part - Self::row_part(&old).cast_signed(),
                None => heap += key + part,
            }
        }
        joined.tombstones += later.tombstones;
        // and the nodes the tree grew by
        let grown = Self::node_diff(before, joined.rows.len());
        joined.size = joined.size.saturating_add_signed(heap + grown);
        joined
    }

    /// A piece of this partition: its rows past a sort key, about `bytes` of them by the piece's
    /// own count, at most `rows` of them, no more than its copy takes before `until`, and at least
    /// one, as a partition of them alone, tombstones included
    ///
    /// What one encode step of a scan's page takes of a large resident partition, so no step holds
    /// its loop for the whole partition
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop), M23),
    /// nor for 64 KiB of rows that each cost it more than a step's time holds
    /// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md)), nor for
    /// rows that cost more than its table's steps have shown: its copy ends once it has held the
    /// loop its share of a step, the clock read every [`PIECE_CLOCK_ROWS`] rows
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md)).
    ///
    /// ~~What an encode step copies on its loop.~~ Since
    /// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
    /// a step takes [`piece_ref`](Self::piece_ref)'s rows where they lie, and this copy is kept for the
    /// tests that hold a borrowed piece to the bytes it makes. It is cut as `piece_ref` cuts one: a row
    /// whose own count reaches the piece's bytes is taken alone
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)).
    ///
    /// Returns the piece, and whether rows lie past it.
    ///
    /// # Arguments
    ///
    /// * `after` - The sort key the piece starts after, none for the partition's first
    /// * `bytes` - About how much of the partition the piece takes
    /// * `rows` - The most rows the piece takes
    /// * `until` - When its copy has held its loop its share of a step, if it is timed
    #[cfg(test)]
    #[must_use]
    pub fn piece(&self, after: Option<&T::Sort>, bytes: usize, rows: usize, until: Option<Instant>) -> (Self, bool) {
        // at least one row a piece, whatever it is asked
        let most = rows.max(1);
        // the rows past the cursor, in sort order
        let mut rows = match after {
            Some(after) => self.rows.range((Bound::Excluded(after), Bound::Unbounded)),
            None => self.rows.range(..),
        };
        // a test may make every row copied cost more than its table's rows have shown (item 350)
        let slowed = crate::server::faults::piece_row_cost();
        // each row counted as the piece's own copy of it counts, its slot of a node included, and
        // the copies' heap kept for the piece's size, so no second walk counts them again
        let slot = std::mem::size_of::<(T::Sort, MaybeRow<T>)>();
        let mut taken = BTreeMap::new();
        let mut counted = 0usize;
        let mut heap = 0usize;
        let mut tombstones = 0usize;
        let mut ended_before = false;
        for (sort, row) in rows.by_ref() {
            if let Some(nanos) = slowed {
                crate::server::faults::slow_piece_row(nanos);
            }
            // a row past the piece's bytes on its own, counted where it lies as `piece_ref` counts it, is
            // taken alone, the piece ending before it unless it is the piece's first (item 377)
            let lying = slot
                + Self::key_heap(sort)
                + match row {
                    MaybeRow::Row(row) => Self::row_heap(row),
                    MaybeRow::Tombstone => 0,
                };
            if !taken.is_empty() && lying >= bytes {
                ended_before = true;
                break;
            }
            // the row copied, then counted by its copy's heap
            let sort = sort.clone();
            let key_heap = Self::key_heap(&sort);
            let (row, row_heap) = match row {
                MaybeRow::Row(row) => {
                    let row = row.clone();
                    let row_heap = Self::row_heap(&row);
                    (MaybeRow::Row(row), row_heap)
                }
                MaybeRow::Tombstone => {
                    tombstones += 1;
                    (MaybeRow::Tombstone, 0)
                }
            };
            heap += key_heap + row_heap;
            counted += slot + key_heap + row_heap;
            taken.insert(sort, row);
            // a piece ends at its bytes or its rows, whichever it reaches first
            if counted >= bytes || taken.len() >= most {
                break;
            }
            // or once its copy has held its loop its share of a step, the clock read every few rows
            if taken.len() % PIECE_CLOCK_ROWS == 0 && until.is_some_and(|until| Instant::now() >= until) {
                break;
            }
        }
        // whether any row is left for the next piece, the one it ended before among them
        let more = ended_before || rows.next().is_some();
        // its size counted as `recounted` counts it, from the heap its copies hold and its nodes
        let size = heap + Self::nodes(taken.len()) * Self::NODE_BYTES;
        let piece = SortedPartition {
            key: self.key,
            rows: taken,
            size,
            check_disk: self.check_disk,
            tombstones,
        };
        debug_assert_eq!(piece.size, piece.recounted(), "a piece's size is its rows' recount");
        (piece, more)
    }

    /// The rows past a cursor a piece takes, as [`piece`](Self::piece) cuts one, borrowed where this
    /// partition holds them rather than copied
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    ///
    /// The piece archives as a partition of those rows alone, the bytes [`piece`](Self::piece)'s copy
    /// serializes to, so an encode step writes it without cloning a row or building a tree on its
    /// loop. Each row is counted where it lies, its slot of a node included, which is what a copy of
    /// it counts for a row holding no spare capacity, as every row a write decoded holds. The cut is
    /// [`piece`](Self::piece)'s: its bytes, its rows, and its deadline, the clock read every
    /// [`PIECE_CLOCK_ROWS`] rows; the piece's serialization follows its cut.
    ///
    /// A row whose own count reaches the piece's bytes is taken alone: a piece ends before it unless
    /// it is the piece's first row. A lone live row's piece is what a page's fold hands out where it
    /// lies, never deserialized and written again, so its page holds the row once
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)).
    ///
    /// Returns the piece, and whether any row is left past it.
    ///
    /// # Arguments
    ///
    /// * `after` - The sort key the piece starts after, none for the partition's first
    /// * `bytes` - About how much of the partition the piece takes
    /// * `rows` - The most rows the piece takes
    /// * `until` - When its cut has held its loop its share of a step, if it is timed
    #[must_use]
    pub fn piece_ref<'a>(
        &'a self,
        after: Option<&'a T::Sort>,
        bytes: usize,
        rows: usize,
        until: Option<Instant>,
    ) -> (PieceRef<'a, T>, bool) {
        // at least one row a piece, whatever it is asked
        let most = rows.max(1);
        // the rows past the cursor, in sort order
        let mut range = self.rows_after(after);
        // a test may make every row taken cost more than its table's rows have shown (item 350)
        let slowed = crate::server::faults::piece_row_cost();
        // each row counted where it lies, its slot of a node included, as a copy of it is counted
        let slot = std::mem::size_of::<(T::Sort, MaybeRow<T>)>();
        let mut taken = 0usize;
        let mut counted = 0usize;
        let mut heap = 0usize;
        let mut last = None;
        let mut ended_before = false;
        for (sort, row) in range.by_ref() {
            if let Some(nanos) = slowed {
                crate::server::faults::slow_piece_row(nanos);
            }
            // the row's heap and its key's, a tombstone holding none of its own
            let key_heap = Self::key_heap(sort);
            let row_heap = match row {
                MaybeRow::Row(row) => Self::row_heap(row),
                MaybeRow::Tombstone => 0,
            };
            // a row past the piece's bytes on its own is taken alone, the piece ending before it
            // unless it is the piece's first (item 377)
            if taken > 0 && slot + key_heap + row_heap >= bytes {
                ended_before = true;
                break;
            }
            heap += key_heap + row_heap;
            counted += slot + key_heap + row_heap;
            taken += 1;
            last = Some(sort);
            // a piece ends at its bytes or its rows, whichever it reaches first
            if counted >= bytes || taken >= most {
                break;
            }
            // or once its cut has held its loop its share of a step, the clock read every few rows
            if taken.is_multiple_of(PIECE_CLOCK_ROWS) && until.is_some_and(|until| Instant::now() >= until) {
                break;
            }
        }
        // whether any row is left for the next piece, the one it ended before among them
        let more = ended_before || range.next().is_some();
        // its size counted as `recounted` counts a copy of it, from its rows' heap and its nodes
        let size = heap + Self::nodes(taken) * Self::NODE_BYTES;
        let piece = PieceRef {
            partition: self,
            after,
            rows: taken,
            size,
            last,
        };
        (piece, more)
    }

    /// The rows past a cursor in sort order, every row for none
    ///
    /// # Arguments
    ///
    /// * `after` - The sort key the rows start after, none for the partition's first
    fn rows_after<'a>(&'a self, after: Option<&T::Sort>) -> std::collections::btree_map::Range<'a, T::Sort, MaybeRow<T>> {
        // past the cursor, or from the first row
        match after {
            Some(after) => self.rows.range((Bound::Excluded(after), Bound::Unbounded)),
            None => self.rows.range(..),
        }
    }

    /// What the tree's nodes cost after an entry is added or removed
    ///
    /// # Arguments
    ///
    /// * `before` - How many entries the tree held
    /// * `after` - How many it holds now
    fn node_diff(before: usize, after: usize) -> isize {
        (Self::nodes(after) * Self::NODE_BYTES).cast_signed()
            - (Self::nodes(before) * Self::NODE_BYTES).cast_signed()
    }

    /// add a new row to this partition
    ///
    /// # Arguments
    ///
    /// * `row` - The row to insert
    pub fn insert(&mut self, row: T) -> (isize, ResponseAction<T>) {
        hotpath::measure_block!("SortedPartition::insert", {
            // get this rows sort key
            let sort_key = row.get_sort();
            // calculate the heap our new row takes, and its key's if it is new to the tree
            let row_size = Self::row_heap(&row);
            let key_size = Self::key_heap(&sort_key);
            let len = self.rows.len();
            // add this row wrapped in MaybeRow::Row
            let diff = match self.rows.insert(sort_key, MaybeRow::Row(row)) {
                // we replaced an existing row so find the delta in size; the key was there
                Some(MaybeRow::Row(replaced)) => {
                    // calculate our old rows size
                    let old_size = Self::row_heap(&replaced);
                    // calculate the diff in sizes
                    row_size.cast_signed() - old_size.cast_signed()
                }
                // this row was deleted and is now back, so it is no longer a tombstone; the
                // key stayed in the tree with the tombstone and is charged already
                Some(MaybeRow::Tombstone) => {
                    self.tombstones -= 1;
                    row_size.cast_signed()
                }
                // this is a brand new row, a new key in the tree, and perhaps a new node
                None => (row_size + key_size).cast_signed() + Self::node_diff(len, len + 1),
            };
            // adjust this partitions size correctly
            self.size = self.size.saturating_add_signed(diff);
            // respond that we inserted a row
            (diff, ResponseAction::Insert(true))
        })
    }

    /// Seek a live row in this partition by its sort key
    ///
    /// A tombstone is a row that was deleted, so it is a miss here rather than something
    /// the caller has to remember to check for.
    ///
    /// # Arguments
    ///
    /// * `sort_key` - The sort key of the row to seek
    fn live_row(&self, sort_key: &T::Sort) -> Option<&T> {
        // only a live row is a row we hold
        match self.rows.get(sort_key) {
            Some(MaybeRow::Row(row)) => Some(row),
            Some(MaybeRow::Tombstone) | None => None,
        }
    }

    /// Iterate over the live rows of this partition whose sort key falls inside a range
    ///
    /// The caller has already checked that the range can contain a key, because
    /// `BTreeMap::range` panics on one that cannot.
    ///
    /// # Arguments
    ///
    /// * `range` - The range of sort keys to walk
    fn live_rows_in_range<'a>(
        &'a self,
        range: &'a SortRange<T::Sort>,
    ) -> impl Iterator<Item = &'a T> {
        // seek to this ranges lower bound and walk in sort order until its upper one
        self.rows
            .range(range.bounds())
            .filter_map(|(_, row)| match row {
                MaybeRow::Row(row) => Some(row),
                MaybeRow::Tombstone => None,
            })
    }

    /// Collect the rows a scan visited into a gets response
    ///
    /// The three ways a get can select rows differ only in which rows they visit, so the
    /// filtering, the limit check, and the push live here once instead of once per arm.
    ///
    /// The limit is checked against `found` before a row is pushed rather than after,
    /// because `found` is shared by every partition a get touches. Checking after the
    /// push hands back one extra row for every partition past the one that filled the
    /// limit, and hands back a row at all for a get whose limit was already full when it
    /// got here.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters of the get these rows were visited for
    /// * `set` - The get's filter held for lookup, built from its own filter (O207)
    /// * `rows` - The rows this gets selection visited, in sort order
    /// * `found` - Where to record the rows this partition answers with
    fn collect_rows<'a, P: ShoalProjection<Row = T>, I: Iterator<Item = &'a T>>(
        params: &SortedGet<T>,
        set: &T::FilterSet,
        rows: I,
        found: &mut RowSink<'a, P>,
    ) where
        T: 'a,
    {
        hotpath::measure_block!("SortedPartition::collect_rows", {
            // whether this get can answer with the rows themselves, decided once for the scan
            // rather than once per row so the branch is hoisted out of the loop
            let identity = P::IDENTITY;
            // visit the rows this get selected until we hold as many as it asked for
            for row in rows {
                // stop scanning once we hold every row this get asked for
                if params.limit_reached(found.len()) {
                    break;
                }
                // skip any rows that don't match our filter
                if let Some(filter) = &params.filters {
                    // check if this row should be filtered out
                    if !T::is_filtered_by(filter, set, row) {
                        // skip this row since it doesn't match our filter
                        continue;
                    }
                }
                // answer with the row this partition is holding, if that is what this get asked
                // for
                //
                // an unprojected get asks for the whole row, and a resident whole row is already
                // the answer - so it is pointed at rather than cloned
                // ([O2](../../../docs/src/appendix/optimizations.md))
                match identity {
                    Some(identity) => found.push_resident(identity(row)),
                    None => found.push_built(P::from_row(row)),
                }
            }
        })
    }

    /// Check whether any of the rows a scan visited survives an exists filters
    ///
    /// This is the twin of [`Self::collect_rows`] and is shared by the same three arms for
    /// the same reason.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters of the exists these rows were visited for
    /// * `set` - The exists' filter held for lookup, built from its own filter (O207)
    /// * `rows` - The rows this exists selection visited, in sort order
    fn any_row<'a, I: Iterator<Item = &'a T>>(params: &SortedExists<T>, set: &T::FilterSet, rows: I) -> bool
    where
        T: 'a,
    {
        // visit the rows this exists selected until one of them survives our filters
        for row in rows {
            // skip any rows that don't match our filter
            if let Some(filter) = &params.filters {
                // check if this row should be filtered out
                if !T::is_filtered_by(filter, set, row) {
                    // skip this row since it doesn't match our filter
                    continue;
                }
            }
            // we hold one of the rows this exists asked about
            return true;
        }
        // we hold none of the rows this exists asked about
        false
    }

    /// Get some rows from this partition
    ///
    /// A get naming sort keys is asking for those rows and no others, so each of them is
    /// sought in our tree rather than walked to. The keys are sought in the order they
    /// were given, which is sort order because `normalize_sort_keys` put them in it when
    /// this query entered the server. A get bounding them by a range seeks to that ranges
    /// lower bound and walks until its upper one, which is why paging costs a page rather
    /// than a partition. A get selecting every row walks all of them.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `found` - Where to record the rows this partition answers with
    pub fn get<'a, P: ShoalProjection<Row = T>>(
        &'a self,
        params: &'a SortedGet<T>,
        found: &mut RowSink<'a, P>,
    ) {
        // a set that holds nothing searches the filter in a line
        self.get_by(params, &T::FilterSet::default(), found);
    }

    /// Get some rows from this partition, its get's long filter fields looked up in their set
    /// ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `set` - The get's filter held for lookup, built from its own filter
    /// * `found` - Where to record the rows this partition answers with
    pub fn get_by<'a, P: ShoalProjection<Row = T>>(
        &'a self,
        params: &'a SortedGet<T>,
        set: &T::FilterSet,
        found: &mut RowSink<'a, P>,
    ) {
        hotpath::measure_block!("SortedPartition::get", {
            // visit the rows this get selected, however it chose to select them
            match &params.sort_select {
                // this get asked for the whole partition, so walk it (tombstones are skipped)
                SortSelect::All => Self::collect_rows(params, set, self.live_row_values(), found),
                // this get named its rows, so seek each of them instead of walking to it
                SortSelect::Keys(keys) => {
                    let rows = keys.iter().filter_map(|sort_key| self.live_row(sort_key));
                    Self::collect_rows(params, set, rows, found);
                }
                // this get bounded its rows, so seek to the lower bound and walk to the upper one
                SortSelect::Range(range) => {
                    // a range that cannot contain a key holds no rows, and would panic the seek
                    if range.is_empty() {
                        return;
                    }
                    Self::collect_rows(params, set, self.live_rows_in_range(range), found);
                }
            }
        })
    }

    /// Fold the rows a get would answer with into a total, where they lie
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// The twin of [`Self::get_by`], which selects its rows exactly the same three ways.
    ///
    /// # Arguments
    ///
    /// * `params` - The get whose rows are folded
    /// * `set` - Its filter held for lookup, built from its own filter
    /// * `total` - The total so far
    ///
    /// # Errors
    ///
    /// A sum past 128 bits, or a field no aggregate may name.
    pub fn fold_by(&self, params: &SortedGet<T>, set: &T::FilterSet, total: &mut Partial) -> Result<(), AggregateError> {
        let filters = params.filters.as_deref();
        let mut fold = |row: &T| fold_row(filters, set, row, total);
        match &params.sort_select {
            // every live row
            SortSelect::All => self.live_row_values().try_for_each(&mut fold),
            // each row named, sought rather than walked to
            SortSelect::Keys(keys) => keys.iter().filter_map(|key| self.live_row(key)).try_for_each(&mut fold),
            // a range that cannot contain a key holds no rows, and would panic the seek
            SortSelect::Range(range) if range.is_empty() => Ok(()),
            SortSelect::Range(range) => self.live_rows_in_range(range).try_for_each(&mut fold),
        }
    }

    /// Check if any of the rows this exists selected are in this partition
    ///
    /// This is the twin of [`Self::get`] and selects its rows exactly the same three ways.
    /// An exists selecting every row is asking whether this partition holds any row at all,
    /// which is what it has always answered.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to check for rows
    pub fn exists(&self, params: &SortedExists<T>) -> bool {
        // a set that holds nothing searches the filter in a line
        self.exists_by(params, &T::FilterSet::default())
    }

    /// Check if any of the rows this exists selected are in this partition, its long filter fields
    /// looked up in their set ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to check for rows
    /// * `set` - The exists' filter held for lookup, built from its own filter
    pub fn exists_by(&self, params: &SortedExists<T>, set: &T::FilterSet) -> bool {
        // visit the rows this exists selected, however it chose to select them
        match &params.sort_select {
            // this exists asks about this partition and not about any row in particular
            SortSelect::All => Self::any_row(params, set, self.live_row_values()),
            // this exists named its rows, so seek each of them instead of walking to it
            SortSelect::Keys(keys) => {
                let rows = keys.iter().filter_map(|sort_key| self.live_row(sort_key));
                Self::any_row(params, set, rows)
            }
            // this exists bounded its rows, so seek to the lower bound and walk to the upper
            SortSelect::Range(range) => {
                // a range that cannot contain a key holds no rows, and would panic the seek
                if range.is_empty() {
                    return false;
                }
                Self::any_row(params, set, self.live_rows_in_range(range))
            }
        }
    }

    /// Remove a row from this partition
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key of the row to delete
    /// Remove a row from this partition by replacing it with a tombstone
    ///
    /// Only inserts a tombstone if the row currently exists as a Row variant.
    /// Returns None if the row doesn't exist or is already a tombstone.
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key of the row to delete
    pub fn remove(&mut self, sort: &T::Sort) -> Option<(usize, T)> {
        // only tombstone if the row actually exists
        if !matches!(self.rows.get(sort), Some(MaybeRow::Row(_))) {
            return None;
        }
        // replace the row with a tombstone
        match self.rows.insert(sort.clone(), MaybeRow::Tombstone) {
            Some(MaybeRow::Row(removed)) => {
                // calculate the heap of the row we removed; its key and slot stay
                let row_size = Self::row_heap(&removed);
                // decrement our partitions size with this estimate
                self.size = self.size.saturating_sub(row_size);
                // track that we are now shadowing a row with a tombstone
                self.tombstones += 1;
                Some((row_size, removed))
            }
            // SAFETY: we checked above that the row exists as Row
            _ => unreachable!(),
        }
    }

    /// Put back a row [`Self::remove`] took out, undoing it exactly
    ///
    /// Only for a delete whose commit failed: the row was taken out to learn that it existed,
    /// and the delete that took it never reached the log, so the row goes back with the size and
    /// the tombstone count it had ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key the row was removed from
    /// * `row` - The row `remove` handed back
    /// * `row_size` - The size `remove` handed back with it
    pub fn restore(&mut self, sort: T::Sort, row: T, row_size: usize) {
        // replace the tombstone remove left with the row it shadowed
        self.rows.insert(sort, MaybeRow::Row(row));
        // count its size again
        self.size = self.size.saturating_add(row_size);
        // and stop counting the tombstone that is gone
        self.tombstones = self.tombstones.saturating_sub(1);
    }

    /// Get a live row to change, leaving it as it is until the caller changes it
    ///
    /// Lets an update be committed between finding its row and applying to it, in one lookup
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key of the row
    pub fn live_row_mut(&mut self, sort: &T::Sort) -> Option<&mut T> {
        // tombstones and missing rows can't be changed
        match self.rows.get_mut(sort) {
            Some(MaybeRow::Row(row)) => Some(row),
            Some(MaybeRow::Tombstone) | None => None,
        }
    }

    /// Apply an update to one row, returning the change in its size
    ///
    /// The caller adds the change to its partition with [`Self::resize`] once it has let go of
    /// the row.
    ///
    /// # Arguments
    ///
    /// * `row` - The row to update
    /// * `update` - The update to apply
    pub fn update_row(row: &mut T, update: &SortedUpdate<T>) -> isize {
        // measure old size; the inline part is the slot's and does not move
        let old_size = Self::row_heap(row);
        // update our row
        row.update(update);
        // measure new size and compute diff
        let new_size = Self::row_heap(row);
        new_size.cast_signed() - old_size.cast_signed()
    }

    /// Add a change in size to this partition
    ///
    /// # Arguments
    ///
    /// * `diff` - The signed change in size
    pub fn resize(&mut self, diff: isize) {
        self.size = self.size.saturating_add_signed(diff);
    }

    /// Insert a tombstone for a sort key unconditionally
    ///
    /// Used during intent replay where we need tombstones to overlay
    /// partition data that may be loaded from disk later.
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key to tombstone
    pub fn tombstone(&mut self, sort: &T::Sort) -> isize {
        let len = self.rows.len();
        match self.rows.insert(sort.clone(), MaybeRow::Tombstone) {
            Some(MaybeRow::Row(removed)) => {
                let row_size = Self::row_heap(&removed);
                self.size = self.size.saturating_sub(row_size);
                // track that we are now shadowing a row with a tombstone
                self.tombstones += 1;
                -(row_size as isize)
            }
            // this key had nothing in memory, so our tombstone is shadowing disk, and its key
            // is new to the tree, and perhaps a node with it
            None => {
                self.tombstones += 1;
                let diff = Self::key_heap(sort).cast_signed() + Self::node_diff(len, len + 1);
                self.size = self.size.saturating_add_signed(diff);
                diff
            }
            // this key was already tombstoned
            Some(MaybeRow::Tombstone) => 0,
        }
    }

    /// Merge a copy of this partition that was read from an archive into this one
    ///
    /// The disk copy becomes the base and our rows are replayed on top of it, since
    /// memory is always the newer of the two. `BTreeMap::extend` overwrites on a key
    /// collision, so an in memory tombstone still shadows the archived row it hides.
    ///
    /// This is the one place a partitions size is recomputed instead of maintained by
    /// delta. Neither input describes what we end up holding: the disk copy's size
    /// counts none of our in memory rows and ours counts none of the archived ones,
    /// and only the rows themselves say which of the two won each key.
    ///
    /// # Arguments
    ///
    /// * `disk` - The copy of this partition that was read from an archive
    pub fn merge_from_disk(&mut self, disk: Self) {
        // keep our in memory rows to the side and make the disk copy our base
        let memory = std::mem::replace(self, disk);
        // replay our in memory rows ontop of the disk copy
        self.rows.extend(memory.rows.into_iter());
        // archives never contain tombstones so only our in memory ones survived
        self.tombstones = memory.tombstones;
        // the union of both copies is what we hold now, so recount our size from the
        // entries we ended up with, as every other path charges them
        self.recount();
        // we just merged in the full disk copy so there is nothing left to load
        self.check_disk = false;
    }

    /// Merge a copy of this partition the loader decoded from its pieces under the rows this one
    /// holds, its size kept by each of our rows' delta from the copy's count rather than recounted
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    ///
    /// Leaves what [`Self::merge_from_disk`] leaves, rows, tombstones and size alike, for a disk copy
    /// whose size is its recount, as one [`Self::append_piece`] joined is. Its cost is our rows', each
    /// replayed over the copy, and never a walk of the copy, which `merge_from_disk`'s recount is.
    ///
    /// # Arguments
    ///
    /// * `disk` - The copy of this partition its pieces were decoded into, its size counted
    pub fn merge_counted(&mut self, disk: Self) {
        // keep our in memory rows to the side and make the disk copy our base
        let memory = std::mem::replace(self, disk);
        // the copy's entries' heap is its count less its nodes
        let before = self.rows.len();
        let nodes = (Self::nodes(before) * Self::NODE_BYTES).cast_signed();
        let mut heap = self.size.cast_signed() - nodes;
        // replay our in memory rows ontop of the disk copy, memory being the newer: a row or a tombstone
        // over an archived row replaces only its row, and one at a key the archive lacks adds its key too
        for (sort, row) in memory.rows {
            let key = Self::key_heap(&sort).cast_signed();
            let part = Self::row_part(&row).cast_signed();
            match self.rows.insert(sort, row) {
                Some(old) => heap += part - Self::row_part(&old).cast_signed(),
                None => heap += key + part,
            }
        }
        // archives never contain tombstones so only our in memory ones survived
        self.tombstones = memory.tombstones;
        // the union's entries and the nodes they take, as a recount would find them
        let size = heap + (Self::nodes(self.rows.len()) * Self::NODE_BYTES).cast_signed();
        self.size = usize::try_from(size).unwrap_or(0);
        // we just merged in the full disk copy so there is nothing left to load
        self.check_disk = false;
    }

    /// Fold a fragment over a copy of this partition the loader joined from its pieces, the fragment being the
    /// newer, its size kept by each of the fragment's rows' delta from the copy's count rather than recounted, as the
    /// loader folds a get's chain of pieces a fragment a step
    /// ([O228](../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    ///
    /// Leaves what [`Self::fold_fragments`] leaves, rows, tombstones and size alike, for a copy that holds no
    /// tombstone and whose size is its recount, as one [`Self::append_piece`] joined from pieces is: no piece holds
    /// a tombstone, and a fragment's row replaces ours and its tombstone removes ours outright, so none is left to
    /// drop. Its cost is the fragment's rows, each folded into the copy, and never a walk of the copy, which
    /// `fold_fragments`' sweep and recount are.
    ///
    /// # Arguments
    ///
    /// * `fragment` - The fragment, as `IntentReadSupport::fragment` built it
    pub fn fold_counted(&mut self, fragment: Self) {
        // the copy's entries' heap is its count less its nodes
        let before = self.rows.len();
        let nodes = (Self::nodes(before) * Self::NODE_BYTES).cast_signed();
        let mut heap = self.size.cast_signed() - nodes;
        // every row the fragment wrote replaces ours or adds its key, and every delete removes ours with its key
        for (sort, row) in fragment.rows {
            match row {
                MaybeRow::Row(row) => {
                    let row = MaybeRow::Row(row);
                    let key = Self::key_heap(&sort).cast_signed();
                    let part = Self::row_part(&row).cast_signed();
                    // a key we hold keeps our copy of it, so only its row changes
                    match self.rows.insert(sort, row) {
                        Some(old) => heap += part - Self::row_part(&old).cast_signed(),
                        None => heap += key + part,
                    }
                }
                MaybeRow::Tombstone => {
                    // the key we held goes with its row, counted as we held it
                    if let Some((key, old)) = self.rows.remove_entry(&sort) {
                        heap -= (Self::key_heap(&key) + Self::row_part(&old)).cast_signed();
                    }
                }
            }
        }
        // the copy's entries and the nodes they take, as a recount would find them
        let size = heap + (Self::nodes(self.rows.len()) * Self::NODE_BYTES).cast_signed();
        self.size = usize::try_from(size).unwrap_or(0);
    }

    /// Fold a fragment of this partition over it, the fragment being the newer
    ///
    /// A fragment's rows replace ours and its tombstones remove ours outright, so what is left
    /// is a partition as an archive holds it: no tombstone survives a fold, and a folded base
    /// can be written whole or merged as one read from disk
    /// ([F61](../../../../docs/src/features/fragmented-partitions.md)).
    ///
    /// # Arguments
    ///
    /// * `fragment` - The fragment, as `IntentReadSupport::fragment` built it
    pub fn fold_fragment(&mut self, fragment: Self) {
        // one fragment is a fold of one
        self.fold_fragments(vec![fragment]);
    }

    /// Fold several records over this partition in one pass, oldest first: each one's rows as
    /// [`SortedPartition::fold_fragment`] folds them, then the tombstones dropped and the size
    /// recounted once for them all
    ///
    /// A merge's load folds a partition's pieces, then its fragments, over its base. A fold a record
    /// dropped the tombstones and recounted the whole partition at each, so a partition in 945
    /// records was walked about 470 times
    /// ([item 474](../../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md)). Folding
    /// them together leaves what folding them in turn left: a later row replaces an earlier one at its
    /// key, a later tombstone removes it, and no tombstone survives.
    ///
    /// # Arguments
    ///
    /// * `fragments` - The records, its pieces in sort order and then its fragments oldest first
    pub fn fold_fragments(&mut self, fragments: Vec<Self>) {
        // every row each wrote replaces ours and every delete removes ours, oldest first
        for fragment in fragments {
            for (sort, row) in fragment.rows {
                match row {
                    MaybeRow::Row(row) => {
                        self.rows.insert(sort, MaybeRow::Row(row));
                    }
                    MaybeRow::Tombstone => {
                        self.rows.remove(&sort);
                    }
                }
            }
        }
        // a base from disk holds no tombstones and a fold leaves none
        self.rows.retain(|_, row| matches!(row, MaybeRow::Row(_)));
        self.tombstones = 0;
        // the size is the live entries', recounted once as a merge from disk does
        self.recount();
    }
    /// Drop every tombstone in this partition and return how many were dropped
    ///
    /// A tombstone shadows a row that may still be in an archive, so this may only
    /// be called once every delete this partition has issued has been compacted -
    /// at that point the archive no longer holds those rows and there is nothing
    /// left to shadow. Dropping one early resurrects the row it was hiding.
    pub fn drop_tombstones(&mut self) -> usize {
        // bail out early if we have nothing to sweep
        if self.tombstones == 0 {
            return 0;
        }
        // only keep rows that still hold data, releasing the keys the tombstones held and
        // the nodes the tree no longer needs
        let len = self.rows.len();
        let mut released = 0;
        self.rows.retain(|sort, row| {
            let live = matches!(row, MaybeRow::Row(_));
            if !live {
                released += Self::key_heap(sort);
            }
            live
        });
        let diff = Self::node_diff(len, self.rows.len()) - released.cast_signed();
        self.size = self.size.saturating_add_signed(diff);
        // our tombstones are all gone now
        std::mem::take(&mut self.tombstones)
    }

    /// Drop every tombstone this partition holds, whatever its count of them says
    ///
    /// The count is never archived, so a partition read back from its bytes counts none and
    /// [`Self::drop_tombstones`] would leave its tombstones in place. A walk hands out a copy of a
    /// partition with its live rows alone, made from such bytes
    /// ([F87](../../../../docs/src/features/tablet-walk.md)), and never one the table keeps.
    pub fn strip_tombstones(&mut self) {
        // only rows that still hold data are kept
        self.rows.retain(|_, row| matches!(row, MaybeRow::Row(_)));
        // none are left, and what the partition holds is counted again
        self.tombstones = 0;
        self.recount();
    }

    /// Update a row in this partition
    ///
    /// Returns `Some(diff)` with the change in memory usage if the row was
    /// found and updated, or `None` if the row does not exist.
    pub fn update(&mut self, update: &SortedUpdate<T>) -> Option<isize> {
        // get the row to update, if it is live
        let row = self.live_row_mut(&update.sort_key)?;
        // apply our update to it
        let diff = Self::update_row(row, update);
        // adjust this partitions size correctly
        self.resize(diff);
        Some(diff)
    }

    /// Whether an update would grow the row at its sort key past a bound, a missing or deleted row never
    /// ([`row_grows_past`], [item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// # Arguments
    ///
    /// * `update` - The update, its values swapped in and back out
    /// * `bound` - The largest row the update may leave
    ///
    /// # Errors
    ///
    /// A row whose archive cannot be written.
    pub fn grows_past(&mut self, update: &mut SortedUpdate<T>, bound: u64) -> Result<bool, rkyv::rancor::Error> {
        // a row this partition does not hold live takes no update, so none grows it
        let Some(row) = self.live_row_mut(&update.sort_key) else {
            return Ok(false);
        };
        row_grows_past(row, &mut update.update, bound)
    }

    /// Judge a conditional write's condition against the row at a sort key, if it can be
    ///
    /// Returns `None` when this partition holds nothing for the key and may have rows on disk
    /// it has not read, since the row could be there: the caller reads the partition and asks
    /// again. A tombstone is no row, judged as such without reading anything
    /// ([F68](../../../../docs/src/features/conditional-writes.md)).
    ///
    /// # Arguments
    ///
    /// * `sort_key` - The sort key of the row the write is to
    /// * `condition` - What the write expects to find
    pub fn judge(
        &self,
        sort_key: &T::Sort,
        condition: &WriteCondition<T>,
    ) -> Option<Result<(), ConditionRefusal>> {
        // look for this row among the rows we hold
        match self.rows.get(sort_key) {
            // a live row is judged as it is
            Some(MaybeRow::Row(row)) => Some(condition.judge(Some(row))),
            // a deleted row is no row at all
            Some(MaybeRow::Tombstone) => Some(condition.judge(None)),
            // a row we do not hold may be on disk, which only a read can say
            None if self.check_disk => None,
            // and with nothing on disk to read, a row we do not hold does not exist
            None => Some(condition.judge(None)),
        }
    }

    /// Judge a conditional write's condition against the row at a sort key of a whole partition
    ///
    /// For a partition that is known to hold every row it has, as one a compaction folds does:
    /// a row it does not hold does not exist, whatever `check_disk` says.
    ///
    /// # Arguments
    ///
    /// * `sort_key` - The sort key of the row the write is to
    /// * `condition` - What the write expects to find
    ///
    /// # Errors
    ///
    /// Returns why the write is refused if the row is not as the condition expects.
    pub fn judge_whole(
        &self,
        sort_key: &T::Sort,
        condition: &WriteCondition<T>,
    ) -> Result<(), ConditionRefusal> {
        // a row this whole partition does not hold live does not exist
        condition.judge(self.live_row(sort_key))
    }

    /// Iterate over only the live rows in this partition, skipping tombstones
    pub fn live_rows(&self) -> impl Iterator<Item = (&T::Sort, &T)> {
        self.rows.iter().filter_map(|(k, v)| match v {
            MaybeRow::Row(row) => Some((k, row)),
            MaybeRow::Tombstone => None,
        })
    }

    /// Iterate over only the live row values in this partition, skipping tombstones
    pub fn live_row_values(&self) -> impl Iterator<Item = &T> {
        self.rows.values().filter_map(|v| match v {
            MaybeRow::Row(row) => Some(row),
            MaybeRow::Tombstone => None,
        })
    }

    /// Whether this partition holds any row that is no tombstone, from its counts alone
    #[must_use]
    pub fn has_live_row(&self) -> bool {
        self.rows.len() > self.tombstones
    }

    /// Check if this partition is empty
    pub fn is_empty(&self) -> bool {
        // check if our rows is empty
        self.rows.is_empty()
    }

    /// What one entry of this partition counts toward the records it is cut into: its slot's share
    /// of a node, its key's heap, and its row's heap if it is live
    ///
    /// # Arguments
    ///
    /// * `sort` - The entry's sort key
    /// * `row` - The entry
    fn entry_bytes(sort: &T::Sort, row: &MaybeRow<T>) -> usize {
        // a node holds about eight entries, so each takes an eighth of one, as `nodes` counts them
        let share = Self::NODE_BYTES.div_ceil(8);
        match row {
            MaybeRow::Row(row) => share + Self::key_heap(sort) + Self::row_heap(row),
            MaybeRow::Tombstone => share + Self::key_heap(sort),
        }
    }

    /// A partition of some of this one's rows, each counted as a partition counts them
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `rows` - Its rows, taken from a partition being cut
    /// * `check_disk` - Whether the partition they were cut from may have rows on disk
    fn of_rows(key: u64, rows: BTreeMap<T::Sort, MaybeRow<T>>, check_disk: bool) -> Self {
        // the rows as they were, their tombstones and their size counted again
        let tombstones = rows
            .values()
            .filter(|row| matches!(row, MaybeRow::Tombstone))
            .count();
        let mut partition = SortedPartition {
            key,
            rows,
            size: 0,
            check_disk,
            tombstones,
        };
        partition.recount();
        partition
    }

    /// Cut this partition into partitions of consecutive rows in sort order, each holding about
    /// `target` bytes as a partition counts them, and at least one row
    ///
    /// What a merge writes a large partition's records from: each piece is a whole partition of the
    /// rows after the piece before it, so the records verify and fold apart and a fold of them in
    /// order is the partition again
    /// ([F133](../../../../docs/src/features/bounded-records.md)). Nothing is copied: the tree is
    /// split where the pieces meet. An empty partition is itself alone.
    ///
    /// # Arguments
    ///
    /// * `target` - About how many bytes each piece holds
    #[must_use]
    pub fn split_records(mut self, target: usize) -> Vec<Self> {
        // the first key of every piece after the first, found in one walk of the rows
        let mut cuts: Vec<T::Sort> = Vec::new();
        let mut counted = 0usize;
        let mut rows = self.rows.iter().peekable();
        while let Some((sort, row)) = rows.next() {
            counted = counted.saturating_add(Self::entry_bytes(sort, row));
            // a piece ends once it holds its target, if any row follows it
            if counted >= target {
                if let Some((next, _)) = rows.peek() {
                    cuts.push((*next).clone());
                    counted = 0;
                }
            }
        }
        // the tree split at each cut from the last, so every split moves only the rows past it
        let mut pieces = Vec::with_capacity(cuts.len() + 1);
        for cut in cuts.iter().rev() {
            let tail = self.rows.split_off(cut);
            pieces.push(Self::of_rows(self.key, tail, self.check_disk));
        }
        let rest = std::mem::take(&mut self.rows);
        pieces.push(Self::of_rows(self.key, rest, self.check_disk));
        // in sort order, the first piece first
        pieces.reverse();
        pieces
    }

    /// Cut this partition at sort keys into one more part than there are keys: its rows before the
    /// first key, then its rows from each key up to the next, a part with no row an empty partition
    ///
    /// What a merge splits a fragment over a partition in pieces by, each part folded into the piece
    /// it lands in
    /// ([O167](../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)).
    /// Nothing is copied: the tree is split at each key from the last.
    ///
    /// # Arguments
    ///
    /// * `cuts` - The keys to cut at, ascending and distinct
    #[must_use]
    pub fn split_at_keys(mut self, cuts: &[T::Sort]) -> Vec<Self> {
        debug_assert!(cuts.windows(2).all(|pair| pair[0] < pair[1]), "cuts are ascending and distinct");
        // the tree split at each cut from the last, so every split moves only the rows past it
        let mut parts = Vec::with_capacity(cuts.len() + 1);
        for cut in cuts.iter().rev() {
            let tail = self.rows.split_off(cut);
            parts.push(Self::of_rows(self.key, tail, self.check_disk));
        }
        let rest = std::mem::take(&mut self.rows);
        parts.push(Self::of_rows(self.key, rest, self.check_disk));
        // in sort order, the rows before the first cut first
        parts.reverse();
        parts
    }

    /// Cut this partition in two at its middle row, the lower half first; a partition of one row
    /// or none is itself and an empty partition
    #[must_use]
    pub fn halve(mut self) -> (Self, Self) {
        // the key half the rows lie below, if there are two rows to split between
        let middle = self.rows.keys().nth(self.rows.len() / 2).cloned();
        let high = match middle {
            Some(middle) if self.rows.len() > 1 => self.rows.split_off(&middle),
            _ => BTreeMap::new(),
        };
        let low = std::mem::take(&mut self.rows);
        (
            Self::of_rows(self.key, low, self.check_disk),
            Self::of_rows(self.key, high, self.check_disk),
        )
    }

    /// One partition of the records a large one was written in, deserialized in sort order
    ///
    /// Each record holds the rows after the record before it, so its rows are appended whole and
    /// the size counted once at the end; one record is returned as it came
    /// ([F133](../../../../docs/src/features/bounded-records.md)). None for no records.
    ///
    /// # Arguments
    ///
    /// * `pieces` - Each record deserialized, in sort order
    #[must_use]
    pub fn join(pieces: Vec<Self>) -> Option<Self> {
        let mut pieces = pieces.into_iter();
        // the first record is the partition as far as it goes
        let mut partition = pieces.next()?;
        let mut later = pieces.peekable();
        // a partition of one record is that record
        if later.peek().is_none() {
            return Some(partition);
        }
        // every row of a later record sorts after every row before it, so the rows in record order are
        // the partition's in sort order, and its tree is built from them once: a `BTreeMap::append` a
        // record built the whole tree again at each (item 474)
        let mut rows: Vec<(T::Sort, MaybeRow<T>)> = std::mem::take(&mut partition.rows).into_iter().collect();
        for piece in later {
            rows.extend(piece.rows);
            partition.tombstones += piece.tombstones;
        }
        partition.rows = rows.into_iter().collect();
        // what the partition holds now is counted once from its rows
        partition.recount();
        Some(partition)
    }
}

/// The archived forms of the sort keys a get or exists selected
///
/// A partition being read in place holds its keys in their archived form, so a key being
/// sought there has to be put in that form to be compared against them. Those bytes are the
/// same for every partition of one query, so they are built at most once per execution and
/// only when a partition of it is actually being read in place - a resident partition is
/// sought with the key exactly as it stands, and pays nothing for this.
///
/// They are held as [`ValidatedArchive`]s rather than as raw bytes for the same reason a
/// partition is: a seek used to validate the key it was looking for once per key per
/// partition, and it is the same bytes every time.
#[derive(Debug)]
pub struct SeekBytes<S> {
    /// The archived form of each sort key that was named, in the order they were named
    keys: Vec<ValidatedArchive<S, AlignedVec>>,
    /// The archived form of the value a ranges lower bound holds, if it holds one
    start: Option<ValidatedArchive<S, AlignedVec>>,
    /// The archived form of the value a ranges upper bound holds, if it holds one
    end: Option<ValidatedArchive<S, AlignedVec>>,
}

/// A selection of every row names nothing to seek with
///
/// Written out rather than derived because a derive would require the sort key itself to
/// be `Default`, which nothing else here asks of it.
impl<S> Default for SeekBytes<S> {
    fn default() -> Self {
        SeekBytes {
            keys: Vec::new(),
            start: None,
            end: None,
        }
    }
}

impl<S: RkyvSupport> SeekBytes<S>
where
    for<'a> <S as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// Archive the keys and bounds a selection named, and validate them once
    ///
    /// A selection of every row names neither, so this is empty for it.
    ///
    /// # Arguments
    ///
    /// * `select` - The selection whose keys and bounds to archive
    pub fn new(select: &SortSelect<S>) -> Self {
        hotpath::measure_block!("SeekBytes::new", {
            // archive whichever of a set of keys or a pair of bounds this selection named
            match select {
                // a selection of every row names no key to seek with
                SortSelect::All => SeekBytes::default(),
                // a set of keys is archived one key at a time, in the order they were named
                SortSelect::Keys(keys) => SeekBytes {
                    keys: keys.iter().map(|key| Self::archive_key(key)).collect(),
                    start: None,
                    end: None,
                },
                // a range only has a value to archive at an end that bounds something
                SortSelect::Range(range) => SeekBytes {
                    keys: Vec::new(),
                    start: Self::bound_bytes(&range.start),
                    end: Self::bound_bytes(&range.end),
                },
            }
        })
    }

    /// Archive one sort key and validate it, once for the whole query
    ///
    /// Neither `expect` can fire. The key arrived inside a request frame, which is bounded far
    /// below the offsets an archive's relative pointers reach, so archiving it cannot fail; and
    /// bytes this process serialized a line earlier cannot fail validation. Holding them as
    /// invariants is the price of keeping the validated form rather than re-validating at every
    /// seek ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The sort key to archive
    fn archive_key(key: &S) -> ValidatedArchive<S, AlignedVec> {
        // archive the key a frame small enough to be accepted carried
        let bytes = <S as RkyvSupport>::serialize(key)
            .expect("a sort key small enough to arrive in a frame failed to archive");
        // and validate it once, for every seek this query makes
        ValidatedArchive::new(bytes).expect("a sort key we just archived failed validation")
    }

    /// Archive the value one end of a range holds, if it holds one
    ///
    /// # Arguments
    ///
    /// * `bound` - The end of the range to archive
    fn bound_bytes(bound: &Bound<S>) -> Option<ValidatedArchive<S, AlignedVec>> {
        // an unbounded end holds no value to compare an archives keys against
        match bound {
            Bound::Included(key) | Bound::Excluded(key) => Some(Self::archive_key(key)),
            Bound::Unbounded => None,
        }
    }
}

impl<S> SeekBytes<S> {
    /// Iterate over the archived form of each sort key that was named
    fn keys(&self) -> impl Iterator<Item = &ValidatedArchive<S, AlignedVec>> {
        self.keys.iter()
    }

    /// Get the archived form of the value a ranges lower bound holds
    fn start(&self) -> Option<&ValidatedArchive<S, AlignedVec>> {
        self.start.as_ref()
    }

    /// Get the archived form of the value a ranges upper bound holds
    fn end(&self) -> Option<&ValidatedArchive<S, AlignedVec>> {
        self.end.as_ref()
    }
}

impl<R: ShoalSortedTable, B: StableBytes> MaybeLoaded<SortedPartition<R>, B>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <<R as ShoalSortedTable>::Sort as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <R as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// Seek a live row in an archived partition by the archived form of its sort key
    ///
    /// An archives keys are the archived form of a sort key, so the key being looked for
    /// has to be put in that form to be compared against them, and the seek compares two
    /// archived keys. That leans on `Archived<Sort>` ordering the way `Sort` does, which is
    /// the same thing the archive already leans on: it was written out in `Sort` order and
    /// is searched in `Archived<Sort>` order.
    ///
    /// The bytes are handed in rather than built here because they are the same for every
    /// partition of one query - see [`SeekBytes`].
    ///
    /// # Arguments
    ///
    /// * `access` - The archived partition to seek in
    /// * `raw` - The archived form of the sort key of the row to seek
    fn seek_archived<'a>(
        access: &'a ArchivedSortedPartition<R>,
        raw: &ValidatedArchive<R::Sort, AlignedVec>,
    ) -> Option<&'a <R as Archive>::Archived> {
        hotpath::measure_block!("MaybeLoaded::seek_archived", {
            // read the archived form of our key, which was validated when it was built
            let wanted = raw.archived();
            // seek this key in the archive, where a tombstone is a row that was deleted
            match access.rows.get(wanted) {
                // this archive holds the row we were looking for
                Some(ArchivedMaybeRow::Row(row)) => Some(row),
                // this archive either never held this row or holds a tombstone of it
                Some(ArchivedMaybeRow::Tombstone) | None => None,
            }
        })
    }

    /// Put one end of a range in the form an archives keys are in
    ///
    /// Only the value an end holds needs archiving; whether that end includes its value is
    /// a property of the query and is carried over as it stands. An end holding no value
    /// bounds nothing and stays unbounded.
    ///
    /// # Arguments
    ///
    /// * `bound` - The end of the range being archived
    /// * `raw` - The archived form of the value that end holds, if it holds one
    fn archived_bound<'a>(
        bound: &Bound<R::Sort>,
        raw: Option<&'a ValidatedArchive<R::Sort, AlignedVec>>,
    ) -> Bound<&'a <<R as ShoalSortedTable>::Sort as Archive>::Archived> {
        // an end with no value cannot bound anything
        let Some(raw) = raw else {
            return Bound::Unbounded;
        };
        // read the archived form of this ends value, validated when it was built
        let wanted = raw.archived();
        match bound {
            Bound::Included(_) => Bound::Included(wanted),
            Bound::Excluded(_) => Bound::Excluded(wanted),
            Bound::Unbounded => Bound::Unbounded,
        }
    }

    /// Collect the archived rows a scan visited into a gets response
    ///
    /// This is the archived twin of `SortedPartition::collect_rows` and is shared by the
    /// same three arms for the same reason. A row is deserialized only once it has survived
    /// the filters, so a scan pays for the rows it returns rather than the rows it visits.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters of the get these rows were visited for
    /// * `set` - The get's filter held for lookup, built from its own filter (O207)
    /// * `rows` - The archived rows this gets selection visited, in sort order
    /// * `found` - Where to record the rows this partition answers with
    fn collect_archived<'a, P, I>(params: &SortedGet<R>, set: &R::FilterSet, rows: I, found: &mut RowSink<'a, P>)
    where
        P: ShoalProjection<Row = R>,
        I: Iterator<Item = &'a <R as Archive>::Archived>,
        <R as Archive>::Archived: 'a,
    {
        hotpath::measure_block!("MaybeLoaded::collect_archived", {
            // ask once whether this projection is the row itself, instead of once per row
            let identity = P::ARCHIVED_IDENTITY;
            // visit the rows this get selected until we hold as many as it asked for
            for row in rows {
                // stop scanning once we hold every row this get asked for
                if params.limit_reached(found.len()) {
                    break;
                }
                // skip any rows that don't match our filter
                if let Some(filter) = &params.filters {
                    // check if this row should be filtered out
                    if !R::is_filtered_archived_by(filter, set, row) {
                        // skip this row since it doesn't match our filter
                        continue;
                    }
                }
                // answer with the fields this get asked for, straight out of the archive
                //
                // an unprojected get asks for the whole row, which is already in the layout the
                // wire wants, so point at it rather than materializing a copy to serialize back
                // into the same bytes. A projection is a strict subset of the rows fields, so
                // there is no archive of it to point at and it is built the way it always was
                match identity {
                    Some(_) => found.push_archived(row),
                    None => found.push_built(P::from_archived(row)),
                }
            }
        })
    }

    /// Check whether any of the archived rows a scan visited survives an exists filters
    ///
    /// This is the twin of [`Self::collect_archived`]. Nothing is deserialized, because an
    /// exists answers with a boolean and never returns a row.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters of the exists these rows were visited for
    /// * `set` - The exists' filter held for lookup, built from its own filter (O207)
    /// * `rows` - The archived rows this exists selection visited, in sort order
    fn any_archived<'a, I>(params: &SortedExists<R>, set: &R::FilterSet, rows: I) -> bool
    where
        I: Iterator<Item = &'a <R as Archive>::Archived>,
        <R as Archive>::Archived: 'a,
    {
        // visit the rows this exists selected until one of them survives our filters
        for row in rows {
            // skip any rows that don't match our filter
            if let Some(filter) = &params.filters {
                // check if this row should be filtered out
                if !R::is_filtered_archived_by(filter, set, row) {
                    // skip this row since it doesn't match our filter
                    continue;
                }
            }
            // this archive holds one of the rows this exists asked about
            return true;
        }
        // this archive holds nothing that survived our filters
        false
    }

    /// Write the name of the key this partition's live rows are, read where its first live row lies, and
    /// return its identity; none where it holds no live row as it is held
    ///
    /// A sorted partition is its first key's: an insert of another key's row into one holding a live row is
    /// refused, so every live row of it names one key and its first speaks for all of them
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)). An overlay of new rows
    /// whose archive was not read says only what it holds; nothing here reads a record's `check_disk`.
    ///
    /// # Arguments
    ///
    /// * `out` - Where its key's name is written
    pub fn live_key_name(&self, out: &mut Vec<u8>) -> Option<u64> {
        match self {
            // a resident partition's first live row
            MaybeLoaded::Loaded { partition, .. } => {
                let row = partition.live_row_values().next()?;
                row.key_name(partition.key, out);
                Some(partition.key)
            }
            // an archived one's, record after record until one holds a live row
            MaybeLoaded::Accessible(read) => read.pieces().iter().find_map(|piece| {
                let access = piece.archived();
                let row = access.live_row_values().next()?;
                let id = access.key.to_native();
                R::key_name_archived(row, id, out);
                Some(id)
            }),
        }
    }

    /// Whether this partition's live rows are a key a query names beside its identity
    ///
    /// Always for a partition holding no live row as it is held, which no query reads a row of and any key
    /// may write. Two keys may share an identity by their whole 64-bit hash, so its live rows are held to the
    /// names by their key's name, written where the first lies into a buffer the thread keeps
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    ///
    /// # Arguments
    ///
    /// * `names` - What the query names its keys by
    pub fn is_named(&self, names: &KeyEncodings) -> bool {
        crate::shared::order::with_scratch(|key| match self.live_key_name(key) {
            // the key its live rows are, named or not
            Some(id) => names.names(id, key),
            // no live row to hold to a name
            None => true,
        })
    }

    /// Get some rows from this partition whether it is loaded or still an archive
    ///
    /// Rows are appended to `found`, which already holds everything the earlier
    /// partitions of this get contributed, so a limit spans the whole get instead of
    /// resetting at each partition. Another key's partition of a named identity answers nothing
    /// (item 453).
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `seek` - The archived keys of this get, built the first time one is needed
    /// * `found` - Where to record the rows this partition answers with
    pub fn get<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &'a SortedGet<R>,
        seek: &mut Option<SeekBytes<R::Sort>>,
        found: &mut RowSink<'a, P>,
    ) {
        // a set that holds nothing searches the filter in a line
        self.get_by(params, &R::FilterSet::default(), seek, found);
    }

    /// Get some rows from this partition whether it is loaded or still an archive, its get's long
    /// filter fields looked up in their set ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to get the rows
    /// * `set` - The get's filter held for lookup, built from its own filter
    /// * `seek` - The archived keys of this get, built the first time one is needed
    /// * `found` - Where to record the rows this partition answers with
    pub fn get_by<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        params: &'a SortedGet<R>,
        set: &R::FilterSet,
        seek: &mut Option<SeekBytes<R::Sort>>,
        found: &mut RowSink<'a, P>,
    ) {
        // another key's rows of this identity are no rows this get named (item 453)
        if !self.is_named(&params.names) {
            return;
        }
        // scan our rows however this partition happens to be held
        match self {
            // this partition is already in memory so scan it directly
            MaybeLoaded::Loaded { partition, .. } => partition.get_by(params, set, found),
            // this partition is only on disk, so read it where it lies
            //
            // only this arm is measured. the loaded arm above is already counted by
            // SortedPartition::get, and measuring both here would double count it.
            MaybeLoaded::Accessible(read) => {
                hotpath::measure_block!("MaybeLoaded::get_archived", {
                    // this partition came from disk so access it in place, every record of it in
                    // sort order: one for almost every partition, and each piece of a large one,
                    // whose rows follow the piece before it's (F133)
                    let pieces = read.pieces();
                    // put this gets keys in the form this archives keys are in, once per query
                    let seek: &SeekBytes<R::Sort> =
                        seek.get_or_insert_with(|| SeekBytes::new(&params.sort_select));
                    // visit the rows this get selected, however it chose to select them
                    match &params.sort_select {
                        // this get asked for the whole archive, so walk it (tombstones skipped)
                        SortSelect::All => {
                            let rows = pieces
                                .iter()
                                .flat_map(|piece| piece.archived().live_row_values());
                            Self::collect_archived(params, set, rows, found);
                        }
                        // this get named its rows, so seek each of them instead of walking to it,
                        // in the one record that holds it
                        SortSelect::Keys(_) => {
                            let rows = seek.keys().filter_map(|raw| {
                                pieces
                                    .iter()
                                    .find_map(|piece| Self::seek_archived(piece.archived(), raw))
                            });
                            Self::collect_archived(params, set, rows, found);
                        }
                        // this get bounded its rows, so seek to the lower bound and walk up, record
                        // after record
                        SortSelect::Range(range) => {
                            // a range that cannot contain a key holds no rows, and panics a seek
                            if range.is_empty() {
                                return;
                            }
                            let rows = pieces.iter().flat_map(|piece| {
                                Self::archived_rows_in_range(piece.archived(), range, seek)
                            });
                            Self::collect_archived(params, set, rows, found);
                        }
                    }
                })
            }
        }
    }

    /// Fold the rows a get would answer with into a total, whether this partition is loaded or still an archive
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// The twin of [`Self::get_by`], over every record of an archived partition (F133), with nothing of it read
    /// into memory. Another key's rows of a named identity are folded into nothing (item 453).
    ///
    /// # Arguments
    ///
    /// * `params` - The get whose rows are folded
    /// * `set` - Its filter held for lookup, built from its own filter
    /// * `seek` - The archived keys of this get, built the first time one is needed
    /// * `total` - The total so far
    ///
    /// # Errors
    ///
    /// A sum past 128 bits, or a field no aggregate may name.
    pub fn fold_by(
        &self,
        params: &SortedGet<R>,
        set: &R::FilterSet,
        seek: &mut Option<SeekBytes<R::Sort>>,
        total: &mut Partial,
    ) -> Result<(), AggregateError> {
        // another key's rows of this identity are no rows this total is of
        if !self.is_named(&params.names) {
            return Ok(());
        }
        let read = match self {
            // this partition is already in memory so fold it directly
            MaybeLoaded::Loaded { partition, .. } => return partition.fold_by(params, set, total),
            MaybeLoaded::Accessible(read) => read,
        };
        let pieces = read.pieces();
        // put this get's keys in the form this archive's keys are in, once per query
        let seek: &SeekBytes<R::Sort> = seek.get_or_insert_with(|| SeekBytes::new(&params.sort_select));
        let filters = params.filters.as_deref();
        let mut fold = |row: &<R as Archive>::Archived| fold_archived::<R>(filters, set, row, total);
        match &params.sort_select {
            // every live row of every record
            SortSelect::All => pieces
                .iter()
                .flat_map(|piece| piece.archived().live_row_values())
                .try_for_each(&mut fold),
            // each row named, sought in the one record that holds it
            SortSelect::Keys(_) => seek
                .keys()
                .filter_map(|raw| pieces.iter().find_map(|piece| Self::seek_archived(piece.archived(), raw)))
                .try_for_each(&mut fold),
            // a range that cannot contain a key holds no rows, and panics a seek
            SortSelect::Range(range) if range.is_empty() => Ok(()),
            SortSelect::Range(range) => pieces
                .iter()
                .flat_map(|piece| Self::archived_rows_in_range(piece.archived(), range, seek))
                .try_for_each(&mut fold),
        }
    }

    /// Check if any of the rows this exists selected are in this partition
    ///
    /// This is the twin of [`Self::get`] and exists for the same reason: an archived
    /// partition has to be checked in place, so both of the ways a partition can be held
    /// need covering, and a table should not have to know which of the two it has.
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to check for rows
    /// * `seek` - The archived keys of this exists, built the first time one is needed
    pub fn exists(&self, params: &SortedExists<R>, seek: &mut Option<SeekBytes<R::Sort>>) -> bool {
        // a set that holds nothing searches the filter in a line
        self.exists_by(params, &R::FilterSet::default(), seek)
    }

    /// Check if any of the rows this exists selected are in this partition, its long filter fields
    /// looked up in their set ([O207](../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// # Arguments
    ///
    /// * `params` - The parameters to use to check for rows
    /// * `set` - The exists' filter held for lookup, built from its own filter
    /// * `seek` - The archived keys of this exists, built the first time one is needed
    pub fn exists_by(
        &self,
        params: &SortedExists<R>,
        set: &R::FilterSet,
        seek: &mut Option<SeekBytes<R::Sort>>,
    ) -> bool {
        // another key's rows of this identity are no rows this exists named (item 453)
        if !self.is_named(&params.names) {
            return false;
        }
        // check our rows however this partition happens to be held
        match self {
            // this partition is already in memory so check it directly
            MaybeLoaded::Loaded { partition, .. } => partition.exists_by(params, set),
            MaybeLoaded::Accessible(read) => {
                // this partition came from disk so access it in place, every record of it (F133)
                let pieces = read.pieces();
                // put this exists keys in the form this archives keys are in, once per query
                let seek: &SeekBytes<R::Sort> =
                    seek.get_or_insert_with(|| SeekBytes::new(&params.sort_select));
                // visit the rows this exists selected, however it chose to select them
                match &params.sort_select {
                    // this exists asks about this archive and not about any row in particular
                    SortSelect::All => {
                        let rows = pieces
                            .iter()
                            .flat_map(|piece| piece.archived().live_row_values());
                        Self::any_archived(params, set, rows)
                    }
                    // this exists named its rows, so seek each of them instead of walking, in the
                    // one record that holds it
                    SortSelect::Keys(_) => {
                        let rows = seek.keys().filter_map(|raw| {
                            pieces
                                .iter()
                                .find_map(|piece| Self::seek_archived(piece.archived(), raw))
                        });
                        Self::any_archived(params, set, rows)
                    }
                    // this exists bounded its rows, so seek to the lower bound and walk up, record
                    // after record
                    SortSelect::Range(range) => {
                        // a range that cannot contain a key holds no rows, and panics a seek
                        if range.is_empty() {
                            return false;
                        }
                        let rows = pieces.iter().flat_map(|piece| {
                            Self::archived_rows_in_range(piece.archived(), range, seek)
                        });
                        Self::any_archived(params, set, rows)
                    }
                }
            }
        }
    }

    /// Iterate over the live rows of an archive whose sort key falls inside a range
    ///
    /// `ArchivedBTreeMap::range` descends to the lower bound and stops at the first key
    /// past the upper one, so this seeks in `log n` exactly the way the in memory scan
    /// does rather than walking the archive from the start.
    ///
    /// The caller has already checked that the range can contain a key.
    ///
    /// # Arguments
    ///
    /// * `access` - The archived partition to walk
    /// * `range` - The range of sort keys to walk
    /// * `seek` - The archived forms of this ranges bounds
    fn archived_rows_in_range<'a>(
        access: &'a ArchivedSortedPartition<R>,
        range: &SortRange<R::Sort>,
        seek: &SeekBytes<R::Sort>,
    ) -> impl Iterator<Item = &'a <R as Archive>::Archived> {
        // put both ends of this range in the form this archives keys are in
        let bounds = (
            Self::archived_bound(&range.start, seek.start()),
            Self::archived_bound(&range.end, seek.end()),
        );
        // seek to this ranges lower bound and walk in sort order until its upper one
        access.rows.range(bounds).filter_map(|(_, row)| match row {
            ArchivedMaybeRow::Row(row) => Some(row),
            ArchivedMaybeRow::Tombstone => None,
        })
    }
}

impl<T: ShoalSortedTable> RkyvSupport for SortedPartition<T> where
    <<T as ShoalSortedTable>::Sort as Archive>::Archived: Ord
{
}

impl<T: ShoalSortedTable> PartitionSupport for SortedPartition<T>
where
    <<T as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
{
    /// A partition of one record or of the records a large one is written in
    type Resident<B> = ValidatedPieces<Self, B>;

    fn size(&self) -> usize {
        self.size
    }

    /// A partition of one record is held as one piece
    fn resident<B>(archive: ValidatedArchive<Self, B>) -> Self::Resident<B> {
        ValidatedPieces::one(archive)
    }
}

#[cfg(test)]
mod tests {
    use super::{CheckedRecord, MaybeLoaded, MaybeRow, SortedPartition, UnsortedPartition, ValidatedArchive, ValidatedPieces};
    use crate::server::tables::persistent::sorted::{replay_update, SortedConditionalIntent, SortedIntents};
    use crate::server::tables::persistent::unsorted::{UnsortedConditionalIntent, UnsortedIntents};
    use crate::server::tables::persistent::RowSink;
    use crate::shared::queries::parser::{ColumnInfo, FieldRole, TypeValidator};
    use crate::shared::queries::{
        ConditionRefusal, SortRange, SortSelect, SortedConditional, SortedExists, SortedGet,
        SortedUpdate, SortedWrite, UnsortedConditional, UnsortedWrite, WriteCondition,
    };

    /// A record a read handed back off a sixteen byte boundary is copied to one, and a record at one
    /// is kept where it lies, its read's buffer shared, never copied
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
    #[test]
    fn a_record_off_a_boundary_is_copied_and_one_on_it_is_kept_where_it_lies() {
        use super::RecordBytes;
        // a buffer at a boundary, as every heap read's is, holding bytes that say where they are
        let mut owned = rkyv::util::AlignedVec::<16>::with_capacity(64);
        owned.extend_from_slice(&(0..64u8).collect::<Vec<u8>>());
        let buffer = bytes::Bytes::from_owner(owned);
        // a record sixteen bytes in is kept in the buffer, where its read put it
        let kept = RecordBytes::read(buffer.slice(16..48));
        assert!(kept.is_read());
        assert_eq!(kept.as_ptr(), buffer[16..].as_ptr());
        assert_eq!(&kept[..], &buffer[16..48]);
        // one eight bytes in, as an archive from before item 228 may hold, is copied to a boundary
        let copied = RecordBytes::read(buffer.slice(8..40));
        assert!(!copied.is_read());
        assert_eq!(copied.as_ptr() as usize % super::RECORD_BYTES_ALIGN, 0);
        assert_eq!(&copied[..], &buffer[8..40]);
        // and either says only its length and kind
        assert_eq!(format!("{kept:?}"), "RecordBytes { len: 32, read: true }");
    }

    /// A table's map holds a loaded partition by pointer, never its row inline (item 150)
    ///
    /// A table's partitions live in a `HashMap<u64, MaybeLoaded<…>>`, which holds the value
    /// inline in every bucket, the empty ones included, and keeps the capacity of its peak. With
    /// the row inline a Movie bucket was hundreds of bytes, and on the lab the maps held 3 GB of a
    /// 7 GB node that the budget never counted
    /// ([Resolved #150](../../../../docs/src/appendix/resolved/inline-partition-buckets.md)).
    #[test]
    fn a_maybe_loaded_partition_is_as_small_as_its_pointer() {
        let unsorted = std::mem::size_of::<MaybeLoaded<UnsortedPartition<TestRow>>>();
        let sorted = std::mem::size_of::<MaybeLoaded<SortedPartition<TestRow>>>();
        eprintln!(
            "a bucket holds {unsorted} bytes for an unsorted partition of {} and {sorted} for a sorted one of {}",
            std::mem::size_of::<UnsortedPartition<TestRow>>(),
            std::mem::size_of::<SortedPartition<TestRow>>()
        );
        // whatever the row is, the loaded arm is a box and a generation, so a bucket is no bigger
        // than the other arm's handle on a buffer and the tag: a row inline made it the row's size
        let handle = std::mem::size_of::<ValidatedArchive<UnsortedPartition<TestRow>>>();
        assert!(
            unsorted <= handle + 8,
            "an unsorted MaybeLoaded is {unsorted} bytes, where the archive handle is {handle}"
        );
        let handle = std::mem::size_of::<ValidatedArchive<SortedPartition<TestRow>>>();
        assert!(
            sorted <= handle + 8,
            "a sorted MaybeLoaded is {sorted} bytes, where the archive handle is {handle}"
        );
        // and the test row's own partition is bigger than that, so the row is not in the bucket
        assert!(std::mem::size_of::<UnsortedPartition<TestRow>>() + 8 > unsorted);
    }
    use crate::shared::queries::{UnsortedGet, UnsortedUpdate};
    use crate::shared::rearchive::Rearchive;
    use crate::shared::row_ref::RowRef;
    use crate::shared::traits::{
        PartitionKeySupport, RkyvSupport, ShoalProjection, ShoalSortedTable, ShoalTableSupport,
        ShoalUnsortedTable, TableSchemaSupport,
    };
    use crate::storage::{IntentReadSupport, RecoveryStats, ShouldPrune};
    use deepsize2::DeepSizeOf;
    use rkyv::util::AlignedVec;
    use rkyv::{Archive, Deserialize, Serialize};
    use std::collections::HashMap;
    use std::ops::Bound;

    /// The smallest sorted row that satisfies the table traits
    ///
    /// Only the pieces `SortedPartition` actually calls are meaningful here; the
    /// schema and filter hooks exist to satisfy the trait bounds.
    #[derive(Debug, Clone, Archive, Serialize, Deserialize, DeepSizeOf)]
    struct TestRow {
        /// The partition this row belongs to
        partition_key: String,
        /// The key this row is sorted by within its partition
        sort_key: String,
        /// This rows payload
        data: String,
    }

    impl TestRow {
        /// Create a test row
        ///
        /// # Arguments
        ///
        /// * `sort_key` - The sort key for this row
        fn new(sort_key: &str) -> Self {
            TestRow {
                partition_key: "partition".to_owned(),
                sort_key: sort_key.to_owned(),
                data: "data".to_owned(),
            }
        }
    }

    impl RkyvSupport for TestRow {}

    /// The fixture names its key by its partition key's encoding, as the derive names a table's of one `String`
    /// field (item 453)
    impl crate::shared::key_names::KeyNaming for TestRow {
        fn encode_key(values: &String, id: u64, out: &mut Vec<u8>) {
            let _ = id;
            out.clear();
            crate::shared::traits::OrderedKey::encode_ordered(values, out);
        }

        fn key_name(&self, id: u64, out: &mut Vec<u8>) {
            let _ = id;
            out.clear();
            crate::shared::traits::OrderedKey::encode_ordered(&self.partition_key, out);
        }

        fn key_name_archived(row: &ArchivedTestRow, id: u64, out: &mut Vec<u8>) {
            let _ = id;
            out.clear();
            <String as crate::shared::traits::OrderedKey>::encode_archived(&row.partition_key, out);
        }
    }

    /// The names a fixture's query carries of its keys: the fixture's one key, "partition", beside each identity
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities the query names
    fn fixture_names(ids: &[u64]) -> crate::shared::key_names::KeyEncodings {
        let key = "partition".to_owned();
        crate::shared::key_names::name_keys::<TestRow>(ids.iter().map(|id| (&key, *id)))
    }

    impl PartitionKeySupport for TestRow {
        type PartitionKey = String;

        fn name() -> &'static str {
            "TestRow"
        }

        fn get_partition_key(&self) -> u64 {
            0
        }

        fn get_partition_key_from_values(_sort: &Self::PartitionKey) -> u64 {
            0
        }
    }

    impl TableSchemaSupport for TestRow {
        // this row is only ever used in process, so its fingerprint only has to be distinct
        const SCHEMA_FINGERPRINT: u64 = 0x7e57_0001;

        fn get_field_validator(_field_name: &str) -> Option<TypeValidator> {
            None
        }

        fn get_field_role(_field_name: &str) -> Option<FieldRole> {
            None
        }

        fn field_names() -> Vec<&'static str> {
            vec!["partition_key", "sort_key", "data"]
        }

        /// No test here asks what this row's columns are
        fn columns() -> Vec<ColumnInfo> {
            Vec::new()
        }
    }

    impl ShoalTableSupport for TestRow {
        type Update = String;
        type UpdateData = String;
        type Filters = String;
        type Held = String;
        type FilterSet = ();
        type Projection = TestProjectionKind;
        type Aggregates = crate::shared::aggregates::NoAggregates;
        type Groups = crate::shared::groups::NoGroups;

        /// A test row's update sets its payload, so it swaps its payload with the update's (item 378)
        fn swap_update(&mut self, update: &mut Self::UpdateData) {
            std::mem::swap(&mut self.data, update);
        }

        /// What a test row's archive measures (item 378)
        fn archived_len(&self) -> Result<usize, rkyv::rancor::Error> {
            crate::shared::traits::archived_len(self)
        }

        /// A test row's filter is one payload, which holds nothing for lookup (O207)
        fn filter_set(_filter: &Self::Filters) -> Self::FilterSet {}

        /// A test row passes a filter naming its payload
        fn is_filtered_by(filter: &Self::Filters, _set: &Self::FilterSet, row: &Self) -> bool {
            *filter == row.data
        }

        /// A test row passes a filter naming its payload
        fn is_filtered_archived_by(
            filter: &Self::Filters,
            _set: &Self::FilterSet,
            row: &<Self as Archive>::Archived,
        ) -> bool {
            filter.as_str() == row.data.as_str()
        }

        /// A test row is held to its payload
        fn is_held(held: &Self::Held, row: &Self) -> bool {
            *held == row.data
        }

        /// A test row is held to its payload
        fn is_held_archived(
            held: &Self::Held,
            row: &<Self as Archive>::Archived,
        ) -> bool {
            held.as_str() == row.data.as_str()
        }

        /// A test row is the same as a payload in any case, so that a test tells which judgement was asked
        fn is_held_same(held: &Self::Held, row: &Self) -> bool {
            held.eq_ignore_ascii_case(&row.data)
        }

        /// A test row is the same as a payload in any case
        fn is_held_same_archived(held: &Self::Held, row: &<Self as Archive>::Archived) -> bool {
            held.eq_ignore_ascii_case(row.data.as_str())
        }

        /// No payload is a `NaN`
        fn names_nan(_held: &Self::Held) -> bool {
            false
        }
    }

    /// The subsets of a test rows fields a get can be answered with
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Archive, Serialize, Deserialize)]
    enum TestProjectionKind {
        /// The whole row, which is what a get that names no projection asks for
        #[default]
        Full,
        /// The sort key alone, which is what `SortKeyOnly` returns
        SortKeyOnly,
    }

    impl RkyvSupport for TestProjectionKind {}

    /// What each field of a [`TestRow`] produced on its way back out of an archive
    ///
    /// This is written by hand here because the table derives cannot run inside `shoal-core` —
    /// they emit `::shoal::` paths, and this crate is underneath that facade. It is field for
    /// field what `shoal-derive` emits for a row of three `String` fields, so a mirror that
    /// stopped matching rkyv would fail these tests the same way it would fail a schema's.
    struct TestRowArchivedResolver {
        /// What `TestRow::partition_key` produced on its way out of the archive
        partition_key: <String as Rearchive>::ArchivedResolver,
        /// What `TestRow::sort_key` produced on its way out of the archive
        sort_key: <String as Rearchive>::ArchivedResolver,
        /// What `TestRow::data` produced on its way out of the archive
        data: <String as Rearchive>::ArchivedResolver,
    }

    /// A test row can be written back out of the archive it was read from
    impl Rearchive for TestRow {
        /// What this row's fields produced, which is not rkyv's resolver for this row
        type ArchivedResolver = TestRowArchivedResolver;

        /// Write every field's out of line data, straight out of the archive holding it
        ///
        /// # Arguments
        ///
        /// * `archived` - The archived row to write back out
        /// * `serializer` - The serializer to write the out of line data into
        fn serialize_archived<S>(
            archived: &<Self as Archive>::Archived,
            serializer: &mut S,
        ) -> Result<Self::ArchivedResolver, <S as rkyv::rancor::Fallible>::Error>
        where
            S: rkyv::rancor::Fallible + rkyv::ser::Writer + rkyv::ser::Allocator + ?Sized,
            <S as rkyv::rancor::Fallible>::Error: rkyv::rancor::Source,
        {
            Ok(TestRowArchivedResolver {
                partition_key: <String as Rearchive>::serialize_archived(
                    &archived.partition_key,
                    serializer,
                )?,
                sort_key: <String as Rearchive>::serialize_archived(
                    &archived.sort_key,
                    serializer,
                )?,
                data: <String as Rearchive>::serialize_archived(&archived.data, serializer)?,
            })
        }

        /// Write the fixed size row on top of what was serialized for its fields
        ///
        /// # Arguments
        ///
        /// * `archived` - The archived row being written back out
        /// * `resolver` - What each of its fields produced
        /// * `out` - Where the archived row belongs
        fn resolve_archived(
            archived: &<Self as Archive>::Archived,
            resolver: Self::ArchivedResolver,
            out: rkyv::Place<<Self as Archive>::Archived>,
        ) {
            // split the place the row belongs in into one place per field
            rkyv::munge::munge!(let ArchivedTestRow { partition_key, sort_key, data } = out);
            <String as Rearchive>::resolve_archived(
                &archived.partition_key,
                resolver.partition_key,
                partition_key,
            );
            <String as Rearchive>::resolve_archived(
                &archived.sort_key,
                resolver.sort_key,
                sort_key,
            );
            <String as Rearchive>::resolve_archived(&archived.data, resolver.data, data);
        }
    }

    /// Read the keys naming a row out of whichever form a sink pointed at
    ///
    /// A sink answers with a [`RowRef`] rather than a row, because a row still in the archive its
    /// partition was read from is not a row — it is `Archived<Row>`, and the two only become
    /// interchangeable once they are being written to the wire. A test that wants to name the
    /// rows a scan returned has to read them from either form, so it asks for the key rather
    /// than reaching for the field.
    trait Keys<'a> {
        /// The partition this row belongs to
        fn partition_key(self) -> &'a str;

        /// The key this row is sorted by within its partition
        fn sort_key(self) -> &'a str;
    }

    impl<'a> Keys<'a> for RowRef<'a, TestRow> {
        /// The partition this row belongs to, wherever the row is living
        fn partition_key(self) -> &'a str {
            match self {
                RowRef::Resident(row) => row.partition_key.as_str(),
                RowRef::InArchive(archived) => archived.partition_key.as_str(),
            }
        }

        /// The key this row is sorted by, wherever the row is living
        fn sort_key(self) -> &'a str {
            match self {
                RowRef::Resident(row) => row.sort_key.as_str(),
                RowRef::InArchive(archived) => archived.sort_key.as_str(),
            }
        }
    }

    impl<'a> Keys<'a> for RowRef<'a, SortKeyOnly> {
        /// The partition the row this was projected from belonged to
        fn partition_key(self) -> &'a str {
            match self {
                RowRef::Resident(row) => row.partition_key.as_str(),
                RowRef::InArchive(archived) => archived.partition_key.as_str(),
            }
        }

        /// The key the row this was projected from was sorted by
        fn sort_key(self) -> &'a str {
            match self {
                RowRef::Resident(row) => row.sort_key.as_str(),
                RowRef::InArchive(archived) => archived.sort_key.as_str(),
            }
        }
    }

    /// A whole row is the identity projection of itself
    impl ShoalProjection for TestRow {
        type Row = TestRow;

        // this projection is only ever used in process, so its fingerprint only has to be distinct
        const SCHEMA_FINGERPRINT: u64 = 0x7e57_0002;

        const PROJECTION: TestProjectionKind = TestProjectionKind::Full;

        // a row is its own identity projection, the same thing the table derive emits - without
        // this the default takes over and every row is copied, which is safe and is exactly what
        // this constant exists to avoid
        const IDENTITY: Option<fn(&TestRow) -> &Self> = Some(|row| row);

        // and an archived row is its own identity projection too, which is what lets a get off
        // disk answer out of the archive it read rather than materializing a row per row
        const ARCHIVED_IDENTITY: Option<
            fn(&<TestRow as Archive>::Archived) -> &<Self as Archive>::Archived,
        > = Some(|row| row);

        fn from_row(row: &TestRow) -> Self {
            row.clone()
        }

        fn from_archived(row: &<TestRow as Archive>::Archived) -> Self {
            <TestRow as RkyvSupport>::deserialize(row).unwrap()
        }
    }

    /// A projection that drops everything but the keys naming a row
    ///
    /// This carries the partition key because every projection has to, and the sort key so a
    /// test can tell which rows a scan returned and in what order. What it leaves out is the
    /// payload, which is what a projection is for.
    #[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize, DeepSizeOf)]
    struct SortKeyOnly {
        /// The partition this row belonged to
        partition_key: String,
        /// The key this row was sorted by within its partition
        sort_key: String,
    }

    impl RkyvSupport for SortKeyOnly {}

    impl PartitionKeySupport for SortKeyOnly {
        type PartitionKey = String;

        fn name() -> &'static str {
            "SortKeyOnly"
        }

        fn get_partition_key(&self) -> u64 {
            0
        }

        fn get_partition_key_from_values(_sort: &Self::PartitionKey) -> u64 {
            0
        }
    }

    /// What each field of a [`SortKeyOnly`] produced on its way back out of an archive
    ///
    /// This is written by hand here because the table derives cannot run inside `shoal-core` —
    /// they emit `::shoal::` paths, and this crate is underneath that facade. It is field for
    /// field what `shoal-derive` emits for a row of two `String` fields, so a mirror that
    /// stopped matching rkyv would fail these tests the same way it would fail a schema's.
    struct SortKeyOnlyArchivedResolver {
        /// What `SortKeyOnly::partition_key` produced on its way out of the archive
        partition_key: <String as Rearchive>::ArchivedResolver,
        /// What `SortKeyOnly::sort_key` produced on its way out of the archive
        sort_key: <String as Rearchive>::ArchivedResolver,
    }

    /// A test row can be written back out of the archive it was read from
    impl Rearchive for SortKeyOnly {
        /// What this row's fields produced, which is not rkyv's resolver for this row
        type ArchivedResolver = SortKeyOnlyArchivedResolver;

        /// Write every field's out of line data, straight out of the archive holding it
        ///
        /// # Arguments
        ///
        /// * `archived` - The archived row to write back out
        /// * `serializer` - The serializer to write the out of line data into
        fn serialize_archived<S>(
            archived: &<Self as Archive>::Archived,
            serializer: &mut S,
        ) -> Result<Self::ArchivedResolver, <S as rkyv::rancor::Fallible>::Error>
        where
            S: rkyv::rancor::Fallible + rkyv::ser::Writer + rkyv::ser::Allocator + ?Sized,
            <S as rkyv::rancor::Fallible>::Error: rkyv::rancor::Source,
        {
            Ok(SortKeyOnlyArchivedResolver {
                partition_key: <String as Rearchive>::serialize_archived(
                    &archived.partition_key,
                    serializer,
                )?,
                sort_key: <String as Rearchive>::serialize_archived(
                    &archived.sort_key,
                    serializer,
                )?,
            })
        }

        /// Write the fixed size row on top of what was serialized for its fields
        ///
        /// # Arguments
        ///
        /// * `archived` - The archived row being written back out
        /// * `resolver` - What each of its fields produced
        /// * `out` - Where the archived row belongs
        fn resolve_archived(
            archived: &<Self as Archive>::Archived,
            resolver: Self::ArchivedResolver,
            out: rkyv::Place<<Self as Archive>::Archived>,
        ) {
            // split the place the row belongs in into one place per field
            rkyv::munge::munge!(let ArchivedSortKeyOnly { partition_key, sort_key } = out);
            <String as Rearchive>::resolve_archived(
                &archived.partition_key,
                resolver.partition_key,
                partition_key,
            );
            <String as Rearchive>::resolve_archived(
                &archived.sort_key,
                resolver.sort_key,
                sort_key,
            );
        }
    }

    impl ShoalProjection for SortKeyOnly {
        type Row = TestRow;

        // this projection is only ever used in process, so its fingerprint only has to be distinct
        const SCHEMA_FINGERPRINT: u64 = 0x7e57_0003;

        const PROJECTION: TestProjectionKind = TestProjectionKind::SortKeyOnly;

        fn from_row(row: &TestRow) -> Self {
            SortKeyOnly {
                partition_key: row.partition_key.clone(),
                sort_key: row.sort_key.clone(),
            }
        }

        fn from_archived(row: &<TestRow as Archive>::Archived) -> Self {
            // read only the two keys out of the archive, leaving the payload where it is
            let mut pool = rkyv::de::Pool::new();
            SortKeyOnly {
                partition_key: rkyv::api::deserialize_using::<String, _, rkyv::rancor::Error>(
                    &row.partition_key,
                    &mut pool,
                )
                .unwrap(),
                sort_key: rkyv::api::deserialize_using::<String, _, rkyv::rancor::Error>(
                    &row.sort_key,
                    &mut pool,
                )
                .unwrap(),
            }
        }
    }

    impl ShoalSortedTable for TestRow {
        type Sort = String;

        fn get_sort(&self) -> Self::Sort {
            self.sort_key.clone()
        }

        fn update(&mut self, update: &SortedUpdate<Self>) {
            self.data = update.update.clone();
        }
    }

    /// A row is either sorted or unsorted in a real schema, but implementing both
    /// here lets the same fixture cover an unsorted partition without a second copy
    /// of every supporting trait.
    impl ShoalUnsortedTable for TestRow {
        /// The fixture declares no order, so its queries name their keys by nothing (item 441)
        type KeyNames = ();

        fn update(&mut self, update: &UnsortedUpdate<Self>) {
            self.data = update.update.clone();
        }
    }

    /// Apply a batch of intents to an unsorted partition map and report the counts
    ///
    /// # Arguments
    ///
    /// * `loaded` - The partitions to apply these intents over
    /// * `intents` - The intents to apply
    fn apply_unsorted(
        loaded: &mut HashMap<u64, UnsortedPartition<TestRow>>,
        intents: Vec<UnsortedIntents<TestRow>>,
    ) -> (ShouldPrune, RecoveryStats) {
        // start this batch with nothing discarded
        let mut stats = RecoveryStats::default();
        // apply every intent to the one partition these tests use
        let prune = UnsortedPartition::<TestRow>::apply_intents(loaded, 0, intents, &mut stats);
        (prune, stats)
    }

    #[test]
    /// Compaction folds only the conditional writes whose condition held at apply, judged
    /// against the partition as the fold leaves it ([F68](../../../../docs/src/features/conditional-writes.md))
    fn unsorted_compaction_folds_only_the_conditions_that_held() {
        // no archive copy: the partition starts with no row
        let mut loaded = HashMap::new();
        // build a conditional write of partition zero
        let conditional = |condition, write| {
            UnsortedIntents::Conditional(UnsortedConditionalIntent::of(UnsortedConditional { condition, write }))
        };
        let insert = |data: &str| UnsortedWrite::Insert {
            key: 0,
            row: written("a", data),
        };
        let update = |data: &str| {
            UnsortedWrite::Update(UnsortedUpdate {
                partition_key: 0,
                update: data.to_owned(),
                names: Default::default(),
            })
        };
        let (prune, _) = apply_unsorted(
            &mut loaded,
            vec![
                // nothing is stored, so this is applied
                conditional(WriteCondition::Absent, insert("one")),
                // one is stored now, so this is refused
                conditional(WriteCondition::Absent, insert("two")),
                // the row holds one, so this updates it
                conditional(WriteCondition::Matches("one".to_owned()), update("three")),
                // it no longer holds one, so this is refused
                conditional(WriteCondition::Matches("one".to_owned()), update("four")),
                // and a delete expecting four is refused too
                conditional(
                    WriteCondition::Matches("four".to_owned()),
                    UnsortedWrite::Delete { partition_key: 0, names: Default::default() },
                ),
                // one held to any field's value folds only while the row holds it (F190)
                conditional(WriteCondition::Holds(Box::new("one".to_owned())), update("five")),
                conditional(WriteCondition::Holds(Box::new("three".to_owned())), update("six")),
                conditional(
                    WriteCondition::Holds(Box::new("three".to_owned())),
                    UnsortedWrite::Delete { partition_key: 0, names: Default::default() },
                ),
                // one that takes what is the same for what is equal folds where the one before it does not (F185)
                conditional(WriteCondition::Holds(Box::new("SIX".to_owned())), update("seven")),
                conditional(WriteCondition::HoldsSame(Box::new("SIX".to_owned())), update("eight")),
                conditional(WriteCondition::HoldsSame(Box::new("SIX".to_owned())), update("nine")),
            ],
        );
        // the row holds the writes that held and nothing the refused ones carried
        assert!(matches!(prune, ShouldPrune::No));
        let MaybeRow::Row(row) = &loaded[&0].row else {
            panic!("the row was deleted by a refused write");
        };
        assert_eq!(row.data, "eight");
    }

    #[test]
    /// Compacting an update whose partition is gone counts it as data we lost
    fn apply_intents_counts_an_orphaned_update() {
        // no archive copy and no insert, so this update has nothing to land on
        let mut loaded = HashMap::new();
        let (prune, stats) = apply_unsorted(
            &mut loaded,
            vec![UnsortedIntents::update(UnsortedUpdate {
                partition_key: 0,
                update: "updated".to_owned(),
                names: Default::default(),
            })],
        );
        // we ended with no row data, so this partition is pruned
        assert!(matches!(prune, ShouldPrune::Yes));
        // and the update we could not apply is counted as loss
        assert_eq!(stats.orphaned_updates, 1);
        assert!(!stats.is_clean());
    }

    #[test]
    /// Compacting an update onto a partition this batch deleted is not data loss
    ///
    /// A delete here drops the partition outright rather than tombstoning it, so
    /// without tracking the delete this looks identical to an orphaned update.
    fn apply_intents_separates_deleted_partitions_from_lost_ones() {
        // insert a partition, delete it, then update it - all in one batch
        let mut loaded = HashMap::new();
        let (prune, stats) = apply_unsorted(
            &mut loaded,
            vec![
                UnsortedIntents::Insert(TestRow::new("a")),
                UnsortedIntents::Delete { partition_key: 0, names: Default::default() },
                UnsortedIntents::update(UnsortedUpdate {
                    partition_key: 0,
                    update: "updated".to_owned(),
                    names: Default::default(),
                }),
            ],
        );
        // the delete still wins, so this partition is pruned
        assert!(matches!(prune, ShouldPrune::Yes));
        // but the update it swallowed was meant to be dropped
        assert_eq!(stats.updates_after_delete, 1);
        assert_eq!(stats.orphaned_updates, 0);
        assert!(stats.is_clean());
    }

    #[test]
    /// An update applied over an existing partition counts as nothing
    fn apply_intents_counts_nothing_when_it_applies() {
        // start from a partition that is already on disk
        let mut loaded = HashMap::new();
        loaded.insert(0, UnsortedPartition::new(0, TestRow::new("a")));
        let (prune, stats) = apply_unsorted(
            &mut loaded,
            vec![UnsortedIntents::update(UnsortedUpdate {
                partition_key: 0,
                update: "updated".to_owned(),
                names: Default::default(),
            })],
        );
        // we still hold live row data so nothing is pruned
        assert!(matches!(prune, ShouldPrune::No));
        // and the update landed, so this recovery discarded nothing
        assert_eq!(stats, RecoveryStats::default());
        let MaybeRow::Row(row) = &loaded.get(&0).unwrap().row else {
            panic!("our row was replaced by a tombstone");
        };
        assert_eq!(row.data, "updated");
    }

    /// A fold that begins with an insert or a delete is the same over an archived copy as over
    /// none, so a merge need not read the copy
    /// ([O150](../../../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole))
    ///
    /// Every list of intents that begins with either, followed by up to three of an update, a
    /// delete, an insert and conditional writes that hold or are refused against what the fold
    /// holds, is applied once with the partition's archived copy loaded and once without, and
    /// both end with the same row, the same verdict and the same counts. A conditional write
    /// first is judged against the copy, and an update first lands on it, so neither replaces
    /// the partition whole.
    #[test]
    fn an_unsorted_fold_from_an_insert_or_delete_needs_no_archive_copy() {
        use crate::server::tables::storage::IntentReadSupport;
        // an intent of partition zero, by a code: 0 insert, 1 delete, 2 update, 3 a conditional
        // insert if absent, 4 a conditional update if the row holds "old", 5 one if it holds
        // "new", 6 a conditional delete if it holds "new", 7 a conditional delete if absent
        let intent = |code: u8| -> UnsortedIntents<TestRow> {
            let conditional = |condition, write| {
                UnsortedIntents::Conditional(UnsortedConditionalIntent::of(UnsortedConditional { condition, write }))
            };
            let update = |data: &str| {
                UnsortedWrite::Update(UnsortedUpdate {
                    partition_key: 0,
                    update: data.to_owned(),
                    names: Default::default(),
                })
            };
            match code {
                0 => UnsortedIntents::Insert(written("a", "new")),
                1 => UnsortedIntents::Delete { partition_key: 0, names: Default::default() },
                2 => UnsortedIntents::update(UnsortedUpdate {
                    partition_key: 0,
                    update: "updated".to_owned(),
                    names: Default::default(),
                }),
                3 => conditional(
                    WriteCondition::Absent,
                    UnsortedWrite::Insert {
                        key: 0,
                        row: written("a", "absent"),
                    },
                ),
                4 => conditional(WriteCondition::Matches("old".to_owned()), update("was old")),
                5 => conditional(WriteCondition::Matches("new".to_owned()), update("was new")),
                6 => conditional(
                    WriteCondition::Matches("new".to_owned()),
                    UnsortedWrite::Delete { partition_key: 0, names: Default::default() },
                ),
                _ => conditional(
                    WriteCondition::Absent,
                    UnsortedWrite::Delete { partition_key: 0, names: Default::default() },
                ),
            }
        };
        // what a fold left of partition zero: its row's payload, or nothing
        let left = |loaded: &HashMap<u64, UnsortedPartition<TestRow>>| match loaded.get(&0) {
            Some(partition) => match &partition.row {
                MaybeRow::Row(row) => Some(row.data.clone()),
                _ => Some("a tombstone".to_owned()),
            },
            None => None,
        };
        // the only intents that replace an unsorted partition whole are a plain insert and delete
        for code in 0..8u8 {
            let replaces = <UnsortedPartition<TestRow> as IntentReadSupport<TestRow>>::replaces_whole(&intent(code));
            assert_eq!(replaces, code < 2, "intent {code} replaces its partition whole: {replaces}");
        }
        // every tail of up to three intents after each of the two that replace a partition whole
        let mut tails: Vec<Vec<u8>> = vec![Vec::new()];
        for length in 1..=3 {
            let mut longer = Vec::new();
            for tail in tails.iter().filter(|tail| tail.len() == length - 1) {
                for code in 0..8u8 {
                    let mut next = tail.clone();
                    next.push(code);
                    longer.push(next);
                }
            }
            tails.extend(longer);
        }
        for first in 0..2u8 {
            for tail in &tails {
                let codes: Vec<u8> = std::iter::once(first).chain(tail.iter().copied()).collect();
                let build = || codes.iter().map(|code| intent(*code)).collect::<Vec<_>>();
                // the fold over the archived copy, as a merge that read it folds
                let mut read = HashMap::new();
                read.insert(0, UnsortedPartition::new(0, written("a", "old")));
                let (read_prune, read_stats) = apply_unsorted(&mut read, build());
                // and over nothing, as a merge that did not read it folds
                let mut unread = HashMap::new();
                let (unread_prune, unread_stats) = apply_unsorted(&mut unread, build());
                assert_eq!(left(&read), left(&unread), "intents {codes:?} left another row");
                assert_eq!(
                    matches!(read_prune, ShouldPrune::Yes),
                    matches!(unread_prune, ShouldPrune::Yes),
                    "intents {codes:?} were judged prunable one way and not the other"
                );
                assert_eq!(read_stats, unread_stats, "intents {codes:?} counted otherwise");
            }
        }
    }

    /// A row of the fold tests, with a payload that says which write put it there
    ///
    /// # Arguments
    ///
    /// * `sort_key` - The row's sort key
    /// * `data` - Its payload
    fn written(sort_key: &str, data: &str) -> TestRow {
        TestRow {
            partition_key: "partition".to_owned(),
            sort_key: sort_key.to_owned(),
            data: data.to_owned(),
        }
    }

    /// A partition's live rows as `(sort key, payload)`, in order
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    fn live(partition: &SortedPartition<TestRow>) -> Vec<(String, String)> {
        partition
            .live_rows()
            .map(|(sort, row)| (sort.clone(), row.data.clone()))
            .collect()
    }

    /// Archive a partition and read it back, as a record on disk is
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    fn round_trip(partition: &SortedPartition<TestRow>) -> SortedPartition<TestRow> {
        let bytes = RkyvSupport::serialize(partition).expect("archived");
        SortedPartition::<TestRow>::decode(&bytes).expect("read back")
    }

    /// A batch of inserts and deletes, made up from a seed
    ///
    /// # Arguments
    ///
    /// * `seed` - Where the made up sequence starts
    /// * `batch` - Which batch this is, which each payload names
    fn made_up_batch(seed: &mut u64, batch: usize) -> Vec<SortedIntents<TestRow>> {
        // a small generator is enough: the point is many orders of the same few keys
        let mut next = || {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            *seed
        };
        let len = 1 + (next() % 12) as usize;
        (0..len)
            .map(|at| {
                let key = format!("k{}", next() % 10);
                if next() % 3 == 0 {
                    SortedIntents::delete(0, key)
                } else {
                    SortedIntents::insert(written(&key, &format!("b{batch}w{at}")))
                }
            })
            .collect()
    }

    #[test]
    /// A chain folded over its base holds exactly what merging every batch whole would
    ///
    /// Every batch after the first is written as a fragment, archived and read back as a record
    /// is, and folded over the base; the same batches applied whole to one partition are the
    /// oracle. Rows overwritten, deleted, deleted and written again, and deleted from a
    /// partition that never had them all occur across the seeds
    /// ([F61](../../../../docs/src/features/fragmented-partitions.md)).
    fn a_folded_chain_holds_what_a_whole_merge_does() {
        for seed in 1..200u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            // the oracle: every batch applied whole, as a merge without fragments does
            let mut whole: HashMap<u64, SortedPartition<TestRow>> = HashMap::new();
            let mut stats = RecoveryStats::default();
            // the base is the first batch, merged whole
            let first = made_up_batch(&mut state, 0);
            let mut base_map: HashMap<u64, SortedPartition<TestRow>> = HashMap::new();
            SortedPartition::<TestRow>::apply_intents(&mut base_map, 0, clone_batch(&first), &mut stats);
            SortedPartition::<TestRow>::apply_intents(&mut whole, 0, first, &mut stats);
            let mut chained = round_trip(base_map.get(&0).expect("a base"));
            // then up to eight fragments, each archived, read back and folded in turn
            for batch in 1..9 {
                let intents = made_up_batch(&mut state, batch);
                let fragment = match SortedPartition::<TestRow>::fragment(0, clone_batch(&intents), usize::MAX) {
                    Ok(fragment) => fragment,
                    Err(_) => panic!("a batch of inserts and deletes was handed back"),
                };
                SortedPartition::<TestRow>::apply_intents(&mut whole, 0, intents, &mut stats);
                IntentReadSupport::fold(&mut chained, round_trip(&fragment));
                let expected = whole.get(&0).map(live).unwrap_or_default();
                assert_eq!(live(&chained), expected, "seed {seed}, batch {batch}");
                // what a fold leaves is what an archive holds: no tombstones, and the live
                // entries' size, each row with its key and its share of a node (item 196)
                assert_eq!(chained.tombstones, 0);
                assert!(chained.rows.values().all(|row| matches!(row, MaybeRow::Row(_))));
                assert_eq!(chained.size, chained.recounted(), "seed {seed}, batch {batch}");
                // and archiving the fold changes none of it
                assert_eq!(live(&round_trip(&chained)), expected);
            }
        }
    }

    /// A chain's fragments folded over its base in one pass leave what folding them in turn leaves and
    /// what applying every batch whole leaves: rows overwritten, deleted, and deleted and written again
    /// across the fragments, none of their tombstones left, its size its live rows'
    /// ([item 474](../../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md))
    #[test]
    fn a_chain_folded_in_one_pass_holds_what_it_does_folded_in_turn() {
        for seed in 1..200u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            // the oracle and the base, as the fold in turn above has them
            let mut whole: HashMap<u64, SortedPartition<TestRow>> = HashMap::new();
            let mut stats = RecoveryStats::default();
            let first = made_up_batch(&mut state, 0);
            let mut base_map: HashMap<u64, SortedPartition<TestRow>> = HashMap::new();
            SortedPartition::<TestRow>::apply_intents(&mut base_map, 0, clone_batch(&first), &mut stats);
            SortedPartition::<TestRow>::apply_intents(&mut whole, 0, first, &mut stats);
            let base = base_map.get(&0).expect("a base");
            let mut in_turn = round_trip(base);
            let mut in_one = round_trip(base);
            // eight fragments, each archived and read back, folded in turn and kept for one pass
            let mut later = Vec::new();
            for batch in 1..9 {
                let intents = made_up_batch(&mut state, batch);
                let fragment = match SortedPartition::<TestRow>::fragment(0, clone_batch(&intents), usize::MAX) {
                    Ok(fragment) => fragment,
                    Err(_) => panic!("a batch of inserts and deletes was handed back"),
                };
                SortedPartition::<TestRow>::apply_intents(&mut whole, 0, intents, &mut stats);
                IntentReadSupport::fold(&mut in_turn, round_trip(&fragment));
                later.push(round_trip(&fragment));
            }
            IntentReadSupport::fold_all(&mut in_one, later);
            let expected = whole.get(&0).map(live).unwrap_or_default();
            assert_eq!(live(&in_one), expected, "seed {seed}");
            assert_eq!(live(&in_one), live(&in_turn), "seed {seed}");
            assert_eq!(in_one.tombstones, 0);
            assert!(in_one.rows.values().all(|row| matches!(row, MaybeRow::Row(_))));
            assert_eq!(in_one.size, in_turn.size, "seed {seed}");
            assert_eq!(in_one.size, in_one.recounted(), "seed {seed}");
        }
    }

    /// A copy of a batch of intents, since applying one consumes it
    ///
    /// # Arguments
    ///
    /// * `batch` - The intents
    fn clone_batch(batch: &[SortedIntents<TestRow>]) -> Vec<SortedIntents<TestRow>> {
        batch
            .iter()
            .map(|intent| match intent {
                SortedIntents::Insert(row) => SortedIntents::insert(row.clone()),
                SortedIntents::Delete { sort_key, .. } => {
                    SortedIntents::delete(0, sort_key.clone())
                }
                SortedIntents::Update(update) => SortedIntents::Update(update.clone()),
                SortedIntents::Conditional(conditional) => {
                    SortedIntents::Conditional(conditional.clone())
                }
                SortedIntents::Named { named } => SortedIntents::Named { named: named.clone() },
                SortedIntents::Bounded { bounded } => SortedIntents::Bounded {
                    bounded: crate::server::tables::persistent::sorted::BoundedSortedUpdate {
                        update: bounded.update.clone(),
                        bound: bounded.bound,
                    },
                },
                SortedIntents::BoundedConditional { bounded } => SortedIntents::BoundedConditional {
                    bounded: crate::server::tables::persistent::sorted::BoundedSortedConditional {
                        conditional: bounded.conditional.clone(),
                        bound: bounded.bound,
                    },
                },
            })
            .collect()
    }

    #[test]
    /// A batch holding a conditional write is handed back whole, since a fragment has no row to
    /// judge its condition against ([F68](../../../../docs/src/features/conditional-writes.md))
    fn a_batch_with_a_condition_is_not_a_fragment() {
        let batch = vec![
            SortedIntents::insert(written("a", "one")),
            SortedIntents::Conditional(SortedConditionalIntent::of(SortedConditional {
                condition: WriteCondition::Absent,
                write: SortedWrite::Insert {
                    key: 0,
                    row: written("b", "two"),
                },
            })),
        ];
        let Err(back) = SortedPartition::<TestRow>::fragment(0, batch, usize::MAX) else {
            panic!("a batch with a conditional write became a fragment");
        };
        // every intent comes back, in order, for the merge to judge and apply whole
        assert_eq!(back.len(), 2);
        assert!(matches!(back[1], SortedIntents::Conditional(_)));
    }

    #[test]
    /// Compaction folds only the conditional writes whose condition held at apply, judged
    /// against the partition as the fold leaves it ([F68](../../../../docs/src/features/conditional-writes.md))
    fn sorted_compaction_folds_only_the_conditions_that_held() {
        // a base holding a neighbour, which no condition here names
        let mut base = SortedPartition::<TestRow>::new(0);
        base.insert(written("b", "neighbour"));
        let mut loaded = HashMap::from([(0, round_trip(&base))]);
        // build a conditional write of the row at sort key a
        let conditional =
            |condition, write| SortedIntents::Conditional(SortedConditionalIntent::of(SortedConditional { condition, write }));
        let insert = |data: &str| SortedWrite::Insert {
            key: 0,
            row: written("a", data),
        };
        let intents = vec![
            // a holds nothing, so this is applied
            conditional(WriteCondition::Absent, insert("one")),
            // a holds one now, so this is refused
            conditional(WriteCondition::Absent, insert("two")),
            // a holds one, so this replaces it
            conditional(WriteCondition::Matches("one".to_owned()), insert("three")),
            // a no longer holds one, so this is refused
            conditional(WriteCondition::Matches("one".to_owned()), insert("four")),
            // and a delete expecting three takes it, then an insert expecting nothing returns
            conditional(
                WriteCondition::Matches("three".to_owned()),
                SortedWrite::Delete {
                    partition_key: 0,
                    sort_key: "a".to_owned(),
                    names: fixture_names(&[0]),
                },
            ),
            // one held to any field's value is refused of a row that is gone, and once it holds another (F190)
            conditional(WriteCondition::Holds(Box::new("three".to_owned())), insert("gone")),
            conditional(WriteCondition::Absent, insert("four")),
            conditional(WriteCondition::Holds(Box::new("three".to_owned())), insert("stale")),
            conditional(WriteCondition::Holds(Box::new("four".to_owned())), insert("five")),
            // one that takes what is the same for what is equal is applied where the one before it is not (F185)
            conditional(WriteCondition::Holds(Box::new("FIVE".to_owned())), insert("six")),
            conditional(WriteCondition::HoldsSame(Box::new("FIVE".to_owned())), insert("seven")),
            conditional(WriteCondition::HoldsSame(Box::new("FIVE".to_owned())), insert("eight")),
        ];
        let mut stats = RecoveryStats::default();
        SortedPartition::<TestRow>::apply_intents(&mut loaded, 0, intents, &mut stats);
        // the fold holds the writes that held and the neighbour nothing named
        assert_eq!(
            live(&loaded[&0]),
            vec![
                ("a".to_owned(), "seven".to_owned()),
                ("b".to_owned(), "neighbour".to_owned())
            ]
        );
    }

    #[test]
    /// A whole sorted partition judges a row it lacks as absent; one partly read cannot say
    fn a_partly_read_sorted_partition_defers_a_row_it_lacks() {
        let mut partition = SortedPartition::<TestRow>::new(0);
        partition.insert(written("b", "held"));
        // a partition that may have rows on disk cannot judge a row it does not hold
        assert!(partition
            .judge(&"a".to_owned(), &WriteCondition::Absent)
            .is_none());
        // but it can judge one it holds
        assert_eq!(
            partition.judge(&"b".to_owned(), &WriteCondition::Absent),
            Some(Err(ConditionRefusal::RowExists))
        );
        // and once it is known to be whole, a row it lacks is absent
        partition.check_disk = false;
        assert_eq!(
            partition.judge(&"a".to_owned(), &WriteCondition::Absent),
            Some(Ok(()))
        );
    }

    #[test]
    /// A batch holding an update is handed back whole, since a fragment has no row to change
    fn a_batch_with_an_update_is_not_a_fragment() {
        let batch = vec![
            SortedIntents::insert(written("a", "one")),
            SortedIntents::update(SortedUpdate {
                partition_key: 0,
                sort_key: "b".to_owned(),
                update: "two".to_owned(),
                names: fixture_names(&[0]),
            }),
        ];
        let Err(back) = SortedPartition::<TestRow>::fragment(0, batch, usize::MAX) else {
            panic!("a batch with an update became a fragment");
        };
        // every intent comes back, in order, for the merge to apply whole
        assert_eq!(back.len(), 2);
        assert!(matches!(back[0], SortedIntents::Insert(_)));
        assert!(matches!(back[1], SortedIntents::Update(_)));
    }

    #[test]
    /// A fragment carries a delete as a tombstone, which the fold removes the base's row with
    fn a_fragment_deletes_a_base_row_by_tombstone() {
        let mut base = SortedPartition::<TestRow>::new(0);
        base.insert(written("a", "base"));
        base.insert(written("b", "base"));
        let base = round_trip(&base);
        let Ok(fragment) = SortedPartition::<TestRow>::fragment(
            0,
            vec![SortedIntents::delete(0, "a".to_owned()), SortedIntents::insert(written("c", "new"))],
            usize::MAX,
        ) else {
            panic!("inserts and deletes were handed back");
        };
        // the tombstone survives archiving, which is what the fold reads
        let fragment = round_trip(&fragment);
        assert!(matches!(fragment.rows.get("a"), Some(MaybeRow::Tombstone)));
        let mut folded = base;
        IntentReadSupport::fold(&mut folded, fragment);
        assert_eq!(
            live(&folded),
            vec![("b".to_owned(), "base".to_owned()), ("c".to_owned(), "new".to_owned())]
        );
    }

    #[test]
    /// A delete leaves a tombstone behind and reinserting the row takes it away
    fn tombstones_are_counted() {
        // build a partition with two rows in it
        let mut partition = SortedPartition::<TestRow>::new(0);
        partition.insert(TestRow::new("a"));
        partition.insert(TestRow::new("b"));
        assert_eq!(partition.tombstones, 0);
        // delete one of them
        assert!(partition.remove(&"a".to_owned()).is_some());
        assert_eq!(partition.tombstones, 1);
        // deleting a row that is already a tombstone changes nothing
        assert!(partition.remove(&"a".to_owned()).is_none());
        assert_eq!(partition.tombstones, 1);
        // an unconditional tombstone for a key we have never seen still counts, since
        // it is shadowing a row that may be sitting in an archive
        partition.tombstone(&"c".to_owned());
        assert_eq!(partition.tombstones, 2);
        // reinserting a deleted row takes its tombstone away
        partition.insert(TestRow::new("a"));
        assert_eq!(partition.tombstones, 1);
    }

    /// A piece ends once its copy is past its deadline, the clock read every fourth row, so it runs
    /// at most three rows past it; a piece bounded to fewer rows never reads the clock, and one
    /// with no deadline takes what its bytes and rows let it
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
    #[test]
    fn a_piece_ends_at_its_deadline_on_every_fourth_row() {
        // twenty rows, a tombstone among them
        let mut partition = SortedPartition::<TestRow>::new(0);
        for at in 0..20 {
            partition.insert(TestRow::new(&format!("{at:02}")));
        }
        partition.tombstone(&"05".to_owned());
        // a deadline already past ends the piece at its fourth row
        let past = Some(std::time::Instant::now());
        let (piece, more) = partition.piece(None, usize::MAX, 100, past);
        assert_eq!((piece.rows.len(), more), (4, true));
        // and the next piece goes on after it, four more
        let last = piece.rows.keys().next_back().cloned();
        let (next, more) = partition.piece(last.as_ref(), usize::MAX, 100, past);
        assert_eq!(next.rows.keys().next().map(String::as_str), Some("04"));
        assert_eq!((next.rows.len(), more), (4, true));
        // a piece bounded to three rows ends at them, its clock never read
        let (piece, _) = partition.piece(None, usize::MAX, 3, past);
        assert_eq!(piece.rows.len(), 3);
        // with no deadline, every row its bounds let it take, the tombstone counted
        let (piece, more) = partition.piece(None, usize::MAX, 100, None);
        assert_eq!((piece.rows.len(), piece.tombstones, more), (20, 1, false));
        // and a deadline far off changes nothing
        let far = std::time::Instant::now().checked_add(std::time::Duration::from_secs(60));
        let (piece, more) = partition.piece(None, usize::MAX, 100, far);
        assert_eq!((piece.rows.len(), more), (20, false));
    }

    /// A piece's size is what `recounted` counts of its own rows, counted as it copies them, so no
    /// second walk counts them again; rows whose strings hold spare room are copied without it,
    /// and their piece is counted by its copies, not by the rows it copied
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
    #[test]
    fn a_pieces_size_is_its_rows_recount() {
        // rows whose strings hold spare room, which a copy does not keep, and a tombstone
        let mut partition = SortedPartition::<TestRow>::new(0);
        for at in 0..12 {
            let mut data = String::with_capacity(256);
            data.push_str("data");
            let mut row = TestRow::new(&format!("{at:02}"));
            row.data = data;
            partition.insert(row);
        }
        partition.tombstone(&"03".to_owned());
        assert_eq!(partition.size, partition.recounted());
        // each piece, the first and one after a cursor, counted as its own recount counts it
        for after in [None, Some("05".to_owned())] {
            let (piece, _) = partition.piece(after.as_ref(), usize::MAX, 100, None);
            assert_eq!(piece.size, piece.recounted(), "after {after:?}");
        }
        // and smaller than the rows it copied: the copies hold no spare room
        let (piece, _) = partition.piece(None, usize::MAX, 100, None);
        assert!(piece.size < partition.size, "{} of {}", piece.size, partition.size);
    }

    /// A piece taken where its rows lie archives to the bytes its copy serializes to, cut at the same
    /// row by its bytes, its rows or its deadline, its size, its last key and whether rows lie past it
    /// the same, for rows holding no spare room as every row a write decoded holds
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    #[test]
    fn a_borrowed_piece_is_its_copys_bytes() {
        // thirty rows of growing bodies, two tombstones among them
        let mut partition = SortedPartition::<TestRow>::new(7);
        for at in 0..30 {
            let mut row = TestRow::new(&format!("{at:02}"));
            row.data = "d".repeat(at * 13);
            partition.insert(row);
        }
        partition.tombstone(&"05".to_owned());
        partition.tombstone(&"17".to_owned());
        let past = Some(std::time::Instant::now());
        // the first piece, one after a cursor, one cut by its bytes, one by its rows, one by a deadline
        // past, and every row
        let asks: [(Option<String>, usize, usize, Option<std::time::Instant>); 6] = [
            (None, 2_000, 100, None),
            (Some("09".to_owned()), 2_000, 100, None),
            (None, 900, 100, None),
            (None, usize::MAX, 7, None),
            (Some("03".to_owned()), usize::MAX, 100, past),
            (None, usize::MAX, 100, None),
        ];
        crate::server::tables::walk::StepSerializer::with(|step| {
            for (after, bytes, rows, until) in asks {
                let (copy, copy_more) = partition.piece(after.as_ref(), bytes, rows, until);
                let (borrowed, more) = partition.piece_ref(after.as_ref(), bytes, rows, until);
                let ask = format!("after {after:?}, {bytes} bytes, {rows} rows, timed {}", until.is_some());
                assert_eq!((borrowed.rows(), more), (copy.rows.len(), copy_more), "{ask}");
                assert_eq!(borrowed.size(), copy.size, "{ask}");
                assert_eq!(borrowed.last(), copy.rows.keys().next_back(), "{ask}");
                let written = step.serialize(&borrowed, borrowed.size()).expect("a borrowed piece archives");
                let expected = RkyvSupport::serialize(&copy).expect("a copied piece archives");
                assert_eq!(written.as_slice(), expected.as_slice(), "{ask}");
            }
        });
    }

    /// A piece taken where its rows lie ends at its deadline on every fourth row, as its copy did, and
    /// counts a row holding spare room where it lies, with that room, so its size is at least its
    /// copy's and its rows archive alike
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md),
    /// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    #[test]
    fn a_borrowed_piece_ends_at_its_deadline_and_counts_rows_where_they_lie() {
        // twenty rows whose strings hold spare room, a tombstone among them
        let mut partition = SortedPartition::<TestRow>::new(0);
        for at in 0..20 {
            let mut data = String::with_capacity(256);
            data.push_str("data");
            let mut row = TestRow::new(&format!("{at:02}"));
            row.data = data;
            partition.insert(row);
        }
        partition.tombstone(&"05".to_owned());
        // a deadline already past ends the piece at its fourth row, and the next goes on after it
        let past = Some(std::time::Instant::now());
        let (piece, more) = partition.piece_ref(None, usize::MAX, 100, past);
        assert_eq!((piece.rows(), more), (4, true));
        let (next, more) = partition.piece_ref(piece.last(), usize::MAX, 100, past);
        assert_eq!((next.rows(), more), (4, true));
        // a piece bounded to three rows ends at them, its clock never read
        let (piece, _) = partition.piece_ref(None, usize::MAX, 3, past);
        assert_eq!(piece.rows(), 3);
        // every row with no deadline, counted where they lie: more than the copies, which drop the room
        let (borrowed, more) = partition.piece_ref(None, usize::MAX, 100, None);
        let (copy, _) = partition.piece(None, usize::MAX, 100, None);
        assert_eq!((borrowed.rows(), more), (20, false));
        assert!(borrowed.size() > copy.size, "{} against {}", borrowed.size(), copy.size);
        assert_eq!(borrowed.size(), partition.size, "a piece of every row is counted as its partition is");
        // and its rows archive as the copy's do
        let written = crate::server::tables::walk::StepSerializer::with(|step| step.serialize(&borrowed, 0))
            .expect("a borrowed piece archives");
        let read = rkyv::access::<super::ArchivedSortedPartitionLayout<String, TestRow>, rkyv::rancor::Error>(&written)
            .expect("a borrowed piece validates");
        let copied = RkyvSupport::serialize(&copy).expect("a copied piece archives");
        let copied = rkyv::access::<super::ArchivedSortedPartitionLayout<String, TestRow>, rkyv::rancor::Error>(&copied)
            .expect("a copied piece validates");
        // each read back as the layout a client reads, its rows compared as they print
        let read: crate::shared::partitions::SortedPartitionLayout<String, TestRow> =
            rkyv::deserialize::<_, rkyv::rancor::Error>(read).expect("a borrowed piece reads back");
        let copied: crate::shared::partitions::SortedPartitionLayout<String, TestRow> =
            rkyv::deserialize::<_, rkyv::rancor::Error>(copied).expect("a copied piece reads back");
        assert_eq!(format!("{:?}", read.rows), format!("{:?}", copied.rows));
    }

    /// A row whose own count reaches a piece's bytes is taken alone: a piece ends before it unless it
    /// is the piece's first row, the borrowed piece and its copy alike, each archiving to the same bytes
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    #[test]
    fn a_row_past_a_pieces_bytes_is_taken_alone() {
        // ten small rows over an archive, the sixth past a piece's bytes on its own
        let mut partition = SortedPartition::<TestRow>::new(3);
        for at in 0..10 {
            partition.insert(TestRow::new(&format!("{at:02}")));
        }
        let mut big = TestRow::new("05");
        big.data = "x".repeat(8_192);
        partition.insert(big);
        partition.check_disk = true;
        let bytes = 4_096;
        let four = "04".to_owned();
        let five = "05".to_owned();
        // the first piece takes the five small rows before it and ends before it, short of its bytes
        let (first, more) = partition.piece_ref(None, bytes, 100, None);
        assert_eq!((first.rows(), more), (5, true));
        assert_eq!(first.last(), Some(&four));
        // the next takes it alone
        let (alone, more) = partition.piece_ref(Some(&four), bytes, 100, None);
        assert_eq!((alone.rows(), more), (1, true));
        assert_eq!(alone.last(), Some(&five));
        // and the rest after it as before
        let (rest, more) = partition.piece_ref(Some(&five), bytes, 100, None);
        assert_eq!((rest.rows(), more), (4, false));
        // the copy cuts the same pieces, and each borrowed piece archives to its copy's bytes
        crate::server::tables::walk::StepSerializer::with(|step| {
            for (after, piece) in [(None, &first), (Some(&four), &alone), (Some(&five), &rest)] {
                let (copy, _) = partition.piece(after, bytes, 100, None);
                assert_eq!(copy.rows.len(), piece.rows(), "after {after:?}");
                let written = step.serialize(piece, piece.size()).expect("a borrowed piece archives");
                let expected = RkyvSupport::serialize(&copy).expect("a copied piece archives");
                assert_eq!(written.as_slice(), expected.as_slice(), "after {after:?}");
            }
        });
        // a row past the bytes that is a piece's first is taken as every first row is
        let (only, more) = partition.piece_ref(Some(&four), 1, 100, None);
        assert_eq!((only.rows(), more), (1, true));
        // and rows that reach the bytes together are taken together, as before
        let (several, _) = partition.piece_ref(None, 300, 100, None);
        assert!(several.rows() > 1, "{} rows", several.rows());
    }

    /// Build an update for one row of our test partition
    ///
    /// # Arguments
    ///
    /// * `sort_key` - The sort key of the row to update
    fn update_for(sort_key: &str) -> SortedUpdate<TestRow> {
        SortedUpdate {
            partition_key: 0,
            sort_key: sort_key.to_owned(),
            update: "updated".to_owned(),
            names: fixture_names(&[0]),
        }
    }

    #[test]
    /// An update is measured with its values swapped in and back out, leaving the row and the update as
    /// they were, and is refused only when the row it leaves is past its bound and larger than before
    /// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    fn an_update_is_held_to_its_bound_by_the_row_it_leaves() {
        // a row of a kibibyte, and what its archive measures
        let mut row = TestRow::new("a");
        row.data = "d".repeat(1024);
        let before = row.archived_len().expect("a row is measured") as u64;
        // swapping twice leaves both as they were
        let mut update = "u".repeat(4096);
        row.swap_update(&mut update);
        assert_eq!((row.data.len(), update.len()), (4096, 1024));
        row.swap_update(&mut update);
        assert_eq!((row.data.len(), update.len()), (1024, 4096));
        // an update within its bound is never refused, and the judgment changes nothing
        assert!(!super::row_grows_past(&mut row, &mut update, before + 4096).expect("measured"));
        assert_eq!((row.data.len(), update.len()), (1024, 4096));
        // one past it that grows the row is
        assert!(super::row_grows_past(&mut row, &mut update, before + 1024).expect("measured"));
        assert_eq!((row.data.len(), update.len()), (1024, 4096));
        // one past it that leaves the row no larger is not, however far past the row already is
        let mut same = "s".repeat(1024);
        assert!(!super::row_grows_past(&mut row, &mut same, 16).expect("measured"));
        let mut smaller = "s".repeat(10);
        assert!(!super::row_grows_past(&mut row, &mut smaller, 16).expect("measured"));
        // a partition's judgment takes its live row at the update's sort key, and none for a key it lacks
        let mut partition = partition_of(&["a"]);
        let mut grow = update_for("a");
        grow.update = "g".repeat(1 << 16);
        assert!(partition.grows_past(&mut grow, 4096).expect("measured"));
        let mut missing = update_for("zz");
        missing.update = "g".repeat(1 << 16);
        assert!(!partition.grows_past(&mut missing, 4096).expect("measured"));
    }

    #[test]
    /// Putting back a row a delete removed undoes the removal exactly
    ///
    /// A delete whose commit failed puts its row back rather than leaving the table ahead of its
    /// log, so what `restore` leaves has to be what `remove` found: the row, the size and the
    /// tombstone count ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    fn restoring_a_removed_row_undoes_the_removal() {
        // a partition of two rows, and what it looks like before anything is removed
        let mut partition = partition_of(&["a", "b"]);
        let (size, tombstones) = (partition.size, partition.tombstones);
        // remove one, which leaves a tombstone in its place
        let (row_size, row) = partition
            .remove(&"a".to_owned())
            .expect("a live row was not removed");
        assert!(matches!(
            partition.rows.get(&"a".to_owned()),
            Some(MaybeRow::Tombstone)
        ));
        // and put it back
        partition.restore("a".to_owned(), row, row_size);
        // the row is live again, and nothing about the partition shows it ever left
        let Some(MaybeRow::Row(restored)) = partition.rows.get(&"a".to_owned()) else {
            panic!("the restored row is not live");
        };
        assert_eq!(restored.sort_key, "a");
        assert_eq!(partition.size, size);
        assert_eq!(partition.tombstones, tombstones);
        assert_eq!(partition.rows.len(), 2);
    }

    #[test]
    /// An update found through `live_row_mut` and applied with `update_row` is the update
    /// `update` applies, in size as well as in data
    fn an_update_split_around_a_commit_is_the_same_update() {
        // two copies of one partition, updated the two ways
        let mut whole = partition_of(&["a"]);
        let mut split = partition_of(&["a"]);
        let diff = whole
            .update(&update_for("a"))
            .expect("a live row was not updated");
        // find the row, then apply to it, as a write does around its commit
        let row = split
            .live_row_mut(&"a".to_owned())
            .expect("a live row was not found");
        let split_diff = SortedPartition::update_row(row, &update_for("a"));
        split.resize(split_diff);
        // both came to the same thing
        assert_eq!(diff, split_diff);
        assert_eq!(whole.size, split.size);
        let Some(MaybeRow::Row(row)) = split.rows.get(&"a".to_owned()) else {
            panic!("our row was replaced by a tombstone");
        };
        assert_eq!(row.data, "updated");
        // and neither a tombstone nor a missing row can be found to change
        split.remove(&"a".to_owned());
        assert!(split.live_row_mut(&"a".to_owned()).is_none());
        assert!(split.live_row_mut(&"b".to_owned()).is_none());
    }

    #[test]
    /// A replayed update that lands on a live row is applied and counted as nothing
    fn replay_update_applies_to_a_live_row() {
        // build a partition holding the row our update names
        let mut partition = SortedPartition::<TestRow>::new(0);
        partition.insert(TestRow::new("a"));
        // replay an update over it
        let mut stats = RecoveryStats::default();
        replay_update(&mut partition, &update_for("a"), &mut stats);
        // the update landed, so nothing was discarded
        assert_eq!(stats, RecoveryStats::default());
        // and the row carries it
        let MaybeRow::Row(row) = partition.rows.get(&"a".to_owned()).unwrap() else {
            panic!("our row was replaced by a tombstone");
        };
        assert_eq!(row.data, "updated");
    }

    #[test]
    /// A replayed update onto a deleted row is not counted as data loss
    ///
    /// `SortedPartition::update` answers `None` for a tombstoned row and for a row
    /// that was never there, and only one of those means anything went missing.
    fn replay_update_separates_deleted_rows_from_lost_ones() {
        // build a partition with one live row and one we then delete
        let mut partition = SortedPartition::<TestRow>::new(0);
        partition.insert(TestRow::new("a"));
        partition.remove(&"a".to_owned());
        // an update onto the row a delete already took is the delete working
        let mut stats = RecoveryStats::default();
        replay_update(&mut partition, &update_for("a"), &mut stats);
        assert_eq!(stats.updates_after_delete, 1);
        assert_eq!(stats.orphaned_updates, 0);
        // so this recovery has still not lost anything
        assert!(stats.is_clean());
        // an update onto a row that is simply not there is data we no longer have
        replay_update(&mut partition, &update_for("never-inserted"), &mut stats);
        assert_eq!(stats.updates_after_delete, 1);
        assert_eq!(stats.orphaned_updates, 1);
        // and that does make this recovery unclean
        assert!(!stats.is_clean());
    }

    /// Build a get for a partition with an optional limit
    ///
    /// # Arguments
    ///
    /// * `limit` - The limit to place on this get if it has one
    fn get_with_limit(limit: Option<usize>) -> SortedGet<TestRow> {
        SortedGet {
            partition_keys: vec![0],
            sort_select: SortSelect::All,
            filters: None,
            limit,
            projection: TestProjectionKind::Full,
            names: fixture_names(&[0]),
        }
    }

    /// Build a partition holding a row for each of the given sort keys
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys to build rows for
    fn partition_of(sort_keys: &[&str]) -> SortedPartition<TestRow> {
        // build an empty partition to fill
        let mut partition = SortedPartition::<TestRow>::new(0);
        // add a row for each sort key we were given
        for sort_key in sort_keys {
            partition.insert(TestRow::new(sort_key));
        }
        partition
    }

    #[test]
    /// A limit stops a scan, and takes the first rows in sort order
    fn a_limit_stops_a_partition_scan() {
        // build a partition with five rows in it
        let partition = partition_of(&["a", "b", "c", "d", "e"]);
        // scan it with a limit of two
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(Some(2));
        partition.get(&params, &mut found);
        // a limit takes the first rows in sort order, not an arbitrary two
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b"]);
    }

    #[test]
    /// A limit spans every partition a get touches rather than resetting at each one
    ///
    /// The response vec is shared by every partition of a get, so a limit checked after
    /// the push instead of before hands back one extra row for every partition past the
    /// one that filled it. This fails with four rows against that version.
    fn a_limit_is_shared_across_partitions() {
        // build two partitions of three rows each
        let first = partition_of(&["a", "b", "c"]);
        let second = partition_of(&["d", "e", "f"]);
        // scan both of them into the same response vec with a limit of three, which is
        // exactly what the first partition holds
        let get = get_with_limit(Some(3));
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        first.get(&get, &mut found);
        second.get(&get, &mut found);
        // the second partition must not have added anything
        assert_eq!(found.len(), 3);
    }

    #[test]
    /// A scan handed an already full response vec adds nothing
    ///
    /// This is the shape a get takes when it resumes after a partition was read from
    /// disk: the rows it accumulated before it blocked are handed back to it, and its
    /// limit has to be counted against those and not just against this scan.
    fn a_full_found_vec_is_left_alone() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // pretend an earlier execution of this get already found its two rows
        let mut found = RowSink::default();
        found.push_built(TestRow::new("x"));
        found.push_built(TestRow::new("y"));
        let params = get_with_limit(Some(2));
        partition.get(&params, &mut found);
        // our already full response is untouched
        assert_eq!(found.len(), 2);
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["x", "y"]);
    }

    #[test]
    /// A limit of zero scans nothing at all
    fn a_zero_limit_finds_no_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // scan it with a limit of zero
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(Some(0));
        partition.get(&params, &mut found);
        // a limit of zero is reached before a single row is read
        assert!(found.is_empty());
    }

    #[test]
    /// A get with no limit still returns every row
    fn a_get_with_no_limit_returns_every_row() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // scan it with no limit at all
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(None);
        partition.get(&params, &mut found);
        // an unlimited get is never short circuited
        assert_eq!(found.len(), 3);
    }

    /// Build a get naming some sort keys, with an optional limit
    ///
    /// The keys are handed over in the order they are given, since a scan trusts that
    /// they were normalized upstream by `split_by_shard`.
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys this get should select
    /// * `limit` - The limit to place on this get if it has one
    fn get_with_sort_keys(sort_keys: &[&str], limit: Option<usize>) -> SortedGet<TestRow> {
        SortedGet {
            partition_keys: vec![0],
            sort_select: SortSelect::Keys(sort_keys.iter().map(|key| (*key).to_owned()).collect()),
            filters: None,
            limit,
            projection: TestProjectionKind::Full,
            names: fixture_names(&[0]),
        }
    }

    /// Turn a get into one asking to be answered with the sort key projection
    ///
    /// A projection changes what a get comes back as and nothing about which rows it selects,
    /// so every test below builds its get the usual way and then projects it.
    ///
    /// # Arguments
    ///
    /// * `get` - The get to project
    fn projected(mut get: SortedGet<TestRow>) -> SortedGet<TestRow> {
        get.projection = TestProjectionKind::SortKeyOnly;
        get
    }

    /// Build a get bounding its rows by a range of sort keys
    ///
    /// # Arguments
    ///
    /// * `range` - The range of sort keys this get should select
    /// * `limit` - The limit to place on this get if it has one
    fn get_with_range(range: SortRange<String>, limit: Option<usize>) -> SortedGet<TestRow> {
        SortedGet {
            partition_keys: vec![0],
            sort_select: SortSelect::Range(range),
            filters: None,
            limit,
            projection: TestProjectionKind::Full,
            names: fixture_names(&[0]),
        }
    }

    /// Build an exists bounding its rows by a range of sort keys
    ///
    /// # Arguments
    ///
    /// * `range` - The range of sort keys this exists should check
    fn exists_with_range(range: SortRange<String>) -> SortedExists<TestRow> {
        SortedExists {
            partition_keys: vec![0],
            sort_select: SortSelect::Range(range),
            filters: None,
            names: fixture_names(&[0]),
        }
    }

    /// Build a range over a pair of borrowed sort keys
    ///
    /// # Arguments
    ///
    /// * `start` - The lower bound of the range to build
    /// * `end` - The upper bound of the range to build
    fn range_of(start: Bound<&str>, end: Bound<&str>) -> SortRange<String> {
        // owning the bound values is what a real query hands the table
        let owned = |bound: Bound<&str>| match bound {
            Bound::Included(key) => Bound::Included(key.to_owned()),
            Bound::Excluded(key) => Bound::Excluded(key.to_owned()),
            Bound::Unbounded => Bound::Unbounded,
        };
        SortRange::new(owned(start), owned(end))
    }

    /// Build an exists naming some sort keys
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys this exists should check for
    fn exists_with_sort_keys(sort_keys: &[&str]) -> SortedExists<TestRow> {
        SortedExists {
            partition_keys: vec![0],
            sort_select: SortSelect::Keys(sort_keys.iter().map(|key| (*key).to_owned()).collect()),
            filters: None,
            names: fixture_names(&[0]),
        }
    }

    #[test]
    /// A named sort key selects its own row and nothing else
    ///
    /// This is the whole of the defect: the sort keys were carried to the table and
    /// never read, so this came back with all four rows.
    fn a_named_sort_key_selects_one_row() {
        // build a partition with four rows in it
        let partition = partition_of(&["a", "b", "c", "d"]);
        // ask for one of them by sort key
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&["c"], None);
        partition.get(&params, &mut found);
        // only the row we named comes back
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["c"]);
    }

    #[test]
    /// Several named sort keys select each of their rows, in the order they were named
    fn named_sort_keys_select_their_rows() {
        // build a partition with five rows in it
        let partition = partition_of(&["a", "b", "c", "d", "e"]);
        // ask for two of them by sort key
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&["b", "d"], None);
        partition.get(&params, &mut found);
        // both of the rows we named come back and nothing else does
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["b", "d"]);
    }

    #[test]
    /// A sort key naming no row in this partition finds nothing
    fn a_missing_sort_key_finds_nothing() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for a row this partition does not hold
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&["z"], None);
        partition.get(&params, &mut found);
        // a miss is a miss, not the whole partition
        assert!(found.is_empty());
    }

    #[test]
    /// A get naming no sort keys still returns every row
    ///
    /// This pins the case that was already right, so a future selection cannot narrow a
    /// get that never asked to be narrowed.
    fn selecting_every_row_returns_every_row() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for the partition without narrowing it at all
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(None);
        partition.get(&params, &mut found);
        // every row this partition holds comes back
        assert_eq!(found.len(), 3);
    }

    #[test]
    /// A get naming an empty set of sort keys names no rows
    ///
    /// This is the one behaviour `SortSelect` changed. An empty `sort_keys` list used to
    /// mean the whole partition, because it was the only way a get could say it had not
    /// narrowed itself. `SortSelect::All` says that now, so an empty set is a set with
    /// nothing in it and selects nothing - which is what "these rows" has always meant for
    /// every other set.
    fn an_empty_sort_key_selection_returns_no_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for a set of rows without putting a single one in it
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&[], None);
        partition.get(&params, &mut found);
        // a set naming no rows selects none of them
        assert!(found.is_empty());
    }

    #[test]
    /// A tombstoned sort key is a miss and not a row
    ///
    /// A tombstone shadows a row that may still be in an archive, so a lookup that
    /// lands on one has found a deleted row rather than a live one.
    fn a_tombstoned_sort_key_is_not_found() {
        // build a partition with rows in it and delete one of them
        let mut partition = partition_of(&["a", "b", "c"]);
        partition.remove(&"b".to_owned());
        // ask for the row we just deleted
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&["b"], None);
        partition.get(&params, &mut found);
        // a deleted row is not returned by naming it
        assert!(found.is_empty());
    }

    #[test]
    /// A limit bounds a sort key selection like it bounds a scan
    fn a_limit_bounds_a_sort_key_selection() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d"]);
        // name three of them but only allow two back
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_sort_keys(&["a", "b", "c"], Some(2));
        partition.get(&params, &mut found);
        // the limit takes the first rows we named
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b"]);
    }

    #[test]
    /// An exists naming a sort key answers for that row alone
    ///
    /// This is the sharper half of the defect: the old exists returned true on the
    /// first live row it walked, so it answered "does this partition hold anything"
    /// for a partition that does not hold the named row at all.
    fn exists_answers_for_a_named_sort_key() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // a row we hold exists
        assert!(partition.exists(&exists_with_sort_keys(&["b"])));
        // a row we do not hold does not, even though this partition is not empty
        assert!(!partition.exists(&exists_with_sort_keys(&["z"])));
    }

    #[test]
    /// An exists naming several sort keys is true if any of them exists
    fn exists_is_true_for_any_named_sort_key() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // one of these two rows is held and one is not
        assert!(partition.exists(&exists_with_sort_keys(&["z", "c"])));
        // neither of these are
        assert!(!partition.exists(&exists_with_sort_keys(&["y", "z"])));
    }

    #[test]
    /// An exists naming a deleted row is false
    fn exists_is_false_for_a_tombstoned_sort_key() {
        // build a partition with rows in it and delete one of them
        let mut partition = partition_of(&["a", "b", "c"]);
        partition.remove(&"b".to_owned());
        // the row we deleted no longer exists
        assert!(!partition.exists(&exists_with_sort_keys(&["b"])));
    }

    #[test]
    /// An exists selecting every row asks whether this partition holds any live row
    fn exists_selecting_every_row_asks_about_the_partition() {
        // build an exists that has not narrowed itself at all
        let whole_partition = SortedExists {
            partition_keys: vec![0],
            sort_select: SortSelect::All,
            filters: None,
            names: fixture_names(&[0]),
        };
        // a partition with a live row in it holds something
        let mut partition = partition_of(&["a"]);
        assert!(partition.exists(&whole_partition));
        // a partition holding only a tombstone does not
        partition.remove(&"a".to_owned());
        assert!(!partition.exists(&whole_partition));
    }

    #[test]
    /// A range selects the rows between its bounds and no others
    ///
    /// This is the whole of the feature on the in memory side: a partition of n rows asked
    /// for a span of k of them seeks to the lower bound instead of walking to it.
    fn a_range_selects_its_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d", "e"]);
        // ask for the rows between two of them
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Included("b"), Bound::Included("d"));
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        // the rows inside the range come back, in sort order, and nothing else
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["b", "c", "d"]);
    }

    #[test]
    /// An excluded lower bound leaves out the row it names
    ///
    /// This is the bound paging is built on: the last row of a page is excluded so the next
    /// page starts after it rather than repeating it.
    fn an_excluded_lower_bound_skips_its_key() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for everything after the first row without including it
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Excluded("a"), Bound::Unbounded);
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        // the row the bound named is left out and the rest come back
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["b", "c"]);
    }

    #[test]
    /// An excluded upper bound leaves out the row it names, and an included one keeps it
    fn an_upper_bound_decides_whether_its_key_is_kept() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for everything up to but not including the last row
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Unbounded, Bound::Excluded("c"));
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["a", "b"]);
        // asking for everything up to and including it keeps it
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Unbounded, Bound::Included("c"));
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["a", "b", "c"]);
    }

    #[test]
    /// A range bounded at neither end selects every row
    fn an_unbounded_range_returns_every_row() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for a range that bounds nothing
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_range(SortRange::default(), None);
        partition.get(&params, &mut found);
        // every row this partition holds comes back
        assert_eq!(found.len(), 3);
    }

    #[test]
    /// A range whose start is past its end selects nothing instead of panicking
    ///
    /// `BTreeMap::range` panics on this shape, so the guard in front of the seek is what
    /// this pins. Without it the scan takes the shard down rather than answering.
    fn an_inverted_range_returns_nothing() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for a range that runs backwards
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Included("c"), Bound::Included("a"));
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        // a range that cannot contain a key holds no rows
        assert!(found.is_empty());
    }

    #[test]
    /// A range over one key with an excluded end selects nothing instead of panicking
    ///
    /// The other shape `BTreeMap::range` panics on, and the easier of the two to write by
    /// accident - `title > 'm' AND title < 'm'` is one typo away from a valid query.
    fn an_empty_exclusive_range_returns_nothing() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for a range whose ends meet on a key neither of them includes
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let range = range_of(Bound::Excluded("b"), Bound::Excluded("b"));
        let params = get_with_range(range, None);
        partition.get(&params, &mut found);
        // there is nothing between a key and itself
        assert!(found.is_empty());
    }

    #[test]
    /// A tombstone inside a range is skipped rather than returned
    ///
    /// A range walks rows rather than seeking each of them, so it meets tombstones the way
    /// an unnarrowed scan does. Returning one resurrects a deleted row.
    fn a_range_skips_tombstones() {
        // build a partition with rows in it and delete one in the middle
        let mut partition = partition_of(&["a", "b", "c"]);
        partition.remove(&"b".to_owned());
        // ask for a range covering all three of them
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_range(SortRange::default(), None);
        partition.get(&params, &mut found);
        // the deleted row is not in the answer
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["a", "c"]);
    }

    #[test]
    /// A range stops as soon as its get holds every row it asked for
    ///
    /// This is what makes a page cost a page: the walk ends at the limit rather than at the
    /// upper bound, so a `LIMIT 20` over a range spanning a whole partition reads 20 rows.
    fn a_range_stops_at_its_limit() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d", "e"]);
        // ask for an unbounded range with a limit well inside it
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_range(SortRange::default(), Some(2));
        partition.get(&params, &mut found);
        // the walk stopped at the limit rather than at the end of the range
        let keys: Vec<&str> = found.iter().map(|row| row.sort_key()).collect();
        assert_eq!(keys, vec!["a", "b"]);
    }

    #[test]
    /// A range that a get has already filled its limit from contributes nothing
    ///
    /// `found` is shared by every partition a get touches, so the limit check has to happen
    /// before the first push of a range and not only between its rows.
    fn a_full_get_takes_no_rows_from_a_range() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // hand the scan a response that already holds every row its get asked for
        let mut found = RowSink::default();
        found.push_built(TestRow::new("z"));
        let params = get_with_range(SortRange::default(), Some(1));
        partition.get(&params, &mut found);
        // nothing was added to an answer that was already complete
        assert_eq!(found.len(), 1);
    }

    #[test]
    /// An exists answers for a range the same way a get selects one
    fn exists_answers_for_a_range() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // a range holding one of our rows exists
        assert!(partition.exists(&exists_with_range(range_of(
            Bound::Included("b"),
            Bound::Included("b")
        ))));
        // a range past every row we hold does not
        assert!(!partition.exists(&exists_with_range(range_of(
            Bound::Excluded("c"),
            Bound::Unbounded
        ))));
    }

    #[test]
    /// An exists over a range of tombstones is false
    ///
    /// The rows are there in the tree, so an exists that did not skip them would answer for
    /// rows that were deleted.
    fn exists_is_false_for_a_range_of_tombstones() {
        // build a partition and delete every row in it
        let mut partition = partition_of(&["a", "b"]);
        partition.remove(&"a".to_owned());
        partition.remove(&"b".to_owned());
        // a range covering both of them holds nothing live
        assert!(!partition.exists(&exists_with_range(SortRange::default())));
    }

    #[test]
    /// An exists over an empty range is false rather than a panic
    fn exists_over_an_empty_range_is_false() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask about a range that cannot contain a key
        assert!(!partition.exists(&exists_with_range(range_of(
            Bound::Included("c"),
            Bound::Included("a")
        ))));
    }

    #[test]
    /// Sweeping drops every tombstone and leaves live rows alone
    fn dropping_tombstones_keeps_live_rows() {
        // build a partition with two rows in it and delete one
        let mut partition = SortedPartition::<TestRow>::new(0);
        partition.insert(TestRow::new("a"));
        partition.insert(TestRow::new("b"));
        partition.remove(&"a".to_owned());
        // sweeping reports how many tombstones it dropped
        assert_eq!(partition.drop_tombstones(), 1);
        assert_eq!(partition.tombstones, 0);
        // our deleted row is gone entirely and our live row is untouched
        assert!(!partition.rows.contains_key(&"a".to_owned()));
        assert!(matches!(
            partition.rows.get(&"b".to_owned()),
            Some(MaybeRow::Row(_))
        ));
        // sweeping a partition with no tombstones does nothing
        assert_eq!(partition.drop_tombstones(), 0);
    }

    #[test]
    /// A merged in disk copy keeps our tombstones and the count that goes with them
    fn merging_from_disk_keeps_tombstones() {
        // build the copy of this partition that an archive would hold
        let mut disk = SortedPartition::<TestRow>::new(0);
        disk.insert(TestRow::new("a"));
        disk.insert(TestRow::new("b"));
        // build the in memory copy, which has deleted one of those rows
        let mut memory = SortedPartition::<TestRow>::new(0);
        memory.insert(TestRow::new("a"));
        memory.remove(&"a".to_owned());
        // merge the disk copy in
        memory.merge_from_disk(disk);
        // our tombstone has to win over the archived row it is shadowing
        assert_eq!(memory.tombstones, 1);
        assert!(matches!(
            memory.rows.get(&"a".to_owned()),
            Some(MaybeRow::Tombstone)
        ));
        // and the row we never touched has to come back
        assert!(matches!(
            memory.rows.get(&"b".to_owned()),
            Some(MaybeRow::Row(_))
        ));
        // we just loaded the whole partition so there is nothing left to check for
        assert!(!memory.check_disk);
    }

    #[test]
    /// A merged in disk copy is sized from the rows the merge ended up with
    ///
    /// Neither input's size describes the union, so leaving either one in place makes a
    /// partition that just grew report that it shrank - which is what floored shard
    /// memory usage at zero in the load path.
    fn merging_from_disk_recomputes_size() {
        // build the copy of this partition that an archive would hold
        let mut disk = SortedPartition::<TestRow>::new(0);
        disk.insert(TestRow::new("a"));
        // build a larger in memory copy holding rows the archive has never seen
        let mut memory = SortedPartition::<TestRow>::new(0);
        memory.insert(TestRow::new("b"));
        memory.insert(TestRow::new("c"));
        memory.insert(TestRow::new("d"));
        // the disk copy has to be the smaller of the two for this to mean anything
        let memory_size = memory.size;
        assert!(disk.size < memory_size);
        // merge the disk copy in
        memory.merge_from_disk(disk);
        // our size has to be what every live entry we ended up holding takes, nodes included
        assert_eq!(memory.size, memory.recounted());
        // a merge is a union so it can never leave us smaller than we already were
        assert!(memory.size > memory_size);
    }

    #[test]
    /// A tombstone that survives a merge contributes nothing to the merged size
    fn merging_from_disk_sizes_only_live_rows() {
        // build the copy of this partition that an archive would hold
        let mut disk = SortedPartition::<TestRow>::new(0);
        disk.insert(TestRow::new("a"));
        disk.insert(TestRow::new("b"));
        // build the in memory copy, which has deleted one of those rows
        let mut memory = SortedPartition::<TestRow>::new(0);
        memory.insert(TestRow::new("a"));
        memory.remove(&"a".to_owned());
        // merge the disk copy in
        memory.merge_from_disk(disk);
        // only the archived row our tombstone is not shadowing counts towards our size as a
        // row; the tombstone counts the key it shadows with, and the tree its one node
        let live = match memory.rows.get(&"b".to_owned()) {
            Some(MaybeRow::Row(row)) => SortedPartition::<TestRow>::row_heap(row),
            _ => panic!("the archived row we never touched should have survived"),
        };
        assert_eq!(
            memory.size,
            live + SortedPartition::<TestRow>::key_heap(&"b".to_owned())
                + SortedPartition::<TestRow>::key_heap(&"a".to_owned())
                + SortedPartition::<TestRow>::NODE_BYTES
        );
        assert_eq!(memory.size, memory.recounted());
    }

    #[test]
    /// A sorted row is charged with its key and its share of a node, and the charge is released
    /// as it leaves the tree the same way it came (item 196)
    fn a_sorted_row_is_charged_with_its_key_and_node() {
        let mut partition = SortedPartition::<TestRow>::new(0);
        let row = TestRow::new("a");
        let (diff, _) = partition.insert(row.clone());
        // more than the row alone: the key's heap and the tree's first node are in it
        assert!(
            partition.size > row.deep_size_of(),
            "a row was charged {} for {} of row",
            partition.size,
            row.deep_size_of()
        );
        let one_node = SortedPartition::<TestRow>::NODE_BYTES;
        assert_eq!(
            partition.size,
            SortedPartition::<TestRow>::row_heap(&row)
                + SortedPartition::<TestRow>::key_heap(&"a".to_owned())
                + one_node
        );
        assert_eq!(diff, partition.size.cast_signed());
        assert_eq!(partition.size, partition.recounted());
        // replacing the row under the same key charges the rows' difference alone
        let (diff, _) = partition.insert(TestRow::new("a"));
        assert_eq!(diff, 0);
        // seven more rows fit the node; the ninth needs another
        for sort in ["b", "c", "d", "e", "f", "g", "h"] {
            partition.insert(TestRow::new(sort));
        }
        assert_eq!(partition.size, partition.recounted());
        let before = partition.size;
        let (diff, _) = partition.insert(TestRow::new("i"));
        assert!(diff > one_node.cast_signed(), "the ninth row charged no node: {diff}");
        assert_eq!(partition.size, before.saturating_add_signed(diff));
        assert_eq!(partition.size, partition.recounted());
        // a tombstone keeps the key and its slot and releases the row's heap
        let (released, _) = partition.remove(&"a".to_owned()).expect("the row was there");
        assert_eq!(released, SortedPartition::<TestRow>::row_heap(&row));
        assert_eq!(partition.size, partition.recounted());
        // a tombstone for a key the tree never held charges the key
        let charged = partition.tombstone(&"z".to_owned());
        assert_eq!(charged, SortedPartition::<TestRow>::key_heap(&"z".to_owned()).cast_signed());
        assert_eq!(partition.size, partition.recounted());
        // and sweeping the tombstones releases the keys and what the tree no longer needs
        assert_eq!(partition.drop_tombstones(), 2);
        assert_eq!(partition.size, partition.recounted());
        // down to nothing once every row is gone
        for sort in ["b", "c", "d", "e", "f", "g", "h", "i"] {
            partition.remove(&sort.to_owned());
        }
        assert_eq!(partition.drop_tombstones(), 8);
        assert_eq!(partition.size, 0);
    }

    #[test]
    /// A projected scan of the whole partition answers with the projection
    ///
    /// The scan is generic in what it builds, so this is the test that a projection reaches
    /// it at all: the rows come back as `SortKeyOnly` and never as `TestRow`.
    fn a_projected_scan_returns_the_projection() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for the whole partition as the projection
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut found);
        // every row comes back, projected, in sort order
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b", "c"]);
    }

    #[test]
    /// A resident scan that named no projection copies no rows at all
    ///
    /// This is [O2](../../../docs/src/appendix/optimizations.md)'s claim stated as a count, and
    /// so checked as one. The entry was that every returned row is copied at least twice: once
    /// out of the partition and once into the reply. A get that named no projection and read a
    /// resident partition now copies it **zero** times on the way out - the reply is serialized
    /// straight from the rows the partition is holding - so the only copy left is the one into
    /// the buffer the client is sent, which no amount of work removes.
    ///
    /// A projection is the control. It is a strict subset of its row and has to be built, so it
    /// builds every row it returns, and seeing that number move to three is what says this test
    /// is counting the thing it means to.
    fn a_resident_unprojected_scan_copies_no_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c"]);
        // ask for the whole partition, as whole rows
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(None);
        partition.get(&params, &mut found);
        // every row came back
        assert_eq!(found.len(), 3);
        // and not one of them was copied to do it
        assert_eq!(
            found.built(),
            0,
            "a resident get that named no projection copied rows it could have pointed at"
        );
        // the same scan asking for a projection has to build what it answers with
        let mut projected_rows: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut projected_rows);
        assert_eq!(projected_rows.len(), 3);
        assert_eq!(
            projected_rows.built(),
            3,
            "a projection is a subset of its row and cannot be answered where the row lies"
        );
    }

    #[test]
    /// An archived scan points at every row it returns, which is the other half of O2
    ///
    /// What an accessible partition holds is `Archived<T>` rather than `T`, so these rows cannot
    /// be pointed at the way resident ones are — they are written back out of the archive by the
    /// mirror [F28](../../../docs/src/features/rearchived-rows.md) generates. This is the count
    /// that says the mirror is actually *reached*: both paths answer with the same rows, so
    /// nothing else in this file would notice if a get quietly went back to materializing them.
    fn an_archived_scan_points_at_every_row_it_returns() {
        // hold a partition as the archive an evicted one is
        let partition = accessible(&["a", "b", "c"]);
        // ask for all of it, as whole rows, with no projection to blame
        let mut seek = None;
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        let params = get_with_limit(None);
        partition.get(&params, &mut seek, &mut found);
        // every row came back, and not one of them was materialized to do it
        assert_eq!(found.len(), 3);
        assert_eq!(
            found.built(),
            0,
            "an archived get materialized rows it could have written out of the archive"
        );
        // and the rows it points at are the rows the archive holds, in sort order
        let sort_keys = found.iter().map(Keys::sort_key).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b", "c"]);
    }

    #[test]
    /// A projected archived scan still builds every row it returns
    ///
    /// A projection is a strict subset of its row's fields, so the archive holds no value of it
    /// to point at however the partition is being held. This is the guard on the constant that
    /// decides which of the two an archived scan does.
    fn a_projected_archived_scan_builds_every_row() {
        // hold a partition as the archive an evicted one is
        let partition = accessible(&["a", "b", "c"]);
        // ask for it as the projection instead of as whole rows
        let mut seek = None;
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut seek, &mut found);
        // every row came back, and every one of them was built to do it
        assert_eq!(found.len(), 3);
        assert_eq!(
            found.built(),
            3,
            "a projection was answered out of an archive that holds no value of it"
        );
    }

    #[test]
    /// An unsorted archived get points at the row it answers with
    ///
    /// The unsorted twin of [`an_archived_scan_points_at_every_row_it_returns`]. An unsorted
    /// partition holds a single row, so the same claim is one row rather than a scan of them.
    fn an_unsorted_archived_get_points_at_its_row() {
        // hold a one row partition as the archive an evicted one is
        let partition = unsorted_accessible(&UnsortedPartition::new(0, TestRow::new("a")));
        // ask for it as a whole row, with no projection to blame
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        assert!(partition.get(&unsorted_get(None), &mut found));
        // the row came back, and it was not materialized to do it
        assert_eq!(found.len(), 1);
        assert_eq!(
            found.built(),
            0,
            "an archived unsorted get materialized the row it could have pointed at"
        );
        assert_eq!(found.iter().next().unwrap().sort_key(), "a");
    }

    #[test]
    /// A projected get still carries the partition its rows came from
    ///
    /// The shard collecting the shares of a split get asks each row which partition it came
    /// from, so a projection that dropped that key would come back shuffled.
    fn a_projected_row_still_names_its_partition() {
        // build a partition with a row in it
        let partition = partition_of(&["a"]);
        // ask for it as the projection
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut found);
        // the projected row names the partition its row was in
        assert_eq!(found.iter().next().unwrap().partition_key(), "partition");
    }

    #[test]
    /// A projected get naming sort keys seeks the rows it named, like an unprojected one
    fn a_projected_sort_key_selection_seeks_its_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d"]);
        // name two of them and ask for the projection
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_sort_keys(&["b", "d"], None));
        partition.get(&params, &mut found);
        // the rows we named come back and no others
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["b", "d"]);
    }

    #[test]
    /// A projected get bounded by a range walks the same span an unprojected one does
    fn a_projected_range_bounds_its_rows() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d", "e"]);
        // bound it at both ends and ask for the projection
        let range = SortRange::new(
            Bound::Excluded("b".to_owned()),
            Bound::Included("d".to_owned()),
        );
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_range(range, None));
        partition.get(&params, &mut found);
        // only the rows inside the range come back
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["c", "d"]);
    }

    #[test]
    /// A limit stops a projected scan where it stops an unprojected one
    ///
    /// The limit is counted against what a get has found rather than against what it read, so
    /// a projected get fills its limit with the same number of rows a whole row get does.
    fn a_limit_bounds_a_projected_scan() {
        // build a partition with rows in it
        let partition = partition_of(&["a", "b", "c", "d"]);
        // ask for the projection but only allow two rows back
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(Some(2)));
        partition.get(&params, &mut found);
        // the limit takes the first rows in sort order
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b"]);
    }

    #[test]
    /// A projected scan skips a tombstone the same way an unprojected one does
    fn a_projected_scan_skips_tombstones() {
        // build a partition with rows in it and delete one of them
        let mut partition = partition_of(&["a", "b", "c"]);
        partition.remove(&"b".to_owned());
        // ask for the whole partition as the projection
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut found);
        // the deleted row is not projected into the answer
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "c"]);
    }

    #[test]
    /// A projection built from an archived row reads only the fields it named
    ///
    /// This is the conversion the archived scan uses, and the reason a projection is cheaper
    /// than the get it replaces: the payload is left in the archive rather than deserialized.
    fn a_projection_reads_an_archived_row() {
        // archive a row the way a partition on disk holds one
        let row = TestRow::new("a");
        let archived_bytes = <TestRow as RkyvSupport>::serialize(&row).unwrap();
        let archived = <TestRow as RkyvSupport>::access(&archived_bytes).unwrap();
        // project it straight out of the archive
        let projection = <SortKeyOnly as ShoalProjection>::from_archived(archived);
        // both of the fields it named came across
        assert_eq!(projection.sort_key, "a");
        assert_eq!(projection.partition_key, "partition");
    }

    /// Hold a partition the way an evicted one is held after it is read back
    ///
    /// The buffer is an [`AlignedVec`] rather than the glommio `ReadResult` a real read
    /// produces, because a `ReadResult` can only come from a live reactor. That is why
    /// [`MaybeLoaded`] carries its buffer as a type parameter: without it none of the tests
    /// below could exist, and the archived arm of every scan was unreachable from here.
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys to build rows for
    fn accessible(sort_keys: &[&str]) -> MaybeLoaded<SortedPartition<TestRow>, AlignedVec> {
        // archive the partition the way a compaction would have written it
        let raw =
            <SortedPartition<TestRow> as RkyvSupport>::serialize(&partition_of(sort_keys)).unwrap();
        // hold it as an archive rather than as rows, validated the way a load validates it
        MaybeLoaded::Accessible(ValidatedPieces::one(ValidatedArchive::new(raw).unwrap()))
    }

    /// Archive a partition the way a compaction would have written it
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys to build rows for
    fn archived_of(sort_keys: &[&str]) -> AlignedVec {
        <SortedPartition<TestRow> as RkyvSupport>::serialize(&partition_of(sort_keys)).unwrap()
    }

    /// Copy an archive, keeping its alignment, so a test can damage it
    ///
    /// A plain `Vec<u8>` would not do - the unchecked read alignment checks in a debug build
    /// and the validator rejects a misaligned buffer, so a corruption test built on one would
    /// pass for the wrong reason.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes to copy
    fn aligned_copy(bytes: &[u8]) -> AlignedVec {
        let mut copy = AlignedVec::new();
        copy.extend_from_slice(bytes);
        copy
    }

    #[test]
    /// A truncated archive is rejected rather than held as a validated one
    ///
    /// Truncation rather than a flipped byte, because a flip usually lands in a payload the
    /// validator has no opinion about and would pass - which would make this test green for
    /// a reason that has nothing to do with validation running.
    fn new_rejects_a_truncated_archive() {
        // archive a partition and take a byte off the end of it
        let raw = archived_of(&["a", "b", "c"]);
        let truncated = aligned_copy(&raw[..raw.len() - 1]);
        // the bytes no longer describe a partition, so there is no validated form of them
        assert!(ValidatedArchive::<SortedPartition<TestRow>, _>::new(truncated).is_err());
        // and the archive it came from is still fine
        assert!(ValidatedArchive::<SortedPartition<TestRow>, _>::new(raw).is_ok());
    }

    /// The records this thread validated on a walk's path since it started
    fn validated() -> u64 {
        // the thread's own count, records alone
        super::walk_validated().0
    }

    /// A record a look validated as an archived type keeps that it did: every later look at it as that
    /// type reads it where it lies with no validation, while a look as another type, a copy of a
    /// record held in bytes of its own, and bytes that failed are each validated again
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    #[test]
    fn a_record_validated_once_is_read_as_its_type_without_validating() {
        use super::{ArchivedSortedPartition, Look, RecordBytes};
        let raw = archived_of(&["a", "b", "c"]);
        // a record of bytes of its own: its first look validates it, once, and keeps that it did
        let mut record = RecordBytes::from(aligned_copy(&raw));
        assert!(!record.is_kept());
        let before = validated();
        assert_eq!(record.check::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        assert_eq!(validated(), before + 1);
        assert!(record.is_kept());
        // every later look as that type reads it where it lies
        assert_eq!(record.check::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        assert_eq!(record.archived::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        let looked = Look::record(&mut record).archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(looked.rows.len(), 3);
        assert_eq!(validated(), before + 1);
        // a look as another type validates, and keeps nothing over what was kept
        record.archived::<rkyv::Archived<u32>>().unwrap();
        assert_eq!(validated(), before + 2);
        record.archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(validated(), before + 2);
        // a copy of bytes of their own is other bytes, at another address, and keeps nothing
        let copy = record.clone();
        assert!(!copy.is_kept());
        copy.archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(validated(), before + 3);
        // a read record's clone is a handle to the same buffer, and keeps what its look found
        let mut read = RecordBytes::read(bytes::Bytes::from_owner(raw.clone()));
        assert!(read.is_read());
        read.check::<ArchivedSortedPartition<TestRow>>().unwrap();
        let handle = read.clone();
        assert!(handle.is_kept());
        assert_eq!(handle.as_ptr(), read.as_ptr());
        let before = validated();
        handle.archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(validated(), before);
        // bytes that do not validate keep nothing, and the next look validates them again
        let mut broken = RecordBytes::from(aligned_copy(&raw[..raw.len() - 1]));
        assert!(broken.check::<ArchivedSortedPartition<TestRow>>().is_err());
        assert!(!broken.is_kept());
        assert!(broken.check::<ArchivedSortedPartition<TestRow>>().is_err());
        assert_eq!(validated(), before);
    }

    /// A record its read verified against the checksum the engine wrote with it is read as its type
    /// where it lies with no validation, by a look, a read in place and a fold that takes it, and a clone
    /// keeps that it was verified; the same bytes read with no checksum are validated, and a verified
    /// record too short to hold its root is validated, and refused
    /// ([O225](../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
    #[test]
    fn a_verified_record_is_read_unvalidated() {
        use super::{ArchivedSortedPartition, Look, RecordBytes};
        let raw = archived_of(&["a", "b", "c"]);
        // a record whose read verified its checksum: no look at it validates
        let mut record = RecordBytes::verified(bytes::Bytes::from_owner(raw.clone()));
        assert!(record.is_verified() && !record.is_kept());
        let before = validated();
        assert_eq!(record.archived::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        assert_eq!(record.check::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        assert!(record.is_kept());
        let looked = Look::record(&mut record).archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(looked.rows.len(), 3);
        assert_eq!(validated(), before, "a verified record was validated");
        // its clone keeps that it was verified, and a fold takes it, or a fresh one, with no validation
        let clone = record.clone();
        assert!(clone.is_verified());
        let taken = ValidatedArchive::<SortedPartition<TestRow>, RecordBytes>::from_record(clone).unwrap();
        assert_eq!(taken.archived().rows.len(), 3);
        let fresh = RecordBytes::verified(bytes::Bytes::from_owner(raw.clone()));
        ValidatedArchive::<SortedPartition<TestRow>, RecordBytes>::from_record(fresh).unwrap();
        assert_eq!(validated(), before, "a verified record taken by a fold was validated");
        // the same bytes read with no checksum, as a format 1 archive's are, are validated
        let mut unverified = RecordBytes::read(bytes::Bytes::from_owner(raw.clone()));
        assert!(!unverified.is_verified());
        unverified.check::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(validated(), before + 1);
        // a verified record too short to hold its root is no archive the engine wrote: validated, and
        // refused
        let mut short = RecordBytes::verified(bytes::Bytes::from_owner(raw[..2].to_vec()));
        assert!(short.check::<ArchivedSortedPartition<TestRow>>().is_err());
        assert!(!short.is_kept());
    }

    /// A resident record shared from the archive its load validated, and a walk's record a look kept
    /// that it validated, are read by every look and taken as a fold's archive with no validation; a
    /// shared record nothing is kept for is validated at every look, and a record no look validated is
    /// validated as a fold takes it (O173)
    #[test]
    fn a_shared_or_kept_record_is_never_validated_again() {
        use super::{ArchivedSortedPartition, Look, PartitionBytes, RecordBytes, SharedRecord};
        let raw = archived_of(&["a", "b", "c"]);
        // a resident archive, validated as a load validates it, shared with a walk as its record
        let archive =
            ValidatedArchive::<SortedPartition<TestRow>, bytes::Bytes>::new(bytes::Bytes::from_owner(raw.clone())).unwrap();
        let shared = archive.shared_record();
        let before = validated();
        let looked = Look::shared(&shared).archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(looked.rows.len(), 3);
        assert_eq!(Look::shared(&shared).as_bytes().as_ptr(), archive.as_bytes().as_ptr());
        assert_eq!(validated(), before);
        // a shared record nothing is kept for, as a test's fake capture shares, is validated each look
        let unkept = SharedRecord::unkept(PartitionBytes::Folded(aligned_copy(&raw)));
        Look::shared(&unkept).archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        Look::shared(&unkept).archived::<ArchivedSortedPartition<TestRow>>().unwrap();
        assert_eq!(validated(), before + 2);
        // a record a look kept is taken as a fold's archive with no validation
        let mut kept = RecordBytes::from(aligned_copy(&raw));
        kept.check::<ArchivedSortedPartition<TestRow>>().unwrap();
        let before = validated();
        let taken = ValidatedArchive::<SortedPartition<TestRow>, RecordBytes>::from_record(kept).unwrap();
        assert_eq!(taken.archived().rows.len(), 3);
        assert_eq!(validated(), before);
        // one no look validated is validated as it is taken, and one that does not validate is refused
        let fresh = RecordBytes::from(aligned_copy(&raw));
        ValidatedArchive::<SortedPartition<TestRow>, RecordBytes>::from_record(fresh).unwrap();
        assert_eq!(validated(), before + 1);
        let broken = RecordBytes::from(aligned_copy(&raw[..raw.len() - 1]));
        assert!(ValidatedArchive::<SortedPartition<TestRow>, RecordBytes>::from_record(broken).is_err());
    }

    /// A record of an encode step's copy reads, validates and clones as one of bytes of its own; dropped,
    /// its room goes back to its thread, and written into a connection's frames it leaves its thread's
    /// keeping with its bytes whole
    /// ([O202](../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
    #[test]
    fn a_step_copys_record_hands_its_bytes_out_whole() {
        use super::{ArchivedSortedPartition, RecordBytes};
        use crate::server::tables::walk::serializer::kept_room;
        use crate::server::tables::walk::StepSerializer;
        use crate::shared::protocol::peer::chunk::ChunkBytes;
        let partition = partition_of(&["a", "b", "c"]);
        let raw = archived_of(&["a", "b", "c"]);
        let copy = || StepSerializer::with(|step| step.serialize(&partition, raw.len())).expect("archived");
        // read and validated as any record of bytes of its own, its clone other bytes that keep nothing
        let mut record = RecordBytes::from(copy());
        assert_eq!(&*record, raw.as_slice());
        assert!(!record.is_read() && !record.is_kept());
        assert_eq!(record.check::<ArchivedSortedPartition<TestRow>>().unwrap().rows.len(), 3);
        let clone = record.clone();
        assert!(!clone.is_kept());
        assert_eq!(&*clone, raw.as_slice());
        assert_ne!(clone.as_ptr(), record.as_ptr());
        // dropped on its thread, its room is kept, and a clone's is not
        let before = kept_room().0;
        drop(clone);
        assert_eq!(kept_room().0, before);
        drop(record);
        assert_eq!(kept_room().0, before + 1);
        // written into a connection's frames, its bytes go whole and its room leaves the thread's keeping
        let record = RecordBytes::from(copy());
        assert_eq!(kept_room().0, before);
        match record.into_chunk() {
            ChunkBytes::Framed { body, at } => {
                assert_eq!(at, 0);
                assert_eq!(body.as_slice(), raw.as_slice());
            }
            other => panic!("a step's copy was handed out as {other:?}"),
        }
        assert_eq!(kept_room().0, before);
    }

    #[test]
    /// An archive whose root has been overwritten is rejected
    ///
    /// This is the corruption that matters most, since the root is what an unchecked read
    /// would follow straight into a bad pointer.
    fn new_rejects_a_corrupt_root_pointer() {
        // archive a partition and zero the region its root sits in
        let raw = archived_of(&["a", "b", "c"]);
        let mut corrupt = aligned_copy(&raw);
        let len = corrupt.len();
        for byte in &mut corrupt[len - 8..] {
            *byte = 0xff;
        }
        // a root that points nowhere is caught before anything can follow it
        assert!(ValidatedArchive::<SortedPartition<TestRow>, _>::new(corrupt).is_err());
    }

    #[test]
    /// A validated archive reads back exactly what a checked access returns
    ///
    /// This is the test for the whole unchecked read: `archived` claims to be the second
    /// half of the `access` it replaced, and this is what says so. If rkyv ever changes
    /// where a root sits, this breaks rather than the read quietly returning nonsense.
    fn archived_is_the_same_reference_access_returns() {
        // archive a partition and hold it as a validated one
        let raw = archived_of(&["a", "b", "c"]);
        let checked = <SortedPartition<TestRow> as RkyvSupport>::access(&raw).unwrap() as *const _;
        let validated = ValidatedArchive::<SortedPartition<TestRow>, _>::new(raw).unwrap();
        // both routes land on the same place in the same bytes
        assert!(std::ptr::eq(validated.archived() as *const _, checked));
        // and the archive reports the bytes it was built from
        assert_eq!(validated.archived().rows.len(), 3);
    }

    /// Hold the same rows in memory, which is the other way a partition can be held
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys to build rows for
    fn resident(sort_keys: &[&str]) -> MaybeLoaded<SortedPartition<TestRow>, AlignedVec> {
        MaybeLoaded::Loaded {
            partition: Box::new(partition_of(sort_keys)),
            generation: 0,
        }
    }

    /// Name the rows a scan returned, in the order it returned them
    ///
    /// # Arguments
    ///
    /// * `found` - The rows a scan returned
    fn sort_keys_of(found: &[TestRow]) -> Vec<&str> {
        found.iter().map(|row| row.sort_key.as_str()).collect()
    }

    /// Run a get against a partition however it happens to be held
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition to scan
    /// * `get` - The get to run against it
    fn archived_get(
        partition: &MaybeLoaded<SortedPartition<TestRow>, AlignedVec>,
        get: &SortedGet<TestRow>,
    ) -> Vec<TestRow> {
        // a seek is built once per execution rather than once per partition
        let mut seek = None;
        let mut found = RowSink::default();
        partition.get(get, &mut seek, &mut found);
        found.into_owned()
    }

    #[test]
    /// A get selecting every row walks a whole archive
    fn an_accessible_get_returns_every_row() {
        // hold a partition as the archive an evicted one is
        let partition = accessible(&["a", "b", "c"]);
        // ask for all of it
        let found = archived_get(&partition, &get_with_limit(None));
        // every row came back, in sort order
        assert_eq!(sort_keys_of(&found), vec!["a", "b", "c"]);
    }

    #[test]
    /// A named sort key is sought in an archive rather than walked to
    fn an_accessible_get_seeks_a_named_sort_key() {
        let partition = accessible(&["a", "b", "c"]);
        // a key this archive holds comes back on its own
        let found = archived_get(&partition, &get_with_sort_keys(&["b"], None));
        assert_eq!(sort_keys_of(&found), vec!["b"]);
        // a key it does not hold finds nothing rather than the nearest row
        let missing = archived_get(&partition, &get_with_sort_keys(&["z"], None));
        assert!(missing.is_empty());
    }

    #[test]
    /// A range bounds the rows an archived scan visits
    fn an_accessible_get_bounds_a_range() {
        let partition = accessible(&["a", "b", "c", "d", "e"]);
        // an exclusive lower bound skips its own key and an inclusive upper keeps its
        let range = range_of(Bound::Excluded("b"), Bound::Included("d"));
        let found = archived_get(&partition, &get_with_range(range, None));
        assert_eq!(sort_keys_of(&found), vec!["c", "d"]);
        // a range that cannot hold a key returns nothing rather than panicking the seek
        let inverted = range_of(Bound::Included("d"), Bound::Excluded("b"));
        let none = archived_get(&partition, &get_with_range(inverted, None));
        assert!(none.is_empty());
    }

    #[test]
    /// A limit is shared across the archived partitions of one get
    fn an_accessible_get_shares_its_limit() {
        // two archived partitions, scanned into the same answer
        let first = accessible(&["a", "b"]);
        let second = accessible(&["c", "d"]);
        let get = get_with_limit(Some(3));
        let mut seek = None;
        let mut found = RowSink::default();
        first.get(&get, &mut seek, &mut found);
        second.get(&get, &mut seek, &mut found);
        // the second partition contributed only what was left of the limit
        assert_eq!(sort_keys_of(&found.into_owned()), vec!["a", "b", "c"]);
    }

    #[test]
    /// An archived partition answers every selection the way a resident one does
    ///
    /// This is the contract the archived path is actually held to: which of the two ways a
    /// partition happens to be held is an implementation detail of eviction, and a query
    /// cannot be allowed to notice it. Every other test here checks one arm; this one checks
    /// that the arms agree.
    fn an_accessible_and_a_loaded_partition_agree() {
        let sort_keys = ["a", "b", "c", "d", "e"];
        let archived = accessible(&sort_keys);
        let loaded = resident(&sort_keys);
        // every way a get can select rows, run against both
        let gets = [
            get_with_limit(None),
            get_with_limit(Some(2)),
            get_with_sort_keys(&["b", "d"], None),
            get_with_sort_keys(&["z"], None),
            get_with_range(range_of(Bound::Included("b"), Bound::Excluded("d")), None),
            get_with_range(range_of(Bound::Unbounded, Bound::Unbounded), None),
        ];
        for get in &gets {
            assert_eq!(
                sort_keys_of(&archived_get(&archived, get)),
                sort_keys_of(&archived_get(&loaded, get)),
            );
        }
        // and every way an exists can ask about them
        let checks = [
            exists_with_sort_keys(&["c"]),
            exists_with_sort_keys(&["z"]),
            exists_with_range(range_of(Bound::Included("b"), Bound::Excluded("d"))),
            exists_with_range(range_of(Bound::Included("y"), Bound::Excluded("z"))),
        ];
        for check in &checks {
            let mut archived_seek = None;
            let mut loaded_seek = None;
            assert_eq!(
                archived.exists(check, &mut archived_seek),
                loaded.exists(check, &mut loaded_seek),
            );
        }
    }

    #[test]
    /// An exists answers from an archive without deserializing anything
    fn an_accessible_exists_answers_for_a_named_key() {
        let partition = accessible(&["a", "b", "c"]);
        // a key this archive holds is there
        let mut seek = None;
        assert!(partition.exists(&exists_with_sort_keys(&["b"]), &mut seek));
        // one it does not hold is not
        let mut seek = None;
        assert!(!partition.exists(&exists_with_sort_keys(&["z"]), &mut seek));
        // and a range past the end of it holds nothing
        let mut seek = None;
        let past_the_end = exists_with_range(range_of(Bound::Included("y"), Bound::Unbounded));
        assert!(!partition.exists(&past_the_end, &mut seek));
    }

    #[test]
    /// A projected get reads its fields straight out of an archive
    fn a_projected_accessible_get_returns_the_projection() {
        let partition = accessible(&["a", "b", "c"]);
        // ask to be answered with the keys alone rather than with whole rows
        let mut seek = None;
        let mut found: RowSink<'_, SortKeyOnly> = RowSink::default();
        let params = projected(get_with_limit(None));
        partition.get(&params, &mut seek, &mut found);
        // every row was projected, and the projection kept its keys
        let sort_keys = found.iter().map(|row| row.sort_key()).collect::<Vec<_>>();
        assert_eq!(sort_keys, vec!["a", "b", "c"]);
        assert_eq!(found.iter().next().unwrap().partition_key(), "partition");
    }

    #[test]
    /// An archived partition is charged for the bytes it holds
    ///
    /// This is what the memory counter is incremented by when a partition is read off disk,
    /// so it has to be the length of the buffer rather than the size of the rows in it.
    fn an_accessible_partition_reports_its_byte_size() {
        // archive a partition and hold it both ways
        let raw = <SortedPartition<TestRow> as RkyvSupport>::serialize(&partition_of(&["a", "b"]))
            .unwrap();
        let len = raw.len();
        let partition: MaybeLoaded<SortedPartition<TestRow>, AlignedVec> =
            MaybeLoaded::Accessible(ValidatedPieces::one(ValidatedArchive::new(raw).unwrap()));
        // an archive costs what it takes up, not what it would take up as rows
        assert_eq!(partition.size(), len);
        // and it can always be evicted, since dropping it loses nothing
        assert!(partition.is_evictable(0));
    }

    /// Hold an unsorted partition as the archive an evicted one is
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition to archive
    fn unsorted_accessible(
        partition: &UnsortedPartition<TestRow>,
    ) -> MaybeLoaded<UnsortedPartition<TestRow>, AlignedVec> {
        let raw = <UnsortedPartition<TestRow> as RkyvSupport>::serialize(partition).unwrap();
        MaybeLoaded::Accessible(ValidatedArchive::new(raw).unwrap())
    }

    /// Build a get for an unsorted partition
    ///
    /// # Arguments
    ///
    /// * `limit` - The limit to place on this get if it has one
    fn unsorted_get(limit: Option<usize>) -> UnsortedGet<TestRow> {
        UnsortedGet {
            partition_keys: vec![0],
            filters: None,
            limit,
            projection: TestProjectionKind::Full,
            names: fixture_names(&[0]),
        }
    }

    #[test]
    /// An archived unsorted partition returns the one row it holds
    fn an_accessible_unsorted_get_returns_its_row() {
        // hold a one row partition as an archive
        let partition = unsorted_accessible(&UnsortedPartition::new(0, TestRow::new("a")));
        // ask for it
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        assert!(partition.get(&unsorted_get(None), &mut found));
        assert_eq!(sort_keys_of(&found.into_owned()), vec!["a"]);
    }

    #[test]
    /// An archived tombstone is still a tombstone, and answers no get
    fn an_accessible_unsorted_tombstone_is_tombstoned() {
        // hold the tombstone of a deleted partition as an archive
        let partition = unsorted_accessible(&UnsortedPartition::tombstone(0));
        assert!(partition.is_tombstoned());
        // a deleted row has nothing to return
        let mut found: RowSink<'_, TestRow> = RowSink::default();
        assert!(!partition.get(&unsorted_get(None), &mut found));
        assert!(found.is_empty());
        // and a live one is not a tombstone
        let live = unsorted_accessible(&UnsortedPartition::new(0, TestRow::new("a")));
        assert!(!live.is_tombstoned());
    }

    #[test]
    /// Updating an archived unsorted partition deserializes it for the caller to swap in
    fn an_accessible_unsorted_update_deserializes() {
        // hold a one row partition as an archive
        let mut partition = unsorted_accessible(&UnsortedPartition::new(0, TestRow::new("a")));
        // update it, which an archive cannot be done in place
        let updated = partition
            .update(&UnsortedUpdate {
                partition_key: 0,
                update: "updated".to_owned(),
                names: Default::default(),
            })
            .expect("an archive this test wrote deserializes")
            .expect("an archived partition has to be deserialized to be updated");
        // the row that came back carries the update
        let MaybeRow::Row(row) = &updated.row else {
            panic!("our row was replaced by a tombstone");
        };
        assert_eq!(row.data, "updated");
        // and an already loaded partition is updated in place instead
        let mut loaded = MaybeLoaded::<UnsortedPartition<TestRow>, AlignedVec>::Loaded {
            partition: Box::new(UnsortedPartition::new(0, TestRow::new("a"))),
            generation: 0,
        };
        assert!(loaded
            .update(&UnsortedUpdate {
                partition_key: 0,
                update: "updated".to_owned(),
                names: Default::default(),
            })
            .expect("a loaded partition is updated without being read")
            .is_none());
    }

    /// The engine's partitions archive to bytes frozen before their layout moved to `shoal-proto`
    ///
    /// Every archive record on disk, every snapshot a node streams and every page a walk hands out
    /// is a partition archived as these bytes, so the move of their layout to `shoal-proto`, where a
    /// client reads it ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)), must
    /// leave them exactly as they were. The values were frozen on the tree before the move; one that
    /// moves means a record written before it no longer reads.
    #[test]
    fn engine_partitions_archive_to_frozen_bytes() {
        use crate::shared::protocol::fingerprint::{mix_bytes, SEED};
        // a row of the fixture's three strings, its payload named
        let row = |sort: &str, data: &str| TestRow {
            partition_key: "partition".to_owned(),
            sort_key: sort.to_owned(),
            data: data.to_owned(),
        };
        // a resident sorted partition: rows, a tombstone among them, its count and its disk flag
        let mut rows = std::collections::BTreeMap::new();
        rows.insert("a".to_owned(), MaybeRow::Row(row("a", "first")));
        rows.insert("b".to_owned(), MaybeRow::Tombstone);
        rows.insert("c".to_owned(), MaybeRow::Row(row("c", "third")));
        let sorted = SortedPartition {
            key: 0x5eed_0000_0000_0001,
            rows,
            size: 4242,
            check_disk: true,
            tombstones: 1,
        };
        // a piece as a walk's fold makes one: live rows alone, nothing on disk, no size
        let mut rows = std::collections::BTreeMap::new();
        rows.insert("d".to_owned(), MaybeRow::Row(row("d", "fourth")));
        rows.insert("e".to_owned(), MaybeRow::Row(row("e", "fifth")));
        let piece = SortedPartition {
            key: 0x5eed_0000_0000_0001,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 0,
        };
        // an unsorted row and an unsorted tombstone
        let unsorted = UnsortedPartition {
            key: 7,
            row: MaybeRow::Row(row("", "only")),
            size: 99,
        };
        let tombstone = UnsortedPartition::<TestRow>::tombstone(9);
        // archive each as a record holds it
        let sorted = RkyvSupport::serialize(&sorted).expect("a sorted partition archives");
        let piece = RkyvSupport::serialize(&piece).expect("a piece archives");
        let unsorted = RkyvSupport::serialize(&unsorted).expect("an unsorted partition archives");
        let tombstone = RkyvSupport::serialize(&tombstone).expect("a tombstone archives");
        // the archived types, by what they take
        type Sorted = <SortedPartition<TestRow> as Archive>::Archived;
        type Unsorted = <UnsortedPartition<TestRow> as Archive>::Archived;
        type Maybe = <MaybeRow<TestRow> as Archive>::Archived;
        // frozen on the tree before the layout moved (2026-11-06, F132)
        let frozen = [
            ("sorted length", sorted.len() as u64, 232),
            ("sorted bytes", mix_bytes(SEED, &sorted), 18_180_394_589_738_047_439),
            ("piece length", piece.len() as u64, 232),
            ("piece bytes", mix_bytes(SEED, &piece), 4_451_425_540_733_159_831),
            ("unsorted length", unsorted.len() as u64, 56),
            ("unsorted bytes", mix_bytes(SEED, &unsorted), 11_880_137_469_778_685_403),
            ("tombstone length", tombstone.len() as u64, 40),
            ("tombstone bytes", mix_bytes(SEED, &tombstone), 18_216_534_853_109_502_348),
            ("sorted size", std::mem::size_of::<Sorted>() as u64, 24),
            ("sorted align", std::mem::align_of::<Sorted>() as u64, 8),
            ("unsorted size", std::mem::size_of::<Unsorted>() as u64, 40),
            ("unsorted align", std::mem::align_of::<Unsorted>() as u64, 8),
            ("row or tombstone size", std::mem::size_of::<Maybe>() as u64, 28),
            ("row or tombstone align", std::mem::align_of::<Maybe>() as u64, 4),
        ];
        // every value that moved, so one run names all of them
        let moved: Vec<String> = frozen
            .iter()
            .filter(|(_, now, then)| now != then)
            .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
            .collect();
        assert!(moved.is_empty(), "the engine's partitions archive to other bytes: {moved:#?}");
    }

    /// Each archive's length and its bytes' hash, by its name, as the frozen bytes tests compare them
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record them
    /// * `name` - What the archive is
    /// * `bytes` - The archive's bytes
    fn record_archive(found: &mut Vec<(String, u64)>, name: &str, bytes: &[u8]) {
        use crate::shared::protocol::fingerprint::{mix_bytes, SEED};
        // its length, then its bytes
        found.push((format!("{name} length"), bytes.len() as u64));
        found.push((format!("{name} bytes"), mix_bytes(SEED, bytes)));
    }

    /// Every value that moved from its frozen one, written as the line that freezes it again
    ///
    /// # Arguments
    ///
    /// * `found` - What the tree archives now, by name
    /// * `frozen` - What it archived when it was frozen, in the same order
    fn moved_from_frozen(found: &[(String, u64)], frozen: &[(&str, u64)]) -> Vec<String> {
        // every archive is frozen in the order it was recorded, one that is not named as never frozen
        let mut moved = Vec::new();
        for (at, (name, now)) in found.iter().enumerate() {
            match frozen.get(at) {
                Some((then_name, then)) if then_name == name && then == now => (),
                Some((_, then)) => moved.push(format!("(\"{name}\", {now}), // frozen at {then}")),
                None => moved.push(format!("(\"{name}\", {now}), // never frozen")),
            }
        }
        // and a frozen archive no longer recorded
        for (name, then) in frozen.iter().skip(found.len()) {
            moved.push(format!("{name}: no longer recorded (frozen at {then})"));
        }
        moved
    }

    /// A copy of a get or an exists for some of its partitions, and the copy a table parks on one partition's
    /// read, share the filter of the query they came from rather than copying its values
    /// ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition))
    ///
    /// The bytes those queries archive to are unchanged by the sharing:
    /// `queries_and_intents_archive_to_frozen_bytes` holds every one of them with a filter.
    #[test]
    fn a_narrowed_or_parked_copy_shares_its_filter() {
        use crate::shared::queries::UnsortedExists;
        use std::sync::Arc;
        // one filter, and whether a copy's is that same allocation
        let filter = Arc::new("filter".to_owned());
        let shares = |copy: &Option<Arc<String>>| copy.as_ref().is_some_and(|copy| Arc::ptr_eq(copy, &filter));
        // an unsorted get narrowed to some partitions, and parked on one
        let get = UnsortedGet::<TestRow> {
            partition_keys: vec![7, 9],
            filters: Some(filter.clone()),
            limit: None,
            projection: TestProjectionKind::default(),
            names: fixture_names(&[7, 9]),
        };
        assert!(shares(&get.for_partitions(vec![7]).filters), "a narrowed get copied its filter");
        assert!(shares(&get.to_blocked(9).filters), "a parked get copied its filter");
        // a sorted get, the same two ways
        let sorted = SortedGet::<TestRow> {
            partition_keys: vec![7, 9],
            sort_select: SortSelect::All,
            filters: Some(filter.clone()),
            limit: None,
            projection: TestProjectionKind::default(),
            names: fixture_names(&[7, 9]),
        };
        assert!(shares(&sorted.for_partitions(vec![7], SortSelect::All).filters), "a narrowed sorted get copied its filter");
        assert!(shares(&sorted.to_blocked(9).filters), "a parked sorted get copied its filter");
        // a sorted exists, the same two ways
        let exists = SortedExists::<TestRow> {
            partition_keys: vec![7, 9],
            sort_select: SortSelect::All,
            filters: Some(filter.clone()),
            names: fixture_names(&[7, 9]),
        };
        assert!(shares(&exists.for_partitions(vec![7], SortSelect::All).filters), "a narrowed exists copied its filter");
        assert!(shares(&exists.to_blocked(9).filters), "a parked exists copied its filter");
        // and an unsorted exists, which names one partition and parks a clone of itself
        let unsorted = UnsortedExists::<TestRow> {
            partition_key: 7,
            filters: Some(filter.clone()),
            names: fixture_names(&[7]),
        };
        assert!(shares(&unsorted.clone().filters), "a parked unsorted exists copied its filter");
    }

    /// Every intent a node logged before item 453 archives to the bytes it did, every table's query to the
    /// bytes `CLIENT_WIRE_VERSION` 6 frames, and every named intent to the bytes it was frozen at
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// Every standalone intent log and every tablet group's WAL holds the intents, reef's store and the tmdb
    /// cluster's among them, so a plain or bounded intent that moves is a log that no longer reads: those values
    /// were frozen on the tree before a declared table's keys were named (2026-11-23, item 441) and before every
    /// table's were (2026-12-08), and never move. A query's bytes moved with the client wire, which both peers of a
    /// connection judge by name, and are frozen again at it.
    #[test]
    fn queries_and_intents_archive_to_frozen_bytes() {
        use crate::shared::protocol::CLIENT_WIRE_VERSION;
        // every intent a node logged before item 453, which no build may ever read otherwise
        let mut intents: Vec<(String, u64)> = Vec::new();
        record_unsorted_intents(&mut intents);
        record_sorted_intents(&mut intents);
        let frozen_intents: [(&str, u64); 26] = [
            ("insert intent length", 80),
            ("insert intent bytes", 6_725_054_475_375_760_555),
            ("delete intent length", 64),
            ("delete intent bytes", 10_416_288_515_068_456_003),
            ("update intent length", 64),
            ("update intent bytes", 3_289_016_604_357_824_384),
            ("conditional intent length", 64),
            ("conditional intent bytes", 17_714_342_510_786_683_033),
            ("intent size", 64),
            ("bounded intent length", 88),
            ("bounded intent bytes", 5_900_029_163_550_162_565),
            ("bounded conditional intent length", 128),
            ("bounded conditional intent bytes", 10_866_894_755_848_467_811),
            ("sorted insert intent length", 80),
            ("sorted insert intent bytes", 13_798_128_092_641_207_403),
            ("sorted delete intent length", 64),
            ("sorted delete intent bytes", 4_457_207_015_512_366_919),
            ("sorted update intent length", 64),
            ("sorted update intent bytes", 13_588_329_533_505_125_320),
            ("sorted conditional intent length", 64),
            ("sorted conditional intent bytes", 11_143_647_118_403_600_577),
            ("sorted bounded intent length", 96),
            ("sorted bounded intent bytes", 6_159_529_267_237_277_553),
            ("sorted bounded conditional intent length", 128),
            ("sorted bounded conditional intent bytes", 7_544_723_375_976_611_451),
            ("sorted intent size", 64),
        ];
        // every query, as the client wire frames it
        let mut queries: Vec<(String, u64)> = Vec::new();
        record_unsorted_queries(&mut queries);
        record_sorted_queries(&mut queries);
        assert_eq!(CLIENT_WIRE_VERSION, 6, "a query's bytes are frozen at the client wire they were framed at");
        let frozen_queries: [(&str, u64); 36] = [
            ("get length", 136),
            ("get bytes", 6_589_575_202_270_763_436),
            ("exists length", 96),
            ("exists bytes", 17_031_517_550_939_511_372),
            ("delete length", 96),
            ("delete bytes", 4_557_025_393_355_232_231),
            ("update length", 96),
            ("update bytes", 15_398_802_194_812_196_322),
            ("conditional insert length", 88),
            ("conditional insert bytes", 4_516_975_562_473_357_368),
            ("conditional delete length", 96),
            ("conditional delete bytes", 1_363_549_045_109_231_872),
            ("conditional update length", 96),
            ("conditional update bytes", 10_512_590_946_076_067_695),
            ("query size", 72),
            ("sorted insert length", 104),
            ("sorted insert bytes", 13_188_086_703_629_084_440),
            ("sorted get length", 152),
            ("sorted get bytes", 767_004_368_632_942_528),
            ("sorted get keys length", 168),
            ("sorted get keys bytes", 8_891_363_368_772_986_823),
            ("sorted get range length", 152),
            ("sorted get range bytes", 6_218_347_446_257_120_743),
            ("sorted exists length", 120),
            ("sorted exists bytes", 6_563_975_979_257_596_046),
            ("sorted delete length", 112),
            ("sorted delete bytes", 3_478_361_466_433_360_435),
            ("sorted update length", 112),
            ("sorted update bytes", 8_897_993_875_282_709_862),
            ("sorted conditional insert length", 104),
            ("sorted conditional insert bytes", 14_861_502_510_666_268_260),
            ("sorted conditional delete length", 112),
            ("sorted conditional delete bytes", 16_369_326_633_908_261_248),
            ("sorted conditional update length", 112),
            ("sorted conditional update bytes", 3_185_301_972_612_904_091),
            ("sorted query size", 88),
        ];
        // every named intent a cluster logs past wire 26
        let mut named: Vec<(String, u64)> = Vec::new();
        record_named_intents(&mut named);
        let frozen_named: [(&str, u64); 16] = [
            ("named insert intent length", 160),
            ("named insert intent bytes", 7_603_624_922_772_324_586),
            ("named delete intent length", 168),
            ("named delete intent bytes", 1_873_255_695_377_853_853),
            ("named update intent length", 168),
            ("named update intent bytes", 18_216_464_174_165_731_570),
            ("named conditional intent length", 168),
            ("named conditional intent bytes", 14_445_954_958_713_507_996),
            ("sorted named insert intent length", 168),
            ("sorted named insert intent bytes", 17_696_600_461_460_514_818),
            ("sorted named delete intent length", 176),
            ("sorted named delete intent bytes", 6_251_429_337_631_989_349),
            ("sorted named update intent length", 176),
            ("sorted named update intent bytes", 13_276_739_656_843_722_750),
            ("sorted named conditional intent length", 176),
            ("sorted named conditional intent bytes", 874_576_573_883_960_964),
        ];
        // every value that moved, so one run names all of them
        let mut moved = moved_from_frozen(&intents, &frozen_intents);
        moved.extend(moved_from_frozen(&queries, &frozen_queries));
        moved.extend(moved_from_frozen(&named, &frozen_named));
        assert!(moved.is_empty(), "a table's queries or intents archive to other bytes:\n{}", moved.join("\n"));
    }

    /// A row of a table with no filter field, whose filter archives to nothing at all
    ///
    /// Its condition is the smallest there is: one byte before
    /// [`WriteCondition::Holds`], and eight since, which the padding before the write it guards takes up
    /// ([F190](../../../../docs/src/features/conditions-on-any-field.md)).
    mod filterless {
        use super::*;

        /// The row
        #[derive(Debug, Clone, Archive, Serialize, Deserialize, DeepSizeOf)]
        pub struct Bare {
            /// The partition this row belongs to, and the key it is sorted by
            pub key: String,
            /// This row's payload
            pub data: String,
        }

        impl RkyvSupport for Bare {}

        /// The filter of a table that filters on nothing, as the derive emits it
        #[derive(Debug, Clone, Default, Archive, Serialize, Deserialize)]
        pub struct BareFilter;

        impl RkyvSupport for BareFilter {}

        /// The one projection of the row
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Archive, Serialize, Deserialize)]
        pub enum BareProjection {
            /// The whole row
            #[default]
            Full,
        }

        impl RkyvSupport for BareProjection {}

        impl crate::shared::key_names::KeyNaming for Bare {
            fn encode_key(values: &String, _id: u64, out: &mut Vec<u8>) {
                out.clear();
                crate::shared::traits::OrderedKey::encode_ordered(values, out);
            }

            fn key_name(&self, id: u64, out: &mut Vec<u8>) {
                Self::encode_key(&self.key, id, out);
            }

            fn key_name_archived(row: &ArchivedBare, _id: u64, out: &mut Vec<u8>) {
                out.clear();
                <String as crate::shared::traits::OrderedKey>::encode_archived(&row.key, out);
            }
        }

        impl PartitionKeySupport for Bare {
            type PartitionKey = String;

            fn name() -> &'static str {
                "Bare"
            }

            fn get_partition_key(&self) -> u64 {
                7
            }

            fn get_partition_key_from_values(_key: &Self::PartitionKey) -> u64 {
                7
            }
        }

        impl TableSchemaSupport for Bare {
            // this row is only ever used in process, so its fingerprint only has to be distinct
            const SCHEMA_FINGERPRINT: u64 = 0x7e57_0004;

            fn get_field_validator(_field_name: &str) -> Option<TypeValidator> {
                None
            }

            fn get_field_role(_field_name: &str) -> Option<FieldRole> {
                None
            }

            fn field_names() -> Vec<&'static str> {
                vec!["key", "data"]
            }

            fn columns() -> Vec<ColumnInfo> {
                Vec::new()
            }
        }

        impl ShoalTableSupport for Bare {
            type Update = String;
            type UpdateData = String;
            type Filters = BareFilter;
            type Held = String;
            type FilterSet = ();
            type Projection = BareProjection;
            type Aggregates = crate::shared::aggregates::NoAggregates;
            type Groups = crate::shared::groups::NoGroups;

            /// This row's update sets its payload
            fn swap_update(&mut self, update: &mut Self::UpdateData) {
                std::mem::swap(&mut self.data, update);
            }

            /// What this row's archive measures
            fn archived_len(&self) -> Result<usize, rkyv::rancor::Error> {
                crate::shared::traits::archived_len(self)
            }

            /// A filter of nothing holds nothing for lookup
            fn filter_set(_filter: &Self::Filters) -> Self::FilterSet {}

            /// A filter of nothing passes any row
            fn is_filtered_by(_filter: &Self::Filters, _set: &Self::FilterSet, _row: &Self) -> bool {
                true
            }

            /// A filter of nothing passes any row
            fn is_filtered_archived_by(
                _filter: &Self::Filters,
                _set: &Self::FilterSet,
                _row: &<Self as Archive>::Archived,
            ) -> bool {
                true
            }

            /// This row is held to its payload
            fn is_held(held: &Self::Held, row: &Self) -> bool {
                *held == row.data
            }

            /// This row is held to its payload
            fn is_held_archived(
                held: &Self::Held,
                row: &<Self as Archive>::Archived,
            ) -> bool {
                held.as_str() == row.data.as_str()
            }

            /// This row is held to its payload
            fn is_held_same(held: &Self::Held, row: &Self) -> bool {
                *held == row.data
            }

            /// This row is held to its payload
            fn is_held_same_archived(held: &Self::Held, row: &<Self as Archive>::Archived) -> bool {
                held.as_str() == row.data.as_str()
            }

            /// No payload is a `NaN`
            fn names_nan(_held: &Self::Held) -> bool {
                false
            }
        }

        impl ShoalSortedTable for Bare {
            type Sort = String;

            fn get_sort(&self) -> Self::Sort {
                self.key.clone()
            }

            fn update(&mut self, update: &SortedUpdate<Self>) {
                self.data.clone_from(&update.update);
            }
        }

        impl ShoalUnsortedTable for Bare {
            type KeyNames = ();

            fn update(&mut self, update: &UnsortedUpdate<Self>) {
                self.data.clone_from(&update.update);
            }
        }

        /// Record every conditional query and intent of an unsorted table
        ///
        /// # Arguments
        ///
        /// * `found` - Where to record each archive
        pub fn record_unsorted(found: &mut Vec<(String, u64)>) {
            use crate::server::tables::persistent::unsorted::{BoundedUnsortedConditional, NamedUnsortedIntent};
            use crate::shared::queries::UnsortedQuery;
            let names = || fixture_names(&[7]);
            let row = || Bare { key: "partition".to_owned(), data: "only".to_owned() };
            let update = || UnsortedUpdate::<Bare> { partition_key: 7, update: "updated".to_owned(), names: names() };
            // the condition each write is most often held by, whatever its table filters on
            let conditionals = [
                (
                    "insert",
                    UnsortedConditional::<Bare> {
                        condition: WriteCondition::Absent,
                        write: UnsortedWrite::Insert { key: 7, row: row() },
                    },
                ),
                (
                    "delete",
                    UnsortedConditional::<Bare> {
                        condition: WriteCondition::Matches(BareFilter),
                        write: UnsortedWrite::Delete { partition_key: 7, names: names() },
                    },
                ),
                (
                    "update",
                    UnsortedConditional::<Bare> {
                        condition: WriteCondition::Matches(BareFilter),
                        write: UnsortedWrite::Update(update()),
                    },
                ),
            ];
            for (name, conditional) in conditionals {
                record(found, &format!("{name} query"), &UnsortedQuery::Conditional(conditional.clone()));
                let intent = || UnsortedConditionalIntent::of(conditional.clone());
                record(found, &format!("{name} intent"), &UnsortedIntents::Conditional(intent()));
                let bounded = BoundedUnsortedConditional { conditional: intent(), bound: 4096 };
                record(found, &format!("{name} bounded"), &UnsortedIntents::BoundedConditional { bounded });
                let named = NamedUnsortedIntent::Conditional { conditional: conditional.clone(), bound: 4096 };
                record(found, &format!("{name} named"), &UnsortedIntents::Named { named });
            }
            found.push(("query size".to_owned(), size_of::<<UnsortedQuery<Bare> as Archive>::Archived>() as u64));
            found.push(("intent size".to_owned(), size_of::<<UnsortedIntents<Bare> as Archive>::Archived>() as u64));
        }

        /// Record every conditional query and intent of a sorted table
        ///
        /// # Arguments
        ///
        /// * `found` - Where to record each archive
        pub fn record_sorted(found: &mut Vec<(String, u64)>) {
            use crate::server::tables::persistent::sorted::{BoundedSortedConditional, NamedSortedIntent};
            use crate::shared::queries::SortedQuery;
            let names = || fixture_names(&[7]);
            let row = || Bare { key: "sort".to_owned(), data: "only".to_owned() };
            let update = || SortedUpdate::<Bare> {
                partition_key: 7,
                sort_key: "sort".to_owned(),
                update: "updated".to_owned(),
                names: names(),
            };
            let conditionals = [
                (
                    "sorted insert",
                    SortedConditional::<Bare> {
                        condition: WriteCondition::Absent,
                        write: SortedWrite::Insert { key: 7, row: row() },
                    },
                ),
                (
                    "sorted delete",
                    SortedConditional::<Bare> {
                        condition: WriteCondition::Matches(BareFilter),
                        write: SortedWrite::Delete { partition_key: 7, sort_key: "sort".to_owned(), names: names() },
                    },
                ),
                (
                    "sorted update",
                    SortedConditional::<Bare> {
                        condition: WriteCondition::Matches(BareFilter),
                        write: SortedWrite::Update(update()),
                    },
                ),
            ];
            for (name, conditional) in conditionals {
                record(found, &format!("{name} query"), &SortedQuery::Conditional(conditional.clone()));
                let intent = || SortedConditionalIntent::of(conditional.clone());
                record(found, &format!("{name} intent"), &SortedIntents::Conditional(intent()));
                let bounded = BoundedSortedConditional { conditional: intent(), bound: 4096 };
                record(found, &format!("{name} bounded"), &SortedIntents::BoundedConditional { bounded });
                let named = NamedSortedIntent::Conditional { conditional: conditional.clone(), bound: 4096 };
                record(found, &format!("{name} named"), &SortedIntents::Named { named });
            }
            found.push(("sorted query size".to_owned(), size_of::<<SortedQuery<Bare> as Archive>::Archived>() as u64));
            found.push(("sorted intent size".to_owned(), size_of::<<SortedIntents<Bare> as Archive>::Archived>() as u64));
        }
    }

    /// Every conditional write of a table with no filter field archives to the bytes it did before a condition could
    /// name any field ([F190](../../../../docs/src/features/conditions-on-any-field.md))
    ///
    /// Such a table's condition was one byte, and an appended kind of condition made it eight. Were the write beside it
    /// to move, every one of its conditional writes in a log would read as another.
    #[test]
    fn a_filterless_tables_conditions_archive_to_frozen_bytes() {
        let mut found: Vec<(String, u64)> = Vec::new();
        filterless::record_unsorted(&mut found);
        filterless::record_sorted(&mut found);
        // frozen on the tree before the third kind of condition (2026-12-23)
        let frozen: [(&str, u64); 52] = [
            ("insert query length", 80),
            ("insert query bytes", 14_514_050_956_582_962_345),
            ("insert intent length", 64),
            ("insert intent bytes", 13_801_035_232_306_581_403),
            ("insert bounded length", 112),
            ("insert bounded bytes", 236_326_092_328_289_526),
            ("insert named length", 136),
            ("insert named bytes", 7_823_271_817_490_465_778),
            ("delete query length", 88),
            ("delete query bytes", 9_095_877_212_786_517_144),
            ("delete intent length", 48),
            ("delete intent bytes", 13_948_851_661_390_419_425),
            ("delete bounded length", 96),
            ("delete bounded bytes", 15_495_241_848_871_053_424),
            ("delete named length", 144),
            ("delete named bytes", 11_422_821_538_544_688_727),
            ("update query length", 88),
            ("update query bytes", 8_281_887_572_889_737_415),
            ("update intent length", 48),
            ("update intent bytes", 6_716_992_526_151_009_558),
            ("update bounded length", 96),
            ("update bounded bytes", 12_589_437_318_022_869_755),
            ("update named length", 144),
            ("update named bytes", 12_487_204_535_704_554_308),
            ("query size", 64),
            ("intent size", 48),
            ("sorted insert query length", 80),
            ("sorted insert query bytes", 1_565_768_155_718_692_513),
            ("sorted insert intent length", 48),
            ("sorted insert intent bytes", 11_896_085_610_691_480_415),
            ("sorted insert bounded length", 96),
            ("sorted insert bounded bytes", 17_178_053_252_331_072_590),
            ("sorted insert named length", 128),
            ("sorted insert named bytes", 12_754_468_902_892_747_910),
            ("sorted delete query length", 104),
            ("sorted delete query bytes", 17_684_634_252_227_369_576),
            ("sorted delete intent length", 48),
            ("sorted delete intent bytes", 10_888_823_665_130_900_665),
            ("sorted delete bounded length", 96),
            ("sorted delete bounded bytes", 15_455_310_664_652_051_620),
            ("sorted delete named length", 152),
            ("sorted delete named bytes", 14_245_658_929_471_894_267),
            ("sorted update query length", 104),
            ("sorted update query bytes", 16_102_070_707_374_510_147),
            ("sorted update intent length", 48),
            ("sorted update intent bytes", 17_246_572_658_077_903_762),
            ("sorted update bounded length", 96),
            ("sorted update bounded bytes", 3_857_136_470_684_167_907),
            ("sorted update named length", 152),
            ("sorted update named bytes", 4_426_491_084_967_197_852),
            ("sorted query size", 80),
            ("sorted intent size", 48),
        ];
        let moved = moved_from_frozen(&found, &frozen);
        assert!(moved.is_empty(), "a filterless table's conditional writes archive to other bytes:\n{}", moved.join("\n"));
    }

    /// A build from before a condition could name any field refuses the bytes of one that does, rather than reading
    /// it as another or dropping it ([F190](../../../../docs/src/features/conditions-on-any-field.md))
    #[test]
    fn an_older_build_refuses_a_held_conditions_bytes() {
        /// A condition as a build before F190 declares it
        #[derive(Debug, Archive, Serialize, Deserialize)]
        enum Older {
            /// No row is stored
            Absent,
            /// A row is stored that passes this filter
            Matches(String),
        }
        let archive = |condition: WriteCondition<TestRow>| {
            rkyv::to_bytes::<rkyv::rancor::Error>(&condition).expect("a condition archives")
        };
        let read = |bytes: &[u8]| rkyv::from_bytes::<Older, rkyv::rancor::Error>(bytes);
        // the two it knows read as they always did
        assert!(matches!(read(&archive(WriteCondition::Absent)), Ok(Older::Absent)));
        let matches = read(&archive(WriteCondition::Matches("x".to_owned()))).expect("a filter reads");
        assert!(matches!(matches, Older::Matches(filter) if filter == "x"));
        // and the one it does not is refused
        assert!(read(&archive(WriteCondition::Holds(Box::new("x".to_owned())))).is_err());
    }

    /// A build from before a write could be held to a `NaN` refuses the bytes of one that is, and reads the three kinds it
    /// knows as it always did ([F185](../../../../docs/src/features/conditions-on-a-nan.md))
    #[test]
    fn an_older_build_refuses_a_condition_on_a_nan() {
        /// A condition as a build before F185 declares it
        #[derive(Debug, Archive, Serialize, Deserialize)]
        enum Older {
            /// No row is stored
            Absent,
            /// A row is stored that passes this filter
            Matches(String),
            /// A row is stored that holds these values
            Holds(Box<String>),
        }
        let archive = |condition: WriteCondition<TestRow>| {
            rkyv::to_bytes::<rkyv::rancor::Error>(&condition).expect("a condition archives")
        };
        let read = |bytes: &[u8]| rkyv::from_bytes::<Older, rkyv::rancor::Error>(bytes);
        let held = || Box::new("x".to_owned());
        assert!(matches!(read(&archive(WriteCondition::Absent)), Ok(Older::Absent)));
        let matches = read(&archive(WriteCondition::Matches("x".to_owned()))).expect("a filter reads");
        assert!(matches!(matches, Older::Matches(filter) if filter == "x"));
        let holds = read(&archive(WriteCondition::Holds(held()))).expect("a value reads");
        assert!(matches!(holds, Older::Holds(value) if *value == "x"));
        assert!(read(&archive(WriteCondition::HoldsSame(held()))).is_err());
    }

    /// A stripe commit's row is read from a named insert and a named conditional insert as it is from a plain one,
    /// so a cluster past wire 26 still derives its missed records ([F88](../../../../docs/src/features/recovery-and-moves.md),
    /// [item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    #[test]
    fn a_named_inserts_row_is_read_as_a_plain_ones() {
        use crate::server::tables::persistent::unsorted::{intent_row, NamedUnsortedIntent};
        let row = archived_row("");
        let archive = |intent: &UnsortedIntents<TestRow>| RkyvSupport::serialize(intent).expect("it archives").to_vec();
        // a plain insert, a named one and a named conditional one each carry the row
        let conditional = UnsortedConditional {
            condition: WriteCondition::Absent,
            write: UnsortedWrite::Insert { key: 0, row: row.clone() },
        };
        let carrying = [
            UnsortedIntents::Insert(row.clone()),
            UnsortedIntents::Named { named: NamedUnsortedIntent::Insert(row.clone()) },
            UnsortedIntents::Named { named: NamedUnsortedIntent::Conditional { conditional, bound: 4096 } },
        ];
        for intent in &carrying {
            let found = intent_row::<TestRow>(&archive(intent)).expect("an insert's row is read");
            assert_eq!((found.partition_key, found.data), (row.partition_key.clone(), row.data.clone()));
        }
        // and a named delete carries none
        let delete = UnsortedIntents::Named {
            named: NamedUnsortedIntent::Delete { partition_key: 0, names: fixture_names(&[0]) },
        };
        assert!(intent_row::<TestRow>(&archive(&delete)).is_none());
    }

    /// A row of the fixture's three strings, at a sort key
    ///
    /// # Arguments
    ///
    /// * `sort_key` - Its sort key
    fn archived_row(sort_key: &str) -> TestRow {
        TestRow {
            partition_key: "partition".to_owned(),
            sort_key: sort_key.to_owned(),
            data: "only".to_owned(),
        }
    }

    /// Record an archive's length and bytes by its name
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record it
    /// * `name` - What the archive is
    /// * `value` - The value archived
    fn record<T>(found: &mut Vec<(String, u64)>, name: &str, value: &T)
    where
        T: for<'a> rkyv::Serialize<
            rkyv::rancor::Strategy<
                rkyv::ser::Serializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::ser::sharing::Share>,
                rkyv::rancor::Error,
            >,
        >,
    {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(value).expect("it archives");
        record_archive(found, name, &bytes);
    }

    /// Record every plain and bounded intent an unsorted table that declares no order logs, built as a build
    /// before item 453 built them, and the archived enum's size
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record each archive
    fn record_unsorted_intents(found: &mut Vec<(String, u64)>) {
        use crate::server::tables::persistent::unsorted::{
            BoundedUnsortedConditional, BoundedUnsortedUpdate, UnsortedUpdateIntent, UnsortedWriteIntent,
        };
        let update = || UnsortedUpdateIntent::<TestRow> {
            partition_key: 7,
            update: "updated".to_owned(),
            names: (),
        };
        let conditional = |write| UnsortedConditionalIntent::<TestRow> {
            condition: WriteCondition::Matches("filter".to_owned()),
            write,
        };
        let row = || TestRow {
            sort_key: String::new(),
            ..archived_row("")
        };
        record(found, "insert intent", &UnsortedIntents::Insert(row()));
        record(found, "delete intent", &UnsortedIntents::<TestRow>::Delete { partition_key: 7, names: () });
        record(found, "update intent", &UnsortedIntents::Update(update()));
        record(
            found,
            "conditional intent",
            &UnsortedIntents::Conditional(conditional(UnsortedWriteIntent::Delete { partition_key: 7, names: () })),
        );
        type Intent = <UnsortedIntents<TestRow> as Archive>::Archived;
        found.push(("intent size".to_owned(), std::mem::size_of::<Intent>() as u64));
        record(
            found,
            "bounded intent",
            &UnsortedIntents::Bounded { bounded: BoundedUnsortedUpdate { update: update(), bound: 4096 } },
        );
        record(
            found,
            "bounded conditional intent",
            &UnsortedIntents::BoundedConditional {
                bounded: BoundedUnsortedConditional {
                    conditional: conditional(UnsortedWriteIntent::Update(update())),
                    bound: 4096,
                },
            },
        );
    }

    /// Record every plain and bounded intent a sorted table logs, built as a build before item 453 built them,
    /// and the archived enum's size
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record each archive
    fn record_sorted_intents(found: &mut Vec<(String, u64)>) {
        use crate::server::tables::persistent::sorted::{
            BoundedSortedConditional, BoundedSortedUpdate, SortedUpdateIntent, SortedWriteIntent,
        };
        let update = || SortedUpdateIntent::<TestRow> {
            partition_key: 7,
            sort_key: "sort".to_owned(),
            update: "updated".to_owned(),
        };
        let conditional = |write| SortedConditionalIntent::<TestRow> {
            condition: WriteCondition::Matches("filter".to_owned()),
            write,
        };
        record(found, "sorted insert intent", &SortedIntents::Insert(archived_row("sort")));
        record(
            found,
            "sorted delete intent",
            &SortedIntents::<TestRow>::Delete { partition_key: 7, sort_key: "sort".to_owned() },
        );
        record(found, "sorted update intent", &SortedIntents::Update(update()));
        record(
            found,
            "sorted conditional intent",
            &SortedIntents::Conditional(conditional(SortedWriteIntent::Delete {
                partition_key: 7,
                sort_key: "sort".to_owned(),
            })),
        );
        record(
            found,
            "sorted bounded intent",
            &SortedIntents::Bounded { bounded: BoundedSortedUpdate { update: update(), bound: 4096 } },
        );
        record(
            found,
            "sorted bounded conditional intent",
            &SortedIntents::BoundedConditional {
                bounded: BoundedSortedConditional {
                    conditional: conditional(SortedWriteIntent::Update(update())),
                    bound: 4096,
                },
            },
        );
        type Intent = <SortedIntents<TestRow> as Archive>::Archived;
        found.push(("sorted intent size".to_owned(), std::mem::size_of::<Intent>() as u64));
    }

    /// Record every query an unsorted table is sent, its keys named, and the archived enum's size
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record each archive
    fn record_unsorted_queries(found: &mut Vec<(String, u64)>) {
        use crate::shared::queries::{UnsortedExists, UnsortedQuery};
        let row = || TestRow {
            sort_key: String::new(),
            ..archived_row("")
        };
        let update = || UnsortedUpdate::<TestRow> {
            partition_key: 7,
            update: "updated".to_owned(),
            names: fixture_names(&[7]),
        };
        let conditional = |write| {
            UnsortedQuery::Conditional(UnsortedConditional::<TestRow> {
                condition: WriteCondition::Matches("filter".to_owned()),
                write,
            })
        };
        let get = UnsortedQuery::Get(UnsortedGet::<TestRow> {
            partition_keys: vec![7, 9],
            filters: Some(std::sync::Arc::new("filter".to_owned())),
            limit: Some(3),
            projection: TestProjectionKind::default(),
            names: fixture_names(&[7, 9]),
        });
        record(found, "get", &get);
        let exists = UnsortedQuery::Exists(UnsortedExists::<TestRow> {
            partition_key: 7,
            filters: Some(std::sync::Arc::new("filter".to_owned())),
            names: fixture_names(&[7]),
        });
        record(found, "exists", &exists);
        record(found, "delete", &UnsortedQuery::<TestRow>::Delete { key: 7, names: fixture_names(&[7]) });
        record(found, "update", &UnsortedQuery::Update(update()));
        record(found, "conditional insert", &conditional(UnsortedWrite::Insert { key: 7, row: row() }));
        record(
            found,
            "conditional delete",
            &conditional(UnsortedWrite::Delete { partition_key: 7, names: fixture_names(&[7]) }),
        );
        record(found, "conditional update", &conditional(UnsortedWrite::Update(update())));
        type Query = <crate::shared::queries::UnsortedQuery<TestRow> as Archive>::Archived;
        found.push(("query size".to_owned(), std::mem::size_of::<Query>() as u64));
    }

    /// Record every query a sorted table is sent, its keys named, and the archived enum's size
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record each archive
    fn record_sorted_queries(found: &mut Vec<(String, u64)>) {
        use crate::shared::queries::SortedQuery;
        let update = || SortedUpdate::<TestRow> {
            partition_key: 7,
            sort_key: "sort".to_owned(),
            update: "updated".to_owned(),
            names: fixture_names(&[7]),
        };
        let conditional = |write| {
            SortedQuery::Conditional(SortedConditional::<TestRow> {
                condition: WriteCondition::Matches("filter".to_owned()),
                write,
            })
        };
        let get = |sort_select| {
            SortedQuery::Get(SortedGet::<TestRow> {
                partition_keys: vec![7, 9],
                sort_select,
                filters: Some(std::sync::Arc::new("filter".to_owned())),
                limit: Some(3),
                projection: TestProjectionKind::default(),
                names: fixture_names(&[7, 9]),
            })
        };
        let range = SortRange {
            start: Bound::Included("a".to_owned()),
            end: Bound::Excluded("m".to_owned()),
        };
        record(found, "sorted insert", &SortedQuery::Insert { key: 7, row: archived_row("sort") });
        record(found, "sorted get", &get(SortSelect::All));
        record(found, "sorted get keys", &get(SortSelect::Keys(vec!["a".to_owned(), "b".to_owned()])));
        record(found, "sorted get range", &get(SortSelect::Range(range)));
        let exists = SortedQuery::Exists(SortedExists::<TestRow> {
            partition_keys: vec![7],
            sort_select: SortSelect::All,
            filters: Some(std::sync::Arc::new("filter".to_owned())),
            names: fixture_names(&[7]),
        });
        record(found, "sorted exists", &exists);
        let delete = SortedQuery::<TestRow>::Delete { key: 7, sort_key: "sort".to_owned(), names: fixture_names(&[7]) };
        record(found, "sorted delete", &delete);
        record(found, "sorted update", &SortedQuery::Update(update()));
        record(
            found,
            "sorted conditional insert",
            &conditional(SortedWrite::Insert { key: 7, row: archived_row("sort") }),
        );
        let delete = SortedWrite::Delete { partition_key: 7, sort_key: "sort".to_owned(), names: fixture_names(&[7]) };
        record(found, "sorted conditional delete", &conditional(delete));
        record(found, "sorted conditional update", &conditional(SortedWrite::Update(update())));
        type Query = <SortedQuery<TestRow> as Archive>::Archived;
        found.push(("sorted query size".to_owned(), std::mem::size_of::<Query>() as u64));
    }

    /// Record every named intent a cluster logs past wire 26, of both table kinds
    ///
    /// # Arguments
    ///
    /// * `found` - Where to record each archive
    fn record_named_intents(found: &mut Vec<(String, u64)>) {
        use crate::server::tables::persistent::sorted::NamedSortedIntent;
        use crate::server::tables::persistent::unsorted::NamedUnsortedIntent;
        let names = || fixture_names(&[7]);
        // an unsorted table's
        let update = || UnsortedUpdate::<TestRow> { partition_key: 7, update: "updated".to_owned(), names: names() };
        let conditional = || UnsortedConditional::<TestRow> {
            condition: WriteCondition::Matches("filter".to_owned()),
            write: UnsortedWrite::Update(update()),
        };
        let unsorted = [
            ("named insert intent", NamedUnsortedIntent::Insert(archived_row(""))),
            ("named delete intent", NamedUnsortedIntent::Delete { partition_key: 7, names: names() }),
            ("named update intent", NamedUnsortedIntent::Update { update: update(), bound: 4096 }),
            (
                "named conditional intent",
                NamedUnsortedIntent::Conditional { conditional: conditional(), bound: 4096 },
            ),
        ];
        for (name, named) in unsorted {
            record(found, name, &UnsortedIntents::Named { named });
        }
        // and a sorted table's
        let update = || SortedUpdate::<TestRow> {
            partition_key: 7,
            sort_key: "sort".to_owned(),
            update: "updated".to_owned(),
            names: names(),
        };
        let conditional = || SortedConditional::<TestRow> {
            condition: WriteCondition::Matches("filter".to_owned()),
            write: SortedWrite::Update(update()),
        };
        let sorted = [
            ("sorted named insert intent", NamedSortedIntent::Insert(archived_row("sort"))),
            (
                "sorted named delete intent",
                NamedSortedIntent::Delete { partition_key: 7, sort_key: "sort".to_owned(), names: names() },
            ),
            ("sorted named update intent", NamedSortedIntent::Update { update: update(), bound: 4096 }),
            (
                "sorted named conditional intent",
                NamedSortedIntent::Conditional { conditional: conditional(), bound: 4096 },
            ),
        ];
        for (name, named) in sorted {
            record(found, name, &SortedIntents::Named { named });
        }
    }

    /// The engine's partitions archive as `shoal-proto`'s layouts, and read through them as the
    /// engine wrote them (F132)
    ///
    /// A client reads a scan's partitions through `shoal-proto`'s types alone. That they are the
    /// engine's archived types is a fact of the compiler's here, and what one holds is read back
    /// through the client's trait.
    #[test]
    fn the_engines_partitions_archive_as_the_client_reads_them() {
        use crate::shared::partitions::{
            ArchivedPartition, ArchivedSortedPartitionLayout, ArchivedUnsortedPartitionLayout,
        };
        /// Compiles only where `P` archives as `A`
        fn archives_as<P: Archive<Archived = A>, A>() {}
        archives_as::<SortedPartition<TestRow>, ArchivedSortedPartitionLayout<String, TestRow>>();
        archives_as::<UnsortedPartition<TestRow>, ArchivedUnsortedPartitionLayout<TestRow>>();
        // a sorted partition with a tombstone among its rows, archived by the engine
        let mut partition = SortedPartition::<TestRow>::new(11);
        partition.rows.insert("a".to_owned(), MaybeRow::Row(TestRow::new("a")));
        partition.rows.insert("b".to_owned(), MaybeRow::Tombstone);
        partition.rows.insert("c".to_owned(), MaybeRow::Row(TestRow::new("c")));
        let bytes = RkyvSupport::serialize(&partition).expect("a sorted partition archives");
        // read through the client's layout, validated as a client validates it
        let archived = rkyv::access::<super::ArchivedSortedPartitionLayout<String, TestRow>, rkyv::rancor::Error>(
            &bytes,
        )
        .expect("the engine's bytes validate as the client's layout");
        let judged = archived.judge();
        assert_eq!((judged.live, judged.tombstones, judged.ordered), (2, 1, true));
        let sorts: Vec<&str> = archived.live_values().map(|row| row.sort_key.as_str()).collect();
        assert_eq!(sorts, vec!["a", "c"]);
        assert_eq!(archived.key(), 11);
        // and an unsorted one
        let bytes = RkyvSupport::serialize(&UnsortedPartition::new(12, TestRow::new("z")))
            .expect("an unsorted partition archives");
        let archived =
            rkyv::access::<ArchivedUnsortedPartitionLayout<TestRow>, rkyv::rancor::Error>(&bytes)
                .expect("the engine's bytes validate as the client's layout");
        assert_eq!(archived.key(), 12);
        assert_eq!(archived.live_values().count(), 1);
    }

    /// A partition of rows of many sizes, made up from a seed: its sort keys in order, each row's
    /// payload a few bytes to a few kibibytes
    ///
    /// # Arguments
    ///
    /// * `seed` - Where the made up sequence starts
    /// * `rows` - How many rows it holds
    fn made_up_partition(seed: &mut u64, rows: usize) -> SortedPartition<TestRow> {
        // a small generator is enough: the point is many sizes of row in one partition
        let mut next = || {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            *seed
        };
        let mut partition = SortedPartition::<TestRow>::new(0);
        for row in 0..rows {
            let size = (next() % 4096) as usize;
            partition.insert(written(&format!("k{row:06}"), &"x".repeat(size)));
        }
        partition
    }

    #[test]
    /// A merge's load of a partition in pieces walks its rows a bounded number of times, however many
    /// pieces it is in: folding each piece over the base recounted the whole partition, so a partition in
    /// 945 records was walked about 470 times (item 474)
    fn a_merges_fold_of_its_pieces_walks_its_rows_once() {
        // 6,000 rows cut into about 300 pieces, as a merge reads a partition past 128 records (O164)
        let mut state = 474u64;
        let partition = made_up_partition(&mut state, 6000);
        let rows = partition.rows.len() as u64;
        let target = super::PartitionSupport::size(&partition).div_ceil(300);
        let mut pieces = partition.split_records(target).into_iter();
        let mut merged = pieces.next().expect("a base");
        let later: Vec<_> = pieces.collect();
        assert!(later.len() > 200, "{} pieces", later.len());
        // folded as the merge's load folds them, every row walked counted
        super::RECOUNTED_ROWS.with(|counted| counted.set(0));
        IntentReadSupport::fold_all(&mut merged, later);
        let walked = super::RECOUNTED_ROWS.with(std::cell::Cell::get);
        assert_eq!(merged.rows.len() as u64, rows, "every row folded");
        assert!(walked <= 2 * rows, "folding the pieces walked {walked} rows of a partition of {rows}");
    }

    /// Every entry of a sorted partition as its key and what it holds: a live row's payload, or none for
    /// a tombstone
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    fn entries(partition: &SortedPartition<TestRow>) -> Vec<(String, Option<String>)> {
        // tombstones kept, as a merge keeps them
        partition
            .rows
            .iter()
            .map(|(sort, row)| match row {
                MaybeRow::Row(row) => (sort.clone(), Some(row.data.clone())),
                MaybeRow::Tombstone => (sort.clone(), None),
            })
            .collect()
    }

    #[test]
    /// The records of a partition joined one at a time, as the loader decodes a merge read's pieces,
    /// hold the rows and tombstones joining them all at once does, and a size equal to their recount,
    /// though only the first record is ever walked to count it
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    fn pieces_joined_one_at_a_time_count_what_a_recount_does() {
        for seed in 1..60u64 {
            // two copies of one partition of many sizes of row, a few of its keys deleted
            let rows = 50 + (seed as usize % 7) * 40;
            let state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let made = |mut state: u64| {
                let mut partition = made_up_partition(&mut state, rows);
                for row in (0..rows).step_by(9) {
                    partition.remove(&format!("k{row:06}"));
                }
                partition
            };
            let target = 16 << 10;
            // joined at once, as a read deserialized on the loop is
            let whole = SortedPartition::join(made(state).split_records(target)).expect("records");
            // and one at a time, every walk to count them counted
            let pieces = made(state).split_records(target);
            assert!(pieces.len() > 2, "seed {seed}: {} records", pieces.len());
            let first = pieces[0].rows.len() as u64;
            super::RECOUNTED_ROWS.with(|counted| counted.set(0));
            let mut joined = None;
            for piece in pieces {
                joined = Some(SortedPartition::append_piece(joined, piece));
            }
            let walked = super::RECOUNTED_ROWS.with(std::cell::Cell::get);
            let joined = joined.expect("records");
            // the same rows and tombstones, counted as a recount counts them
            assert_eq!(entries(&joined), entries(&whole), "seed {seed}: the joined rows");
            assert_eq!(joined.tombstones, whole.tombstones, "seed {seed}: the joined tombstones");
            assert_eq!(joined.size, joined.recounted(), "seed {seed}: the joined size");
            assert_eq!(joined.size, whole.size, "seed {seed}: the size joined at once");
            // and only the first record walked for it
            assert_eq!(walked, first, "seed {seed}: joining walked {walked} rows");
        }
    }

    #[test]
    /// Resident rows replayed over a copy the loader decoded and counted leave the rows, tombstones and
    /// size a merge that recounts leaves, and walk nothing to count it: new rows, rows over archived
    /// ones, tombstones over archived rows, and rows deleted since they were written
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    fn resident_rows_merged_over_a_decoded_copy_count_what_a_recount_does() {
        for seed in 1..60u64 {
            // an archived copy of many sizes of row, counted, twice
            let rows = 40 + (seed as usize % 5) * 30;
            let state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let disk = |mut state: u64| {
                let mut partition = made_up_partition(&mut state, rows);
                partition.recount();
                partition
            };
            // the rows written over it before it was read, the same each time
            let memory = || {
                let mut memory = SortedPartition::<TestRow>::new(0);
                for row in 0..rows + 20 {
                    match (row as u64 + seed) % 6 {
                        // a row over an archived one, or past every one, of another size
                        0 => {
                            memory.insert(written(&format!("k{row:06}"), &"m".repeat(row % 97)));
                        }
                        // a tombstone over an archived row, or at a key the archive lacks
                        1 => {
                            memory.tombstone(&format!("k{row:06}"));
                        }
                        // a row written and deleted since
                        2 => {
                            memory.insert(written(&format!("k{row:06}"), "gone"));
                            memory.remove(&format!("k{row:06}"));
                        }
                        // the archived row left as it is
                        _ => (),
                    }
                }
                memory
            };
            // merged as a whole read is, recounted
            let mut recounted = memory();
            recounted.merge_from_disk(disk(state));
            // and over the decoded copy, its size kept by our rows' deltas
            let mut counted = memory();
            let decoded = disk(state);
            super::RECOUNTED_ROWS.with(|counted| counted.set(0));
            counted.merge_counted(decoded);
            let walked = super::RECOUNTED_ROWS.with(std::cell::Cell::get);
            // the same entries, tombstones and size, and the size a recount finds
            assert_eq!(entries(&counted), entries(&recounted), "seed {seed}: the merged rows");
            assert_eq!(counted.tombstones, recounted.tombstones, "seed {seed}: the merged tombstones");
            assert_eq!(counted.size, recounted.size, "seed {seed}: the merged size");
            assert_eq!(counted.size, counted.recounted(), "seed {seed}: the size a recount finds");
            assert!(!counted.check_disk, "seed {seed}: a merged partition has nothing left on disk");
            // and nothing walked to count it
            assert_eq!(walked, 0, "seed {seed}: the merge walked {walked} rows");
        }
    }

    #[test]
    /// Fragments folded one at a time over a copy joined a piece at a time, as the loader folds a get's chain of
    /// pieces, leave the rows, tombstones and size folding the pieces and fragments together leaves, and walk only
    /// the first piece to count it: rows over a piece's row, rows at keys no piece holds, and deletes of rows held
    /// and of keys none holds, each fragment over those before it
    /// ([O228](../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    fn fragments_folded_one_at_a_time_count_what_a_fold_does() {
        for seed in 1..60u64 {
            // a partition of many sizes of row and no tombstone, as an archive holds one, cut into pieces
            let rows = 50 + (seed as usize % 7) * 40;
            let state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let pieces = |mut state: u64| made_up_partition(&mut state, rows).split_records(16 << 10);
            // the fragments written over it, oldest first, the same each time
            let fragments = || {
                (0..3usize)
                    .map(|at| {
                        let mut fragment = SortedPartition::<TestRow>::new(0);
                        for row in 0..rows + 20 {
                            match (row + at + seed as usize) % 7 {
                                // a row over a piece's row, or past every one, of another size
                                0 | 3 => {
                                    fragment.insert(written(&format!("k{row:06}"), &"f".repeat((row + at) % 89)));
                                }
                                // a delete of a piece's row, or of a key no piece holds
                                1 => {
                                    fragment.tombstone(&format!("k{row:06}"));
                                }
                                // the row left as the pieces and the fragments before hold it
                                _ => (),
                            }
                        }
                        fragment
                    })
                    .collect::<Vec<_>>()
            };
            // folded together over the first piece, as a get's read of a chain folded it whole
            let mut later = pieces(state);
            assert!(later.len() > 2, "seed {seed}: {} records", later.len());
            let mut whole = later.remove(0);
            later.extend(fragments());
            whole.fold_fragments(later);
            // and joined a piece at a time, each fragment folded over the copy after, every walk to count them counted
            let pieces = pieces(state);
            let first = pieces[0].rows.len() as u64;
            super::RECOUNTED_ROWS.with(|counted| counted.set(0));
            let mut joined = None;
            for piece in pieces {
                joined = Some(SortedPartition::append_piece(joined, piece));
            }
            let mut counted = joined.expect("records");
            for fragment in fragments() {
                counted.fold_counted(fragment);
            }
            let walked = super::RECOUNTED_ROWS.with(std::cell::Cell::get);
            // the same rows, tombstones and size, and the size a recount finds
            assert_eq!(entries(&counted), entries(&whole), "seed {seed}: the folded rows");
            assert_eq!(counted.tombstones, whole.tombstones, "seed {seed}: the folded tombstones");
            assert_eq!(counted.size, whole.size, "seed {seed}: the size folded at once");
            assert_eq!(counted.size, counted.recounted(), "seed {seed}: the size a recount finds");
            // and only the first piece walked for it
            assert_eq!(walked, first, "seed {seed}: folding walked {walked} rows");
        }
    }

    #[test]
    /// A partition cut into records holds every row once, in sort order, each record at least one
    /// row and past its target only by its last row, and its records join back into it (F133)
    fn a_partition_is_cut_into_records_that_join_back() {
        for seed in 1..60u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let partition = made_up_partition(&mut state, 50 + (seed as usize % 7) * 40);
            let before = live(&partition);
            let target = 16 << 10;
            let pieces = partition.split_records(target);
            // every record holds a row, and only its last row takes it past its target
            for piece in &pieces {
                assert!(!piece.rows.is_empty(), "seed {seed}: an empty record");
                let without_last: usize = piece
                    .rows
                    .iter()
                    .rev()
                    .skip(1)
                    .map(|(sort, row)| SortedPartition::<TestRow>::entry_bytes(sort, row))
                    .sum();
                assert!(without_last < target, "seed {seed}: a record ran past its target");
                assert_eq!(piece.size, piece.recounted(), "seed {seed}: a record miscounted");
            }
            // and every row is in exactly one, in order
            let cut: Vec<(String, String)> = pieces.iter().flat_map(live).collect();
            assert_eq!(cut, before, "seed {seed}: the records do not hold the partition's rows");
            // joined, they are the partition again, counted as one
            let joined = SortedPartition::join(pieces).expect("records");
            assert_eq!(live(&joined), before);
            assert_eq!(joined.size, joined.recounted());
        }
        // a partition of one row, or none, is itself alone
        let one = partition_of(&["a"]);
        assert_eq!(one.split_records(1).len(), 1);
        assert_eq!(SortedPartition::<TestRow>::new(0).split_records(1).len(), 1);
        // and halving splits at the middle row, a partition of one row keeping it
        let (low, high) = partition_of(&["a", "b", "c", "d", "e"]).halve();
        assert_eq!(live(&low).len() + live(&high).len(), 5);
        assert_eq!(live(&low).len(), 2);
        let (low, high) = partition_of(&["a"]).halve();
        assert_eq!((live(&low).len(), live(&high).len()), (1, 0));
    }

    #[test]
    /// A batch split by the pieces its writes land in and applied piece by piece leaves the rows it leaves
    /// applied to the whole partition, and every piece's rows still lie between its first key and the next
    /// piece's: inserts before every piece, between pieces and past the last, deletes that empty a piece,
    /// updates of rows there and not, and conditions that hold and are refused
    /// ([O167](../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    fn a_batch_applied_piece_by_piece_leaves_what_it_leaves_whole() {
        for seed in 1..120u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut next = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            // a partition of rows at every other key, cut into pieces of a few rows each
            let rows = 20 + (next() % 120) as usize;
            let of_rows = || {
                let mut partition = SortedPartition::<TestRow>::new(0);
                for row in 0..rows {
                    partition.insert(written(&format!("k{:04}", row * 2), "old"));
                }
                partition
            };
            let partition = of_rows();
            let pieces = of_rows().split_records(1 + (next() % 4096) as usize);
            let firsts: Vec<String> = pieces
                .iter()
                .skip(1)
                .map(|piece| piece.rows.keys().next().expect("a piece holds a row").clone())
                .collect();
            // a batch at keys before every row, between rows, on rows and past the last
            let batch: Vec<SortedIntents<TestRow>> = (0..1 + next() % 40)
                .map(|at| {
                    let key = match next() % 4 {
                        0 => format!("a{at}"),
                        1 => format!("k{:04}", next() % (rows as u64 * 2)),
                        2 => format!("k{:04}", (next() % rows as u64) * 2),
                        _ => format!("z{at}"),
                    };
                    let write = SortedWrite::Update(update_for(&key));
                    match next() % 6 {
                        0 => SortedIntents::insert(written(&key, &format!("new{at}"))),
                        1 => SortedIntents::delete(0, key),
                        2 => SortedIntents::update(update_for(&key)),
                        3 => SortedIntents::Conditional(SortedConditionalIntent::of(SortedConditional { condition: WriteCondition::Absent, write: SortedWrite::Insert { key: 0, row: written(&key, "absent") } })),
                        4 => SortedIntents::Conditional(SortedConditionalIntent::of(SortedConditional { condition: WriteCondition::Matches("old".to_owned()), write })),
                        _ => SortedIntents::Conditional(SortedConditionalIntent::of(SortedConditional { condition: WriteCondition::Matches("old".to_owned()), write: SortedWrite::Delete { partition_key: 0, sort_key: key, names: fixture_names(&[0]) } })),
                    }
                })
                .collect();
            // the oracle: the batch applied to the whole partition
            let mut whole = HashMap::from([(0u64, partition)]);
            let mut stats = RecoveryStats::default();
            SortedPartition::<TestRow>::apply_intents(&mut whole, 0, clone_batch(&batch), &mut stats);
            let expected = whole.get(&0).map(live).unwrap_or_default();
            // the batch split by the last piece whose first key is at or before each write's
            let mut batches: Vec<Vec<SortedIntents<TestRow>>> = pieces.iter().map(|_| Vec::new()).collect();
            for intent in batch {
                let place = <SortedPartition<TestRow> as IntentReadSupport<TestRow>>::place_of(&intent).expect("a place");
                batches[firsts.partition_point(|first| *first <= place)].push(intent);
            }
            // each piece applied alone, an emptied one dropped
            let mut stats = RecoveryStats::default();
            let mut left = Vec::new();
            for (at, (piece, batch)) in pieces.into_iter().zip(batches).enumerate() {
                let Some(piece) = piece.apply_alone(0, batch, &mut stats) else {
                    continue;
                };
                // its rows still between its first key and the next piece's
                let low = at.checked_sub(1).map(|before| firsts[before].as_str());
                let high = firsts.get(at).map(String::as_str);
                assert!(
                    piece.rows.keys().all(|key| low.is_none_or(|low| key.as_str() >= low) && high.is_none_or(|high| key.as_str() < high)),
                    "seed {seed}: piece {at} holds a row outside its range"
                );
                left.push(piece);
            }
            let joined = SortedPartition::join(left).map(|joined| live(&joined)).unwrap_or_default();
            assert_eq!(joined, expected, "seed {seed}: the pieces hold other rows than the whole does");
        }
    }

    #[test]
    /// A record's first sort key read from its archive alone, and a partition cut at sort keys, agree with
    /// its rows: every row in exactly one part, each part's rows from its key up to the next (O167)
    fn a_records_first_key_and_a_cut_at_keys_agree_with_its_rows() {
        let partition = partition_of(&["b", "d", "f", "h", "j"]);
        let bytes = RkyvSupport::serialize(&partition).expect("archived");
        let first = <SortedPartition<TestRow> as IntentReadSupport<TestRow>>::first_place(&bytes).expect("validated");
        assert_eq!(first.as_deref(), Some("b"));
        let empty = RkyvSupport::serialize(&SortedPartition::<TestRow>::new(0)).expect("archived");
        assert_eq!(<SortedPartition<TestRow> as IntentReadSupport<TestRow>>::first_place(&empty).expect("validated"), None);
        // cut at keys present, absent, before every row and past the last
        let cuts = ["a".to_owned(), "d".to_owned(), "e".to_owned(), "z".to_owned()];
        let parts = partition.split_at_keys(&cuts);
        let keys: Vec<Vec<String>> = parts.iter().map(|part| part.rows.keys().cloned().collect()).collect();
        assert_eq!(keys, vec![vec![], vec!["b".to_owned()], vec!["d".to_owned()], vec!["f".to_owned(), "h".to_owned(), "j".to_owned()], vec![]]);
        assert!(parts.iter().all(|part| part.size == part.recounted()));
    }

    #[test]
    /// A record the loader checked as a partition type is an archive of that type alone, the same one
    /// `new` validates; one checked as another type, or one that did not validate, is refused (O165)
    fn a_checked_record_becomes_an_archive_only_of_its_own_type() {
        // a partition archived as a merge writes it, checked as its own type
        let raw = <SortedPartition<TestRow> as RkyvSupport>::serialize(&partition_of(&["a", "b", "c"])).unwrap();
        let checked = CheckedRecord::check::<SortedPartition<TestRow>>(raw.clone());
        assert!(checked.is_valid());
        assert_eq!(checked.as_bytes(), raw.as_slice());
        // made an archive of that type, it reads as one `new` validated
        let archive = ValidatedArchive::<SortedPartition<TestRow>, _>::from_checked(checked.clone()).expect("an archive");
        let validated = ValidatedArchive::<SortedPartition<TestRow>, _>::new(raw.clone()).unwrap();
        assert_eq!(archive.as_bytes(), validated.as_bytes());
        assert_eq!(archive.root_pos, validated.root_pos);
        let read = <SortedPartition<TestRow> as RkyvSupport>::deserialize(archive.archived()).unwrap();
        assert_eq!(live(&read), live(&partition_of(&["a", "b", "c"])));
        // checked as one type, it is no archive of another
        let refused = ValidatedArchive::<String, _>::from_checked(checked).expect_err("another type's archive");
        assert!(refused.to_string().contains("another type"), "{refused}");
        // and bytes whose root points nowhere did not validate, which the archive refuses with why
        let mut broken = AlignedVec::new();
        broken.extend_from_slice(&raw);
        let at = broken.len() - 8;
        broken[at..].fill(0xff);
        let checked = CheckedRecord::check::<SortedPartition<TestRow>>(broken);
        assert!(!checked.is_valid());
        assert!(ValidatedArchive::<SortedPartition<TestRow>, _>::from_checked(checked).is_err());
    }

    #[test]
    /// A held archive made a checked record again is a handle to its very bytes, kept as its own type's validation,
    /// so the loader can hand it back to be made the same archive with nothing validated again, and it is still no
    /// archive of another type (O227)
    fn a_held_archive_checked_again_is_the_same_archive() {
        // a partition held where it lies, as a get's read leaves one
        let raw = <SortedPartition<TestRow> as RkyvSupport>::serialize(&partition_of(&["a", "b", "c"])).unwrap();
        let held =
            ValidatedArchive::<SortedPartition<TestRow>, bytes::Bytes>::new(bytes::Bytes::from_owner(raw.clone())).unwrap();
        // checked again, it is valid over the very same bytes
        let checked = held.checked_again();
        assert!(checked.is_valid());
        assert_eq!(checked.as_bytes().as_ptr(), held.as_bytes().as_ptr(), "a handle to the same bytes, not a copy");
        // made an archive again, it reads as the held one
        let again = ValidatedArchive::<SortedPartition<TestRow>, _>::from_checked(checked.clone()).expect("an archive");
        assert_eq!(again.root_pos, held.root_pos);
        let read = <SortedPartition<TestRow> as RkyvSupport>::deserialize(again.archived()).unwrap();
        assert_eq!(live(&read), live(&partition_of(&["a", "b", "c"])));
        // and it is still no archive of another type
        let refused = ValidatedArchive::<String, _>::from_checked(checked).expect_err("another type's archive");
        assert!(refused.to_string().contains("another type"), "{refused}");
    }

    #[test]
    /// The records a snapshot carries under one key are taken as a sorted partition's base and pieces
    /// only as a merge's cut makes them, each holding a row and every row past the record before's,
    /// and an unsorted partition is never more than its one record (O166)
    fn a_partitions_pieces_are_judged_by_their_order() {
        use crate::server::tables::storage::fs::MAX_BASE_RECORDS;
        /// Judge records as a sorted partition's, each validated first
        fn judge(records: &[AlignedVec]) -> Result<(), crate::server::ServerError> {
            let archived: Vec<_> = records
                .iter()
                .map(|record| SortedPartition::<TestRow>::access(record).expect("a record validates"))
                .collect();
            SortedPartition::<TestRow>::check_pieces(7, &archived)
        }
        // a merge's own cut holds, and so does a whole record
        let mut state = 3u64;
        let partition = made_up_partition(&mut state, 400);
        let records = IntentReadSupport::into_records(partition, 64 << 10, MAX_BASE_RECORDS).expect("archived");
        assert!(records.len() > 2, "{} records", records.len());
        judge(&records).expect("a merge's cut is a partition's pieces");
        judge(&records[..1]).expect("one record is a whole partition");
        // two records swapped, a record repeated so its rows overlap, and an empty one are refused
        let mut swapped = records.clone();
        swapped.swap(0, 1);
        assert!(judge(&swapped).is_err(), "pieces out of order were taken");
        let mut repeated = records.clone();
        repeated.insert(1, records[0].clone());
        assert!(judge(&repeated).is_err(), "a repeated piece was taken");
        let mut emptied = records.clone();
        emptied.push(RkyvSupport::serialize(&SortedPartition::<TestRow>::new(7)).expect("archives"));
        assert!(judge(&emptied).is_err(), "an empty piece was taken");
        // an unsorted partition is its one record
        let row = RkyvSupport::serialize(&UnsortedPartition::new(7, TestRow::new("z"))).expect("archives");
        let one = UnsortedPartition::<TestRow>::access(&row).expect("validates");
        UnsortedPartition::<TestRow>::check_pieces(7, &[one]).expect("a row is a whole partition");
        assert!(UnsortedPartition::<TestRow>::check_pieces(7, &[one, one]).is_err(), "an unsorted partition was taken in pieces");
    }

    #[test]
    /// A merge archives a partition under the bound as the one record it always was, and one past
    /// it as records of at most the bound, a row past it alone, never more than its map allows: a
    /// slot's count a cell each before its pieces may be packed, what a page names once they may
    /// (F133, O164)
    fn a_partition_is_archived_in_bounded_records() {
        use crate::server::tables::storage::fs::{MAX_BASE_RECORDS, UNPACKED_BASE_RECORDS};
        // under the bound: one record, the bytes a whole archive is
        let small = partition_of(&["a", "b", "c"]);
        let whole = RkyvSupport::serialize(&small).unwrap();
        let records = IntentReadSupport::into_records(small, 1 << 20, MAX_BASE_RECORDS).expect("archived");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].as_slice(), whole.as_slice());
        // past it: records of at most the bound that read back as the partition
        for seed in 1..20u64 {
            let mut state = seed.wrapping_mul(0xd1b5_4a32_d192_ed03);
            let partition = made_up_partition(&mut state, 400);
            let before = live(&partition);
            let bound = 64 << 10;
            let records = IntentReadSupport::into_records(partition, bound, MAX_BASE_RECORDS).expect("archived");
            assert!(records.len() > 1, "seed {seed}: a large partition was one record");
            assert!(records.len() <= MAX_BASE_RECORDS);
            let pieces: Vec<SortedPartition<TestRow>> = records
                .iter()
                .map(|record| {
                    let piece = SortedPartition::<TestRow>::decode(record).expect("a record reads");
                    assert!(
                        record.len() <= bound || piece.rows.len() == 1,
                        "seed {seed}: a record of {} bytes passed its bound",
                        record.len()
                    );
                    piece
                })
                .collect();
            let joined = SortedPartition::join(pieces).expect("records");
            assert_eq!(live(&joined), before, "seed {seed}: the records lost rows");
        }
        // a row past the bound is a record of its own
        let mut wide = SortedPartition::<TestRow>::new(0);
        wide.insert(written("a", "small"));
        wide.insert(written("b", &"y".repeat(200_000)));
        wide.insert(written("c", "small"));
        let records = IntentReadSupport::into_records(wide, 64 << 10, MAX_BASE_RECORDS).expect("archived");
        let sizes: Vec<usize> = records
            .iter()
            .map(|record| SortedPartition::<TestRow>::decode(record).unwrap().rows.len())
            .collect();
        assert!(sizes.contains(&1));
        assert_eq!(sizes.iter().sum::<usize>(), 3);
        // a partition too large for the records it may be written in at the bound fills that count,
        // and no more: a slot's count a cell each before its pieces may be packed, and what a page
        // names once they may
        for most in [UNPACKED_BASE_RECORDS, MAX_BASE_RECORDS] {
            let mut state = 7u64;
            let huge = made_up_partition(&mut state, 3000);
            let records = IntentReadSupport::into_records(huge, 1, most).expect("archived");
            assert!(records.len() <= most, "{} records past {most}", records.len());
            assert!(records.len() > most / 2, "{} records of {most}", records.len());
        }
        // and a partition that 128 records hold only past the bound is held within it in more
        let large = |seed: u64| {
            let mut state = seed;
            made_up_partition(&mut state, 3000)
        };
        let bound = super::PartitionSupport::size(&large(11)).div_ceil(300);
        let unpacked = IntentReadSupport::into_records(large(11), bound, UNPACKED_BASE_RECORDS).expect("archived");
        assert!(unpacked.iter().any(|record| record.len() > bound), "128 records hold it past its bound");
        let packed = IntentReadSupport::into_records(large(11), bound, MAX_BASE_RECORDS).expect("archived");
        assert!(packed.len() > UNPACKED_BASE_RECORDS, "{} records", packed.len());
        let past: Vec<usize> = packed.iter().map(|record| record.len()).filter(|len| *len > bound).collect();
        assert!(past.is_empty(), "records past the bound of {bound}: {past:?}");
    }

    /// Hold a partition the way a large one is held after it is read back: each of its records'
    /// archives, cut at a target of their own
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - The sort keys to build rows for
    /// * `target` - About how many bytes each record holds
    fn accessible_in_pieces(
        sort_keys: &[&str],
        target: usize,
    ) -> MaybeLoaded<SortedPartition<TestRow>, AlignedVec> {
        // each record archived as a merge writes it, and validated as a load does
        let pieces = partition_of(sort_keys)
            .split_records(target)
            .iter()
            .map(|piece| {
                ValidatedArchive::new(<SortedPartition<TestRow> as RkyvSupport>::serialize(piece).unwrap()).unwrap()
            })
            .collect();
        MaybeLoaded::Accessible(ValidatedPieces::from_pieces(pieces).expect("records"))
    }

    #[test]
    /// A sorted partition held in place takes no more of a table's map than one archive does, so the
    /// few partitions in pieces widen no other's entry (F133)
    ///
    /// The holder is one archive inline and a tag; the table's entry folds that tag into its own, so
    /// a sorted entry is the size an unsorted one is, which holds its one archive alone.
    fn a_partition_held_in_pieces_widens_no_entry() {
        use glommio::io::ReadResult;
        // the holder is its one archive and a tag at most
        assert!(
            std::mem::size_of::<ValidatedPieces<SortedPartition<TestRow>, ReadResult>>()
                <= std::mem::size_of::<ValidatedArchive<SortedPartition<TestRow>, ReadResult>>() + 8
        );
        // and the table's entry holds no more than an unsorted one does
        assert_eq!(
            std::mem::size_of::<MaybeLoaded<SortedPartition<TestRow>>>(),
            std::mem::size_of::<MaybeLoaded<UnsortedPartition<TestRow>>>(),
        );
    }

    #[test]
    /// A partition held in pieces answers every selection the way a resident one does, its rows
    /// read in place a record after another, and counts every record's bytes (F133)
    fn a_partition_in_pieces_and_a_loaded_one_agree() {
        let keys: Vec<String> = (0..200).map(|key| format!("k{key:03}")).collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let pieces = accessible_in_pieces(&keys, 1 << 10);
        let loaded = resident(&keys);
        // held as many records, which together are its size
        let MaybeLoaded::Accessible(held) = &pieces else {
            panic!("a partition in pieces is held in place");
        };
        assert!(held.pieces().len() > 4, "the partition was cut into a few records");
        let bytes: usize = held.pieces().iter().map(ValidatedArchive::len).sum();
        assert_eq!(pieces.size(), bytes);
        // every way a get can select rows, run against both, records spanned and not
        let gets = [
            get_with_limit(None),
            get_with_limit(Some(3)),
            get_with_limit(Some(150)),
            get_with_sort_keys(&["k199", "k000", "k100", "k050"], None),
            get_with_sort_keys(&["z"], None),
            get_with_sort_keys(&["k010", "k190"], Some(1)),
            get_with_range(range_of(Bound::Included("k020"), Bound::Excluded("k180")), None),
            get_with_range(range_of(Bound::Excluded("k020"), Bound::Included("k021")), None),
            get_with_range(range_of(Bound::Unbounded, Bound::Unbounded), Some(77)),
            get_with_range(range_of(Bound::Included("k180"), Bound::Excluded("k020")), None),
        ];
        for get in &gets {
            assert_eq!(
                sort_keys_of(&archived_get(&pieces, get)),
                sort_keys_of(&archived_get(&loaded, get)),
            );
        }
        // and every way an exists can ask about them
        let checks = [
            exists_with_sort_keys(&["k150"]),
            exists_with_sort_keys(&["z"]),
            exists_with_range(range_of(Bound::Included("k120"), Bound::Excluded("k121"))),
            exists_with_range(range_of(Bound::Included("y"), Bound::Excluded("z"))),
        ];
        for check in &checks {
            let mut pieces_seek = None;
            let mut loaded_seek = None;
            assert_eq!(
                pieces.exists(check, &mut pieces_seek),
                loaded.exists(check, &mut loaded_seek),
            );
        }
    }
}
