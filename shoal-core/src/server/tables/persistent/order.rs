//! A declared order's index entries kept beside its table's rows as each write applies
//! ([F164](../../../../docs/src/features/order-index-at-apply.md))
//!
//! A table that declares an order keeps, on each shard, an order index of its live partitions by
//! their order encodings ([F162](../../../../docs/src/features/order-index-storage.md)). Every write
//! that makes, changes or removes a partition changes its entry in the same apply, on every copy, so
//! the index is never behind its rows: an insert puts its row's entry, a delete removes its row's, and
//! an update puts its row's again when its covered fields changed.
//!
//! An insert is judged first. Two keys whose identities are equal in one tablet would otherwise share a
//! partition silently, so an insert whose partition holds another key's live row is refused
//! `KeyCollision`. The judgment reads only what the copy holds, the same on every copy at the same
//! applied index: a resident partition's row; else the archive map's and the index's memory, which say
//! the key is new or already this key's nearly always; else the partition is read first.
//!
//! # Invariants
//!
//! **Nothing here allocates once a thread's buffers are warm**: every encoding is written into buffers
//! the thread keeps, and the index's delta pools its own nodes.
//!
//! **A judgment and its put share no await**: an insert judged on a cluster's apply is put before the
//! apply returns, and one judged before a standalone write's log is encoded again once the write is
//! logged, since another task may have used the buffers between.

use std::cell::{Cell, RefCell};

use tracing::{event, Level};

use crate::server::tables::partitions::{MaybeLoaded, StableBytes, UnsortedPartition};
use crate::server::tables::storage::fs::order_index::{OrderIndex, Probe};
use crate::shared::order::OrderEntryError;
use crate::shared::traits::ShoalUnsortedTable;

/// The buffers one thread's entries are encoded into
#[derive(Default)]
struct Scratch {
    /// The entry being written's encoding
    key: Vec<u8>,
    /// The entry being written's cover
    cover: Vec<u8>,
    /// The partition's entry as it stood before the write
    old_key: Vec<u8>,
    /// The partition's cover as it stood before the write
    old_cover: Vec<u8>,
}

thread_local! {
    /// The buffers this thread's entries are encoded into, kept from write to write
    static SCRATCH: RefCell<Scratch> = RefCell::new(Scratch::default());
}

thread_local! {
    /// The names one thread's judgments of an insert into a table that declares no order are written into: the
    /// inserted key's, and the key the partition's live rows are
    static NAMES: RefCell<(Vec<u8>, Vec<u8>)> = const { RefCell::new((Vec::new(), Vec::new())) };

    /// Writes of a table that declares no order this shard refused `KeyCollision`, which its report carries
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    static KEY_COLLISIONS: Cell<u64> = const { Cell::new(0) };
}

/// Run a closure with the two name buffers this thread keeps, each emptied first
///
/// A closure that asks again from inside itself is given buffers of its own.
///
/// # Arguments
///
/// * `work` - What to do with the inserted key's buffer and the held key's
pub(crate) fn with_names<T>(work: impl FnOnce(&mut Vec<u8>, &mut Vec<u8>) -> T) -> T {
    NAMES.with(|names| match names.try_borrow_mut() {
        // the kept buffers, emptied
        Ok(mut names) => {
            let (name, held) = &mut *names;
            name.clear();
            held.clear();
            work(name, held)
        }
        // asked again from inside itself, so buffers of its own
        Err(_) => work(&mut Vec::new(), &mut Vec::new()),
    })
}

/// What a judgment of an insert into a table that declares no order found
/// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NamedJudged {
    /// The partition holds no live row of another key: the insert goes on
    Put,
    /// The partition holds another key's live row: the insert is refused
    Collision,
    /// The partition may hold another key's row on disk, which only a read of it can say
    NeedsLoad,
}

/// Judge an insert of a key into a table that declares no order against what its copy holds of the partition
///
/// Reads only what the copy holds, the same on every copy at the same applied index: the key the partition's
/// resident live rows are, else the archive map's memory, else the partition is read first.
///
/// # Arguments
///
/// * `name` - The inserted row's key's name
/// * `held` - The name of the key the partition's live rows are, where it holds one as it is held
/// * `whole` - Whether what the copy holds of the partition is all of it: false where it is not resident, or is
///   only new rows over an archive not yet read
/// * `may_hold_archived` - Whether the archive map may hold the partition, from its memory alone
/// * `skip_disk` - Whether a read of the partition was tried already and found nothing
pub(crate) fn judge_named_insert(
    name: &[u8],
    held: Option<&[u8]>,
    whole: bool,
    may_hold_archived: bool,
    skip_disk: bool,
) -> NamedJudged {
    match held {
        // a live row of another key holds the partition
        Some(held) if held != name => NamedJudged::Collision,
        // a live row of this key does
        Some(_) => NamedJudged::Put,
        // no live row in all of the partition, none the archive map may hold, or none a read found
        None if whole || !may_hold_archived || skip_disk => NamedJudged::Put,
        // another key's row may be on disk
        None => NamedJudged::NeedsLoad,
    }
}

/// Count a write of a table that declares no order refused `KeyCollision` on this shard, and say so at every
/// power of two, so a writer retrying it does not flood the log
///
/// # Arguments
///
/// * `table` - The table the write was to
/// * `id` - The partition's identity
pub(crate) fn note_key_collision(table: impl std::fmt::Display, id: u64) {
    // one more on this shard
    let count = KEY_COLLISIONS.with(|count| {
        count.set(count.get() + 1);
        count.get()
    });
    // the first, and every power of two after it
    if count.is_power_of_two() {
        event!(
            Level::WARN,
            table = %table,
            partition = id,
            refused = count,
            "a write of a key whose identity another key's partition has was refused KeyCollision"
        );
    }
}

/// The writes of a table that declares no order this shard has refused `KeyCollision`
pub(crate) fn key_collisions() -> u64 {
    KEY_COLLISIONS.with(Cell::get)
}

/// What a judgment of an insert into a declared table found
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InsertJudged {
    /// The insert goes on, and its entry is put
    Put,
    /// The insert goes on, and its partition's entry is already what it would put
    Unchanged,
    /// Another key's live partition has this key's identity in its tablet: the insert is refused
    Collision,
    /// The row's encoding or cover passes its bound: the insert is refused
    TooLong(OrderEntryError),
    /// The partition may hold another key's row on disk, which only a read of it can say
    NeedsLoad,
}

/// Judge an insert of a row into a declared table against what its copy holds, its entry left in the
/// thread's buffers for [`put_judged`]
///
/// # Arguments
///
/// * `order` - The table's index on this shard
/// * `row` - The row inserted
/// * `id` - Its partition's identity
/// * `resident` - Its partition, if resident
/// * `may_hold_archived` - Whether the archive map may hold the partition, from its memory alone
/// * `skip_disk` - Whether a read of the partition was tried already and found nothing
pub(crate) fn judge_insert<R, B>(
    order: &OrderIndex,
    row: &R,
    id: u64,
    resident: Option<&MaybeLoaded<UnsortedPartition<R>, B>>,
    may_hold_archived: bool,
    skip_disk: bool,
) -> InsertJudged
where
    R: ShoalUnsortedTable,
    B: StableBytes,
    for<'a> <R as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    <R as rkyv::Archive>::Archived: rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        let Scratch {
            key,
            cover,
            old_key,
            old_cover,
        } = &mut *scratch;
        // the row's own entry, refused by name past its bounds
        match row.order_entry(id, key, cover) {
            Ok(true) => (),
            // a table that declares no order keeps no entry, and is never judged
            Ok(false) => return InsertJudged::Unchanged,
            Err(error) => return InsertJudged::TooLong(error),
        }
        match resident {
            // a resident partition says itself whose it is: a live row of another key is a collision
            Some(partition) => match partition.order_entry(old_key, old_cover) {
                Ok(true) if old_key != key => InsertJudged::Collision,
                // a live row of this key, whatever its cover, or a tombstone: the entry is put, so a copy
                // whose index fell behind its rows is mended by its next write (Resolved #436)
                Ok(_) => InsertJudged::Put,
                // a stored row past its bound was never kept, so this key's entry is put over it
                Err(_) => InsertJudged::Put,
            },
            // a partition the archive map rules out is held nowhere: this key is new
            None if !may_hold_archived => InsertJudged::Put,
            // a read tried already found nothing there
            None if skip_disk => InsertJudged::Put,
            // the index's memory may say the partition is already this key's
            None => match order.probe(key) {
                Probe::Live(found) if found == id => InsertJudged::Put,
                // anything else may be another key's row on disk, which only a read can say
                _ => InsertJudged::NeedsLoad,
            },
        }
    })
}

/// Put the entry the last judgment of an insert on this thread wrote, at its write's generation
///
/// # Arguments
///
/// * `order` - The table's index on this shard
/// * `id` - The partition's identity
/// * `generation` - The generation its write lies in
pub(crate) fn put_judged(order: &OrderIndex, id: u64, generation: u64) {
    SCRATCH.with(|scratch| {
        let scratch = scratch.borrow();
        // within the bounds the judgment held it to, so a refusal here is a bug worth a warning
        if let Err(error) = order.put(&scratch.key, id, &scratch.cover, generation) {
            event!(Level::WARN, msg = "an order index entry the judgment admitted was refused", ?error);
        }
    });
}

/// Put a row's entry over whatever entry its partition holds now, removing that one if it is another
/// key's, so the index names exactly the row the partition ends with
///
/// What a replay of a log puts, since the log's earlier writes may have replaced the partition and the
/// last write is the one the partition keeps; and what a standalone write judged before its log's await
/// puts once it lands, over the partition it judged, since it holds its table through that await
/// ([Resolved #482](../../../../docs/src/appendix/resolved/updates-judged-in-turn.md)).
///
/// # Arguments
///
/// * `order` - The table's index on this shard
/// * `row` - The row the partition is about to hold
/// * `id` - Its partition's identity
/// * `resident` - The partition as it stands before the row replaces it
/// * `generation` - The generation the write lies in
pub(crate) fn put_row_over<R, B>(
    order: &OrderIndex,
    row: &R,
    id: u64,
    resident: Option<&MaybeLoaded<UnsortedPartition<R>, B>>,
    generation: u64,
) where
    R: ShoalUnsortedTable,
    B: StableBytes,
    for<'a> <R as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    <R as rkyv::Archive>::Archived: rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        let Scratch {
            key,
            cover,
            old_key,
            old_cover,
        } = &mut *scratch;
        // the row's entry, which a logged write always has within its bounds
        match row.order_entry(id, key, cover) {
            Ok(true) => (),
            Ok(false) => return,
            Err(error) => {
                event!(Level::WARN, msg = "a logged row's order entry passes its bound", ?error);
                return;
            }
        }
        // another key's entry the partition held goes with the row it replaces
        if let Some(partition) = resident {
            if let Ok(true) = partition.order_entry(old_key, old_cover) {
                if old_key != key {
                    if let Err(error) = order.remove(old_key, generation) {
                        event!(Level::WARN, msg = "an order index removal was refused", ?error);
                    }
                }
            }
        }
        if let Err(error) = order.put(key, id, cover, generation) {
            event!(Level::WARN, msg = "an order index entry was refused", ?error);
        }
    });
}

/// Remove a partition's entry at its delete's generation, read from the row it held
///
/// # Arguments
///
/// * `order` - The table's index on this shard
/// * `partition` - The partition, as it stood before its delete
/// * `generation` - The generation the delete lies in
pub(crate) fn remove_partition<R, B>(order: &OrderIndex, partition: &MaybeLoaded<UnsortedPartition<R>, B>, generation: u64)
where
    R: ShoalUnsortedTable,
    B: StableBytes,
    for<'a> <R as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    <R as rkyv::Archive>::Archived: rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        let Scratch { old_key, old_cover, .. } = &mut *scratch;
        // the live row's entry removed; a tombstone has none
        if let Ok(true) = partition.order_entry(old_key, old_cover) {
            if let Err(error) = order.remove(old_key, generation) {
                event!(Level::WARN, msg = "an order index removal was refused", ?error);
            }
        }
    });
}

/// What a judgment of an update of a declared table's row found
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpdateJudged {
    /// The update leaves the row's entry as it stands, or the row has none
    Unchanged,
    /// The update moves the row's covered fields, whose new entry is put once it applies
    Put,
    /// The update would carry the row's covered fields past their bound: the update is refused
    TooLong(OrderEntryError),
}

/// Judge an update of a resident partition of a declared table before it is applied, the entry it
/// leaves in the thread's buffers for [`put_judged`]
///
/// # Arguments
///
/// * `partition` - The partition, as it stands before the update
/// * `update` - The update's values
pub(crate) fn judge_update<R, B>(
    partition: &MaybeLoaded<UnsortedPartition<R>, B>,
    update: &<R as crate::shared::traits::ShoalTableSupport>::UpdateData,
) -> UpdateJudged
where
    R: ShoalUnsortedTable,
    B: StableBytes,
    for<'a> <R as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    <R as rkyv::Archive>::Archived: rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        let Scratch {
            key,
            cover,
            old_key,
            old_cover,
        } = &mut *scratch;
        // the entry as it stands; a row with none, or a tombstone, is left to the update
        if !matches!(partition.order_entry(old_key, old_cover), Ok(true)) {
            return UpdateJudged::Unchanged;
        }
        // the cover the update would leave, read where the row lies
        let updated = match partition {
            MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                crate::server::tables::partitions::MaybeRow::Row(row) => row.order_cover_updated(update, cover),
                crate::server::tables::partitions::MaybeRow::Tombstone => Ok(false),
            },
            MaybeLoaded::Accessible(read) => match &read.archived().row {
                crate::server::tables::partitions::ArchivedMaybeRow::Row(row) => {
                    R::order_cover_updated_archived(row, update, cover)
                }
                crate::server::tables::partitions::ArchivedMaybeRow::Tombstone => Ok(false),
            },
        };
        match updated {
            Err(error) => UpdateJudged::TooLong(error),
            Ok(false) => UpdateJudged::Unchanged,
            // the encoding is the key's, which an update cannot change, put again with its cover whether it
            // moved or not, so a copy whose index fell behind its rows is mended (Resolved #436)
            Ok(true) => {
                key.clear();
                key.extend_from_slice(old_key);
                UpdateJudged::Put
            }
        }
    })
}

/// Put a partition's entry as it stands, encoded from its row, at its write's generation
///
/// # Arguments
///
/// * `order` - The table's index on this shard
/// * `partition` - The partition
/// * `id` - Its identity
/// * `generation` - The generation its write lies in
pub(crate) fn put_partition<R, B>(order: &OrderIndex, partition: &MaybeLoaded<UnsortedPartition<R>, B>, id: u64, generation: u64)
where
    R: ShoalUnsortedTable,
    B: StableBytes,
    for<'a> <R as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    <R as rkyv::Archive>::Archived: rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        let Scratch { key, cover, .. } = &mut *scratch;
        match partition.order_entry(key, cover) {
            Ok(true) => {
                if let Err(error) = order.put(key, id, cover, generation) {
                    event!(Level::WARN, msg = "an order index entry was refused", ?error);
                }
            }
            Ok(false) => (),
            Err(error) => event!(Level::WARN, msg = "a logged row's order entry passes its bound", ?error),
        }
    });
}
