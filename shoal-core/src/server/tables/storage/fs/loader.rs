//! Loads partitions from archives on a filesystem

use std::sync::Arc;
use std::time::Duration;

use futures::select;
use futures::stream::{FuturesUnordered, StreamExt};
use glommio::io::ReadResult;
use glommio::{Task, TaskQueueHandle};
use kanal::{AsyncReceiver, AsyncSender};
use tracing::{event, instrument, Level, Span};

use crate::server::database::ShoalDatabase;
use crate::server::messages::{LoadedPartition, LoadedPartitionKinds, ServerMsg};
use crate::server::tables::partitions::{CheckRefused, CheckedRecord, DecodedPieces, PartitionRead};
use crate::server::{ServerError, ShoalError};
use crate::server::shard::inbox::LoadLevel;
use crate::shared::protocol::error::ErrorCode;
use crate::shared::responses::ResponseError;
use crate::storage::fs::{ArchiveMap, CheckFn, FragmentFoldFn, Loadable};
use crate::storage::{FilteredFullArchiveMap, LoaderMsg};

/// How many times a partition read is attempted before it is given up on
///
/// Only a [`LoadFailure::Retryable`] failure is ever attempted more than once, and the queries
/// waiting on the partition are stalled for the whole of it, so this is deliberately small. It
/// exists to ride out a momentary shortage of file descriptors, not to wait out a broken disk.
const MAX_LOAD_ATTEMPTS: u8 = 3;

/// How long to wait between attempts at a partition read
const LOAD_RETRY_BACKOFF: Duration = Duration::from_millis(2);

/// How long the loader sleeps between two pieces of a get's partition it checks, which is what has
/// the executor poll its reactor between them (O165): any sleep does, so the shortest
const PIECE_PAUSE: Duration = Duration::from_micros(1);

/// What a failed partition read means for the queries waiting on it
///
/// The classes differ in whether reading again could ever produce a different answer. That is
/// the only question the loader can settle on its own, and it is the one that decides whether a
/// retry is worth the delay it costs every other query behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LoadFailure {
    /// This partition is in no archive, so there is nothing to read
    ///
    /// This is the time-of-check-to-time-of-use race that [`super::FileSystem::load_partition`]
    /// deliberately allows: the compactor pruned the entry between that check and this read.
    /// It is not an error - the partition really is gone, and a query replayed against it
    /// answers correctly by finding nothing.
    Absent,
    /// The read failed for a reason that might not hold next time
    ///
    /// A shortage of file descriptors is the realistic one: every archive a map has read stays open
    /// until a pass removes it, so an open of an archive not yet cached can meet it. A read in flight
    /// shares the cached archive's file rather than holding one of its own
    /// ([F120](../../../../../../docs/src/features/one-operation-a-record-read.md)).
    Retryable,
    /// The read failed for a reason that will hold no matter how often it is tried
    Fatal,
}

/// Decide what a partition read failure means for the queries waiting on it
///
/// Kept free of the database generic so it can be tested without standing up a schema.
///
/// # Arguments
///
/// * `error` - The error a partition read failed with
pub(super) fn classify(error: &ServerError) -> LoadFailure {
    // decide by whether reading again could ever answer differently
    match error {
        // the compactor pruned this partition out from under the read, so there is nothing
        // left to read and never will be
        ServerError::Shoal(ShoalError::PartitionNotFound { .. }) => LoadFailure::Absent,
        // an archive that is not on disk will not be on disk on the next attempt either, and
        // this is not `Absent` - the map still points a partition at that archive, so unlike
        // a pruned partition a replay would park on the same failure rather than answer. The
        // read looked the partition up again before it said so, so a partition an archive pass
        // only moved or pruned under it never reaches here
        // ([Resolved #343](../../../../../../docs/src/appendix/resolved/moved-partition-read-again.md))
        //
        // this reaches the same class the catch all below would give it, and is spelled out
        // because falling into the `IO` arm above instead would stall every query parked
        // behind this read for three attempts to arrive at the same answer
        ServerError::Shoal(ShoalError::ArchiveMissing { .. }) => LoadFailure::Fatal,
        // a record that does not hash to its checksum is the same bytes on the next attempt,
        // and the queries parked behind it have to hear that the copy is bad rather than wait
        ServerError::Shoal(ShoalError::CorruptArchive { .. }) => LoadFailure::Fatal,
        // an archive that could not be opened may open next time, since the realistic cause
        // is a shortage of file descriptors that other reads will give back
        ServerError::IO(_) | ServerError::GlommioIO { .. } => LoadFailure::Retryable,
        // everything else is structural - a table missing from the archive map was built
        // missing and stays missing, and a task queue that will not accept work is gone for
        // good - so retrying only spins
        _ => LoadFailure::Fatal,
    }
}

/// Say what a failed partition read should tell the queries it releases, if anything
///
/// A pruned partition tells them nothing. The partition really is gone, and a query replayed
/// against it answers correctly by finding no rows — reporting that as a failure would turn every
/// ordinary delete into an error. Every other class is a failure the client has to hear about,
/// because the alternative is an empty answer that looks exactly like a complete one.
///
/// What the client is told is deliberately thinner than what is logged. The message names the
/// table and the partition and not the path or the errno: with no authentication yet, the
/// server's filesystem layout is not something to hand to whoever opened a socket. The rich
/// context stays in the `ERROR` event the caller emits.
///
/// # Arguments
///
/// * `error` - The error a partition read failed with
/// * `table` - The name of the table that read was for
/// * `partition_id` - The partition that could not be read
pub(super) fn client_error<T: std::fmt::Display>(
    error: &ServerError,
    table: &T,
    partition_id: u64,
) -> Option<ResponseError> {
    // a partition that was pruned is not a failure, so there is nothing to say about it
    if classify(error) == LoadFailure::Absent {
        return None;
    }
    // say which class of failure this was, in terms a client can act on
    let code = match error {
        ServerError::Shoal(ShoalError::ArchiveMissing { .. }) => ErrorCode::ArchiveMissing,
        ServerError::Shoal(ShoalError::CorruptArchive { .. }) => ErrorCode::CorruptArchive,
        ServerError::IO(_) | ServerError::GlommioIO { .. } => ErrorCode::StorageRead,
        // everything else is structural, and a client can do nothing but report it
        _ => ErrorCode::Internal,
    };
    Some(ResponseError::new(
        code,
        format!("partition {partition_id} of {table} could not be read"),
    ))
}

/// Read a partition from disk, retrying a failure that might not hold
///
/// # Arguments
///
/// * `table_map` - The archive map for the table this partition belongs to
/// * `partition_id` - The partition to read
async fn read_with_retries(
    table_map: &Arc<ArchiveMap>,
    partition_id: u64,
) -> Result<Loadable, ServerError> {
    // remember the last failure so it can be reported if every attempt fails
    let mut last = None;
    // try this read until it succeeds or we run out of attempts
    for attempt in 0..MAX_LOAD_ATTEMPTS {
        // wait before every attempt after the first, so a shortage this read is competing
        // for has a moment to clear
        if attempt > 0 {
            glommio::timer::sleep(LOAD_RETRY_BACKOFF).await;
        }
        // find where this partitions data lives, which the compactor can move or prune
        // between attempts, so it is looked up again each time
        match read_partition_once(table_map, partition_id).await {
            // this read succeeded so hand back its data
            Ok(read) => return Ok(read),
            Err(error) => {
                // a failure that will answer the same way next time is not worth retrying
                if classify(&error) != LoadFailure::Retryable {
                    return Err(error);
                }
                // log that we are going to try this read again
                event!(
                    Level::WARN,
                    msg = "Retrying a partition read",
                    partition_id,
                    attempt,
                    error = ?error,
                );
                // keep this failure in case it turns out to be our last
                last = Some(error);
            }
        }
    }
    // every attempt failed, so report the last failure we saw
    Err(last.expect("a read is attempted at least once"))
}

/// Read a partition from disk once
///
/// # Arguments
///
/// * `table_map` - The archive map for the table this partition belongs to
/// * `partition_id` - The partition to read
async fn read_partition_once(
    table_map: &Arc<ArchiveMap>,
    partition_id: u64,
) -> Result<Loadable, ServerError> {
    // read this partition's record, its chain folded, or its pieces as they lie, each record
    // verified against its checksum; a partition in no archive is `PartitionNotFound` (F133)
    table_map
        .read_loadable(partition_id)
        .await?
        .ok_or(ServerError::Shoal(ShoalError::PartitionNotFound { partition_id }))
}

/// Check each piece of a get's read as its table's partition type, sleeping between pieces
/// ([O165](../../../../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
///
/// A piece is a record of at most `max_record_bytes`, so no poll of this task validates more than one
/// bounded record, and the shard's loop, which once validated every piece in one call, only makes
/// each checked piece an archive. A whole partition is handed on as it is, and validated on the loop as
/// it always was: one record.
///
/// Between two pieces the task sleeps for [`PIECE_PAUSE`], which leaves the loader's queue idle unless
/// another read of its runs, so the executor polls its reactor and a query that arrived during a piece
/// is read before the next. `yield_if_needed` gives nothing up here, since the loader's queue has a goal
/// of 100 ms, and `yield_task_queue_now` keeps the queue active, so the reactor waits for that
/// preemption: a get beside a load waited 121 ms where it waited 81 ms behind this, both behind pieces
/// of 20 ms. A query's path through the shard still waits a piece for each queue it wakes, which
/// glommio places behind the queue that was running.
///
/// Checking stops at the first piece that fails, which is kept last, so the table refuses the
/// partition as it refuses any that does not validate.
///
/// A read for a merge under the table's resident rows has each checked piece deserialized here too,
/// through the decode its table gave the map, in a step of its own after its check, and joined onto
/// the pieces before it, so the loop gets one partition and replays only its resident rows over it
/// ([O201](../../../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)).
/// Each piece's bytes are dropped once it is decoded. A piece that fails its check is handed on alone,
/// so the table refuses it as it always has; one that fails its decode is handed on as why.
///
/// A chain of pieces with fragments over them has its pieces decoded so whatever the read, and each fragment
/// then checked and folded over them, a step each ([`fold_fragments`]), so the loop gets one decoded partition,
/// where the read once folded the whole chain in one poll of this task and the loop deserialized the fold whole
/// ([O228](../../../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)).
///
/// # Arguments
///
/// * `table_map` - The archive map of the table the partition belongs to
/// * `read` - What the read found
/// * `merge` - Whether the read is for a merge under the table's resident rows
#[instrument(name = "loader::checked", skip_all, err(Debug))]
async fn checked(table_map: &ArchiveMap, read: Loadable, merge: bool) -> Result<PartitionRead, ServerError> {
    // a whole partition needs no steps, and a chain's fragments are folded over its pieces after them (O228)
    let (reads, fragments) = match read {
        Loadable::Whole(bytes) => return Ok(PartitionRead::Whole(bytes)),
        Loadable::Pieces(reads) => (reads, Vec::new()),
        Loadable::Chain { pieces, fragments } => (pieces, fragments),
    };
    // pieces this map has no check for were written by a table it was not opened for
    let Some(check) = table_map.checker() else {
        return Err(ServerError::GlommioGeneric(format!(
            "a partition of {} is written in pieces and this map has no check for them",
            table_map.table_name()
        )));
    };
    // a chain is folded by the decode and the fold its table gave the map, which its read found before handing it
    // on, so a map without them was never handed one (O228)
    let fold = match (fragments.is_empty(), table_map.decoder(), table_map.fragment_folder()) {
        (true, _, _) => None,
        (false, Some(_), Some(fold)) => Some(fold),
        (false, _, _) => {
            return Err(ServerError::GlommioGeneric(format!(
                "a partition of {} is written in pieces under fragments and this map cannot fold them",
                table_map.table_name()
            )))
        }
    };
    // a merge's pieces decoded too, where its table gave the map a decode (O201), and a chain's whatever its read
    // (O228)
    let decode = if merge || fold.is_some() { table_map.decoder() } else { None };
    let mut pieces = Vec::with_capacity(if decode.is_some() { 0 } else { reads.len() });
    let mut decoded = None;
    for (at, read) in reads.into_iter().enumerate() {
        // the reactor polled and every other queue, the shard's loop's among them, run between two pieces
        if at > 0 {
            glommio::timer::sleep(PIECE_PAUSE).await;
        }
        // a test may hold this piece's check on the cpu, as a large validation would
        crate::server::faults::stretch_piece_check();
        // the piece validated once, here, as the table's partition type
        let piece = hotpath::measure_block!("CheckedRecord::check", check(read));
        let valid = piece.is_valid();
        match decode {
            // a merge's piece deserialized in a poll of its own, after its check's, and joined onto those
            // before it; its bytes go once it is decoded
            Some(decode) if valid => {
                glommio::timer::sleep(PIECE_PAUSE).await;
                match decode(decoded.take(), piece) {
                    Ok(joined) => decoded = Some(joined),
                    Err(refused) => return Ok(PartitionRead::Decoded(Err(refused))),
                }
            }
            // a merge's piece that fails its check is handed on alone, which the table refuses as it
            // refuses any piece that does not validate
            Some(_) => return Ok(PartitionRead::Pieces(vec![piece])),
            // a piece held in place is handed on checked
            None => {
                pieces.push(piece);
                // a piece that fails is the partition's failure, and nothing after it needs checking
                if !valid {
                    break;
                }
            }
        }
    }
    // a chain's fragments each checked and folded over its decoded pieces, oldest first, a step each (O228)
    if let Some(fold) = fold {
        // a chain is more than one piece, so none decoded is no partition
        let Some(decoded) = decoded else {
            return Ok(PartitionRead::Decoded(Err(CheckRefused::of(&"a chain's decode was handed no pieces"))));
        };
        return Ok(fold_fragments(check, fold, decoded, fragments).await);
    }
    // a merge's pieces as one decoded partition, or every piece as it was checked
    match decoded {
        Some(decoded) => Ok(PartitionRead::Decoded(Ok(decoded))),
        None => Ok(PartitionRead::Pieces(pieces)),
    }
}

/// Check each fragment of a get's chain of pieces as its table's partition type and fold it over the partition its
/// pieces were decoded into, oldest first, a step each
/// ([O228](../../../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
///
/// The read once folded a partition in pieces with a fragment over it whole, every record validated, deserialized,
/// folded and archived again in one poll of this task, and the loop validated and deserialized the fold whole in one
/// call. Here each fragment is checked in a poll of its own and folded in another, a [`PIECE_PAUSE`] sleep before
/// each, as each piece was checked and decoded before it (O165, O201), so no poll of this task holds more than one
/// bounded record: a merge writes no fragment past a record's bound. The fold counts the partition's size from each
/// fragment's rows, never walking the partition under them.
///
/// A fragment that fails its check is handed on alone, which the table refuses as it refuses any record that does
/// not validate; one that fails its fold is handed on as why.
///
/// # Arguments
///
/// * `check` - The check of the table's records its map was given
/// * `fold` - The fold of the table's fragments its map was given
/// * `decoded` - The partition the chain's pieces were decoded into
/// * `fragments` - The chain's fragments, oldest first
#[instrument(name = "loader::fold_fragments", skip_all)]
async fn fold_fragments(
    check: CheckFn,
    fold: FragmentFoldFn,
    mut decoded: DecodedPieces,
    fragments: Vec<ReadResult>,
) -> PartitionRead {
    for read in fragments {
        // the reactor polled and every other queue, the shard's loop's among them, run before each fragment's check
        glommio::timer::sleep(PIECE_PAUSE).await;
        // a test may hold this fragment's check on the cpu, as a large validation would
        crate::server::faults::stretch_piece_check();
        // the fragment validated once, here, as the table's partition type
        let fragment = hotpath::measure_block!("CheckedRecord::check", check(read));
        // one that fails is handed on alone, which the table refuses as it refuses any record that does not validate
        if !fragment.is_valid() {
            return PartitionRead::Pieces(vec![fragment]);
        }
        // and folded in a poll of its own, after its check's; its bytes go once it is folded
        glommio::timer::sleep(PIECE_PAUSE).await;
        decoded = match fold(decoded, fragment) {
            Ok(folded) => folded,
            Err(refused) => return PartitionRead::Decoded(Err(refused)),
        };
    }
    // the chain as one partition, every fragment folded over its pieces
    PartitionRead::Decoded(Ok(decoded))
}

/// Read a partition from disk and tell our shard how it went
///
/// This always sends exactly one message to the shard - the partition on success, or a failure
/// on any error. That is what a query parked on this partition is waiting for, and nothing else
/// will ever send it, which is why this cannot be allowed to return without sending one.
///
/// The channel it borrowed is handed back so the next read can reuse it.
///
/// # Arguments
///
/// * `table` - The table this partition belongs to
/// * `partition_id` - The partition to read
/// * `table_map` - The archive map for that table
/// * `span` - The span of the query that asked for this read
/// * `merge` - Whether the read is for a merge under the table's resident rows (O201)
/// * `level` - The level of the query that asked for it, and the level its outcome waits in the shard's inbox at,
///   raised by whatever parks on it (F174, Resolved #513 and #514)
/// * `shard_local_tx` - The channel to send this reads outcome on
#[instrument(name = "loader::read_partition", parent = &span, skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn read_partition<D: ShoalDatabase>(
    table: D::TableNames,
    partition_id: u64,
    table_map: Arc<ArchiveMap>,
    span: Span,
    merge: bool,
    level: LoadLevel,
    shard_local_tx: AsyncSender<ServerMsg<D>>,
) -> AsyncSender<ServerMsg<D>> {
    // a foreground read of the table's archives, counted in flight on their device at its query's
    // level until it is read, so a scan's Bulk reads of the device give way to it (F119, F175)
    let foreground = table_map.foreground_read(level.read());
    // a test may hold the read in flight, keeping the device busy
    crate::server::faults::wait_partition_reads(table_map.table_name()).await;
    // try to read this partition from disk
    let read = read_with_retries(&table_map, partition_id).await;
    // the read is done before its pieces are checked or its outcome sent: neither a check nor a full
    // inbox is a read of the device
    drop(foreground);
    // a test may hold the read once it has read its records, so a merge lands in the archive before the read does
    // ([item 506](../../../../../../docs/src/appendix/resolved/tombstones-swept-under-a-read.md))
    crate::server::faults::wait_read_landings(table_map.table_name()).await;
    // each piece checked a step at a time, and a merge's and a chain's decoded too, a chain's fragments folded
    // over its pieces after, and the message built that says how it went (O165, O201, O228)
    let read = match read {
        Ok(read) => checked(&table_map, read, merge).await,
        Err(error) => Err(error),
    };
    let msg = match read {
        // wrap our loaded partition so we can keep track of the table this is for
        Ok(data) => ServerMsg::Partition(LoadedPartitionKinds {
            table,
            loaded: LoadedPartition {
                partition_id,
                data,
                // the shard side of this read links the queries it releases to it, so the
                // read has to travel with its own span rather than only be covered by one
                span: Span::current(),
                // and its level, the highest of what waits on it, which it waits in the shard's inbox at (F174,
                // Resolved #513 and #514)
                level,
            },
        }),
        // this read failed, so tell our shard to release the queries waiting on it
        Err(error) => {
            // say how loudly this failure deserves to be said
            //
            // a pruned partition is expected on any workload that deletes, so reporting it at
            // error level would bury the failures that mean something
            match classify(&error) {
                LoadFailure::Absent => event!(
                    Level::DEBUG,
                    msg = "Partition was pruned before it could be read",
                    partition_id,
                ),
                _ => event!(
                    Level::ERROR,
                    msg = "Giving up on a partition read",
                    partition_id,
                    error = ?error,
                ),
            }
            ServerMsg::PartitionLoadFailed {
                // the read that gave up, so the queries it releases can be linked to it
                span: Span::current(),
                // say what the queries parked on this read should answer with, which is
                // nothing at all for a partition that was simply pruned
                error: client_error(&error, &table, partition_id),
                table,
                partition_id,
                // at the level of what waits on the read that gave up (F174, Resolved #513 and #514)
                level,
            }
        }
    };
    // tell our shard how this read went, which can only fail if our shard is already gone
    if let Err(error) = shard_local_tx.send(msg).await {
        // log that the queries parked on this partition can no longer be released
        event!(
            Level::ERROR,
            msg = "Could not report a partition read",
            partition_id,
            error = ?error,
        );
    }
    // hand our channel back for the next read to reuse
    shard_local_tx
}

/// Deserialize the pieces of a partition its table holds in place, each in a poll of its own, through the decode
/// the table gave the map, and join each onto those before it
/// ([O227](../../../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
///
/// Each piece was validated when it was read and comes with what its validation found, so nothing is validated
/// again (O165), and each is decoded as a merge read's pieces are (O201). Before each the task sleeps for
/// [`PIECE_PAUSE`], so the executor polls its reactor and the shard's loop runs between two pieces. A map with no
/// decode hands the pieces back as they came, which the table deserializes itself.
///
/// # Arguments
///
/// * `table_map` - The archive map of the table the partition belongs to
/// * `pieces` - The pieces, in sort order
async fn decode_held(table_map: &ArchiveMap, pieces: Vec<CheckedRecord>) -> PartitionRead {
    // a table that gave its map no decode deserializes its pieces itself
    let Some(decode) = table_map.decoder() else {
        return PartitionRead::Pieces(pieces);
    };
    let mut decoded = None;
    for piece in pieces {
        // the reactor polled and every other queue, the shard's loop's among them, run before each piece
        glommio::timer::sleep(PIECE_PAUSE).await;
        // the piece deserialized and joined onto those before it, its bytes going once it is decoded
        match decode(decoded.take(), piece) {
            Ok(joined) => decoded = Some(joined),
            Err(refused) => return PartitionRead::Decoded(Err(refused)),
        }
    }
    // a table asks this only of a partition of more than one piece, so none is no partition
    PartitionRead::Decoded(decoded.ok_or_else(|| CheckRefused::of(&"a held partition's decode was handed no pieces")))
}

/// Decode a partition its table holds in place in pieces for a write, and tell the shard how it went
/// ([O227](../../../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
///
/// Always sends exactly one message, as a read does, since the write parked on it waits for nothing else: the
/// decoded copy, why a piece would not decode, or the pieces as they came. The channel it borrowed is handed back
/// so the next task can reuse it.
///
/// # Arguments
///
/// * `table` - The table the partition belongs to
/// * `partition_id` - The partition
/// * `table_map` - The archive map for that table
/// * `span` - The span of the write that asked for this decode
/// * `pieces` - The partition's pieces, by handle, as their validation found them
/// * `level` - The level the decoded copy waits at, the highest of what waits on it (Resolved #513 and #514)
/// * `shard_local_tx` - The channel to send the decode's outcome on
#[instrument(name = "loader::decode_partition", parent = &span, skip_all)]
async fn decode_partition<D: ShoalDatabase>(
    table: D::TableNames,
    partition_id: u64,
    table_map: Arc<ArchiveMap>,
    span: Span,
    pieces: Vec<CheckedRecord>,
    level: LoadLevel,
    shard_local_tx: AsyncSender<ServerMsg<D>>,
) -> AsyncSender<ServerMsg<D>> {
    // each piece decoded a step at a time
    let data = decode_held(&table_map, pieces).await;
    // the decoded copy lands as a read does, linked to this decode's span
    let msg = ServerMsg::Partition(LoadedPartitionKinds {
        table,
        loaded: LoadedPartition {
            partition_id,
            data,
            span: Span::current(),
            // at the level of what waits on it, a write's or an apply's (F174, Resolved #513 and #514)
            level,
        },
    });
    // tell our shard how this decode went, which can only fail if our shard is already gone
    if let Err(error) = shard_local_tx.send(msg).await {
        // log that the writes parked on this partition can no longer be released
        event!(
            Level::ERROR,
            msg = "Could not report a held partition's decode",
            partition_id,
            error = ?error,
        );
    }
    // hand our channel back for the next task to reuse
    shard_local_tx
}

/// A shard's partition loader: it takes the tables' read requests in the order they came and spawns each read into its
/// level's task queue ([F174](../../../../../../docs/src/features/latency-levels-in-the-shard.md))
pub struct FsLoader<D: ShoalDatabase> {
    /// Standard's task queue, which a Standard read and every decode is spawned into
    medium_priority: TaskQueueHandle,
    /// A map of the archives for this shard
    table_map: FilteredFullArchiveMap<D::TableNames, ArchiveMap>,
    /// A channel to read Load Requests from
    loader_rx: AsyncReceiver<LoaderMsg<D::TableNames>>,
    /// The channel to send shard local messages on
    shard_local_tx: AsyncSender<ServerMsg<D>>,
    /// A set of sender channels to reuse
    senders: Vec<AsyncSender<ServerMsg<D>>>,
    /// A set of loader tasks
    ///
    /// A read task cannot fail: it reports every outcome to the shard itself and hands its
    /// channel back, so there is no error here for the loader to have to decide about.
    tasks: FuturesUnordered<Task<AsyncSender<ServerMsg<D>>>>,
}

impl<D: ShoalDatabase> FsLoader<D> {
    /// Create a new Filesystem Loader
    ///
    /// # Arguments
    ///
    /// * `medium_priority` - Standard's task queue, which a Standard read and every decode is spawned into
    /// * `table_map` - The archives of the shard's tables on a filesystem
    /// * `loader_rx` - The channel the tables' requests come on
    /// * `shard_local_tx` - The shard's channel, each read's outcome sent on
    pub async fn new(
        medium_priority: &TaskQueueHandle,
        table_map: FilteredFullArchiveMap<D::TableNames, ArchiveMap>,
        loader_rx: &AsyncReceiver<LoaderMsg<D::TableNames>>,
        shard_local_tx: &AsyncSender<ServerMsg<D>>,
    ) -> Self {
        // build a filesystem loader
        FsLoader {
            medium_priority: medium_priority.clone(),
            table_map,
            loader_rx: loader_rx.clone(),
            shard_local_tx: shard_local_tx.clone(),
            senders: Vec::with_capacity(100),
            tasks: FuturesUnordered::default(),
        }
    }

    /// Spawn a task to read one partition from disk
    ///
    /// The read itself happens in the spawned task rather than here, so a slow or failing
    /// archive delays only its own partition instead of every request queued behind it.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table the partition to read belongs to
    /// * `partition_id` - The partition to read
    /// * `span` - The span of the query that asked for this read
    /// * `merge` - Whether the read is for a merge under the table's resident rows (O201)
    /// * `level` - The level of the query that asked for it, whose task queue the read runs in, and the level its
    ///   answer waits at (F174, Resolved #513 and #514)
    #[instrument(name = "Fsloader::spawn_task", parent = &span, skip_all, err(Debug))]
    async fn spawn_task(
        &mut self,
        table_name: D::TableNames,
        partition_id: u64,
        span: Span,
        merge: bool,
        level: LoadLevel,
    ) -> Result<(), ServerError> {
        // get the archive map for this table, cloned so the task can own it and this
        // borrow can be dropped before anything is awaited
        let table_map = self.table_map.get_table_map(table_name)?;
        // reuse an existing sender or clone a new one
        let shard_local_tx = self
            .senders
            .pop()
            .unwrap_or_else(|| self.shard_local_tx.clone());
        // spawn a task to load this partition
        //
        // a spawn that fails takes the sender we just borrowed down with the future, which
        // costs the reuse pool one entry. That is left alone because the only thing that
        // fails this call is a task queue that is gone, and a loader with no queue to run
        // tasks on has no further use for the pool
        // the span the spawned task hangs off, since a spawn carries no ambient context
        //
        // this is `spawn_task`'s own span rather than the one it was handed, so a reader sees
        // the read under the request that asked for it rather than beside it
        let read_span = Span::current();
        // the queue of the level that asked for the read, which the read keeps however its answer is raised
        let queue = crate::server::level_queues::queue_for(level.read(), self.medium_priority);
        let task = glommio::spawn_local_into(
            async move {
                // try to load this partition from disk
                read_partition(
                    table_name,
                    partition_id,
                    table_map,
                    read_span,
                    merge,
                    level,
                    shard_local_tx,
                )
                .await
            },
            // in its level's queue: Critical's, Standard's (this loader's own), or Bulk's (F174)
            queue,
        )?;
        // add this task to our task set
        self.tasks.push(task);
        Ok(())
    }

    /// Spawn a task to decode the pieces of a partition its table holds in place, for a write
    /// ([O227](../../../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table the partition belongs to
    /// * `partition_id` - The partition
    /// * `span` - The span of the write that asked for the decode
    /// * `pieces` - The partition's pieces, by handle
    /// * `level` - The level the decoded copy waits at (Resolved #513 and #514)
    #[instrument(name = "Fsloader::spawn_decode", parent = &span, skip_all, err(Debug))]
    async fn spawn_decode(
        &mut self,
        table_name: D::TableNames,
        partition_id: u64,
        span: Span,
        pieces: Vec<CheckedRecord>,
        level: LoadLevel,
    ) -> Result<(), ServerError> {
        // get the archive map for this table, whose decode the task deserializes with
        let table_map = self.table_map.get_table_map(table_name)?;
        // reuse an existing sender or clone a new one
        let shard_local_tx = self
            .senders
            .pop()
            .unwrap_or_else(|| self.shard_local_tx.clone());
        // the span the spawned task hangs off, since a spawn carries no ambient context
        let decode_span = Span::current();
        // spawn a task to decode this partition's pieces
        let task = glommio::spawn_local_into(
            async move {
                decode_partition(
                    table_name,
                    partition_id,
                    table_map,
                    decode_span,
                    pieces,
                    level,
                    shard_local_tx,
                )
                .await
            },
            self.medium_priority,
        )?;
        // add this task to our task set, which shutdown waits on as it waits on reads
        self.tasks.push(task);
        Ok(())
    }

    /// Tell our shard that a partition could not be read
    ///
    /// A load completing is the only thing that drains a tables blocked map, so this is what
    /// stops a failed read leaving its queries parked forever.
    ///
    /// # Arguments
    ///
    /// * `table` - The table the partition that could not be read belongs to
    /// * `partition_id` - The partition that could not be read
    /// * `span` - The span of the query that asked for the read that never started
    /// * `error` - What the queries parked on that partition should answer with
    /// * `level` - The level of the read, whose answer this waits in the shard's inbox at (F174, Resolved #513 and
    ///   #514)
    async fn report_failure(
        &self,
        table: D::TableNames,
        partition_id: u64,
        span: Span,
        error: Option<ResponseError>,
        level: LoadLevel,
    ) {
        // build the failure message for this partition
        let msg = ServerMsg::PartitionLoadFailed {
            span,
            table,
            partition_id,
            error,
            level,
        };
        // tell our shard, which can only fail if our shard is already gone
        if let Err(error) = self.shard_local_tx.send(msg).await {
            // log that we could not report this failure
            event!(
                Level::ERROR,
                msg = "Could not report a failed partition read",
                partition_id,
                error = ?error,
            );
        }
    }

    /// Start loading partitions from disk
    pub async fn start(mut self) -> Result<(), ServerError> {
        // keep handling loader messeges until we get a shutdown command
        loop {
            // wait for a message on our mesh
            let msg = self.loader_rx.recv().await?;
            // handle this message
            match msg {
                LoaderMsg::Request {
                    table_name,
                    partition_id,
                    span,
                    merge,
                    level,
                } => {
                    // try to spawn this task, under the span of the query that asked for it
                    if let Err(error) = self
                        .spawn_task(table_name, partition_id, span.clone(), merge, level.clone())
                        .await
                    {
                        // this read never started, so nothing else is going to tell our shard
                        // about it and the queries parked on it would wait forever
                        event!(
                            Level::ERROR,
                            msg = "Could not start a partition read",
                            partition_id,
                            error = ?error,
                        );
                        // release the queries waiting on this partition, telling them why
                        //
                        // a read that never started is not a partition that is missing, so
                        // this is always a failure the client hears about
                        let failure = client_error(&error, &table_name, partition_id);
                        self.report_failure(table_name, partition_id, span, failure, level)
                            .await;
                    }
                }
                // decode a partition its table holds in place, for a write (O227)
                LoaderMsg::Decode {
                    table_name,
                    partition_id,
                    span,
                    pieces,
                    level,
                } => {
                    // try to spawn this task, under the span of the write that asked for it
                    if let Err(error) = self
                        .spawn_decode(table_name, partition_id, span.clone(), pieces, level.clone())
                        .await
                    {
                        // this decode never started, so nothing else is going to tell our shard about
                        // it and the writes parked on it would wait forever
                        event!(
                            Level::ERROR,
                            msg = "Could not start a held partition's decode",
                            partition_id,
                            error = ?error,
                        );
                        // release the writes waiting on this partition, telling them why, at the level of what waits on it
                        let failure = client_error(&error, &table_name, partition_id);
                        self.report_failure(table_name, partition_id, span, failure, level)
                            .await;
                    }
                }
                // shutdown this loader
                LoaderMsg::Shutdown => {
                    // wait for all of our current tasks to finish then exit
                    while let Some(sender) = self.tasks.next().await {
                        // save this channel sender for reuse
                        self.senders.push(sender);
                    }
                    // exit this loader
                    break;
                }
            }
            // loop over our tasks until either none are ready yet or its empty
            loop {
                // check if a task is ready or not yet without blocking
                select! {
                    // get our task if our task list has one
                    task_opt = self.tasks.next() => {
                        match task_opt {
                            // a task finished, so save its channel sender for reuse
                            Some(sender) => self.senders.push(sender),
                            // no jobs in our task set so continue on
                            None => break,
                        }
                    }
                    // no futures are ready so continue on
                    default => {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
