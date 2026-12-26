//! Utilities to efficiently and performantly streams data to and from  disk
use glommio::io::{DmaBuffer, DmaFile, OpenOptions};
use glommio::task::JoinHandle;
use kanal::AsyncSender;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::rc::Rc;
use tracing::instrument;

use super::conf::Durability;
use super::map::ArchiveMap;
use crate::server::scans::{IoKind, TablePace};
use crate::shared::levels::LatencyLevel;
use std::sync::Arc;
use crate::server::database::ShoalDatabase;
use crate::server::messages::ServerMsg;
#[cfg(feature = "stage-profile")]
use crate::server::stage_profile::{StageStamps, Stamp};
use crate::server::tables::storage::LogFault;
use crate::server::ServerError;

/// The sentinel written in place of a size header at the start of a pad region
///
/// O_DIRECT requires every write to have a block aligned offset and length, but
/// records are arbitrarily sized. So when a partial buffer is flushed we pad it up
/// to the next block boundary. That padding has to be distinguishable from the
/// zeroed tail of a partly filled log, since [`IntentLogReader`] treats a zero size
/// header as the end of the log. This sentinel marks "skip to the next block
/// boundary and keep reading" instead.
///
/// [`IntentLogReader`]: super::reader::IntentLogReader
pub const PAD_SENTINEL: u64 = u64::MAX;

/// The number of bytes our pad sentinel takes up
pub const PAD_SENTINEL_SIZE: usize = 8;

/// The boundary every record of an intent log starts at
///
/// A record is sixteen bytes of size and checksum and then its payload, so a record that starts
/// at a boundary carries its payload at one too. rkyv lays a `u128` out at a sixteen byte
/// boundary of its buffer and refuses a buffer that does not start at one, and a row whose
/// `u128` is behind a pointer has a root of eight and a length that can end eight past a
/// boundary; written back to back, the record after it was refused at replay
/// ([Resolved #228](../../../../../../docs/src/appendix/resolved/aligned-records.md)).
pub const RECORD_ALIGN: usize = 16;

/// The size header of a skip to the next record boundary
///
/// Written ahead of a record that would otherwise start off a [`RECORD_ALIGN`] boundary. The
/// reader steps past it to the next boundary and reads on. One below [`PAD_SENTINEL`], and like
/// it a size no record can have; a log written before it has none, and reads as it always did.
pub const ALIGN_SENTINEL: u64 = u64::MAX - 1;

/// The most bytes a record can need ahead of it to start at a record boundary
///
/// A skip carries its eight byte sentinel, so a record seven bytes short of a boundary skips to
/// the boundary after it.
pub const RECORD_PAD_MAX: usize = PAD_SENTINEL_SIZE + RECORD_ALIGN - 1;

/// How many bytes a record staged at this offset has to skip to start at a record boundary
///
/// Zero at a boundary, and otherwise the sentinel and enough after it to reach the next one.
///
/// # Arguments
///
/// * `buff_pos` - Where in its buffer the record would be staged
pub fn record_pad(buff_pos: usize) -> usize {
    // a record at a boundary needs nothing ahead of it
    if buff_pos.is_multiple_of(RECORD_ALIGN) {
        return 0;
    }
    // otherwise the sentinel, and the boundary at or after its end
    align_up(buff_pos + PAD_SENTINEL_SIZE, RECORD_ALIGN) - buff_pos
}

/// Stage a skip to the next record boundary, if a record staged here would start off one
///
/// Returns how many bytes the skip takes, zero at a boundary. The caller must guarantee `bytes`
/// has [`RECORD_PAD_MAX`] bytes past `buff_pos`.
///
/// # Arguments
///
/// * `bytes` - The buffer holding our staged data
/// * `buff_pos` - The number of bytes of staged data in that buffer
pub fn skip_region(bytes: &mut [u8], buff_pos: usize) -> usize {
    // nothing to skip at a boundary
    let pad = record_pad(buff_pos);
    if pad > 0 {
        // zero the skip, since DMA buffers are pooled and may hold stale data
        bytes[buff_pos..buff_pos + pad].fill(0);
        // and mark it so the reader steps over it to the record
        bytes[buff_pos..buff_pos + PAD_SENTINEL_SIZE].copy_from_slice(&ALIGN_SENTINEL.to_le_bytes());
    }
    pad
}

/// Round a value up to the next multiple of an alignment
///
/// # Arguments
///
/// * `value` - The value to round up
/// * `alignment` - The alignment to round up too
pub fn align_up(value: usize, alignment: usize) -> usize {
    // round up to the next alignment boundary
    value.div_ceil(alignment) * alignment
}

/// How many records a staging buffer aims to hold
///
/// Eight, because eight is where the gain arrives and nothing past it is worth anything. The
/// `f22-row-size` capture swept the buffer at three row widths: at 8 KiB rows a buffer holding
/// *two* records is worth nothing over one that holds none (36,319 against 36,465 queries a
/// second), a buffer holding eight is worth 6%, and one holding thirty two is worth nothing more
/// than the eight. What matters is how many records share an aligned write, not whether the
/// record fits, which is the correction that capture made to [O34].
///
/// [O34]: ../../../../../../docs/src/appendix/optimizations.md
const TARGET_RECORDS_PER_BUFFER: usize = 8;

/// The usable space a staging buffer should be given for records of this width
///
/// A buffer that holds one record gives the group commit below it nothing to group, so this
/// sizes one to hold [`TARGET_RECORDS_PER_BUFFER`] of them — bounded below by what the operator
/// configured and above by what they are willing to spend on it.
///
/// The result is never smaller than `widest`. Records are never split across buffers, so a
/// record wider than the ceiling still gets a buffer of its own; that is a correctness property
/// of the log's framing rather than a tuning decision, and the ceiling may not override it.
///
/// # Arguments
///
/// * `widest` - The widest record this buffer has to be able to hold
/// * `floor` - The smallest buffer the operator configured
/// * `ceiling` - The largest buffer the operator will pay for
pub fn staging_target(widest: usize, floor: usize, ceiling: usize) -> usize {
    // aim for a buffer several records wide so they share one aligned write
    let batched = widest.saturating_mul(TARGET_RECORDS_PER_BUFFER);
    // a ceiling below the floor is a misconfiguration, and the floor is the value somebody set
    let ceiling = ceiling.max(floor);
    // hold that aim inside what was configured
    let bounded = batched.clamp(floor, ceiling);
    // but never below one record, since a record is never split across two buffers
    bounded.max(widest)
}

/// Pad a staged buffer up to an aligned length so it can be written with O_DIRECT
///
/// Returns the aligned length to write. When any padding is required the pad region
/// starts with [`PAD_SENTINEL`] so the reader can tell it apart from the zeroed tail
/// of a partly filled log.
///
/// The caller must guarantee `bytes` has at least one alignment block of slack past
/// `buff_pos`, which [`StreamWriter::usable`] enforces.
///
/// # Arguments
///
/// * `bytes` - The buffer holding our staged data
/// * `buff_pos` - The number of bytes of staged data in that buffer
/// * `alignment` - The direct IO alignment to pad up too
pub fn pad_region(bytes: &mut [u8], buff_pos: usize, alignment: usize) -> usize {
    // round the data we have staged up to the next alignment boundary
    let mut padded = align_up(buff_pos, alignment);
    // bail early if we happen to already be aligned since there is nothing to pad
    if padded == buff_pos {
        return padded;
    }
    // make sure our pad region is big enough to hold our sentinel
    if padded - buff_pos < PAD_SENTINEL_SIZE {
        padded += alignment;
    }
    // zero our pad region since DMA buffers are pooled and may hold stale data
    bytes[buff_pos..padded].fill(0);
    // mark this pad region so the reader skips it instead of stopping
    bytes[buff_pos..buff_pos + PAD_SENTINEL_SIZE].copy_from_slice(&PAD_SENTINEL.to_le_bytes());
    padded
}

pub struct StreamWriterBuilder<D: ShoalDatabase> {
    /// The path to write data too
    pub path: PathBuf,
    /// The channel to send write messages over
    pub shard_local_tx: AsyncSender<ServerMsg<D>>,
    /// The default/minumum size to make our DMA buffer
    pub buffer_size: usize,
    /// The largest size our DMA buffer may size itself up to
    pub max_buffer_size: usize,
    /// Maximum number of in-flight write tasks
    pub write_behind: usize,
    /// How durable a write has to be before it can be acknowledged
    pub durability: Durability,
}

impl<D: ShoalDatabase> StreamWriterBuilder<D> {
    /// Create a new [`StreamWriterBuilder`]
    ///
    /// # Arguments
    ///
    /// * `path` - The path this stream writer should write data too when built
    pub fn new(path: impl Into<PathBuf>, shard_local_tx: AsyncSender<ServerMsg<D>>) -> Self {
        StreamWriterBuilder {
            path: path.into(),
            shard_local_tx,
            buffer_size: 4096,
            max_buffer_size: 256 << 10,
            write_behind: 4,
            durability: Durability::Fsync,
        }
    }

    /// Set the buffer size to use by default
    ///
    /// # Arguments
    ///
    /// * `buffer_size` - The buffer size to set in bytes
    pub fn buffer_size(mut self, buffer_size: usize) -> Self {
        self.buffer_size = buffer_size;
        self
    }

    /// Set the largest size our buffer may size itself up to
    ///
    /// # Arguments
    ///
    /// * `max_buffer_size` - The buffer size ceiling to set in bytes
    pub fn max_buffer_size(mut self, max_buffer_size: usize) -> Self {
        self.max_buffer_size = max_buffer_size;
        self
    }

    /// Set the number of write behind buffers to use
    ///
    /// # Arguments
    ///
    /// * `write_behind` - The number of write behind buffers to use
    pub fn write_behind(mut self, write_behind: usize) -> Self {
        self.write_behind = write_behind;
        self
    }

    /// Set how durable a write has to be before it can be acknowledged
    ///
    /// # Arguments
    ///
    /// * `durability` - The durability level to use
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    /// Build a [`StreamWriter`] from this [`StreamWriterBuilder`]
    #[instrument(name = "StreamWriterBuilder::build", skip_all)]
    pub async fn build(self) -> Result<StreamWriter<D>, ServerError> {
        // open this file
        // don't open with append or new writes will overwrite old ones
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .dma_open(&self.path)
            .await?;
        // get the direct IO alignment this file requires
        let alignment = file.alignment() as usize;
        // clamp our usable buffer size up to at least one aligned block
        let default_buffer_size = align_up(std::cmp::max(self.buffer_size, alignment), alignment);
        // clamp our ceiling up to our floor, since a ceiling below it would shrink a buffer
        // below the size somebody deliberately configured
        let max_buffer_size = align_up(
            std::cmp::max(self.max_buffer_size, default_buffer_size),
            alignment,
        );
        // get a buffer to write, reserving a block of slack for padding
        //
        // this starts at the floor rather than at any larger size, because no record has been
        // staged yet and the size to batch for is read off the records themselves
        let buffer = file.alloc_dma_buffer(default_buffer_size + alignment);
        // build this stream writer
        let writer = StreamWriter {
            path: self.path,
            file: Rc::new(file),
            shard_local_tx: self.shard_local_tx,
            buffer,
            alignment,
            default_buffer_size,
            max_buffer_size,
            widest_staged: 0,
            widest_flushed: 0,
            file_pos: 0,
            buff_pos: 0,
            state: Rc::new(RefCell::new(FlushState::default())),
            durability: self.durability,
            max_write_behind: self.write_behind,
            pending_writes: VecDeque::with_capacity(self.write_behind),
            counted_on: None,
        };
        Ok(writer)
    }
}

/// How many recent writes a [`FlushState`] keeps timings for
///
/// Bounded so a long run does not grow an unbounded timeline. A window has to survive from
/// the moment its write is submitted until the last response it carries is released, which
/// is at most a couple of fdatasync round trips, so this is far more headroom than the
/// invariant needs. Records whose window had already been evicted are flagged and counted
/// rather than guessed at.
#[cfg(feature = "stage-profile")]
const TIMELINE_LEN: usize = 4096;

/// One write and the fdatasync that made it durable
///
/// A pending response knows the intent log offset it becomes durable at and nothing else, so
/// this is what turns that offset back into times. Windows are appended in submission order
/// and are therefore already sorted by `end_pos`, which is what makes the lookup at release a
/// binary search rather than a scan.
#[cfg(feature = "stage-profile")]
pub struct DurabilityWindow {
    /// The offset one past the last byte this write covers
    pub end_pos: u64,
    /// When this write was handed to io_uring
    pub submitted: Stamp,
    /// When this writes completion was observed, if it has landed
    pub completed: Option<Stamp>,
    /// When the fdatasync that covers this write claimed its slot
    ///
    /// Not the sync issued immediately after this write. [`start_sync`] group commits, so the
    /// covering sync is the first one whose target reaches `end_pos`, which can be several
    /// writes later.
    pub sync_issued: Option<Stamp>,
    /// When that fdatasync returned
    pub sync_completed: Option<Stamp>,
}

/// The write completion state shared between a [`StreamWriter`] and its detached IO tasks
///
/// Buffer writes run as detached tasks that cannot reach `&mut StreamWriter`, and
/// glommio's [`JoinHandle`] has no non blocking poll, so shared state is the only way
/// to reconcile completions without blocking the shard on device latency.
#[derive(Default)]
pub struct FlushState {
    /// The submitted but not yet retired writes, in submission order
    inflight: VecDeque<(u64, bool)>,
    /// When each recent write was submitted, landed, and was covered by an fdatasync
    ///
    /// Kept apart from `inflight` because a write leaves that queue as soon as it retires,
    /// while the response it carries is still waiting on the sync that makes it durable.
    #[cfg(feature = "stage-profile")]
    timeline: VecDeque<DurabilityWindow>,
    /// The position that all data below has been write_at completed for
    written_pos: u64,
    /// The position that all data below has been fdatasync completed for
    synced_pos: u64,
    /// The target position of our single in flight fdatasync if one exists
    syncing_to: Option<u64>,
    /// The handle for our in flight fdatasync task
    sync_handle: Option<JoinHandle<()>>,
    /// The first IO error observed by any of our background tasks
    error: Option<ServerError>,
    /// Whether any of our background tasks has ever hit an IO error
    ///
    /// Unlike `error`, which is taken once to be reported, this never clears. A log that failed
    /// a write or an fdatasync takes nothing more, and no later fdatasync is issued: one that
    /// succeeds after one that failed does not prove the bytes the first one covered are on
    /// disk ([Resolved #122](../../../../../../docs/src/appendix/resolved/intent-log-failure.md)).
    failed: bool,
    /// A failure a test asked the next write or fdatasync to report instead of doing its IO
    injected: Option<LogFault>,
    /// The pace of the device the log is on and its shard's slot there, which counts each write and
    /// fdatasync as Standard I/O, so a scan's Bulk reads of the device give way to it; none until its
    /// table's map has one, and never on a node that answers no scans
    /// ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
    pace: Option<(Arc<TablePace>, usize)>,
}

impl FlushState {
    /// Count one of the log's writes or syncs as Standard I/O on its device, the pace cloned out so the
    /// state is never borrowed across the I/O (F175)
    ///
    /// # Arguments
    ///
    /// * `state` - The flush state, borrowed only to clone the pace
    fn count_io(state: &RefCell<FlushState>) -> Option<(Arc<TablePace>, usize)> {
        state.borrow().pace.clone()
    }
}

impl FlushState {
    /// Track that a write has been submitted
    ///
    /// # Arguments
    ///
    /// * `end` - The position one past the last byte this write covers
    pub fn on_start(&mut self, end: u64) {
        // add this write to our in flight queue in submission order
        self.inflight.push_back((end, false));
        // open a durability window for this write so the responses it carries can later
        // find out when it was submitted, landed, and was synced
        #[cfg(feature = "stage-profile")]
        {
            // drop the oldest window if we are at our bound
            //
            // a record whose window is gone is flagged rather than interpolated, so the
            // profile says it does not know instead of inventing a number
            if self.timeline.len() >= TIMELINE_LEN {
                self.timeline.pop_front();
            }
            self.timeline.push_back(DurabilityWindow {
                end_pos: end,
                submitted: Stamp::now(),
                completed: None,
                sync_issued: None,
                sync_completed: None,
            });
        }
    }

    /// Record that a covering fdatasync reached a stage for every write it covers
    ///
    /// [`start_sync`] group commits, so one fdatasync makes every write below its target
    /// durable at once. Stamping only the newest window would attribute the whole group's
    /// wait to one write and report the rest as having no sync stage at all.
    ///
    /// # Arguments
    ///
    /// * `target` - The position this fdatasync covers
    /// * `at` - The stamp to record
    /// * `pick` - The field of a window to stamp
    #[cfg(feature = "stage-profile")]
    fn mark_sync_stage(
        &mut self,
        target: u64,
        at: Stamp,
        pick: fn(&mut DurabilityWindow) -> &mut Option<Stamp>,
    ) {
        // walk every window this sync covers
        for window in self.timeline.iter_mut() {
            // windows are in submission order, so the first one past our target ends this
            if window.end_pos > target {
                break;
            }
            // only the first sync to reach a window covers it, so never overwrite
            let slot = pick(window);
            if slot.is_none() {
                *slot = Some(at);
            }
        }
    }

    /// Look up when the write covering an intent log offset was made durable
    ///
    /// Returns `None` when the window has already been evicted, which the caller flags on
    /// the record rather than filling in.
    ///
    /// # Arguments
    ///
    /// * `pos` - The offset a response becomes durable at
    #[cfg(feature = "stage-profile")]
    pub fn window_for(&self, pos: u64) -> Option<&DurabilityWindow> {
        // windows are appended in submission order, so they are sorted by end position and
        // the covering write is the first one that reaches this offset
        let found = self.timeline.partition_point(|window| window.end_pos < pos);
        self.timeline.get(found)
    }

    /// Retire a completed write and advance our contiguous written watermark
    ///
    /// io_uring completions are not ordered, so a later write can land before an
    /// earlier one. Taking the max of what has completed would advance our watermark
    /// past data that is still in flight, so instead we only advance over writes that
    /// have completed contiguously from the front of the queue.
    ///
    /// # Arguments
    ///
    /// * `end` - The position one past the last byte this write covered
    pub fn on_complete(&mut self, end: u64) {
        // find this writes slot and mark it as complete
        if let Some(slot) = self.inflight.iter_mut().find(|(pos, _)| *pos == end) {
            slot.1 = true;
        }
        // close out the write half of this writes durability window
        #[cfg(feature = "stage-profile")]
        if let Some(window) = self
            .timeline
            .iter_mut()
            .find(|window| window.end_pos == end)
        {
            window.completed = Some(Stamp::now());
        }
        // pop completed writes from the front so our watermark stays contiguous
        while matches!(self.inflight.front(), Some((_, true))) {
            // retire this completed write
            if let Some((pos, _)) = self.inflight.pop_front() {
                // advance our watermark, which is monotonic by construction
                self.written_pos = pos;
            }
        }
    }

    /// Record the first IO error one of our background tasks hit
    ///
    /// # Arguments
    ///
    /// * `error` - The error to record
    pub fn record_error(&mut self, error: ServerError) {
        // only keep the first error since later ones are likely fallout from it
        if !self.failed {
            self.error = Some(error);
        }
        // and never write to or sync this log again
        self.failed = true;
    }

    /// Whether any of our background tasks has ever hit an IO error
    pub fn failed(&self) -> bool {
        self.failed
    }

    /// Take the failure a test injected, if it is the kind this IO is
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind of IO asking
    fn take_injected(&mut self, kind: LogFault) -> Option<std::io::Error> {
        // only the kind of IO the test named fails
        if self.injected != Some(kind) {
            return None;
        }
        self.injected = None;
        // the error a device returns for a failed write or sync
        Some(std::io::Error::from_raw_os_error(libc::EIO))
    }

    /// Get the position that all data below has been written to disk for
    pub fn written_pos(&self) -> u64 {
        self.written_pos
    }

    /// Record that all data below a position is now durable
    ///
    /// # Arguments
    ///
    /// * `synced_pos` - The position to advance our synced watermark too
    pub fn mark_synced(&mut self, synced_pos: u64) {
        // our synced watermark only ever moves forwards
        self.synced_pos = self.synced_pos.max(synced_pos);
    }

    /// Get the durable watermark for a durability level
    ///
    /// # Arguments
    ///
    /// * `durability` - The durability level to get a watermark for
    pub fn durable_pos(&self, durability: Durability) -> u64 {
        match durability {
            Durability::Fsync => self.synced_pos,
            Durability::Async => self.written_pos,
        }
    }
}

/// Start a background fdatasync covering all currently written data
///
/// At most one fdatasync is in flight at a time, so every write that retires while
/// one is running is covered by the next one. That makes the cost per write
/// `fdatasync latency / batch size`, and batch size grows on its own with load.
///
/// Capturing our target as `written_pos` is what makes this sound while other writes
/// are still in flight on the same ring: an fdatasync only has to cover writes that
/// completed before it was issued, and every byte below `written_pos` has.
///
/// # Arguments
///
/// * `file` - The intent log file to sync
/// * `state` - The flush state shared with our writer
/// * `shard_local_tx` - The channel to wake our shard up on
#[cfg_attr(feature = "hotpath", hotpath::measure)]
fn start_sync<D: ShoalDatabase>(
    file: Rc<DmaFile>,
    state: Rc<RefCell<FlushState>>,
    shard_local_tx: AsyncSender<ServerMsg<D>>,
) {
    // claim the sync slot and capture the position we are syncing up too
    let target = {
        // borrow our shared flush state
        let mut flush_state = state.borrow_mut();
        // bail if a sync is already in flight or we have nothing new to sync
        if flush_state.syncing_to.is_some() || flush_state.written_pos <= flush_state.synced_pos {
            return;
        }
        // and never sync a log that has failed, since a sync that succeeds after one that
        // failed proves nothing about the bytes the failed one covered
        if flush_state.failed {
            return;
        }
        // claim the sync slot for our current written watermark
        flush_state.syncing_to = Some(flush_state.written_pos);
        // note that every write below this watermark is now waiting on this one sync
        //
        // this is the moment a group commit forms, so it is what separates "waiting for a
        // sync to start" from "waiting for a sync to finish"
        #[cfg(feature = "stage-profile")]
        {
            let written_pos = flush_state.written_pos;
            flush_state
                .mark_sync_stage(written_pos, Stamp::now(), |window| &mut window.sync_issued);
        }
        flush_state.written_pos
    };
    // get local copies for our background task
    let sync_file = file.clone();
    let sync_state = state.clone();
    let sync_tx = shard_local_tx.clone();
    // spawn our fdatasync as a background task
    let handle = glommio::spawn_local(async move {
        // sync our files data to stable storage, unless a test asked this sync to fail, counted as
        // Standard I/O on its device while it is in flight (F175)
        let injected = sync_state.borrow_mut().take_injected(LogFault::Sync);
        let pace = FlushState::count_io(&sync_state);
        let io = pace.as_ref().map(|(pace, slot)| pace.io(*slot, LatencyLevel::Standard, IoKind::Write));
        let synced = match injected {
            Some(error) => Err(error.into()),
            None => sync_file.fdatasync().await,
        };
        drop(io);
        // update our shared state and check if more data landed while we synced
        let resync = {
            // borrow our shared flush state, never holding it across an await
            let mut flush_state = sync_state.borrow_mut();
            // record either our new synced watermark or the error we hit
            match synced {
                Ok(_) => {
                    flush_state.synced_pos = flush_state.synced_pos.max(target);
                    // close out the sync half of every window this one sync covered
                    #[cfg(feature = "stage-profile")]
                    flush_state
                        .mark_sync_stage(target, Stamp::now(), |window| &mut window.sync_completed);
                }
                Err(error) => flush_state.record_error(error.into()),
            }
            // release the sync slot
            flush_state.syncing_to = None;
            flush_state.written_pos > flush_state.synced_pos
        };
        // wake our shard so it can release any newly durable responses
        //
        // a closed channel means the shard is exiting, and a detached task has nobody else to
        // tell - what this sync recorded is in the shared state either way
        let _ = sync_tx.send(ServerMsg::DataFlushed).await;
        // start another sync if more data landed while we were syncing
        if resync {
            start_sync::<D>(sync_file, sync_state, sync_tx);
        }
    })
    .detach();
    // store our sync handle so shutdown and rotation can await it
    state.borrow_mut().sync_handle = Some(handle);
}

/// Helps a StreamWriter write a block of data to disk
///
/// # Arguments
///
/// * `file` - The intent log file to write too
/// * `buff` - The buffer to write
/// * `pos` - The offset to write this buffer at
/// * `end` - The offset one past the last byte this write covers
/// * `state` - The flush state shared with our writer
/// * `durability` - How durable a write has to be before it can be acknowledged
/// * `shard_local_tx` - The channel to tell our shard this write landed on
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn write_helper<D: ShoalDatabase>(
    file: Rc<DmaFile>,
    buff: DmaBuffer,
    pos: u64,
    end: u64,
    state: Rc<RefCell<FlushState>>,
    durability: Durability,
    shard_local_tx: AsyncSender<ServerMsg<D>>,
) {
    // write this buffer to disk, unless a test asked this write to fail, counted as Standard I/O on its
    // device while it is in flight (F175)
    let injected = state.borrow_mut().take_injected(LogFault::Write);
    let pace = FlushState::count_io(&state);
    let io = pace.as_ref().map(|(pace, slot)| pace.io(*slot, LatencyLevel::Standard, IoKind::Write));
    let written = match injected {
        Some(error) => Err(error.into()),
        None => file.write_at(buff, pos).await,
    };
    drop(io);
    let failed = {
        // borrow our shared flush state, never holding it across an await
        let mut flush_state = state.borrow_mut();
        // either retire this write or record the error it hit
        //
        // a write that failed is never retired, so the watermark stops below it for good
        match written {
            Ok(_) => flush_state.on_complete(end),
            Err(error) => flush_state.record_error(error.into()),
        }
        flush_state.failed
    };
    // if we only acknowledge synced data then let our sync task wake our shard
    //
    // a failed log is never synced again, so it wakes the shard itself to find out
    if durability == Durability::Fsync && !failed {
        // fdatasync everything that has landed so far, group committing with any
        // other writes that retired while a sync was already running
        start_sync::<D>(file, state, shard_local_tx);
        return;
    }
    // tell our shard some data has been written to disk so it releases responses
    //
    // a closed channel means the shard is exiting, and a detached task has nobody else to tell
    let _ = shard_local_tx.send(ServerMsg::DataFlushed).await;
}

/// A streaming writer that utilizes high queue depth DMA to have efficient
/// and performant IO.
pub struct StreamWriter<D: ShoalDatabase> {
    /// The path to write data too
    pub path: PathBuf,
    /// The file we are streaming data too
    file: Rc<DmaFile>,
    /// The channel to send write messages over
    shard_local_tx: AsyncSender<ServerMsg<D>>,
    /// The current buffer we are writting too
    buffer: DmaBuffer,
    /// The direct IO alignment our backing file requires
    alignment: usize,
    /// The default/minumum amount of usable space to make in our DMA buffer
    ///
    /// Buffers are allocated one alignment block larger than this so a partial
    /// flush always has room for its pad region.
    default_buffer_size: usize,
    /// The largest amount of usable space we will size a buffer up to
    max_buffer_size: usize,
    /// The widest record staged into our current buffer
    ///
    /// Reset on every flush, since it describes the buffer we are filling rather than the writer.
    widest_staged: usize,
    /// The widest record the buffer before this one held
    ///
    /// Sizing reads both this and `widest_staged`, so an empty buffer still knows how wide the
    /// records reaching it have been — which is what lets a flush, and a rotation, keep the size
    /// the writer had already learned. It is deliberately *not* a high water mark over the
    /// writer's whole life: one outlier costs one oversized buffer and then decays, instead of
    /// pinning every buffer after it wide.
    widest_flushed: usize,
    /// The current position we have written data in our file up too
    file_pos: u64,
    /// The current position we have written data in our buffer up too
    buff_pos: usize,
    /// The write completion state shared with our detached IO tasks
    state: Rc<RefCell<FlushState>>,
    /// How durable a write has to be before it can be acknowledged
    durability: Durability,
    /// Maximum number of in-flight write tasks
    max_write_behind: usize,
    /// Handles for in-flight write tasks
    pending_writes: VecDeque<JoinHandle<()>>,
    /// The table's map, whose intent log pace counts every write and sync of this log as Standard I/O
    /// on its device, none for a log no map counts
    /// ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
    counted_on: Option<Arc<ArchiveMap>>,
}

impl<D: ShoalDatabase> StreamWriter<D> {
    /// Count this log's writes and syncs as Standard I/O on its device, at the pace its table's map has
    /// for it once its shard paces its tables (F175)
    ///
    /// # Arguments
    ///
    /// * `map` - The table's map
    pub fn count_on(&mut self, map: Arc<ArchiveMap>) {
        self.counted_on = Some(map);
    }

    /// Take the log's device's pace from its table's map once it has one, kept from then on (F175)
    fn learn_pace(&self) {
        // known already, or nothing to learn it from
        if self.state.borrow().pace.is_some() {
            return;
        }
        if let Some(pace) = self.counted_on.as_ref().and_then(|map| map.log_pace()) {
            self.state.borrow_mut().pace = Some(pace);
        }
    }

    /// The pace of the device this log's writes and syncs are counted on as Standard I/O, none until its
    /// table's map has one (F175)
    #[must_use]
    pub fn counted_pace(&self) -> Option<Arc<TablePace>> {
        self.state.borrow().pace.as_ref().map(|(pace, _)| pace.clone())
    }
    /// Create a new stream writer
    pub fn builder(
        path: impl Into<PathBuf>,
        shard_local_tx: AsyncSender<ServerMsg<D>>,
    ) -> StreamWriterBuilder<D> {
        StreamWriterBuilder::new(path, shard_local_tx)
    }

    /// If at write-behind capacity, await the oldest pending write
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn flush_oldest_write(&mut self) {
        if self.pending_writes.len() >= self.max_write_behind {
            if let Some(handle) = self.pending_writes.pop_front() {
                handle.await;
            }
        }
    }

    /// Await all pending write tasks
    async fn drain_pending_writes(&mut self) {
        while let Some(handle) = self.pending_writes.pop_front() {
            handle.await;
        }
    }

    /// Get the amount of space in our current buffer that records may use
    ///
    /// This is one alignment block short of the buffers real length, since a partial
    /// flush needs somewhere to put its pad region.
    fn usable(&self) -> usize {
        self.buffer.len() - self.alignment
    }

    /// The usable space our next buffer should have
    ///
    /// Sized from the widest record our current buffer held and the one about to be staged, so
    /// that several records share an aligned write instead of each getting one to itself.
    ///
    /// # Arguments
    ///
    /// * `incoming` - The record about to be staged, or zero when nothing is waiting
    fn staging_target(&self, incoming: usize) -> usize {
        // the next buffer has to hold the widest record we know about, several times over
        let widest = self.widest_staged.max(self.widest_flushed).max(incoming);
        staging_target(widest, self.default_buffer_size, self.max_buffer_size)
    }

    /// Allocate a buffer with at least this much usable space
    ///
    /// # Arguments
    ///
    /// * `usable` - The amount of usable space this buffer needs
    fn alloc_buffer(&self, usable: usize) -> DmaBuffer {
        // allocate an aligned buffer with a block of slack for our pad region
        self.file
            .alloc_dma_buffer(align_up(usable, self.alignment) + self.alignment)
    }

    /// Pad our current buffer up to an aligned length so it can be written with O_DIRECT
    ///
    /// Returns the aligned length to write.
    fn pad_buffer(&mut self) -> usize {
        // get our staged length and alignment before we borrow our buffer mutably
        let buff_pos = self.buff_pos;
        let alignment = self.alignment;
        // pad our staged data up to an aligned length
        pad_region(self.buffer.as_bytes_mut(), buff_pos, alignment)
    }

    /// Write our current buffer to our WAL via a background task
    ///
    /// Infallible by design: the write itself runs on a detached task, and an error it hits is
    /// recorded in our flush state for [`StreamWriter::check_error`] to surface. Nothing here
    /// can fail before that task is spawned, so returning a `Result` only invited its callers
    /// to unwrap one that was never an error ([Resolved #16](../../../../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// # Arguments
    ///
    /// * `new_usable` - The amount of usable space our next buffer needs
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn write(&mut self, new_usable: usize) {
        // if we have nothing staged then just make sure our buffer is big enough
        if self.buff_pos == 0 {
            // grow our buffer if it can't fit our next write
            if self.usable() < new_usable {
                self.buffer = self.alloc_buffer(new_usable);
            }
            return;
        }
        // back-pressure: if at capacity, await the oldest pending write
        self.flush_oldest_write().await;
        // pad our staged data up to an aligned length
        let padded = self.pad_buffer();
        // allocate our next buffer
        let mut buff = self.alloc_buffer(new_usable);
        // swap our new buffer with our old one
        std::mem::swap(&mut self.buffer, &mut buff);
        // trim our buffer down to the aligned region we wrote data too
        buff.trim_to_size(padded);
        // get a local copy of our file, position, and shard channel
        let file = self.file.clone();
        let pos = self.file_pos;
        let shard_local_tx = self.shard_local_tx.clone();
        let state = self.state.clone();
        let durability = self.durability;
        // get the offset one past the region we are about to write
        let end = pos + padded as u64;
        // O_DIRECT requires both our offset and our length to be block aligned
        debug_assert_eq!(pos as usize % self.alignment, 0, "unaligned write offset");
        debug_assert_eq!(padded % self.alignment, 0, "unaligned write length");
        // track this write so our watermark only advances over contiguous completions
        self.state.borrow_mut().on_start(end);
        // and its device's pace, once its table's map has one, which counts it as Standard I/O (F175)
        self.learn_pace();
        // spawn the write as a background task
        let handle = glommio::spawn_local(async move {
            // write this data to disk and tell our shard when its done
            write_helper::<D>(file, buff, pos, end, state, durability, shard_local_tx).await
        })
        .detach();
        self.pending_writes.push_back(handle);
        // increment our file position past the region we just wrote
        self.file_pos = end;
        // reset our buff position
        self.buff_pos = 0;
        // hand the width this buffer held over to the next one, and start measuring again
        //
        // carrying it rather than keeping a high water mark is what makes the sizing decay: a
        // buffer that happened to hold one wide record sizes its successor and nothing after it
        self.widest_flushed = self.widest_staged;
        self.widest_staged = 0;
    }

    /// Make room for a record that has to start at a record boundary, and skip to one
    ///
    /// The buffer starts at a block boundary, so a record staged at a [`RECORD_ALIGN`] offset of
    /// it lies at one in the file and in the buffer a reader reads it back into. A skip ahead of
    /// it is staged here and counted as consumed, so [`Self::consume`] is given the record's
    /// size alone.
    ///
    /// # Arguments
    ///
    /// * `size` - The size of the record, its size and checksum included
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn prep_record(&mut self, size: usize) -> &mut [u8] {
        // make room for the record and the widest skip it could need, flushing if there is none
        let _ = self.prep(size + RECORD_PAD_MAX).await;
        // a buffer just flushed starts at a boundary, so only a partly filled one skips
        let buff_pos = self.buff_pos;
        self.buff_pos += skip_region(self.buffer.as_bytes_mut(), buff_pos);
        // hand back the record's own room, at the boundary
        &mut self.buffer.as_bytes_mut()[self.buff_pos..self.buff_pos + size]
    }

    /// Make sure we have enough space to fully store this next write
    ///
    /// # Arguments
    ///
    /// * `size` - The size to prep for
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn prep(&mut self, size: usize) -> &mut [u8] {
        // if we don't have enough usable space then write our current buffer out
        if self.usable() < size + self.buff_pos {
            // we won't have enough space to write this new data to out buffer so get a new one
            // make this new buffer big enough to batch several writes of this size
            let new_usable = self.staging_target(size);
            // write but not sync our current buffer to disk
            self.write(new_usable).await;
        }
        // remember this record so the buffer after this one is sized to batch records like it
        self.widest_staged = std::cmp::max(self.widest_staged, size);
        // get a mutable ref to our buffer
        &mut self.buffer.as_bytes_mut()[self.buff_pos..self.buff_pos + size]
    }

    /// Consume some data from our buffer
    ///
    /// # Arguments
    ///
    /// * `size` - The number of bytes that have been consumed
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn consume(&mut self, size: usize) {
        // increment our buffer position by the amount of data consumed
        self.buff_pos += size;
        // if we have consumed all of our usable space then write it to disk
        if self.usable() <= self.buff_pos {
            // write but not sync our current buffer to disk
            self.write(self.staging_target(0)).await;
        }
    }

    /// Get the current flushed position for this stream writer
    ///
    /// Every byte below this offset has been written to disk. This comes from state
    /// shared with our detached write tasks rather than from a message, so it is
    /// correct the instant an IO completes.
    pub fn get_flushed_pos(&mut self) -> u64 {
        self.state.borrow().durable_pos(self.durability)
    }

    /// Fill in the durability stages for a response that has just been released
    ///
    /// The four phases between a commit returning and its response coming back are
    /// intervals of the intent log rather than properties of a query, so they are looked up
    /// here by the offset the response parked at instead of being stamped as they happen.
    ///
    /// # Arguments
    ///
    /// * `stamps` - The stamps to fill in, already carrying their commit offset
    #[cfg(feature = "stage-profile")]
    pub fn fill_durability(&self, stamps: &mut StageStamps) {
        // find the write that carried this response
        let state = self.state.borrow();
        let Some(window) = state.window_for(stamps.commit_pos()) else {
            // this writes window has already aged out of our bounded timeline, so say we do
            // not know rather than filling in a number we would be guessing at
            stamps.set_window_missing(true);
            return;
        };
        // record when the write carrying this response was submitted
        //
        // the gap between this and `exec_done` is time the query spent staged in the DMA
        // buffer, unsubmitted, which nothing before this measured
        stamps.set_write_submitted(window.submitted);
        // record the rest of the phases, each of which a response may not have reached
        if let Some(completed) = window.completed {
            stamps.set_write_completed(completed);
        }
        if let Some(issued) = window.sync_issued {
            stamps.set_sync_issued(issued);
        }
        if let Some(synced) = window.sync_completed {
            stamps.set_sync_completed(synced);
        }
    }

    /// Whether any of our background IO tasks has ever failed
    ///
    /// Stays true once it is, whether or not the error has been taken by [`Self::check_error`].
    pub fn failed(&self) -> bool {
        self.state.borrow().failed()
    }

    /// Make the next write or fdatasync of this log fail as a device error would
    ///
    /// For the tests of what a table does with a log it can no longer write
    /// ([Resolved #122](../../../../../../docs/src/appendix/resolved/intent-log-failure.md)): the
    /// failure is reported by the same background task and through the same state a real one is.
    ///
    /// # Arguments
    ///
    /// * `fault` - Which IO fails
    #[doc(hidden)]
    pub fn inject(&mut self, fault: LogFault) {
        self.state.borrow_mut().injected = Some(fault);
    }

    /// Check if any of our background IO tasks have failed
    ///
    /// Takes the error, so a caller that swallows it will not see it again. The log stays
    /// failed after it is taken; see [`Self::failed`].
    pub fn check_error(&mut self) -> Result<(), ServerError> {
        // take any error one of our background tasks recorded
        match self.state.borrow_mut().error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Get the current unflushed position for this stream writer
    pub fn get_unflushed_pos(&self) -> u64 {
        // unflushed is our file position + buffer position
        self.file_pos + self.buff_pos as u64
    }

    /// Sync any in flight buffers to disk in a non blocking manner
    ///
    /// All writes will not be durably written until the corresponding
    /// [`ServerMsg::DataFlushed`] is recieved by this shard.
    pub async fn sync(&mut self) -> Result<(), ServerError> {
        if self.buff_pos > 0 {
            self.write(self.staging_target(0)).await;
        }
        Ok(())
    }

    /// Sync our files data, blocking until it is durably on disk
    ///
    /// Unlike [`StreamWriter::sync`] this waits: it writes our staged tail, drains
    /// every in flight write, waits out any group commit already running, and then
    /// issues its own fdatasync. On return everything ever handed to this writer is
    /// durable.
    #[instrument(name = "StreamWriter::sync_blocking", skip_all, err(Debug))]
    pub async fn sync_blocking(&mut self) -> Result<(), ServerError> {
        // a failed log cannot be made durable, and a sync that succeeded now would say it was
        if self.failed() {
            return Err(ServerError::LogFailed {
                path: self.path.clone(),
            });
        }
        // write out whatever is still staged in our buffer
        if self.buff_pos > 0 {
            self.write(self.staging_target(0)).await;
        }
        // wait for every in flight write to land
        self.drain_pending_writes().await;
        // wait out any group commit that was already running
        self.drain_pending_sync().await;
        // a write or sync that failed while we waited fails this sync too, since no fdatasync
        // after it can vouch for what it covered
        if self.failed() {
            self.check_error()?;
            return Err(ServerError::LogFailed {
                path: self.path.clone(),
            });
        }
        // sync our files data to stable storage, unless a test asked this sync to fail, counted as
        // Standard I/O on its device while it is in flight (F175)
        let injected = self.state.borrow_mut().take_injected(LogFault::Sync);
        self.learn_pace();
        let pace = FlushState::count_io(&self.state);
        let io = pace.as_ref().map(|(pace, slot)| pace.io(*slot, LatencyLevel::Standard, IoKind::Write));
        let synced = match injected {
            Some(error) => Err(error.into()),
            None => self.file.fdatasync().await,
        };
        drop(io);
        {
            // borrow our shared flush state
            let mut flush_state = self.state.borrow_mut();
            // record that everything written so far is now durable, or that this log failed
            match synced {
                Ok(()) => {
                    let written = flush_state.written_pos();
                    flush_state.mark_synced(written);
                }
                Err(error) => flush_state.record_error(error.into()),
            }
        }
        // surface any error our background tasks or this sync hit
        self.check_error()
    }

    /// Await any in flight fdatasync task
    async fn drain_pending_sync(&mut self) {
        // take the handle for any group commit currently running
        let handle = self.state.borrow_mut().sync_handle.take();
        // wait for it to finish so its result lands in our shared state
        if let Some(handle) = handle {
            handle.await;
        }
    }

    /// Rename our current backing file and start writing to a new one
    ///
    /// # Arguments
    ///
    /// * `inactive_path` - The path to rename our current backing file to
    #[instrument(name = "StreamWriter::refresh", skip_all, err(Debug))]
    pub async fn refresh(&mut self, rename_to: &PathBuf) -> Result<u64, ServerError> {
        // flush this intent log
        self.sync_blocking().await?;
        // get the offset one past everything we ever wrote to this file
        //
        // sync_blocking just made all of it durable, so this is the right watermark
        // to report. reading our flushed watermark here would report a stale value,
        // since the completions that advance it may not have been observed yet
        let flushed_pos = self.get_unflushed_pos();
        // rename our old intent log
        glommio::io::rename(&self.path, &rename_to).await?;
        // get our parent dir and sync it so this rename is durable
        if let Some(parent) = rename_to.parent() {
            // open our parent dir
            let dir = glommio::io::Directory::open(parent).await?;
            // fsync the parent directory to ensure the rename is durable
            dir.sync().await?;
            // close our now durably synced parent dir
            dir.close().await?;
        }
        // open this file
        // don't open with append or new writes will overwrite old ones
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .dma_open(&self.path)
            .await?;
        // replace our old file with out new one
        let old_file = std::mem::replace(&mut self.file, Rc::new(file));
        // get a buffer to write
        //
        // sized from what our last buffer held rather than from the floor, so a rotation does
        // not make the writer relearn the width of the rows it has been taking all along
        self.buffer = self.alloc_buffer(self.staging_target(0));
        // close our old file
        old_file.close_rc().await?;
        // reset our position counters
        self.file_pos = 0;
        self.buff_pos = 0;
        // install a fresh flush state for our new file
        //
        // positions restart at 0 in the new file, so any completion still holding the
        // old state mutates an object nothing reads rather than corrupting our watermark
        self.state = Rc::new(RefCell::new(FlushState::default()));
        Ok(flushed_pos)
    }

    /// Close this writer
    ///
    /// This fdatasyncs before closing, so a clean shutdown leaves the intent log
    /// durably on disk rather than only in the drives write cache.
    #[instrument(name = "StreamWriter::close", skip_all, err(Debug))]
    pub async fn close(mut self) -> Result<AsyncSender<ServerMsg<D>>, ServerError> {
        // wait out any group commit that was already running
        self.drain_pending_sync().await;
        // wait for every in flight write to land
        self.drain_pending_writes().await;
        // a failed log is closed as it stopped: its staged tail is not written after the hole,
        // and no fdatasync is asked to vouch for it
        // ([Resolved #122](../../../../../../docs/src/appendix/resolved/intent-log-failure.md))
        if self.failed() {
            self.file.close_rc().await?;
            return Ok(self.shard_local_tx);
        }
        // write out whatever is still staged in our buffer
        if self.buff_pos > 0 {
            self.write(self.staging_target(0)).await;
            self.drain_pending_writes().await;
        }
        // sync our files data to stable storage before we let go of it
        self.file.fdatasync().await?;
        self.file.close_rc().await?;
        Ok(self.shard_local_tx)
    }
}
