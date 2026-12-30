//! The holder's journal: a log written ahead with zeros and overwritten, one sync a batch
//!
//! X8's journal (`shoal-spike-small/src/holder/journal.rs`), which is X6's way
//! ([X6](../../../docs/src/object-storage/device-store-ssd.md#2-the-journal)): a file written ahead to
//! its length once, so a record overwrites blocks already allocated and its sync commits no metadata;
//! each lane writing its own record; and one committer syncing whatever writes have completed, so a
//! sync covers every record written since the last. It keeps F60's rule: a record is durable only
//! through a flush that began after its write completed. [`Committer`] is copied as it is.
//!
//! [`Ring`] is changed from X8's. X8 applied a stage when its driver asked and never wrapped onto
//! one not yet applied; a lane record is applied in the background, so the ring is a log: a take
//! waits until the tail has freed room ([`Ring::take`]), and the tail passes a record only once the
//! applier has applied and synced it ([`Ring::release`]). So a record is never overwritten before
//! the chunk holds it durably, and a write that finds the log full is the holder's back-pressure,
//! counted.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use futures::channel::{mpsc, oneshot};
use futures::StreamExt;
use glommio::io::DmaFile;
use glommio::Task;

use crate::wire::{WriteHead, BLOCK};

/// The magic a lane record's block opens with
pub const RECORD_MAGIC: [u8; 8] = *b"X24REC\0\0";

/// Where a record sits in the journal
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    /// Its place in the log, counted from the first byte the journal ever took; never reused
    pub start: u64,
    /// Its offset in the journal's file
    pub at: u64,
    /// Its length
    pub len: u64,
}

/// Where a journal's offsets come from: a log a record never straddles the end of, whose tail is
/// its oldest record not yet released
///
/// Takes are served in the order they were asked, so a large record waiting for room is never
/// passed over by smaller ones that would fit. A take is never dropped while it waits: the holder's
/// lanes await it to its end, and a dropped ticket would hold every later take back.
pub struct Ring {
    /// The length it wraps at
    len: u64,
    /// The next place in the log
    head: Cell<u64>,
    /// Every record taken and not yet released, by its place in the log, with its length
    live: RefCell<BTreeMap<u64, u64>>,
    /// The next ticket a take is given
    tickets: Cell<u64>,
    /// The ticket whose turn it is
    serving: Cell<u64>,
    /// Takes waiting for room or for their turn
    waiters: RefCell<Vec<oneshot::Sender<()>>>,
    /// Takes that had to wait
    waits: Cell<u64>,
    /// The most bytes records not yet released have held at once
    high_water: Cell<u64>,
}

impl Ring {
    /// A journal that wraps at a length
    ///
    /// # Arguments
    ///
    /// * `len` - The length, at least the longest record any take asks for
    #[must_use]
    pub fn new(len: u64) -> Self {
        Ring {
            len,
            head: Cell::new(0),
            live: RefCell::new(BTreeMap::new()),
            tickets: Cell::new(0),
            serving: Cell::new(0),
            waiters: RefCell::new(Vec::new()),
            waits: Cell::new(0),
            high_water: Cell::new(0),
        }
    }

    /// The length the ring wraps at
    #[must_use]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether no record is held
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.live.borrow().is_empty()
    }

    /// The bytes held from the tail to the head, gaps at the end included
    #[must_use]
    pub fn in_use(&self) -> u64 {
        // the oldest record not yet released, or nothing held at all
        let head = self.head.get();
        let tail = self.live.borrow().first_key_value().map_or(head, |(start, _)| *start);
        head - tail
    }

    /// Takes that had to wait for room or for their turn
    #[must_use]
    pub fn waits(&self) -> u64 {
        self.waits.get()
    }

    /// The most bytes records not yet released have held at once
    #[must_use]
    pub fn high_water(&self) -> u64 {
        self.high_water.get()
    }

    /// Take the next run of bytes, waiting until the tail has freed room and every earlier take is
    /// served
    ///
    /// # Arguments
    ///
    /// * `len` - The run's length, which must not exceed the ring's
    ///
    /// # Panics
    ///
    /// When the run is longer than the ring or empty, which the holder refuses at its start.
    pub async fn take(&self, len: u64) -> Slot {
        assert!(len > 0 && len <= self.len, "a record of {len} bytes fits a ring of {}", self.len);
        // a ticket, so takes are served in the order they were asked
        let ticket = self.tickets.get();
        self.tickets.set(ticket + 1);
        let mut waited = false;
        loop {
            // on its turn a take is placed if the tail has left room for it
            if self.serving.get() == ticket {
                if let Some(slot) = self.place(len) {
                    self.serving.set(ticket + 1);
                    // the next ticket may fit as well
                    self.wake();
                    return slot;
                }
            }
            // otherwise it waits for a release or for the take before it, counted once
            if !waited {
                self.waits.set(self.waits.get() + 1);
                waited = true;
            }
            let (waiter, woken) = oneshot::channel();
            self.waiters.borrow_mut().push(waiter);
            let _ = woken.await;
        }
    }

    /// Place a record at the head if the tail has left room for it
    ///
    /// # Arguments
    ///
    /// * `len` - The record's length
    fn place(&self, len: u64) -> Option<Slot> {
        let head = self.head.get();
        let offset = head % self.len;
        // a record never straddles the end; one that would starts again at the front
        let start = if offset + len > self.len {
            head + (self.len - offset)
        } else {
            head
        };
        let end = start + len;
        // the tail is the oldest record not yet released, or the new one's own start when none is
        // held, since nothing before it is anyone's
        let tail = self.live.borrow().first_key_value().map_or(start, |(at, _)| *at);
        if end - tail > self.len {
            return None;
        }
        // the record is the head's, and held until it is released
        self.head.set(end);
        self.live.borrow_mut().insert(start, len);
        self.high_water.set(self.high_water.get().max(end - tail));
        Some(Slot {
            start,
            at: start % self.len,
            len,
        })
    }

    /// Release a record once it is applied and synced, so the tail may pass it
    ///
    /// Records may be released in any order; the tail passes only the oldest held, so the room of a
    /// record released early is free once every record before it is released too.
    ///
    /// # Arguments
    ///
    /// * `start` - The record's place in the log, as its slot names it
    pub fn release(&self, start: u64) {
        // the record is no longer held, and every waiting take looks again
        let released = self.live.borrow_mut().remove(&start);
        debug_assert!(released.is_some(), "a record is released once");
        self.wake();
    }

    /// Wake every waiting take, so each looks for its turn and its room again
    fn wake(&self) {
        // taken out first, so no borrow is held while a waiter is told
        let waiters = std::mem::take(&mut *self.waiters.borrow_mut());
        for waiter in waiters {
            let _ = waiter.send(());
        }
    }
}

/// Write a lane record's block: what a write names, at its place in the log, checking itself
///
/// W19's lane record names the slice's identity, the stripe and its allocation count, the writer
/// number, and for each block its index and label. One write's blocks share a label and are a run,
/// so the write's head names all of them. The block's tail is zeros.
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..8 | [`RECORD_MAGIC`] |
/// | 8..16 | the record's place in the log |
/// | 16..80 | the write's head ([`WriteHead`]) |
/// | 80..88 | CRC-64/NVME of bytes 0..80 |
///
/// # Arguments
///
/// * `head` - The write's head
/// * `start` - The record's place in the log
/// * `out` - The record's first block
pub fn record_block(head: &WriteHead, start: u64, out: &mut [u8]) {
    debug_assert_eq!(out.len(), BLOCK as usize, "a record block is a block");
    // the block zeroed, then the magic, the place, the head and their checksum
    out.fill(0);
    out[0..8].copy_from_slice(&RECORD_MAGIC);
    out[8..16].copy_from_slice(&start.to_le_bytes());
    out[16..80].copy_from_slice(&head.encode());
    let crc = shoal::shared::checksum::crc64(&out[0..80]);
    out[80..88].copy_from_slice(&crc.to_le_bytes());
}

/// What a committer has done: its syncs and the records they covered
#[derive(Debug, Default)]
pub struct Syncs {
    /// Syncs issued
    pub syncs: Cell<u64>,
    /// Records those syncs covered, together
    pub records: Cell<u64>,
}

/// A committer that syncs a file for every batch of writes that completed before it began
pub struct Committer {
    /// Where a write that completed asks to be made durable
    tx: RefCell<Option<mpsc::UnboundedSender<oneshot::Sender<()>>>>,
    /// The committer's task
    task: RefCell<Option<Task<()>>>,
    /// Its syncs, counted as it makes them
    pub counts: Rc<Syncs>,
}

impl Committer {
    /// Start a committer for a file
    ///
    /// # Arguments
    ///
    /// * `file` - The file it syncs
    #[must_use]
    pub fn start(file: Rc<DmaFile>) -> Rc<Committer> {
        let (tx, mut rx) = mpsc::unbounded::<oneshot::Sender<()>>();
        let counts = Rc::new(Syncs::default());
        let counted = counts.clone();
        let task = glommio::spawn_local(async move {
            // one sync for everything that has completed, then the next batch; it waits on the
            // channel, so it never syncs with nothing new to make durable
            while let Some(first) = rx.next().await {
                let mut batch = vec![first];
                while let Ok(Some(more)) = rx.try_next() {
                    batch.push(more);
                }
                file.fdatasync().await.expect("the journal is synced");
                counted.syncs.set(counted.syncs.get() + 1);
                counted.records.set(counted.records.get() + batch.len() as u64);
                for waiter in batch {
                    let _ = waiter.send(());
                }
            }
        });
        Rc::new(Committer {
            tx: RefCell::new(Some(tx)),
            task: RefCell::new(Some(task)),
            counts,
        })
    }

    /// Wait until a write that has completed is durable
    pub async fn durable(&self) {
        let (waiter, done) = oneshot::channel();
        self.tx
            .borrow()
            .as_ref()
            .expect("the committer runs")
            .unbounded_send(waiter)
            .expect("the committer listens");
        done.await.expect("the committer answers");
    }

    /// Stop the committer once every write asked of it is durable
    pub async fn stop(&self) {
        self.tx.borrow_mut().take();
        let task = self.task.borrow_mut().take();
        if let Some(task) = task {
            task.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// Poll a future once, with a waker that does nothing
    ///
    /// # Arguments
    ///
    /// * `future` - The future
    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        future.poll(&mut context)
    }

    /// Take a run that must be placed at once
    ///
    /// # Arguments
    ///
    /// * `ring` - The ring
    /// * `len` - The run's length
    fn take_now(ring: &Ring, len: u64) -> Slot {
        let mut take = Box::pin(ring.take(len));
        match poll_once(take.as_mut()) {
            Poll::Ready(slot) => slot,
            Poll::Pending => panic!("a take of {len} waited"),
        }
    }

    /// A record never straddles the ring's end, every offset is where the last record ended or the
    /// front, and a record released at once leaves the whole ring free
    #[test]
    fn a_ring_wraps_whole_records() {
        let ring = Ring::new(1 << 20);
        let mut expected = 0;
        for len in [4096u64, 8192, 4096 + (256 << 10), 4096 + (64 << 10)].iter().cycle().take(200) {
            let slot = take_now(&ring, *len);
            if expected + len > 1 << 20 {
                assert_eq!(slot.at, 0, "a record that would cross the end starts at the front");
            } else {
                assert_eq!(slot.at, expected);
            }
            assert!(slot.at + len <= 1 << 20);
            assert_eq!(slot.at % 4096, 0, "every record starts on a block");
            expected = slot.at + len;
            ring.release(slot.start);
            assert!(ring.is_empty());
        }
        assert_eq!(ring.waits(), 0);
    }

    /// The tail passes released records only in order: a record released out of order frees its
    /// room once every record before it is released
    #[test]
    fn the_tail_passes_released_records_in_order() {
        let ring = Ring::new(16 * 4096);
        let first = take_now(&ring, 4 * 4096);
        let second = take_now(&ring, 4 * 4096);
        let third = take_now(&ring, 4 * 4096);
        assert_eq!(ring.in_use(), 12 * 4096);
        // the second released first moves nothing, since the first still holds the tail
        ring.release(second.start);
        assert_eq!(ring.in_use(), 12 * 4096);
        // the first released lets the tail pass both, to the third
        ring.release(first.start);
        assert_eq!(ring.in_use(), 4 * 4096);
        ring.release(third.start);
        assert_eq!(ring.in_use(), 0);
        assert_eq!(ring.high_water(), 12 * 4096);
    }

    /// A take that finds the ring full waits until a release frees its room, and a later take that
    /// would fit waits behind it
    #[test]
    fn a_take_waits_for_a_release() {
        let ring = Ring::new(16 * 4096);
        let first = take_now(&ring, 8 * 4096);
        let second = take_now(&ring, 6 * 4096);
        // twelve blocks cannot fit in the two left, and the ring starts nothing past its end
        let mut large = Box::pin(ring.take(12 * 4096));
        assert!(poll_once(large.as_mut()).is_pending());
        // a small take that would fit in the two left waits its turn behind the large one
        let mut small = Box::pin(ring.take(4096));
        assert!(poll_once(small.as_mut()).is_pending());
        assert_eq!(ring.waits(), 2);
        // releasing the second frees nothing at the tail, so the large take still waits
        ring.release(second.start);
        assert!(poll_once(large.as_mut()).is_pending());
        assert!(poll_once(small.as_mut()).is_pending());
        // releasing the first frees the whole ring: the large take goes to the front
        ring.release(first.start);
        let Poll::Ready(placed) = poll_once(large.as_mut()) else {
            panic!("the large take was placed once the tail passed");
        };
        assert_eq!(placed.at, 0, "the gap at the end was skipped");
        let Poll::Ready(after) = poll_once(small.as_mut()) else {
            panic!("the small take followed the large one");
        };
        assert_eq!(after.at, 12 * 4096);
        assert_eq!(ring.waits(), 2, "each take that waited is counted once");
    }

    /// A record block carries its head and place, and checks itself
    #[test]
    fn a_record_block_checks_itself() {
        let head = WriteHead::new(3, 9, 4, 2, crate::wire::Label::new(7, 11));
        let mut block = vec![0xFFu8; BLOCK as usize];
        record_block(&head, 1 << 33, &mut block);
        assert_eq!(&block[0..8], &RECORD_MAGIC);
        assert_eq!(u64::from_le_bytes(block[8..16].try_into().expect("eight")), 1 << 33);
        assert_eq!(WriteHead::decode(&block[16..80]), Ok(head));
        let crc = u64::from_le_bytes(block[80..88].try_into().expect("eight"));
        assert_eq!(crc, shoal::shared::checksum::crc64(&block[0..80]));
        assert!(block[88..].iter().all(|byte| *byte == 0), "the tail is zeros");
    }
}
