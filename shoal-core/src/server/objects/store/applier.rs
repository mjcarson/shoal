//! A rotational slice's applies, issued a batch at a time in parts, each batch bounded by its time
//!
//! A disk's arm does one thing at a time, and a foreground read beside applies waits for whatever
//! is in flight when it arrives. X7 put the order to the lab's disks: applies one at a time in
//! offset order finished no sooner than as they arrived, while a whole batch in flight was ordered
//! by the block layer and the disk's own queue and kept its offer, and a read's p99 rose with the
//! batch ([X7](../../../../../docs/src/object-storage/device-store-hdd.md#10-reads-and-stages-beside-applies)).
//! So a disk's applies are deferred here, issued a batch at a time with every apply of a part of it
//! in flight at once, in no order of their own, and the batch is bounded by the time a disk takes
//! to apply it ([F91](../../../../../docs/src/features/rotational-devices.md)).
//!
//! A batch is issued in parts, measured as it goes: its first apply alone, then each part as many
//! as what is left of the bound holds at what an apply of the part before took. So what an apply
//! costs now is seen before a batch grows past one, and nothing the batches before it cost sizes
//! it: a batch sized by a reckoning of them ran many bounds long after cheap applies
//! ([item 456](../../../../../docs/src/appendix/resolved/apply-batch-held-to-its-bound.md)).
//!
//! # Invariants
//!
//! **A batch runs past its bound by no more than its last part misjudged.** Its first part is one
//! apply, each part after it fits what is left of the bound at what the part before took an apply,
//! and nothing is carried from one batch to the next.
//!
//! **A read waits for at most one batch.** A batch is issued only once the slice has no foreground
//! request in flight, or once one bound has passed waiting for that, so a read that arrives while a
//! batch is in flight is not followed by another until it is answered, and applies are never held
//! back past one bound a batch. A batch's parts follow each other inside its bound and count as one
//! batch.
//!
//! **An apply is the same apply.** A batch runs the slice's own apply for each of its chunks, each
//! under its chunk's lock, so everything S6 says of an apply holds of one in a batch; a batch only
//! decides when.
//!
//! **Nothing waits to fill a batch.** Whatever is pending when the slice is free is issued, and
//! what arrives while a part runs goes in the batch's later parts, so an idle disk applies at once
//! and a busy one gathers its batches while the last is in flight.

use std::collections::VecDeque;
use std::rc::{Rc, Weak};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::channel::{mpsc, oneshot};
use futures::StreamExt;
use glommio::TaskQueueHandle;

use super::chunk::ChunkId;
use super::slice::Slice;
use super::StoreError;
use crate::shared::objects::Label;

/// The most applies one batch takes in all its parts, X7's largest batch measured
pub const MAX_BATCH: usize = 128;

/// The applies the first part of a batch takes: one alone, so what an apply costs now is seen
/// before a second is issued, whatever the batches before it cost (item 456)
pub const FIRST_PART: usize = 1;

/// How often the applier looks whether the slice's foreground is done
const IDLE_POLL: Duration = Duration::from_millis(1);

/// One apply waiting for its batch, and where its answer goes
pub struct Pending {
    /// The chunk
    pub id: ChunkId,
    /// The label its committed write makes
    pub label: Label,
    /// Where its answer goes
    pub reply: oneshot::Sender<Result<(), StoreError>>,
}

/// A rotational slice's applier: where its applies are sent to wait for their batch
#[derive(Clone)]
pub struct Applier {
    /// Where an apply is sent
    sender: mpsc::UnboundedSender<Pending>,
}

impl Applier {
    /// Start the applier of a slice, on the queue applies run on
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice, held weakly so a closed slice ends its applier
    /// * `queue` - The queue its applies run on, or the current one
    #[must_use]
    pub fn start(slice: &Rc<Slice>, queue: Option<TaskQueueHandle>) -> Self {
        let (sender, receiver) = mpsc::unbounded();
        let task = run(Rc::downgrade(slice), receiver, queue);
        // on the apply queue where there is one, so a batch runs below the foreground
        let spawned = match queue {
            Some(queue) => glommio::spawn_local_into(task, queue).map(glommio::Task::detach),
            None => Ok(glommio::spawn_local(task).detach()),
        };
        if let Err(error) = spawned {
            tracing::event!(tracing::Level::ERROR, msg = "a rotational slice's applier did not start", %error);
        }
        Applier { sender }
    }

    /// Send an apply to wait for its batch, answered once it has run
    ///
    /// # Arguments
    ///
    /// * `id` - The chunk
    /// * `label` - The label its committed write makes
    ///
    /// # Errors
    ///
    /// The apply's own refusal, or one naming a slice that closed before its batch ran; its record
    /// stays, for the next start's decide poll.
    pub async fn apply(&self, id: ChunkId, label: Label) -> Result<(), StoreError> {
        let (reply, answer) = oneshot::channel();
        self.sender
            .unbounded_send(Pending { id, label, reply })
            .map_err(|_| closed())?;
        answer.await.unwrap_or_else(|_| Err(closed()))
    }
}

/// The refusal of an apply whose slice closed before its batch ran
fn closed() -> StoreError {
    StoreError::Invalid("the slice closed before its apply's batch ran; its record stays".to_string())
}

/// How many applies the next part of a batch takes: [`FIRST_PART`] for its first, and after it as
/// many as what is left of the bound holds at what an apply of the part before took, none once
/// that holds none, and [`MAX_BATCH`] at most
///
/// # Arguments
///
/// * `left` - What is left of the batch's bound
/// * `seen` - What one apply of the part before took, or none for a batch's first part
#[must_use]
pub fn part_size(left: Duration, seen: Option<Duration>) -> usize {
    // the first part one apply alone, whatever the batches before it cost
    let Some(per) = seen else {
        return FIRST_PART;
    };
    // after it what is left holds at what an apply was just seen to take, a free one a microsecond
    let per = per.as_micros().max(1);
    usize::try_from(left.as_micros() / per)
        .unwrap_or(MAX_BATCH)
        .min(MAX_BATCH)
}

/// Take every apply already sent into those pending, without waiting
///
/// # Arguments
///
/// * `receiver` - Where applies arrive
/// * `pending` - The applies waiting for their batch
fn gather(receiver: &mut mpsc::UnboundedReceiver<Pending>, pending: &mut VecDeque<Pending>) {
    // every one already sent, in arrival order
    while let Ok(Some(more)) = receiver.try_next() {
        pending.push_back(more);
    }
}

/// Take a batch's next part from the applies pending: as many as it is sized for, in arrival
/// order, and no more than the budget can draw for at once past the first
///
/// # Arguments
///
/// * `open` - The slice
/// * `pending` - The applies waiting for their batch
/// * `size` - The most the part takes
fn take_part(open: &Slice, pending: &mut VecDeque<Pending>, size: usize) -> Vec<Pending> {
    let mut part = Vec::with_capacity(size.min(pending.len()));
    let mut bytes = 0u64;
    let room = open.batch_room();
    while part.len() < size {
        // the next as it arrived, until none is pending
        let Some(next) = pending.front() else {
            break;
        };
        // what the budget can draw for at once, the first taken whatever it draws
        let needs = open.apply_bytes(&next.id, next.label);
        if !part.is_empty() && bytes.saturating_add(needs) > room {
            break;
        }
        bytes = bytes.saturating_add(needs);
        if let Some(next) = pending.pop_front() {
            part.push(next);
        }
    }
    part
}

/// Issue a part of a batch whole, every apply of it in flight at once on the apply queue, and
/// answer each once all are done
///
/// Answers how many it issued and what the part took.
///
/// # Arguments
///
/// * `open` - The slice
/// * `part` - The part's applies
/// * `queue` - The queue its applies run on
async fn issue_part(open: &Rc<Slice>, part: Vec<Pending>, queue: Option<TaskQueueHandle>) -> (usize, Duration) {
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(part.len());
    let mut replies = Vec::with_capacity(part.len());
    for Pending { id, label, reply } in part {
        // each the slice's own apply under its chunk's lock, on the apply queue where there is one
        let open = open.clone();
        let task = async move { open.apply_now(id, label).await };
        let spawned = match queue {
            Some(queue) => glommio::spawn_local_into(task, queue),
            None => Ok(glommio::spawn_local(task)),
        };
        match spawned {
            Ok(task) => {
                tasks.push(task);
                replies.push(reply);
            }
            Err(error) => {
                let _ = reply.send(Err(StoreError::Invalid(format!("an apply could not be spawned: {error}"))));
            }
        }
    }
    // every one in flight at once, the most a part issued kept for a test
    let issued = tasks.len();
    open.state()
        .apply_part_peak
        .fetch_max(issued as u64, Ordering::Relaxed);
    let answers = futures::future::join_all(tasks).await;
    // each answered once the whole part is done
    for (reply, answer) in replies.into_iter().zip(answers) {
        let _ = reply.send(answer);
    }
    (issued, started.elapsed())
}

/// The applier's loop: pending applies gathered, the foreground waited out for at most one bound,
/// and a batch issued in parts inside its bound, until the slice closes
///
/// # Arguments
///
/// * `slice` - The slice, held weakly
/// * `receiver` - Where its applies arrive
/// * `queue` - The queue its applies run on
async fn run(slice: Weak<Slice>, mut receiver: mpsc::UnboundedReceiver<Pending>, queue: Option<TaskQueueHandle>) {
    let mut pending: VecDeque<Pending> = VecDeque::new();
    loop {
        // the first apply waited for, then everything already sent
        if pending.is_empty() {
            match receiver.next().await {
                Some(first) => pending.push_back(first),
                None => break,
            }
        }
        gather(&mut receiver, &mut pending);
        let Some(open) = slice.upgrade() else {
            break;
        };
        let state = open.state().clone();
        let bound = open.device().spec.apply_batch_bound();
        // the foreground first, for at most one bound, so a read waits for one batch and applies
        // for one bound
        let waiting = Instant::now();
        while !state.idle() && waiting.elapsed() < bound {
            glommio::timer::sleep(IDLE_POLL).await;
        }
        // one batch, counted once however many parts it takes, so a read waits behind it as one
        state.apply_batch_in_flight.store(1, Ordering::Release);
        state.apply_batches.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let mut taken = 0usize;
        let mut seen = None;
        loop {
            // what arrived while the part before ran joins the batch's later parts
            gather(&mut receiver, &mut pending);
            // the first apply alone, then as many as what is left of the bound holds at what an
            // apply of the part before took, and the most X7 measured in all
            let left = bound.saturating_sub(started.elapsed());
            let size = part_size(left, seen).min(MAX_BATCH - taken);
            let part = take_part(&open, &mut pending, size);
            if part.is_empty() {
                break;
            }
            taken += part.len();
            state.apply_batch_peak.fetch_max(taken as u64, Ordering::Relaxed);
            let (issued, took) = issue_part(&open, part, queue).await;
            // a part none of which could be spawned ends its batch
            if issued == 0 {
                break;
            }
            seen = Some(took / u32::try_from(issued).unwrap_or(u32::MAX));
        }
        // what the batch took, for the bound and the figures
        let took = started.elapsed();
        state.apply_batch_in_flight.store(0, Ordering::Release);
        state
            .apply_batch_longest_us
            .fetch_max(u64::try_from(took.as_micros()).unwrap_or(u64::MAX), Ordering::Relaxed);
        drop(open);
    }
    // a slice that closed answers what it never ran, whose records stay for the next start
    for left in pending {
        let _ = left.reply.send(Err(closed()));
    }
    while let Ok(Some(left)) = receiver.try_next() {
        let _ = left.reply.send(Err(closed()));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{part_size, FIRST_PART, MAX_BATCH};

    /// Drive one batch as the applier does, its parts on one arm that takes `cost` for each apply,
    /// and answer what it took and how many applies it issued
    ///
    /// # Arguments
    ///
    /// * `bound` - The batch's bound
    /// * `cost` - What every apply of it takes on the arm
    fn batch(bound: Duration, cost: Duration) -> (Duration, usize) {
        let (mut elapsed, mut taken, mut seen) = (Duration::ZERO, 0usize, None);
        loop {
            // sized as `run` sizes a part, from what is left and what the part before took
            let size = part_size(bound.saturating_sub(elapsed), seen).min(MAX_BATCH - taken);
            if size == 0 {
                break;
            }
            // one arm, so a part takes its applies one after the other
            let took = cost * u32::try_from(size).expect("a part is at most 128");
            elapsed += took;
            taken += size;
            seen = Some(took / u32::try_from(size).expect("a part is at most 128"));
        }
        (elapsed, taken)
    }

    /// A batch's first part is one apply whatever its bound, and each part after it what is left of
    /// the bound holds at what an apply of the part before took, none once that holds none and the
    /// most X7 measured at most
    #[test]
    fn a_part_is_what_is_left_of_its_bound() {
        // the first part one apply, however long or short the bound
        assert_eq!(part_size(Duration::from_secs(10), None), FIRST_PART);
        assert_eq!(part_size(Duration::ZERO, None), FIRST_PART);
        // after it what is left holds at what an apply took
        assert_eq!(part_size(Duration::from_millis(90), Some(Duration::from_millis(10))), 9);
        assert_eq!(part_size(Duration::from_millis(100), Some(Duration::from_millis(40))), 2);
        // none once what is left holds none
        assert_eq!(part_size(Duration::from_millis(5), Some(Duration::from_millis(10))), 0);
        assert_eq!(part_size(Duration::ZERO, Some(Duration::from_millis(1))), 0);
        // the most X7 measured at most, a free apply taken as a microsecond
        assert_eq!(part_size(Duration::from_secs(10), Some(Duration::from_micros(1))), MAX_BATCH);
        assert_eq!(part_size(Duration::from_millis(100), Some(Duration::ZERO)), MAX_BATCH);
    }

    /// A batch issued in parts ends within its bound and one apply at any cost of an apply, from a
    /// microsecond to the bound itself, after a batch of cheap applies as after none, and stops
    /// short only where one more apply would not fit or at the most X7 measured
    #[test]
    fn a_batch_of_parts_holds_its_bound_at_any_cost() {
        let bound = Duration::from_millis(100);
        for micros in [1u64, 7, 90, 999, 3_333, 10_000, 24_999, 50_001, 99_999, 100_000, 250_000] {
            let cost = Duration::from_micros(micros);
            // a batch of applies that cost almost nothing first, as item 456's test had
            let (cheap, cheap_taken) = batch(bound, Duration::from_micros(1));
            assert!(cheap <= bound && cheap_taken == MAX_BATCH, "{cheap:?} for {cheap_taken}");
            // then one at the dearer cost, held to its bound and one apply
            let (took, taken) = batch(bound, cost);
            assert!(took <= bound + cost, "a batch at {cost:?} an apply took {took:?}");
            assert!(taken >= 1, "a batch at {cost:?} an apply issued none");
            // and filled as far as one more apply would not fit
            assert!(
                taken == MAX_BATCH || bound.saturating_sub(took) < cost,
                "a batch at {cost:?} an apply stopped at {taken} with {:?} left",
                bound.saturating_sub(took)
            );
        }
    }
}
