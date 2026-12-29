//! What every shard of a node shares for a scan's pages
//! ([F118](../../../docs/src/features/scan-budget.md),
//! [F119](../../../docs/src/features/scan-pacing.md))
//!
//! A scan's page can be read on any shard of a node, so what bounds a node's scans together lives
//! here, made once at the node's start and handed to every shard: the scan budget every page's
//! buffers are drawn from, and the pace of every device a table's archives are on.
//!
//! A table's archives share a device with its WAL and with every get's partition read, so a scan
//! that read at its device's speed would queue them behind it. X12 found the shape that holds a
//! foreground's tail: a background issued only in its device's idle time, under a ceiling, where a
//! fixed rate alone was both too slow when the device was idle and too fast when it was not
//! ([S13](../../../docs/src/object-storage/isolation.md#io-on-a-slice)). So a scan's read of an
//! archive takes its bytes from its device's ceiling, and while any shard has a foreground read in
//! flight on that device from its trickle too, which a scan always gets so a device that is never
//! idle cannot starve it for ever ([W7](../../../docs/src/future-work/scans/isolation.md#device)).
//!
//! # Invariants
//!
//! **One scan budget a node**, never one a shard: the memory it bounds is the process's, and a
//! shard's share of it would let one shard's scans spill past what the node carved.
//!
//! **One pace a device**, shared by every shard of the node whose tables' archives are on it: the
//! device's time is the device's, and a pace a shard would let every shard's scans take a ceiling.
//! Its ceiling is the one the config names for every device, or else the one the kind of disk the
//! kernel says it is on takes, read once as the pace is made
//! ([O208](../../../docs/src/appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)).
//!
//! **Every byte a scan reads of an archive is taken from its device's ceiling, and from its
//! trickle too while any shard has a foreground read in flight on the device**, and since
//! [F128](../../../docs/src/features/device-time-pace.md) its device's time, at what the scans'
//! own reads have shown a byte of the device costs, from its share; a read is taken whole, before
//! it is issued, and waits only until what it takes is due.
//!
//! **At most a bound of every shard's scan reads is in flight on a device at once**, and the time
//! any one is in flight is the scans' busy time on it, which their cost a byte is learned from.
//!
//! **No read that may be waking a solid state device teaches it what a byte costs unless its wake
//! showed the device awake**
//! ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
//! [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md)): one placed after its
//! device's scans left it idle [`WAKE_GAP`] or longer with no foreground read in flight on it opens a
//! wake, and every one placed before a read of the wake ends waits for the same wake. Each is charged
//! and counted busy as any read is, but its time and bytes join the window its cost is learned from
//! only once the read that opened the wake answered within [`AWAKE_RISE`] times what its bytes were
//! learned to cost. A drive that sleeps after a tenth of a second idle takes as long to wake as a
//! disk's seek, and its scans' sparse reads would teach it that; yet a share that binds spaces its
//! reads past the gap, so a cost learned too high would hold the very reads that would unlearn it.
//!
//! **A device serves its scans' waiting takes, and their reads waiting for a place, in the order
//! they came** ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)): only
//! the head of each queue asks, and it keeps its turn through its own waits, so no page is passed
//! for ever by others asking less. A bucket grants a request only once it holds all of it, so a
//! page asking a whole burst among pages taking a credit at a time used to wait until they stopped.
//!
//! **A page nobody waits for any more takes nothing more of its device**: its waits end at once,
//! and its reader issues nothing more (item 355).
//!
//! **A foreground read is counted from before it asks its device for a byte until its last is
//! read**, on every way out, and never while its outcome waits for its shard to take it.
//!
//! # A device's gate by level ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
//!
//! **Every I/O on a table's device is counted at its level by its pace**, in its shard's slot: a get's
//! partition read and a scan's at its request's level, and a WAL's batch, an intent log's write and
//! sync, a merge and an order index's commit and merge at Standard. Bulk's are counted and hold
//! nothing back; a Standard or Critical one is counted in flight until it ends, on every way out.
//!
//! **Critical and Standard are never held**: a scan's read at either takes nothing of its device's
//! pace and no place among its Bulk reads, and is counted as the device's Standard I/O instead.
//!
//! **A solid state device is gated**: its Bulk reads are paced by nothing, up to its depth in flight,
//! while no Standard or Critical I/O has been in flight on it within its hold, and are held to their
//! floor, the device time a second at what a byte costs, at the same depth, otherwise. No I/O reads a
//! clock to be counted: the gate looks at its slots' counts as Bulk asks, and stamps the time it saw
//! any in flight, or any ended since it last looked, so an I/O that began and ended between two looks
//! shuts it for a hold from the look that saw it.
//!
//! **A rotational device keeps today's pace** whatever else uses it: its ceiling, its trickle while a
//! Standard or Critical read is in flight, and the device time (Q63).

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::budget::Budget;
use super::conf::{BulkLevel, Conf};
use super::devices::Ceiling;
use super::turns::Turns;
use crate::shared::levels::LatencyLevel;
use crate::shared::pools::Media;

/// The bytes a scan takes from its device's pace at once: one lock a credit, never one a partition
pub const CREDIT: u64 = 64 << 10;

/// How long a scan waits before it asks its device's pace again, the object store's poll: now
/// only while a foreground read holds its trickle, which an idle device ends at once (F128), and
/// while another page's take is ahead of it in its device's turn (item 355)
pub const PACE_POLL: Duration = Duration::from_millis(1);

/// How long a scan's read waits before it looks again for room among its device's reads in
/// flight, or for its turn among the reads that wait, about one read of a solid state device (F128)
pub const SLOT_POLL: Duration = Duration::from_micros(250);

/// The bytes the scans read of a device before what they cost a byte is learned again, and the
/// fewest a window learns from, so no read alone, small and slow, sets what every byte costs (F128)
pub const LEARN_BYTES: u64 = 1 << 20;

/// The most times what a byte cost in one window is counted past what it was learned to cost, so
/// one window slowed by something other than the scans' reads moves it at most 1.75 times (F128)
pub const LEARN_RISE: u64 = 4;

/// How long a solid state device's scans must have left it idle, with no foreground read in flight
/// on it, before a scan read placed on it is taken for one that may be waking it, whose time teaches
/// nothing ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
/// unless it answers as an awake device does ([`AWAKE_RISE`],
/// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
///
/// Under the gap a 970 EVO's 4 KiB reads answer in about 120 µs at their median; at 120 ms idle they
/// took 0.4 ms, and from 300 ms about 14 ms, its deepest power state's exit.
pub const WAKE_GAP: Duration = Duration::from_millis(50);

/// How many times what its bytes were learned to cost the read that opened a wake may take and still
/// show its device answered awake, so every read of the wake teaches as an awake read does
/// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
///
/// A 970 EVO's wake from its deepest power state adds about 14 ms to a read, 140 times what a 4 KiB
/// read takes awake, and from a shallower one about 0.3 ms, three times. A read awake is held to
/// twice its cost and not to its cost, so the reads a wake teaches are not only the faster half of
/// them, which would walk the cost down window by window.
pub const AWAKE_RISE: u64 = 2;

/// What a pace's ceiling or trickle holds at most: a tenth of a second's worth, so a scan that
/// waited never reads a second's worth at its device's speed, and never less than one credit
///
/// # Arguments
///
/// * `rate` - Bytes a second
#[must_use]
pub fn burst_of(rate: u64) -> u64 {
    (rate / 10).max(CREDIT)
}

/// What one scan page has done, and whether anything still waits for its answer, which the page and
/// its answer's waiter share
/// ([F128](../../../docs/src/features/device-time-pace.md),
/// [item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md))
///
/// The waiter gives a page up once it made no progress for a whole deadline, and says so here, so
/// the page stops where it waits rather than reading on with nobody to answer, holding its slot,
/// its budget and its device's time.
#[derive(Debug, Default)]
pub struct PageWatch {
    /// The steps of the page's work done so far: a chunk of a read taken, a partition handed out,
    /// an encode step taken
    progress: AtomicU64,
    /// Whether the page's waiter gave it up
    abandoned: AtomicBool,
    /// Whether whoever asked the page no longer waits for any answer to it: its client cancelled
    /// it, or its connection ended
    unasked: AtomicBool,
}

impl PageWatch {
    /// Count a step of the page's work done
    pub fn progressed(&self) {
        self.progress.fetch_add(1, Ordering::Relaxed);
    }

    /// The steps of the page's work done so far
    #[must_use]
    pub fn progress(&self) -> u64 {
        self.progress.load(Ordering::Relaxed)
    }

    /// Say the page's waiter gave it up, so it takes nothing more
    pub fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
    }

    /// Whether the page's waiter gave it up
    #[must_use]
    pub fn is_abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Acquire)
    }

    /// Say whoever asked the page waits for no answer to it any more, so it takes nothing more and
    /// is answered nothing: a cancel answers a cancelled page, and nobody hears a connection that
    /// ended ([Resolved #383](../../../docs/src/appendix/resolved/stalled-page-answered.md))
    ///
    /// A page its own waiter gave up for making no progress is abandoned and not this: its client
    /// still waits, and is told.
    pub fn unask(&self) {
        // nobody is to be answered, and the page stops where it waits
        self.unasked.store(true, Ordering::Release);
        self.abandon();
    }

    /// Whether whoever asked the page waits for no answer to it any more
    #[must_use]
    pub fn is_unasked(&self) -> bool {
        self.unasked.load(Ordering::Acquire)
    }
}

/// One page's place among the pages of scans its connection has owed: from its admission until its
/// answer's last frame is written, its answer dropped, its client's cancel of it read, or its
/// connection gone, whichever is first
///
/// A connection may owe at most [`SCAN_PAGES_A_CONNECTION`](crate::shared::protocol::scan::SCAN_PAGES_A_CONNECTION)
/// pages, so it can hold no more than that many pages' answers of the scan budget unwritten
/// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md)). The place rides
/// the page's answer beside its draws and is given back once, explicitly by a cancel or a connection's
/// end, or as the last holder drops it.
#[derive(Debug)]
pub struct OwedPage {
    /// The connection's count of the pages it owes
    count: Arc<AtomicU64>,
    /// Whether this page's place was given back
    released: AtomicBool,
}

impl OwedPage {
    /// Take a place among a connection's owed pages, if it owes fewer than it may
    ///
    /// # Arguments
    ///
    /// * `count` - The connection's count of the pages it owes
    /// * `most` - The most it may owe
    #[must_use]
    pub fn take(count: &Arc<AtomicU64>, most: u64) -> Option<Arc<Self>> {
        // never past the bound, however its pages race for the last place
        let mut owed = count.load(Ordering::Acquire);
        loop {
            if owed >= most {
                return None;
            }
            match count.compare_exchange_weak(owed, owed + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(now) => owed = now,
            }
        }
        Some(Arc::new(OwedPage {
            count: count.clone(),
            released: AtomicBool::new(false),
        }))
    }

    /// Whether the place was given back
    #[must_use]
    pub fn is_released(&self) -> bool {
        self.released.load(Ordering::Acquire)
    }

    /// Give the place back, once however many times it is asked to
    pub fn release(&self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for OwedPage {
    /// Give the place back if nothing did
    fn drop(&mut self) {
        self.release();
    }
}

/// One shard's I/O on a device, on a cache line of its own, so an I/O is counted without touching any
/// other shard's line (F119, [F175](../../../docs/src/features/latency-levels-at-a-device.md))
#[derive(Debug, Default)]
#[repr(align(128))]
pub struct Slot {
    /// Its Standard and Critical reads in flight: a get's partition read, a Standard scan's read
    reads: AtomicU64,
    /// Its Standard writes in flight: a WAL's batch, an intent log's write or sync, a merge
    writes: AtomicU64,
    /// Its Standard and Critical I/Os that ended, which a solid state device's gate watches move
    ended: AtomicU64,
    /// Its I/Os counted at each level, Critical's, Standard's and Bulk's
    counted: [AtomicU64; 3],
}

/// What an I/O on a device is, which decides what it holds back (F175)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoKind {
    /// A read: a rotational device's trickle binds while a Standard or Critical one is in flight
    Read,
    /// A write or a sync, or a merge or an index's commit, whose writes it covers
    Write,
}

/// Where a level's count lies among a slot's: Critical's first, then Standard's, then Bulk's
///
/// # Arguments
///
/// * `level` - The level
const fn level_index(level: LatencyLevel) -> usize {
    // in the order the levels rank
    match level {
        LatencyLevel::Critical => 0,
        LatencyLevel::Standard => 1,
        LatencyLevel::Bulk => 2,
    }
}

/// The level a scan's read is counted at and the shard it is read on, whose slot counts it (F175)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAt {
    /// The level of the page the read is for
    pub level: LatencyLevel,
    /// The shard it is read on, its slot on its device's pace
    pub slot: usize,
}

impl ReadAt {
    /// A Bulk read, as every scan's read was before levels, counted in a shard's slot
    ///
    /// # Arguments
    ///
    /// * `slot` - The shard it is read on
    #[must_use]
    pub const fn bulk(slot: usize) -> Self {
        ReadAt {
            level: LatencyLevel::Bulk,
            slot,
        }
    }

    /// Whether the read gives way at its device: a Bulk one's alone
    #[must_use]
    pub fn gives_way(&self) -> bool {
        self.level == LatencyLevel::Bulk
    }
}

/// One device's pace for the scans of the tables on it
/// ([F119](../../../docs/src/features/scan-pacing.md))
///
/// A ceiling every shard's scans read the device under together, a trickle they read it under
/// while a foreground read is in flight on it, and those reads, a slot a shard.
#[derive(Debug)]
pub struct TablePace {
    /// The drive, by its number: the whole disk under the volumes its paths are on, or a volume sysfs lists no
    /// disk under ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    device: u64,
    /// What every shard's scans read of it a second together
    ceiling: Ceiling,
    /// What they read of it a second while a foreground read is in flight on it
    trickle: Ceiling,
    /// The I/O in flight on it and counted by level, one slot a shard (F119, F175)
    slots: Box<[Slot]>,
    /// How long it stays shut to Bulk past the last Standard or Critical I/O in flight on it, none for
    /// a rotational device, which keeps its pace whatever else uses it
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    gate: Option<Duration>,
    /// When the pace was made, which the gate's stamp counts from
    epoch: Instant,
    /// The Standard and Critical I/Os every slot had ended when the gate last looked (F175)
    seen: AtomicU64,
    /// When the gate last saw a Standard or Critical I/O in flight, or one ended since it looked
    /// before, in nanoseconds since the pace was made, none if it never has (F175)
    busy_at: AtomicU64,
    /// Bulk's takes the gate let on unpaced (F175)
    open_takes: AtomicU64,
    /// Bulk's takes the gate held to their floor (F175), an object store's Bulk pieces' among them (F179)
    held_takes: AtomicU64,
    /// How long the last object piece served at its floor on the device took, in nanoseconds, which
    /// the next one's take from the share is estimated by; a millisecond until one has
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    floor_ns: AtomicU64,
    /// The device time every object piece served at its floor on the device took, in nanoseconds, which
    /// the share is charged with, for a test that the floor keeps to it (F179)
    floor_time: AtomicU64,
    /// The scan bytes taken while no foreground read was in flight on it
    idle_bytes: AtomicU64,
    /// The scan bytes taken from its trickle
    trickled_bytes: AtomicU64,
    /// The device's busy time a second, in nanoseconds, every shard's scans may take of it
    /// together (F128)
    share: Ceiling,
    /// What the scans' reads have shown a byte of the device costs, in picoseconds of its busy
    /// time, none until they have shown it (F128)
    cost: AtomicU64,
    /// The scans' reads in flight on it, and the busy time and bytes since its cost was last
    /// learned, which every one of them takes once as it starts and once as it ends (F128)
    busy: Mutex<Busy>,
    /// The most scan reads in flight on it at once (F128)
    reads_bound: u64,
    /// The scans' busy time on it, every read in flight counted once, in nanoseconds (F128)
    busy_ns: AtomicU64,
    /// How many times a scan asked its buckets, for a test that a read waits once (O143)
    asks: AtomicU64,
    /// The pages' takes waiting for its buckets, in the order they came (item 355)
    takes: Turns,
    /// The scan reads waiting for a place among its reads in flight, in the order they came
    /// (item 355)
    places: Turns,
    /// The scan reads that waited for a place among its reads in flight, and how long they waited
    /// together, in nanoseconds
    /// ([O155](../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
    read_waits: AtomicU64,
    /// How long the reads that waited for a place waited, in nanoseconds (O155)
    read_wait_ns: AtomicU64,
    /// The pages' takes that waited for it, behind another page's take or for its buckets (O155)
    take_waits: AtomicU64,
    /// How long the takes that waited for it waited, in nanoseconds (O155)
    take_wait_ns: AtomicU64,
    /// Whether a scan read placed after it was left idle may be waking it, whose time teaches
    /// nothing: a solid state device's, never a rotational disk's, which wakes from no idle a scan
    /// leaves it in ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
    wakes: bool,
    /// The scan reads placed on it that may have been waking it (item 467)
    woken: AtomicU64,
    /// Of them, the reads whose wake answered awake, which taught it as awake reads do
    /// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    woken_taught: AtomicU64,
}

/// Where a scan's read was placed among its device's reads, as one that may be waking the device or
/// not ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
/// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placement {
    /// On a device awake: a disk, one its scans left idle under the gap or with a foreground read in
    /// flight, or beside a read in flight placed so; what it shows teaches
    Awake,
    /// On a device its scans left idle past the gap with no foreground read in flight, when it was
    /// placed: it opens a wake, which its own time judges once it ends
    Opens(Instant),
    /// Beside a read of a wake no read of has ended, so waiting for the same wake; it teaches only if
    /// the read that opened the wake answers awake
    Beside,
}

/// The scans' reads in flight on one device, and what they have shown it costs since it was
/// last learned (F128)
#[derive(Debug)]
struct Busy {
    /// The scan reads in flight now
    in_flight: u64,
    /// Those of them that may be waking the device, whose time and bytes no window learns from
    /// unless their wake is judged awake
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
    /// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    waking: u64,
    /// Whether a read placed now may still be waiting for the device to wake: from a waking read's
    /// placement on an idle device until the first waking read ends, which the device answered awake
    /// (item 467)
    wake_open: bool,
    /// When the busy time was last added up, which while no read is in flight is when the last ended
    since: Instant,
    /// The busy time since the cost was last learned, while a read not waking the device was in
    /// flight (item 467), or a wake's reads were in a wake judged awake (item 488)
    time: Duration,
    /// The bytes read in it, by reads not waking the device or of a wake judged awake
    bytes: u64,
    /// The most scan reads that were ever in flight on it at once (item 346)
    peak: u64,
    /// Whether the last wake answered awake, by its opening read's time: none while that read is in
    /// flight ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    verdict: Option<bool>,
    /// The busy time since the wake opened while only its reads were in flight and it was not yet
    /// judged, which joins the window if it answered awake (item 488)
    wake_time: Duration,
    /// The bytes of the wake's reads that ended before its opening read, which join it likewise
    /// (item 488)
    wake_bytes: u64,
    /// How many reads those were (item 488)
    wake_ended: u64,
}

/// One of a scan's reads in flight on its device, counted until it drops: a Bulk read's bytes then
/// counted toward what a byte of the device costs (F128), a higher level's as the device's Standard I/O
/// ended (F175)
#[derive(Debug)]
pub struct ScanRead {
    /// The device's pace
    pace: Arc<TablePace>,
    /// What the read reads
    bytes: u64,
    /// How it is counted on its device
    held: Held,
}

/// How a scan's read is counted on its device (F175)
#[derive(Debug, Clone, Copy)]
enum Held {
    /// A Bulk read's place among the device's scan reads, and whether it may be waking the device, so
    /// its time and bytes teach only if its wake answered awake
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
    /// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    Place(Placement),
    /// A Standard or Critical read, in flight in its shard's slot, which takes no place and teaches
    /// nothing
    Above(usize),
}

impl Drop for ScanRead {
    /// The read is done, on every way out
    fn drop(&mut self) {
        match self.held {
            Held::Place(placement) => self.pace.end_place(self.bytes, Instant::now(), placement),
            Held::Above(slot) => self.pace.end_io(&self.pace.slots[slot % self.pace.slots.len()], IoKind::Read),
        }
    }
}

/// One I/O counted on a device at its level, in flight until it drops if it is Standard or Critical
/// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
#[derive(Debug)]
pub struct DeviceIo<'a> {
    /// The device's pace
    pace: &'a TablePace,
    /// The shard's slot it is counted in
    slot: &'a Slot,
    /// What it is, none for Bulk's, which holds nothing back and so is counted in flight nowhere
    kind: Option<IoKind>,
}

impl Drop for DeviceIo<'_> {
    /// The I/O is done
    fn drop(&mut self) {
        if let Some(kind) = self.kind {
            self.pace.end_io(self.slot, kind);
        }
    }
}

/// A foreground read in flight on a device, counted until it drops (F119): a get's partition read, at
/// its request's level since F175
pub type ForegroundRead<'a> = DeviceIo<'a>;

/// One I/O counted on a device at its level as [`DeviceIo`] counts it, holding its pace rather than
/// borrowing it, for an object request whose answer outlives the task that counted it
/// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
#[derive(Debug)]
pub struct HeldIo {
    /// The device's pace
    pace: Arc<TablePace>,
    /// The slot it is counted in
    slot: usize,
    /// What it is, none for Bulk's, which is counted in flight nowhere
    kind: Option<IoKind>,
}

impl Drop for HeldIo {
    /// The I/O is done
    fn drop(&mut self) {
        if let Some(kind) = self.kind {
            self.pace.end_io(&self.pace.slots[self.slot % self.pace.slots.len()], kind);
        }
    }
}

/// The device pace a slice's I/O is counted on, and the slot its executor counts in: a node's shards'
/// slots first, then one an object executor (F179)
#[derive(Debug, Clone)]
pub struct PaceSlot {
    /// The pace of the device the slice is on
    pub pace: Arc<TablePace>,
    /// The slot its executor counts in
    pub slot: usize,
}

impl PaceSlot {
    /// Count an I/O of the slice at its level, in flight until the guard drops if it is Standard or Critical
    ///
    /// # Arguments
    ///
    /// * `level` - The level of the request it serves
    /// * `kind` - Whether it reads or writes
    #[must_use]
    pub fn io(&self, level: LatencyLevel, kind: IoKind) -> HeldIo {
        self.pace.io_held(self.slot, level, kind)
    }
}

/// The first estimate of an object piece's time at its floor, a millisecond, until one is measured (F179)
const FIRST_FLOOR_NS: u64 = 1_000_000;

impl TablePace {
    /// A device's pace, full to start
    ///
    /// # Arguments
    ///
    /// * `device` - The device, by its number
    /// * `shards` - How many shards the node runs, a slot each
    /// * `ceiling` - What every shard's scans read of it a second together
    /// * `trickle` - What they read of it a second while a foreground read is in flight on it
    /// * `device_time` - Its busy time a second every shard's scans may take together
    /// * `device_reads` - The most scan reads in flight on it at once
    #[must_use]
    pub fn new(
        device: u64,
        shards: usize,
        ceiling: u64,
        trickle: u64,
        device_time: Duration,
        device_reads: u32,
    ) -> Self {
        // each bucket holds a tenth of a second's worth, and every shard has a slot of its own
        let share = u64::try_from(device_time.as_nanos()).unwrap_or(u64::MAX).max(1);
        TablePace {
            device,
            ceiling: Ceiling::with_burst(ceiling, burst_of(ceiling)),
            trickle: Ceiling::with_burst(trickle, burst_of(trickle)),
            slots: (0..shards.max(1)).map(|_| Slot::default()).collect(),
            gate: None,
            epoch: Instant::now(),
            seen: AtomicU64::new(0),
            busy_at: AtomicU64::new(0),
            open_takes: AtomicU64::new(0),
            held_takes: AtomicU64::new(0),
            floor_ns: AtomicU64::new(FIRST_FLOOR_NS),
            floor_time: AtomicU64::new(0),
            idle_bytes: AtomicU64::new(0),
            trickled_bytes: AtomicU64::new(0),
            share: Ceiling::with_burst(share, (share / 10).max(1)),
            cost: AtomicU64::new(0),
            busy: Mutex::new(Busy {
                in_flight: 0,
                waking: 0,
                wake_open: false,
                since: Instant::now(),
                time: Duration::ZERO,
                bytes: 0,
                peak: 0,
                verdict: None,
                wake_time: Duration::ZERO,
                wake_bytes: 0,
                wake_ended: 0,
            }),
            reads_bound: u64::from(device_reads.max(1)),
            busy_ns: AtomicU64::new(0),
            asks: AtomicU64::new(0),
            takes: Turns::default(),
            places: Turns::default(),
            read_waits: AtomicU64::new(0),
            read_wait_ns: AtomicU64::new(0),
            take_waits: AtomicU64::new(0),
            take_wait_ns: AtomicU64::new(0),
            wakes: false,
            woken: AtomicU64::new(0),
            woken_taught: AtomicU64::new(0),
        }
    }

    /// The same pace, its reads after the device was left idle taken for ones that may be waking it
    /// or not: a solid state device's are, a rotational disk's never
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
    ///
    /// # Arguments
    ///
    /// * `wakes` - Whether the device may sleep when its scans leave it idle
    #[must_use]
    pub fn with_wakes(mut self, wakes: bool) -> Self {
        self.wakes = wakes;
        self
    }

    /// Whether a scan read placed after the device was left idle is taken for one that may be
    /// waking it (item 467)
    #[must_use]
    pub fn wakes(&self) -> bool {
        self.wakes
    }

    /// The scan reads placed on the device that may have been waking it, whose time teaches only if
    /// their wake answered awake (item 467)
    #[must_use]
    pub fn wake_reads(&self) -> u64 {
        self.woken.load(Ordering::Relaxed)
    }

    /// Of the scan reads placed on the device that may have been waking it, those whose wake
    /// answered awake, which taught it as awake reads do
    /// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    #[must_use]
    pub fn wake_reads_taught(&self) -> u64 {
        self.woken_taught.load(Ordering::Relaxed)
    }

    /// The drive, by its number, or the volume where sysfs lists no disk under it (item 549)
    #[must_use]
    pub fn device(&self) -> u64 {
        self.device
    }

    /// The same pace gated by level, as a solid state device's is: its Bulk reads paced by nothing
    /// while no Standard or Critical I/O has been in flight on it within the hold, and held to their
    /// floor otherwise ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `hold` - How long it stays shut to Bulk past the last Standard or Critical I/O in flight
    #[must_use]
    pub fn with_gate(mut self, hold: Duration) -> Self {
        self.gate = Some(hold);
        self
    }

    /// How long the device stays shut to Bulk past the last Standard or Critical I/O in flight on it,
    /// none for a rotational device, which keeps its pace whatever else uses it (F175)
    #[must_use]
    pub fn gate(&self) -> Option<Duration> {
        self.gate
    }

    /// Count a foreground read in flight on the device at its level until the guard drops (F119, F175)
    ///
    /// # Arguments
    ///
    /// * `slot` - The shard's slot, its id on this node
    /// * `level` - The level of the request it reads for
    #[must_use]
    pub fn foreground(&self, slot: usize, level: LatencyLevel) -> ForegroundRead<'_> {
        // a read, as every foreground read is
        self.io(slot, level, IoKind::Read)
    }

    /// Count an I/O on the device at its level, in flight until the guard drops if it is Standard or
    /// Critical, which shuts a solid state device's gate to Bulk while it is and for a hold after
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `slot` - The shard's slot, its id on this node
    /// * `level` - The level it is counted at
    /// * `kind` - Whether it reads or writes
    #[must_use]
    pub fn io(&self, slot: usize, level: LatencyLevel, kind: IoKind) -> DeviceIo<'_> {
        // a slot past the node's shards shares another's line, which counts all the same
        let slot = &self.slots[slot % self.slots.len()];
        let kind = Self::count_io(slot, level, kind);
        DeviceIo { pace: self, slot, kind }
    }

    /// Count an I/O at its level in a slot, and in flight there if it is Standard or Critical
    ///
    /// Returns what it is counted in flight as, none for Bulk's.
    ///
    /// # Arguments
    ///
    /// * `slot` - The slot it is counted in
    /// * `level` - The level it is counted at
    /// * `kind` - Whether it reads or writes
    fn count_io(slot: &Slot, level: LatencyLevel, kind: IoKind) -> Option<IoKind> {
        slot.counted[level_index(level)].fetch_add(1, Ordering::Relaxed);
        // Bulk's holds nothing back, so nothing counts it in flight
        if level == LatencyLevel::Bulk {
            return None;
        }
        // a higher level's is in flight until it ends
        match kind {
            IoKind::Read => slot.reads.fetch_add(1, Ordering::Relaxed),
            IoKind::Write => slot.writes.fetch_add(1, Ordering::Relaxed),
        };
        Some(kind)
    }

    /// Count an I/O on the device at its level as [`TablePace::io`] does, the guard holding the pace,
    /// for an object request whose answer outlives the task that counted it
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    ///
    /// # Arguments
    ///
    /// * `slot` - The slot it is counted in: a shard's, or an object executor's past them
    /// * `level` - The level it is counted at
    /// * `kind` - Whether it reads or writes
    #[must_use]
    pub fn io_held(self: &Arc<Self>, slot: usize, level: LatencyLevel, kind: IoKind) -> HeldIo {
        // counted as `io` counts it, the guard holding the pace rather than borrowing it
        let kind = Self::count_io(&self.slots[slot % self.slots.len()], level, kind);
        HeldIo {
            pace: self.clone(),
            slot,
            kind,
        }
    }

    /// Count a Standard or Critical I/O ended, which the gate sees move at its next look (F175)
    ///
    /// # Arguments
    ///
    /// * `slot` - The shard's slot it was counted in
    /// * `kind` - Whether it read or wrote
    fn end_io(&self, slot: &Slot, kind: IoKind) {
        // ~~out of flight, then ended, so a look between the two sees it in flight~~ ended, then out of flight, so a
        // look that sees it out of flight sees it ended too, and a look between the two sees it in flight
        // ([Resolved #535](../../../docs/src/appendix/resolved/m40-review-edges.md))
        slot.ended.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        tests::step("end_io");
        match kind {
            IoKind::Read => slot.reads.fetch_sub(1, Ordering::Release),
            IoKind::Write => slot.writes.fetch_sub(1, Ordering::Release),
        };
    }

    /// How many Standard and Critical reads are in flight on the device now
    #[must_use]
    pub fn foreground_reads(&self) -> u64 {
        self.slots.iter().map(|slot| slot.reads.load(Ordering::Relaxed)).sum()
    }

    /// How many Standard writes are in flight on the device now (F175)
    #[must_use]
    pub fn writes_in_flight(&self) -> u64 {
        self.slots.iter().map(|slot| slot.writes.load(Ordering::Relaxed)).sum()
    }

    /// How many I/Os every shard has counted on the device at a level so far (F175)
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn counted(&self, level: LatencyLevel) -> u64 {
        self.slots.iter().map(|slot| slot.counted[level_index(level)].load(Ordering::Relaxed)).sum()
    }

    /// Bulk's takes the gate let on unpaced, and those it held to their floor (F175)
    #[must_use]
    pub fn gate_takes(&self) -> (u64, u64) {
        (self.open_takes.load(Ordering::Relaxed), self.held_takes.load(Ordering::Relaxed))
    }

    /// Whether an object store's Bulk piece may go on the device unpaced now: a solid state device's
    /// while its gate is open, nothing higher having been in flight on it within the hold, and a
    /// rotational device's while nothing higher is in flight on it
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn open_to_bulk(&self, now: Instant) -> bool {
        // a gated device by its gate, a disk by what is in flight on it
        if self.gate.is_some() {
            self.open(now)
        } else {
            !self.contended()
        }
    }

    /// Count one of an object store's Bulk pieces as the gate let it on, open or held to its floor, beside
    /// a scan's takes (F179)
    ///
    /// # Arguments
    ///
    /// * `open` - Whether it went unpaced
    pub fn count_take(&self, open: bool) {
        // the same two counts a scan's takes are counted in
        if open {
            self.open_takes.fetch_add(1, Ordering::Relaxed);
        } else {
            self.held_takes.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Take an object store's Bulk piece's estimated device time from the share, while its gate is shut:
    /// the time the last piece at its floor on the device took, a millisecond until one has, and never
    /// more than the share holds at once (F179)
    ///
    /// Returns what was taken, which [`TablePace::settle_floor`] settles by the time the piece took.
    ///
    /// # Errors
    ///
    /// How long to wait until the share holds it.
    pub fn take_floor(&self) -> Result<u64, Duration> {
        // the last piece's time, a burst at most, so a long piece is taken once the share is full
        let taken = self.floor_ns.load(Ordering::Relaxed).clamp(1, self.share.burst());
        self.share.take(taken)?;
        Ok(taken)
    }

    /// Settle a floor piece's take by the time it took: what it took less given back, what it took more
    /// charged, the share owing it if it holds less, at most a second's share, so a piece longer than the
    /// share's burst still costs its whole time; and its time kept as the next piece's estimate (F179)
    ///
    /// # Arguments
    ///
    /// * `taken` - What [`TablePace::take_floor`] took for it
    /// * `took` - How long it took, from its gate's passing to its answer
    pub fn settle_floor(&self, taken: u64, took: Duration) {
        let took = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX).max(1);
        // the next piece's estimate, and every floor piece's time together
        self.floor_ns.store(took, Ordering::Relaxed);
        self.floor_time.fetch_add(took, Ordering::Relaxed);
        // what it took less given back, what it took more owed
        if took < taken {
            self.share.refund(taken - took);
        } else if took > taken {
            self.share.charge(took - taken, self.share.rate());
        }
    }

    /// Give back a floor piece's take that its piece never used, since the recovery ceiling held too few
    /// of its bytes, its estimate unchanged (F179)
    ///
    /// # Arguments
    ///
    /// * `taken` - What [`TablePace::take_floor`] took for it
    pub fn refund_floor(&self, taken: u64) {
        self.share.refund(taken);
    }

    /// The time the last object piece at its floor on the device took, in nanoseconds: the next one's
    /// estimate (F179)
    #[must_use]
    pub fn floor_estimate(&self) -> u64 {
        self.floor_ns.load(Ordering::Relaxed)
    }

    /// The device time every object piece at its floor on the device took together, in nanoseconds (F179)
    #[must_use]
    pub fn floor_time(&self) -> u64 {
        self.floor_time.load(Ordering::Relaxed)
    }

    /// The device time the share holds now, in nanoseconds, below zero while a floor piece longer than
    /// its burst is still owed, for a test (F179)
    #[must_use]
    pub fn share_held(&self) -> f64 {
        self.share.held()
    }

    /// Whether any shard has a Standard or Critical read in flight on the device, which a rotational
    /// device's trickle binds while (F119)
    #[must_use]
    pub fn busy(&self) -> bool {
        self.slots.iter().any(|slot| slot.reads.load(Ordering::Relaxed) > 0)
    }

    /// Whether any shard has a Standard or Critical read or write in flight on the device (F175)
    #[must_use]
    pub fn contended(&self) -> bool {
        // acquired, so an I/O seen out of flight is seen ended by whatever reads its slot's ended after (Resolved #535)
        self.slots
            .iter()
            .any(|slot| slot.reads.load(Ordering::Acquire) > 0 || slot.writes.load(Ordering::Acquire) > 0)
    }

    /// Whether a gated device is open to Bulk now: no Standard or Critical I/O in flight on it, none
    /// ended since the gate last looked, and none seen within the hold; a device with no gate never is
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// Stamps the time whenever it sees one in flight or one ended since it last looked, so an I/O that
    /// began and ended between two looks shuts it for a hold from the look that saw it.
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn open(&self, now: Instant) -> bool {
        // a rotational device keeps its pace, and is never open
        let Some(hold) = self.gate else {
            return false;
        };
        // ~~every slot's ended, then whether any is in flight~~ whether any is in flight, then every slot's ended: an
        // I/O counts itself ended before it leaves flight, so one that ends between the two reads is seen in flight
        // or ended by this look, never by neither (Resolved #535)
        let contended = self.contended();
        #[cfg(test)]
        tests::step("open_read");
        let ended: u64 = self.slots.iter().map(|slot| slot.ended.load(Ordering::Relaxed)).sum();
        let now_ns = u64::try_from(now.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX);
        if contended || self.seen.load(Ordering::Acquire) != ended {
            // stamped before the sum it saw is published, so a look on another shard that finds that sum finds the
            // stamp too (Resolved #535); at one nanosecond at least, since none means it never saw any
            self.busy_at.fetch_max(now_ns.max(1), Ordering::Relaxed);
            #[cfg(test)]
            tests::step("open_write");
            self.seen.fetch_max(ended, Ordering::Release);
            return false;
        }
        // nothing in flight nor ended since: open if it never saw any, or once a hold has passed since
        let hold_ns = u64::try_from(hold.as_nanos()).unwrap_or(u64::MAX);
        let busy_at = self.busy_at.load(Ordering::Relaxed);
        busy_at == 0 || now_ns.saturating_sub(busy_at) >= hold_ns
    }

    /// Take a chunk of a scan's read of the device whole, or say how long until it may be taken:
    /// its device time from its share, its bytes from the ceiling, and its bytes from the trickle
    /// too while a foreground read is in flight on the device, all of it or none (F128)
    ///
    /// A chunk is at most [`Self::chunk`] bytes, so each bucket holds the whole of it once it is due.
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the chunk reads
    /// * `time` - Its device time, in nanoseconds, by what a byte has shown it costs; none until
    ///   that is learned
    ///
    /// # Errors
    ///
    /// How long to wait: until the share or the ceiling holds the chunk, or a poll while a
    /// foreground read holds the trickle, by when it may be done.
    pub fn take(&self, bytes: u64, time: u64) -> Result<(), Duration> {
        self.asks.fetch_add(1, Ordering::Relaxed);
        // a gated device: nothing taken while it is open, and its floor alone while it is shut (F175)
        if let Some(hold) = self.gate {
            return self.take_gated(bytes, time, hold);
        }
        // its share of the device's time first
        if time > 0 {
            self.share.take(time)?;
        }
        // its bytes from the ceiling, which bounds it whatever a byte costs
        if let Err(wait) = self.ceiling.take(bytes) {
            if time > 0 {
                self.share.refund(time);
            }
            return Err(wait);
        }
        // a foreground read in flight: the trickle's bytes too, given back with the rest if it has
        // none, and asked again within a poll, since the read may end sooner
        if self.busy() {
            // a chunk sized while the device was idle is past what the trickle holds whole: given
            // back and asked again at once, sized for the trickle, so it never reads past it
            if bytes > self.trickle.burst() {
                self.ceiling.refund(bytes);
                if time > 0 {
                    self.share.refund(time);
                }
                return Err(Duration::ZERO);
            }
            if let Err(wait) = self.trickle.take(bytes) {
                self.ceiling.refund(bytes);
                if time > 0 {
                    self.share.refund(time);
                }
                return Err(wait.min(PACE_POLL));
            }
            self.trickled_bytes.fetch_add(bytes, Ordering::Relaxed);
            return Ok(());
        }
        // the device idle of foreground reads: the share's and the ceiling's alone
        self.idle_bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// Take a chunk of a Bulk read of a gated device: nothing while it is open, and its device time
    /// from its share alone, its floor, while it is shut, a solid state device having no ceiling and no
    /// trickle ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the chunk reads
    /// * `time` - Its device time, in nanoseconds, none until a byte's cost is learned
    /// * `hold` - The gate's hold
    ///
    /// # Errors
    ///
    /// How long to wait while the share does not hold the chunk: until it does, or a hold at most, so
    /// a gate that opens meanwhile lets the chunk on.
    fn take_gated(&self, bytes: u64, time: u64, hold: Duration) -> Result<(), Duration> {
        // open: paced by nothing, its bytes counted as taken in the device's idle time
        if self.open(Instant::now()) {
            self.open_takes.fetch_add(1, Ordering::Relaxed);
            self.idle_bytes.fetch_add(bytes, Ordering::Relaxed);
            return Ok(());
        }
        // shut: its floor, the share at what a byte costs, which holds nothing back until it is learned
        if time > 0 {
            self.share.take(time).map_err(|wait| wait.min(hold.max(PACE_POLL)))?;
        }
        self.held_takes.fetch_add(1, Ordering::Relaxed);
        self.trickled_bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// The most bytes one take of a scan's read holds: the smallest of what the ceiling, the share
    /// at what a byte costs, and while a foreground read is in flight the trickle hold at once, so
    /// a read larger than it is taken a chunk at a time and never bursts past a bucket (F128); a
    /// gated device's the share's alone, and any once nothing is learned (F175)
    #[must_use]
    pub fn chunk(&self) -> u64 {
        self.chunk_at(self.cost.load(Ordering::Relaxed))
    }

    /// The most bytes one take holds at a cost a byte
    ///
    /// # Arguments
    ///
    /// * `cost` - What a byte of the device costs, in picoseconds of its busy time, none if unknown
    fn chunk_at(&self, cost: u64) -> u64 {
        // a gated device has no ceiling and no trickle, only its share once a byte's cost is known (F175);
        // any other the ceiling's burst, the trickle's while it binds, and the share's
        let mut chunk = if self.gate.is_some() { u64::MAX } else { self.ceiling.burst() };
        if self.gate.is_none() && self.busy() {
            chunk = chunk.min(self.trickle.burst());
        }
        if cost > 0 {
            let share = u128::from(self.share.burst()) * 1_000 / u128::from(cost);
            chunk = chunk.min(u64::try_from(share).unwrap_or(u64::MAX));
        }
        chunk.max(1)
    }

    /// The next chunk of a scan's read and its device time, both by one reading of what a byte
    /// costs, which another shard's read may move between two, so the chunk's time is never more
    /// than the share holds (F128)
    ///
    /// # Arguments
    ///
    /// * `left` - What the read has left to take
    #[must_use]
    pub fn next_chunk(&self, left: u64) -> (u64, u64) {
        let cost = self.cost.load(Ordering::Relaxed);
        let chunk = left.min(self.chunk_at(cost));
        (chunk, time_at(chunk, cost))
    }

    /// The device time a scan's read takes, in nanoseconds, by what a byte of the device has shown
    /// it costs; none until the scans' reads have shown it (F128)
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the read reads
    #[must_use]
    pub fn time_of(&self, bytes: u64) -> u64 {
        time_at(bytes, self.cost.load(Ordering::Relaxed))
    }

    /// What a byte of the device has shown it costs, in picoseconds of its busy time, none until
    /// learned (F128)
    #[must_use]
    pub fn cost(&self) -> u64 {
        self.cost.load(Ordering::Relaxed)
    }

    /// Say what a byte of the device costs, as though the scans' reads had shown it, for a test
    /// whose share has to bind from its first read
    ///
    /// # Arguments
    ///
    /// * `cost` - What a byte costs, in picoseconds of the device's busy time
    #[cfg(test)]
    pub(crate) fn set_cost(&self, cost: u64) {
        self.cost.store(cost, Ordering::Relaxed);
    }

    /// The bytes the share gives every shard's scans of the device a second, at what a byte has
    /// shown it costs; none until that is learned (F128)
    #[must_use]
    pub fn share_bytes(&self) -> Option<u64> {
        // nanoseconds a second over picoseconds a byte
        let cost = self.cost.load(Ordering::Relaxed);
        (cost > 0).then(|| {
            u64::try_from(u128::from(self.share.rate()) * 1_000 / u128::from(cost)).unwrap_or(u64::MAX)
        })
    }

    /// The most bytes the device gives every shard's scans in a second: its ceiling, its trickle
    /// while a foreground read is in flight on it, and its share at what a byte has shown it costs
    /// (F128); a gated device's any while it is open, and its share alone while it is shut (F175)
    #[must_use]
    pub fn second_bytes(&self) -> u64 {
        // a gated device: no bound of its own while open, its floor while shut (F175)
        if self.gate.is_some() {
            if self.open(Instant::now()) {
                return u64::MAX;
            }
            return self.share_bytes().unwrap_or(u64::MAX).max(1);
        }
        // the ceiling always, the trickle while it binds, the share once its cost is known
        let mut bytes = self.ceiling.rate();
        if self.busy() {
            bytes = bytes.min(self.trickle.rate());
        }
        if let Some(share) = self.share_bytes() {
            bytes = bytes.min(share);
        }
        bytes.max(1)
    }

    /// Wait for room among the scans' reads in flight on the device, in turn among the reads that
    /// wait for it, then count one in flight until the guard drops (F128, item 355)
    ///
    /// Returns none, holding nothing, once the read's page is given up while it waits.
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the read reads
    /// * `watch` - Whether anything still waits for the read's page, none for a page nothing waits
    ///   on with a deadline
    pub async fn read(self: &Arc<Self>, bytes: u64, watch: Option<&PageWatch>) -> Option<ScanRead> {
        // a Bulk read, counted in the first slot, as every scan's read was before levels
        self.read_at(bytes, watch, ReadAt::bulk(0)).await
    }

    /// Wait for room among the scans' reads in flight on the device as `read` does for a Bulk read;
    /// a Standard or Critical read takes no place and waits for none, counted as the device's Standard
    /// I/O in its shard's slot until the guard drops
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// Returns none, holding nothing, once the read's page is given up.
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the read reads
    /// * `watch` - Whether anything still waits for the read's page
    /// * `at` - The read's level and the shard it is read on
    pub async fn read_at(self: &Arc<Self>, bytes: u64, watch: Option<&PageWatch>, at: ReadAt) -> Option<ScanRead> {
        // a higher level is never held: counted in flight, and on at once
        if !at.gives_way() {
            if watch.is_some_and(PageWatch::is_abandoned) {
                return None;
            }
            let slot = &self.slots[at.slot % self.slots.len()];
            slot.counted[level_index(at.level)].fetch_add(1, Ordering::Relaxed);
            slot.reads.fetch_add(1, Ordering::Relaxed);
            return Some(ScanRead {
                pace: self.clone(),
                bytes,
                held: Held::Above(at.slot),
            });
        }
        // a Bulk read is counted at its level, holding nothing back
        self.slots[at.slot % self.slots.len()].counted[level_index(LatencyLevel::Bulk)].fetch_add(1, Ordering::Relaxed);
        // no read is refused for the bound, only held in its turn until one in flight ends, and only
        // the head of the queue looks for room, so none is passed by a read that ended and began
        // another without yielding (item 355)
        let turn = self.places.enter();
        // when it began to wait, if it had to, which the device's figures count (O155)
        let mut waiting: Option<Instant> = None;
        // placed, and whether it may be waking the device (item 467), or given up
        let placed = loop {
            // a page nobody waits for any more reads nothing more (item 355)
            if watch.is_some_and(PageWatch::is_abandoned) {
                break None;
            }
            if turn.is_mine() {
                if let Some(placement) = self.place(Instant::now()) {
                    break Some(placement);
                }
            }
            waiting.get_or_insert_with(Instant::now);
            glommio::timer::sleep(SLOT_POLL).await;
        };
        drop(turn);
        // a read that waited for its place says how long, placed or given up
        if let Some(began) = waiting {
            self.read_waits.fetch_add(1, Ordering::Relaxed);
            self.read_wait_ns
                .fetch_add(u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
        let placement = placed?;
        Some(ScanRead {
            pace: self.clone(),
            bytes,
            held: Held::Place(placement),
        })
    }

    /// Count a scan's read in flight on the device if there is room for it, adding up the busy
    /// time to now first, for a test that holds no place
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[cfg(test)]
    fn start_read(&self, now: Instant) -> bool {
        // placed or not, whether it may be waking the device aside
        self.place(now).is_some()
    }

    /// Count a scan's read in flight on the device if there is room for it, adding up the busy
    /// time to now first, and say whether it may be waking the device
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
    /// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    ///
    /// A read placed on a device that may sleep, after its scans left it idle [`WAKE_GAP`] or longer
    /// with no foreground read in flight on it, may be waking it, and opens a wake its own time
    /// judges; so may every read placed before the first of the wake's reads ends, since each waits
    /// for the same wake. Returns none at the bound.
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    fn place(&self, now: Instant) -> Option<Placement> {
        let mut busy = self.busy.lock().unwrap_or_else(PoisonError::into_inner);
        // at the bound, nothing more is issued until one ends
        if busy.in_flight >= self.reads_bound {
            return None;
        }
        // on an idle device, the time since its last scan read ended, which no foreground read in
        // flight shortens; beside reads in flight, whether they still wait for it to wake
        let placement = if busy.in_flight == 0 {
            let idle = now.saturating_duration_since(busy.since);
            let asleep = self.wakes && idle >= WAKE_GAP && !self.contended();
            busy.wake_open = asleep;
            if asleep {
                // a wake opens, not yet judged, holding nothing of the last one's (item 488)
                busy.verdict = None;
                busy.wake_time = Duration::ZERO;
                busy.wake_bytes = 0;
                busy.wake_ended = 0;
                Placement::Opens(now)
            } else {
                Placement::Awake
            }
        } else if busy.wake_open {
            Placement::Beside
        } else {
            Placement::Awake
        };
        self.add_busy(&mut busy, now);
        busy.in_flight += 1;
        busy.peak = busy.peak.max(busy.in_flight);
        if placement != Placement::Awake {
            busy.waking += 1;
            self.woken.fetch_add(1, Ordering::Relaxed);
        }
        Some(placement)
    }

    /// Count a scan's read done, its bytes toward what a byte of the device costs, learned again
    /// once the window holds a mebibyte, for a test's read placed on a device that never sleeps
    ///
    /// # Arguments
    ///
    /// * `bytes` - What it read
    /// * `now` - The time now
    #[cfg(test)]
    fn end_read(&self, bytes: u64, now: Instant) {
        // a read that woke nothing
        self.end_place(bytes, now, Placement::Awake);
    }

    /// Count a scan's read done, its bytes toward what a byte of the device costs unless it may
    /// have been waking the device and its wake did not answer awake, learned again once the window
    /// holds a mebibyte
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md),
    /// [item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    ///
    /// A wake is judged as the read that opened it ends: awake if it took no more than
    /// [`AWAKE_RISE`] times what its bytes were learned to cost, never while no cost is learned.
    /// Judged awake, the wake's time and the bytes of its reads that ended before it join the window,
    /// and its reads still in flight teach as awake reads do.
    ///
    /// # Arguments
    ///
    /// * `bytes` - What it read
    /// * `now` - The time now
    /// * `placement` - Whether it was placed as one that may be waking the device
    fn end_place(&self, bytes: u64, now: Instant, placement: Placement) {
        let mut busy = self.busy.lock().unwrap_or_else(PoisonError::into_inner);
        self.add_busy(&mut busy, now);
        busy.in_flight = busy.in_flight.saturating_sub(1);
        match placement {
            Placement::Awake => {}
            // a read of a wake already judged awake teaches as an awake read does (item 488)
            Placement::Beside if busy.verdict == Some(true) => {
                self.woken_taught.fetch_add(1, Ordering::Relaxed);
            }
            // a waking read's end says the device answered, so no read placed after it waits for the
            // wake (item 467); its bytes wait for its wake's verdict while that is not yet in, and
            // are no part of the window once the wake was judged asleep, as its time was not
            Placement::Beside => {
                busy.waking = busy.waking.saturating_sub(1);
                busy.wake_open = false;
                if busy.verdict.is_none() {
                    busy.wake_bytes += bytes;
                    busy.wake_ended += 1;
                }
                return;
            }
            // the read that opened the wake judges it by its own time against what its bytes were
            // learned to cost, and never while nothing is learned (item 488)
            Placement::Opens(placed) => {
                busy.waking = busy.waking.saturating_sub(1);
                busy.wake_open = false;
                let cost = self.cost.load(Ordering::Relaxed);
                let took = now.saturating_duration_since(placed).as_nanos();
                let awake =
                    cost > 0 && took <= u128::from(time_at(bytes, cost)) * u128::from(AWAKE_RISE);
                busy.verdict = Some(awake);
                // what the wake held until its verdict, given to the window or let go
                let held_time = std::mem::take(&mut busy.wake_time);
                let held_bytes = std::mem::take(&mut busy.wake_bytes);
                let held_reads = std::mem::take(&mut busy.wake_ended);
                if !awake {
                    return;
                }
                // the device answered awake: the wake's time, the bytes of its reads that ended, and
                // every one of its reads still in flight teach as awake reads do
                busy.time += held_time;
                busy.bytes += held_bytes;
                busy.waking = 0;
                self.woken_taught.fetch_add(held_reads + 1, Ordering::Relaxed);
            }
        }
        busy.bytes += bytes;
        self.learn(&mut busy);
    }

    /// Learn what a byte of the device costs from the window once it holds a mebibyte or more, and
    /// begin the next (F128)
    ///
    /// # Arguments
    ///
    /// * `busy` - The device's reads in flight and busy time, locked
    fn learn(&self, busy: &mut Busy) {
        // only a window of a mebibyte or more is learned from
        if busy.bytes < LEARN_BYTES {
            return;
        }
        // what a byte cost in it, counted at most LEARN_RISE times what it was learned to cost
        let shown = u64::try_from(busy.time.as_nanos() * 1_000 / u128::from(busy.bytes)).unwrap_or(u64::MAX);
        let cost = self.cost.load(Ordering::Relaxed);
        // the first window is the cost, and each after it moves it a quarter of the way
        let learned = if cost == 0 {
            shown
        } else {
            let shown = shown.min(cost.saturating_mul(LEARN_RISE));
            (cost.saturating_mul(3).saturating_add(shown)) / 4
        };
        self.cost.store(learned.max(1), Ordering::Relaxed);
        busy.time = Duration::ZERO;
        busy.bytes = 0;
    }

    /// Add the time since the busy time was last added up, if any scan read was in flight in it
    ///
    /// # Arguments
    ///
    /// * `busy` - The device's reads in flight and busy time, locked
    /// * `now` - The time now
    fn add_busy(&self, busy: &mut Busy, now: Instant) {
        // any read in flight makes the device busy for the scans, however many are; the window
        // learns only the time a read not waking the device was in flight (item 467), and the time
        // only a wake's reads were, while it is not yet judged, waits for its verdict (item 488)
        if busy.in_flight > 0 {
            let passed = now.saturating_duration_since(busy.since);
            if busy.in_flight > busy.waking {
                busy.time += passed;
            } else if busy.verdict.is_none() {
                busy.wake_time += passed;
            }
            self.busy_ns
                .fetch_add(u64::try_from(passed.as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
        busy.since = now;
    }

    /// The scan reads that waited for a place among the device's reads in flight, and how long they
    /// waited together
    /// ([O155](../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
    #[must_use]
    pub fn read_waits(&self) -> (u64, Duration) {
        (
            self.read_waits.load(Ordering::Relaxed),
            Duration::from_nanos(self.read_wait_ns.load(Ordering::Relaxed)),
        )
    }

    /// The pages' takes that waited for the device, and how long they waited together (O155)
    #[must_use]
    pub fn take_waits(&self) -> (u64, Duration) {
        (
            self.take_waits.load(Ordering::Relaxed),
            Duration::from_nanos(self.take_wait_ns.load(Ordering::Relaxed)),
        )
    }

    /// The scans' busy time on the device so far, every read in flight counted once (F128)
    #[must_use]
    pub fn busy_time(&self) -> Duration {
        Duration::from_nanos(self.busy_ns.load(Ordering::Relaxed))
    }

    /// How many scan reads are in flight on the device now (F128)
    #[must_use]
    pub fn scan_reads(&self) -> u64 {
        self.busy.lock().unwrap_or_else(PoisonError::into_inner).in_flight
    }

    /// The most scan reads that were ever in flight on the device at once (item 346)
    #[must_use]
    pub fn peak_reads(&self) -> u64 {
        self.busy.lock().unwrap_or_else(PoisonError::into_inner).peak
    }

    /// The most scan reads the device holds in flight at once (F128)
    #[must_use]
    pub fn reads_bound(&self) -> u64 {
        self.reads_bound
    }

    /// How many times scans asked the device's buckets, for a test that a read waits once (O143)
    #[must_use]
    pub fn asks(&self) -> u64 {
        self.asks.load(Ordering::Relaxed)
    }

    /// The scan bytes taken while no foreground read was in flight on the device
    #[must_use]
    pub fn idle_bytes(&self) -> u64 {
        self.idle_bytes.load(Ordering::Relaxed)
    }

    /// The scan bytes taken from the device's trickle
    #[must_use]
    pub fn trickled_bytes(&self) -> u64 {
        self.trickled_bytes.load(Ordering::Relaxed)
    }

    /// What every shard's scans read of the device a second together
    #[must_use]
    pub fn ceiling(&self) -> u64 {
        self.ceiling.rate()
    }

    /// What they read of it a second while a foreground read is in flight on it
    #[must_use]
    pub fn trickle(&self) -> u64 {
        self.trickle.rate()
    }
}

/// What one scan page has taken from its device's pace, and how long it waited for it
#[derive(Debug)]
pub struct PagePace {
    /// The device's pace
    pace: Arc<TablePace>,
    /// How long the page waited for its device
    waited: Duration,
    /// What the page has done so far, which whoever waits for its answer watches, so a page its
    /// device paces is never taken for one that stopped (F128), and whether that waiter gave it up
    /// (item 355)
    watch: Option<Arc<PageWatch>>,
    /// The page's level and the shard it is read on: a Bulk page gives way at its device, a higher
    /// one takes nothing of its pace ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    at: ReadAt,
}

impl PagePace {
    /// A page's pace through a device, nothing taken yet
    ///
    /// # Arguments
    ///
    /// * `pace` - The device's pace
    #[must_use]
    pub fn new(pace: Arc<TablePace>) -> Self {
        PagePace {
            pace,
            waited: Duration::ZERO,
            watch: None,
            at: ReadAt::bulk(0),
        }
    }

    /// The same pace for a page of a level, read on a shard, whose slot counts its reads: a Bulk page
    /// gives way at its device, and a Standard or Critical one is never held
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `at` - The page's level and the shard it is read on
    #[must_use]
    pub fn at(mut self, at: ReadAt) -> Self {
        self.at = at;
        self
    }

    /// The page's level and the shard it is read on, which each of its reads is counted by (F175)
    #[must_use]
    pub fn read_at(&self) -> ReadAt {
        self.at
    }

    /// A page's pace through a device that counts what the page does where its answer's waiter
    /// sees it (F128), and stops once that waiter gives it up (item 355)
    ///
    /// # Arguments
    ///
    /// * `pace` - The device's pace
    /// * `watch` - Where the page's progress is counted and its waiter's giving up is said, none if
    ///   nothing waits on it
    #[must_use]
    pub fn reporting(pace: Arc<TablePace>, watch: Option<Arc<PageWatch>>) -> Self {
        PagePace {
            watch,
            ..PagePace::new(pace)
        }
    }

    /// Another pace of the same page through the same device, nothing taken yet, for the reads a
    /// page's reader issues apart from its merge, counting the page's progress where it does (M23)
    #[must_use]
    pub fn beside(&self) -> Self {
        PagePace::reporting(self.pace.clone(), self.watch.clone()).at(self.at)
    }

    /// Count a step of the page's work done: a chunk of a read taken, a partition handed out, an
    /// encode step taken (F128)
    pub fn progressed(&self) {
        if let Some(watch) = &self.watch {
            watch.progressed();
        }
    }

    /// Whether the page's waiter gave it up, so it takes and reads nothing more (item 355)
    #[must_use]
    pub fn abandoned(&self) -> bool {
        self.watch.as_deref().is_some_and(PageWatch::is_abandoned)
    }

    /// What the page has done and whether its waiter gave it up, shared with its reads, whose waits
    /// look at it (item 355)
    #[must_use]
    pub fn watch(&self) -> Option<Arc<PageWatch>> {
        self.watch.clone()
    }

    /// The device's pace, which a read of the page holds its place among the device's scan reads
    /// in flight through (F128)
    #[must_use]
    pub fn device(&self) -> &Arc<TablePace> {
        &self.pace
    }

    /// Wait until the device gives the page `bytes` to read: its device time from its share, at
    /// what a byte has shown it costs, its bytes from the ceiling, and from the trickle too while a
    /// foreground read is in flight on it
    ///
    /// Taken in as few chunks as its buckets allow, one most often, each waited for only until it
    /// is due, so a read asks its device once a chunk unless its share, its ceiling or a foreground
    /// read holds it, never once a credit and never a poll beside an idle device
    /// ([O143](../../../docs/src/appendix/optimizations.md#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition),
    /// [F128](../../../docs/src/features/device-time-pace.md)). Taken in turn among the device's
    /// pages, the head of the queue alone asking until all of it is taken, so no page is passed for
    /// ever by pages asking less ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)).
    ///
    /// Returns whether all of it was taken: none of what is left is once the page's waiter gives it
    /// up, and its caller reads none of it (item 355).
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the page is about to read
    pub async fn take(&mut self, bytes: u64) -> bool {
        // a Standard or Critical page is never held, and takes nothing of its device's pace (F175)
        if !self.at.gives_way() {
            return !self.abandoned();
        }
        let started = Instant::now();
        let mut slept = false;
        let mut left = bytes;
        // its place among the device's waiting takes, kept through its own waits and left once all
        // of it is taken, or on any way out (item 355)
        let pace = self.pace.clone();
        let turn = pace.takes.enter();
        while left > 0 {
            // a page nobody waits for any more takes nothing more of its device (item 355)
            if self.abandoned() {
                break;
            }
            // a take ahead of it is served first, and its wait is the page's
            if !turn.is_mine() {
                slept = true;
                glommio::timer::sleep(PACE_POLL).await;
                continue;
            }
            // a chunk each bucket holds whole, its device time by what a byte costs, sized again at
            // every ask, since a foreground read or a cost learned meanwhile changes what they hold
            let (chunk, time) = self.pace.next_chunk(left);
            match self.pace.take(chunk, time) {
                // a chunk taken is the page moving, however slowly its device gives it bytes
                Ok(()) => {
                    left -= chunk;
                    self.progressed();
                }
                // a chunk sized for an idle device that found it busy is sized again at once,
                // which is no wait for the device
                Err(wait) => {
                    slept |= !wait.is_zero();
                    glommio::timer::sleep(wait).await;
                }
            }
        }
        drop(turn);
        // only a page that waited for its device says it was paced, and its device counts the wait
        // (O155)
        if slept {
            let waited = started.elapsed();
            self.waited += waited;
            self.pace.take_waits.fetch_add(1, Ordering::Relaxed);
            self.pace
                .take_wait_ns
                .fetch_add(u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
        left == 0
    }

    /// How long the page waited for its device
    #[must_use]
    pub fn waited(&self) -> Duration {
        self.waited
    }
}

/// The device time of a read at a cost a byte, in nanoseconds
///
/// # Arguments
///
/// * `bytes` - What the read reads
/// * `cost` - What a byte costs, in picoseconds of the device's busy time
fn time_at(bytes: u64, cost: u64) -> u64 {
    // picoseconds a byte, in nanoseconds for the read
    u64::try_from(u128::from(bytes) * u128::from(cost) / 1_000).unwrap_or(u64::MAX)
}

/// The device a path is on, by its number, read from the nearest directory above it that exists
///
/// # Arguments
///
/// * `path` - The path
fn device_of(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    path.ancestors().find_map(|dir| std::fs::metadata(dir).ok()).map(|meta| meta.dev())
}

/// Every device's pace on a node, each made the first time a shard asks for the device a table's
/// archives are on, a device being the drive under a volume, so every volume of one drive shares one pace
/// ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
#[derive(Debug)]
pub struct Paces {
    /// How many shards the node runs, a slot each in every pace
    shards: usize,
    /// How Bulk gives way at a device: a solid state one's hold, every device's floor and depth, and a
    /// rotational one's ceiling and trickle ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    bulk: BulkLevel,
    /// The drives a root names the media of, by their numbers, and whether each is rotational, read in
    /// place of what the kernel says of them (F175); a media is its drive's, whichever volume names it
    /// (item 549)
    media: Vec<(u64, bool)>,
    /// The drive under every volume a pace was asked for, by their numbers: the whole disk sysfs finds
    /// under it or under the block device its mount names (item 541), or the volume itself where neither
    /// names one, read once a volume
    /// ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    volumes: Mutex<Vec<(u64, u64)>>,
    /// Every device's pace, few enough to find by a walk
    devices: Mutex<Vec<Arc<TablePace>>>,
}

impl Paces {
    /// No device's pace yet
    ///
    /// # Arguments
    ///
    /// * `shards` - How many shards the node runs
    /// * `bulk` - How Bulk gives way at a device (F175)
    #[must_use]
    pub fn new(shards: usize, bulk: &BulkLevel) -> Self {
        Paces {
            shards,
            bulk: bulk.clone(),
            media: Vec::new(),
            volumes: Mutex::new(Vec::new()),
            devices: Mutex::new(Vec::new()),
        }
    }

    /// The same paces, each volume named taken as on the drive named, in place of what sysfs says of it
    ///
    /// For tests, whose directories are on one filesystem, or on one sysfs lists no disk under.
    ///
    /// # Arguments
    ///
    /// * `drives` - Each volume and the drive it is on, by their numbers
    #[cfg(test)]
    #[must_use]
    pub fn with_drives(mut self, drives: &[(u64, u64)]) -> Self {
        // each volume's drive as named, found before sysfs is asked
        self.volumes.get_mut().unwrap_or_else(PoisonError::into_inner).extend_from_slice(drives);
        self
    }

    /// The same paces, the drives of the roots that name their media taken as named, whatever the
    /// kernel says of them (F175)
    ///
    /// # Arguments
    ///
    /// * `roots` - Each root that names its drive's media, and the media it names
    ///
    /// # Errors
    ///
    /// When two roots on one drive name different media, each named, whether they are on one volume or
    /// on two of the drive ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md)).
    pub fn with_media(mut self, roots: &[(std::path::PathBuf, Media)]) -> Result<Self, String> {
        // each root by the drive under its volume, the first to name one standing for every root on it, as a
        // media is the drive's (item 549)
        let mut named: Vec<(u64, Media, &std::path::Path)> = Vec::with_capacity(roots.len());
        for (root, media) in roots {
            let Some(volume) = device_of(root) else {
                continue;
            };
            let device = self.drive_of(volume, root);
            match named.iter().find(|(known, ..)| *known == device) {
                // two roots on one drive naming different media cannot both be right
                Some((_, other, first)) if other != media => {
                    return Err(format!(
                        "storage roots {} and {} are on one drive but name its media {} and {}; name one media \
                         for every root on a drive, or none for what the kernel says of it",
                        first.display(),
                        root.display(),
                        media_name(*other),
                        media_name(*media)
                    ));
                }
                Some(_) => {}
                None => named.push((device, *media, root.as_path())),
            }
        }
        self.media = named
            .into_iter()
            .map(|(device, media, _)| (device, media == Media::Rotational))
            .collect();
        Ok(self)
    }

    /// The pace of the drive a path is on, made the first time any shard asks for a path on any volume of it
    /// ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    ///
    /// Returns none for a path that neither it nor any directory above it can be read from.
    ///
    /// # Arguments
    ///
    /// * `path` - Where a table's archives are
    #[must_use]
    pub fn of(&self, path: &Path) -> Option<Arc<TablePace>> {
        self.of_media(path, None)
    }

    /// The pace of the device a path is on as [`Paces::of`] finds it, made by what its claim found of
    /// its disk when it is made first here: an object device's slice, whose device knows whether it is
    /// rotational ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    ///
    /// A root that names its device's media still decides it, and a pace a table's root made first is
    /// the device's whatever its claim found.
    ///
    /// # Arguments
    ///
    /// * `path` - Where a table's archives or a slice's chunks are
    /// * `rotational` - Whether the device's claim found it rotational, none to probe it
    #[must_use]
    pub fn of_media(&self, path: &Path, rotational: Option<bool>) -> Option<Arc<TablePace>> {
        // the volume the path is on, and its pace
        let volume = device_of(path)?;
        Some(self.of_volume(volume, path, rotational))
    }

    /// The pace of the drive under a volume a path is on, made the first time any shard asks for a path on
    /// any volume of it, so every volume of one drive shares its gate, its floor, its depth and what a byte
    /// of it costs ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    ///
    /// # Arguments
    ///
    /// * `volume` - The filesystem's device the path is on, by its number
    /// * `path` - The path, whose disk the kernel is asked about where neither a root nor a claim names it
    /// * `rotational` - Whether the device's claim found it rotational, none to probe it
    fn of_volume(&self, volume: u64, path: &Path, rotational: Option<bool>) -> Arc<TablePace> {
        // the drive under the volume, which every volume on it shares a pace of (item 549)
        let device = self.drive_of(volume, path);
        // asked once a table a shard and once a slice, at their start, so the lock is no query's cost
        let mut devices = self.devices.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pace) = devices.iter().find(|pace| pace.device == device) {
            return pace.clone();
        }
        // what a root names of its device, or else what its claim found or the kernel says of its disk,
        // read once, as the pace is made: whether it is gated (F175) and whether its reads after its
        // scans left it idle may be waking it (item 467)
        let rotational = match (self.media.iter().find(|(named, _)| *named == device), rotational) {
            (Some((_, named)), _) => *named,
            (None, Some(claimed)) => claimed,
            (None, None) => {
                // what the kernel says of its disk, or of the disk its mount names (item 541)
                let facts = super::devices::probe::probe(path).ok();
                let tested = super::devices::probe::test_rotational();
                // a media nothing named is a guess of solid state, said once as its pace is made, so an
                // operator whose disk it is names the root's media
                if let Some(facts) = facts.as_ref().filter(|facts| facts.media_guessed && !tested) {
                    tracing::event!(
                        tracing::Level::WARN,
                        msg = "the kernel names no media for a root's device, which is gated as solid state; \
                               name the root's media if it is a rotational disk",
                        path = %path.display(),
                        filesystem = %facts.filesystem,
                        device = %device_name(device),
                    );
                }
                facts.is_some_and(|facts| facts.rotational) || tested
            }
        };
        let pace = Arc::new(self.made(device, rotational));
        devices.push(pace.clone());
        pace
    }

    /// The drive a volume is on, which its pace is kept by: the whole disk sysfs finds under it, or under
    /// the block device an anonymous volume's mount names, as btrfs's names one
    /// ([Resolved #541](../../../docs/src/appendix/resolved/root-media-unread.md)), or the volume itself
    /// where neither names one, as for tmpfs, overlayfs, NFS and ZFS, read once a volume and said once in
    /// the node's log ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    ///
    /// # Arguments
    ///
    /// * `volume` - The filesystem's device, by its number
    /// * `path` - A path on it, for the log
    fn drive_of(&self, volume: u64, path: &Path) -> u64 {
        // asked once a root, a table a shard and a slice, at their start, so the lock is no query's cost
        let mut volumes = self.volumes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, drive)) = volumes.iter().find(|(known, _)| *known == volume) {
            return *drive;
        }
        // the whole disk under it, as sysfs says or as an anonymous volume's mount names it (item 541), or
        // the volume on its own where neither says anything
        let drive = match super::devices::probe::drive_of(volume, path) {
            Some(drive) => {
                tracing::event!(
                    tracing::Level::INFO,
                    msg = "a volume's I/O is paced by the drive under it",
                    path = %path.display(),
                    volume = %device_name(volume),
                    drive = %device_name(drive),
                );
                drive
            }
            None => {
                tracing::event!(
                    tracing::Level::INFO,
                    msg = "sysfs lists no drive under a volume, nor its mount, so it is paced on its own",
                    path = %path.display(),
                    volume = %device_name(volume),
                );
                volume
            }
        };
        volumes.push((volume, drive));
        drive
    }

    /// A device's pace, made by what is known of its disk: a rotational one keeps the pace every
    /// device had before levels, its ceiling, its trickle and its share, and its reads never wake it;
    /// any other is gated by level, its Bulk reads unpaced while nothing higher was in flight within the
    /// hold and held to the share otherwise (F175), and may sleep when its scans leave it idle (item 467)
    ///
    /// # Arguments
    ///
    /// * `device` - The device, by its number
    /// * `rotational` - Whether its disk is rotational
    fn made(&self, device: u64, rotational: bool) -> TablePace {
        // every device's floor and depth, a rotational one's ceiling and trickle
        let bulk = &self.bulk;
        let pace = TablePace::new(
            device,
            self.shards,
            bulk.disk.ceiling,
            bulk.disk.trickle,
            bulk.device_time.0,
            bulk.depth,
        )
        .with_wakes(!rotational);
        // and a solid state one gated by level (F175)
        if rotational {
            pace
        } else {
            pace.with_gate(bulk.hold.0)
        }
    }

    /// Every device's pace made so far
    #[must_use]
    pub fn all(&self) -> Vec<Arc<TablePace>> {
        self.devices.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

/// A device's number as the kernel writes it, `major:minor`
///
/// # Arguments
///
/// * `device` - The device, by its number
fn device_name(device: u64) -> String {
    // its two halves, as sysfs and ls write them
    format!("{}:{}", libc::major(device), libc::minor(device))
}

/// A media's name as a config writes it
///
/// # Arguments
///
/// * `media` - The media
fn media_name(media: Media) -> &'static str {
    // as serde writes it
    match media {
        Media::SolidState => "solid_state",
        Media::Rotational => "rotational",
    }
}

/// What every shard of a node shares for a scan's pages
#[derive(Debug)]
pub struct ScanResources {
    /// The memory every scan page's buffers on this node are drawn from, its waiting draws served
    /// in turn (F135)
    pub budget: Arc<Budget>,
    /// The pace of every device a table's archives are on, none on a node that answers no scans
    /// (F119); shared with the object store, whose slices' I/O is counted on the same devices' paces
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    pub paces: Option<Arc<Paces>>,
    /// Every link this node's connections leave by and the share of it its scans' answers take,
    /// read at its start; none on a node that answers no client's scan
    /// ([F147](../../../docs/src/features/scan-link-pace.md))
    pub links: Option<Arc<crate::server::link_pace::Links>>,
    /// What every principal's answered and unwritten pages hold of the scan budget, a principal's
    /// next page shed while its share is spent ([F148](../../../docs/src/features/scan-shares.md))
    pub principals: crate::server::scan_shares::PrincipalHolds,
    /// How long past its shard's last io poll a scan's step ends its poll by its own clock, none
    /// for its queue's preempt timer alone
    /// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    pub poll_budget: Option<std::time::Duration>,
}

impl ScanResources {
    /// What a node's config gives its scans, its scan memory settled at its start
    ///
    /// # Arguments
    ///
    /// * `conf` - The node's config, `resources.scan_memory` settled
    /// * `shards` - How many shards the node runs
    /// * `objects` - How many object executors it runs, each with a slot of its own after the shards' (F179)
    ///
    /// # Errors
    ///
    /// When two storage roots on one drive name different media (F175, item 549).
    pub fn new(conf: &Conf, shards: usize, objects: usize) -> Result<Self, String> {
        // every device's pace, the devices whose roots name their media taken as named (F175), a slot
        // a shard and one an object executor after them (F179)
        let paces = if conf.scans.enabled {
            Some(Arc::new(
                Paces::new(shards + objects, &conf.levels.bulk).with_media(&conf.storage.named_media())?,
            ))
        } else {
            None
        };
        Ok(ScanResources {
            // its waiting draws served in the order they came, so a page whose row fits the budget
            // alone is never starved of its room by smaller pages (F135)
            budget: Budget::in_turn("the scan budget", conf.resources.scan_budget() as u64),
            paces,
            // a client's scan is answered on every node that grants it, a cluster's since its
            // scans' wire version (F151), so every node with scans on reads its links, each at most the
            // speed its networking names; their Bulk answers paced at a share of each (F147, F175, F177)
            links: conf.scans.enabled.then(|| {
                Arc::new(crate::server::link_pace::Links::read(conf.levels.bulk.link_share, conf.networking.link_speed))
            }),
            // and no principal holding past its share of the budget unwritten (F148)
            principals: crate::server::scan_shares::PrincipalHolds::default(),
            // and each scan's poll ended by its own clock past the budget, unless none is set (O224)
            poll_budget: conf.scans.poll_budget_duration(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{burst_of, device_of, IoKind, PagePace, PaceSlot, Paces, Placement, ReadAt, TablePace, CREDIT, LEARN_BYTES, WAKE_GAP};
    use crate::server::conf::BulkLevel;
    use crate::shared::levels::LatencyLevel;
    use crate::shared::pools::Media;
    use glommio::LocalExecutorBuilder;
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    thread_local! {
        /// What runs once at a named step of a gate's look or an I/O's end, set by a test (Resolved #535)
        static STEPS: RefCell<HashMap<&'static str, Box<dyn FnOnce()>>> = RefCell::new(HashMap::new());
    }

    /// Run what a test set to run at this step, once, outside the borrow of what is set
    ///
    /// # Arguments
    ///
    /// * `at` - The step's name
    pub(super) fn step(at: &'static str) {
        // taken out first, so a look the hook makes runs this step again with nothing set
        let hook = STEPS.with(|steps| steps.borrow_mut().remove(at));
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Set what runs once at a step
    ///
    /// # Arguments
    ///
    /// * `at` - The step's name
    /// * `hook` - What runs there
    fn at_step(at: &'static str, hook: impl FnOnce() + 'static) {
        STEPS.with(|steps| steps.borrow_mut().insert(at, Box::new(hook)));
    }

    /// A look at a solid state device's gate never opens it in the instant a Standard I/O ends: not in the middle of
    /// the I/O's end, not across it, and not beside another shard's look that saw it end, however long since a look
    /// last saw it in flight ([Resolved #535](../../../docs/src/appendix/resolved/m40-review-edges.md))
    #[test]
    fn a_look_never_opens_the_gate_as_an_io_ends() {
        let hold = Duration::from_millis(5);
        let pace = Arc::new(TablePace::new(7, 2, CREDIT, CREDIT, Duration::from_millis(75), 16).with_gate(hold));
        let looked: Rc<Cell<Option<bool>>> = Rc::new(Cell::new(None));
        let start = Instant::now();
        // a long Standard read, seen in flight at its start and not again before it ends
        let read = pace.io_held(0, LatencyLevel::Standard, IoKind::Read);
        assert!(!pace.open(start));
        // a look in the middle of its end, a second past the last look
        let first = start + Duration::from_secs(1);
        {
            let (pace, looked) = (pace.clone(), looked.clone());
            at_step("end_io", move || looked.set(Some(pace.open(first))));
        }
        drop(read);
        assert_eq!(looked.take(), Some(false), "a look in the middle of a read's end opened the gate");
        // and shut for a hold from that look
        assert!(!pace.open(first + Duration::from_millis(4)));
        assert!(pace.open(first + hold));
        // a read that ends wholly between a look's read of what is in flight and its read of what has ended
        let read = pace.io_held(1, LatencyLevel::Standard, IoKind::Read);
        let second = first + Duration::from_secs(1);
        assert!(!pace.open(second));
        at_step("open_read", move || drop(read));
        assert!(!pace.open(second + Duration::from_secs(1)), "a look across a read's end opened the gate");
        assert!(pace.open(second + Duration::from_secs(1) + hold));
        // a look on another shard in the middle of the look that sees a read ended
        let read = pace.io_held(0, LatencyLevel::Standard, IoKind::Read);
        let third = second + Duration::from_secs(3);
        assert!(!pace.open(third));
        drop(read);
        let fourth = third + Duration::from_secs(1);
        {
            let (pace, looked) = (pace.clone(), looked.clone());
            at_step("open_write", move || looked.set(Some(pace.open(fourth))));
        }
        assert!(!pace.open(fourth), "the look that saw a read end opened the gate");
        assert_eq!(looked.take(), Some(false), "a look beside one that saw a read end opened the gate");
    }

    /// A foreground read on any shard's slot makes the device busy for every shard's scans, an
    /// idle read is the ceiling's alone, and a busy one takes the trickle's bytes too, nothing taken
    /// of either while the ceiling has none
    #[test]
    fn a_devices_pace_is_shared_by_its_shards() {
        // a ceiling of two credits a second and a trickle of one, each holding one at most
        let pace = TablePace::new(7, 2, 2 * CREDIT, CREDIT, Duration::from_millis(75), 4);
        assert!(!pace.busy());
        // idle: the ceiling's credit, then a wait of half a second for the next
        assert_eq!(pace.take(CREDIT, 0), Ok(()));
        assert!(pace.take(CREDIT, 0).is_err());
        assert_eq!(pace.idle_bytes(), CREDIT);
        // shard one's read makes the device busy for shard zero's scans too
        let read = pace.foreground(1, LatencyLevel::Standard);
        assert!(pace.busy());
        assert_eq!(pace.foreground_reads(), 1);
        // the ceiling holds none, so nothing is trickled
        assert!(pace.take(CREDIT, 0).is_err());
        assert_eq!(pace.trickled_bytes(), 0);
        // once the ceiling holds a credit again the trickle's is taken with it
        std::thread::sleep(Duration::from_millis(550));
        assert_eq!(pace.take(CREDIT, 0), Ok(()));
        assert_eq!(pace.trickled_bytes(), CREDIT);
        assert!(pace.take(CREDIT, 0).is_err());
        // and a slot past the node's shards still counts
        let other = pace.foreground(5, LatencyLevel::Standard);
        assert_eq!(pace.foreground_reads(), 2);
        drop((read, other));
        assert!(!pace.busy());
        assert_eq!(burst_of(40 * CREDIT), 4 * CREDIT);
    }

    /// What a byte of a device costs is learned from the time any scan read is in flight on it,
    /// reads in flight together counted once, and a read is charged that time from the scans'
    /// share of the device, which bounds their bytes a second by it ([F128](../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_scans_device_time_is_learned_from_its_reads() {
        // a share of ten milliseconds a second, holding one at most
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(10), 4);
        assert_eq!(pace.time_of(1 << 20), 0, "a cost was known before any read");
        // two reads in flight together over two milliseconds, half a mebibyte each
        let start = Instant::now();
        assert!(pace.start_read(start));
        assert!(pace.start_read(start + Duration::from_micros(100)));
        pace.end_read(512 << 10, start + Duration::from_millis(1));
        pace.end_read(512 << 10, start + Duration::from_millis(2));
        // the device was busy two milliseconds for a mebibyte, not three
        assert_eq!(pace.busy_time(), Duration::from_millis(2));
        let time = pace.time_of(1 << 20);
        assert!((1_999_000..=2_001_000).contains(&time), "a mebibyte costs {time} ns");
        // the share holds a millisecond, half a mebibyte's time, so a read is taken half a
        // mebibyte at a time and the next half waits a tenth of a second: five mebibytes a second
        let chunk = pace.chunk();
        assert!((511 << 10..=513 << 10).contains(&chunk), "a chunk of {chunk} bytes");
        assert_eq!(pace.take(chunk, pace.time_of(chunk)), Ok(()));
        let wait = pace.take(chunk, pace.time_of(chunk)).expect_err("the share held more than it was given");
        assert!(wait >= Duration::from_millis(95) && wait <= Duration::from_millis(105), "{wait:?}");
    }

    /// No read alone sets what a byte of a device costs, however slow, and a window slowed by
    /// something other than the scans' reads moves it at most 1.75 times, where a fast one lowers it
    /// a quarter of the way ([F128](../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_slow_window_or_a_lone_read_moves_a_devices_cost_little() {
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4);
        // a small read in flight sixty milliseconds is no window of its own
        let start = Instant::now();
        assert!(pace.start_read(start));
        pace.end_read(4096, start + Duration::from_millis(60));
        assert_eq!(pace.cost(), 0, "a lone small read set what every byte costs");
        // the rest of its mebibyte at once: sixty milliseconds a mebibyte, the first window's cost
        let start = start + Duration::from_millis(100);
        assert!(pace.start_read(start));
        pace.end_read(LEARN_BYTES - 4096, start);
        let first = pace.time_of(LEARN_BYTES);
        assert!((59_900_000..=60_100_000).contains(&first), "a mebibyte costs {first} ns");
        // a mebibyte over three seconds is counted as four times the cost, which moves it 1.75 times
        let start = start + Duration::from_millis(100);
        assert!(pace.start_read(start));
        pace.end_read(LEARN_BYTES, start + Duration::from_secs(3));
        let slowed = pace.time_of(LEARN_BYTES);
        assert!((104_900_000..=105_100_000).contains(&slowed), "a slow window moved it to {slowed} ns");
        // and a mebibyte over a millisecond lowers it a quarter of the way toward a millisecond
        let start = start + Duration::from_secs(4);
        assert!(pace.start_read(start));
        pace.end_read(LEARN_BYTES, start + Duration::from_millis(1));
        let fast = pace.time_of(LEARN_BYTES);
        assert!((78_900_000..=79_100_000).contains(&fast), "a fast window moved it to {fast} ns");
    }

    /// A chunk sized while its device was idle and taken once a foreground read is in flight is
    /// refused at once with nothing taken, and sized again for the trickle, so no take reads past
    /// what the trickle holds ([F128](../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_chunk_sized_idle_is_sized_again_once_its_device_is_busy() {
        // a ceiling of a gibibyte a second and a trickle of sixteen credits
        let pace = TablePace::new(7, 1, 1 << 30, 16 * CREDIT, Duration::from_secs(1), 4);
        let (idle, _) = pace.next_chunk(u64::MAX);
        assert_eq!(idle, burst_of(1 << 30));
        // a foreground read begins before the chunk is taken: refused with no wait, nothing taken
        let read = pace.foreground(0, LatencyLevel::Standard);
        assert_eq!(pace.take(idle, 0), Err(Duration::ZERO));
        assert_eq!((pace.idle_bytes(), pace.trickled_bytes()), (0, 0));
        // sized again it is the trickle's, and taken whole from it
        let (busy, _) = pace.next_chunk(u64::MAX);
        assert_eq!(busy, burst_of(16 * CREDIT));
        assert_eq!(pace.take(busy, 0), Ok(()));
        assert_eq!(pace.trickled_bytes(), busy);
        // the refused chunk's bytes were given back to the ceiling, which holds the rest of it now
        drop(read);
        assert_eq!(pace.take(idle - busy, 0), Ok(()));
    }

    /// No more than a device's bound of scan reads is in flight on it at once, and one that ends
    /// makes room for the next ([F128](../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_device_holds_at_most_its_scan_reads_in_flight() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let pace = Arc::new(TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 2));
                // two in flight, and a third waits
                let first = pace.read(4096, None).await.expect("a place");
                let second = pace.read(4096, None).await.expect("a place");
                assert_eq!(pace.scan_reads(), 2);
                assert!(!pace.start_read(Instant::now()));
                // one ends, and the third has its place
                drop(first);
                let third = pace.read(4096, None).await.expect("a place");
                assert_eq!(pace.scan_reads(), 2);
                drop((second, third));
                assert_eq!(pace.scan_reads(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A paced read asks its device once if its buckets hold it, and again only once it is due,
    /// never a poll at a time: one ask for a mebibyte where the credits of before asked sixteen
    /// ([O143](../../../docs/src/appendix/optimizations.md#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition))
    #[test]
    fn a_paced_read_asks_its_device_once_a_wait() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a ceiling of ten mebibytes a second, holding one
                let pace = Arc::new(TablePace::new(7, 1, 10 << 20, 10 << 20, Duration::from_secs(1), 4));
                let mut page = PagePace::new(pace.clone());
                // a mebibyte the ceiling holds passes on one ask
                page.take(1 << 20).await;
                assert_eq!(pace.asks(), 1);
                // the next waits once, for exactly a tenth of a second, and passes on its second ask
                let started = Instant::now();
                page.take(1 << 20).await;
                assert!(started.elapsed() >= Duration::from_millis(95), "{:?}", started.elapsed());
                assert_eq!(pace.asks(), 3, "a paced read polled its device");
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// Every shard asking for one device is handed the one pace, and a path under it that does not
    /// exist yet is that device's too
    #[test]
    fn every_shard_on_a_device_shares_its_pace() {
        let dir = std::env::temp_dir();
        let paces = Paces::new(4, &BulkLevel::default().disk_ceiling(100 << 20).disk_trickle(2 << 20).depth(4));
        let first = paces.of(&dir).expect("a device");
        let again = paces.of(&dir.join("not-made-yet").join("archives")).expect("its parent's device");
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(paces.all().len(), 1);
        assert_eq!((first.ceiling(), first.trickle()), (100 << 20, 2 << 20));
    }

    /// A page reads only as its device gives it bytes: at its trickle while a foreground read is
    /// in flight, a read past what the trickle holds taken a chunk at a time, and at once in the
    /// device's idle time
    #[test]
    fn a_page_waits_for_its_trickle_while_a_read_is_in_flight() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a trickle of sixteen credits a second, holding a tenth of a second's worth
                let pace = Arc::new(TablePace::new(7, 1, 1 << 30, 16 * CREDIT, Duration::from_secs(1), 4));
                let read = pace.foreground(0, LatencyLevel::Standard);
                let mut page = PagePace::new(pace.clone());
                // eight credits, taken 1.6 at a time: the first held, the other 6.4 at sixteen a
                // second, four tenths of a second
                let started = Instant::now();
                page.take(8 * CREDIT).await;
                let took = started.elapsed();
                assert!(took >= Duration::from_millis(350), "trickled 8 credits in {took:?}");
                assert!(page.waited() > Duration::ZERO);
                assert_eq!(pace.trickled_bytes(), 8 * CREDIT);
                // idle, the same bytes take no wait past the ceiling's
                drop(read);
                let mut idle = PagePace::new(pace.clone());
                let started = Instant::now();
                idle.take(8 * CREDIT).await;
                assert!(started.elapsed() < Duration::from_millis(100), "{:?}", started.elapsed());
                assert_eq!(idle.waited(), Duration::ZERO);
                assert_eq!(pace.idle_bytes(), 8 * CREDIT);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A page waiting for a whole burst of its device is served in its turn, never starved by pages
    /// taking small chunks back to back, which keep the bucket from ever filling
    /// ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md))
    #[test]
    fn a_large_take_is_never_starved_by_smaller_ones() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a ceiling of 160 credits a second, holding sixteen, emptied first so every take
                // waits for its rate
                let pace = Arc::new(TablePace::new(7, 1, 160 * CREDIT, 160 * CREDIT, Duration::from_secs(1), 16));
                let burst = pace.chunk();
                assert_eq!(burst, 16 * CREDIT);
                PagePace::new(pace.clone()).take(burst).await;
                // two pages taking a credit at a time, back to back, for a second
                let until = Instant::now() + Duration::from_secs(1);
                let small = |pace: Arc<TablePace>| {
                    glommio::spawn_local(async move {
                        let mut page = PagePace::new(pace);
                        while Instant::now() < until {
                            page.take(CREDIT).await;
                        }
                    })
                };
                let smalls = [small(pace.clone()), small(pace.clone())];
                glommio::timer::sleep(Duration::from_millis(20)).await;
                // a page asking a whole burst among them is served once the takes ahead of it are:
                // a tenth of a second for its burst, and a credit or two before it
                let started = Instant::now();
                PagePace::new(pace.clone()).take(burst).await;
                let took = started.elapsed();
                eprintln!("a whole burst among pages taking a credit at a time waited {took:?}");
                for small in smalls {
                    small.await;
                }
                assert!(
                    took < Duration::from_millis(400),
                    "a whole burst waited {took:?} behind pages taking a credit at a time"
                );
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A device counts the scan reads that waited for a place among its reads in flight and the pages'
    /// takes that waited for it, each with how long, and nothing for a read or a take that did not
    /// wait ([O155](../../../docs/src/appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold))
    #[test]
    fn a_device_counts_the_reads_and_takes_that_waited_for_it() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // two reads in flight at most, and a ceiling of 160 credits a second holding sixteen
                let pace = Arc::new(TablePace::new(7, 1, 160 * CREDIT, 160 * CREDIT, Duration::from_secs(1), 2));
                // two reads that find their places wait for nothing
                let first = pace.read(4096, None).await.expect("a place");
                let second = pace.read(4096, None).await.expect("a place");
                assert_eq!(pace.read_waits(), (0, Duration::ZERO));
                // a third waits until the first ends, 20 ms on
                let waiter = {
                    let pace = pace.clone();
                    glommio::spawn_local(async move { pace.read(4096, None).await.expect("a place") })
                };
                glommio::timer::sleep(Duration::from_millis(20)).await;
                drop(first);
                let third = waiter.await;
                let (waits, waited) = pace.read_waits();
                assert_eq!(waits, 1);
                assert!(waited >= Duration::from_millis(15), "a read that waited 20 ms counted {waited:?}");
                drop((second, third));
                // a take its buckets hold waits for nothing, and one past them waits for their rate
                let mut page = PagePace::new(pace.clone());
                assert!(page.take(CREDIT).await);
                assert_eq!(pace.take_waits(), (0, Duration::ZERO));
                assert!(page.take(16 * CREDIT).await);
                let (waits, waited) = pace.take_waits();
                assert_eq!(waits, 1);
                assert!(waited > Duration::ZERO);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A read waiting for room among its device's reads in flight takes the next place that frees,
    /// never passed by a reader that ends a read and starts another without yielding
    /// ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md))
    #[test]
    fn a_read_waits_its_turn_for_a_slot() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // one scan read in flight at most
                let pace = Arc::new(TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_secs(1), 1));
                // a reader holding the place a millisecond at a time, back to back, for half a second
                let until = Instant::now() + Duration::from_millis(500);
                let greedy = glommio::spawn_local({
                    let pace = pace.clone();
                    async move {
                        while Instant::now() < until {
                            let place = pace.read(4096, None).await.expect("a place");
                            glommio::timer::sleep(Duration::from_millis(1)).await;
                            drop(place);
                        }
                    }
                });
                glommio::timer::sleep(Duration::from_millis(5)).await;
                // a second reader is given the next place that frees
                let started = Instant::now();
                let place = pace.read(4096, None).await.expect("a place");
                let took = started.elapsed();
                eprintln!("a read waited {took:?} for a place another reader kept taking back");
                drop(place);
                greedy.await;
                assert!(
                    took < Duration::from_millis(100),
                    "a read waited {took:?} for a place a reader kept taking back"
                );
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A solid state device's scans that read it a few at a time between long idles, as an ordered
    /// page of whole rows does on a mixed layout, teach it what its reads cost awake, never what its
    /// wakes cost
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
    ///
    /// Each round leaves the device idle past a wake's gap, then one small read takes fourteen
    /// milliseconds, a 970 EVO's wake from its deepest power state, and two large reads take a
    /// millisecond each, awake. Taught every read, the device learned what its wakes cost too.
    #[test]
    fn a_read_that_wakes_its_device_teaches_it_nothing() {
        // a device a temporary directory is on, which no test's override calls a disk
        if super::super::devices::probe::test_rotational() {
            return;
        }
        let dir = std::env::temp_dir();
        if super::super::devices::probe::probe(&dir).is_ok_and(|facts| facts.rotational) {
            return;
        }
        LocalExecutorBuilder::default()
            .spawn(move || async move {
                let paces = Paces::new(1, &BulkLevel::default().disk_ceiling(1 << 30).disk_trickle(1 << 30).depth(4));
                let pace = paces.of(&dir).expect("a device");
                // two rounds: an idle past the gap, a wake, then half a mebibyte read awake
                for _ in 0..2 {
                    glommio::timer::sleep(Duration::from_millis(80)).await;
                    let wake = pace.read(4096, None).await.expect("a place");
                    glommio::timer::sleep(Duration::from_millis(14)).await;
                    drop(wake);
                    for _ in 0..2 {
                        let read = pace.read(256 << 10, None).await.expect("a place");
                        glommio::timer::sleep(Duration::from_millis(1)).await;
                        drop(read);
                    }
                }
                // a mebibyte read awake in about four milliseconds, a timer's slack aside, where the
                // wakes' twenty-eight would have made it seven times that
                let cost = pace.time_of(LEARN_BYTES);
                assert!(cost > 0, "a mebibyte read awake taught the device no cost");
                assert!(
                    cost < 10_000_000,
                    "the device learned that a mebibyte costs {cost} ns: its wakes taught it"
                );
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// Every read placed while a waking read is in flight waits for the same wake and teaches
    /// nothing, the first placed after it ends teaches; a foreground read in flight says the device is
    /// awake; and a rotational disk is never taken to be waking, its seeks taught as they are
    /// ([item 467](../../../docs/src/appendix/resolved/scan-cost-taught-by-device-wakes.md))
    #[test]
    fn a_wake_holds_the_reads_placed_during_it_and_no_more() {
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4).with_wakes(true);
        // idle past the gap: the first read may be waking it, and the one placed beside it waits too
        let start = Instant::now() + WAKE_GAP;
        assert_eq!(pace.place(start), Some(Placement::Opens(start)));
        assert_eq!(pace.place(start + Duration::from_micros(10)), Some(Placement::Beside));
        // the first answers after fourteen milliseconds, the device awake, and what is placed now
        // teaches; with no cost learned the wake is judged asleep, and teaches nothing (item 488)
        pace.end_place(4096, start + Duration::from_millis(14), Placement::Opens(start));
        assert_eq!(pace.place(start + Duration::from_millis(14)), Some(Placement::Awake));
        pace.end_place(4096, start + Duration::from_millis(15), Placement::Beside);
        pace.end_place(LEARN_BYTES, start + Duration::from_millis(16), Placement::Awake);
        // the window learned only the awake read's two milliseconds, the first of them beside a waking
        // read still in flight, over its mebibyte
        let learned = pace.time_of(LEARN_BYTES);
        assert!((1_999_000..=2_001_000).contains(&learned), "a mebibyte costs {learned} ns");
        assert_eq!((pace.wake_reads(), pace.wake_reads_taught()), (2, 0));
        // a foreground read in flight says the device is awake, however long its scans left it
        let later = start + Duration::from_secs(1);
        let foreground = pace.foreground(0, LatencyLevel::Standard);
        assert_eq!(pace.place(later), Some(Placement::Awake));
        pace.end_place(4096, later, Placement::Awake);
        drop(foreground);
        // a rotational disk's read after any idle is taught as it is
        let disk = TablePace::new(8, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4).with_wakes(false);
        assert_eq!(disk.place(Instant::now() + Duration::from_secs(1)), Some(Placement::Awake));
        assert!(!disk.wakes() && pace.wakes());
    }

    /// A device taught a cost a byte several times what its reads take, whose scans the share then
    /// spaces past a wake's gap, learns what they take: a read that may be waking it but answers as
    /// an awake device does teaches it
    /// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    ///
    /// At 200 ns a byte a 32 KiB read is charged 6.5 ms of a share of 75 a second, so the pace places
    /// the reads about 100 ms apart, every one after the device's scans left it idle past the gap.
    /// Each answers in 0.8 ms, 25 ns a byte. Taken for wakes, none of them taught it anything.
    #[test]
    fn a_cost_learned_too_high_is_unlearned_by_reads_the_pace_spaces_apart() {
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4).with_wakes(true);
        // taught 200 ns a byte by the reads of another scan before this one
        pace.set_cost(200_000);
        // eight mebibytes in reads of 32 KiB, each placed 100 ms after the last one ended and answered
        // in 0.8 ms
        let mut at = Instant::now();
        for _ in 0..256 {
            at += Duration::from_millis(100);
            let placed = pace.place(at).expect("a place");
            at += Duration::from_micros(800);
            pace.end_place(32 << 10, at, placed);
        }
        // eight windows of what the reads took, each a quarter of the way down from 200 ns
        let cost = pace.cost();
        assert!(
            cost < 60_000,
            "the device still costs {cost} ps a byte: every read the pace spaced apart was taken for a wake"
        );
        // every read opened a wake, and every wake answered awake
        assert_eq!((pace.wake_reads(), pace.wake_reads_taught()), (256, 256));
    }

    /// A wake that answers as a sleeping drive does teaches nothing, a cost learned or not: neither
    /// the read that opened it nor a read placed beside it while the drive woke, even one that ended
    /// first
    /// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    #[test]
    fn a_wake_answered_slower_than_its_cost_teaches_nothing() {
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4).with_wakes(true);
        // taught 30 ns a byte by reads awake
        pace.set_cost(30_000);
        // left idle 300 ms: the read placed now opens a wake, and one placed while it waits waits too
        let start = Instant::now() + Duration::from_millis(300);
        assert_eq!(pace.place(start), Some(Placement::Opens(start)));
        assert_eq!(pace.place(start + Duration::from_millis(5)), Some(Placement::Beside));
        // the read beside it answers first, its 64 KiB held for the wake's verdict, then the opening
        // read's 4 KiB after 14 ms, a deep sleep's exit and 114 times what they were learned to cost
        pace.end_place(64 << 10, start + Duration::from_millis(14), Placement::Beside);
        pace.end_place(4096, start + Duration::from_millis(14), Placement::Opens(start));
        assert_eq!(pace.cost(), 30_000, "a wake taught the device what a byte costs");
        // a mebibyte read awake after it, in 26 ms, is all the window learns from
        let after = start + Duration::from_millis(15);
        assert_eq!(pace.place(after), Some(Placement::Awake));
        pace.end_place(LEARN_BYTES, after + Duration::from_millis(26), Placement::Awake);
        let shown = 26_000_000 * 1_000 / LEARN_BYTES;
        assert_eq!(pace.cost(), (30_000 * 3 + shown) / 4, "the wake's time or bytes joined the window");
        // two reads taken for the wake's, neither of them taught
        assert_eq!((pace.wake_reads(), pace.wake_reads_taught()), (2, 0));
    }

    /// A wake whose opening read answers within twice what its bytes were learned to cost found the
    /// device awake: its time, the bytes of a read beside it that ended first, and a read beside it
    /// still in flight all teach as awake reads do
    /// ([item 488](../../../docs/src/appendix/resolved/scan-cost-unlearned-past-a-wake.md))
    #[test]
    fn a_wake_answered_awake_teaches_the_reads_beside_it() {
        let pace = TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 4).with_wakes(true);
        // taught 200 ns a byte, eight times what its reads take
        pace.set_cost(200_000);
        // idle past the gap: a 32 KiB read opens a wake, and two are placed beside it
        let start = Instant::now() + Duration::from_millis(100);
        assert_eq!(pace.place(start), Some(Placement::Opens(start)));
        assert_eq!(pace.place(start + Duration::from_micros(100)), Some(Placement::Beside));
        assert_eq!(pace.place(start + Duration::from_micros(200)), Some(Placement::Beside));
        // the first beside it ends first, its 480 KiB held for the verdict
        pace.end_place(480 << 10, start + Duration::from_millis(12), Placement::Beside);
        assert_eq!(pace.cost(), 200_000);
        // the opening read answers in 12.5 ms, under twice the 6.5 ms its bytes were learned to cost
        pace.end_place(32 << 10, start + Duration::from_micros(12_500), Placement::Opens(start));
        // and the last, 512 KiB, ends in 25 ms, closing a window of a mebibyte over all 25 of them
        pace.end_place(512 << 10, start + Duration::from_millis(25), Placement::Beside);
        let shown = 25_000_000 * 1_000 / LEARN_BYTES;
        assert_eq!(pace.cost(), (200_000 * 3 + shown) / 4, "the wake answered awake taught the wrong window");
        // all three taken for the wake's, and all three taught
        assert_eq!((pace.wake_reads(), pace.wake_reads_taught()), (3, 3));
    }

    /// A device's scans are paced by what the kernel says its disk is unless a root names it: a
    /// rotational one keeps the ceiling and trickle every device had before levels, 100 MiB and 2 MiB a
    /// second, and a solid state one is gated by level with a 5 ms hold, bound by no ceiling of its own,
    /// and may be woken by its scans' reads (O208, item 467,
    /// [F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn a_devices_pace_follows_what_is_known_of_its_disk() {
        // the product's Bulk settings
        let bulk = BulkLevel::default();
        let paces = Paces::new(1, &bulk);
        // a temporary directory's device, which a test's override may call a disk
        let dir = std::env::temp_dir();
        let rotational = super::super::devices::probe::probe(&dir).is_ok_and(|facts| facts.rotational)
            || super::super::devices::probe::test_rotational();
        let pace = paces.of(&dir).expect("a device");
        // gated unless its disk is rotational, the disk's ceiling and trickle held whatever the kind
        assert_eq!(pace.gate(), (!rotational).then_some(Duration::from_millis(5)), "rotational: {rotational}");
        assert_eq!((pace.ceiling(), pace.trickle()), (100 << 20, 2 << 20));
        // each kind its own, whatever the test's disks are, and only a solid state one may be woken by
        // its scans' reads (item 467)
        let solid = paces.made(7, false);
        let disk = paces.made(8, true);
        assert_eq!((solid.gate(), disk.gate()), (Some(Duration::from_millis(5)), None));
        assert!(solid.wakes() && !disk.wakes());
        // a solid state device's Bulk is bound by no ceiling while it is open, a disk's by its ceiling
        assert_eq!((solid.second_bytes(), disk.second_bytes()), (u64::MAX, 100 << 20));
        // and a hold named is every solid state device's
        let named = Paces::new(1, &BulkLevel::default().hold(Duration::from_millis(1)));
        assert_eq!(named.made(7, false).gate(), Some(Duration::from_millis(1)));
    }

    /// A root that names its device's media is taken at its word whatever the kernel says, and two
    /// roots on one device naming different media are refused by name
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn a_roots_named_media_overrides_the_probe() {
        let bulk = BulkLevel::default();
        // a root not made yet, on the temporary directory's device
        let dir = std::env::temp_dir();
        let root = dir.join("named-media-root");
        // named rotational: a disk's pace, ungated, never woken
        let disk = Paces::new(1, &bulk)
            .with_media(&[(root.clone(), Media::Rotational)])
            .expect("one media for the device");
        let pace = disk.of(&dir).expect("a device");
        assert_eq!(pace.gate(), None);
        assert!(!pace.wakes());
        // named solid state: gated, whatever a test's override calls the device
        let solid = Paces::new(1, &bulk)
            .with_media(&[(root.clone(), Media::SolidState)])
            .expect("one media for the device");
        assert_eq!(solid.of(&dir).expect("a device").gate(), Some(Duration::from_millis(5)));
        // two roots on one device naming one media are taken, and naming two refused by name
        assert!(Paces::new(1, &bulk)
            .with_media(&[(dir.clone(), Media::Rotational), (root.clone(), Media::Rotational)])
            .is_ok());
        let refused = Paces::new(1, &bulk)
            .with_media(&[(dir.clone(), Media::Rotational), (root, Media::SolidState)])
            .expect_err("two media for one device were taken");
        assert!(
            refused.contains("rotational") && refused.contains("solid_state") && refused.contains(&dir.display().to_string()),
            "{refused}"
        );
    }

    /// Every I/O on a device is counted at its level in its shard's slot: Bulk's shuts nothing, and a
    /// Standard or Critical read or write, a WAL's sync among them, shuts a solid state device's gate
    /// while it is in flight and for a hold past the look that saw it end, even one that began and
    /// ended between two looks; a disk's trickle binds on reads alone
    /// ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn every_io_on_a_device_is_counted_at_its_level() {
        let hold = Duration::from_millis(5);
        let pace = TablePace::new(7, 2, CREDIT, CREDIT, Duration::from_millis(75), 16).with_gate(hold);
        let now = Instant::now();
        // nothing counted yet, and a gate that never saw any I/O is open
        for level in [LatencyLevel::Critical, LatencyLevel::Standard, LatencyLevel::Bulk] {
            assert_eq!(pace.counted(level), 0, "{level:?}");
        }
        assert!(pace.open(now));
        // a Bulk read is counted at its level and shuts nothing
        let bulk = pace.io(0, LatencyLevel::Bulk, IoKind::Read);
        assert_eq!(pace.counted(LatencyLevel::Bulk), 1);
        assert!(!pace.contended() && pace.open(now));
        drop(bulk);
        assert!(pace.open(now));
        // a get's read at Critical on one shard and a WAL's batch at Standard on the other, each counted
        // at its level and in flight until it ends
        let read = pace.foreground(1, LatencyLevel::Critical);
        let wal = pace.io(0, LatencyLevel::Standard, IoKind::Write);
        assert_eq!((pace.counted(LatencyLevel::Critical), pace.counted(LatencyLevel::Standard)), (1, 1));
        assert_eq!((pace.foreground_reads(), pace.writes_in_flight()), (1, 1));
        assert!(pace.busy() && pace.contended());
        // shut while either is in flight, however long ago the gate last looked
        assert!(!pace.open(now + Duration::from_secs(1)));
        drop(read);
        assert!(!pace.open(now + Duration::from_secs(1)));
        drop(wal);
        assert_eq!((pace.foreground_reads(), pace.writes_in_flight()), (0, 0));
        // both ended: shut from the look that saw them end until a hold past it
        let later = now + Duration::from_secs(2);
        assert!(!pace.open(later));
        assert!(!pace.open(later + Duration::from_millis(4)));
        assert!(pace.open(later + hold));
        // an I/O begun and ended between two looks shuts it from the look that sees it ended
        drop(pace.io(1, LatencyLevel::Standard, IoKind::Write));
        assert!(!pace.open(later + Duration::from_millis(10)));
        assert!(pace.open(later + Duration::from_millis(15)));
        assert_eq!(pace.counted(LatencyLevel::Standard), 2);
        // a disk has no gate, and its trickle binds while a read is in flight, never a write
        let disk = TablePace::new(8, 1, CREDIT, CREDIT, Duration::from_millis(75), 16);
        assert!(!disk.open(now));
        let write = disk.io(0, LatencyLevel::Standard, IoKind::Write);
        assert!(!disk.busy() && disk.contended());
        drop(write);
        let read = disk.foreground(0, LatencyLevel::Standard);
        assert!(disk.busy());
        drop(read);
    }

    /// An object store's Bulk piece held to its floor takes its device's last floor piece's time from the
    /// share, a millisecond before any was measured and never more than the share's burst at once; its
    /// time is settled once it ends, what it did not use given back and what it used past its take owed,
    /// a second's share at most, so a piece longer than the burst still costs its whole time
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    #[test]
    fn a_floor_piece_takes_its_measured_time_from_the_share() {
        // a share of 75 ms a second, holding 7.5 ms at once
        let (rate, burst) = (75_000_000.0, 7_500_000.0);
        let pace = TablePace::new(7, 1, CREDIT, CREDIT, Duration::from_millis(75), 16).with_gate(Duration::from_millis(5));
        // the share refills while the test runs, 75 ns a microsecond, so every figure is read within a
        // millisecond's refill of it
        let near = |held: f64, want: f64| (held - want).abs() <= rate / 1_000.0;
        // nothing measured yet: a millisecond taken
        assert_eq!(pace.floor_estimate(), 1_000_000);
        assert_eq!(pace.take_floor(), Ok(1_000_000));
        assert!(near(pace.share_held(), burst - 1_000_000.0), "{}", pace.share_held());
        // it took 400 µs: 600 µs given back, and 400 µs the next piece's estimate
        pace.settle_floor(1_000_000, Duration::from_micros(400));
        assert_eq!(pace.floor_estimate(), 400_000);
        assert!(near(pace.share_held(), burst - 400_000.0), "{}", pace.share_held());
        // the next took 20 ms, past the burst: the share owes what it held less, about 12.9 ms
        assert_eq!(pace.take_floor(), Ok(400_000));
        pace.settle_floor(400_000, Duration::from_millis(20));
        assert!(near(pace.share_held(), burst - 20_400_000.0), "{}", pace.share_held());
        assert_eq!(pace.floor_time(), 20_400_000);
        // so the next waits until the debt is paid back and a burst more is held: about 0.27 s
        let wait = pace.take_floor().expect_err("a piece was let on while its share owed");
        assert!(wait > Duration::from_millis(250) && wait <= Duration::from_millis(280), "{wait:?}");
        // and the debt is never more than a second's share, however long a piece took
        pace.settle_floor(1, Duration::from_secs(10));
        assert!(pace.share_held() >= -rate - 1.0, "{}", pace.share_held());
        // a take its piece never used is given back whole, its estimate kept
        let fresh = TablePace::new(8, 1, CREDIT, CREDIT, Duration::from_millis(75), 16).with_gate(Duration::from_millis(5));
        let taken = fresh.take_floor().expect("a full share");
        fresh.refund_floor(taken);
        assert!(near(fresh.share_held(), burst), "{}", fresh.share_held());
        assert_eq!(fresh.floor_estimate(), 1_000_000);
    }

    /// An object executor's I/O is counted at its level in a slot of its own past the shards', on the
    /// pace its slice's device's claim made: a solid state device's Bulk is open only once nothing higher
    /// was in flight within its hold, a disk's while nothing higher is in flight, Bulk's own I/O shuts
    /// neither, and a root that names its device's media decides it over the claim
    /// ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    #[test]
    fn an_object_read_is_counted_at_its_level_on_its_devices_pace() {
        let dir = std::env::temp_dir();
        let bulk = BulkLevel::default();
        // two shards and one object executor, whose slot is the third
        let claimed = Paces::new(3, &bulk);
        let pace = claimed.of_media(&dir, Some(false)).expect("a device");
        let slot = PaceSlot { pace: pace.clone(), slot: 2 };
        let now = Instant::now();
        assert!(pace.open_to_bulk(now));
        // a Bulk read is counted at Bulk and shuts nothing
        let bulk_read = slot.io(LatencyLevel::Bulk, IoKind::Read);
        assert_eq!(pace.counted(LatencyLevel::Bulk), 1);
        assert!(pace.open_to_bulk(now));
        drop(bulk_read);
        // a Critical read is the device's read at Critical, which shuts it while in flight and a hold after
        let read = slot.io(LatencyLevel::Critical, IoKind::Read);
        assert_eq!((pace.counted(LatencyLevel::Critical), pace.foreground_reads()), (1, 1));
        assert!(!pace.open_to_bulk(now + Duration::from_secs(1)));
        drop(read);
        let later = now + Duration::from_secs(2);
        assert!(!pace.open_to_bulk(later));
        assert!(pace.open_to_bulk(later + bulk.hold.0));
        // a Standard apply is the device's write
        let apply = slot.io(LatencyLevel::Standard, IoKind::Write);
        assert_eq!((pace.counted(LatencyLevel::Standard), pace.writes_in_flight()), (1, 1));
        drop(apply);
        assert_eq!(pace.writes_in_flight(), 0);
        // a pace counts a piece taken open and one held to its floor apart
        pace.count_take(true);
        pace.count_take(false);
        pace.count_take(false);
        assert_eq!(pace.gate_takes(), (1, 2));
        // a disk its claim found rotational has no gate: open while nothing higher is in flight
        let disks = Paces::new(3, &bulk);
        let disk = disks.of_media(&dir, Some(true)).expect("a device");
        let slot = PaceSlot { pace: disk.clone(), slot: 2 };
        assert!(disk.open_to_bulk(now));
        let write = slot.io(LatencyLevel::Standard, IoKind::Write);
        assert!(!disk.open_to_bulk(now));
        drop(write);
        assert!(disk.open_to_bulk(now));
        // and a root that names its device rotational decides it whatever the claim found
        let named = Paces::new(3, &bulk)
            .with_media(&[(dir.clone(), Media::Rotational)])
            .expect("a named root");
        let named = named.of_media(&dir, Some(false)).expect("a device");
        let write = named.io(2, LatencyLevel::Standard, IoKind::Write);
        assert!(!named.open_to_bulk(now + Duration::from_secs(5)));
        drop(write);
        assert!(named.open_to_bulk(now + Duration::from_secs(5)));
    }

    /// [Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md). Two volumes of one drive
    /// share the drive's pace, so a Standard read through either shuts Bulk on both, within the hold after it
    /// ends, and a volume on another drive keeps a gate of its own, open throughout
    #[test]
    fn two_volumes_of_one_drive_share_its_gate() {
        // a path for every volume, whose media each ask names solid state, and the default hold
        let dir = std::env::temp_dir();
        let hold = Duration::from_millis(5);
        // volumes 1 and 2 on drive 10, as LVM's volumes on one SSD are, and volume 3 on drive 20
        let paces = Paces::new(2, &BulkLevel::default().hold(hold)).with_drives(&[(1, 10), (2, 10), (3, 20)]);
        let first = paces.of_volume(1, &dir, Some(false));
        let second = paces.of_volume(2, &dir, Some(false));
        let other = paces.of_volume(3, &dir, Some(false));
        // one pace for the drive's two volumes, kept by the drive, and another for the other drive
        assert!(Arc::ptr_eq(&first, &second), "two volumes of one drive have a pace each: {} and {}", first.device(), second.device());
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!((first.device(), other.device()), (10, 20));
        assert_eq!(paces.all().len(), 2);
        let now = Instant::now();
        assert!(second.open_to_bulk(now) && other.open_to_bulk(now));
        // a get's read at Standard through the first volume shuts the gate the second sees, and never the other drive's
        let read = first.foreground(0, LatencyLevel::Standard);
        assert!(!second.open_to_bulk(now + Duration::from_secs(1)));
        assert!(other.open_to_bulk(now + Duration::from_secs(1)));
        drop(read);
        // shut within the hold past the look that saw it end, open past it
        let later = now + Duration::from_secs(2);
        assert!(!second.open_to_bulk(later));
        assert!(!second.open_to_bulk(later + Duration::from_millis(4)));
        assert!(second.open_to_bulk(later + hold));
        assert!(other.open_to_bulk(later + Duration::from_millis(4)));
    }

    /// What a warning of a guessed media said, its path
    #[derive(Default)]
    struct Guess {
        /// Its message
        msg: Option<String>,
        /// The path it named
        path: Option<String>,
    }

    impl tracing::field::Visit for Guess {
        /// Keep the message, which is recorded as a string
        ///
        /// # Arguments
        ///
        /// * `field` - The field being recorded
        /// * `value` - Its value
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            // the message alone is a string
            if field.name() == "msg" {
                self.msg = Some(value.to_owned());
            }
        }

        /// Keep the path, which is recorded by its display
        ///
        /// # Arguments
        ///
        /// * `field` - The field being recorded
        /// * `value` - Its value
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            // the path a warning names, as it displays
            if field.name() == "path" {
                self.path = Some(format!("{value:?}"));
            }
        }
    }

    /// A layer keeping the path of every warning that a root's media is a guess
    struct Guesses(Arc<std::sync::Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Guesses {
        /// Keep this event's path if it warns that a media is a guess
        ///
        /// # Arguments
        ///
        /// * `event` - The event being logged
        /// * `_ctx` - The context of the subscriber this layer is part of
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            // read what the event says, and keep a warning of a guess
            let mut guess = Guess::default();
            event.record(&mut guess);
            let guessed = guess.msg.as_deref().is_some_and(|msg| msg.starts_with("the kernel names no media"));
            if *event.metadata().level() == tracing::Level::WARN && guessed {
                self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(guess.path.unwrap_or_default());
            }
        }
    }

    /// [Resolved #541](../../../docs/src/appendix/resolved/root-media-unread.md). A root whose device
    /// the probe cannot read the media of is still gated as solid state, and the node warns once, as its
    /// pace is made, that its media is a guess; a tmpfs root's memory and a root that names its media
    /// are no guess, and are not warned of
    #[test]
    fn a_root_whose_media_the_probe_cannot_read_is_warned_of() {
        use tracing_subscriber::layer::SubscriberExt;
        // a test that calls every device rotational has no guess to warn of
        if crate::server::devices::probe::test_rotational() {
            return;
        }
        let warned = Arc::new(std::sync::Mutex::new(Vec::new()));
        let bulk = BulkLevel::default();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(Guesses(warned.clone())), || {
            // every event's interest judged again with this subscriber among them
            tracing::callsite::rebuild_interest_cache();
            // /proc is on an anonymous device whose mount names no block device, so no disk is found
            let paces = Paces::new(1, &bulk);
            let proc = paces.of(std::path::Path::new("/proc")).expect("a device");
            // gated as solid state still, and warned of once however often its device is asked for
            assert_eq!(proc.gate(), Some(bulk.hold.0));
            let again = paces.of(std::path::Path::new("/proc/self")).expect("a device");
            assert!(Arc::ptr_eq(&proc, &again));
            // tmpfs is memory, which no media need be named for
            if std::path::Path::new("/dev/shm").is_dir() {
                assert!(paces.of(std::path::Path::new("/dev/shm")).expect("a device").gate().is_some());
            }
            // and a root that names its media is taken at its word, with nothing guessed
            let named = Paces::new(1, &bulk)
                .with_media(&[(std::path::PathBuf::from("/proc"), Media::Rotational)])
                .expect("one media for the device");
            assert_eq!(named.of(std::path::Path::new("/proc")).expect("a device").gate(), None);
        });
        // one warning, of /proc alone
        assert_eq!(*warned.lock().unwrap_or_else(std::sync::PoisonError::into_inner), vec!["/proc".to_string()]);
    }

    /// Two roots on volumes of one drive that name different media are refused, as two on one volume are: a
    /// media is its drive's ([Resolved #549](../../../docs/src/appendix/resolved/device-gate-by-drive.md))
    #[test]
    fn roots_on_volumes_of_one_drive_name_one_media() {
        let bulk = BulkLevel::default();
        // two roots on two filesystems, the temporary directory's and the crate's, taken as one drive's
        let (tmp, crate_dir) = (std::env::temp_dir(), std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        let volumes = [device_of(&tmp).expect("a volume"), device_of(&crate_dir).expect("a volume")];
        let drives = [(volumes[0], u64::MAX), (volumes[1], u64::MAX)];
        // naming one media is taken, and two refused by name
        assert!(Paces::new(1, &bulk)
            .with_drives(&drives)
            .with_media(&[(tmp.clone(), Media::Rotational), (crate_dir.clone(), Media::Rotational)])
            .is_ok());
        let refused = Paces::new(1, &bulk)
            .with_drives(&drives)
            .with_media(&[(tmp.clone(), Media::Rotational), (crate_dir.clone(), Media::SolidState)])
            .expect_err("two media for one drive were taken");
        assert!(refused.contains(&tmp.display().to_string()) && refused.contains(&crate_dir.display().to_string()), "{refused}");
        // and the media named is the drive's, whichever volume's path asks
        let named = Paces::new(1, &bulk)
            .with_drives(&drives)
            .with_media(&[(tmp.clone(), Media::Rotational)])
            .expect("one media for the drive");
        assert_eq!(named.of_media(&crate_dir, Some(false)).expect("a device").gate(), None);
    }

    /// A solid state device's gate lets Bulk on unpaced while no Standard or Critical I/O was in flight
    /// within its hold, sixteen reads deep, and holds it to its share alone at the same depth while one
    /// is in flight or was within the hold; a disk keeps the ceiling and trickle
    /// ([X43](../../../docs/src/future-work/scans/latency-levels-priced.md), F175)
    #[test]
    fn the_gate_holds_bulk_to_its_floor_while_standard_io_is_in_flight() {
        // a 30 ms hold on a device sixteen reads deep, its ceiling and trickle a credit each, which a gated
        // device never reads, its share 75 ms a second, so 7.5 ms at once
        let burst = 7_500_000;
        let hold = Duration::from_millis(30);
        let pace = TablePace::new(7, 1, CREDIT, CREDIT, Duration::from_millis(75), 16).with_gate(hold);
        let now = Instant::now();
        // open: past the ceiling and the share both, again and again, each counted as taken idle
        assert!((0..3).all(|_| pace.take(16 * CREDIT, burst) == Ok(())));
        assert_eq!((pace.gate_takes(), pace.idle_bytes()), ((3, 0), 48 * CREDIT));
        // and sixteen reads placed, the seventeenth not
        assert!((0..16).all(|_| pace.start_read(now)));
        assert!(!pace.start_read(now));
        (0..16).for_each(|_| pace.end_read(CREDIT, now));
        // a WAL's write in flight shuts it: bytes past the ceiling and the trickle still taken before a
        // cost is learned, but the share's burst once only once one is
        let wal = pace.io(0, LatencyLevel::Standard, IoKind::Write);
        assert!((0..3).all(|_| pace.take(16 * CREDIT, 0) == Ok(())));
        assert_eq!(pace.take(CREDIT, burst), Ok(()));
        assert!(pace.take(CREDIT, burst).is_err());
        // still sixteen deep while shut
        assert!((0..16).all(|_| pace.start_read(now)));
        assert!(!pace.start_read(now));
        (0..16).for_each(|_| pace.end_read(CREDIT, now));
        assert_eq!((pace.gate_takes(), pace.trickled_bytes()), ((3, 4), 49 * CREDIT));
        // the write ended: shut for its hold, then open again, the spent share passed over
        drop(wal);
        assert!(!pace.open(Instant::now()));
        std::thread::sleep(hold + Duration::from_millis(10));
        assert_eq!(pace.take(CREDIT, burst), Ok(()));
        // with no gate, today's pace: the ceiling's credit once, then a wait
        let today = TablePace::new(7, 1, CREDIT, CREDIT, Duration::from_millis(75), 16);
        assert_eq!(today.take(16 * CREDIT, 0), Ok(()));
        assert!(today.take(16 * CREDIT, 0).is_err());
    }

    /// A Standard or Critical scan read is never held: it takes no place among its device's Bulk reads
    /// and waits for none, is counted as the device's read at its level until it ends, and its page takes
    /// nothing of its device's pace ([F175](../../../docs/src/features/latency-levels-at-a-device.md))
    #[test]
    fn a_standard_scan_read_is_never_held_and_is_counted_as_the_devices_read() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a gated device with one Bulk read in flight at most
                let pace = Arc::new(
                    TablePace::new(7, 2, CREDIT, CREDIT, Duration::from_millis(75), 1).with_gate(Duration::from_millis(5)),
                );
                // a Bulk read takes the one place there is
                let bulk = pace.read_at(4096, None, ReadAt::bulk(0)).await.expect("a place");
                // a Standard read beside it waits for none, counted as the device's read on its shard
                let standard = ReadAt {
                    level: LatencyLevel::Standard,
                    slot: 1,
                };
                let read = pace.read_at(4096, None, standard).await.expect("never held");
                assert_eq!(pace.foreground_reads(), 1);
                assert_eq!((pace.counted(LatencyLevel::Bulk), pace.counted(LatencyLevel::Standard)), (1, 1));
                assert!(!pace.open(Instant::now()));
                drop(read);
                assert_eq!(pace.foreground_reads(), 0);
                drop(bulk);
                // and a Standard page takes nothing of its device's pace, however much it reads
                let mut page = PagePace::new(pace.clone()).at(standard);
                assert!(page.take(1 << 40).await);
                assert_eq!((page.waited(), pace.idle_bytes(), pace.trickled_bytes()), (Duration::ZERO, 0, 0));
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }
}
