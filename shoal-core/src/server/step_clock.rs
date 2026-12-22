//! A step's clock: how long a step held its shard's loop by the wall, and how much of that its
//! thread spent on its own cpu ([F130](../../../docs/src/features/loop-steps-by-kind.md))
//!
//! A walk page holds its shard's loop in steps, a capture and its encode steps, and W12 fails a
//! scan whose step passes 100 µs. A step can pass it by its own work, or because its thread was
//! off its cpu for part of it: preempted by the kernel's io_uring workers bound to the same cpu
//! ([O147](../../../docs/src/appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu))
//! or any other thread. The wall cannot tell them apart; the thread's own cpu clock can.
//!
//! The thread's clock is `CLOCK_THREAD_CPUTIME_ID`, which the kernel brings up to date as it is
//! read, to the nanosecond. It has no vDSO path, so each read is a system call: 0.45 µs on europa
//! and 0.62 µs on a Zen1 host, measured 2026-11-01, two a step.
//!
//! # Invariants
//!
//! **A clock is started and stopped on one thread with nothing awaited between**: a thread's cpu
//! clock is its own, and a step that awaited would count its wait as its wall. Both steps it times
//! are synchronous on their loop.
//!
//! **A step's own cpu is never more than its wall**: the cpu is read after the wall at the start
//! and before it at the stop, so its interval lies inside the wall's, and it is clamped besides. A
//! clock that cannot read the thread's cpu counts a step's cpu as its wall, so no step is ever
//! taken for one its thread was preempted in without the evidence of it.
//!
//! **A long step says what the kernel did to its thread inside it**
//! ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md)):
//! the page faults it took and the times it was switched off its cpu, from the thread's own
//! counters (`getrusage(RUSAGE_THREAD)`), which the kernel bumps as each happens. A fault's time is
//! the thread's own cpu on any kernel; an interrupt's is too on a kernel without irq time
//! accounting, as the lab's are, and nothing counts it a step, so a step past its bound on its own
//! cpu with no fault was held by its work or by the interrupts its cpu took. The counters are read
//! before the clock starts and, only for a step past 100 µs by the wall, after it stops, so neither
//! read is inside the time a step is judged on: one more system call a step, 0.40 µs on a Zen1 host
//! and 0.34 µs on europa.
//!
//! **A future's own cpu is read across each of its polls alone**
//! ([F157](../../../docs/src/features/scan-cpu-by-part.md)): a task that awaits holds no clock across
//! the await, so its waits for I/O, a timer or another thread are never its cpu, and the tasks its
//! executor runs between its polls are theirs. ~~The thread's clock is read at each poll's start and
//! end, two system calls a poll~~: they came to 4 to 5% of a scan's shard, since an archived walk's
//! readers poll 7.6 times and its merge 4
//! ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)).
//!
//! **A page's part counts each poll's wall as its own cpu, and reads no thread clock, unless a test
//! asked** (O212, [`PollClock`]): a page's merge, wave readers and task are made with
//! [`PollClock::of_pages`], which is the wall unless `faults::exact_poll_cpu` was set. A pinned shard's
//! thread spends a poll's wall on its cpu but for what the kernel took from it inside the poll, a switch
//! out or a wait it blocked in, so the figure is an upper bound by that; an interrupt's time is the
//! thread's own cpu either way on a kernel without irq time accounting, as europa's and the lab's are.
//! Nothing a node decides reads it, only its figures. A test that judges a part's own cpu apart from
//! its thread's switches asks for the thread's clock, and a step whose cpu teaches a bound or is judged
//! (a [`StepClock`], a [`StepPolls`]) always reads it.
//!
//! **A task's step is timed a poll at a time**
//! ([item 450](../../../docs/src/appendix/resolved/ordered-index-steps-counted.md)): an ordered page's step
//! of its order index runs on its page's task and awaits its index's pages, its pace and its budget, so no one
//! clock can span it. Each poll of it is a step of its own ([`StepPolls`]), its clock started as the poll
//! begins and stopped as it returns, so the invariant above holds of it: a poll never spans an await that
//! waited, and an await that did not wait is the work it was.
//!
//! **A long poll's parts are timed only while a test records them**
//! ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)):
//! a page's merge and task say where each part of their work begins ([`enter_poll_part`]), and a
//! poll of one ([`PolledCpu::of`]) splits its wall among the parts it ran. Until a test records, an
//! entry and a poll each cost one load of the recording's flag. A part's clock is started at the
//! poll's own wall and stopped at its end, so a poll's parts sum to its wall. The part a poll was in
//! when it returned pending is the part its next poll resumes in, so work cut by a yield is its
//! part's on both sides of it, never the rest's.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::server::faults::{self, LongPoll, PollPart, PolledKind, POLL_PARTS};
use crate::shared::protocol::stats::{CapturePart, CaptureParts, KernelEvents, PollHolds, StepSample, STEP_BOUNDS_US};

/// The cpu time the calling thread has spent since it began, in nanoseconds, or none if the kernel
/// would not say
#[must_use]
pub fn thread_cpu_ns() -> Option<u64> {
    // SAFETY: a zeroed timespec is a valid value of a plain C struct, and only an out parameter
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    // SAFETY: the clock is one every Linux has, and the pointer is to a timespec that lives across
    // the call; the call writes nothing else
    let read = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    if read != 0 {
        return None;
    }
    // a time before the thread began cannot be, but say none rather than wrap
    let secs = u64::try_from(now.tv_sec).ok()?;
    let nanos = u64::try_from(now.tv_nsec).ok()?;
    Some(secs.saturating_mul(1_000_000_000).saturating_add(nanos))
}

/// The page faults the calling thread has taken and the times it has been switched off its cpu
/// since it began, or none if the kernel would not say
/// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
#[must_use]
pub fn thread_kernel_events() -> Option<KernelEvents> {
    // SAFETY: a zeroed rusage is a valid value of a plain C struct, and only an out parameter
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_THREAD names the calling thread on every Linux since 2.6.26, and the pointer
    // is to a rusage that lives across the call; the call writes nothing else
    let read = unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) };
    if read != 0 {
        return None;
    }
    // each counter only grows; a negative one cannot be, so say none rather than wrap
    Some(KernelEvents {
        minor_faults: u64::try_from(usage.ru_minflt).ok()?,
        major_faults: u64::try_from(usage.ru_majflt).ok()?,
        voluntary_switches: u64::try_from(usage.ru_nvcsw).ok()?,
        involuntary_switches: u64::try_from(usage.ru_nivcsw).ok()?,
    })
}

/// The cpu the calling thread is pinned to, or none if it may run on more than one
/// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// A shard's executor is pinned to one cpu when it starts, so the cpu its steps ran on, and so the
/// interrupts they could take, is read once from its own affinity rather than at each step.
#[must_use]
pub fn pinned_cpu() -> Option<u32> {
    // SAFETY: a zeroed cpu_set_t is the empty set, a valid value of a plain C struct
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: pid 0 names the calling thread, and the size and the pointer are of a set that lives
    // across the call; the call writes nothing else
    let read = unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    if read != 0 {
        return None;
    }
    // the one cpu the set holds, or none if it holds more or none
    let mut pinned = None;
    for cpu in 0..libc::CPU_SETSIZE as usize {
        // SAFETY: the index is below the set's size, and the set was filled by the kernel
        if unsafe { libc::CPU_ISSET(cpu, &set) } {
            if pinned.is_some() {
                return None;
            }
            pinned = u32::try_from(cpu).ok();
        }
    }
    pinned
}

/// When a step began, by the wall and by its thread's own cpu, and what the kernel had done to its
/// thread by then
#[derive(Debug, Clone, Copy)]
pub struct StepClock {
    /// When it began by the wall
    wall: Instant,
    /// The thread's cpu time when it began, if the kernel said
    cpu: Option<u64>,
    /// The thread's faults and switches when it began, if the kernel said
    kernel: Option<KernelEvents>,
}

/// How long a step held its loop, by the wall and on its thread's own cpu, and what the kernel did
/// to its thread inside it if it was long
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepTime {
    /// How long it held the loop by the wall
    pub wall: Duration,
    /// How much of that its thread spent on its own cpu, in nanoseconds, never more than its wall
    pub cpu_ns: u64,
    /// The faults its thread took and the times it was switched off its cpu inside it: read only
    /// for a step past the first of [`STEP_BOUNDS_US`] by the wall, and zero for every other or
    /// when the kernel would not say
    pub kernel: KernelEvents,
}

impl StepClock {
    /// Start a step's clock: the thread's counters, outside the step, then the wall, then the
    /// thread's cpu
    #[must_use]
    pub fn start() -> Self {
        // the counters before the clock, so their read is never part of the step's time
        let kernel = thread_kernel_events();
        // the wall first, so the cpu's interval lies inside the wall's
        let wall = Instant::now();
        let cpu = thread_cpu_ns();
        StepClock { wall, cpu, kernel }
    }

    /// When the step began by the wall, which a step's own deadlines are set from
    /// ([item 350](../../../docs/src/appendix/resolved/encode-copy-deadline.md))
    #[must_use]
    pub fn began(&self) -> Instant {
        self.wall
    }

    /// Stop a step's clock: the thread's cpu first, then the wall, then, for a step past the first
    /// bound by the wall alone, the thread's counters outside it
    #[must_use]
    pub fn stop(self) -> StepTime {
        // the cpu first, so its interval ends inside the wall's
        let cpu = thread_cpu_ns();
        let wall = self.wall.elapsed();
        let wall_ns = u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX);
        // the thread's own share of it, never past the wall; the wall itself if either read failed
        let cpu_ns = match (self.cpu, cpu) {
            (Some(began), Some(ended)) => ended.saturating_sub(began).min(wall_ns),
            _ => wall_ns,
        };
        // what the kernel did inside it, read only for a long step, as every bound is judged
        let kernel = if wall_ns / 1_000 > STEP_BOUNDS_US[0] {
            match (self.kernel, thread_kernel_events()) {
                (Some(began), Some(ended)) => events_between(&began, &ended),
                _ => KernelEvents::default(),
            }
        } else {
            KernelEvents::default()
        };
        StepTime { wall, cpu_ns, kernel }
    }
}

/// What the kernel did to a thread between two reads of its counters
///
/// # Arguments
///
/// * `began` - The counters at the first read
/// * `ended` - The counters at the second
pub(crate) fn events_between(began: &KernelEvents, ended: &KernelEvents) -> KernelEvents {
    // each counter only grows, so the later less the earlier, never below zero
    KernelEvents {
        minor_faults: ended.minor_faults.saturating_sub(began.minor_faults),
        major_faults: ended.major_faults.saturating_sub(began.major_faults),
        voluntary_switches: ended.voluntary_switches.saturating_sub(began.voluntary_switches),
        involuntary_switches: ended.involuntary_switches.saturating_sub(began.involuntary_switches),
    }
}

impl StepTime {
    /// The step as its figures count it, with what it looked at and copied
    ///
    /// # Arguments
    ///
    /// * `keys` - The resident keys it looked at
    /// * `rows` - The rows it copied off the loop
    /// * `bytes` - The bytes it copied off the loop
    #[must_use]
    pub fn sample(&self, keys: u64, rows: u64, bytes: u64) -> StepSample {
        StepSample {
            wall_ns: u64::try_from(self.wall.as_nanos()).unwrap_or(u64::MAX),
            cpu_ns: self.cpu_ns,
            keys,
            rows,
            bytes,
            kernel: self.kernel,
        }
    }
}

/// How a poll's own cpu is read
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollClock {
    /// The thread's own cpu clock at both ends of the poll, inside its wall: two system calls a poll,
    /// 0.47 µs each on europa
    Thread,
    /// The poll's wall alone, which a pinned shard's thread spends on its cpu but for what the kernel
    /// took from it inside the poll, a switch out or a wait it blocked in; no system call
    Wall,
}

impl PollClock {
    /// The clock a page's merge, wave readers and task read their polls by: the wall, unless a test
    /// asked for the thread's clock
    /// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
    #[must_use]
    pub fn of_pages() -> Self {
        // one load of the flag a measurement sets
        if faults::exact_poll_cpu_asked() {
            PollClock::Thread
        } else {
            PollClock::Wall
        }
    }
}

/// Poll a future once and say how long the poll held its thread by the wall and how much of its
/// thread's own cpu it took, in nanoseconds
///
/// By the thread's clock the cpu is read after the wall at the start and before it at the end, so its
/// interval lies inside the wall's, and it is clamped besides; a poll whose thread's cpu could not be
/// read counts its wall, as a [`StepClock`] does, so a poll is never taken for less than it may have
/// held. By the wall alone its cpu is its wall, the same bound, with no read of the thread's clock
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)).
/// The wall was always read at both ends; since [Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md)
/// it is said too, so a long poll costs its count a comparison and no clock.
///
/// # Arguments
///
/// * `inner` - The future
/// * `context` - The poll's context
/// * `clock` - How the poll's own cpu is read
fn poll_timed<F: Future + Unpin>(
    inner: &mut F,
    context: &mut Context<'_>,
    clock: PollClock,
) -> (Poll<F::Output>, PollTime) {
    // the wall first, so the cpu's interval lies inside the wall's
    let wall = Instant::now();
    let began = match clock {
        PollClock::Thread => thread_cpu_ns(),
        PollClock::Wall => None,
    };
    let polled = Pin::new(inner).poll(context);
    // the cpu first at the end, so its interval ends inside the wall's
    let ended = match clock {
        PollClock::Thread => thread_cpu_ns(),
        PollClock::Wall => None,
    };
    let wall_ns = u64::try_from(wall.elapsed().as_nanos()).unwrap_or(u64::MAX);
    // the thread's own share of the poll, never past its wall; the wall itself if the clock was not
    // read or either read failed
    let cpu_ns = match (began, ended) {
        (Some(began), Some(ended)) => ended.saturating_sub(began).min(wall_ns),
        _ => wall_ns,
    };
    (polled, PollTime { wall_ns, cpu_ns })
}

/// The clock of the poll a test records the parts of, on its thread, while one is running
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
#[derive(Debug, Clone, Copy)]
struct PartClock {
    /// When the part running began by the wall, or the poll did
    last: Instant,
    /// The part running
    current: PollPart,
    /// Each part's wall so far, in nanoseconds, in the order of [`PollPart::ALL`]
    parts: [u64; POLL_PARTS],
}

impl PartClock {
    /// Count the wall since the running part began as its own, up to an instant
    ///
    /// # Arguments
    ///
    /// * `now` - The instant
    fn count_to(&mut self, now: Instant) {
        // the running part's wall since it began or the poll did, never negative
        let took = u64::try_from(now.saturating_duration_since(self.last).as_nanos()).unwrap_or(u64::MAX);
        self.parts[self.current.index()] = self.parts[self.current.index()].saturating_add(took);
        self.last = now;
    }

    /// Count the running part's wall up to an instant and run another part from there, handing back
    /// the part that was running
    ///
    /// # Arguments
    ///
    /// * `part` - The part that begins
    /// * `now` - The instant it begins at
    fn enter(&mut self, part: PollPart, now: Instant) -> PollPart {
        // the running part's wall counted up to here
        self.count_to(now);
        // this part running from here, and the one it replaced handed back
        std::mem::replace(&mut self.current, part)
    }
}

thread_local! {
    /// The parts' clock of the poll running on this thread, if a test records them; a shard's
    /// executor runs one task's poll at a time, so one clock a thread is enough
    static PART_CLOCK: RefCell<Option<PartClock>> = const { RefCell::new(None) };
}

/// Say that a part of a page's merge or task work begins here, so the wall from here until the next
/// part begins or the poll returns is this part's; nothing, at one load, unless a test records long
/// polls
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// An entry outside a recorded poll, in a future no [`PolledCpu::of`] polls, does nothing.
///
/// # Arguments
///
/// * `part` - The part that begins
pub fn enter_poll_part(part: PollPart) {
    // nothing recorded: one load
    if !faults::long_polls_recorded() {
        return;
    }
    // the running part's wall counted up to here, and this part running from here
    PART_CLOCK.with(|clock| {
        if let Some(clock) = clock.borrow_mut().as_mut() {
            clock.enter(part, Instant::now());
        }
    });
}

/// Run a stretch of work as a part of its own inside whatever part is running, and go back to that
/// part once it ends, so a part that holds two kinds of work can be read apart; nothing, at one load
/// and the work, unless a test records long polls
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page),
/// [O225](../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
///
/// The work runs with no borrow of the parts' clock held, so it may enter parts of its own; the part
/// that was running when it began runs again from where it ends. An entry outside a recorded poll does
/// nothing, as [`enter_poll_part`]'s does.
///
/// # Arguments
///
/// * `part` - The part the work is
/// * `work` - The work
pub fn within_poll_part<T>(part: PollPart, work: impl FnOnce() -> T) -> T {
    // nothing recorded: one load, and the work
    if !faults::long_polls_recorded() {
        return work();
    }
    // the running part's wall counted up to here, and this part running from here
    let outer = PART_CLOCK.with(|clock| clock.borrow_mut().as_mut().map(|clock| clock.enter(part, Instant::now())));
    let done = work();
    // the part that was running, running again from here
    if let Some(outer) = outer {
        PART_CLOCK.with(|clock| {
            if let Some(clock) = clock.borrow_mut().as_mut() {
                clock.enter(outer, Instant::now());
            }
        });
    }
    done
}

/// The monotonic clock, in nanoseconds, which a test's clients read too, and a bpftrace's `nsecs` (O215)
pub(crate) fn monotonic_ns() -> u64 {
    let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the clock is one every Linux has, and the pointer is to a timespec that lives across the
    // call; the call writes nothing else
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    // a monotonic clock is never negative
    u64::try_from(now.tv_sec)
        .unwrap_or(0)
        .saturating_mul(1_000_000_000)
        .saturating_add(u64::try_from(now.tv_nsec).unwrap_or(0))
}

/// Poll a future once as [`poll_timed`] does, its wall split into the parts its work ran, and keep
/// the poll if it held its thread past 100 µs by the wall
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// Only while a test records long polls: the thread's counters and the monotonic clock are read
/// before the wall, so neither read is inside it, and the parts' clock is started at the wall's own
/// start and stopped at its end, so the parts tile the wall. A clock already running on the thread is
/// put back after.
///
/// # Arguments
///
/// * `kind` - Whose poll it is
/// * `part` - The part the future's last poll returned in, which this one resumes in, and where the
///   part this one returns in is left
/// * `inner` - The future
/// * `context` - The poll's context
fn poll_parts<F: Future + Unpin>(
    kind: PolledKind,
    part: &mut PollPart,
    inner: &mut F,
    context: &mut Context<'_>,
) -> (Poll<F::Output>, PollTime) {
    // outside the wall: what the kernel had done to the thread, and when the poll began for a client
    let kernel = thread_kernel_events();
    let began_ns = monotonic_ns();
    // the wall first, the parts' clock at the same instant in the part the last poll left, then the cpu
    let wall = Instant::now();
    let outer = PART_CLOCK.with(|clock| {
        clock.borrow_mut().replace(PartClock {
            last: wall,
            current: *part,
            parts: [0; POLL_PARTS],
        })
    });
    let began = thread_cpu_ns();
    let polled = Pin::new(inner).poll(context);
    // the cpu first at the end, then the wall, so both intervals end inside it
    let ended = thread_cpu_ns();
    let end = Instant::now();
    let wall_ns = u64::try_from(end.saturating_duration_since(wall).as_nanos()).unwrap_or(u64::MAX);
    // the part running counted to the wall's end, and left for the next poll to resume in
    let mut clock = PART_CLOCK.with(|clock| std::mem::replace(&mut *clock.borrow_mut(), outer));
    if let Some(clock) = clock.as_mut() {
        clock.count_to(end);
        *part = clock.current;
    }
    // the thread's own share of the poll, never past its wall; the wall itself if either read failed
    let cpu_ns = match (began, ended) {
        (Some(began), Some(ended)) => ended.saturating_sub(began).min(wall_ns),
        _ => wall_ns,
    };
    // a poll past the first bound is kept
    if wall_ns / 1_000 > STEP_BOUNDS_US[0] {
        let parts = clock.map_or([0; POLL_PARTS], |clock| clock.parts);
        // what the kernel did inside it, read after the wall as a long step's is
        let kernel = match (kernel, thread_kernel_events()) {
            (Some(began), Some(ended)) => events_between(&began, &ended),
            _ => KernelEvents::default(),
        };
        faults::keep_long_poll(LongPoll {
            kind,
            began_ns,
            wall_ns,
            cpu_ns,
            parts,
            kernel,
        });
    }
    (polled, PollTime { wall_ns, cpu_ns })
}

/// How long one poll of a future held its thread by the wall, and its thread's own cpu in it
/// ([Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollTime {
    /// The poll's wall, in nanoseconds
    pub wall_ns: u64,
    /// Its thread's own cpu, never past its wall, in nanoseconds
    pub cpu_ns: u64,
}

/// A future whose own cpu is summed across its polls, and said beside its output with the polls that
/// held its thread past each bound by the wall
/// ([F157](../../../docs/src/features/scan-cpu-by-part.md), [Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
///
/// Its waits are never counted: between two polls it holds no clock, so what its thread did then,
/// another task's work or nothing, is not its own. A page's part reads each poll's own cpu by the wall
/// unless a test asked for its thread's clock
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)).
#[derive(Debug)]
pub struct PolledCpu<F> {
    /// The future
    inner: F,
    /// How each of its polls' own cpu is read
    clock: PollClock,
    /// Its polls so far: their own cpu, those past each bound and the longest
    holds: PollHolds,
    /// Whose work it is, if a test may record its long polls by their parts
    kind: Option<PolledKind>,
    /// The part its last recorded poll returned in, which its next resumes in
    part: PollPart,
}

impl<F: Future + Unpin> PolledCpu<F> {
    /// Time a future's own cpu by its thread's clock, and its polls
    ///
    /// # Arguments
    ///
    /// * `inner` - The future, boxed if it is not `Unpin`
    #[must_use]
    pub fn new(inner: F) -> Self {
        PolledCpu {
            inner,
            clock: PollClock::Thread,
            holds: PollHolds::default(),
            kind: None,
            part: PollPart::Rest,
        }
    }

    /// Time a page's merge's or task's own cpu and its polls, its own cpu by the wall unless a test
    /// asked for its thread's clock (O212), and, while a test records long polls, keep each past 100 µs
    /// by the wall split into the parts its work marks
    /// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
    ///
    /// # Arguments
    ///
    /// * `kind` - Whose work it is
    /// * `inner` - The future, boxed if it is not `Unpin`
    #[must_use]
    pub fn of(kind: PolledKind, inner: F) -> Self {
        PolledCpu {
            inner,
            // the flag read once, as the page's part is made (O212)
            clock: PollClock::of_pages(),
            holds: PollHolds::default(),
            kind: Some(kind),
            part: PollPart::Rest,
        }
    }
}

impl<F: Future + Unpin> Future for PolledCpu<F> {
    /// The future's output, and what its polls held its thread for: their own cpu, those past each
    /// bound by the wall and the longest
    type Output = (F::Output, PollHolds);

    /// Poll the future, its clocks read around the poll alone
    ///
    /// # Arguments
    ///
    /// * `context` - The poll's context
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // nothing in it is pinned in place: the inner future is Unpin
        let this = self.get_mut();
        // split into its parts while a test records a page's long polls, read by the thread's clock as
        // the recording asks, and timed by its own clock otherwise
        let (polled, time) = match this.kind {
            Some(kind) if faults::long_polls_recorded() => poll_parts(kind, &mut this.part, &mut this.inner, context),
            _ => poll_timed(&mut this.inner, context, this.clock),
        };
        this.holds.count(time.wall_ns, time.cpu_ns);
        match polled {
            Poll::Ready(output) => Poll::Ready((output, this.holds)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A future each of whose polls, its wall and its own cpu, is handed to a count as it ends, so what
/// it took is counted even if it is dropped before it ends, as a page's wave reader is when its page
/// ends ([F157](../../../docs/src/features/scan-cpu-by-part.md), [Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
pub struct CountedCpu<F, C> {
    /// The future
    inner: F,
    /// How each of its polls' own cpu is read
    clock: PollClock,
    /// What each poll's time is handed to
    count: C,
}

impl<F: Future + Unpin, C: FnMut(PollTime) + Unpin> CountedCpu<F, C> {
    /// Count a future's polls as it is polled, each one's own cpu by its thread's clock
    ///
    /// # Arguments
    ///
    /// * `inner` - The future, boxed if it is not `Unpin`
    /// * `count` - What each poll's time is handed to
    #[must_use]
    pub fn new(inner: F, count: C) -> Self {
        CountedCpu::with_clock(inner, PollClock::Thread, count)
    }

    /// Count a future's polls as it is polled, each one's own cpu read by a clock
    /// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
    ///
    /// # Arguments
    ///
    /// * `inner` - The future, boxed if it is not `Unpin`
    /// * `clock` - How each poll's own cpu is read
    /// * `count` - What each poll's time is handed to
    #[must_use]
    pub fn with_clock(inner: F, clock: PollClock, count: C) -> Self {
        CountedCpu { inner, clock, count }
    }
}

impl<F: Future + Unpin, C: FnMut(PollTime) + Unpin> Future for CountedCpu<F, C> {
    /// The future's output
    type Output = F::Output;

    /// Poll the future, its clocks read around the poll alone and handed to the count
    ///
    /// # Arguments
    ///
    /// * `context` - The poll's context
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // nothing in it is pinned in place: the inner future and the count are Unpin
        let this = self.get_mut();
        // the poll timed by its own clock, and its time handed over as it ends
        let (polled, time) = poll_timed(&mut this.inner, context, this.clock);
        (this.count)(time);
        polled
    }
}

/// A future each of whose polls is a step of its task's work on its core, timed by a [`StepClock`] and
/// handed to a count as the poll ends
/// ([item 450](../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
///
/// A poll is the task's work from where it took its core up, as it began or as an await of it was resumed,
/// to where it could give it up, an await that waited or its end. So a step is never timed across a wait,
/// and a step that awaited something ready at once counts that await as the work it was.
pub struct StepPolls<F, C> {
    /// The future
    inner: F,
    /// What each poll's time is handed to
    count: C,
}

impl<F: Future + Unpin, C: FnMut(StepTime) + Unpin> StepPolls<F, C> {
    /// Time each poll of a future as a step
    ///
    /// # Arguments
    ///
    /// * `inner` - The future, pinned if it is not `Unpin`
    /// * `count` - What each poll's time is handed to, as the poll ends
    #[must_use]
    pub fn new(inner: F, count: C) -> Self {
        StepPolls { inner, count }
    }
}

impl<F: Future + Unpin, C: FnMut(StepTime) + Unpin> Future for StepPolls<F, C> {
    /// The future's output
    type Output = F::Output;

    /// Poll the future under a step's clock, and hand the step's time to the count
    ///
    /// # Arguments
    ///
    /// * `context` - The poll's context
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // nothing in it is pinned in place: the inner future and the count are Unpin
        let this = self.get_mut();
        // the clock started and stopped inside the poll, so nothing it times waited
        let clock = StepClock::start();
        let polled = Pin::new(&mut this.inner).poll(context);
        (this.count)(clock.stop());
        polled
    }
}

/// A capture's clock of its parts, by the wall alone: when its last part ended, and what each part
/// has taken so far
/// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// The wall is read through the vDSO, a few tens of nanoseconds a read; the thread's own cpu would
/// be a system call a part. The capture's step clock, a [`StepClock`] around it, still says its
/// own cpu, which is what the step clause judges; a part's wall is its own cpu for a capture its
/// thread was not switched out of.
#[derive(Debug, Clone, Copy)]
pub struct CaptureClock {
    /// When the last part ended, or the capture began
    last: Instant,
    /// What each part has taken
    parts: CaptureParts,
}

impl CaptureClock {
    /// Start a capture's clock of its parts, at the start of its first
    #[must_use]
    pub fn start() -> Self {
        CaptureClock {
            last: Instant::now(),
            parts: CaptureParts {
                captures: 1,
                ..CaptureParts::default()
            },
        }
    }

    /// End a part: what a test asked to lengthen it by, then its time since the last part ended
    ///
    /// # Arguments
    ///
    /// * `part` - The part that ended
    pub fn ended(&mut self, part: CapturePart) {
        // a test's stretch inside the part, so its time counts in it
        crate::server::faults::stretch_capture(part);
        // the part's time since the last one ended
        let now = Instant::now();
        let nanos = u64::try_from(now.saturating_duration_since(self.last).as_nanos()).unwrap_or(u64::MAX);
        self.parts.add_ns(part, nanos);
        self.last = now;
    }

    /// The capture's parts, with what its plan and its view took and how long its view's delta and
    /// runs took of it; its rest is its step's to say
    ///
    /// # Arguments
    ///
    /// * `planned` - The keys it planned or captured
    /// * `delta_entries` - The archive map's delta entries its view copied
    /// * `runs` - The archive map's runs its view made a cursor for
    /// * `view_ns` - How long its view's scan took to copy the delta and to make its run cursors
    #[must_use]
    pub fn parts(self, planned: usize, delta_entries: usize, runs: usize, view_ns: (u64, u64)) -> CaptureParts {
        let (view_delta_ns, view_runs_ns) = view_ns;
        CaptureParts {
            planned: planned as u64,
            delta_entries: delta_entries as u64,
            runs: runs as u64,
            view_delta_ns,
            view_runs_ns,
            ..self.parts
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{pinned_cpu, thread_cpu_ns, CaptureClock, PartClock, StepClock};
    use crate::server::faults::{PollPart, POLL_PARTS};
    use crate::shared::protocol::stats::CapturePart;
    use crate::shared::protocol::stats::KernelEvents;
    use std::time::{Duration, Instant};

    /// The cpus the calling thread may run on
    fn allowed_cpus() -> Vec<usize> {
        // SAFETY: a zeroed cpu_set_t is the empty set, and the call fills it for this thread
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        // SAFETY: pid 0 names the calling thread, and the set lives across the call
        let read = unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
        assert_eq!(read, 0, "the thread's affinity reads");
        // every cpu the set holds
        // SAFETY: each index is below the set's size, and the set was filled by the kernel
        (0..libc::CPU_SETSIZE as usize).filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) }).collect()
    }

    /// A step that touches fresh pages counts every page fault it took, read only because it held
    /// its loop past 100 µs; a short step reads no events at all, and a step whose thread sleeps
    /// counts the switch it gave its cpu up in
    /// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_steps_page_faults_are_counted_past_its_bound() {
        // 8 MiB of fresh anonymous memory, in small pages so each touch is a fault of its own
        const BYTES: usize = 8 << 20;
        const PAGE: usize = 4096;
        // SAFETY: an anonymous private mapping of a length the call is given, nothing else named
        let map = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                BYTES,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(map, libc::MAP_FAILED, "an anonymous mapping");
        // SAFETY: the range is the mapping just made; a host that takes no advice only faults less
        unsafe { libc::madvise(map, BYTES, libc::MADV_NOHUGEPAGE) };
        // a step that writes one byte of every page, each write a minor fault
        let clock = StepClock::start();
        for offset in (0..BYTES).step_by(PAGE) {
            // SAFETY: the offset is inside the mapping, which is writable and lives until unmapped
            unsafe { std::ptr::write_volatile(map.cast::<u8>().add(offset), 1) };
        }
        let touched = clock.stop();
        // SAFETY: the mapping made above, unmapped once, with nothing pointing into it after
        unsafe { libc::munmap(map, BYTES) };
        assert!(touched.wall > Duration::from_micros(100), "2,048 faults held only {:?}", touched.wall);
        assert!(
            touched.kernel.minor_faults >= (BYTES / PAGE) as u64,
            "a step that touched {} fresh pages counted {:?}",
            BYTES / PAGE,
            touched.kernel
        );
        assert_eq!(touched.sample(0, 0, 0).kernel, touched.kernel);
        // a step under the bound reads no events: tried until one held its loop under it
        let short = (0..100)
            .map(|_| StepClock::start().stop())
            .find(|time| time.wall <= Duration::from_micros(100))
            .expect("a step that does nothing held its loop under 100 µs");
        assert_eq!(short.kernel, KernelEvents::default());
        // a step whose thread sleeps gives its cpu up at least once, and faults on nothing it touched
        let clock = StepClock::start();
        std::thread::sleep(Duration::from_millis(1));
        let slept = clock.stop();
        assert!(slept.kernel.voluntary_switches >= 1, "a sleep counted {:?}", slept.kernel);
    }

    /// A thread pinned to one cpu names it, as a shard's executor is pinned when it starts, and a
    /// thread that may run on several names none
    /// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_pinned_thread_names_its_cpu() {
        // a cpu this test may run on
        let allowed = allowed_cpus();
        let cpu = *allowed.last().expect("a cpu to run on");
        // an executor pinned there the way a shard's is
        let named = glommio::LocalExecutorBuilder::new(glommio::Placement::Fixed(cpu))
            .name("pinned-cpu")
            .spawn(|| async { pinned_cpu() })
            .expect("an executor pinned to one cpu")
            .join()
            .expect("the executor ran");
        assert_eq!(named, u32::try_from(cpu).ok());
        // and this thread, which names one only if it is pinned to one
        let expected = if allowed.len() == 1 { u32::try_from(allowed[0]).ok() } else { None };
        assert_eq!(pinned_cpu(), expected);
    }

    /// A step that spins is on its own cpu for as long as it holds its loop, and one whose thread
    /// sleeps holds it by the wall with almost none of it on its cpu: the wall cannot tell a
    /// step's own work from a preemption, and the thread's clock can
    /// ([F130](../../../docs/src/features/loop-steps-by-kind.md))
    #[test]
    fn a_threads_own_cpu_leaves_out_its_sleep() {
        // the thread's clock reads, and moves only forward
        let first = thread_cpu_ns().expect("the thread's cpu clock reads");
        // a step that spins until its own cpu has moved 3 ms
        let clock = StepClock::start();
        let began = thread_cpu_ns().expect("the thread's cpu clock reads");
        while thread_cpu_ns().expect("the thread's cpu clock reads") < began + 3_000_000 {
            std::hint::spin_loop();
        }
        let spun = clock.stop();
        assert!(began >= first);
        let wall_ns = u64::try_from(spun.wall.as_nanos()).expect("a short wall");
        assert!(spun.cpu_ns >= 3_000_000, "a spin of 3 ms counted {} ns on its cpu", spun.cpu_ns);
        assert!(spun.cpu_ns <= wall_ns, "{} ns on its cpu past a wall of {wall_ns}", spun.cpu_ns);
        // a step whose thread sleeps 20 ms holds its loop by the wall, and nearly none on its cpu
        let clock = StepClock::start();
        std::thread::sleep(Duration::from_millis(20));
        let slept = clock.stop();
        assert!(slept.wall >= Duration::from_millis(20), "a sleep of 20 ms held {:?}", slept.wall);
        assert!(slept.cpu_ns < 2_000_000, "a sleep of 20 ms counted {} ns on its cpu", slept.cpu_ns);
        // and a sample carries both, with what the step held
        let sample = slept.sample(1, 40, 60_000);
        assert_eq!((sample.cpu_ns, sample.keys, sample.rows, sample.bytes), (slept.cpu_ns, 1, 40, 60_000));
        assert_eq!(u128::from(sample.wall_ns), slept.wall.as_nanos());
    }

    /// Spin on the calling thread until its own cpu has moved some time
    ///
    /// # Arguments
    ///
    /// * `nanos` - How much of its own cpu to spend
    fn spin_cpu(nanos: u64) {
        // the thread's clock is read until it has moved that far
        let began = thread_cpu_ns().expect("the thread's cpu clock reads");
        while thread_cpu_ns().expect("the thread's cpu clock reads") < began + nanos {
            std::hint::spin_loop();
        }
    }

    /// A future's own cpu is what its polls spent: neither its wait on a timer nor the work of a
    /// task its executor ran between its polls is counted, and a counted future hands each poll's
    /// cpu over as it goes, so one dropped before it ends has its polls counted
    /// ([F157](../../../docs/src/features/scan-cpu-by-part.md))
    #[test]
    fn a_futures_own_cpu_leaves_out_its_waits_and_other_tasks() {
        glommio::LocalExecutorBuilder::default()
            .spawn(|| async move {
                // another task that spins 10 ms while the timed one waits on its timer
                let other = glommio::spawn_local(async {
                    glommio::timer::sleep(Duration::from_millis(2)).await;
                    spin_cpu(10_000_000);
                });
                // 3 ms of its own, a 20 ms wait, then 2 ms more
                let timed = super::PolledCpu::new(Box::pin(async {
                    spin_cpu(3_000_000);
                    glommio::timer::sleep(Duration::from_millis(20)).await;
                    spin_cpu(2_000_000);
                    7
                }));
                let (output, holds) = timed.await;
                let cpu_ns = holds.cpu_ns;
                other.await;
                assert_eq!(output, 7);
                // its 5 ms and the clocks' own reads, never the other task's 10 ms nor its wait
                assert!(cpu_ns >= 5_000_000, "5 ms of its own counted {cpu_ns} ns");
                assert!(cpu_ns < 8_000_000, "5 ms of its own beside 10 ms of another's counted {cpu_ns} ns");
                // both of its polls past 100 µs and 1 ms by the wall, its longest its 3 ms and never its
                // 20 ms wait, which no poll holds (item 375)
                assert!(holds.past[0] >= 2 && holds.past[1] >= 2, "{holds:?}");
                assert!(holds.longest_ns >= 3_000_000, "{holds:?}");
                assert!(holds.longest_ns < 20_000_000, "a poll held the wait: {holds:?}");
                // a counted future dropped at its wait has its first poll's cpu counted already
                let counted = std::rc::Rc::new(std::cell::Cell::new(0u64));
                let sink = counted.clone();
                let dropped = glommio::spawn_local(super::CountedCpu::new(
                    Box::pin(async {
                        spin_cpu(2_000_000);
                        glommio::timer::sleep(Duration::from_secs(60)).await;
                    }),
                    move |time: super::PollTime| sink.set(sink.get() + time.cpu_ns),
                ));
                glommio::timer::sleep(Duration::from_millis(5)).await;
                drop(dropped);
                assert!(counted.get() >= 2_000_000, "a first poll of 2 ms counted {} ns", counted.get());
                assert!(counted.get() < 4_000_000, "a first poll of 2 ms counted {} ns", counted.get());
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A poll read by its wall counts what its thread spent blocked inside it as its own cpu, its wall to
    /// the nanosecond, and one read by its thread's clock leaves the block out
    /// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
    #[test]
    fn a_polls_wall_counts_what_its_thread_slept() {
        glommio::LocalExecutorBuilder::default()
            .spawn(|| async move {
                // each clock in turn over a future whose one poll blocks its thread 5 ms
                let mut counted = Vec::new();
                for clock in [super::PollClock::Wall, super::PollClock::Thread] {
                    let times = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
                    let sink = times.clone();
                    let blocked = super::CountedCpu::with_clock(
                        Box::pin(async {
                            std::thread::sleep(Duration::from_millis(5));
                            7
                        }),
                        clock,
                        move |time: super::PollTime| sink.borrow_mut().push(time),
                    );
                    assert_eq!(blocked.await, 7);
                    // one poll, which held its thread the 5 ms by the wall
                    let times = times.borrow().clone();
                    assert_eq!(times.len(), 1, "{clock:?}: {times:?}");
                    assert!(times[0].wall_ns >= 5_000_000, "{clock:?}: {times:?}");
                    counted.push((clock, times[0]));
                }
                // by the wall its cpu is its wall, the block in it; by the thread's clock it is far less
                let (_, wall) = counted[0];
                assert_eq!(wall.cpu_ns, wall.wall_ns, "{wall:?}");
                let (_, thread) = counted[1];
                assert!(thread.cpu_ns < 2_000_000, "a block of 5 ms counted {thread:?} on its cpu");
                assert!(thread.cpu_ns <= thread.wall_ns, "{thread:?}");
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// Each poll of a future is a step of its own: its work before an await that waited is one step and its
    /// work after it another, the wait in neither, and each step's own cpu is inside its wall
    /// ([item 450](../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    #[test]
    fn each_poll_of_a_future_is_a_step() {
        glommio::LocalExecutorBuilder::default()
            .spawn(|| async move {
                // 3 ms of its own, a 20 ms wait, then 2 ms more, each poll's time kept
                let mut steps = Vec::new();
                let timed = super::StepPolls::new(
                    Box::pin(async {
                        spin_cpu(3_000_000);
                        glommio::timer::sleep(Duration::from_millis(20)).await;
                        spin_cpu(2_000_000);
                        7
                    }),
                    |time| steps.push(time),
                );
                assert_eq!(timed.await, 7);
                // the work before the wait and the work after it, two steps at least, neither holding the wait
                assert!(steps.len() >= 2, "{steps:?}");
                let (first, last) = (steps[0], steps[steps.len() - 1]);
                assert!(first.cpu_ns >= 3_000_000, "a first step of 3 ms counted {first:?}");
                assert!(last.cpu_ns >= 2_000_000, "a last step of 2 ms counted {last:?}");
                for step in &steps {
                    let wall_ns = u64::try_from(step.wall.as_nanos()).expect("a short wall");
                    assert!(step.cpu_ns <= wall_ns, "{step:?}");
                    assert!(step.wall < Duration::from_millis(20), "a step held the 20 ms wait: {step:?}");
                }
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A capture's parts are each timed from where the last one ended, so the time a part spends is
    /// counted in it and no other, and the capture says what its plan and its view took
    /// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_captures_parts_are_timed_where_they_end() {
        // a capture whose plan spins 2 ms by the wall and whose keys and view do nothing
        let capture = || {
            let mut clock = CaptureClock::start();
            clock.ended(CapturePart::Keys);
            let began = Instant::now();
            while began.elapsed() < Duration::from_millis(2) {
                std::hint::spin_loop();
            }
            clock.ended(CapturePart::Plan);
            clock.ended(CapturePart::View);
            clock.parts(3, 40, 2, (1_000, 2_000))
        };
        // a part is timed by the wall, so a thread the kernel switched out inside a part that does
        // nothing counts the switch in it: tried until one capture's empty parts were left alone,
        // as a loaded host's build beside the test once held one 1.7 ms (F157's run)
        let parts = (0..100)
            .map(|_| capture())
            .find(|parts| parts.keys_ns < 1_000_000 && parts.view_ns < 1_000_000)
            .expect("a capture whose empty parts took under 1 ms in 100 tries");
        // its plan held it, and the parts that did nothing took far less
        assert!(parts.plan_ns >= 2_000_000, "a plan of 2 ms counted {} ns", parts.plan_ns);
        assert_eq!(parts.held_by(), CapturePart::Plan);
        // one capture, with what it planned and its view took, its rest its step's to say
        assert_eq!((parts.captures, parts.planned, parts.delta_entries, parts.runs), (1, 3, 40, 2));
        assert_eq!((parts.view_delta_ns, parts.view_runs_ns), (1_000, 2_000));
        assert_eq!(parts.rest_ns, 0);
        assert_eq!(parts.with_rest(parts.timed_ns() + 500).rest_ns, 500);
    }

    /// A part entered inside another is counted as its own, and the part it was entered in runs again
    /// from where it ends, as `within_poll_part` does with a look's validation
    /// ([O225](../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
    #[test]
    fn a_part_within_another_gives_it_back() {
        // a poll in a look from an instant, read at offsets from it
        let start = Instant::now();
        let at = |micros: u64| start + Duration::from_micros(micros);
        let mut clock = PartClock {
            last: start,
            current: PollPart::Look,
            parts: [0; POLL_PARTS],
        };
        // a validation inside the look from 10 µs to 50 µs, handing the look back
        let outer = clock.enter(PollPart::Validate, at(10));
        assert_eq!(outer, PollPart::Look);
        let inner = clock.enter(outer, at(50));
        assert_eq!(inner, PollPart::Validate);
        // the look's count runs on to 58 µs, where the poll ends
        clock.count_to(at(58));
        assert_eq!(clock.current, PollPart::Look);
        assert_eq!(clock.parts[PollPart::Look.index()], 18_000);
        assert_eq!(clock.parts[PollPart::Validate.index()], 40_000);
        // no other part counted any of it
        let others: u64 = PollPart::ALL
            .iter()
            .filter(|part| !matches!(part, PollPart::Look | PollPart::Validate))
            .map(|part| clock.parts[part.index()])
            .sum();
        assert_eq!(others, 0);
    }
}
