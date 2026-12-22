//! Background work done in steps, giving its core up between them
//! ([F117](../../../docs/src/features/scan-class.md))
//!
//! A table shard's background reads - a scan's page today, M23's rebuilt walk next - run in the
//! shard's scan queue, whose latency goal is what makes a yield real: glommio gives a queue's core
//! up at a yield only once a preemption is due, and only a queue with a goal makes one come
//! ([S13](../../../docs/src/object-storage/isolation.md#shared-executors-or-dedicated-ones)). Each
//! step is at most [`STEP`] of work, the shape [X9](../../../docs/src/object-storage/table-latency.md)
//! measured holding the reference cell under its line at 100 MiB/s.
//!
//! A scan's steps also end its poll by their own clock
//! ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)):
//! a get's socket readiness lands on glommio's main ring, which only a poll of the rings reaps and
//! which never makes a preemption due, so a scan's poll yielding at its queue's timer alone ran to
//! its first step past 100 µs with a get waiting. Past `scans.poll_budget` since the shard's last
//! io poll, a scan's step asks for a preemption (`glommio::yield_if_past`), and the shard polls its
//! rings before any queue runs again.
//!
//! # Invariants
//!
//! **A step is counted by the bytes it handled, never the rows it kept**, so work that keeps
//! little still yields as often as work that keeps much; and every handling counts at least
//! [`STEP_FLOOR`], so a run of empty partitions yields too.
//!
//! **Only the scan queue's steps take a budget** ([`Steps::scan`]). Each yield past it costs a poll
//! of the rings; a driver's planned page in the medium queue and a merge's steps yield at their
//! queue's timer alone, so their polls are as long as they were.

/// The most work one step does before it offers its core up: 64 KiB, the object store's step
pub const STEP: usize = 64 << 10;

/// The least one handling counts toward a step, so many small or empty ones still end a step
pub const STEP_FLOOR: usize = 256;

/// How many offers in a row read the clock once between them, where a budget ends a scan's poll:
/// an offer follows each row held to a filter or folded into an aggregate, which may cost less than
/// a read of the clock, so a run of them reads it once in this many
/// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
pub const OFFERS_A_CLOCK: u32 = 16;

/// The latency goal of a shard's merge queue, the write queue's own: the preempt timer it arms is what ends a merge's
/// poll at its next step, where medium's 100 ms goal never did
/// ([O192](../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
///
/// 500 µs and not the scan queue's 100 µs, decided with the user on 2026-12-07 from O192's A/B in process: the two
/// cut a write's p99.9 alike (0.70 and 0.78 of held's at 256 in flight, 0.77 and 0.76 at 32), but 100 µs fired the
/// timer five times as often while a merge ran, preempting the write queue's own polls sooner than its goal, and
/// cost a saturated shard 5.6% of its inserts and 15% on their p50 where 500 µs cost none and 5%.
pub const MERGE_GOAL: std::time::Duration = std::time::Duration::from_micros(500);

/// Offer the core up between two items of a merge's work, if a preemption is due
/// ([O192](../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
///
/// A merge runs in its shard's merge queue, whose goal arms the preempt timer every [`MERGE_GOAL`] while it is
/// active, so a step taken after each frame, partition or map entry ends its poll within a goal and an item. When
/// nothing is due it costs a load and a comparison of the latency ring's head and tail; outside a glommio executor
/// it does nothing. A test that holds a merge's steps (`faults::hold_merge_yields`) takes none, as before O192.
///
/// Its call site is kept (`#[track_caller]`), so a measurement's long item names the steps it ran between (O214).
#[track_caller]
pub fn merge_step() -> impl std::future::Future<Output = ()> {
    // where the step is taken, a static the compiler hands in
    let at = std::panic::Location::caller();
    async move {
        // a merge's steps held take nothing
        if crate::server::faults::merge_yields_held() {
            return;
        }
        // a measurement's timed poll marks the step, so its longest item can be told (O214)
        mark_step_at(at);
        // a test of what a step lets in between yields at every one (O214)
        #[cfg(test)]
        if ALWAYS_YIELD.with(std::cell::Cell::get) {
            glommio::executor().yield_now().await;
            return;
        }
        glommio::yield_if_needed().await;
    }
}

/// Mark a step of a merge where a measurement times its polls, so a long poll says whether one item held it
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
///
/// A load when nothing measures, and a read of the clock through the vDSO when something does: no kernel entry,
/// which a trace of the thread's time in the kernel, as O215's, would count as the kernel's
/// ([O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)).
/// For a merge's step that yields some other way, as a declared order's follow does, and after each await of a map's
/// commit, so a long settle poll names the stretch between two of its awaits.
#[track_caller]
pub fn mark_step() {
    // the call site is the step
    mark_step_at(std::panic::Location::caller());
}

/// Mark a step at a call site where a measurement times its polls (O214)
///
/// # Arguments
///
/// * `at` - The step's call site
fn mark_step_at(at: &'static std::panic::Location<'static>) {
    // only a measurement's timed polls are marked
    if crate::server::faults::merge_polls_timed() {
        crate::server::faults::mark_merge_step(at);
    }
}

#[cfg(test)]
thread_local! {
    /// Whether every merge step on this thread yields, due or not: for a test of what a stage's steps let in
    /// between them (O214)
    static ALWAYS_YIELD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Have every merge step on this thread yield whether a preemption is due or not, or only when one is again (O214)
///
/// # Arguments
///
/// * `always` - Whether every step yields
#[cfg(test)]
pub fn always_yield(always: bool) {
    // this thread's alone, so a test's executor sets it for its own tasks
    ALWAYS_YIELD.with(|yields| yields.set(always));
}

/// The work done since a step last offered its core up
#[derive(Debug, Default)]
pub struct Steps {
    /// Whether these steps yield at all; a driver's page does not, as before F117
    yields: bool,
    /// The bytes handled since the last yield
    since: usize,
    /// How many times a step offered its core up
    offered: u64,
    /// How long past the shard's last io poll a step ends its poll by its own clock, none for its
    /// queue's preempt timer alone (O224)
    budget: Option<std::time::Duration>,
    /// The offers since the last that read the clock (O224)
    unclocked: u32,
}

impl Steps {
    /// Steps that offer the core up every [`STEP`] of work, for work in a queue with a goal, each
    /// yielding at its queue's preempt timer alone: a driver's planned page in the medium queue
    #[must_use]
    pub fn yielding() -> Self {
        Steps {
            yields: true,
            since: 0,
            offered: 0,
            budget: None,
            unclocked: 0,
        }
    }

    /// Steps for a scan's work in its shard's scan queue: they offer the core up every [`STEP`] of
    /// work, and past `budget` since the shard's last io poll they end the poll by their own clock,
    /// so a get whose readiness waits for a poll of the rings never waits out the queue's timer
    /// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    ///
    /// # Arguments
    ///
    /// * `budget` - How long past the last io poll a step ends its poll, or none for the timer alone
    #[must_use]
    pub fn scan(budget: Option<std::time::Duration>) -> Self {
        Steps {
            yields: true,
            since: 0,
            offered: 0,
            budget,
            unclocked: 0,
        }
    }

    /// How long past the shard's last io poll these steps end a poll by their own clock, if they do
    #[must_use]
    pub fn budget(&self) -> Option<std::time::Duration> {
        self.budget
    }

    /// Steps that never yield: a driver's page, scheduled exactly as it was before F117
    #[must_use]
    pub fn unyielding() -> Self {
        Steps::default()
    }

    /// Whether these steps yield
    #[must_use]
    pub fn yields(&self) -> bool {
        self.yields
    }

    /// How many times these steps offered their core up
    #[must_use]
    pub fn offered(&self) -> u64 {
        self.offered
    }

    /// Count some work done, and offer the core up once a step's worth is done since the last time
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes the work handled
    pub async fn take(&mut self, bytes: usize) {
        // steps that never yield count nothing
        if !self.yields {
            return;
        }
        self.since = self.since.saturating_add(bytes.max(STEP_FLOOR));
        if self.since >= STEP {
            self.since = 0;
            self.offered += 1;
            // the clock read here, so the offers after it count afresh
            self.unclocked = 0;
            yield_by(self.budget).await;
        }
    }

    /// Offer the core up now if anything waits for it, whatever work was counted since the last
    /// time: for work whose cost its bytes do not say, a row held to a filter of many values
    /// ([Resolved #382](../../../docs/src/appendix/resolved/dropped-rows-stepped.md))
    pub async fn offer(&mut self) {
        // steps that never yield offer nothing
        if !self.yields {
            return;
        }
        // the clock read once in a run of offers, since a row's own cost may be less than its read
        // (O224)
        self.unclocked += 1;
        if self.unclocked >= OFFERS_A_CLOCK {
            self.unclocked = 0;
            yield_by(self.budget).await;
            return;
        }
        // the check alone is a read of the executor's own state, and yields only when asked to
        glommio::yield_if_needed().await;
    }

    /// Offer the core up between two parts of one item's work, each tens of microseconds long with no
    /// await between them, reading the clock every time: past the budget since the shard's last io poll
    /// it ends the poll, so the two parts never share one
    /// ([O223](../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll))
    ///
    /// A client page's cut validates its window's last record and its look counts a record's live rows,
    /// about 64 and 45 µs on europa, so a poll that holds both passes 100 µs; a step between them at a
    /// scan's budget ends the poll after the cut. Steps with no budget yield at their queue's timer
    /// alone, and steps that never yield offer nothing.
    pub async fn between(&mut self) {
        // steps that never yield offer nothing
        if !self.yields {
            return;
        }
        // the clock read here, so the offers after it count afresh
        self.unclocked = 0;
        yield_by(self.budget).await;
    }
}

/// Offer the core up past a budget since the shard's last io poll, asking for a preemption, or
/// when one is due; at the queue's preempt timer alone when there is no budget (O224)
///
/// # Arguments
///
/// * `budget` - How long past the last io poll a step ends its poll, or none for the timer alone
async fn yield_by(budget: Option<std::time::Duration>) {
    match budget {
        // a read of the clock beside the check, and a poll of the rings once past it
        Some(budget) => glommio::yield_if_past(budget).await,
        // the check alone
        None => glommio::yield_if_needed().await,
    }
}

#[cfg(test)]
mod tests {
    use super::{Steps, STEP, STEP_FLOOR};
    use glommio::{Latency, LocalExecutorBuilder, Shares};
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// A step offers its core up every 64 KiB, at least every few hundred empty handlings, and a
    /// driver's steps never do
    #[test]
    fn a_step_is_offered_up_every_64_kib() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let mut steps = Steps::yielding();
                for _ in 0..16 {
                    steps.take(STEP / 4).await;
                }
                assert_eq!(steps.offered(), 4);
                // nothing handled still counts the floor
                let mut empty = Steps::yielding();
                for _ in 0..(STEP / STEP_FLOOR) {
                    empty.take(0).await;
                }
                assert_eq!(empty.offered(), 1);
                // and a driver's never yield
                let mut driver = Steps::unyielding();
                driver.take(STEP * 8).await;
                assert_eq!(driver.offered(), 0);
                assert!(!driver.yields());
                // a scan's steps take their budget, and a driver's planned page none (O224)
                let budget = Some(Duration::from_micros(40));
                assert_eq!(Steps::scan(budget).budget(), budget);
                assert_eq!(Steps::yielding().budget(), None);
                assert_eq!(Steps::unyielding().budget(), None);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// Work in steps in a queue of 100 shares at a 100 µs goal leaves a foreground task in a
    /// queue with a goal waiting for a step, never for the whole of the work
    ///
    /// glommio arms its preempt timer at an I/O poll for the queues active then, so work that
    /// starts just after a poll made while no queue with a goal was active runs under that poll's
    /// timer, 100 ms, until it fires once; every poll after it arms the scan queue's 100 µs. The
    /// foreground is asked after that first preemption, as it is on a shard whose scan has run.
    #[test]
    fn a_scan_step_yields_to_the_foreground() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let scan = glommio::executor().create_task_queue(
                    Shares::Static(100),
                    Latency::Matters(Duration::from_micros(100)),
                    "test-scan",
                );
                let high = glommio::executor().create_task_queue(
                    Shares::Static(1000),
                    Latency::Matters(Duration::from_micros(500)),
                    "test-high",
                );
                // 400 ms of work in steps, yielding as a scan's page does
                let done = Rc::new(Cell::new(false));
                let worker = {
                    let done = done.clone();
                    glommio::spawn_local_into(
                        async move {
                            let mut steps = Steps::yielding();
                            let until = Instant::now() + Duration::from_millis(400);
                            while Instant::now() < until {
                                // a step's worth of work that never awaits
                                let started = Instant::now();
                                while started.elapsed() < Duration::from_micros(20) {}
                                steps.take(STEP).await;
                            }
                            done.set(true);
                        },
                        scan,
                    )
                    .expect("the scan's task")
                };
                // a foreground task asked for past the first preemption, while the work runs
                glommio::timer::sleep(Duration::from_millis(150)).await;
                let asked = Instant::now();
                let ran = glommio::spawn_local_into(async move { asked.elapsed() }, high)
                    .expect("the foreground's task")
                    .await;
                assert!(!done.get(), "the work ended before the foreground was asked");
                // a step and a preemption at most, with room for a loaded host's scheduler, never
                // the 250 ms of work left
                assert!(ran < Duration::from_millis(20), "the foreground waited {ran:?}");
                worker.await;
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// How long each of twenty single bytes written to a socket by another thread, 20 ms apart,
    /// waited to be read by a task in a queue of its own, beside work in steps in a queue whose goal
    /// arms a 100 ms timer, so only a step's own clock ends a poll before that timer does
    ///
    /// A socket's readiness lands on glommio's main ring, which only a poll of the rings reaps, as
    /// a get's does on a shard (O224).
    ///
    /// # Arguments
    ///
    /// * `steps` - The steps the work takes
    /// * `offers` - Whether each item is offered up, as a row held to a filter is, in items of 1 µs,
    ///   or counted a step's worth of bytes, in items of 10 µs
    fn reads_beside_steps(steps: Steps, offers: bool) -> Vec<Duration> {
        LocalExecutorBuilder::default()
            .spawn(move || async move {
                // the work's queue and the reader's, each at a goal whose timer is far past a budget
                let work_queue = glommio::executor().create_task_queue(
                    Shares::Static(100),
                    Latency::Matters(Duration::from_millis(100)),
                    "test-work",
                );
                let reader_queue = glommio::executor().create_task_queue(
                    Shares::Static(1000),
                    Latency::Matters(Duration::from_millis(100)),
                    "test-reader",
                );
                let listener = glommio::net::TcpListener::bind("127.0.0.1:0").expect("a listener");
                let addr = listener.local_addr().expect("its address");
                // the reader: a byte at a time, each one's arrival on this thread's clock
                let reader = glommio::spawn_local_into(
                    async move {
                        let mut stream = listener.accept().await.expect("the writer's connection");
                        let mut read = Vec::with_capacity(20);
                        for _ in 0..20 {
                            let mut byte = [0u8; 1];
                            futures::AsyncReadExt::read_exact(&mut stream, &mut byte)
                                .await
                                .expect("a byte");
                            read.push(Instant::now());
                        }
                        read
                    },
                    reader_queue,
                )
                .expect("the reader's task");
                // the writer, on a thread of its own: each byte's send on the same clock
                let sent = Arc::new(Mutex::new(Vec::with_capacity(20)));
                let writer = {
                    let sent = sent.clone();
                    std::thread::spawn(move || {
                        let mut stream = std::net::TcpStream::connect(addr).expect("a connection");
                        for _ in 0..20 {
                            std::thread::sleep(Duration::from_millis(20));
                            sent.lock().expect("the sends").push(Instant::now());
                            std::io::Write::write_all(&mut stream, &[1]).expect("a byte written");
                        }
                    })
                };
                // the work, which never awaits but at its steps
                let done = Rc::new(Cell::new(false));
                let work = {
                    let done = done.clone();
                    glommio::spawn_local_into(
                        async move {
                            let mut steps = steps;
                            while !done.get() {
                                // an item that never awaits, then its step
                                let item = if offers { Duration::from_micros(1) } else { Duration::from_micros(10) };
                                let started = Instant::now();
                                while started.elapsed() < item {}
                                if offers {
                                    steps.offer().await;
                                } else {
                                    steps.take(STEP).await;
                                }
                            }
                        },
                        work_queue,
                    )
                    .expect("the work's task")
                };
                // every byte read, then the work let go
                let read = reader.await;
                done.set(true);
                work.await;
                writer.join().expect("the writer");
                // how long each byte waited after its send
                let sent = sent.lock().expect("the sends").clone();
                sent.iter()
                    .zip(read)
                    .map(|(sent, read)| read.saturating_duration_since(*sent))
                    .collect()
            })
            .expect("an executor")
            .join()
            .expect("the test ran")
    }

    /// How many of the waits were within 10 ms, a loaded host's room past a budget of 40 µs
    ///
    /// # Arguments
    ///
    /// * `waits` - How long each byte waited
    fn within_10_ms(waits: &[Duration]) -> usize {
        // a step and a poll, with room for a loaded host's scheduler, never a 100 ms timer
        waits.iter().filter(|waited| **waited < Duration::from_millis(10)).count()
    }

    /// A scan's steps end its poll by their own clock past the budget, so a reader waiting on a
    /// socket's readiness gets in within the budget and a step, where steps yielding at the queue's
    /// timer alone hold it for that timer
    /// ([O224](../../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    #[test]
    fn a_scan_step_ends_its_poll_by_its_budget() {
        // past a 40 µs budget nearly every byte is read within 10 ms
        let budgeted = reads_beside_steps(Steps::scan(Some(Duration::from_micros(40))), false);
        assert!(within_10_ms(&budgeted) >= 15, "past a budget the reader waited {budgeted:?}");
        // at the timer alone each waits for it, a tenth of them within 10 ms
        let timed = reads_beside_steps(Steps::yielding(), false);
        assert!(within_10_ms(&timed) < 15, "the timer alone let the reader in at once: {timed:?}");
    }

    /// Whether work that spun past a budget and then took one step gave its core up to a task queued
    /// behind it in the same queue, whose goal arms a timer far past the budget, before going on
    ///
    /// # Arguments
    ///
    /// * `steps` - The steps the work takes
    /// * `between` - Whether the step is one between two parts, or an offer as a row held to a filter takes
    fn yielded_at_one_step(steps: Steps, between: bool) -> bool {
        LocalExecutorBuilder::default()
            .spawn(move || async move {
                // one queue for both tasks, at a goal whose timer is far past a budget
                let queue = glommio::executor().create_task_queue(
                    Shares::Static(100),
                    Latency::Matters(Duration::from_millis(100)),
                    "test-parts",
                );
                let behind_ran = Rc::new(Cell::new(false));
                // the work: a part past the budget, its step, and whether the task behind ran meanwhile
                let work = {
                    let behind_ran = behind_ran.clone();
                    glommio::spawn_local_into(
                        async move {
                            let mut steps = steps;
                            let started = Instant::now();
                            while started.elapsed() < Duration::from_micros(60) {}
                            if between {
                                steps.between().await;
                            } else {
                                steps.offer().await;
                            }
                            behind_ran.get()
                        },
                        queue,
                    )
                    .expect("the work's task")
                };
                // the task behind it, which runs before the work goes on only if the work gave its core up
                let behind = {
                    let behind_ran = behind_ran.clone();
                    glommio::spawn_local_into(async move { behind_ran.set(true) }, queue).expect("the task behind")
                };
                let yielded = work.await;
                behind.await;
                yielded
            })
            .expect("an executor")
            .join()
            .expect("the test ran")
    }

    /// A step between two parts reads its clock every time, so past a scan's budget one step ends its
    /// poll, where one offer, which reads it once in sixteen, and steps at the queue's timer alone go on
    /// ([O223](../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll))
    #[test]
    fn a_step_between_parts_reads_its_clock() {
        let budget = Some(Duration::from_micros(40));
        // past a 40 µs budget the step ends the poll, and the task behind runs first
        assert!(yielded_at_one_step(Steps::scan(budget), true), "a step between parts past the budget kept its poll");
        // one offer past it reads no clock, and keeps the poll
        assert!(!yielded_at_one_step(Steps::scan(budget), false), "one offer past the budget ended its poll");
        // at the queue's 100 ms timer alone the step keeps it too
        assert!(!yielded_at_one_step(Steps::yielding(), true), "a step at the timer alone ended its poll");
        // and steps that never yield never give it up
        assert!(!yielded_at_one_step(Steps::unyielding(), true), "a driver's step ended its poll");
    }

    /// A run of offers, each after a row a filter or a fold held, ends its poll by the clock it
    /// reads once in [`OFFERS_A_CLOCK`](super::OFFERS_A_CLOCK) of them, with no step's bytes counted
    /// (O224)
    #[test]
    fn a_run_of_offers_ends_its_poll_by_its_budget() {
        // past a 40 µs budget, the clock read once in sixteen rows of 1 µs
        let budgeted = reads_beside_steps(Steps::scan(Some(Duration::from_micros(40))), true);
        assert!(within_10_ms(&budgeted) >= 15, "past a budget the reader waited {budgeted:?}");
        // at the timer alone each waits for it
        let timed = reads_beside_steps(Steps::yielding(), true);
        assert!(within_10_ms(&timed) < 15, "the timer alone let the reader in at once: {timed:?}");
    }
}
