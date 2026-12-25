//! How many rows an import has in flight, which follows what its cluster takes
//!
//! The rows in flight are held to a window. It grows for as long as more of them in flight land more of them a second, and shrinks
//! when a node says that it is given too much. Nothing here reads a clock or sends anything: a [`Pace`] is told what happened and when.
//!
//! What lands is judged by rounds. A round is over once a window's worth of rows is done with, and only one in which the window is
//! what held the next row back says anything of the window: a file that is read slower than it is sent, or two rows of one key,
//! would otherwise be taken for a cluster that is full. The round after the window changed is not judged either, since rows sent by
//! the window before it land in it: judged, it reads as slower than it is, and the next as a gain that was not one.
//!
//! # Invariants
//!
//! **One burst is answered once.** Whatever was sent before the window was last cut was sent by the window before it, so its being
//! shed says nothing of the one there is now.
//!
//! **A window is tried smaller before it is tried larger**, since a round is fast by chance often enough that one only ever tried larger
//! creeps up for as long as the import runs.
//!
//! **A window grows by a bundle at least**, since one that grows by less has no more in flight and is taken for one that is no faster.

use shoal::client::Errors;
use shoal::shared::protocol::error::ErrorCode;
use std::time::{Duration, Instant};

use super::ROWS_A_BUNDLE;

/// How many rows are in flight at first, as decided with the user (2026-12-25)
pub const ROWS_AT_FIRST: usize = 8 * ROWS_A_BUNDLE;

/// The least a round lasts, since the rate of a shorter one is mostly chance
const ROUND_LEAST: Duration = Duration::from_millis(25);

/// How many times the best rate a round has to be for the window to double again
const OPENS_AT: f64 = 1.1;

/// How many times the best rate a round has to be for the window to go on growing by a quarter
const CLIMBS_AT: f64 = 1.05;

/// How many rounds in a row are no faster before the window is taken to be large enough, since one may be slow by chance
const STALLS: u32 = 2;

/// How many rounds a window that is large enough is kept before a smaller one and then a larger are tried
const ROUNDS_HELD: u32 = 8;

/// How a node says that it is given more than it takes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overload {
    /// It turned a write away
    Shed,
    /// A write was not done in its time
    TimedOut,
}

impl Overload {
    /// What a failure says of how much its node is given, if anything
    ///
    /// A lost connection or a group with no leader says nothing of it.
    ///
    /// # Arguments
    ///
    /// * `error` - The failure
    #[must_use]
    pub fn of(error: &Errors) -> Option<Self> {
        match error {
            Errors::Server { code: ErrorCode::Shedding, .. } => Some(Overload::Shed),
            // a write that is not committed in its time is answered that nobody knows what came of it
            Errors::Server { code: ErrorCode::Timeout | ErrorCode::OutcomeUnknown, .. } => Some(Overload::TimedOut),
            _ => None,
        }
    }
}

/// What a round that was faster or slower does to the window
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// It doubles, nothing being known of the cluster yet
    Opening,
    /// It grows by a quarter
    Climbing,
    /// It is kept for this many rounds more
    Holding(u32),
    /// It is a fifth smaller than the best, and stays so if that is as fast
    Easing,
}

/// How many rows may be in flight, by what has landed so far
#[derive(Debug)]
pub struct Pace {
    /// How many may be
    window: usize,
    /// How many are
    flying: usize,
    /// The most that were at once
    most: usize,
    /// What the next round does to the window
    phase: Phase,
    /// The most rows a second a round has landed since the window was last cut or kept, and the window it had
    best: Option<(f64, usize)>,
    /// How many rounds in a row were no faster
    stalls: u32,
    /// When this round began
    began: Instant,
    /// How many rows were done with in it
    done: usize,
    /// Whether the window held a row back in it
    held_back: bool,
    /// Whether rows sent by another window land in this round
    mixed: bool,
    /// When the window was last cut
    cut: Option<Instant>,
    /// How many times a row was turned away
    pub shed: u64,
    /// How many times one was not done in its time
    pub timed_out: u64,
}

impl Pace {
    /// The pace of an import that has sent nothing
    ///
    /// # Arguments
    ///
    /// * `now` - The time
    #[must_use]
    pub fn new(now: Instant) -> Self {
        Pace {
            window: ROWS_AT_FIRST,
            flying: 0,
            most: 0,
            phase: Phase::Opening,
            best: None,
            stalls: 0,
            began: now,
            done: 0,
            held_back: false,
            mixed: false,
            cut: None,
            shed: 0,
            timed_out: 0,
        }
    }

    /// How many rows may be in flight
    #[must_use]
    pub fn window(&self) -> usize {
        self.window
    }

    /// The most rows that were in flight at once
    #[must_use]
    pub fn most(&self) -> usize {
        self.most
    }

    /// Whether these rows may be sent now, noting that the window held them back where they may not
    ///
    /// Asked only of rows that nothing else holds back.
    ///
    /// # Arguments
    ///
    /// * `rows` - How many they are
    pub fn takes(&mut self, rows: usize) -> bool {
        // one bundle may always go, however small the window
        let takes = self.flying == 0 || self.flying + rows <= self.window;
        self.held_back |= !takes;
        takes
    }

    /// Note that rows were sent for the first time
    ///
    /// # Arguments
    ///
    /// * `rows` - How many
    pub fn sent(&mut self, rows: usize) {
        self.flying += rows;
        self.most = self.most.max(self.flying);
    }

    /// Note that rows are done with, whatever came of them, and judge the round if it is over
    ///
    /// # Arguments
    ///
    /// * `rows` - How many
    /// * `now` - The time
    pub fn done(&mut self, rows: usize, now: Instant) {
        self.flying = self.flying.saturating_sub(rows);
        self.done += rows;
        let lasted = now.saturating_duration_since(self.began);
        if self.done < self.window || lasted < ROUND_LEAST {
            return;
        }
        // a round with room to spare says nothing of the window, nor does one with another window's rows
        let before = self.window;
        if self.held_back && !self.mixed {
            self.judge(self.done as f64 / lasted.as_secs_f64());
        }
        self.begin(now, self.window != before);
    }

    /// Note that a node was given more than it takes, halving the window unless it was cut since these rows were sent
    ///
    /// # Arguments
    ///
    /// * `overload` - How it said so
    /// * `rows` - How many rows it said so of
    /// * `sent_at` - When they were sent
    /// * `now` - The time
    pub fn overloaded(&mut self, overload: Overload, rows: u64, sent_at: Instant, now: Instant) {
        match overload {
            Overload::Shed => self.shed += rows,
            Overload::TimedOut => self.timed_out += rows,
        }
        if self.cut.is_some_and(|cut| sent_at <= cut) {
            return;
        }
        self.window = (self.window / 2).max(ROWS_A_BUNDLE);
        // what the cluster took before is no longer what it takes
        (self.phase, self.best, self.stalls, self.cut) = (Phase::Climbing, None, 0, Some(now));
        self.begin(now, true);
    }

    /// Begin a round
    ///
    /// # Arguments
    ///
    /// * `now` - The time
    /// * `mixed` - Whether the window is another than the round before had
    fn begin(&mut self, now: Instant, mixed: bool) {
        (self.began, self.done, self.held_back, self.mixed) = (now, 0, false, mixed);
    }

    /// Grow the window by a quarter, to see whether that is faster
    fn climb(&mut self) {
        self.phase = Phase::Climbing;
        self.window += (self.window / 4).max(ROWS_A_BUNDLE);
    }

    /// Size the window by the rate of a round it held back
    ///
    /// # Arguments
    ///
    /// * `rate` - How many rows a second were done with
    fn judge(&mut self, rate: f64) {
        let gain = match self.phase {
            Phase::Opening => OPENS_AT,
            Phase::Climbing => CLIMBS_AT,
            // the last round it is kept for says what another window has to do as well as
            Phase::Holding(0) => {
                self.best = Some((rate, self.window));
                let eased = (self.window - self.window / 5).max(ROWS_A_BUNDLE);
                if eased < self.window {
                    (self.phase, self.window) = (Phase::Easing, eased);
                } else {
                    self.climb();
                }
                return;
            }
            Phase::Easing => {
                let (best, window) = self.best.unwrap_or((rate, self.window));
                if rate * CLIMBS_AT >= best {
                    // as fast with fewer in flight, so those are what is kept
                    self.phase = Phase::Holding(ROUNDS_HELD - 1);
                } else {
                    self.window = window;
                    self.climb();
                }
                return;
            }
            Phase::Holding(rounds) => {
                self.phase = Phase::Holding(rounds - 1);
                return;
            }
        };
        if self.best.is_none_or(|(best, _)| rate >= best * gain) {
            self.best = Some((rate, self.window));
            self.stalls = 0;
            match self.phase {
                Phase::Opening => self.window *= 2,
                _ => self.climb(),
            }
            return;
        }
        self.stalls += 1;
        if self.stalls >= STALLS {
            // the smallest window that was as fast is the one to keep
            if let Some((_, window)) = self.best {
                self.window = window;
            }
            (self.phase, self.stalls) = (Phase::Holding(ROUNDS_HELD - 1), 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// How long the made-up cluster takes to answer a bundle that does not wait
    const LATENCY: Duration = Duration::from_millis(40);

    /// A cluster that lands so many rows a second and no more, and the time by its clock
    struct Cluster {
        /// How many rows a second it lands
        rate: f64,
        /// The time
        now: Instant,
        /// When it is done with the last bundle it was given
        free: Instant,
        /// When each bundle in flight is answered
        flights: VecDeque<Instant>,
    }

    impl Cluster {
        /// A cluster that was given nothing yet
        ///
        /// # Arguments
        ///
        /// * `rate` - How many rows a second it lands
        fn of(rate: f64) -> Self {
            let now = Instant::now();
            Cluster { rate, now, free: now, flights: VecDeque::new() }
        }

        /// Send it bundles by a pace until so many were answered
        ///
        /// # Arguments
        ///
        /// * `pace` - The pace
        /// * `bundles` - How many
        fn run(&mut self, pace: &mut Pace, bundles: usize) {
            for _ in 0..bundles {
                // as many as the pace takes are sent at once, and each waits for those before it
                while pace.takes(ROWS_A_BUNDLE) {
                    pace.sent(ROWS_A_BUNDLE);
                    self.free = self.free.max(self.now) + Duration::from_secs_f64(ROWS_A_BUNDLE as f64 / self.rate);
                    self.flights.push_back(self.free + LATENCY);
                }
                self.now = self.flights.pop_front().expect("a bundle is in flight");
                pace.done(ROWS_A_BUNDLE, self.now);
            }
        }
    }

    /// The window grows to about what the cluster can use, and stays there
    #[test]
    fn a_window_grows_until_it_is_no_faster() {
        // 40 ms of 100,000 rows a second are 4,000 rows
        let mut cluster = Cluster::of(100_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 2_000);
        assert!((3_200..=9_600).contains(&pace.window()), "{pace:?}");
        // however long it runs it does not creep up
        cluster.run(&mut pace, 20_000);
        assert!((3_200..=9_600).contains(&pace.window()), "{pace:?}");
        // a cluster that is full with less is given less
        let mut cluster = Cluster::of(5_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 2_000);
        assert!(pace.window() <= 2 * ROWS_AT_FIRST, "{pace:?}");
    }

    /// A cluster whose speed is never twice the same is not given more and more for the rounds that happened to be fast
    #[test]
    fn a_window_does_not_creep_up_on_a_noisy_cluster() {
        let (mut most, mut said) = (0, Vec::new());
        for seed in 1..=20_u64 {
            // 40 ms of 100,000 rows a second are 4,000 rows
            let mut cluster = Cluster::of(100_000.0);
            let mut pace = Pace::new(cluster.now);
            let mut state = seed;
            for _ in 0..2_000 {
                // from an eighth slower to an eighth faster, for about a round at a time
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                cluster.rate = 87_500.0 + ((state >> 33) % 25_000) as f64;
                cluster.run(&mut pace, 40);
            }
            most = most.max(pace.window());
            said.push(pace.window());
        }
        assert!(most <= 16_000, "{said:?}");
        assert!(said.iter().all(|window| *window >= 2_400), "{said:?}");
    }

    /// A cluster that comes to take more is given more
    #[test]
    fn a_window_follows_a_cluster_that_gets_faster() {
        let mut cluster = Cluster::of(20_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 1_000);
        let before = pace.window();
        cluster.rate = 200_000.0;
        cluster.run(&mut pace, 5_000);
        assert!(pace.window() >= 3 * before, "{before} {pace:?}");
    }

    /// A round in which the window held nothing back does not change it
    #[test]
    fn a_round_with_room_to_spare_says_nothing() {
        let mut now = Instant::now();
        let mut pace = Pace::new(now);
        for _ in 0..1_000 {
            assert!(pace.takes(ROWS_A_BUNDLE));
            pace.sent(ROWS_A_BUNDLE);
            now += Duration::from_millis(10);
            pace.done(ROWS_A_BUNDLE, now);
        }
        assert_eq!(pace.window(), ROWS_AT_FIRST);
    }

    /// Bundles shed together cut the window once, it is never under a bundle, and it grows again once rows land
    #[test]
    fn a_burst_that_is_shed_cuts_a_window_once() {
        let mut cluster = Cluster::of(100_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 2_000);
        let (before, sent) = (pace.window(), cluster.now);
        for after in 1..=5 {
            pace.overloaded(Overload::Shed, 100, sent, sent + Duration::from_millis(after));
        }
        assert_eq!((pace.window(), pace.shed, pace.timed_out), (before / 2, 500, 0));
        // each that was sent since cuts it again
        for after in 1..=20 {
            let at = sent + Duration::from_secs(after);
            pace.overloaded(Overload::TimedOut, 1, at, at);
        }
        assert_eq!((pace.window(), pace.timed_out), (ROWS_A_BUNDLE, 20));
        cluster.now = sent + Duration::from_secs(21);
        cluster.run(&mut pace, 4_000);
        assert!(pace.window() >= before / 2, "{before} {pace:?}");
    }

    /// Only what says that a node has too much to do cuts a window
    #[test]
    fn a_lost_connection_is_no_overload() {
        let said = |code| Errors::Server { code, msg: String::new(), index: None, query_id: None };
        assert_eq!(Overload::of(&said(ErrorCode::Shedding)), Some(Overload::Shed));
        assert_eq!(Overload::of(&said(ErrorCode::Timeout)), Some(Overload::TimedOut));
        assert_eq!(Overload::of(&said(ErrorCode::OutcomeUnknown)), Some(Overload::TimedOut));
        for code in [ErrorCode::ConnectionLost, ErrorCode::NotLeader, ErrorCode::Unauthorized] {
            assert_eq!(Overload::of(&said(code)), None, "{code:?}");
        }
    }
}
