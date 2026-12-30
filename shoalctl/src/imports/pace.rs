//! How many rows an import has in flight, which follows what its cluster takes
//!
//! The rows in flight are held to a window. It grows for as long as more of them in flight land more of them a second, and shrinks
//! when a node says that it is given too much. Nothing here reads a clock or sends anything: a [`Pace`] is told what happened and when.
//! Each round and each cut is a DEBUG event, so `log_level: debug` shows how a window came to be what it is.
//!
//! What lands is judged by rounds. A round is over once a window's worth of rows is done with, and only one in which the window is
//! what held the next row back says anything of the window: a file that is read slower than it is sent, or two rows of one key,
//! would otherwise be taken for a cluster that is full. The round after the window changed is not judged either, since rows sent by
//! the window before it land in it: judged, it reads as slower than it is, and the next as a gain that was not one.
//!
//! A row waits for about as long as a round lasts, and one that waits five seconds is timed out unless its cluster says otherwise, so a
//! window is doubled only under a second's worth of rows, and not grown at all past two and a half. One that takes longer is tried at half
//! its size, and kept there only if as many rows land: a cluster on disks takes long over a write however few it is given, and fewer in
//! flight would only land fewer.
//!
//! # Invariants
//!
//! **Rows that are sent again are held to the window as new ones are, and go first.** A window that held back new rows alone would send
//! all that a full node turned away again at once, and again.
//!
//! **One burst is answered once.** Whatever was sent before the window was last cut was sent by the window before it, so its being
//! shed says nothing of the one there is now.
//!
//! **Only a node that says it is given too much is given fewer than 3,200.** The rounds of a cluster on disks take from half a second to four
//! with a hundred rows in flight as with three thousand, so judged by them a window that small goes up and down by chance, and what it lands
//! goes with it. Below that a window grows back without being judged after writes that timed out, and is judged after some were shed.
//!
//! **A stall is no size.** A cluster that takes nothing for a while times out every wave of rows sent again, and each cuts the window, so
//! one that was cut doubles until it is half of what was too much, and grows by a quarter from there.
//!
//! **A window is tried smaller before it is tried larger**, since a round is fast by chance often enough that one only ever tried larger
//! creeps up for as long as the import runs.
//!
//! **A window grows by a bundle at least**, since one that grows by less has no more in flight and is taken for one that is no faster.

use shoal::client::Errors;
use shoal::shared::protocol::error::ErrorCode;
use std::time::{Duration, Instant};
use tracing::{Level, event};

use super::ROWS_A_BUNDLE;

/// How many rows are in flight at first, as decided with the user (2026-12-25)
pub const ROWS_AT_FIRST: usize = 8 * ROWS_A_BUNDLE;

/// How many rows are in flight before it is asked whether more are faster, which is what every import had before one had a pace
const ROWS_UNJUDGED: usize = 32 * ROWS_A_BUNDLE;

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

/// The longest a round lasts for the window to double after it, since its rows may wait for twice as long then
const DOUBLES_UNDER: Duration = Duration::from_secs(1);

/// How long a round lasts for the window to grow no more and half of it to be tried, well before the five seconds a write is given
const SLOW: Duration = Duration::from_millis(2_500);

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
    /// How many are waiting to be sent again
    waiting: usize,
    /// The most that were in flight at once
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
    /// Whether no more rows are to be sent for the first time
    pub ended: bool,
    /// Whether rows wait as long with half as many in flight, as far as was tried
    own_wait: bool,
    /// What the window doubles up to after a cut, half of what was too much
    opens_to: usize,
    /// Whether a node turned rows away since the window was last as large as what is not judged
    full: bool,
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
            waiting: 0,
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
            ended: false,
            own_wait: false,
            opens_to: 0,
            full: false,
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
    /// Asked only of rows that nothing else holds back, and none are taken while others wait to be sent again.
    ///
    /// # Arguments
    ///
    /// * `rows` - How many they are
    pub fn takes(&mut self, rows: usize) -> bool {
        let takes = self.waiting == 0 && self.fits(rows);
        self.held_back |= !takes;
        takes
    }

    /// Whether the window has room for these rows
    ///
    /// # Arguments
    ///
    /// * `rows` - How many they are
    fn fits(&self, rows: usize) -> bool {
        // one bundle may always go, however small the window
        self.flying == 0 || self.flying + rows <= self.window
    }

    /// Note that rows which were in flight are to be sent again
    ///
    /// # Arguments
    ///
    /// * `rows` - How many
    pub fn put_back(&mut self, rows: usize) {
        self.flying = self.flying.saturating_sub(rows);
        self.waiting += rows;
    }

    /// Whether rows that were put back may be sent again now, taking them as sent if so
    ///
    /// # Arguments
    ///
    /// * `rows` - How many they are
    pub fn takes_again(&mut self, rows: usize) -> bool {
        let takes = self.fits(rows);
        if takes {
            self.gave_up(rows);
            self.sent(rows);
        }
        self.held_back |= !takes;
        takes
    }

    /// Note that rows which were put back will not be sent again
    ///
    /// # Arguments
    ///
    /// * `rows` - How many
    pub fn gave_up(&mut self, rows: usize) {
        self.waiting = self.waiting.saturating_sub(rows);
    }

    /// Note that rows were sent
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
        if self.held_back && self.window < self.least() {
            // so few are given more whether or not that was faster, unless they wait too long as it is
            match self.phase {
                _ if lasted >= SLOW => {}
                Phase::Opening => self.window *= 2,
                _ => self.climb(),
            }
        } else if self.held_back && !self.mixed {
            self.judge(self.done as f64 / lasted.as_secs_f64(), lasted);
        }
        event!(
            Level::DEBUG,
            msg = "an import's round",
            rows = self.done,
            lasted_ms = u64::try_from(lasted.as_millis()).unwrap_or(u64::MAX),
            judged = self.held_back && !self.mixed,
            before,
            window = self.window,
            phase = ?self.phase,
        );
        self.full &= self.window < ROWS_UNJUDGED;
        self.begin(now, self.window != before);
    }

    /// The rows in flight that are not judged, and that a round which was slow shrinks the window to at most
    fn least(&self) -> usize {
        // a node that turns rows away says how many it has room for, as one that takes long does not
        match self.full {
            true => ROWS_A_BUNDLE,
            false => ROWS_UNJUDGED,
        }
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
        self.full |= overload == Overload::Shed;
        self.cut(now);
    }

    /// Halve the window, and begin again from there
    ///
    /// # Arguments
    ///
    /// * `now` - The time
    fn cut(&mut self, now: Instant) {
        // a cut on the way back says that the cluster still takes nothing, not that half as much was too much
        if self.window > self.opens_to {
            self.opens_to = self.window / 2;
        }
        self.window = (self.window / 2).max(ROWS_A_BUNDLE);
        // what the cluster took before is no longer what it takes
        (self.phase, self.best, self.stalls, self.cut) = (Phase::Climbing, None, 0, Some(now));
        self.own_wait = false;
        event!(
            Level::DEBUG,
            msg = "an import's window cut",
            window = self.window,
            shed = self.shed,
            timed_out = self.timed_out
        );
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

    /// Grow the window by a quarter, or twofold on the way back from a cut, to see whether that is faster
    fn climb(&mut self) {
        self.phase = Phase::Climbing;
        self.window += match self.window * 2 <= self.opens_to {
            true => self.window,
            false => (self.window / 4).max(ROWS_A_BUNDLE),
        };
    }

    /// Size the window by the rate of a round it held back, never to less than what is not judged
    ///
    /// # Arguments
    ///
    /// * `rate` - How many rows a second were done with
    /// * `lasted` - How long it took, which is about how long each row waited
    fn judge(&mut self, rate: f64, lasted: Duration) {
        let grows = lasted < SLOW;
        // half is tried once for rows that wait too long, unless it was and landed fewer
        if !grows && !self.own_wait && self.phase != Phase::Easing && self.window > self.least() {
            self.best = Some((rate, self.window));
            (self.phase, self.window) = (Phase::Easing, (self.window / 2).max(self.least()));
            self.own_wait = true;
            return;
        }
        let gain = match self.phase {
            Phase::Opening => OPENS_AT,
            Phase::Climbing => CLIMBS_AT,
            // the last round it is kept for says what another window has to do as well as
            Phase::Holding(0) => {
                (self.best, self.own_wait) = (Some((rate, self.window)), false);
                let eased = (self.window - self.window / 5).max(self.least());
                if eased < self.window {
                    (self.phase, self.window) = (Phase::Easing, eased);
                } else if grows {
                    self.climb();
                } else {
                    self.phase = Phase::Holding(ROUNDS_HELD - 1);
                }
                return;
            }
            Phase::Easing => {
                let (best, window) = self.best.unwrap_or((rate, self.window));
                let slower = rate * CLIMBS_AT < best;
                if slower {
                    self.window = window;
                } else {
                    // the wait was the window's, and half of this one may be tried too
                    self.own_wait = false;
                }
                // as fast with fewer in flight, those are what is kept
                match slower && grows && !self.own_wait {
                    true => self.climb(),
                    false => self.phase = Phase::Holding(ROUNDS_HELD - 1),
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
                _ if !grows => self.phase = Phase::Holding(ROUNDS_HELD - 1),
                Phase::Opening if lasted < DOUBLES_UNDER => self.window *= 2,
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
        /// How long it takes to answer a bundle that does not wait for others
        wait: Duration,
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
            Cluster {
                rate,
                wait: LATENCY,
                now,
                free: now,
                flights: VecDeque::new(),
            }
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
                    self.flights.push_back(self.free + self.wait);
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
        // a cluster that is full with less is given no more than what is not judged
        let mut cluster = Cluster::of(5_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 2_000);
        assert!(pace.window() <= ROWS_UNJUDGED * 5 / 4, "{pace:?}");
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
        assert!(pace.window() >= 2 * before, "{before} {pace:?}");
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

    /// Rows are not left to wait until they time out, by a cluster that is slow or one that comes to be
    #[test]
    fn a_window_is_kept_to_what_lands_in_time() {
        // each row it is given makes it no faster and the next wait longer
        let mut cluster = Cluster::of(1_000.0);
        let mut pace = Pace::new(cluster.now);
        for bundles in 0..2_000 {
            cluster.run(&mut pace, 1);
            assert!(bundles < 100 || pace.window() <= ROWS_UNJUDGED, "{pace:?}");
        }
        // one that lands more with more in flight is not given what it takes seconds to land either
        let mut cluster = Cluster::of(100_000.0);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 2_000);
        let before = pace.window();
        cluster.rate = 1_000.0;
        cluster.run(&mut pace, 1_000);
        assert!(before > ROWS_UNJUDGED && pace.window() <= ROWS_UNJUDGED * 5 / 4, "{before} {pace:?}");
    }

    /// A cluster that takes long over a write however few it is given, as one on disks does, is given no fewer for it
    #[test]
    fn a_wait_that_is_the_clusters_own_shrinks_no_window() {
        // more in flight land more at every size here, so the window grows though each round takes over a second
        let mut cluster = Cluster::of(100_000.0);
        cluster.wait = Duration::from_millis(1_300);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 1_000);
        assert!(pace.window() >= 3_200, "{pace:?}");
        // and one that comes to take three seconds is tried with half as many, and given as many as before again
        let before = pace.window();
        cluster.wait = Duration::from_secs(3);
        let mut least = before;
        for _ in 0..4_000 {
            cluster.run(&mut pace, 1);
            least = least.min(pace.window());
        }
        assert!(least >= before * 2 / 5, "{before} {least} {pace:?}");
    }

    /// A cluster whose every write takes long, and never twice the same, is not given fewer and fewer for the rounds that happened to be slow
    #[test]
    fn a_window_does_not_creep_down_on_a_noisy_cluster() {
        let mut said = Vec::new();
        for seed in 1..=20_u64 {
            let mut cluster = Cluster::of(100_000.0);
            let mut pace = Pace::new(cluster.now);
            let mut state = seed;
            let mut windows = Vec::new();
            for _ in 0..200 {
                // from half a second to two for each round, however few are in flight
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                cluster.wait = Duration::from_millis(500 + (state >> 33) % 1_500);
                let bundles = pace.window() / ROWS_A_BUNDLE;
                cluster.run(&mut pace, bundles);
                windows.push(pace.window());
            }
            windows.sort_unstable();
            said.push((windows[10], windows[100]));
        }
        assert!(said.iter().all(|(low, usual)| *low >= 2_400 && *usual >= 3_200), "{said:?}");
    }

    /// Rows that are sent again wait for room in the window, and new ones wait for them
    #[test]
    fn rows_sent_again_go_first_and_are_held_to_the_window() {
        let now = Instant::now();
        let mut pace = Pace::new(now);
        for _ in 0..ROWS_AT_FIRST / ROWS_A_BUNDLE {
            assert!(pace.takes(ROWS_A_BUNDLE));
            pace.sent(ROWS_A_BUNDLE);
        }
        // all of them are shed, which halves the window
        pace.overloaded(Overload::Shed, 800, now, now + Duration::from_millis(1));
        pace.put_back(ROWS_AT_FIRST);
        assert!(!pace.takes(ROWS_A_BUNDLE), "none of the rows that were shed was sent again yet");
        let again = (0..8).filter(|_| pace.takes_again(ROWS_A_BUNDLE)).count();
        assert_eq!(again * ROWS_A_BUNDLE, pace.window());
        // the others go as those land, or are given up, and then new ones do
        pace.done(400, now + Duration::from_millis(2));
        assert_eq!((0..3).filter(|_| pace.takes_again(ROWS_A_BUNDLE)).count(), 3);
        assert!(!pace.takes(ROWS_A_BUNDLE), "one bundle that was shed was not sent again yet");
        pace.gave_up(ROWS_A_BUNDLE);
        assert!(pace.takes(ROWS_A_BUNDLE));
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

    /// A cluster that took nothing for a while is soon given about half of what it was given before, and then more by a quarter
    #[test]
    fn a_window_is_soon_back_after_a_stall() {
        let mut cluster = Cluster::of(100_000.0);
        cluster.wait = Duration::from_millis(500);
        let mut pace = Pace::new(cluster.now);
        cluster.run(&mut pace, 4_000);
        let before = pace.window();
        assert!(before >= 6_400, "{pace:?}");
        // every wave of rows that is sent again times out, until the least is in flight
        while pace.window() > ROWS_A_BUNDLE {
            cluster.now += Duration::from_secs(5);
            pace.overloaded(Overload::TimedOut, 100, cluster.now, cluster.now);
        }
        cluster.flights.iter_mut().for_each(|at| *at += Duration::from_secs(40));
        cluster.free = cluster.now;
        let since = cluster.now;
        while pace.window() < before / 5 {
            cluster.run(&mut pace, 1);
        }
        assert!(cluster.now - since < Duration::from_secs(9), "{:?} {before} {pace:?}", cluster.now - since);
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
