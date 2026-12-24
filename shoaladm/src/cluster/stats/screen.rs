//! What the stats view shows, and what each key does to it
//!
//! The view opens on a home tab of the figures an operator reads first
//! ([F65](../../../../docs/src/features/query-figures-home-tab.md)), then has a tab per metric
//! group, and each tab draws every metric of its group as a chart of its own. The arrows select
//! a chart, space then `f` shows the selected one full screen, and Esc brings the grid back
//! ([F64](../../../../docs/src/features/stats-tui.md)).
//!
//! Nothing here draws: [`super::view`] draws a [`Screen`], so every key and every sample can be
//! tested without a terminal. The grid's shape depends on the terminal, so the view writes the
//! columns it drew and the row it scrolled to back here, and the keys move by them.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use std::time::{Duration, Instant};

use super::StatsModel;
use super::bench::{BenchPane, Status};
use super::history::History;
use super::metrics::{GROUPS, HOME, METRICS, Metric, in_group, index_of};

/// The windows a chart can show, shortest first
pub const WINDOWS: [Duration; 4] = [
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(15 * 60),
    Duration::from_secs(30 * 60),
];

/// The window a chart starts at: five minutes, the longest of the figures' own windows
pub const DEFAULT_WINDOW: usize = 1;

/// How many lines a page key scrolls the help page by
const HELP_PAGE: u16 = 10;

/// How many tabs there are: the home tab, then one per metric group
///
/// A benchmark's tab comes after these, at index `TABS`, and only while a benchmark is drawn
/// ([F66](../../../../docs/src/features/dataset-benchmarks.md)).
pub const TABS: usize = GROUPS.len() + 1;

/// A tab's name as its label says it
///
/// # Arguments
///
/// * `tab` - The tab: zero is home, then [`GROUPS`] in order, then a benchmark's
#[must_use]
pub fn tab_name(tab: usize) -> &'static str {
    match tab {
        0 => "home",
        TABS => "bench",
        tab => GROUPS[(tab - 1).min(GROUPS.len() - 1)].0,
    }
}

/// What the loop should do after a key
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Keep drawing
    Continue,
    /// Restore the terminal and leave
    Quit,
    /// Ask the benchmark being drawn to stop and put everything back
    Abort,
}

/// Something the stats view does, whichever key asked for it
///
/// [`Screen::handle_key`] binds `shoaladm stats`' own keys to these. A program that draws the view inside a UI with keys of its
/// own, as `shoalctl`'s stats tab is, gives them to [`Screen::apply`] itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    /// Show the next tab
    NextTab,
    /// Show the tab before
    PreviousTab,
    /// Show a tab by its index, home being zero
    Tab(usize),
    /// Select the chart to the left
    Left,
    /// Select the chart to the right
    Right,
    /// Select the chart above, or scroll the help page up
    Up,
    /// Select the chart below, or scroll the help page down
    Down,
    /// Scroll the help page up a page
    PageUp,
    /// Scroll the help page down a page
    PageDown,
    /// Go to the help page's top
    Start,
    /// Go to the help page's end
    End,
    /// Fill the screen with the selected chart, or bring the grid back
    Fill,
    /// Chart a shorter window
    Shorter,
    /// Chart a longer window
    Longer,
    /// Freeze the picture, or let it move again
    Freeze,
    /// Open the help page, or close it
    Help,
    /// Close the help page, or else bring the grid back
    Close,
}

/// The keys the view reminds of, as whoever draws it has them bound
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyText {
    /// The line at the foot
    pub foot: String,
    /// What fills the screen with a chart and brings the grid back
    pub fill: String,
    /// The line at the help page's foot
    pub help_foot: String,
    /// The help page's list: the keys, then what they do
    pub rows: Vec<(String, String)>,
}

impl Default for KeyText {
    /// `shoaladm stats`' own keys, which [`Screen::handle_key`] takes
    fn default() -> Self {
        let rows = [
            ("tab, shift-tab, 1-9", "show the next, the previous or a numbered tab; 1 is home"),
            ("← ↑ ↓ → or h k j l", "select a chart; with one chart shown, show the previous or next"),
            ("space f", "show the selected chart on its own, and the grid again"),
            ("[ ] or - +", "show a shorter or a longer window: 1m, 5m, 15m, 30m"),
            ("p", "freeze the picture; the figures keep being read underneath"),
            ("? or F1", "open and close this page"),
            ("PgUp PgDn Home End", "scroll this page"),
            ("q, Esc or ctrl-c", "leave; Esc closes this page or a chart shown on its own first"),
        ];
        KeyText {
            foot: "tab next tab  ←↑↓→ select  space f full screen  [ ] window  p freeze  ? help  q quit".to_string(),
            fill: "space f".to_string(),
            help_foot: "↑↓ PgUp PgDn scroll · Esc or ? closes · q quits".to_string(),
            rows: rows.map(|(keys, what)| (keys.to_string(), what.to_string())).to_vec(),
        }
    }
}

/// Everything the stats view shows
#[derive(Debug, Clone)]
pub struct Screen {
    /// The cluster's name, for the title
    pub title: String,
    /// How often the figures are read
    pub every: Duration,
    /// The newest answer shown
    pub latest: Option<StatsModel>,
    /// Why the last read failed, if it did
    pub error: Option<String>,
    /// Every sample taken
    pub history: History,
    /// The tab shown: zero is home, and the rest are [`GROUPS`] in order
    pub tab: usize,
    /// Each tab's selected chart, as a position among its metrics
    pub selected: [usize; TABS + 1],
    /// How many charts a row of the grid holds, as the last frame drew it
    pub columns: usize,
    /// The first row of the grid the last frame drew, when the grid does not fit
    pub first_row: usize,
    /// Whether the selected chart fills the screen
    pub fullscreen: bool,
    /// Whether space was pressed and the next key is a shortcut
    pub leader: bool,
    /// The window charted, as an index into [`WINDOWS`]
    pub window: usize,
    /// How far the help page is scrolled, while it is open
    pub help: Option<u16>,
    /// The moment the picture was frozen at, while it is
    pub paused_at: Option<Instant>,
    /// The benchmark drawn beside the figures, if one is running
    pub bench: Option<BenchPane>,
    /// The keys the view reminds of
    pub keys: KeyText,
}

impl Screen {
    /// A screen with nothing read yet, on the home tab
    ///
    /// # Arguments
    ///
    /// * `title` - The cluster's name
    /// * `every` - How often the figures are read
    #[must_use]
    pub fn new(title: impl Into<String>, every: Duration) -> Self {
        Screen {
            title: title.into(),
            every,
            latest: None,
            error: None,
            history: History::default(),
            tab: 0,
            selected: [0; TABS + 1],
            columns: 1,
            first_row: 0,
            fullscreen: false,
            leader: false,
            window: DEFAULT_WINDOW,
            help: None,
            paused_at: None,
            bench: None,
            keys: KeyText::default(),
        }
    }

    /// A screen drawing a benchmark beside the figures, on the home tab
    ///
    /// # Arguments
    ///
    /// * `title` - The cluster's name
    /// * `every` - How often the figures are read
    /// * `now` - When the benchmark started
    #[must_use]
    pub fn with_bench(title: impl Into<String>, every: Duration, now: Instant) -> Self {
        Screen {
            bench: Some(BenchPane::new(now)),
            ..Screen::new(title, every)
        }
    }

    /// How many tabs there are: the stats view's, and a benchmark's when one is drawn
    #[must_use]
    pub fn tab_count(&self) -> usize {
        TABS + usize::from(self.bench.is_some())
    }

    /// Whether the benchmark's tab is shown
    #[must_use]
    pub fn is_bench(&self) -> bool {
        self.bench.is_some() && self.tab == TABS
    }

    /// Take a read's result: sample an answer, or say why there is none
    ///
    /// A frozen picture keeps its answer, but the samples keep being taken, so the lines
    /// that arrived meanwhile are there when it is unfrozen.
    ///
    /// # Arguments
    ///
    /// * `answer` - The read's answer, or why it failed
    /// * `now` - When it was read
    pub fn observe(&mut self, answer: Result<StatsModel, String>, now: Instant) {
        match answer {
            Ok(model) => {
                // every answer is sampled, frozen or not
                self.history.record(&model, now);
                self.error = None;
                // and shown unless the picture is frozen
                if self.paused_at.is_none() {
                    self.latest = Some(model);
                }
            }
            // the last answer stays on screen, under the reason the next one did not come
            Err(error) => self.error = Some(error),
        }
    }

    /// Whether the home tab is shown
    #[must_use]
    pub fn is_home(&self) -> bool {
        self.tab == 0
    }

    /// The indexes into [`METRICS`] of the tab's metrics, in the order the grid draws them
    #[must_use]
    pub fn tab_metrics(&self) -> Vec<usize> {
        match self.tab {
            // the benchmark's tab draws the run, not a metric
            TABS => Vec::new(),
            // the home tab's are named by key, from several groups
            0 => HOME.iter().filter_map(|key| index_of(key)).collect(),
            tab => in_group(tab_name(tab)),
        }
    }

    /// The selected chart's position among the tab's metrics
    #[must_use]
    pub fn position(&self) -> usize {
        let count = self.tab_metrics().len();
        self.selected[self.tab].min(count.saturating_sub(1))
    }

    /// The selected metric's index into [`METRICS`], which the history keys its lines by
    #[must_use]
    pub fn metric_index(&self) -> usize {
        self.tab_metrics()[self.position()]
    }

    /// The selected metric
    #[must_use]
    pub fn metric(&self) -> &'static Metric {
        &METRICS[self.metric_index()]
    }

    /// The window charted
    #[must_use]
    pub fn window(&self) -> Duration {
        WINDOWS[self.window.min(WINDOWS.len() - 1)]
    }

    /// The moment the chart's right edge stands for: now, or when the picture was frozen
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn edge(&self, now: Instant) -> Instant {
        self.paused_at.unwrap_or(now)
    }

    /// Show another tab, drawn from its top with the chart it had selected
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab: zero is home, and the rest are [`GROUPS`] in order
    fn show_tab(&mut self, tab: usize) {
        self.tab = tab % self.tab_count();
        self.first_row = 0;
    }

    /// Move the selection: through the grid by its rows and columns, or through the tab's
    /// metrics in order while one fills the screen
    ///
    /// # Arguments
    ///
    /// * `key` - The arrow pressed
    fn step(&mut self, key: KeyCode) {
        let count = self.tab_metrics().len();
        // a tab with no charts has nothing to select
        if count == 0 {
            return;
        }
        let at = self.position();
        let columns = self.columns.max(1);
        let next = if self.fullscreen {
            // one chart at a time, wrapping at both ends
            match key {
                KeyCode::Left | KeyCode::Up => (at + count - 1) % count,
                _ => (at + 1) % count,
            }
        } else {
            match key {
                // along a row, stopping at the first and the last chart
                KeyCode::Left => at.saturating_sub(1),
                KeyCode::Right => (at + 1).min(count - 1),
                // a row up, if there is one
                KeyCode::Up if at >= columns => at - columns,
                // a row down, or the last chart when the row below it is short
                KeyCode::Down if at + columns < count => at + columns,
                KeyCode::Down if at / columns < (count - 1) / columns => count - 1,
                _ => at,
            }
        };
        self.selected[self.tab] = next;
    }

    /// Handle one key press
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    /// * `now` - When it was pressed, which a freeze holds the picture at
    pub fn handle_key(&mut self, key: KeyEvent, now: Instant) -> Outcome {
        // ctrl-c leaves from anywhere
        let ctrl_c = key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c');
        // a benchmark that is still running is stopped, after a second press, rather than left
        // behind: leaving would strand its cluster and its hosts' changes
        if let Some(pane) = self.bench.as_mut() {
            let leaving = ctrl_c || matches!(key.code, KeyCode::Char('q') | KeyCode::Esc) && !self.fullscreen;
            match pane.status {
                Status::Running if pane.confirm => {
                    pane.confirm = false;
                    if leaving || key.code == KeyCode::Char('y') {
                        pane.status = Status::Stopping;
                        return Outcome::Abort;
                    }
                    return Outcome::Continue;
                }
                Status::Running if leaving => {
                    pane.confirm = true;
                    return Outcome::Continue;
                }
                // a stopping run is waited for: it is putting the hosts back
                Status::Stopping if leaving => return Outcome::Continue,
                _ => (),
            }
        }
        if ctrl_c {
            return Outcome::Quit;
        }
        // after space, the next key is a shortcut and nothing else, whatever it is
        if self.leader {
            self.leader = false;
            if key.code == KeyCode::Char('f') {
                self.apply(Command::Fill, now);
            }
            return Outcome::Continue;
        }
        let command = match key.code {
            KeyCode::Char('q') => return Outcome::Quit,
            // Esc closes the help page or brings the grid back before it leaves
            KeyCode::Esc => {
                return match self.apply(Command::Close, now) {
                    true => Outcome::Continue,
                    false => Outcome::Quit,
                };
            }
            // space scrolls the help page, and starts a shortcut anywhere else
            KeyCode::Char(' ') if self.help.is_some() => Command::PageDown,
            KeyCode::Char(' ') => {
                self.leader = true;
                return Outcome::Continue;
            }
            KeyCode::Tab => Command::NextTab,
            KeyCode::BackTab => Command::PreviousTab,
            // a benchmark's tab is 0, or b
            KeyCode::Char('0' | 'b') if self.bench.is_some() => Command::Tab(TABS),
            KeyCode::Char(digit @ '1'..='9') => Command::Tab(digit as usize - '1' as usize),
            // the arrows and their vi keys move the selection
            KeyCode::Left | KeyCode::Char('h') => Command::Left,
            KeyCode::Right | KeyCode::Char('l') => Command::Right,
            KeyCode::Up | KeyCode::Char('k') => Command::Up,
            KeyCode::Down | KeyCode::Char('j') => Command::Down,
            KeyCode::PageUp => Command::PageUp,
            KeyCode::PageDown => Command::PageDown,
            KeyCode::Home => Command::Start,
            KeyCode::End => Command::End,
            KeyCode::Char('[' | '-') => Command::Shorter,
            KeyCode::Char(']' | '+' | '=') => Command::Longer,
            KeyCode::Char('?') | KeyCode::F(1) => Command::Help,
            KeyCode::Char('p') => Command::Freeze,
            _ => return Outcome::Continue,
        };
        self.apply(command, now);
        Outcome::Continue
    }

    /// Do what a command says, returning whether it did anything to what is open over the grid
    ///
    /// While the help page is open it takes every command, and those that do not scroll or close it do nothing. No
    /// command leaves the view: [`Command::Close`] returns false where there was nothing left to close.
    ///
    /// # Arguments
    ///
    /// * `command` - What to do
    /// * `now` - When it was asked for, which a freeze holds the picture at
    pub fn apply(&mut self, command: Command, now: Instant) -> bool {
        // the help page takes the commands while it is open
        if let Some(scroll) = self.help {
            self.help = match command {
                Command::Close | Command::Help => None,
                Command::Up => Some(scroll.saturating_sub(1)),
                Command::Down => Some(scroll.saturating_add(1)),
                Command::PageUp => Some(scroll.saturating_sub(HELP_PAGE)),
                Command::PageDown => Some(scroll.saturating_add(HELP_PAGE)),
                Command::Start => Some(0),
                Command::End => Some(u16::MAX),
                _ => Some(scroll),
            };
            return true;
        }
        match command {
            // the tabs wrap both ways, and one past the last is no tab
            Command::NextTab => self.show_tab(self.tab + 1),
            Command::PreviousTab => self.show_tab(self.tab + self.tab_count() - 1),
            Command::Tab(tab) if tab < self.tab_count() => self.show_tab(tab),
            Command::Tab(_) => (),
            Command::Left => self.step(KeyCode::Left),
            Command::Right => self.step(KeyCode::Right),
            Command::Up => self.step(KeyCode::Up),
            Command::Down => self.step(KeyCode::Down),
            // only the help page scrolls
            Command::PageUp | Command::PageDown | Command::Start | Command::End => (),
            // a benchmark's tab has no chart to fill the screen with
            Command::Fill if self.is_bench() => (),
            Command::Fill => self.fullscreen = !self.fullscreen,
            // the windows stop at both ends
            Command::Shorter => self.window = self.window.saturating_sub(1),
            Command::Longer => self.window = (self.window + 1).min(WINDOWS.len() - 1),
            // a freeze holds the picture at the moment it was asked for
            Command::Freeze => {
                self.paused_at = match self.paused_at {
                    Some(_) => None,
                    None => Some(now),
                };
            }
            Command::Help => self.help = Some(0),
            Command::Close => return std::mem::take(&mut self.fullscreen),
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyEventKind, KeyEventState};
    use shoal::serde_json::json;

    /// A key press with no modifiers
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    /// An answer whose one member reported at `at_ms`
    ///
    /// # Arguments
    ///
    /// * `at_ms` - When the member derived its figures
    fn answer(at_ms: u64) -> StatsModel {
        let a = "aaaaaaaa-1111-1111-1111-111111111111";
        let view = shoal::serde_json::from_value(json!({
            "source": "leader", "answered_by": a, "version": at_ms,
            "members": [{ "node": a, "state": "up", "stats": { "node": a, "at_ms": at_ms } }]
        }))
        .expect("an answer decodes");
        StatsModel::new(view, None)
    }

    /// The tabs wrap and jump, each keeps its selection, and the arrows move through the grid
    /// by its columns
    #[test]
    fn keys_move_the_screen() {
        let now = Instant::now();
        let mut screen = Screen::new("lab", Duration::from_secs(2));
        let press = |screen: &mut Screen, code: KeyCode| screen.handle_key(key(code), now);
        // the view opens on the home tab and its six charts
        assert!(screen.is_home());
        assert_eq!(tab_name(screen.tab), "home");
        let home: Vec<&str> = screen.tab_metrics().iter().map(|index| METRICS[*index].key).collect();
        assert_eq!(home, HOME);
        // the tabs wrap both ways, and a number jumps to one while one past the last is ignored
        press(&mut screen, KeyCode::Tab);
        assert_eq!(screen.tab, 1);
        assert_eq!(tab_name(screen.tab), "queries");
        press(&mut screen, KeyCode::BackTab);
        press(&mut screen, KeyCode::BackTab);
        assert_eq!(screen.tab, TABS - 1);
        assert_eq!(tab_name(screen.tab), "pools");
        press(&mut screen, KeyCode::Char('3'));
        assert_eq!(screen.tab, 2);
        press(&mut screen, KeyCode::Char('9'));
        assert_eq!(tab_name(screen.tab), "pools");
        press(&mut screen, KeyCode::Char('1'));
        assert!(screen.is_home());
        // the writes tab's seven charts in rows of three
        press(&mut screen, KeyCode::Char('4'));
        assert_eq!(tab_name(screen.tab), "writes");
        assert_eq!(screen.tab_metrics().len(), 7);
        screen.columns = 3;
        // along the row, then down a row
        press(&mut screen, KeyCode::Right);
        press(&mut screen, KeyCode::Char('l'));
        assert_eq!(screen.position(), 2);
        press(&mut screen, KeyCode::Down);
        assert_eq!(screen.position(), 5);
        // the row below is short, so down lands on its one chart, and stays there
        press(&mut screen, KeyCode::Down);
        assert_eq!(screen.position(), 6);
        press(&mut screen, KeyCode::Char('j'));
        assert_eq!(screen.position(), 6);
        assert_eq!(screen.metric().name, "misses/s");
        // up a row, then left to the first chart and no further
        press(&mut screen, KeyCode::Up);
        assert_eq!(screen.position(), 3);
        assert_eq!(screen.metric().name, "deletes/s");
        for _ in 0..5 {
            press(&mut screen, KeyCode::Char('h'));
        }
        assert_eq!(screen.position(), 0);
        press(&mut screen, KeyCode::Up);
        assert_eq!(screen.position(), 0);
        // each tab keeps its own selection
        press(&mut screen, KeyCode::Right);
        press(&mut screen, KeyCode::Tab);
        assert_eq!(screen.position(), 0);
        press(&mut screen, KeyCode::BackTab);
        assert_eq!(screen.position(), 1);
        // the windows stop at both ends
        assert_eq!(screen.window(), WINDOWS[DEFAULT_WINDOW]);
        for _ in 0..10 {
            press(&mut screen, KeyCode::Char(']'));
        }
        assert_eq!(screen.window(), *WINDOWS.last().unwrap());
        for _ in 0..10 {
            press(&mut screen, KeyCode::Char('['));
        }
        assert_eq!(screen.window(), WINDOWS[0]);
    }

    /// Space then f fills the screen with the selected chart and back, space then anything else
    /// does nothing, the arrows step through the tab while one chart is shown, and Esc brings
    /// the grid back before it leaves
    #[test]
    fn space_f_fills_the_screen() {
        let now = Instant::now();
        let mut screen = Screen::new("lab", Duration::from_secs(2));
        let press = |screen: &mut Screen, code: KeyCode| screen.handle_key(key(code), now);
        press(&mut screen, KeyCode::Char('4'));
        // space then another key is only a cancelled shortcut
        press(&mut screen, KeyCode::Char(' '));
        assert!(screen.leader);
        press(&mut screen, KeyCode::Right);
        assert!(!screen.leader && !screen.fullscreen);
        assert_eq!(screen.position(), 0);
        // space then f fills the screen
        press(&mut screen, KeyCode::Char(' '));
        press(&mut screen, KeyCode::Char('f'));
        assert!(screen.fullscreen && !screen.leader);
        // one chart at a time, wrapping at both ends
        press(&mut screen, KeyCode::Left);
        assert_eq!(screen.position(), 6);
        press(&mut screen, KeyCode::Down);
        assert_eq!(screen.position(), 0);
        press(&mut screen, KeyCode::Right);
        assert_eq!(screen.metric().name, "inserts/s");
        // space then f again brings the grid back
        press(&mut screen, KeyCode::Char(' '));
        press(&mut screen, KeyCode::Char('f'));
        assert!(!screen.fullscreen);
        // Esc leaves the full screen chart before it leaves the view
        press(&mut screen, KeyCode::Char(' '));
        press(&mut screen, KeyCode::Char('f'));
        assert_eq!(press(&mut screen, KeyCode::Esc), Outcome::Continue);
        assert!(!screen.fullscreen);
        assert_eq!(press(&mut screen, KeyCode::Esc), Outcome::Quit);
    }

    /// The help page opens, scrolls, takes the arrows and closes, and q and ctrl-c leave
    #[test]
    fn the_help_page_takes_the_keys() {
        let now = Instant::now();
        let mut screen = Screen::new("lab", Duration::from_secs(2));
        let press = |screen: &mut Screen, code: KeyCode| screen.handle_key(key(code), now);
        // h moves left now, and ? opens the page
        press(&mut screen, KeyCode::Char('h'));
        assert_eq!(screen.help, None);
        press(&mut screen, KeyCode::Char('?'));
        assert_eq!(screen.help, Some(0));
        // it scrolls, and the arrows scroll it rather than move the selection
        press(&mut screen, KeyCode::PageDown);
        press(&mut screen, KeyCode::Down);
        assert_eq!(screen.help, Some(HELP_PAGE + 1));
        assert_eq!(screen.position(), 0);
        press(&mut screen, KeyCode::Home);
        assert_eq!(screen.help, Some(0));
        // Esc closes it rather than leaving
        assert_eq!(press(&mut screen, KeyCode::Esc), Outcome::Continue);
        assert_eq!(screen.help, None);
        // q leaves even from the page, and so does ctrl-c
        press(&mut screen, KeyCode::F(1));
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Quit);
        let ctrl_c = KeyEvent {
            modifiers: KeyModifiers::CONTROL,
            ..key(KeyCode::Char('c'))
        };
        assert_eq!(screen.handle_key(ctrl_c, now), Outcome::Quit);
    }

    /// A command does what its key does, closes what is over the grid one at a time, and never leaves the view
    #[test]
    fn commands_do_what_their_keys_do() {
        let now = Instant::now();
        let (mut keyed, mut told) = (Screen::new("lab", Duration::from_secs(2)), Screen::new("lab", Duration::from_secs(2)));
        // each key beside its command, over the grid, a filled chart and the help page
        for (code, command) in [
            (KeyCode::Char('4'), Command::Tab(3)),
            (KeyCode::Char('l'), Command::Right),
            (KeyCode::Down, Command::Down),
            (KeyCode::Up, Command::Up),
            (KeyCode::Left, Command::Left),
            (KeyCode::Tab, Command::NextTab),
            (KeyCode::BackTab, Command::PreviousTab),
            (KeyCode::Char(']'), Command::Longer),
            (KeyCode::Char('-'), Command::Shorter),
            (KeyCode::Char('p'), Command::Freeze),
            (KeyCode::Char('?'), Command::Help),
            (KeyCode::PageDown, Command::PageDown),
            (KeyCode::Char('9'), Command::Tab(8)),
            (KeyCode::PageUp, Command::PageUp),
            (KeyCode::End, Command::End),
            (KeyCode::Home, Command::Start),
            (KeyCode::F(1), Command::Help),
        ] {
            assert_eq!(keyed.handle_key(key(code), now), Outcome::Continue);
            told.apply(command, now);
            let state = |screen: &Screen| {
                (screen.tab, screen.selected, screen.window, screen.help, screen.paused_at, screen.fullscreen)
            };
            assert_eq!(state(&keyed), state(&told), "{command:?}");
        }
        // the page is closed before the chart, and with neither there is nothing to close
        told.apply(Command::Fill, now);
        told.apply(Command::Help, now);
        assert!(told.apply(Command::Close, now) && told.help.is_none() && told.fullscreen);
        assert!(told.apply(Command::Close, now) && !told.fullscreen);
        assert!(!told.apply(Command::Close, now));
        // one past the last tab is no tab
        told.apply(Command::Tab(TABS), now);
        assert_eq!(told.tab, 3);
    }

    /// A benchmark adds its tab after the rest, and a quit stops it only when pressed twice
    #[test]
    fn a_benchmark_adds_a_tab_and_asks_before_it_stops() {
        let now = Instant::now();
        let mut screen = Screen::with_bench("lab", Duration::from_secs(2), now);
        let press = |screen: &mut Screen, code: KeyCode| screen.handle_key(key(code), now);
        assert_eq!(screen.tab_count(), TABS + 1);
        // the tab is reached by 0, b, and by cycling past the last group
        press(&mut screen, KeyCode::Char('0'));
        assert!(screen.is_bench());
        assert_eq!(tab_name(screen.tab), "bench");
        press(&mut screen, KeyCode::Tab);
        assert!(screen.is_home());
        press(&mut screen, KeyCode::BackTab);
        assert!(screen.is_bench());
        // nothing on it to select or fill the screen with
        press(&mut screen, KeyCode::Right);
        press(&mut screen, KeyCode::Char(' '));
        press(&mut screen, KeyCode::Char('f'));
        assert!(!screen.fullscreen);
        // q asks, anything else carries on, and q again stops the run without leaving
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Continue);
        assert!(screen.bench.as_ref().unwrap().confirm);
        assert_eq!(press(&mut screen, KeyCode::Char('x')), Outcome::Continue);
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Continue);
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Abort);
        // a stopping run is waited for
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Continue);
        // and a finished one leaves
        screen.bench.as_mut().unwrap().status = Status::Finished("x".into());
        assert_eq!(press(&mut screen, KeyCode::Char('q')), Outcome::Quit);
        // without a benchmark there is no such tab
        let mut plain = Screen::new("lab", Duration::from_secs(2));
        assert_eq!(plain.tab_count(), TABS);
        press(&mut plain, KeyCode::Char('0'));
        assert!(plain.is_home());
    }

    /// A frozen picture keeps its answer and its edge while samples keep arriving underneath
    #[test]
    fn a_frozen_picture_keeps_sampling() {
        let start = Instant::now();
        let mut screen = Screen::new("lab", Duration::from_secs(2));
        screen.observe(Ok(answer(1000)), start);
        // frozen at the second second
        let frozen = start + Duration::from_secs(2);
        screen.handle_key(key(KeyCode::Char('p')), frozen);
        assert_eq!(screen.edge(start + Duration::from_secs(9)), frozen);
        // a later answer is sampled but not shown
        screen.observe(Ok(answer(5000)), start + Duration::from_secs(4));
        assert_eq!(screen.latest.as_ref().map(|model| model.view.version), Some(1000));
        let metric = crate::cluster::stats::metrics::index_of("inserts").unwrap();
        let lines = screen.history.series(metric, WINDOWS[3], start + Duration::from_secs(4));
        assert_eq!(lines[0].1.len(), 2);
        // a failed read says so and keeps the answer on screen
        screen.observe(Err("the leader could not be reached".to_string()), start);
        assert!(screen.error.is_some());
        assert!(screen.latest.is_some());
        // unfrozen, the edge is now again and the next answer is shown
        screen.handle_key(key(KeyCode::Char('p')), start);
        let later = start + Duration::from_secs(9);
        assert_eq!(screen.edge(later), later);
        screen.observe(Ok(answer(7000)), later);
        assert_eq!(screen.latest.as_ref().map(|model| model.view.version), Some(7000));
        assert!(screen.error.is_none());
    }
}
