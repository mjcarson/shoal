//! What a stats tab shows: `shoaladm stats`' own view of the cluster's figures, polled while the tab is shown
//!
//! The screens and what each command does to them are `shoaladm`'s ([`shoaladm::cluster::stats::screen`]), so the two programs
//! cannot draw a figure differently. What is this crate's is when the figures are read, and that the keys are the keymap's.

use ratatui::{
    Frame,
    layout::Rect,
    widgets::Block,
};
use shoaladm::cluster::StatsModel;
use shoaladm::cluster::stats::screen::{Command, KeyText, Screen};
use shoaladm::cluster::stats::view;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;

use crate::figures::STATS_EVERY;
use crate::keymap::{Action, Context, Keymap};
use crate::theme::{Role, Theme};

/// Tells what reads the figures whether they are shown, and that they never will be again once this is dropped
///
/// A watch whose last value is true goes on answering a wait for true after its sender is gone, so without this the figures
/// of a tab closed while it was shown would be read for as long as the UI is up.
#[derive(Debug)]
pub(super) struct Shown(watch::Sender<bool>);

impl Shown {
    /// Something not shown yet, and what its reader waits on
    pub(super) fn new() -> (Self, watch::Receiver<bool>) {
        let (shown, watching) = watch::channel(false);
        (Shown(shown), watching)
    }

    /// Say whether it is on screen
    ///
    /// # Arguments
    ///
    /// * `shown` - Whether it is
    pub(super) fn show(&self, shown: bool) {
        // the reader is woken by a change alone, not by every frame
        self.0.send_if_modified(|was| std::mem::replace(was, shown) != shown);
    }
}

impl Drop for Shown {
    /// Have the figures read no more
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}

/// The cluster's figures over time, as `shoaladm stats` draws them
#[derive(Debug, Clone)]
pub struct StatsView {
    /// The screens, and every sample taken
    screen: Screen,
    /// Whether they are shown, held by every copy of the tab
    shown: Arc<Shown>,
}

impl StatsView {
    /// A view with nothing read yet, and what tells its reader whether it is shown, which it is not until it is drawn
    ///
    /// # Arguments
    ///
    /// * `title` - What the cluster is called
    /// * `keymap` - The keys its foot and its help page name
    pub fn new(title: String, keymap: &Keymap) -> (Self, watch::Receiver<bool>) {
        let (shown, watching) = Shown::new();
        let mut screen = Screen::new(title, STATS_EVERY);
        screen.keys = key_text(keymap);
        (Self { screen, shown: Arc::new(shown) }, watching)
    }

    /// Say whether the view is on screen, since it is read only while it is
    ///
    /// # Arguments
    ///
    /// * `shown` - Whether it is
    pub fn show(&self, shown: bool) {
        self.shown.show(shown);
    }

    /// Take what a read came to
    ///
    /// # Arguments
    ///
    /// * `answer` - The figures, or why there are none
    pub fn observe(&mut self, answer: Result<StatsModel, String>) {
        self.screen.observe(answer, Instant::now());
    }

    /// Do what an action does to the view, returning whether it is one of its own
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn act(&mut self, action: Action) -> bool {
        let Some(command) = command(action) else { return false };
        self.screen.apply(command, Instant::now());
        true
    }

    /// Scroll the help page by as many lines while it is open, or else move the selection by one row of charts
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub fn scroll(&mut self, down: i16) {
        let command = match down {
            0 => return,
            1.. => Command::Down,
            _ => Command::Up,
        };
        let times = if self.screen.help.is_some() { down.unsigned_abs() } else { 1 };
        for _ in 0..times {
            self.screen.apply(command, Instant::now());
        }
    }

    /// Draw the view inside a border
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to draw in
    /// * `border` - What its border is drawn as
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        let block = Block::bordered().title("Stats").border_style(theme.fg(border));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        view::render(frame, inner, &mut self.screen, Instant::now());
        // it is `shoaladm stats`' own, which draws in the terminal's sixteen and knows of no theme
        theme.translate(frame.buffer_mut(), inner);
    }
}

/// What an action does to the view, if it does anything to it
///
/// # Arguments
///
/// * `action` - The action
fn command(action: Action) -> Option<Command> {
    Some(match action {
        Action::NextScreen => Command::NextTab,
        Action::PreviousScreen => Command::PreviousTab,
        Action::ShowScreen1 => Command::Tab(0),
        Action::ShowScreen2 => Command::Tab(1),
        Action::ShowScreen3 => Command::Tab(2),
        Action::ShowScreen4 => Command::Tab(3),
        Action::ShowScreen5 => Command::Tab(4),
        Action::ShowScreen6 => Command::Tab(5),
        Action::ShowScreen7 => Command::Tab(6),
        Action::ShowScreen8 => Command::Tab(7),
        Action::ShowScreen9 => Command::Tab(8),
        Action::MoveLeft => Command::Left,
        Action::MoveRight => Command::Right,
        Action::MoveUp => Command::Up,
        Action::MoveDown => Command::Down,
        Action::PageUp => Command::PageUp,
        Action::PageDown => Command::PageDown,
        Action::GoToStart => Command::Start,
        Action::GoToEnd => Command::End,
        Action::FillScreen => Command::Fill,
        Action::ShorterWindow => Command::Shorter,
        Action::LongerWindow => Command::Longer,
        Action::FreezeStats => Command::Freeze,
        Action::StatsHelp => Command::Help,
        Action::CloseStatsHelp => Command::Close,
        _ => return None,
    })
}

/// The screens by their number, in order
const SCREENS: [Action; 9] = [
    Action::ShowScreen1,
    Action::ShowScreen2,
    Action::ShowScreen3,
    Action::ShowScreen4,
    Action::ShowScreen5,
    Action::ShowScreen6,
    Action::ShowScreen7,
    Action::ShowScreen8,
    Action::ShowScreen9,
];

/// The actions that move over the charts, in the order their keys are named
const MOVES: [Action; 4] = [Action::MoveLeft, Action::MoveUp, Action::MoveDown, Action::MoveRight];

/// The keys the view names, as the user has them bound
///
/// # Arguments
///
/// * `keymap` - The keys bound to each action
fn key_text(keymap: &Keymap) -> KeyText {
    let bound = keymap.bindings(Context::Stats);
    // an arrow is drawn as one, as `shoaladm stats` does
    let drawn = |key: &String| match key.as_str() {
        "left" => "←".to_owned(),
        "up" => "↑".to_owned(),
        "down" => "↓".to_owned(),
        "right" => "→".to_owned(),
        key => key.to_owned(),
    };
    let keys = |action: Action| -> Vec<String> {
        let keys = bound.iter().find(|(bound, _)| *bound == action).map(|(_, keys)| keys.iter().map(drawn).collect());
        keys.unwrap_or_default()
    };
    // the first key of each action, or every one
    let first = |actions: &[Action]| actions.iter().filter_map(|action| keys(*action).into_iter().next()).collect::<Vec<_>>();
    let every = |actions: &[Action]| actions.iter().flat_map(|action| keys(*action)).collect::<Vec<_>>();
    // what has no key is not said to have one
    let said = |parts: Vec<(Vec<String>, &str)>, between: &str| {
        let parts = parts.into_iter().filter(|(keys, _)| !keys.is_empty());
        parts.map(|(keys, what)| format!("{} {what}", keys.join(" "))).collect::<Vec<_>>().join(between)
    };
    let foot = said(
        vec![
            (first(&[Action::NextScreen]), "next screen"),
            (first(&MOVES), "select"),
            (first(&[Action::FillScreen]), "full screen"),
            (first(&[Action::ShorterWindow, Action::LongerWindow]), "window"),
            (first(&[Action::FreezeStats]), "freeze"),
            (first(&[Action::StatsHelp]), "help"),
        ],
        "  ",
    );
    let help_foot = said(
        vec![
            (first(&[Action::MoveUp, Action::MoveDown, Action::PageUp, Action::PageDown]), "scroll"),
            (first(&[Action::CloseStatsHelp]), "closes"),
        ],
        " · ",
    );
    let rows = [
        (every(&[Action::NextScreen, Action::PreviousScreen]), "show the next or the previous screen"),
        (every(&SCREENS), "show a screen by its number; the first is home"),
        (every(&MOVES), "select a chart; with one chart shown, show the previous or next"),
        (every(&[Action::FillScreen]), "show the selected chart on its own, and the grid again"),
        (every(&[Action::ShorterWindow, Action::LongerWindow]), "show a shorter or a longer window: 1m, 5m, 15m, 30m"),
        (every(&[Action::FreezeStats]), "freeze the picture; the figures keep being read underneath"),
        (every(&[Action::StatsHelp]), "open and close this page"),
        (every(&[Action::PageUp, Action::PageDown, Action::GoToStart, Action::GoToEnd]), "scroll this page"),
        (every(&[Action::CloseStatsHelp]), "close this page, or a chart shown on its own"),
    ];
    KeyText {
        foot,
        fill: first(&[Action::FillScreen]).pop().unwrap_or_else(|| "no key".to_owned()),
        help_foot,
        rows: rows
            .into_iter()
            .filter(|(keys, _)| !keys.is_empty())
            .map(|(keys, what)| (keys.join(" "), what.to_owned()))
            .collect(),
    }
}
