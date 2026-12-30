//! The main application state and event handling for shoalctl
//!
//! This module contains the core application struct that manages tabs,
//! handles user input, and coordinates rendering of all components.

use crossterm::event::{
    Event, EventStream, KeyEvent, KeyEventKind, MouseButton, MouseEventKind,
};
use futures::StreamExt;
use kanal::AsyncSender;
use ratatui::backend::Backend;
use ratatui::layout::{Direction, Position, Rect};
use ratatui::{DefaultTerminal, Frame, Terminal};
use ratatui_hypertile::raw::Node;
use ratatui_hypertile::{Hypertile, HypertileAction, PaneId};
use shoal::client::{Errors, ListedObject, Shoal, ShoalResponse};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::queries::parser;
use shoal::traits::QuerySupport;
use shoal_channel::KeptReceiver;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal::unix::{SignalKind, signal};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::AppEvent;
use crate::clipboard::{Clipboard, CopyAs};
use crate::components::{
    CompletionMenu, Cost, DeleteKeys, Drill, ErrorBar, ExportKeys, Folded, FoldedSlot, Found, Grid, HelpOverlay, HistorySearch, Hit, KeyList, ListingState, Menu, NEW_QUERY, Opened, Paging, Palette, PaletteAction, PaletteKeys, Preview, PreviewKeys, PromptKeys, QueryError, Reach, RenamePrompt, RowsAs, RunningKeys, RunningView, SaveKeys, SavePrompt, SavedKeys, SavedList, SessionKeys, SessionList, ScanRead, Sidebar, SidebarKeys, Sourced, Statement, StatsView, StatusBar, Tab, TabContent, TabKind,
    TabQueryBar, TabSelector, TabState, ThemeKeys, ThemeList, UploadKeys, count,
};
use crate::guard::{Access, WriteKind};
use crate::keymap::{Action, Chord, Context, Keymap, Late, Resolved, written};
use crate::editor::{Editor, Stage, Tty};
use crate::figures;
use crate::history::History;
use crate::images::Images;
use crate::link::{self, Following, Link};
use crate::log::LogLines;
use crate::notices::{Finished, Notices, Of, Outcome};
use crate::resume::{self, Claimed, Keeper, KeptTab, Layout, Open, Resume, Sessions};
use crate::running;
use crate::saved::{Files, Kept, Read};
use crate::session::{Pinned, Session, Set};
use crate::settings::{Settings, TabEmoji};
use crate::tasks;
use crate::theme::{self, Choice, Depth, Role, Theme, Themes};
use crate::transfers::{Origin, Transfers};

/// The longest between two clicks that make a double click
const DOUBLE_CLICK: Duration = Duration::from_millis(400);

/// How long is left between two frames of what is running, whose spinner and time are drawn again each, and of the
/// log, whose lines come with no event
const TICK: Duration = Duration::from_millis(100);

/// The share of the width the schema's sidebar has until it is resized
const SIDEBAR_RATIO: f32 = 0.3;

/// The result of a query execution
pub enum QueryResult<S: QuerySupport> {
    /// A response from a query
    Response {
        /// The response
        response: ShoalResponse<S>,
        /// How long it was waited for and how large it was
        cost: Cost,
    },
    /// Query failed with an error
    Error(Errors),
    /// The query's own task panicked, and what it said
    Panicked(String),
}

/// The current mode of the application
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Normal mode for navigation and commands
    Normal,
    /// Insert mode for text input
    Insert,
}

/// Identifies what a hypertile pane is displaying.
///
/// `Content` carries the UUID of the tab whose results are shown in that pane,
/// making it straightforward to add independent per-pane tabs in the future.
///
/// The query bar is deliberately not one of these — it is fixed chrome sized to its query, and
/// hypertile only splits proportionally.
enum PaneKind {
    /// A results/content pane tied to a specific tab
    Content(Uuid),
    /// The schema's sidebar, of which there is one at most
    Sidebar,
}

/// The narrowest and the lowest a pane is split into, its border counted
const SMALLEST_PANE: (u16, u16) = (24, 7);

/// Two tabs whose rows are scrolled together
#[derive(Debug, Clone)]
struct Pairing {
    /// The one whose order both are drawn in and whose window the other goes along with, which is the one with the keys if
    /// either has them
    leader: Uuid,
    /// The other
    follower: Uuid,
    /// Whether what differs between the two is marked
    marks: bool,
    /// Whether more rows of each were to come as they were matched last, none until they are
    matched: Option<(Paging, Paging)>,
}

impl Pairing {
    /// Whether a tab is one of the two
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab
    fn has(&self, tab: Uuid) -> bool {
        self.leader == tab || self.follower == tab
    }
}

/// What is open over whatever is under the query box, which takes every key
#[derive(Debug, Clone)]
enum Over {
    /// A search of the queries run
    History(HistorySearch),
    /// The saved queries
    Saved(SavedList),
    /// The name to save a query under
    Save(SavePrompt),
    /// The name a tab is given
    Rename(RenamePrompt),
    /// The sessions kept
    Sessions(SessionList),
    /// The themes
    Themes(ThemeList),
    /// The actions, the tables, the buckets and the saved queries
    Palette(Palette),
    /// What can be done to a cell, which is over the rows rather than under the query box
    Menu(Menu),
}

/// Say what a write that worked did
///
/// # Arguments
///
/// * `kind` - What the write was
/// * `table` - The table it was to
pub(crate) fn outcome(kind: WriteKind, table: &str) -> String {
    match kind {
        WriteKind::Insert => format!("inserted one row into {table}"),
        WriteKind::Update => format!("updated one row of {table}"),
        WriteKind::Delete => format!("deleted one row of {table}"),
        // no other write is of one row
        WriteKind::Upload | WriteKind::DeleteObject | WriteKind::Operation | WriteKind::Script | WriteKind::Import => {
            format!("the {} was done", kind.name())
        }
    }
}

/// Say why a write did nothing, or as much as is known where it failed
///
/// # Arguments
///
/// * `kind` - What the write was
/// * `table` - The table it was to
/// * `error` - What came back
pub(crate) fn write_failure(kind: WriteKind, table: &str, error: &Errors) -> String {
    let name = kind.name();
    match error {
        // the row was not as its condition expected, which is an answer and not a failure (F68)
        Errors::Refused { reason, .. } => format!("the {name} was refused, {reason:?}: {reason}"),
        // a cluster that takes no condition yet names the wire that would let it
        Errors::Server { code: ErrorCode::WireVersion, msg, .. } => format!("the {name} was refused: {msg}"),
        // a write whose key no row has says so, rather than that a query did not succeed
        Errors::QueryDidNotSucceed { .. } if matches!(kind, WriteKind::Update | WriteKind::Delete) => {
            format!("no row of {table} has this key, so the {name} did nothing")
        }
        // anything else is said as a read's failure is
        _ => format!("{error:?}"),
    }
}

/// Background task that forwards terminal events to the central event channel
async fn terminal_event_forwarder<S: QuerySupport>(event_tx: AsyncSender<AppEvent<S>>) {
    let mut event_stream = EventStream::new();
    while let Some(event_result) = event_stream.next().await {
        match event_result {
            Ok(event) => {
                if event_tx.send(AppEvent::Terminal(event)).await.is_err() {
                    // Channel closed, stop forwarding
                    break;
                }
            }
            Err(_) => {
                // Terminal event error, continue trying
                continue;
            }
        }
    }
}

/// The main application state, generic over the client type
pub struct App<S: QuerySupport + Send + Sync> {
    /// What statements are sent through and how they are read, which a `SET` changes
    session: Session<S>,
    /// The member being connected to for the session to be pinned to, and what it was asked for under
    pinning: Option<(Uuid, String)>,
    /// What is known of the connection it sends through
    link: Link,
    /// The client that is the connection of
    linked: Arc<Shoal<S>>,
    /// What follows it, once something does
    following: Option<Following>,
    /// A channel to send App events over
    app_tx: AsyncSender<AppEvent<S>>,
    /// A channel to receive App events over, whose receive in progress outlives a step that is given up
    app_rx: KeptReceiver<AppEvent<S>>,
    /// The current mode of the application
    pub mode: Mode,
    /// The state for all tabs
    pub tabs: TabState<S>,
    /// The area of the query input for click detection
    query_area: Option<ratatui::layout::Rect>,
    /// Whether the query input box is focused
    pub query_focused: bool,
    /// The tabs component for rendering the tab bar
    tabs_component: TabSelector,
    /// The content component for rendering the tab content area
    content_component: TabContent,
    /// The same for the panes that do not have the keys
    unfocused_component: TabContent,
    /// The status bar component for rendering the mode indicator
    status_bar: StatusBar,
    /// The query input component for entering queries
    query_input: TabQueryBar,
    /// The error box component for showing what was wrong with a query
    error_bar: ErrorBar,
    /// The help overlay component for displaying shortcuts
    help_overlay: HelpOverlay,
    /// The completion menu component for suggesting query text
    completion_menu: CompletionMenu,
    /// The keys bound to each action
    keymap: Keymap,
    /// Whether the session may write
    access: Access,
    /// Whether an import skips the rows it cannot read
    skip_bad_rows: bool,
    /// The lines the log tab shows
    log: LogLines,
    /// The queries run
    history: History,
    /// The files the saved queries are in
    files: Files,
    /// Keeps the tabs this app has open, for them to be resumed
    keeper: Keeper,
    /// The search, list or prompt that is open under the query box, if one is
    over: Option<Over>,
    /// How images are drawn in the terminal
    images: Images,
    /// Where what is copied goes
    clipboard: Clipboard,
    /// The objects being downloaded or deleted, the files being uploaded and the rows being exported, which are no tab's
    pub transfers: Transfers,
    /// What ended in tabs that are not shown, until it fades
    pub notices: Notices,
    /// What takes the answers the terminal still owes out of the keys, if it owes any
    late: Option<Late>,
    /// Where a click went to a cell and when, until another is made or it is too late for one to make it a double click
    clicked: Option<(Position, Instant)>,
    /// The keys pressed so far of a binding that takes more than one
    pending: Vec<Chord>,
    /// The list of every key, over everything else while it is open, which is as it was once it is closed
    key_list: Option<KeyList>,
    /// Whether shoalctl is to exit
    should_quit: bool,
    /// Whether the user has asked it to, and it waits for its uploads to clean up first
    leaving: bool,
    /// Whether a [`AppEvent::Tick`] is on its way, so there is one at a time
    ticking: bool,
    /// BSP tiling layout manager for the content area
    hypertile: Hypertile,
    /// Map from hypertile pane ID to what that pane displays
    panes: HashMap<PaneId, PaneKind>,
    /// The hypertile pane ID for the currently focused content pane
    focused_content_pane: PaneId,
    /// The other content panes, the one focused last at the end
    focused_before: Vec<PaneId>,
    /// The two tabs whose rows are scrolled together, if any are
    pairing: Option<Pairing>,
    /// The schema, as its sidebar lists it
    pub sidebar: Sidebar,
    /// The pane the sidebar is in, while it is shown
    sidebar_pane: Option<PaneId>,
    /// The share of the width the sidebar has, or had when it was last hidden
    sidebar_ratio: f32,
    /// Whether the sidebar has the keys, which the query box then has not
    pub sidebar_focused: bool,
    /// The colours everything is drawn in, a colour changed here being drawn at the next frame
    pub theme: Theme,
    /// The theme that is kept, whichever the list of them is on
    kept_theme: Choice,
    /// The user's own themes, as their files were when they were last read
    themes: Themes,
    /// The theme those colours were last made from, and how many the terminal was taken to have, none where they are to be made anew
    worn: Option<(Choice, Depth)>,
    /// How many colours the terminal has
    depth: Depth,
    /// What the sidebar's border is drawn as while it is focused, which is the results'
    sidebar_border: Role,
    /// Tells what reads the figures the sidebar shows whether it is shown, once it has been
    figures_shown: Option<tokio::sync::watch::Sender<bool>>,
    /// The editor a query is handed to
    editor: Editor,
    /// Gives the terminal up for it, and takes it back
    stage: Box<dyn Stage>,
    /// Whether the active tab's query is to be handed to it once the event that asked is handled
    editing: bool,
    /// What reads the terminal's events, while something does
    input: Option<JoinHandle<()>>,
}

impl<S: QuerySupport + Sync + Send> App<S>
where
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: std::marker::Send,
{
    /// Create a new application instance
    ///
    /// Initializes the app with the default tabs and all components
    /// in their default state. Starts in Normal mode, with the default preset's keys.
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to send queries through
    pub fn new(shoal: Arc<Shoal<S>>) -> Self {
        Self::with_keymap(shoal, Keymap::default())
    }

    /// Create a new application instance with keys of its own, and every other setting its default
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to send queries through
    /// * `keymap` - The keys bound to each action
    pub fn with_keymap(shoal: Arc<Shoal<S>>, keymap: Keymap) -> Self {
        Self::with_settings(
            shoal,
            Settings {
                keymap,
                ..Settings::default()
            },
        )
    }

    /// Create a new application instance with a user's settings
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to send queries through
    /// * `settings` - The user's settings
    pub fn with_settings(shoal: Arc<Shoal<S>>, settings: Settings) -> Self {
        let session = Session::new(shoal, settings.reads);
        Self::with_session(session, settings)
    }

    /// Create a new application instance with a user's settings, on a session that was opened already
    ///
    /// # Arguments
    ///
    /// * `session` - What to send queries through, and how
    /// * `settings` - The user's other settings
    pub fn with_session(session: Session<S>, settings: Settings) -> Self {
        // the log, the history and the session are opened by whoever opens the UI, as these say
        let Settings { keymap, access, theme: kept_theme, log_level: _, history: _, sessions: _, reads: _, node: _, skip_bad_rows, clipboard_limit: _, tab_emoji: TabEmoji(emoji) } = settings;
        // create the channel for app events we need to handle
        let (app_tx, app_rx) = kanal::unbounded_async::<AppEvent<S>>();
        // create the initial tab state so we can grab the first tab's UUID
        let mut tabs = TabState::default();
        if !emoji {
            tabs = tabs.without_emoji();
        }
        let first_tab_id = tabs.tabs[0].id;
        // the query box starts focused, so start it off with the completions for an empty query
        tabs.refresh_completions();
        // initialize hypertile: the default instance starts with a single root pane.
        // Use focused_pane() to get its ID — panes_iter() requires compute_layout() to have run first.
        let hypertile = Hypertile::default();
        let content_pane = hypertile.focused_pane().unwrap();
        // build the pane-kind map
        let mut panes = HashMap::new();
        panes.insert(content_pane, PaneKind::Content(first_tab_id));
        // the results are bordered in the accent where the session can write
        let sidebar_border = access.marked().unwrap_or(Role::Focus);
        let content_component = TabContent::new().bordered(sidebar_border);
        // which is the user's own, where their settings name one
        let themes = Themes::default();
        let theme = themes.worn(&kept_theme, access.accent(), Depth::default());
        // create our app
        let linked = session.client().clone();
        Self {
            link: Link::of(&linked),
            linked,
            following: None,
            session,
            pinning: None,
            app_tx,
            app_rx: KeptReceiver::new(app_rx),
            mode: Mode::Normal,
            tabs,
            query_area: None,
            query_focused: true,
            tabs_component: TabSelector::new(),
            content_component,
            unfocused_component: TabContent::new().bordered(Role::Border),
            key_list: None,
            status_bar: StatusBar::new(access.clone()),
            query_input: TabQueryBar::new(),
            error_bar: ErrorBar::new(),
            help_overlay: HelpOverlay::new(),
            completion_menu: CompletionMenu::new(),
            keymap,
            access,
            skip_bad_rows,
            log: LogLines::default(),
            history: History::default(),
            files: Files::default(),
            keeper: Keeper::default(),
            over: None,
            images: Images::default(),
            clipboard: Clipboard::default(),
            transfers: Transfers::default(),
            notices: Notices::default(),
            leaving: false,
            late: None,
            clicked: None,
            pending: Vec::new(),
            should_quit: false,
            ticking: false,
            hypertile,
            panes,
            focused_content_pane: content_pane,
            focused_before: Vec::new(),
            pairing: None,
            sidebar: Sidebar::of::<S>(),
            sidebar_pane: None,
            sidebar_ratio: SIDEBAR_RATIO,
            sidebar_focused: false,
            theme,
            kept_theme,
            themes,
            worn: None,
            depth: Depth::default(),
            sidebar_border,
            figures_shown: None,
            editor: Editor::default(),
            stage: Box::new(Tty),
            editing: false,
            input: None,
        }
    }

    /// Hand queries to an editor, and the terminal with them
    ///
    /// # Arguments
    ///
    /// * `editor` - The editor
    /// * `stage` - Gives the terminal up for it, and takes it back
    #[must_use]
    pub fn editing_with(mut self, editor: Editor, stage: Box<dyn Stage>) -> Self {
        self.editor = editor;
        self.stage = stage;
        self
    }

    /// Copy to a clipboard, which without this nothing reaches
    ///
    /// # Arguments
    ///
    /// * `clipboard` - The clipboard
    #[must_use]
    pub fn copying_to(mut self, clipboard: Clipboard) -> Self {
        self.clipboard = clipboard;
        self
    }

    /// Show a log in this app's log tab
    ///
    /// # Arguments
    ///
    /// * `log` - The log's lines
    #[must_use]
    pub fn logged(mut self, log: LogLines) -> Self {
        self.log = log;
        self
    }

    /// Keep the queries this app runs with those run before
    ///
    /// # Arguments
    ///
    /// * `history` - The queries run before
    #[must_use]
    pub fn remembering(mut self, history: History) -> Self {
        self.history = history;
        self
    }

    /// Offer the queries saved in some files, and save others there
    ///
    /// # Arguments
    ///
    /// * `files` - The files
    #[must_use]
    pub fn saving(mut self, files: Files) -> Self {
        self.files = files;
        self
    }

    /// Keep the tabs this app has open with the sessions before it, and take up one of those if one is to be resumed
    ///
    /// Nothing that a resumed session has open is run.
    ///
    /// # Arguments
    ///
    /// * `sessions` - The inventory's sessions
    /// * `resume` - What to resume, if anything
    #[must_use]
    pub fn keeping(mut self, sessions: Sessions, resume: Option<Resume>) -> Self
    where
        S: 'static,
    {
        self.keeper = Keeper::new(sessions);
        match resume {
            Some(Resume::One(claimed)) => self.take_up(*claimed),
            Some(Resume::Pick) => self.list_sessions(),
            None => {}
        }
        self
    }

    /// Write what is left of this session to be, and hand back its id if it can be resumed
    pub fn kept(&mut self) -> Option<Uuid> {
        self.keeper.finish()
    }

    /// The queries run, oldest first, and where they are kept
    pub fn history(&self) -> &History {
        &self.history
    }

    /// Tell the history what happened to every tab's queries since it was last told
    fn remember(&mut self) {
        for event in self.tabs.tabs.iter_mut().flat_map(Tab::take_ran) {
            self.history.keep(event);
        }
    }

    /// List every key, those of where a key would be pressed now first
    fn show_keys(&mut self) {
        self.key_list = Some(KeyList::new(self.keymap.everywhere(&self.contexts())));
    }

    /// The list of every key, while it is open
    #[must_use]
    pub fn key_list(&self) -> Option<&KeyList> {
        self.key_list.as_ref()
    }

    /// The keys that matter where the cursor is, each with what it does, and the one that lists every key last
    ///
    /// They are the innermost context's that has any, and one whose key does nothing here is left out.
    #[must_use]
    pub fn hints(&self) -> Vec<(String, &'static str)> {
        // a sequence takes every key until it is settled
        let contexts = if self.pending.is_empty() { self.contexts() } else { vec![Context::Sequence] };
        let bound = self.keymap.continuations(&contexts, &[]);
        let key = |wanted: Action| bound.iter().find(|(action, _)| *action == wanted).and_then(|(_, keys)| keys.first().cloned());
        let hinted = |context: &Context| -> Vec<_> {
            let useful = context.hints().iter().filter(|(action, _)| self.is_useful(*action));
            useful.filter_map(|(action, does)| Some((key(*action)?, *does))).collect()
        };
        let mut hints = contexts.iter().map(hinted).find(|hints| !hints.is_empty()).unwrap_or_default();
        hints.extend(key(Action::ShowKeys).map(|key| (key, "keys")));
        hints
    }

    /// Whether a hinted action would do anything in the active tab, as far as the session and the kind of the tab tell
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    fn is_useful(&self, action: Action) -> bool {
        let tab = self.tabs.get_active();
        match action {
            Action::EditCell => tab.is_some_and(|tab| tab.edits_cell(&self.access)),
            // a cluster tab's line is an operation, and none was kept
            Action::SearchHistory => tab.is_some_and(|tab| tab.kind == TabKind::Query),
            Action::FocusQuery => self.has_query_box(),
            Action::Upload => self.access.marked().is_some(),
            Action::StopRunning => {
                let operations = tab.and_then(|tab| tab.operations.as_ref());
                self.access.marked().is_some() && operations.is_some_and(RunningView::has_target)
            }
            _ => true,
        }
    }

    /// Open the search of the queries run, or go to the next one it found if it is open
    fn search_history(&mut self) {
        if let Some(Over::History(search)) = &mut self.over {
            search.step(1);
            return;
        }
        // a cluster tab's line is an operation, and none was kept
        if self.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Query) {
            self.over = Some(Over::History(HistorySearch::new(&self.history)));
        }
    }

    /// Do what an action does to what is open under the query box, returning whether it was one of its own
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    fn act_on_over(&mut self, action: Action) -> bool {
        match &mut self.over {
            Some(Over::History(search)) => match action {
                Action::CloseSearch => self.over = None,
                // it is put in the box to be read first, and never run from here
                Action::UseQuery => {
                    let found = search.found().map(|ran| (ran.id, ran.query.clone()));
                    if let (Some((id, query)), Some(tab)) = (found, self.tabs.get_active_mut()) {
                        tab.recall(id, query);
                        self.over = None;
                    }
                }
                Action::MoveDown => search.step(1),
                Action::MoveUp => search.step(-1),
                _ => return search.edit(action, &self.history),
            },
            Some(Over::Saved(list)) => match action {
                Action::CloseSaved => self.over = None,
                Action::RunSaved | Action::EditSaved => self.open_saved(action == Action::RunSaved),
                Action::DeleteSaved => self.delete_saved(),
                Action::MoveDown => list.step(1),
                Action::MoveUp => list.step(-1),
                _ => return list.edit(action),
            },
            Some(Over::Save(prompt)) => match action {
                Action::CloseSave => self.over = None,
                Action::KeepQuery => self.keep_query(),
                Action::SwitchWhose => prompt.switch(),
                _ => return prompt.edit(action),
            },
            Some(Over::Rename(prompt)) => match action {
                Action::CloseRename => self.over = None,
                Action::KeepName => self.keep_name(),
                _ => return prompt.edit(action),
            },
            Some(Over::Sessions(list)) => match action {
                Action::CloseSessions => self.over = None,
                Action::ResumeSession => self.resume_session(),
                Action::DeleteSession => self.delete_session(),
                Action::DescribeSession => list.describe(),
                Action::KeepDescription => self.keep_description(),
                Action::LeaveDescription => list.leave_description(),
                Action::MoveDown => list.step(1),
                Action::MoveUp => list.step(-1),
                _ => return list.edit(action),
            },
            Some(Over::Themes(list)) => match action {
                Action::CloseThemes => self.over = None,
                // with none under the cursor there is none to keep
                Action::KeepTheme => {
                    if let Some(found) = list.found() {
                        self.kept_theme = found;
                        self.over = None;
                        // what is wrong with it is said for as long as it is drawn in
                        self.tell_theme();
                    }
                }
                Action::MoveDown => list.step(1),
                Action::MoveUp => list.step(-1),
                _ => return list.edit(action),
            },
            Some(Over::Palette(palette)) => match action {
                Action::ClosePalette => self.over = None,
                Action::ChooseFound => self.choose_found(),
                Action::MoveDown => palette.step(1),
                Action::MoveUp => palette.step(-1),
                _ => return palette.edit(action),
            },
            Some(Over::Menu(menu)) => match action {
                Action::CloseMenu => self.over = None,
                Action::ChooseItem => {
                    let chosen = menu.chosen();
                    self.choose_item(chosen);
                }
                Action::MoveDown => menu.step(1),
                Action::MoveUp => menu.step(-1),
                _ => return false,
            },
            None => return false,
        }
        true
    }

    /// Read or change the files of the saved queries on a thread that may wait for the disk, and post what came of it
    ///
    /// # Arguments
    ///
    /// * `work` - What to do with the files
    /// * `event` - The event what came of it is posted as, or why the work was lost
    fn on_files<T, W, E>(&self, work: W, event: E)
    where
        T: Send + 'static,
        W: FnOnce(&Files) -> T + Send + 'static,
        E: FnOnce(Result<T, String>) -> AppEvent<S> + Clone + Send + 'static,
    {
        self.on_disk(self.files.clone(), work, event);
    }

    /// Read or change some files on a thread that may wait for the disk, and post what came of it
    ///
    /// # Arguments
    ///
    /// * `files` - The files
    /// * `work` - What to do with them
    /// * `event` - The event what came of it is posted as, or why the work was lost
    fn on_disk<F, T, W, E>(&self, files: F, work: W, event: E)
    where
        F: Send + 'static,
        T: Send + 'static,
        W: FnOnce(&F) -> T + Send + 'static,
        E: FnOnce(Result<T, String>) -> AppEvent<S> + Clone + Send + 'static,
    {
        let app_tx = self.app_tx.clone();
        let lost = (event.clone(), app_tx.clone());
        let done = async move {
            let came = tokio::task::spawn_blocking(move || work(&files)).await;
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(event(came.map_err(|error| error.to_string()))).await;
        };
        tasks::spawn(done, move |said| async move {
            let (event, app_tx) = lost;
            let _ = app_tx.send(event(Err(said))).await;
        });
    }

    /// Draw in the theme under the cursor of the list of them, or in the one that is kept while that is not open
    ///
    /// It is asked as each frame begins, so the list may be closed in any way and leaves nothing to put back.
    fn wear(&mut self) {
        let shown = match &self.over {
            Some(Over::Themes(list)) => list.found(),
            _ => None,
        };
        let wanted = (shown.unwrap_or_else(|| self.kept_theme.clone()), self.depth);
        if self.worn.as_ref() != Some(&wanted) {
            self.theme = self.themes.worn(&wanted.0, self.access.accent(), wanted.1);
            self.worn = Some(wanted);
        }
    }

    /// Have the user's own themes read again whenever a file of theirs changes, for as long as the UI is up
    pub fn follow_themes(&mut self) {
        // with nowhere to look there is nothing to follow
        if !self.themes.looked_for() {
            return;
        }
        // one that panicked reads no more, which is said
        let lost = self.app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost.send(AppEvent::Themes { read: Err(said) }).await;
        };
        tasks::spawn(theme::watch(self.themes.clone(), self.app_tx.clone()), panicked);
    }

    /// Take up the user's own themes as they were read again, and say what is wrong with the one that is kept
    ///
    /// # Arguments
    ///
    /// * `read` - What was read, or why they are read no more
    fn handle_themes(&mut self, read: Result<Themes, String>) {
        let read = match read {
            Ok(read) => read,
            Err(why) => {
                let finished = Finished::new(Outcome::Failed, "the theme files are read no more", &why);
                return self.notices.raise(Of::Theme, "Themes".to_owned(), finished, Instant::now());
            }
        };
        let changed = self.themes.succeed(read, &self.kept_theme);
        // whichever is drawn may be the one that changed
        self.worn = None;
        if let Some(Over::Themes(list)) = &mut self.over {
            list.renew(&self.themes);
        }
        // another's file says nothing of this one, whose notice may have been put away
        if changed {
            self.tell_theme();
        }
    }

    /// Say what is wrong with the file of the theme that is kept, or put away what was said once nothing is
    fn tell_theme(&mut self) {
        let own = self.themes.own(&self.kept_theme);
        let mistakes = own.map(|own| own.mistakes()).unwrap_or_default();
        let Some(first) = mistakes.first() else { return self.notices.drop_of(Of::Theme) };
        let name = self.kept_theme.name();
        // the log has them all, however short the notice is
        for mistake in mistakes {
            tracing::warn!(theme = name, mistake = mistake.as_str(), "a theme's file has a mistake");
        }
        let finished = match mistakes.len() {
            // a file that is gone has none, and what is drawn is as it was
            _ if own.is_some_and(|own| own.gone()) => Finished::new(Outcome::Failed, "its file is gone", "it is drawn as it was last"),
            1 => Finished::new(Outcome::Failed, "its file has a mistake", first),
            some => Finished::new(Outcome::Failed, &format!("its file has {some} mistakes"), first),
        };
        self.notices.raise(Of::Theme, format!("Theme {name}"), finished, Instant::now());
    }

    /// List the themes, the one that is kept under the cursor
    fn list_themes(&mut self) {
        self.over = Some(Over::Themes(ThemeList::new(&self.kept_theme, &self.themes)));
    }

    /// List the sessions kept, reading them again, so that those of other shoalctls are there
    fn list_sessions(&mut self) {
        let sent = Uuid::new_v4();
        self.over = Some(Over::Sessions(SessionList::new(self.keeper.id(), sent)));
        self.on_disk(self.keeper.sessions().clone(), Sessions::read, move |read| AppEvent::SessionsRead { sent, read });
    }

    /// Have the session under the list's cursor claimed, to be taken up once it is
    fn resume_session(&mut self) {
        let Some(Over::Sessions(list)) = &self.over else { return };
        let Some(id) = list.found().map(|listed| listed.session.id) else { return };
        // this one is what is open already
        if id == self.keeper.id() {
            self.over = None;
            return;
        }
        let claim = move |sessions: &Sessions| sessions.claim(id);
        self.on_disk(self.keeper.sessions().clone(), claim, |claimed| AppEvent::SessionClaimed { claimed: claimed.and_then(|it| it) });
    }

    /// Delete the session under the list's cursor once it was asked for twice, then read them again
    fn delete_session(&mut self) {
        let Some(Over::Sessions(list)) = &mut self.over else { return };
        let sent = Uuid::new_v4();
        let Some(id) = list.delete(sent) else { return };
        self.change_sessions(sent, move |sessions| sessions.remove(id));
    }

    /// Keep what was typed of what the session under the list's cursor is for, then read them again
    fn keep_description(&mut self) {
        let Some(Over::Sessions(list)) = &mut self.over else { return };
        let sent = Uuid::new_v4();
        let Some((id, description)) = list.enter_description(sent) else { return };
        // this session's file is written by its keeper alone
        if id == self.keeper.id() {
            self.keeper.describe(description);
            self.list_sessions();
            return;
        }
        self.change_sessions(sent, move |sessions| sessions.describe(id, description));
    }

    /// Change a session that is not this one, then read them all again for their list
    ///
    /// # Arguments
    ///
    /// * `sent` - What they are asked for under
    /// * `change` - What to do
    fn change_sessions(&self, sent: Uuid, change: impl FnOnce(&Sessions) -> Result<(), String> + Send + 'static) {
        let work = move |sessions: &Sessions| {
            let changed = change(sessions);
            let mut read = sessions.read();
            // why it is as it was is said with why anything else is not
            read.problems.extend(changed.err());
            read
        };
        self.on_disk(self.keeper.sessions().clone(), work, move |read| AppEvent::SessionsRead { sent, read });
    }

    /// Show the sessions that were read, if their list is still open
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `read` - What was read, or why nothing was
    fn handle_sessions_read(&mut self, sent: Uuid, read: Result<resume::Read, String>) {
        let read = read.unwrap_or_else(|why| resume::Read { sessions: Vec::new(), problems: vec![why] });
        if let Some(Over::Sessions(list)) = &mut self.over {
            list.settle(sent, read);
        }
    }

    /// Take up the session that was claimed, if the list it was chosen in is still open
    ///
    /// # Arguments
    ///
    /// * `claimed` - The session, or why it could not be claimed
    fn handle_claimed(&mut self, claimed: Result<Claimed, String>)
    where
        S: 'static,
    {
        // one that is no longer wanted is let go of as it is dropped
        let Some(Over::Sessions(list)) = &mut self.over else { return };
        match claimed {
            Ok(claimed) => {
                self.over = None;
                self.take_up(claimed);
            }
            Err(why) => list.refuse(why),
        }
    }

    /// Open what a session had open, running none of it
    ///
    /// Where nothing was done here yet this goes on as that session. Otherwise its tabs are added to those open, whose panes, rows
    /// and running queries stay as they are, and this stays the session it is.
    ///
    /// # Arguments
    ///
    /// * `claimed` - The session
    fn take_up(&mut self, claimed: Claimed)
    where
        S: 'static,
    {
        let fresh = !self.keeper.begun() && self.focused_before.is_empty() && self.tabs.tabs.iter().all(Tab::untouched);
        let open = match fresh {
            true => self.keeper.take_up(claimed),
            false => claimed.session.open,
        };
        if fresh {
            self.tabs.tabs.clear();
        }
        let mut opened = Vec::with_capacity(open.tabs.len());
        for (at, kept) in open.tabs.iter().enumerate() {
            // the emoji of those after it, which none before them may be given
            let coming: Vec<char> = open.tabs[at + 1..].iter().filter_map(|later| later.emoji).collect();
            // an empty one is only worth its place in the panes
            let empty = kept.kind == TabKind::Query && kept.query.trim().is_empty();
            opened.push((fresh || !empty).then(|| self.open_kept(kept, &coming)));
        }
        // a file somebody edited may hold no tab at all
        if self.tabs.tabs.is_empty() {
            self.tabs.add_tab();
        }
        let active = opened.get(open.active).copied().flatten().or_else(|| opened.iter().copied().flatten().last());
        if let Some(at) = self.tabs.tabs.iter().position(|tab| Some(tab.id) == active) {
            self.tabs.set_active(at);
        }
        if fresh {
            self.lay_out_kept(&open, &opened);
        }
        self.sync_focused_pane_tab();
        // the keys go where the query that was open is, whose next Enter runs it
        self.blur_query();
        self.focus_query();
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.completion.close();
        }
    }

    /// Open one tab of a session, and hand back which it is
    ///
    /// # Arguments
    ///
    /// * `kept` - What was kept of it
    /// * `coming` - The emoji of the tabs to be opened after it
    fn open_kept(&mut self, kept: &KeptTab, coming: &[char]) -> Uuid
    where
        S: 'static,
    {
        match kept.kind {
            TabKind::Query => self.tabs.add_tab(),
            TabKind::Cluster => self.tabs.add_cluster_tab(self.session.routed(), &self.app_tx),
            // there is one of each of these at most, which is gone to where it is open already
            TabKind::Log => self.tabs.show_log(&self.log),
            TabKind::Stats => self.open_stats(),
            TabKind::Running => self.open_running(),
        }
        self.tabs.resume(kept, coming);
        self.tabs.tabs[self.tabs.active].id
    }

    /// Lay the panes out as a session had them, or leave one where its layout does not fit its tabs
    ///
    /// # Arguments
    ///
    /// * `open` - What the session had open
    /// * `opened` - Each of its tabs
    fn lay_out_kept(&mut self, open: &Open, opened: &[Option<Uuid>]) {
        // the sidebar goes back around them
        let shown = self.sidebar_pane.is_some();
        self.hide_sidebar();
        self.panes.clear();
        if open.layout.fits(opened.len(), open.active) {
            let mut panes = Vec::new();
            let root = self.panes_of(&open.layout, opened, &mut panes);
            // the active tab's pane has the keys, and the others are gone back to in their order
            let (focused, others): (Vec<_>, Vec<_>) = panes.into_iter().partition(|(tab, _)| *tab == open.active);
            if let [(_, pane)] = focused[..] {
                self.focused_content_pane = pane;
                self.focused_before = others.into_iter().map(|(_, pane)| pane).rev().collect();
                self.lay_out(root);
            }
        }
        if let Some(ratio) = open.sidebar.filter(|ratio| *ratio > 0.0 && *ratio < 1.0) {
            self.sidebar_ratio = ratio;
        }
        if shown || open.sidebar.is_some() {
            self.show_sidebar();
        }
    }

    /// Make the panes of a layout, each showing its tab
    ///
    /// # Arguments
    ///
    /// * `layout` - The layout
    /// * `opened` - The tabs
    /// * `made` - Where each pane made goes, with the place of its tab
    fn panes_of(&mut self, layout: &Layout, opened: &[Option<Uuid>], made: &mut Vec<(usize, PaneId)>) -> Node {
        match layout {
            Layout::Pane(tab) => {
                let pane = self.hypertile.state_mut().allocate_pane_id();
                if let Some(id) = opened[*tab] {
                    self.panes.insert(pane, PaneKind::Content(id));
                }
                made.push((*tab, pane));
                Node::Pane(pane)
            }
            Layout::Split { beside, ratio, first, second } => Node::Split {
                direction: if *beside { Direction::Horizontal } else { Direction::Vertical },
                ratio: *ratio,
                first: Box::new(self.panes_of(first, opened, made)),
                second: Box::new(self.panes_of(second, opened, made)),
            },
        }
    }

    /// How some panes are laid out, by the places of their tabs, or none where they show none
    ///
    /// # Arguments
    ///
    /// * `node` - The panes
    fn layout_of(&self, node: &Node) -> Option<Layout> {
        match node {
            Node::Pane(pane) => {
                let shown = self.tab_in(*pane)?;
                self.tabs.tabs.iter().position(|tab| tab.id == shown).map(Layout::Pane)
            }
            Node::Split { direction, ratio, first, second } => match (self.layout_of(first), self.layout_of(second)) {
                (Some(first), Some(second)) => Some(Layout::Split {
                    beside: *direction == Direction::Horizontal,
                    ratio: *ratio,
                    first: Box::new(first),
                    second: Box::new(second),
                }),
                // the sidebar shows no tab, so what it is beside has the whole
                (one, other) => one.or(other),
            },
        }
    }

    /// Keep what is open now, if it is not what was kept last
    fn keep_session(&mut self) {
        let Some(active) = self.tabs.get_active() else { return };
        // a session is called by the query that was open last, which an empty box or a tab with none leaves as it was
        let typed = |tab: &Tab<S>| Some(tab.query.trim()).filter(|query| !query.is_empty()).map(str::to_owned);
        let name = typed(active).or_else(|| self.keeper.name().map(str::to_owned)).or_else(|| self.tabs.tabs.iter().find_map(typed));
        // nothing was typed anywhere yet
        let Some(name) = name else { return };
        let root = self.hypertile.root();
        let sidebar = match root {
            Node::Split { ratio, .. } if self.sidebar_pane.is_some() => Some(*ratio),
            _ => None,
        };
        let open = Open {
            name,
            tabs: self.tabs.tabs.iter().map(Tab::kept).collect(),
            active: self.tabs.active,
            layout: self.layout_of(root).unwrap_or(Layout::Pane(self.tabs.active)),
            sidebar,
        };
        self.keeper.keep(open);
    }

    /// List the saved queries, reading them again, so that what a team changed since is there
    fn list_saved(&mut self) {
        let sent = Uuid::new_v4();
        self.over = Some(Over::Saved(SavedList::new(sent)));
        self.on_files(Files::read, move |read| AppEvent::SavedRead { sent, read });
    }

    /// Open the saved query under the list's cursor in a tab, and run it if it is to be and can be
    ///
    /// # Arguments
    ///
    /// * `runs` - Whether to run it, rather than leave it in the query box
    fn open_saved(&mut self, runs: bool) {
        let Some(Over::Saved(list)) = &self.over else { return };
        // one that is broken is only put in the box to be mended, and the list says why it is not run
        let Some((saved, broken)) = list.found() else { return };
        if runs && broken.is_some() {
            return;
        }
        let opened = Opened { label: saved.name.clone(), given: true, query: saved.query.clone(), cursor: saved.query.len(), runs };
        self.open_found(opened);
    }

    /// Open a statement found in what is open under the query box, which is closed
    ///
    /// # Arguments
    ///
    /// * `opened` - The statement
    fn open_found(&mut self, opened: Opened) {
        self.over = None;
        self.open_statement(opened);
        // nothing is offered over a whole query, so the next Enter is the query's
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.completion.close();
        }
    }

    /// The palette, while it is open
    #[must_use]
    pub fn palette(&self) -> Option<&Palette> {
        match &self.over {
            Some(Over::Palette(palette)) => Some(palette),
            _ => None,
        }
    }

    /// Open the palette over every action, table and bucket, and have the saved queries read for it
    fn open_palette(&mut self) {
        // where a key would be pressed now, then outside whatever takes them, then in the query box
        let here = self.contexts();
        let boxed = self.query_focused && !self.sidebar_focused;
        let leaves = boxed || self.sidebar_focused || here.contains(&Context::Insert);
        let outside = if leaves { self.contexts_at(false, false, Mode::Normal) } else { Vec::new() };
        // going to the box closes a cell or a path half typed, so it is not gone to from one
        let free = self.sidebar_focused || here.contains(&Context::Insert) || here.contains(&Context::Normal);
        let inside = if free && self.has_query_box() { self.contexts_at(true, false, self.mode) } else { Vec::new() };
        let reaches = [(Reach::Here, here), (Reach::Outside, outside), (Reach::QueryBox, inside)]
            .map(|(reach, contexts)| (reach, self.keymap.continuations(&contexts, &[]), contexts));
        let actions = Action::ALL.iter().map(|action| {
            let homes = self.keymap.homes(*action);
            // the nearest of them that the action is of, the context there that it is of, and the keys that reach it
            let reached = reaches.iter().find_map(|(reach, bound, contexts)| {
                let context = contexts.iter().find(|context| homes.contains(context))?;
                let keys = bound.iter().find(|(bound, _)| bound == action).map(|(_, keys)| keys.clone());
                Some((*reach, *context, keys))
            });
            let reach = reached.as_ref().map(|(reach, ..)| *reach);
            // one done nowhere from here, or whose keys another's take where it is, is told by the first keys it has anywhere
            let (context, keys, pressed) = match reached {
                Some((reach, context, Some(keys))) => (Some(context), keys, reach == Reach::Here),
                _ => {
                    let keys = |context: &Context| {
                        let bound = self.keymap.bindings(*context).into_iter().find(|(bound, _)| bound == action);
                        bound.map(|(_, keys)| (Some(*context), keys, false))
                    };
                    homes.iter().find_map(keys).unwrap_or_default()
                }
            };
            PaletteAction { action: *action, reach, elsewhere: context.filter(|_| !pressed), homes, keys }
        });
        let sent = Uuid::new_v4();
        let palette = Palette::new(sent, actions.collect(), self.sidebar.openings());
        self.over = Some(Over::Palette(palette));
        self.on_files(Files::read, move |read| AppEvent::SavedRead { sent, read });
    }

    /// Do the action, or open the table, the bucket or the saved query, that is under the palette's cursor
    fn choose_found(&mut self) {
        // one that cannot be done from here, or is broken, leaves the palette open to say so
        let Some(found) = self.palette().and_then(Palette::found) else { return };
        let (action, reach) = match found {
            Found::Open(opened) => return self.open_found(opened),
            Found::Action(action, reach) => (action, reach),
        };
        self.over = None;
        // it is done as its key would do it, so the keys go to where that is first
        match reach {
            Reach::Here => {}
            Reach::Outside => {
                self.blur_query();
                self.sidebar_focused = false;
                self.mode = Mode::Normal;
            }
            Reach::QueryBox => self.focus_query(),
        }
        self.perform(action);
    }

    /// Delete the saved query under the list's cursor once it was asked for twice, then read them again
    fn delete_saved(&mut self) {
        let Some(Over::Saved(list)) = &mut self.over else { return };
        let sent = Uuid::new_v4();
        let Some(saved) = list.delete(sent) else { return };
        let work = move |files: &Files| {
            let removed = files.remove(&saved);
            let mut read = files.read();
            // why it is still there is said with why anything else is not
            read.problems.extend(removed.err());
            read
        };
        self.on_files(work, move |read| AppEvent::SavedRead { sent, read });
    }

    /// Ask for a name for the active tab
    fn rename_tab(&mut self) {
        if let Some(tab) = self.tabs.get_active() {
            self.over = Some(Over::Rename(RenamePrompt::new(tab.id, &tab.name)));
        }
    }

    /// Give the tab that is being renamed the name typed, or the one it has by itself where none is
    fn keep_name(&mut self) {
        let Some(Over::Rename(prompt)) = &self.over else { return };
        let (id, name) = prompt.typed();
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == id) {
            tab.name.give(name);
        }
        self.over = None;
    }

    /// Ask for a name to save what the query box holds under, if it is a query the schema can be asked
    fn ask_name(&mut self) {
        // a cluster tab's line is an operation
        let Some(tab) = self.tabs.get_active_mut().filter(|tab| tab.kind == TabKind::Query) else { return };
        let query = tab.query.trim().to_owned();
        if query.is_empty() {
            return;
        }
        match Statement::<S>::parse(&tab.query) {
            Ok(_) => self.over = Some(Over::Save(SavePrompt::new(query))),
            // one that would be listed as broken is mended first
            Err(error) => {
                tab.error = Some(QueryError::parse(&error));
                tab.completion.close();
            }
        }
    }

    /// Save the query that is being given a name, under the one typed
    fn keep_query(&mut self) {
        let Some(Over::Save(prompt)) = &mut self.over else { return };
        let sent = Uuid::new_v4();
        let Some((saved, over)) = prompt.enter(sent) else { return };
        let work = move |files: &Files| files.save(&saved, over.as_deref());
        self.on_files(work, move |outcome| AppEvent::SavedWritten { sent, outcome: outcome.and_then(|outcome| outcome) });
    }

    /// Show the saved queries that were read, if their list or the palette they were read for is still open
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `read` - What was read, or why nothing was
    fn handle_saved_read(&mut self, sent: Uuid, read: Result<Read, String>) {
        let read = read.unwrap_or_else(|why| Read { queries: Vec::new(), problems: vec![why] });
        match &mut self.over {
            Some(Over::Saved(list)) => list.settle::<S>(sent, read),
            Some(Over::Palette(palette)) => palette.settle::<S>(sent, read),
            _ => {}
        }
    }

    /// Say what came of saving a query, if its prompt is still open
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was saved under
    /// * `outcome` - What came of it
    fn handle_saved_written(&mut self, sent: Uuid, outcome: Result<Kept, String>) {
        if let Some(Over::Save(prompt)) = &mut self.over {
            prompt.settle(sent, outcome);
        }
    }

    /// Put a prompt away that is only left to say its query was saved, since something else is being done
    fn put_saved_away(&mut self) {
        if matches!(&self.over, Some(Over::Save(prompt)) if prompt.saved()) {
            self.over = None;
        }
    }

    /// Move between the query's lines, or step through the queries run from the first or the last of them, or through the
    /// menu where there is none to step to
    ///
    /// # Arguments
    ///
    /// * `older` - Whether to go to the query run before
    fn step_history(&mut self, older: bool) {
        let Some(tab) = self.tabs.get_active_mut() else { return };
        if tab.move_line(older) {
            return;
        }
        if !tab.step_history(&self.history, older) && tab.completion.is_open() {
            tab.edit(if older { Action::PreviousCompletion } else { Action::NextCompletion });
        }
    }

    /// Draw in the colours the terminal has, rather than in any
    ///
    /// # Arguments
    ///
    /// * `depth` - How many those are
    #[must_use]
    pub fn at_depth(mut self, depth: Depth) -> Self {
        self.depth = depth;
        self
    }

    /// Draw in the user's own themes too, and say what is wrong with the file of the one that is chosen
    ///
    /// # Arguments
    ///
    /// * `themes` - Those themes
    #[must_use]
    pub fn wearing(mut self, themes: Themes) -> Self {
        self.themes = themes;
        self.worn = None;
        self.tell_theme();
        self
    }

    /// Draw images as the terminal this app is in can, rather than in half blocks
    ///
    /// # Arguments
    ///
    /// * `images` - How images are drawn
    #[must_use]
    pub fn drawing(mut self, images: Images) -> Self {
        self.late = images.late();
        self.images = images;
        self
    }

    /// Show the tab that is now active: in the focused pane, or by going to the pane that shows it already
    ///
    /// Call this after any operation that changes which tab is active, so that a tab is in one pane at most.
    fn sync_focused_pane_tab(&mut self) {
        let Some(tab_id) = self.tabs.get_active().map(|tab| tab.id) else { return };
        match self.pane_of(tab_id) {
            Some(pane) if pane != self.focused_content_pane => self.go_to_pane(pane),
            _ => {
                self.panes.insert(self.focused_content_pane, PaneKind::Content(tab_id));
            }
        }
        self.note_panes();
    }

    /// The pane that shows a tab, if one does
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    fn pane_of(&self, tab_id: Uuid) -> Option<PaneId> {
        self.panes.iter().find(|(_, kind)| matches!(kind, PaneKind::Content(shown) if *shown == tab_id)).map(|(pane, _)| *pane)
    }

    /// The tab a pane shows, if it shows one
    ///
    /// # Arguments
    ///
    /// * `pane` - The pane
    fn tab_in(&self, pane: PaneId) -> Option<Uuid> {
        match self.panes.get(&pane) {
            Some(PaneKind::Content(tab_id)) => Some(*tab_id),
            _ => None,
        }
    }

    /// Tell the tabs which of them the other panes show
    fn note_panes(&mut self) {
        self.tabs.elsewhere = self.focused_before.iter().filter_map(|pane| self.tab_in(*pane)).collect();
    }

    /// Give a pane the keys, and make the tab it shows the active one
    ///
    /// # Arguments
    ///
    /// * `pane` - A content pane
    fn go_to_pane(&mut self, pane: PaneId) {
        self.focused_before.retain(|before| *before != pane);
        // a pane that was closed is not one to go back to
        if pane != self.focused_content_pane && self.panes.contains_key(&self.focused_content_pane) {
            self.focused_before.push(self.focused_content_pane);
        }
        self.focused_content_pane = pane;
        let focused = self.hypertile.focus_pane(pane);
        debug_assert!(focused.is_ok(), "a pane that is laid out could not be focused");
        // the query box over the panes is the active tab's
        let shown = self.tab_in(pane);
        if let Some(at) = self.tabs.tabs.iter().position(|tab| Some(tab.id) == shown) {
            self.tabs.set_active(at);
        }
        self.note_panes();
    }

    /// Go to a pane, unless a cell half typed in this one cannot be staged, which keeps the keys
    ///
    /// Returns whether that pane has them.
    ///
    /// # Arguments
    ///
    /// * `pane` - A content pane
    fn focus_pane(&mut self, pane: PaneId) -> bool {
        if pane == self.focused_content_pane {
            return true;
        }
        if !self.leave_cell() {
            return false;
        }
        self.go_to_pane(pane);
        true
    }

    /// Stage a cell half typed in the active tab's rows, returning whether the tab can be left, none being typed any more
    fn leave_cell(&mut self) -> bool {
        let Some(grid) = self.tabs.get_active_mut().and_then(|tab| tab.grid.as_mut()) else { return true };
        if grid.editor.is_some() {
            grid.stage();
        }
        grid.editor.is_none()
    }

    /// What a tab is called where it is named away from the tab bar: its place there and its name, which others may have too
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    fn name_of(&self, tab_id: Uuid) -> Option<String> {
        let at = self.tabs.tabs.iter().position(|tab| tab.id == tab_id)?;
        Some(format!("{} · {}", at + 1, self.tabs.tabs[at].name.shown()))
    }

    /// The active tab, as a transfer started from it names it
    fn origin(&self) -> Origin {
        let tab = self.tabs.get_active().map(|tab| tab.id).unwrap_or_default();
        Origin { tab, name: self.name_of(tab).unwrap_or_default() }
    }

    /// Raise a notice of whatever ended in each tab, and mark that tab
    ///
    /// Those of the tabs that a pane shows are put away before anything is drawn, by [`App::settle_notices`] alone.
    fn raise_notices(&mut self) {
        let now = Instant::now();
        for at in 0..self.tabs.tabs.len() {
            let tab = &mut self.tabs.tabs[at];
            let (id, finished) = (tab.id, tab.take_finished());
            // of several that ended at once the last is said, as it would take the place of the others
            let Some(last) = finished.into_iter().next_back() else { continue };
            self.tabs.tabs[at].unseen = Some((last.outcome, now));
            let name = self.name_of(id).unwrap_or_default();
            self.notices.raise(id, name, last, now);
        }
    }

    /// Put away the notices whose time is over, and the notice and the mark of every tab a pane shows
    ///
    /// Each frame begins with this, so what ends in a tab that is shown is never said a second time, and going to a tab in
    /// any way puts away what was said of it.
    fn settle_notices(&mut self) {
        self.notices.expire(Instant::now());
        let shown: Vec<Uuid> = self.panes.keys().filter_map(|pane| self.tab_in(*pane)).collect();
        for tab in self.tabs.tabs.iter_mut().filter(|tab| shown.contains(&tab.id)) {
            tab.unseen = None;
            self.notices.drop_of(tab.id);
        }
    }

    /// Note the end of a transfer, and have it said by the tab it was started from, or by a notice alone if that was closed
    ///
    /// # Arguments
    ///
    /// * `id` - The transfer
    /// * `outcome` - Why it could not go on, if it could not
    fn settle_transfer(&mut self, id: Uuid, outcome: Result<(), String>) {
        let Some((from, finished)) = self.transfers.settle(id, outcome) else { return };
        match self.tabs.tabs.iter_mut().find(|tab| tab.id == from.tab) {
            Some(tab) => {
                let Finished { outcome, what, how } = finished;
                tab.finish(outcome, &what, &how);
            }
            None => self.notices.raise(from.tab, format!("{} (closed)", from.name), finished, Instant::now()),
        }
    }

    /// Go to the tab a notice is of, or to the list of the themes for a theme's, or to the one where work ended last if none is up, and put the notice away
    ///
    /// # Arguments
    ///
    /// * `clicked` - What the notice that was clicked is of, none for the newest
    fn open_notice(&mut self, clicked: Option<Of>) {
        // a mark outlives its notice
        let marked = self.tabs.tabs.iter().filter_map(|tab| Some((tab.unseen?.1, tab.id))).max().map(|(_, id)| id);
        let Some(of) = clicked.or_else(|| self.notices.newest()).or(marked.map(Of::Tab)) else {
            return self.refuse("nothing ended in a tab that is not shown".to_owned());
        };
        // a cell half typed that cannot be staged keeps the keys, and the notice stays up
        if !self.leave_cell() {
            return;
        }
        self.notices.drop_of(of);
        // the list has every mistake, the one in use under its cursor
        let Of::Tab(id) = of else {
            return self.list_themes();
        };
        // the tab a transfer was started from may be closed, which leaves nothing to go to
        let Some(at) = self.tabs.tabs.iter().position(|tab| tab.id == id) else { return };
        self.sidebar_focused = false;
        self.blur_query();
        self.tabs.set_active(at);
        self.sync_focused_pane_tab();
    }

    /// The content pane drawn at a place on the screen, if one is
    ///
    /// # Arguments
    ///
    /// * `at` - The place
    fn pane_at(&self, at: Position) -> Option<PaneId> {
        let mut shown = self.panes.keys().copied().filter(|pane| Some(*pane) != self.sidebar_pane);
        shown.find(|pane| self.hypertile.pane_rect(*pane).is_some_and(|area| area.contains(at)))
    }

    /// Go some panes on in the order they are laid out in, around from the last to the first
    ///
    /// # Arguments
    ///
    /// * `back` - Whether to go the other way
    fn step_pane(&mut self, back: bool) {
        /// List the panes of a layout from its first to its last
        fn list(node: &Node, panes: &mut Vec<PaneId>) {
            match node {
                Node::Pane(pane) => panes.push(*pane),
                Node::Split { first, second, .. } => {
                    list(first, panes);
                    list(second, panes);
                }
            }
        }
        let mut panes = Vec::new();
        list(self.hypertile.root(), &mut panes);
        panes.retain(|pane| Some(*pane) != self.sidebar_pane);
        let Some(at) = panes.iter().position(|pane| *pane == self.focused_content_pane) else { return };
        let on = if back { panes.len() - 1 } else { 1 };
        self.focus_pane(panes[(at + on) % panes.len()]);
    }

    /// Say something under the active tab's rows, or under its query where it has none
    ///
    /// # Arguments
    ///
    /// * `why` - What to say
    fn refuse(&mut self, why: String) {
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.tell(why);
        }
    }

    /// Split the focused pane, the new half showing a copy of its rows as they are now, or an empty tab where it has none
    ///
    /// The keys stay where they are, so that what is run next is beside what was held.
    ///
    /// # Arguments
    ///
    /// * `direction` - The way the two halves are laid out
    fn split(&mut self, direction: Direction) {
        // nothing is read in a pane there is no room for
        let area = self.hypertile.pane_rect(self.focused_content_pane).unwrap_or_default();
        let half = match direction {
            Direction::Horizontal => (area.width / 2, area.height),
            Direction::Vertical => (area.width, area.height / 2),
        };
        if half.0 < SMALLEST_PANE.0 || half.1 < SMALLEST_PANE.1 {
            let (columns, lines) = SMALLEST_PANE;
            return self.refuse(format!("the pane is too small to split: each half needs {columns} columns and {lines} lines"));
        }
        let Ok(pane) = self.hypertile.split_focused(direction) else {
            return self.refuse("the pane could not be split".to_owned());
        };
        // the new pane was given the focus, which stays with the one that was split
        let focused = self.hypertile.focus_pane(self.focused_content_pane);
        debug_assert!(focused.is_ok(), "the pane that was split is still laid out");
        let held = self.tabs.get_active().and_then(Tab::held_copy).unwrap_or_else(|| Tab::new(NEW_QUERY));
        self.panes.insert(pane, PaneKind::Content(held.id));
        // it goes beside the tab it is a copy of, and is the one to compare with
        self.tabs.add_beside(held);
        self.focused_before.push(pane);
        self.note_panes();
        self.moved_panes();
    }

    /// Close the focused pane and go to the one focused before it, unless it is the only one
    ///
    /// The tab it showed is kept, and is among those moved between again. Returns whether it was closed.
    fn close_pane(&mut self) -> bool {
        let Some(before) = self.focused_before.last().copied() else { return false };
        if self.hypertile.close_focused().is_err() {
            return false;
        }
        self.panes.remove(&self.focused_content_pane);
        self.go_to_pane(before);
        self.moved_panes();
        true
    }

    /// Have what is drawn in the panes drawn anew where they are now
    fn moved_panes(&mut self) {
        // where a click went is not where that cell is any more
        self.clicked = None;
        self.tabs.tabs.iter_mut().filter_map(Tab::preview_mut).for_each(Preview::cleared);
    }

    /// Scroll the active tab's rows together with those of the pane focused last, or stop
    ///
    /// Two that are scrolled together already only start or stop having what differs marked, where that is what was asked.
    ///
    /// # Arguments
    ///
    /// * `marks` - Whether what differs is to be marked
    fn pair(&mut self, marks: bool) {
        let Some(tab) = self.tabs.get_active_mut() else { return };
        // whatever was said under the rows was of what was done before this
        if let Some(grid) = &mut tab.grid {
            grid.note = None;
        }
        let active = tab.id;
        let mut pair = None;
        if let Some(pairing) = self.pairing.take() {
            let same = pairing.marks == marks;
            self.unpair(&pairing);
            if pairing.has(active) {
                // the same asked again stops it
                if same {
                    return;
                }
                pair = Some(if pairing.leader == active { pairing.follower } else { pairing.leader });
            }
        }
        let Some(other) = pair.or_else(|| self.tab_in(*self.focused_before.last()?)) else {
            let split = self.key_of(Context::Normal, Action::SplitBeside).map(|key| format!("; {key} holds a copy of these rows in one"));
            return self.refuse(format!("there is no other pane to go with{}", split.unwrap_or_default()));
        };
        // two results that have no rows in common are said to be so, rather than all their rows marked
        let find = |id: Uuid| self.tabs.tabs.iter().find(|tab| tab.id == id).and_then(|tab| tab.grid.as_ref());
        let refused = match (find(active), find(other)) {
            (Some(one), Some(two)) if marks => one.comparable(two).err().map(|why| format!("not compared: {why}")),
            (Some(_), Some(_)) => None,
            (Some(_), None) => Some("the pane left last shows no rows to go with these".to_owned()),
            (None, _) => return,
        };
        if let Some(why) = refused {
            return self.refuse(why);
        }
        self.pairing = Some(Pairing { leader: active, follower: other, marks, matched: None });
        self.tabs.paired = Some([active, other]);
    }

    /// Go to the nearest row that differs between the active tab's rows and those they are compared with, or say why there is none
    ///
    /// # Arguments
    ///
    /// * `action` - Whether that is the next one or the one before
    fn go_to_difference(&mut self, action: Action) {
        let Some(active) = self.tabs.get_active().map(|tab| tab.id) else { return };
        if !self.pairing.as_ref().is_some_and(|pairing| pairing.marks && pairing.has(active)) {
            let compare = self.key_of(Context::Grid, Action::CompareResults).map(|key| format!("; {key} compares them with the pane left last"));
            return self.refuse(format!("these rows are compared with no others{}", compare.unwrap_or_default()));
        }
        // a row may have changed since the last frame, or the keys come from the other pane
        self.match_pair();
        match self.tabs.get_active().and_then(|tab| tab.grid.as_ref()).is_some_and(Grid::compared) {
            true => {
                self.tabs.act(action);
            }
            // a compare that just ended has said why
            false if self.pairing.is_none() => {}
            false => self.refuse("the other pane shows no rows to compare with".to_owned()),
        }
    }

    /// Have two tabs' rows drawn with no other beside them again
    ///
    /// # Arguments
    ///
    /// * `pairing` - The two
    fn unpair(&mut self, pairing: &Pairing) {
        self.tabs.paired = None;
        let paired = self.tabs.tabs.iter_mut().filter(|tab| pairing.has(tab.id));
        paired.filter_map(|tab| tab.grid.as_mut()).for_each(Grid::part);
    }

    /// Match the rows of the two tabs scrolled together, if either's have changed since they were
    ///
    /// This is done as a frame is drawn and nowhere else, so whatever changes a row only has to drop what it was matched as.
    fn match_pair(&mut self) {
        let Some(mut pairing) = self.pairing.take() else { return };
        // a tab that left its pane is beside nothing
        if self.pane_of(pairing.leader).is_none() || self.pane_of(pairing.follower).is_none() {
            return self.unpair(&pairing);
        }
        // the one with the keys is the one that is moved in
        if self.tabs.get_active().is_some_and(|tab| tab.id == pairing.follower) {
            std::mem::swap(&mut pairing.leader, &mut pairing.follower);
            pairing.matched = None;
        }
        let place = |id: Uuid| self.tabs.tabs.iter().position(|tab| tab.id == id);
        let (Some(leader), Some(follower)) = (place(pairing.leader), place(pairing.follower)) else {
            return self.unpair(&pairing);
        };
        let Ok([leader, follower]) = self.tabs.tabs.get_disjoint_mut([leader, follower]) else { return };
        let pagings = (leader.paging(), follower.paging());
        match (&mut leader.grid, &mut follower.grid) {
            (Some(ours), Some(theirs)) => {
                ours.lead();
                let holds = ours.is_matched() && theirs.is_matched() && pairing.matched.as_ref() == Some(&pagings);
                if !holds {
                    let other = (theirs, &pagings.1, follower.name.plain());
                    let matched = ours.match_to(&pagings.0, other, leader.name.plain(), pairing.marks);
                    // a query run since may have answered with rows of something else
                    if let (true, Err(why)) = (pairing.marks, matched) {
                        ours.say(format!("no longer compared: {why}"), true);
                        return self.unpair(&pairing);
                    }
                }
                pairing.matched = Some(pagings);
            }
            // while either has no rows there is nothing to be level with, and they go on once it has
            (ours, theirs) => {
                ours.iter_mut().chain(theirs).for_each(Grid::part);
                pairing.matched = None;
            }
        }
        self.pairing = Some(pairing);
    }

    /// Put the rows that go along with others level with them, once those were drawn
    fn level_pair(&mut self) {
        let Some(pairing) = &self.pairing else { return };
        let grid = |id: Uuid| self.tabs.tabs.iter().find(|tab| tab.id == id)?.grid.as_ref();
        let Some(leader) = grid(pairing.leader) else { return };
        let (level, column) = (leader.window(), leader.cursor().1);
        let column = leader.columns.get(column).map(|column| column.name.clone()).unwrap_or_default();
        let follower = pairing.follower;
        if let Some(grid) = self.tabs.tabs.iter_mut().find(|tab| tab.id == follower).and_then(|tab| tab.grid.as_mut()) {
            grid.go_level(level, &column);
        }
    }

    /// Scroll what is under the pointer: a row shown whole, or the rows of a pane, whichever pane has the keys
    ///
    /// # Arguments
    ///
    /// * `at` - Where the pointer is
    /// * `down` - The lines to scroll down by, or up if negative
    /// * `right` - The columns to scroll right by, or left if negative
    fn wheel(&mut self, at: Position, down: i16, right: i16) {
        let pane = self.pane_at(at).unwrap_or(self.focused_content_pane);
        let Some(mut tab_id) = self.tab_in(pane) else { return };
        let tab = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id);
        // a row shown whole beside the cells is scrolled by itself
        if let Some(tab) = tab.filter(|tab| down != 0 && tab.detail_area().is_some_and(|area| area.contains(at)))
            && let Some(grid) = &mut tab.grid
        {
            return grid.scroll_detail(isize::from(down));
        }
        // rows that go along with others are moved by moving those
        if let Some(pairing) = self.pairing.as_ref().filter(|pairing| pairing.follower == tab_id) {
            tab_id = pairing.leader;
        }
        let area = self.pane_of(tab_id).and_then(|pane| self.hypertile.pane_rect(pane));
        // nothing has a place on the screen before the first frame
        let room = match area {
            Some(area) if pane != self.focused_content_pane => (area.width.saturating_sub(2), area.height.saturating_sub(2)),
            _ => (self.tabs.viewport_width, self.tabs.viewport_height),
        };
        if let Some(place) = self.tabs.tabs.iter().position(|tab| tab.id == tab_id) {
            self.tabs.scroll_tab(place, room, down, right);
        }
    }

    /// Handle an incoming terminal event
    ///
    /// Dispatches key presses and mouse clicks to the appropriate handlers. This is no `async fn`, and nor
    /// is anything else the event loop handles an event with, so none of them can wait on a node: what does
    /// is started by [`tasks::spawn`] and posts an event of its own.
    ///
    /// # Arguments
    ///
    /// * `event` - The terminal event to process
    pub fn handle_event(&mut self, event: Event) {
        // two clicks with anything else done between them are no double click
        if !matches!(&event, Event::Mouse(mouse) if matches!(mouse.kind, MouseEventKind::Down(_) | MouseEventKind::Up(_) | MouseEventKind::Moved)) {
            self.clicked = None;
        }
        match event {
            // handle key press events
            Event::Key(key) if key.kind == KeyEventKind::Press => {
                // a terminal's late answer arrives as keys nobody pressed
                let pressed = match &mut self.late {
                    Some(late) => late.pass(key, Instant::now()),
                    None => vec![key],
                };
                if !pressed.is_empty() {
                    self.put_saved_away();
                }
                pressed.into_iter().for_each(|key| self.handle_key(key));
            }
            // handle mouse click events (work in any mode)
            Event::Mouse(mouse) => match mouse.kind {
                // the list of every key is scrolled wherever the pointer is, put away by a click, and lets nothing through
                MouseEventKind::ScrollUp if self.key_list.is_some() => self.key_list.iter_mut().for_each(|list| list.scroll(-3)),
                MouseEventKind::ScrollDown if self.key_list.is_some() => self.key_list.iter_mut().for_each(|list| list.scroll(3)),
                MouseEventKind::Down(_) if self.key_list.is_some() => self.key_list = None,
                MouseEventKind::ScrollLeft | MouseEventKind::ScrollRight if self.key_list.is_some() => {}
                MouseEventKind::Down(MouseButton::Left) => {
                    self.handle_click(mouse.column, mouse.row);
                }
                MouseEventKind::Down(MouseButton::Right) => self.handle_right_click(mouse.column, mouse.row),
                // only a column's edge is dragged, and it is let go of wherever the button is
                MouseEventKind::Drag(MouseButton::Left) => {
                    if let Some(grid) = self.tabs.get_active_mut().and_then(|tab| tab.grid.as_mut()) {
                        grid.drag_edge(mouse.column);
                    }
                }
                MouseEventKind::Up(MouseButton::Left) => self.drop_edges(),
                // the wheel moves what is under it
                MouseEventKind::ScrollUp if self.over_sidebar(mouse.column, mouse.row) => self.sidebar.move_cursor(-3),
                MouseEventKind::ScrollDown if self.over_sidebar(mouse.column, mouse.row) => self.sidebar.move_cursor(3),
                MouseEventKind::ScrollUp => self.wheel(Position::new(mouse.column, mouse.row), -3, 0),
                MouseEventKind::ScrollDown => self.wheel(Position::new(mouse.column, mouse.row), 3, 0),
                MouseEventKind::ScrollLeft => self.wheel(Position::new(mouse.column, mouse.row), 0, -3),
                MouseEventKind::ScrollRight => self.wheel(Position::new(mouse.column, mouse.row), 0, 3),
                _ => {}
            },
            // a terminal of another size is cleared before it is drawn on
            Event::Resize(..) => self.tabs.tabs.iter_mut().filter_map(Tab::preview_mut).for_each(Preview::cleared),
            // what is pasted, which a file dropped on the terminal is too
            Event::Paste(text) => self.paste(&text),
            // ignore all other events
            _ => {}
        }
        self.remember();
    }

    /// Take text that was pasted: typed where text is, or uploaded where it is paths over a bucket's tree
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    fn paste(&mut self, text: &str) {
        self.put_saved_away();
        // a binding half pressed is not finished by it
        self.pending.clear();
        let contexts = self.contexts();
        // the query box has lines of its own, and takes it whole
        if contexts.contains(&Context::QueryBox) {
            if let Some(tab) = self.tabs.get_active_mut() {
                tab.paste(text);
            }
            return;
        }
        if contexts.iter().any(|context| context.types()) {
            // a line's end is no key here, so that nothing pasted is sent before it is seen
            for c in text.trim_end_matches(['\r', '\n']).replace("\r\n", " ").chars() {
                self.type_char(if c.is_control() { ' ' } else { c });
            }
            return;
        }
        // the tree alone, and nothing that is over it
        if self.contexts().first() != Some(&Context::Bucket) {
            return;
        }
        let keys = self.upload_keys();
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.ask_upload(&self.access, text.trim().replace(['\r', '\n'], " "), keys);
            tab.gather_upload(&self.app_tx);
        }
    }

    /// The keys an upload's prompt and its preview name
    fn upload_keys(&self) -> UploadKeys {
        UploadKeys {
            start: self.key_of(Context::Upload, Action::StartUpload),
            close: self.key_of(Context::Upload, Action::CloseUpload),
            replace: self.key_of(Context::Upload, Action::ToggleReplace),
            send: self.key_of(Context::UploadPreview, Action::SendPreviewed),
            forget: self.key_of(Context::UploadPreview, Action::ForgetPreview),
            replace_previewed: self.key_of(Context::UploadPreview, Action::ToggleReplace),
        }
    }

    /// Handle a key press event
    ///
    /// What the key does is the keymap's to say, from where it was pressed.
    ///
    /// # Arguments
    ///
    /// * `key` - The key that was pressed
    fn handle_key(&mut self, key: KeyEvent) {
        let contexts = self.contexts();
        match self.keymap.resolve(&contexts, &mut self.pending, key) {
            Resolved::Action(action) => self.perform(action),
            Resolved::Typed(c) => self.type_char(c),
            // the overlay is drawn while a binding waits for its next key
            Resolved::Pending | Resolved::Unbound => {}
        }
    }

    /// Type a character into whatever takes text now: the query, unless something over the results does
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    fn type_char(&mut self, c: char) {
        if let Some(list) = &mut self.key_list {
            return list.type_char(c);
        }
        // what is open under the query box, which is over everything else
        match &mut self.over {
            Some(Over::History(search)) => return search.type_char(c, &self.history),
            Some(Over::Saved(list)) => return list.type_char(c),
            Some(Over::Save(prompt)) => return prompt.type_char(c),
            Some(Over::Rename(prompt)) => return prompt.type_char(c),
            Some(Over::Sessions(list)) => return list.type_char(c),
            Some(Over::Themes(list)) => return list.type_char(c),
            Some(Over::Palette(palette)) => return palette.type_char(c),
            Some(Over::Menu(_)) => return,
            None => {}
        }
        // or the sidebar's filter, while it has the keys
        if self.sidebar_focused {
            self.sidebar.type_char(c);
            return;
        }
        let Some(tab) = self.tabs.get_active_mut() else { return };
        // the row being filled in, unless the query box has the focus
        if !self.query_focused
            && let Some(form) = &mut tab.form
        {
            form.type_char(c);
            return;
        }
        // or the path of a download or an upload, which the query box's focus closes
        if let Some(prompt) = tab.prompt_mut() {
            prompt.type_char(c);
            return;
        }
        if let Some(prompt) = tab.upload_prompt_mut() {
            prompt.type_char(c);
            return;
        }
        // or of an export
        if let Some(prompt) = &mut tab.export_prompt {
            prompt.type_char(c);
            return;
        }
        // or the cell being edited, which the query box's focus closes
        match tab.grid.as_mut().and_then(|grid| grid.editor.as_mut()) {
            Some(editor) => editor.typed_mut().type_char(c),
            None => tab.type_char(c),
        }
    }

    /// Where a key pressed now would be pressed, innermost first
    pub fn contexts(&self) -> Vec<Context> {
        // the list of every key is over all there is, and is searched by typing
        if self.key_list.is_some() {
            return vec![Context::Keys];
        }
        // what is open under the query box takes every key, as text is typed in it
        match &self.over {
            Some(Over::History(_)) => return vec![Context::HistorySearch],
            Some(Over::Saved(_)) => return vec![Context::Saved],
            Some(Over::Save(_)) => return vec![Context::SaveQuery],
            Some(Over::Rename(_)) => return vec![Context::RenameTab],
            Some(Over::Sessions(list)) if list.describing() => return vec![Context::DescribeSession],
            Some(Over::Sessions(_)) => return vec![Context::Sessions],
            Some(Over::Themes(_)) => return vec![Context::Themes],
            Some(Over::Palette(_)) => return vec![Context::Palette],
            Some(Over::Menu(_)) => return vec![Context::Menu],
            None => {}
        }
        self.contexts_at(self.query_focused, self.sidebar_focused, self.mode)
    }

    /// Where a key would be pressed with the keys somewhere, innermost first, with nothing open under the query box
    ///
    /// # Arguments
    ///
    /// * `query` - Whether the query box has them
    /// * `sidebar` - Whether the sidebar has them, which the query box then has not
    /// * `mode` - The mode
    fn contexts_at(&self, query: bool, sidebar: bool, mode: Mode) -> Vec<Context> {
        // the sidebar takes every key too
        if sidebar {
            return vec![Context::Sidebar];
        }
        let tab = self.tabs.get_active();
        let mut contexts = Vec::new();
        if query {
            // the arrows step through the history where nothing being typed would be lost to it
            if tab.is_some_and(Tab::recalls) {
                contexts.push(Context::History);
            }
            // an open menu takes its keys before the box it hangs over
            if tab.is_some_and(|tab| tab.completion.is_open()) {
                contexts.push(Context::Completion);
            }
            // a previewed write or operation is sent or forgotten before anything else is done with its line
            if tab.is_some_and(Tab::previewing) {
                contexts.push(Context::Preview);
            }
            contexts.push(Context::QueryBox);
        } else if tab.is_some_and(Tab::editing) {
            // a cell being edited takes every key, as text is typed in it
            contexts.push(Context::CellEdit);
        } else if tab.is_some_and(Tab::prompting) {
            // and so does the path of a download
            contexts.push(Context::Download);
        } else if tab.is_some_and(|tab| tab.export_prompt.is_some()) {
            contexts.push(Context::Export);
        } else if tab.is_some_and(Tab::uploading_from) {
            contexts.push(Context::Upload);
        } else if tab.is_some_and(Tab::previewing_upload) {
            // the tree is under the files previewed, so nothing is done to it
            contexts.extend([Context::UploadPreview, Context::Normal]);
        } else if tab.is_some_and(Tab::previewing_delete) {
            // and so it is under the objects about to be deleted
            contexts.extend([Context::DeletePreview, Context::Normal]);
        } else if tab.is_some_and(|tab| tab.rows_preview.is_some()) {
            // the rows are under the preview, so nothing is done to them
            contexts.extend([Context::EditPreview, Context::Normal]);
        } else if tab.is_some_and(|tab| tab.form.is_some()) {
            // a row being filled in takes every key too
            contexts.push(Context::Form);
        } else if mode == Mode::Insert {
            contexts.push(Context::Insert);
        } else {
            // a tab showing rows moves over them and selects them first
            if tab.is_some_and(|tab| tab.grid.is_some()) {
                contexts.push(Context::Grid);
            }
            // and one showing a bucket walks its directories
            if tab.is_some_and(|tab| tab.browser.is_some()) {
                contexts.push(Context::Bucket);
            }
            if tab.is_some_and(|tab| tab.kind == TabKind::Cluster) {
                contexts.push(Context::ClusterTab);
            }
            // and one showing the cluster's figures has the keys `shoaladm stats` has
            if tab.is_some_and(|tab| tab.stats.is_some()) {
                contexts.push(Context::Stats);
            }
            // and one listing what the cluster is running stops it, unless a stop is over the list
            if let Some(operations) = tab.and_then(|tab| tab.operations.as_ref()) {
                contexts.push(if operations.previewing() { Context::StopPreview } else { Context::Running });
            }
            contexts.push(Context::Normal);
        }
        contexts
    }

    /// Do what an action does
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn perform(&mut self, action: Action) {
        // the list of every key is over all else, and nothing under it is done to
        if let Some(list) = &mut self.key_list {
            match action {
                Action::CloseKeys => self.key_list = None,
                _ => list.act(action),
            }
            return;
        }
        if action == Action::ShowKeys {
            return self.show_keys();
        }
        // what is open under the query box moves and is typed in before anything else is
        if self.act_on_over(action) {
            return;
        }
        // and the sidebar moves, folds and filters before any tab does
        if self.sidebar_focused && self.sidebar.act(action) {
            return;
        }
        // and the figures' screens are moved over where they are what the active tab shows
        if self.tabs.get_active_mut().and_then(|tab| tab.stats.as_mut()).is_some_and(|stats| stats.act(action)) {
            return;
        }
        // and so is what is running
        if self.act_on_running(action) {
            return;
        }
        match action {
            // step through the queries run, or search them
            Action::PreviousQuery | Action::NextQuery => self.step_history(action == Action::PreviousQuery),
            Action::SearchHistory if self.query_focused => self.search_history(),
            // list the saved queries, or save the one in the box
            Action::OpenSaved => self.list_saved(),
            Action::SaveQuery if self.query_focused => self.ask_name(),
            // list the sessions kept, to resume one
            Action::OpenSessions => self.list_sessions(),
            Action::OpenThemes => self.list_themes(),
            // find anything there is to do or to open
            Action::OpenPalette => self.open_palette(),
            // hand the query to the user's editor, which the event loop does once this is handled
            Action::EditQuery => {
                self.editing = self.query_focused && self.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Query);
            }
            // the keys were forgotten as this was resolved
            Action::CancelKeys => {}
            // quit the application
            Action::Quit => self.quit(),
            // move between the query box and what is under it
            Action::FocusQuery => self.focus_query(),
            Action::LeaveQueryBox => self.blur_query(),
            // show the schema and go to it, or put it away
            Action::ToggleSidebar if self.sidebar_pane.is_some() => self.hide_sidebar(),
            Action::ToggleSidebar | Action::FocusSidebar => self.focus_sidebar(),
            // back to the results, the filter having nothing left to clear
            Action::LeaveSidebar | Action::ClearFilter => self.sidebar_focused = false,
            Action::OpenEntry => self.open_entry(),
            Action::CountEntry => self.count_entry(),
            // switch between modes
            Action::EnterInsert => self.mode = Mode::Insert,
            Action::LeaveInsert => self.mode = Mode::Normal,
            // run the query, or preview the write or the operation, that the box holds
            Action::RunQuery => self.submit(),
            // stop what the tab is running, on its node too
            Action::Cancel => self.cancel(),
            // ask where to download what is marked or under the cursor, then download it
            Action::Download => {
                let keys = PromptKeys {
                    start: self.key_of(Context::Download, Action::StartDownload),
                    close: self.key_of(Context::Download, Action::CloseDownload),
                    replace: self.key_of(Context::Download, Action::ToggleReplace),
                };
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.ask_target(keys);
                }
            }
            Action::StartDownload => self.start_download(),
            Action::CloseDownload => {
                if let Some(browser) = self.tabs.get_active_mut().and_then(|tab| tab.browser.as_mut()) {
                    browser.prompt = None;
                }
            }
            // ask where to export the rows or the bucket shown, then export them
            Action::Export => {
                let keys = ExportKeys {
                    start: self.key_of(Context::Export, Action::StartExport),
                    close: self.key_of(Context::Export, Action::CloseExport),
                    replace: self.key_of(Context::Export, Action::ToggleReplace),
                    format: self.key_of(Context::Export, Action::NextFormat),
                };
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.ask_export(keys);
                }
            }
            Action::StartExport => {
                if let Some(export) = self.tabs.get_active_mut().and_then(Tab::take_export) {
                    let from = self.origin();
                    self.transfers.export(&self.session, &self.app_tx, from, export);
                }
            }
            Action::CloseExport => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.export_prompt = None;
                }
            }
            // with nothing over the rows to drop, the exports that ended are what is put away
            Action::ClearSelection if self.tabs.get_active().is_some_and(Tab::nothing_to_drop) => {
                self.tabs.act(action);
                self.transfers.clear_ended();
            }
            // ask what to upload into the directory shown, then preview its files
            Action::Upload => {
                let keys = self.upload_keys();
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.ask_upload(&self.access, String::new(), keys);
                }
            }
            Action::StartUpload => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.gather_upload(&self.app_tx);
                }
            }
            Action::CloseUpload => {
                if let Some(browser) = self.tabs.get_active_mut().and_then(|tab| tab.browser.as_mut()) {
                    browser.upload_prompt = None;
                }
            }
            // the files previewed over the tree are changed or sent from there, where no query box is
            Action::ToggleReplace if self.previewing_upload() => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.toggle_replace_previewed(&self.access);
                }
            }
            Action::SendPreviewed if self.previewing_upload() => self.start_upload(),
            // preview deleting what is marked or under the cursor, then delete it
            Action::DeleteObjects => {
                let keys = DeleteKeys {
                    send: self.key_of(Context::DeletePreview, Action::SendPreviewed),
                    forget: self.key_of(Context::DeletePreview, Action::ForgetPreview),
                };
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.ask_delete(&self.access, keys);
                }
            }
            Action::SendPreviewed if self.previewing_delete() => self.start_delete(),
            // with no object open to close, the transfers that ended are what is put away
            Action::ClosePreview if self.tabs.get_active_mut().is_some_and(|tab| tab.preview_mut().is_none()) => {
                self.transfers.clear_ended();
            }
            // ask the query the cell under the cursor implies, in a tab of its own
            Action::FilterByValue
            | Action::CountByValue
            | Action::GroupByColumn
            | Action::ReadPartition
            | Action::ReadNextRows
            | Action::ReadInOrder => {
                let opened = self.tabs.get_active_mut().zip(Drill::of(action)).and_then(|(tab, drill)| tab.drill(drill));
                if let Some(opened) = opened {
                    self.open_statement(opened);
                    // a field's values are counted to be compared, so their histogram is up as they come
                    if let Some(tab) = self.tabs.get_active_mut().filter(|_| action == Action::GroupByColumn) {
                        tab.show_rows_as(RowsAs::Histogram);
                    }
                }
            }
            // run the rows' query again on a timer, or stop
            Action::ToggleWatch => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.toggle_watch(&self.session, &self.app_tx);
                }
                self.remember();
            }
            // copy what is selected to the user's clipboard
            Action::CopyTsv | Action::CopyCsv | Action::CopyJson | Action::CopyInserts => {
                if let Some(copy_as) = CopyAs::of(action) {
                    self.copy(copy_as);
                }
            }
            // list what can be done to the cell under the cursor
            Action::OpenMenu => self.open_menu(None),
            // edit the cell under the cursor, if the session may write
            Action::EditCell => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.edit_cell(&self.access);
                }
            }
            // open a directory of a bucket, or read an object of it, or more of the one that is open
            Action::OpenDirectory => {
                let keys = PreviewKeys {
                    reads_further: self.bucket_key(Action::ReadFurther),
                    down: self.bucket_key(Action::PreviewDown),
                    up: self.bucket_key(Action::PreviewUp),
                };
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.open_entry(self.session.routed(), &self.app_tx, keys);
                }
            }
            Action::ReadFurther => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.read_further(self.session.routed(), &self.app_tx);
                }
            }
            // preview the staged edits
            Action::CommitEdits => self.commit_edits(),
            // the writes previewed over the rows are sent from there, where no query box is
            Action::SendPreviewed if !self.query_focused => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.send_previewed(&self.session, &self.app_tx, &self.access);
                }
            }
            // fill in a row, or a copy of one, if the session may write
            Action::InsertRow => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.insert_row(&self.access);
                }
            }
            Action::CopyRow => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.copy_row(&self.access);
                }
            }
            // preview the insert of the row filled in, or the deletes of those selected
            Action::PreviewInsert => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.submit_form(&self.session, &self.app_tx, &self.access);
                }
            }
            Action::DeleteRows => {
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.delete_rows(&self.session, &self.app_tx, &self.access);
                }
            }
            // a write or an operation is only sent if one was previewed
            Action::SendPreviewed => {
                if self.tabs.get_active().is_some_and(Tab::previewing) {
                    self.submit();
                }
            }
            // add a new tab
            Action::NewTab => {
                self.tabs.add_tab();
                self.sync_focused_pane_tab();
            }
            Action::RenameTab => self.rename_tab(),
            // open a cluster tab ([F50](../../docs/src/features/cluster-operations.md))
            Action::OpenClusterTab => {
                self.tabs.add_cluster_tab(self.session.routed(), &self.app_tx);
                self.sync_focused_pane_tab();
                self.focus_query();
            }
            // go to the log, whose tab has no query box to be in
            Action::OpenLogTab => {
                self.blur_query();
                self.tabs.show_log(&self.log);
                self.sync_focused_pane_tab();
            }
            // go to where work ended last while it was out of sight
            Action::OpenNotice => self.open_notice(None),
            // go to the cluster's figures, whose tab has none either
            Action::OpenStatsTab => {
                self.blur_query();
                self.open_stats();
                self.sync_focused_pane_tab();
            }
            // go to what the cluster is running, whose tab has none either
            Action::OpenRunningTab => {
                self.blur_query();
                self.open_running();
                self.sync_focused_pane_tab();
            }
            // close the current tab, and the application with its last
            Action::CloseTab => {
                // what it was running ends with it, which the history is told before the tab is gone
                if let Some(tab) = self.tabs.get_active_mut() {
                    tab.leave_run();
                }
                self.remember();
                if self.tabs.close_active_tab() {
                    self.quit();
                // its pane goes with it, unless it is the only one
                } else if !self.close_pane() {
                    self.sync_focused_pane_tab();
                }
            }
            // move between tabs
            Action::NextTab => {
                self.tabs.next();
                self.sync_focused_pane_tab();
            }
            Action::PreviousTab => {
                self.tabs.prev();
                self.sync_focused_pane_tab();
            }
            // the tab's latency level: each kind's default, then critical, standard and bulk
            // ([F173](../../docs/src/features/latency-levels-on-the-wire.md))
            Action::CycleLatency => self.tabs.cycle_latency(),
            // hold a copy of the rows in a pane of its own, and go between the panes
            Action::SplitBeside => self.split(Direction::Horizontal),
            Action::SplitBelow => self.split(Direction::Vertical),
            Action::NextPane => self.step_pane(false),
            Action::PreviousPane => self.step_pane(true),
            Action::ClosePane => {
                if !self.close_pane() {
                    self.refuse("this is the only pane, so it is not closed".to_owned());
                }
            }
            // scroll the rows together with those of the pane left last, marking what differs or not
            Action::CompareResults => self.pair(true),
            Action::ScrollTogether => self.pair(false),
            // go to the nearest row that differs between the two
            Action::NextDifference | Action::PreviousDifference => self.go_to_difference(action),
            // resize the focused pane
            Action::GrowPane => self.resize_focused_pane(0.05),
            Action::ShrinkPane => self.resize_focused_pane(-0.05),
            // everything else is the active tab's
            _ => {
                // a row being filled in takes what is done to text, unless the query box has the focus
                let filled = !self.query_focused && self.tabs.get_active_mut().is_some_and(|tab| tab.edit_form(action));
                if !filled {
                    self.tabs.act(action);
                }
            }
        }
    }

    /// Copy what is selected in the active tab's rows, saying under them what was sent or why nothing was
    ///
    /// # Arguments
    ///
    /// * `copy_as` - What to copy it as
    fn copy(&mut self, copy_as: CopyAs) {
        let export = self.key_of(Context::Grid, Action::Export);
        let Some(tab) = self.tabs.get_active_mut() else { return };
        let said = tab.copied(copy_as).and_then(|copied| {
            let what = format!("{} as {}", copied.what, copy_as.name());
            match self.clipboard.copy(&copied.text) {
                Ok(()) => Ok(format!("copied {what}, {}", count(copied.text.len() as u64, "byte"))),
                // a file takes what a terminal does not
                Err(why) => {
                    let instead = export.map(|key| format!("; {key} writes a file")).unwrap_or_default();
                    Err(format!("{what} not copied: {why}{instead}"))
                }
            }
        });
        let Some(grid) = &mut tab.grid else { return };
        match said {
            Ok(said) => grid.say(said, false),
            Err(why) => grid.say(why, true),
        }
    }

    /// Stop what was asked for last: what the active tab is running, or the latest download, upload, delete or export
    ///
    /// Over a bucket's tree a transfer was asked for after the listing it is from, so it is stopped before that, and an
    /// object being read before either. Over rows it is the same of an export, once the tab waits for nothing: a scan that
    /// stands until its reader moves on was asked for before it. Any other tab stops what it runs itself first.
    fn cancel(&mut self) {
        if let Some(tab) = self.tabs.get_active_mut() {
            let browsing = tab.browser.is_some() && tab.form.is_none() && tab.waiting().is_none();
            if browsing && (tab.stop_preview() || self.transfers.cancel_latest()) {
                return;
            }
            // the panel under the rows says that this stops the latest, and there is one while any export is listed
            let resting = tab.grid.is_some() && tab.form.is_none() && tab.elapsed().is_none();
            if resting && self.transfers.exports() && self.transfers.cancel_latest() {
                return;
            }
            if tab.cancel() {
                return;
            }
        }
        self.transfers.cancel_latest();
    }

    /// Exit, once the uploads that are running have deleted what they were part way through
    ///
    /// Asked for again, it is not waited for.
    fn quit(&mut self) {
        self.should_quit = self.leaving || !self.transfers.stop_writes();
        self.leaving = true;
    }

    /// Whether the files of an upload have the keys, being previewed over the active tab's tree
    fn previewing_upload(&self) -> bool {
        !self.query_focused && self.tabs.get_active().is_some_and(Tab::previewing_upload)
    }

    /// Send the files that are previewed, if they still may be
    fn start_upload(&mut self) {
        let entered = self.tabs.get_active_mut().and_then(|tab| tab.enter_upload(&self.access));
        // nothing is begun that would only be waited for on the way out
        if let Some((upload, target)) = entered.filter(|_| !self.leaving) {
            let from = self.origin();
            self.transfers.upload(self.session.routed(), &self.app_tx, from, upload, target);
        }
    }

    /// Whether objects to be deleted have the keys, being previewed over the active tab's tree
    fn previewing_delete(&self) -> bool {
        !self.query_focused && self.tabs.get_active().is_some_and(Tab::previewing_delete)
    }

    /// Delete the objects that are previewed, if they still may be
    fn start_delete(&mut self) {
        let entered = self.tabs.get_active_mut().and_then(|tab| tab.enter_delete(&self.access));
        // nothing is begun on the way out, which would only cut it short
        if let Some((picked, target)) = entered.filter(|_| !self.leaving) {
            let from = self.origin();
            self.transfers.delete(self.session.routed(), &self.app_tx, from, picked, target);
        }
    }

    /// Bring every tree in step with what the uploads and the deletes have changed
    fn follow_writes(&mut self) {
        for (bucket, changes) in self.transfers.changes() {
            let browsers = self.tabs.tabs.iter_mut().filter_map(|tab| tab.browser.as_mut());
            for browser in browsers.filter(|browser| browser.bucket() == bucket) {
                browser.change(changes.clone());
            }
        }
    }

    /// Start the download whose path was typed, its marks dropped, or say why it cannot be
    fn start_download(&mut self) {
        let Some(browser) = self.tabs.get_active_mut().and_then(|tab| tab.browser.as_mut()) else {
            return;
        };
        let Some((picked, target, replace)) = browser.prompt.as_mut().and_then(|prompt| prompt.target()) else {
            return;
        };
        browser.prompt = None;
        browser.act(Action::DropMarks);
        let from = self.origin();
        self.transfers.download(self.session.routed(), &self.app_tx, from, picked, target, replace);
    }

    /// Submit what the active tab's query box holds
    fn submit(&mut self) {
        // a `SET` is the app's to do, since every tab's statements are read by it
        let asked = self.tabs.get_active().filter(|tab| tab.kind != TabKind::Cluster).map(|tab| tab.query.clone());
        if let Some(query) = asked
            && let Some(Ok(set)) = Set::parse(&query)
            && set != Set::Show
        {
            self.set(&query, set);
            self.remember();
            return;
        }
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.submit_query(&self.session, &self.app_tx, &self.access, self.skip_bad_rows);
        }
        self.remember();
    }

    /// Set how the session's statements are read from now on, or begin to connect to the member it is to be pinned to
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    /// * `set` - What it sets
    fn set(&mut self, query: &str, set: Set) {
        // whichever node was named last is the one meant
        if matches!(set, Set::Node(_)) {
            self.pinning = None;
        }
        let Some(name) = self.session.set(set) else {
            if let Some(tab) = self.tabs.get_active_mut() {
                tab.settle_set(query, Ok(()));
            }
            return;
        };
        let Some(tab) = self.tabs.get_active_mut() else { return };
        // the session stays as it is until the member is connected to, and what is sent meanwhile goes as it did
        tab.error = None;
        let (tab_id, sent, query) = (tab.id, Uuid::new_v4(), query.to_owned());
        self.pinning = Some((sent, name.clone()));
        let (session, app_tx) = (self.session.clone(), self.app_tx.clone());
        let (lost_tx, lost_query) = (self.app_tx.clone(), query.clone());
        let connecting = async move {
            let outcome = session.connect(&name).await;
            let _ = app_tx.send(AppEvent::Pinned { tab_id, sent, query, outcome }).await;
        };
        tasks::spawn(connecting, move |said| async move {
            let _ = lost_tx.send(AppEvent::Pinned { tab_id, sent, query: lost_query, outcome: Err(said) }).await;
        });
    }

    /// Pin the session to the member that was connected to, or say why it could not be
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab whose `SET` it was
    /// * `sent` - What it was asked for under
    /// * `query` - The statement
    /// * `outcome` - The member, or why it could not be connected to
    fn handle_pinned(&mut self, tab_id: Uuid, sent: Uuid, query: &str, outcome: Result<Pinned<S>, String>) {
        // a node named since is the one meant
        if self.pinning.as_ref().is_none_or(|(waited, _)| *waited != sent) {
            return;
        }
        self.pinning = None;
        let came = outcome.map(|pinned| self.session.pin(Some(pinned)));
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
            tab.settle_set(query, came);
        }
    }

    /// Follow the connection the session sends through, and dial it again whenever it is lost
    ///
    /// [`App::drive`] calls this as it begins.
    pub fn follow_link(&mut self) {
        self.following = Some(link::follow(&self.linked, &self.app_tx));
    }

    /// Turn to the connection the session sends through now, where a `SET NODE` has changed which that is
    fn relink(&mut self) {
        if Arc::ptr_eq(&self.linked, self.session.client()) {
            return;
        }
        self.linked = self.session.client().clone();
        self.link = Link::of(&self.linked);
        // what is still to come of the other is told by what it was followed under
        if self.following.is_some() {
            self.follow_link();
        }
    }

    /// Take in what became of the connection
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was followed under
    /// * `change` - What did
    fn handle_link(&mut self, sent: Uuid, change: link::Change) {
        if self.following.as_ref().is_some_and(|following| following.sent == sent) {
            self.link.change(change, Instant::now());
        }
    }

    /// What the status bar says of how the session is set, if any of it is
    fn set_said(&self) -> Option<String> {
        let pinning = self.pinning.as_ref().map(|(_, name)| format!("connecting to {name}"));
        let said: Vec<String> = self.session.said().into_iter().chain(pinning).collect();
        (!said.is_empty()).then(|| said.join(", "))
    }

    /// Preview the active tab's staged edits, or send those previewed
    fn commit_edits(&mut self) {
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.commit_edits(&self.session, &self.app_tx, &self.access);
        }
    }

    /// Whether the user has asked shoalctl to exit
    pub fn quitting(&self) -> bool {
        self.should_quit
    }

    /// Resize the focused content pane by the given delta.
    ///
    /// Positive delta grows the pane; negative shrinks it. This does nothing until there is another pane or the
    /// schema's sidebar to take the space from, since the query bar is no longer tiled.
    ///
    /// # Arguments
    ///
    /// * `delta` - The share of the area to grow the focused pane by
    fn resize_focused_pane(&mut self, delta: f32) {
        self.hypertile
            .apply_action(HypertileAction::ResizeFocused { delta });
    }

    /// Whether a place on the screen is in the schema's sidebar
    ///
    /// # Arguments
    ///
    /// * `x` - The column
    /// * `y` - The row
    fn over_sidebar(&self, x: u16, y: u16) -> bool {
        self.sidebar_area().is_some_and(|area| area.contains(Position::new(x, y)))
    }

    /// Where the schema's sidebar was drawn last, while it is shown
    fn sidebar_area(&self) -> Option<Rect> {
        self.sidebar_pane.and_then(|pane| self.hypertile.pane_rect(pane))
    }

    /// Lay the panes out anew, the content pane still the one that is resized
    ///
    /// # Arguments
    ///
    /// * `root` - The panes
    fn lay_out(&mut self, root: Node) {
        // the tree holds each content pane and at most the sidebar's once, so neither is refused
        let laid = self.hypertile.set_root(root);
        let focused = self.hypertile.focus_pane(self.focused_content_pane);
        debug_assert!(laid.is_ok() && focused.is_ok(), "the panes could not be laid out");
        // an image is drawn anew where its pane is now
        self.tabs.tabs.iter_mut().filter_map(Tab::preview_mut).for_each(Preview::cleared);
    }

    /// Show the schema's sidebar beside the results, if it is not shown
    fn show_sidebar(&mut self) {
        if self.sidebar_pane.is_some() {
            return;
        }
        let pane = self.hypertile.state_mut().allocate_pane_id();
        self.panes.insert(pane, PaneKind::Sidebar);
        self.sidebar_pane = Some(pane);
        // on the left, everything there was on its right
        let root = Node::Split {
            direction: Direction::Horizontal,
            ratio: self.sidebar_ratio,
            first: Box::new(Node::Pane(pane)),
            second: Box::new(self.hypertile.root().clone()),
        };
        self.lay_out(root);
        self.read_figures();
    }

    /// Have what each table and bucket holds read while the sidebar is shown
    fn read_figures(&mut self) {
        // one task reads them for as long as the UI is up, idle while they are not shown
        if let Some(shown) = &self.figures_shown {
            shown.send_replace(true);
            return;
        }
        let (shown, watching) = tokio::sync::watch::channel(true);
        self.figures_shown = Some(shown);
        // one that panicked reads no more, which the sidebar says over the last figures
        let lost = self.app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost.send(AppEvent::Figures { read: Err(said) }).await;
        };
        tasks::spawn(figures::poll(self.session.routed().clone(), watching, self.app_tx.clone()), panicked);
    }

    /// Put the schema's sidebar away, keeping its filter, its width and what is unfolded
    fn hide_sidebar(&mut self) {
        self.sidebar_focused = false;
        let Some(pane) = self.sidebar_pane.take() else { return };
        // its figures are kept, and read no more until it is shown again
        if let Some(shown) = &self.figures_shown {
            shown.send_replace(false);
        }
        self.panes.remove(&pane);
        // it is always the first of the outermost split
        if let Node::Split { ratio, second, .. } = self.hypertile.root().clone() {
            self.sidebar_ratio = ratio;
            self.lay_out(*second);
        }
    }

    /// Go to the schema's sidebar, showing it if it is hidden
    fn focus_sidebar(&mut self) {
        self.show_sidebar();
        self.blur_query();
        self.put_away();
        self.sidebar_focused = true;
    }

    /// Open what the sidebar's cursor is on
    fn open_entry(&mut self) {
        if let Some(opened) = self.sidebar.under_cursor() {
            self.open_statement(opened);
        }
    }

    /// Count the rows of the table that the sidebar's cursor is in, if it is in one
    fn count_entry(&mut self) {
        if let Some(opened) = self.sidebar.count_under_cursor() {
            self.open_statement(opened);
        }
    }

    /// Open a statement: in the active tab if nothing was done there yet, or else in one of its own
    ///
    /// A statement that lacks a value is left in the query box for it to be typed.
    ///
    /// # Arguments
    ///
    /// * `opened` - The statement
    fn open_statement(&mut self, opened: Opened) {
        // no result, edit or running query is lost to it
        if !self.tabs.get_active().is_some_and(Tab::untouched) {
            self.tabs.add_tab();
        }
        self.sync_focused_pane_tab();
        let Some(tab) = self.tabs.get_active_mut() else { return };
        // a name the user gave the tab before there was anything in it is not taken away
        match opened.given {
            true if tab.name.given().is_none() => tab.name.give(&opened.label),
            true => {}
            false => tab.name.call(opened.label),
        }
        tab.query = opened.query;
        tab.query_cursor = opened.cursor;
        self.sidebar_focused = false;
        if opened.runs && parser::is_write(&tab.query) {
            // it is previewed in the query box, which is where it is sent from
            self.focus_query();
            self.submit();
        } else if opened.runs {
            self.blur_query();
            self.submit();
        } else {
            self.focus_query();
        }
    }

    /// Go to the stats tab, starting what reads its figures if there was none
    fn open_stats(&mut self) {
        // it is called what the inventory calls it, or by the address that was connected to
        let title = match self.session.deployed() {
            Some(deployed) => deployed.name.clone(),
            None => {
                let latest = self.session.routed().link().borrow().latest.clone();
                latest.map_or_else(|| "cluster".to_owned(), |facts| facts.addr.to_string())
            }
        };
        let (view, watching) = StatsView::new(title, &self.keymap);
        let Some(tab_id) = self.tabs.show_stats(|| view) else { return };
        let nodes = self.session.deployed().map(|deployed| deployed.nodes.clone()).unwrap_or_default();
        // one that panicked reads no more, which the tab says over the last figures
        let lost = self.app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost.send(AppEvent::Stats { tab_id, answer: Err(said) }).await;
        };
        // every member's figures are the leader's to answer, wherever the session is pinned
        let shoal = self.session.routed().clone();
        tasks::spawn(figures::poll_stats(shoal, nodes, tab_id, watching, self.app_tx.clone()), panicked);
    }

    /// Go to the running tab, starting what reads its list if there was none
    fn open_running(&mut self) {
        let keys = RunningKeys {
            send: self.key_of(Context::StopPreview, Action::SendPreviewed),
            forget: self.key_of(Context::StopPreview, Action::ForgetPreview),
        };
        let nodes = self.session.deployed().map(|deployed| deployed.nodes.clone()).unwrap_or_default();
        let (view, watching) = RunningView::new(nodes, keys);
        let Some(tab_id) = self.tabs.show_running(|| view) else { return };
        // one that panicked reads no more, which the tab says over the last list
        let lost = self.app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost.send(AppEvent::Running { tab_id, answer: Err(said) }).await;
        };
        // every member is asked, wherever the session is pinned
        let shoal = self.session.routed().clone();
        tasks::spawn(running::poll(shoal, tab_id, watching, self.app_tx.clone()), panicked);
    }

    /// Do what an action does to the list of what is running, returning whether it was one of its own
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    fn act_on_running(&mut self, action: Action) -> bool {
        let Some(tab) = self.tabs.get_active_mut() else { return false };
        let tab_id = tab.id;
        let Some(operations) = &mut tab.operations else { return false };
        match action {
            Action::StopRunning => operations.ask_stop(&self.access),
            Action::ForgetPreview => operations.forget(),
            Action::SendPreviewed => {
                let Some(target) = operations.enter(&self.access) else { return true };
                // sent on a task of its own, which a panic ends as a stop that was not made
                let (shoal, app_tx, lost) = (self.session.routed().clone(), self.app_tx.clone(), self.app_tx.clone());
                let whose = target.clone();
                let panicked = move |said| async move {
                    let _ = lost.send(AppEvent::Stopped { tab_id, target: whose, outcome: Err(said) }).await;
                };
                let stopping = async move {
                    let outcome = running::stop(&shoal, target.id).await;
                    let _ = app_tx.send(AppEvent::Stopped { tab_id, target, outcome }).await;
                };
                tasks::spawn(stopping, panicked);
            }
            _ => return operations.act(action),
        }
        true
    }

    /// The list of what is running that a tab shows, unless it was closed
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    fn operations_of(&mut self, tab_id: Uuid) -> Option<&mut RunningView> {
        self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id)?.operations.as_mut()
    }

    /// Whether the active tab has a query box, as all but a log, a stats and a running tab do
    fn has_query_box(&self) -> bool {
        self.tabs.get_active().is_none_or(|tab| tab.kind.has_query_box())
    }

    /// Whether the active tab shows the log
    fn on_log(&self) -> bool {
        self.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Log)
    }

    /// Focus the query box, bringing up the completions for whatever it already holds
    fn focus_query(&mut self) {
        // a log, a stats or a running tab has none
        if !self.has_query_box() {
            return;
        }
        self.query_focused = true;
        self.sidebar_focused = false;
        self.over = None;
        self.put_away();
        // show what could be typed at the cursor without waiting for a keystroke
        self.tabs.refresh_completions();
    }

    /// Close a cell or a transfer's path half typed, and put a preview over the rows away, since neither has the keys any more
    fn put_away(&mut self) {
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.rows_preview = None;
            tab.export_prompt = None;
            if let Some(browser) = &mut tab.browser {
                browser.prompt = None;
                browser.upload_prompt = None;
                browser.upload_preview = None;
                browser.delete_preview = None;
            }
            if let Some(grid) = &mut tab.grid {
                grid.editor = None;
            }
        }
    }

    /// Unfocus the query box, putting away any completions it was showing
    fn blur_query(&mut self) {
        self.query_focused = false;
        self.over = None;
        // a menu hanging over an unfocused box has nothing to accept it
        if let Some(tab) = self.tabs.get_active_mut() {
            tab.completion.clear();
        }
    }

    /// Handle a single query result
    ///
    /// Called by the main event loop when a query result is received.
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the query this is the result of
    /// * `table` - The name of the table the query reads
    /// * `result` - What came of it
    pub fn handle_result(
        &mut self,
        tab_id: Uuid,
        alive: &Arc<std::sync::atomic::AtomicBool>,
        table: &str,
        result: QueryResult<S>,
    ) {
        // a later run of a watched query is shown once it is whole, over the rows of the one before
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs_again(alive)) {
            tab.take_answer(alive, tab.found(table, result));
            return;
        }
        // Find the tab with matching tab_id, unless it has since run another query
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id && t.runs(alive)) {
            let writing = tab.writing();
            match result {
                // a write that worked has no rows, so it is said in words
                QueryResult::Response { cost, .. } if let Some(kind) = writing => {
                    tab.show_text(format!("{} · {}", outcome(kind, table), cost.said()));
                }
                // and one that did not is told by what stopped it
                QueryResult::Error(error) if let Some(kind) = writing => {
                    tab.show_failure(&write_failure(kind, table, &error));
                }
                QueryResult::Response { response, cost } => {
                    // rows go in a grid, and anything else is shown as it reads
                    match response.format_response() {
                        Some((headers, rows)) => {
                            tab.show_rows(table, &headers, rows);
                            if let Some(grid) = &mut tab.grid {
                                grid.cost = Some(cost);
                            }
                        }
                        None => tab.show_text(format!("[{table}] {response:?}")),
                    }
                }
                // a watched row that is not there yet is waited for, and one that finds nothing is an error of the client's
                QueryResult::Error(Errors::QueryDidNotSucceed { .. }) if tab.watch.is_some() => tab.show_found_none(table),
                QueryResult::Error(error) => {
                    // a server error has nothing in the query to point at, and arrives as
                    // pretty printed debug output that the error box has to flatten
                    tab.show_failure(&format!("{error:?}"));
                }
                QueryResult::Panicked(said) => tab.show_failure(&said),
            }
        }
    }

    /// Show a page of a tab's scan under the pages before it
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the scan the page is of
    /// * `rows` - The page's rows, or the refusal that ended the scan
    /// * `read` - What its node's pages were, and what the scan was refused as
    /// * `done` - Whether the scan has ended
    pub fn handle_scan_page(
        &mut self,
        tab_id: Uuid,
        alive: &std::sync::Arc<std::sync::atomic::AtomicBool>,
        rows: Result<Vec<Vec<String>>, String>,
        read: ScanRead,
        done: bool,
    ) {
        let Some(tab) = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id) else {
            return;
        };
        // a later run of a watched query is shown once it is whole
        if tab.runs_again(alive) {
            tab.take_page(alive, rows, read, done);
            return;
        }
        // a page of a scan the tab has since replaced or stopped is not this view's
        if !tab.runs(alive) {
            return;
        }
        // its rows under the rows before them, the grid kept to its cap (O177)
        tab.scan.take(read);
        tab.show_scan_page(rows, done);
    }

    /// Show the newest total of a tab's aggregate in place of the one before it
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the aggregate the total is of
    /// * `folded` - Where the total is
    pub fn handle_scan_total(
        &mut self,
        tab_id: Uuid,
        alive: &Arc<std::sync::atomic::AtomicBool>,
        folded: &FoldedSlot,
    ) {
        // a later run of a watched aggregate is shown once it is final
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs_again(alive)) {
            if let Some(folded) = folded.take() {
                tab.take_total(alive, folded);
            }
            return;
        }
        // a total of an aggregate the tab has since replaced or stopped is not this view's
        let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs(alive)) else {
            return;
        };
        if let Some(Folded { drawn, groups, rows, read, done }) = folded.take() {
            tab.scan.take(read);
            tab.show_folded(drawn, groups, rows, done);
        }
    }

    /// Run the file a tab's `SOURCE` names, or preview it where it writes
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the read
    /// * `read` - The file's statements, or why there are none to run
    fn handle_script_read(
        &mut self,
        tab_id: Uuid,
        alive: &Arc<std::sync::atomic::AtomicBool>,
        read: Result<Sourced, String>,
    ) {
        let active = self.tabs.get_active().is_some_and(|tab| tab.id == tab_id);
        // a file read for a query the tab has since replaced or stopped is not run
        let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs(alive)) else {
            return;
        };
        let previewed = tab.settle_source(read, &self.session, &self.app_tx, &self.access);
        // it is sent from the query box, where one opened from elsewhere may not be
        if previewed && active && !self.query_focused && self.over.is_none() && !self.sidebar_focused {
            self.focus_query();
            if let Some(tab) = self.tabs.get_active_mut() {
                tab.completion.close();
            }
        }
    }

    /// Count pages of a tab's scan that handed out no row
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the scan the pages are of
    /// * `read` - What they were
    pub fn handle_scan_progress(
        &mut self,
        tab_id: Uuid,
        alive: &std::sync::Arc<std::sync::atomic::AtomicBool>,
        read: ScanRead,
    ) {
        // pages of a scan the tab has since replaced or stopped are not this view's
        if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs(alive)) {
            tab.scan.take(read);
        }
    }

    /// The first key bound to an action over a bucket's tree, as its keymap writes it
    ///
    /// # Arguments
    ///
    /// * `wanted` - The action
    fn bucket_key(&self, wanted: Action) -> Option<String> {
        self.key_of(Context::Bucket, wanted)
    }

    /// The first key bound to an action in a context, as its keymap writes it
    ///
    /// # Arguments
    ///
    /// * `context` - The context
    /// * `wanted` - The action
    fn key_of(&self, context: Context, wanted: Action) -> Option<String> {
        let bound = self.keymap.bindings(context).into_iter().find(|(action, _)| *action == wanted);
        bound.and_then(|(_, keys)| keys.into_iter().next())
    }

    /// Add what was read of a tab's bucket to its tree
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `alive` - The flag of the listing the objects are of
    /// * `objects` - The objects, or the refusal that ended the listing
    /// * `read` - What the pages they came in were
    /// * `state` - How far the listing has got
    pub fn handle_bucket_page(
        &mut self,
        tab_id: Uuid,
        alive: &Arc<std::sync::atomic::AtomicBool>,
        objects: Result<Vec<ListedObject>, String>,
        read: ScanRead,
        state: ListingState,
    ) {
        // the key that reads on is whatever the user has it bound to
        let reads_on = self.bucket_key(Action::ReadMore);
        // objects of a listing the tab has since replaced or stopped are not this tree's
        let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs(alive)) else {
            return;
        };
        tab.scan.take(read);
        tab.show_bucket_page(objects, state);
        if let Some(browser) = &mut tab.browser {
            browser.reads_on = reads_on;
        }
    }

    /// Draw a cluster tab's frames, and start reading the record it follows once more
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `model` - The model the poll built, or why it could not
    fn handle_cluster_frame(
        &mut self,
        tab_id: Uuid,
        model: Result<shoaladm::cluster::ClusterModel, String>,
    ) {
        let Some(tab) = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id) else {
            return;
        };
        match model {
            Ok(model) => {
                tab.cluster.model = Some(model);
                tab.cluster.poll_error = None;
            }
            Err(error) => tab.cluster.poll_error = Some(error),
        }
        // an operation being followed is read at the same cadence, until its record is done
        // but not again while it is still being read
        if let Some((op, follow)) = tab.cluster.following
            && !tab.cluster.reading
        {
            tab.cluster.reading = true;
            let shoal = self.session.routed().clone();
            // what posts the record, or a panic reading it
            let app_tx = self.app_tx.clone();
            let post = move |record| async move {
                let _ = app_tx.send(AppEvent::Followed { tab_id, op, record }).await;
            };
            let read = post.clone();
            tasks::spawn(
                async move { read(shoaladm::cluster::follow_record::<S>(&shoal, op, follow).await).await },
                move |said| post(Err(said)),
            );
        }
        tab.redraw_cluster();
    }

    /// Draw the record of the operation a cluster tab follows, as it was last read
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `op` - The operation the record is of
    /// * `record` - What the record said, or why it could not be read
    fn handle_followed(&mut self, tab_id: Uuid, op: Uuid, record: Result<shoaladm::cluster::FollowedRecord, String>) {
        let Some(tab) = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id) else {
            return;
        };
        tab.cluster.reading = false;
        // a record read for an operation the tab has since stopped following is not drawn over the next's
        if tab.cluster.following.is_none_or(|(followed, _)| followed != op) {
            return;
        }
        match record {
            Ok(record) => {
                tab.cluster.outcome = record.lines;
                if record.done {
                    tab.cluster.following = None;
                    // its record is done whether it did what was asked or not
                    let (outcome, how) = match &record.trouble {
                        Some(why) => (Outcome::Failed, why.as_str()),
                        None => (Outcome::Done, "the operation is done"),
                    };
                    let what = tab.cluster.sent.clone();
                    tab.finish(outcome, &what, how);
                }
            }
            Err(error) => tab.cluster.outcome = vec![format!("following {op}: {error}")],
        }
        tab.redraw_cluster();
    }

    /// Show what an operation came to, and follow its record if there is one
    ///
    /// # Arguments
    ///
    /// * `tab_id` - The tab
    /// * `outcome` - The lines to show, or the error
    /// * `follow` - The record to follow, if any
    fn handle_admin_outcome(
        &mut self,
        tab_id: Uuid,
        outcome: Result<Vec<String>, String>,
        follow: Option<(Uuid, shoaladm::cluster::Follow)>,
    ) {
        let Some(tab) = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id) else {
            return;
        };
        let what = tab.cluster.sent.clone();
        match outcome {
            Ok(lines) => {
                // one that is followed ends once its record is done
                if follow.is_none() {
                    tab.finish(Outcome::Done, &what, lines.first().map_or("", String::as_str));
                }
                tab.cluster.outcome = lines;
                tab.cluster.following = follow;
                tab.error = None;
            }
            Err(error) => {
                tab.finish(Outcome::Failed, &what, error.lines().next().unwrap_or_default());
                tab.cluster.outcome.clear();
                tab.error = Some(QueryError::plain(format!("Error: {error}")));
            }
        }
        tab.redraw_cluster();
    }

    /// Handle a mouse click event
    ///
    /// Checks if the click is on an open menu, a tab, the add button, the schema's sidebar, the query box or the rows.
    /// Clicking on the query box or the sidebar focuses it, clicking elsewhere unfocuses it. A second click at the place where
    /// the first went to a cell edits that cell, and one where it went to a tab names that tab.
    /// Mouse clicks work in any mode.
    ///
    /// # Arguments
    ///
    /// * `x` - The column position of the click
    /// * `y` - The row position of the click
    fn handle_click(&mut self, x: u16, y: u16) {
        // a click moves on from whatever keys were pressed before it
        self.pending.clear();
        let at = Position::new(x, y);
        // it is told by its place and not by the cell there, which the first click may have scrolled whole into view
        let again = self.clicked.take().is_some_and(|(was, when)| was == at && when.elapsed() <= DOUBLE_CLICK);
        // the release of a drag may never have come
        self.drop_edges();
        // a menu takes the click, which closes it wherever it was
        if let Some(Over::Menu(menu)) = &self.over {
            let chosen = menu.action_at(at);
            self.over = None;
            if chosen.is_some() {
                self.choose_item(chosen);
            }
            return;
        }
        // what hangs over the rows is clicked in their place, and is only put away by it
        let hung = self.over.is_some() || self.completion_menu.covers(at);
        // a notice is over everything but that
        if let Some(of) = self.notices.at(at).filter(|_| !hung) {
            self.open_notice(Some(of));
            return;
        }
        // Check if the click was on the query input area
        if let Some(query_area) = self.query_area {
            if x >= query_area.x
                && x < query_area.x + query_area.width
                && y >= query_area.y
                && y < query_area.y + query_area.height
            {
                self.focus_query();
                return;
            }
        }
        // a click on the sidebar goes to it, and to the line clicked
        if let Some(area) = self.sidebar_area().filter(|area| area.contains(Position::new(x, y))) {
            self.focus_sidebar();
            self.sidebar.click(area, y);
            return;
        }
        // Click was outside the query box and the sidebar, unfocus them
        self.sidebar_focused = false;
        self.blur_query();

        // check if the click was on the add button
        if self.tabs_component.is_add_button_clicked(x, y) {
            self.tabs.add_tab();
            self.sync_focused_pane_tab();
            return;
        }
        // check if the click was on a tab
        if let Some(new) = self.tabs_component.tab_index_at_position(x, y) {
            self.tabs.set_active(new);
            self.sync_focused_pane_tab();
            // a second click in the same place names it
            if again {
                self.perform(Action::RenameTab);
            } else {
                self.clicked = Some((at, Instant::now()));
            }
            return;
        }
        if hung {
            return;
        }
        // a click in another pane goes there first, then does what it does here
        if let Some(pane) = self.pane_at(at)
            && !self.focus_pane(pane)
        {
            return;
        }
        if again {
            self.perform(Action::EditCell);
        } else if self.tabs.get_active_mut().is_some_and(|tab| tab.click(at, false)) {
            self.clicked = Some((at, Instant::now()));
        }
    }

    /// Handle a click of the right button: go to the cell it is on and list what can be done to it
    ///
    /// # Arguments
    ///
    /// * `x` - The column position of the click
    /// * `y` - The row position of the click
    fn handle_right_click(&mut self, x: u16, y: u16) {
        self.pending.clear();
        self.clicked = None;
        let at = Position::new(x, y);
        // another menu is opened in place of this one, but nothing is reached through anything else that is open
        let hung = match &self.over {
            Some(Over::Menu(_)) => {
                self.over = None;
                false
            }
            // no menu is of a cell that a notice hides
            over => over.is_some() || self.completion_menu.covers(at) || self.notices.at(at).is_some(),
        };
        let pane = self.pane_at(at).unwrap_or(self.focused_content_pane);
        let shown = self.tab_in(pane);
        let on_cell = self.tabs.tabs.iter().any(|tab| Some(tab.id) == shown && matches!(tab.hit(at), Some(Hit::Cell { .. })));
        if hung || !on_cell {
            return;
        }
        self.sidebar_focused = false;
        self.blur_query();
        if !self.focus_pane(pane) {
            return;
        }
        // a cell that cannot be staged keeps the keys, so no menu is opened over it
        if self.tabs.get_active_mut().is_some_and(|tab| tab.click(at, true)) {
            self.open_menu(Some(at));
        }
    }

    /// Let go of any column's edge that is held
    fn drop_edges(&mut self) {
        self.tabs.tabs.iter_mut().filter_map(|tab| tab.grid.as_mut()).for_each(Grid::drop_edge);
    }

    /// List what can be done to the cell under the cursor, each with its key
    ///
    /// # Arguments
    ///
    /// * `at` - Where on the screen it was asked for, none for beside the cell
    fn open_menu(&mut self, at: Option<Position>) {
        let Some(tab) = self.tabs.get_active_mut() else { return };
        let actions = tab.menu_actions(&self.access);
        let Some(grid) = tab.grid.as_ref().filter(|_| !actions.is_empty()) else { return };
        let (number, column) = grid.cursor();
        let title = format!("{} of row {number}", grid.columns[column].name);
        let at = at.unwrap_or_else(|| grid.cursor_on_screen());
        // the keys are those that do it over the rows without the menu
        let bound = self.keymap.continuations(&[Context::Grid, Context::Normal], &[]);
        let key = |action: Action| bound.iter().find(|(bound, _)| *bound == action).and_then(|(_, keys)| keys.first().cloned());
        let items = actions.into_iter().map(|action| (action, key(action))).collect();
        self.over = Some(Over::Menu(Menu::new(title, items, at)));
    }

    /// Close the menu and do what was chosen from it, as its own key would
    ///
    /// # Arguments
    ///
    /// * `chosen` - What was chosen
    fn choose_item(&mut self, chosen: Option<Action>) {
        self.over = None;
        if let Some(action) = chosen {
            self.perform(action);
        }
    }

    /// The menu of what can be done to a cell, while it is open
    #[must_use]
    pub fn menu(&self) -> Option<&Menu> {
        match &self.over {
            Some(Over::Menu(menu)) => Some(menu),
            _ => None,
        }
    }

    /// Render the application to the terminal
    ///
    /// Draws the tab bar and the query box at the top, then uses hypertile to lay out the
    /// content panes below them, and the status bar at the bottom. The query box sits above the
    /// results so completions have somewhere to drop down into.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render widgets to
    pub fn render(&mut self, frame: &mut Frame) {
        use ratatui::layout::{Constraint, Layout};

        // a theme that was come to in the list of them is what all of this is drawn in
        self.wear();
        // two results scrolled together are matched before anything is said of either
        self.match_pair();
        // what is about to be drawn is seen, so nothing is left to say of it
        self.settle_notices();
        // the query box is only as tall as its query, so measure it before laying anything out
        // a log or a stats tab has none, so it is not drawn there either
        let querying = self.tabs.get_active().filter(|tab| tab.kind.has_query_box());
        let query_height = match self.has_query_box() {
            false => 0,
            true => TabQueryBar::height(querying, frame.area().width),
        };
        // the error box is only there while there is an error, so it usually measures zero
        let error_height = ErrorBar::height(self.tabs.get_active(), frame.area().width);
        // Fixed chrome: tab bar + query bar + error box + hypertile middle + status bar
        let chunks = Layout::vertical([
            Constraint::Length(3),            // tab bar
            Constraint::Length(query_height), // query bar
            Constraint::Length(error_height), // error box, zero rows when there is no error
            Constraint::Min(0),               // hypertile-managed area
            Constraint::Length(2),            // status bar
        ])
        .split(frame.area());

        // Render fixed chrome
        self.tabs_component.render(frame, chunks[0], &self.tabs, &self.theme);
        // a cell being edited, a transfer's path, a row being filled in and the sidebar's filter are typed in as insert mode is
        let typing = |tab: &Tab<S>| tab.editing() || tab.prompting() || tab.uploading_from() || (tab.form.is_some() && tab.rows_preview.is_none());
        let mode = match self.sidebar_focused || self.tabs.get_active().is_some_and(typing) {
            true => Mode::Insert,
            false => self.mode,
        };
        self.transfers.sample();
        let transfers = match self.leaving {
            true => {
                let again = self.key_of(Context::Normal, Action::Quit).unwrap_or_else(|| "quit".to_owned());
                Some(format!("cleaning up after the uploads, then exiting; {again} exits now"))
            }
            false => self.transfers.summary(),
        };
        // hang on to the query box's area so clicks on it can be spotted
        self.query_area = Some(chunks[1]);
        // a fix is named by the key that would put it in now, which an open menu may have taken
        let contexts = self.contexts();
        let bound = self.keymap.continuations(&contexts, &[]);
        let fix = bound.iter().find(|(action, _)| *action == Action::ApplyFix).and_then(|(_, keys)| keys.first().cloned());
        self.query_input.fix_key.clone_from(&fix);
        self.error_bar.fix_key = fix;
        // draw the query box, which hands back where it put the cursor
        let cursor =
            self.query_input
                .render(frame, chunks[1], querying, self.query_focused, &self.theme);
        // draw whatever went wrong with that query under it
        self.error_bar
            .render(frame, chunks[2], self.tabs.get_active(), &self.theme);
        // what is selected comes to is said beside the mode, in the room the transfers leave
        // the active tab's latency level, said beside the mode (F173), and how the session is set
        let latency = self.tabs.get_active().and_then(|tab| tab.latency);
        let set = self.set_said();
        let room = self.status_bar.room(chunks[4].width, mode, latency, set.as_deref(), transfers.as_deref());
        let room = room.saturating_sub(StatusBar::kept_for(&self.link));
        let active = self.tabs.active;
        let summary = self.tabs.tabs.get_mut(active).and_then(|tab| tab.summary_line(room));
        self.status_bar.render(frame, chunks[4], mode, latency, set, summary, transfers, &self.link, &self.hints(), &self.theme);

        // Compute pane rectangles for the content section
        self.hypertile.compute_layout(chunks[3]);
        let mut snapshots: Vec<_> = self.hypertile.panes_iter().collect();
        // rows that go along with others are drawn last, once it is known where those are
        let last = self.pairing.as_ref().map(|pairing| pairing.follower);
        snapshots.sort_by_key(|snap| last.is_some() && self.tab_in(snap.id) == last);
        let several = !self.focused_before.is_empty();

        // First pass: update viewport dimensions from computed rects
        for snap in &snapshots {
            match self.panes.get(&snap.id) {
                Some(PaneKind::Content(_)) if snap.id == self.focused_content_pane => {
                    self.tabs.viewport_height = snap.rect.height.saturating_sub(2);
                    self.tabs.viewport_width = snap.rect.width.saturating_sub(2);
                }
                _ => {}
            }
        }

        // the cluster's figures are read only for a tab that is about to be drawn
        let drawn = |id: Uuid| snapshots.iter().any(|snap| matches!(self.panes.get(&snap.id), Some(PaneKind::Content(tab)) if *tab == id));
        for tab in &self.tabs.tabs {
            if let Some(stats) = &tab.stats {
                stats.show(drawn(tab.id));
            }
            // and so is what is running
            if let Some(operations) = &tab.operations {
                operations.show(drawn(tab.id));
            }
        }

        // an image under the cells has to know of what is about to be drawn over it
        for tab in &mut self.tabs.tabs {
            let covered = !self.pending.is_empty() || self.key_list.is_some() || self.over.is_some() || !self.notices.is_empty() || (self.query_focused && tab.completion.is_open());
            if let Some(preview) = tab.preview_mut() {
                preview.before_frame(covered);
            }
        }

        // Second pass: render each pane
        for snap in &snapshots {
            match self.panes.get(&snap.id) {
                Some(PaneKind::Content(tab_id)) => {
                    let tab_id = *tab_id;
                    let mut area = snap.rect;
                    // the transfers are under a bucket's tree, whichever tree they are from, and under rows while one is an export
                    let exports = self.transfers.exports();
                    let shows = |tab: &Tab<S>| tab.browser.is_some() || (exports && tab.grid.is_some());
                    // and in one pane alone, since they are no tab's
                    let focused = snap.id == self.focused_content_pane;
                    let under = self.tabs.tabs.iter().find(|tab| focused && tab.id == tab_id && shows(tab));
                    if let Some(over_rows) = under.map(|tab| tab.grid.is_some()) {
                        let height = self.transfers.height(area, &self.theme);
                        let [tree, under] =
                            Layout::vertical([Constraint::Fill(1), Constraint::Length(height)]).areas(area);
                        if height > 0 {
                            let cancel = self.key_of(Context::Normal, Action::Cancel);
                            let clear = match over_rows {
                                true => self.key_of(Context::Grid, Action::ClearSelection),
                                false => self.bucket_key(Action::ClosePreview),
                            };
                            self.transfers.draw(frame, under, cancel.as_deref(), clear.as_deref(), &self.theme);
                        }
                        area = tree;
                    }
                    if last == Some(tab_id) {
                        self.level_pair();
                    }
                    let mut tab = self.tabs.tabs.iter_mut().find(|t| t.id == tab_id);
                    // looked up anew each frame, so a lead that moves is seen to
                    if let Some(tab) = &mut tab {
                        tab.find_route(&self.session);
                    }
                    // each says whose it is, and the one with the keys has the accent
                    let content = if focused { &mut self.content_component } else { &mut self.unfocused_component };
                    content.among(several);
                    content.render(frame, area, tab, &self.theme);
                }
                Some(PaneKind::Sidebar) => {
                    // its foot names the keys as the user has them bound
                    let keys = SidebarKeys {
                        open: self.key_of(Context::Sidebar, Action::OpenEntry),
                        count: self.key_of(Context::Sidebar, Action::CountEntry),
                        unfold: self.key_of(Context::Sidebar, Action::UnfoldEntry),
                        leave: self.key_of(Context::Sidebar, Action::ClearFilter),
                    };
                    self.sidebar.draw(frame, snap.rect, self.sidebar_border, self.sidebar_focused, &keys, &self.theme);
                }
                None => {}
            }
        }

        // what ended out of sight is said over the panes, and under whatever the user opens
        let opens = self.key_of(Context::Normal, Action::OpenNotice);
        self.notices.draw(frame, chunks[3], opens.as_deref(), Instant::now(), &self.theme);

        // what is open under the query box is drawn in the completion menu's place, which is dropped under the cursor only
        // while the box it belongs to is focused, since it can be open on a query that has not been typed in yet
        let saved = SavedKeys {
            run: self.key_of(Context::Saved, Action::RunSaved),
            edit: self.key_of(Context::Saved, Action::EditSaved),
            delete: self.key_of(Context::Saved, Action::DeleteSaved),
        };
        let save = SaveKeys {
            keep: self.key_of(Context::SaveQuery, Action::KeepQuery),
            switch: self.key_of(Context::SaveQuery, Action::SwitchWhose),
        };
        let name = self.key_of(Context::RenameTab, Action::KeepName);
        let sessions = SessionKeys {
            resume: self.key_of(Context::Sessions, Action::ResumeSession),
            describe: self.key_of(Context::Sessions, Action::DescribeSession),
            delete: self.key_of(Context::Sessions, Action::DeleteSession),
            close: self.key_of(Context::Sessions, Action::CloseSessions),
            keep: self.key_of(Context::DescribeSession, Action::KeepDescription),
            leave: self.key_of(Context::DescribeSession, Action::LeaveDescription),
        };
        let themes = ThemeKeys {
            keep: self.key_of(Context::Themes, Action::KeepTheme),
            close: self.key_of(Context::Themes, Action::CloseThemes),
        };
        let palette = PaletteKeys { choose: self.key_of(Context::Palette, Action::ChooseFound) };
        self.completion_menu.put_away();
        match &mut self.over {
            Some(Over::History(search)) => search.draw(frame, chunks[1], &self.history, &self.theme),
            Some(Over::Saved(list)) => list.draw(frame, chunks[1], &saved, &self.theme),
            Some(Over::Save(prompt)) => prompt.draw(frame, chunks[1], &self.files, &save, &self.theme),
            Some(Over::Rename(prompt)) => prompt.draw(frame, chunks[1], name.as_deref(), &self.theme),
            Some(Over::Sessions(list)) => list.draw(frame, chunks[1], &sessions, &self.theme),
            Some(Over::Themes(list)) => list.draw(frame, chunks[1], &themes, &self.theme),
            Some(Over::Palette(open)) => open.draw(frame, chunks[1], &palette, &self.theme),
            Some(Over::Menu(menu)) => menu.draw(frame, &self.theme),
            None => {
                if let (true, Some(cursor), Some(tab)) = (self.query_focused, cursor, self.tabs.get_active()) {
                    self.completion_menu.render(frame, cursor, tab, &self.theme);
                }
            }
        }

        // every key is listed over all of that but the status bar, which says how to leave it
        let close = self.key_of(Context::Keys, Action::CloseKeys);
        if let Some(list) = &mut self.key_list {
            list.draw(frame, chunks[2].union(chunks[3]), close.as_deref(), &self.theme);
        }

        // list what could be pressed next while a binding waits for it, and what gives up on it under them
        if !self.pending.is_empty() {
            let mut next = self.keymap.continuations(&self.contexts(), &self.pending);
            // a query the cell under the cursor cannot be asked is not offered
            next.retain(|(action, _)| self.tabs.get_active().is_none_or(|tab| tab.offers(*action)));
            let cancel = self.keymap.bindings(Context::Sequence);
            let every = self.key_of(Context::Normal, Action::ShowKeys);
            self.help_overlay
                .render(frame, frame.area(), &written(&self.pending), &next, &cancel, every.as_deref(), &self.theme);
        }
        // whatever was drawn in no colour is the theme's too
        self.theme.settle(frame.buffer_mut());
    }

    /// Start handling events and updating our tui
    pub async fn start(&mut self, terminal: &mut DefaultTerminal) -> std::io::Result<()> {
        // Spawn the terminal event forwarder (sends terminal events to event channel)
        self.listen();
        self.drive(terminal).await
    }

    /// Start reading the terminal's events
    fn listen(&mut self) {
        self.input = Some(tokio::spawn(terminal_event_forwarder::<S>(self.app_tx.clone())));
    }

    /// Hand the active tab's query to the user's editor and wait for it, then take the terminal and the query back
    ///
    /// The query is only put in the box, and never run.
    ///
    /// # Arguments
    ///
    /// * `terminal` - The terminal, which the editor has meanwhile
    async fn hand_over<B: Backend>(&mut self, terminal: &mut Terminal<B>) -> Result<(), B::Error> {
        let Some(query) = self.tabs.get_active().map(|tab| tab.query.clone()) else { return Ok(()) };
        // what reads the terminal would take the editor's keys, and stops once it is dropped, which its task's end waits for
        let input = self.input.take();
        let listening = input.is_some();
        if let Some(input) = input {
            input.abort();
            let _ = input.await;
        }
        // a key that interrupts an editor is sent to this program too, which would end with it
        let _held = [SignalKind::interrupt(), SignalKind::quit()].map(signal);
        let edited = match self.stage.leave() {
            Ok(()) => {
                let editor = self.editor.clone();
                let edited = tokio::task::spawn_blocking(move || editor.edit(&query)).await;
                edited.unwrap_or_else(|error| Err(format!("the editor was lost: {error}")))
            }
            Err(error) => Err(format!("the terminal could not be given to an editor: {error}")),
        };
        // the terminal is taken back whatever came of the editor
        let taken = self.stage.enter();
        terminal.clear()?;
        self.tabs.tabs.iter_mut().filter_map(Tab::preview_mut).for_each(Preview::cleared);
        self.pending.clear();
        if listening {
            self.listen();
        }
        let edited = edited.and_then(|query| match taken {
            Ok(()) => Ok(query),
            Err(error) => Err(format!("the terminal could not be taken back whole: {error}")),
        });
        if let Some(tab) = self.tabs.get_active_mut() {
            match edited {
                Ok(query) => tab.replace_query(query),
                Err(why) => {
                    tab.error = Some(QueryError::plain(why));
                    tab.completion.close();
                }
            }
        }
        Ok(())
    }

    /// Where the events this handles are sent
    pub fn events(&self) -> AsyncSender<AppEvent<S>> {
        self.app_tx.clone()
    }

    /// Handle events and draw after each, until the user has asked to exit
    ///
    /// The only thing this awaits is the next event, and the user's editor while a query is in it.
    ///
    /// # Arguments
    ///
    /// * `terminal` - The terminal to draw on
    pub async fn drive<B: Backend>(&mut self, terminal: &mut Terminal<B>) -> Result<(), B::Error> {
        self.follow_link();
        self.follow_themes();
        // draw an initial frame until we get an event to handle
        terminal.draw(|frame| self.render(frame))?;
        self.draw_images();
        self.tick();
        // keep handling events until we get an exit event, or there are none to come
        while !self.should_quit && self.step(terminal).await? {}
        // what is still running ends here
        self.tabs.tabs.iter_mut().for_each(Tab::leave_run);
        self.remember();
        self.keep_session();
        Ok(())
    }

    /// Wait for one event, handle it and draw, returning whether there may be another
    ///
    /// One given up while it waits for the event loses nothing: the next has it. One given up while an editor has the terminal
    /// leaves the terminal and the query with the editor.
    ///
    /// # Arguments
    ///
    /// * `terminal` - The terminal to draw on
    pub async fn step<B: Backend>(&mut self, terminal: &mut Terminal<B>) -> Result<bool, B::Error> {
        // with the channel closed there is nothing more to handle
        let Ok(event) = self.app_rx.next().await else {
            return Ok(false);
        };
        // time that passes changes nothing that is kept
        let ticked = matches!(event, AppEvent::Tick);
        match event {
            // there is nothing to do for it but the drawing below
            AppEvent::Tick => self.ticking = false,
            AppEvent::Terminal(terminal_event) => self.handle_event(terminal_event),
            AppEvent::QueryResult {
                tab_id,
                alive,
                table,
                result,
            } => self.handle_result(tab_id, &alive, &table, result),
            AppEvent::Themes { read } => self.handle_themes(read),
            AppEvent::Figures { read } => self.sidebar.figures.settle(read),
            AppEvent::Stats { tab_id, answer } => {
                // a tab closed since has nobody to tell
                if let Some(stats) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id).and_then(|tab| tab.stats.as_mut()) {
                    stats.observe(answer);
                }
            }
            // a tab closed since has nobody to tell of either
            AppEvent::Running { tab_id, answer } => {
                if let Some(operations) = self.operations_of(tab_id) {
                    operations.observe(answer);
                }
            }
            AppEvent::Stopped { tab_id, target, outcome } => {
                if let Some(operations) = self.operations_of(tab_id) {
                    operations.stopped(&target, outcome);
                }
            }
            AppEvent::ClusterFrame { tab_id, model } => self.handle_cluster_frame(tab_id, model),
            AppEvent::Followed { tab_id, op, record } => self.handle_followed(tab_id, op, record),
            AppEvent::ScanPage {
                tab_id,
                alive,
                rows,
                read,
                done,
                caution,
            } => {
                self.handle_scan_page(tab_id, &alive, rows, read, done);
                // said under the rows it is of, which are those shown once a page that ends its read is in
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.caution(&alive, caution);
                }
            }
            AppEvent::ScanTotal { tab_id, alive, folded } => self.handle_scan_total(tab_id, &alive, &folded),
            AppEvent::WatchDue { tab_id, watch } => {
                // a tab closed since has nothing to run
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.run_again(watch, &self.session, &self.app_tx);
                }
            }
            AppEvent::TypingPaused { tab_id } => {
                // a tab closed since has no query to judge
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.diagnosis.timed_out::<S>(Instant::now());
                }
            }
            AppEvent::ScanProgress { tab_id, alive, read } => self.handle_scan_progress(tab_id, &alive, read),
            AppEvent::BucketPage {
                tab_id,
                alive,
                objects,
                read,
                state,
            } => self.handle_bucket_page(tab_id, &alive, objects, read, state),
            AppEvent::Previewed { tab_id, sent, outcome } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_preview(sent, outcome, self.session.routed(), &self.app_tx);
                }
            }
            AppEvent::Pinned { tab_id, sent, query, outcome } => self.handle_pinned(tab_id, sent, &query, outcome),
            AppEvent::Link { sent, change } => self.handle_link(sent, change),
            AppEvent::Drawn { tab_id, sent, outcome } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_drawn(sent, outcome);
                }
            }
            AppEvent::Gathered { tab_id, sent, outcome } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_gathered(&self.access, sent, outcome);
                }
            }
            AppEvent::ScriptRead { tab_id, alive, read } => self.handle_script_read(tab_id, &alive, read),
            AppEvent::ScriptEnded { tab_id, alive, ended } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id && tab.runs(&alive)) {
                    tab.end_script(ended);
                }
            }
            AppEvent::SavedRead { sent, read } => self.handle_saved_read(sent, read),
            AppEvent::SavedWritten { sent, outcome } => self.handle_saved_written(sent, outcome),
            AppEvent::SessionsRead { sent, read } => self.handle_sessions_read(sent, read),
            AppEvent::SessionClaimed { claimed } => self.handle_claimed(claimed),
            AppEvent::Transferred { id, outcome } => self.settle_transfer(id, outcome),
            AppEvent::EditOutcome { tab_id, round, row, outcome } => {
                // a tab closed since has nobody to tell
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_edit(round, row, &outcome);
                }
            }
            AppEvent::InsertOutcome { tab_id, sent, outcome } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_insert(sent, outcome);
                }
            }
            AppEvent::DeleteOutcome { tab_id, round, row, outcome } => {
                if let Some(tab) = self.tabs.tabs.iter_mut().find(|tab| tab.id == tab_id) {
                    tab.settle_delete(round, row, &outcome);
                }
            }
            AppEvent::AdminOutcome {
                tab_id,
                outcome,
                follow,
            } => self.handle_admin_outcome(tab_id, outcome, follow),
        }
        // the editor has the terminal to itself, so nothing is drawn until it exits, and what is sent meanwhile waits
        if std::mem::take(&mut self.editing) {
            self.hand_over(terminal).await?;
        }
        // a `SET NODE` may have been among it
        self.relink();
        // what an answer ended is kept, and said where nobody would see it
        self.remember();
        self.raise_notices();
        // and what is open now is kept, for however this ends
        if !ticked {
            self.keep_session();
        }
        // a script's text is taken once a frame, however much of it there is
        let height = usize::from(self.tabs.viewport_height);
        self.tabs.tabs.iter_mut().for_each(|tab| tab.follow_script(height));
        // a watched query whose run that event ended is run again in time
        for tab in &mut self.tabs.tabs {
            tab.wait_to_run_again(&self.app_tx);
            // and one that event changed is judged once it is left alone
            tab.wait_to_diagnose(&self.app_tx);
        }
        // the trees show what the uploads and the deletes have done by now, an end's last among it
        self.follow_writes();
        // and what was waited for on the way out may be over
        self.should_quit |= self.leaving && self.transfers.uploading() == 0;
        // Redraw after handling any event
        terminal.draw(|frame| self.render(frame))?;
        self.draw_images();
        self.tick();
        Ok(true)
    }

    /// Start drawing each image the last frame had a pane for that it is not drawn for yet
    ///
    /// The frame says how large the pane is, and the image is drawn on a task and shown by a later one.
    fn draw_images(&mut self) {
        for tab in &mut self.tabs.tabs {
            tab.draw_image(&self.images, &self.app_tx);
        }
    }

    /// Have the loop draw again shortly if any tab is running something or a transfer is, whose time moves with no event, the
    /// connection is lost or came back, whose time does too, the log is on screen, whose lines come with none, a notice is up, which
    /// fades with none, or an image is, which the terminal may paint only once more is written
    ///
    /// It is an event like any other, so the loop waits on its channel alone, and an idle UI is sent none.
    fn tick(&mut self) {
        let unpainted = self.tabs.get_active_mut().and_then(|tab| tab.preview_mut()).is_some_and(|it| it.wants_a_frame());
        let transferring = self.transfers.running() > 0;
        let moving = unpainted || transferring || self.link.moving() || self.on_log() || self.notices.fading() || self.tabs.tabs.iter().any(|tab| tab.elapsed().or(tab.watching_for()).is_some());
        if self.ticking || !moving {
            return;
        }
        self.ticking = true;
        let app_tx = self.app_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(TICK).await;
            // with the UI gone there is nothing to draw
            let _ = app_tx.send(AppEvent::Tick).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use shoal::shared::queries::ConditionRefusal;
    use shoal::shared::responses::ResponseActionNames;

    use super::*;

    /// A write that did nothing is told by why, a refusal by its kind and a wire not activated by its version
    #[test]
    fn a_failed_write_says_why() {
        // each kind a condition is refused by, whichever write it was on
        for (kind, reason, says) in [
            (WriteKind::Insert, ConditionRefusal::RowExists, "the insert was refused, RowExists: a row exists"),
            (WriteKind::Update, ConditionRefusal::RowMissing, "the update was refused, RowMissing: no row exists"),
            (WriteKind::Delete, ConditionRefusal::RowMismatch, "the delete was refused, RowMismatch: the row does not"),
        ] {
            let refused = Errors::Refused { id: Uuid::nil(), index: 0, reason, end: true };
            let said = write_failure(kind, "Movie", &refused);
            assert!(said.starts_with(says), "{said}");
        }
        // a cluster too old for a condition is told by the wire it needs
        let wire = Errors::Server {
            query_id: None,
            index: None,
            code: ErrorCode::WireVersion,
            msg: "a conditional write needs wire version 7 activated".to_owned(),
        };
        let said = write_failure(WriteKind::Insert, "Movie", &wire);
        assert_eq!(said, "the insert was refused: a conditional write needs wire version 7 activated");
        // and a key no row has is said as before
        let nothing = Errors::QueryDidNotSucceed {
            id: Uuid::nil(),
            index: 0,
            kind: ResponseActionNames::Update,
            end: true,
        };
        let said = write_failure(WriteKind::Update, "Movie", &nothing);
        assert_eq!(said, "no row of Movie has this key, so the update did nothing");
    }
}
