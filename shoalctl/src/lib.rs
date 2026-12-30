//! shoalctl - A terminal UI for querying Shoal databases
//!
//! This crate provides a generic TUI application for interacting with Shoal databases.
//! Users must compile shoalctl with their specific database types.
//!
//! # Example
//!
//! The schema below is written with `#[shoal::db(client)]`, which emits everything needed to
//! *talk* to a database and nothing needed to *be* one. That is what lets this crate depend on
//! `shoal` with `default-features = false` and link no storage engine at all (F15).
//!
//! Note what is not imported. `PersistentSortedTable` and `FileSystem` appear in field position
//! and nowhere else: the macro reads their names and discards them, because it never emits the
//! struct. **A `use shoal::tables::…` or `use shoal::storage::…` would not compile here**, since
//! neither module exists without the `server` feature.
//!
//! ```no_run
//! use std::sync::Arc;
//! use deepsize2::DeepSizeOf;
//! use rkyv::{Archive, Deserialize, Serialize};
//! use shoal::{Shoal, ShoalSortedTable};
//!
//! /// A simple sorted table for testing
//! #[derive(
//!     Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
//! )]
//! #[rkyv(derive(Debug))]
//! #[shoal_table(db = "TestDb")]
//! pub struct TestRecord {
//!     /// The partition key - groups related records
//!     #[shoal(partition)]
//!     pub partition_key: String,
//!     /// The sort key - orders records within a partition (any `SortKey`, a string here)
//!     #[shoal(sort)]
//!     pub sort_key: String,
//!     /// Some data payload
//!     #[shoal(update)]
//!     pub data: String,
//! }
//!
//! /// The test database schema, client half only
//! #[shoal::db(client)]
//! pub struct TestDb {
//!     /// The sorted test table
//!     pub test_records: PersistentSortedTable<TestRecord, FileSystem>,
//! }
//!
//! #[tokio::main]
//! async fn main() -> color_eyre::Result<()> {
//!     // Create your Shoal client with your database type
//!     let shoal = Arc::new(Shoal::<TestDbClient>::new("127.0.0.1:12000").await?);
//!     // Run shoalctl
//!     shoalctl::run(shoal).await
//! }
//! ```

pub mod app;
pub mod cli;
pub mod clipboard;
pub mod components;
pub mod deletes;
pub mod downloads;
pub mod exports;
pub mod editor;
pub mod figures;
mod files;
pub mod guard;
pub mod history;
pub mod images;
pub mod imports;
pub mod keymap;
pub mod link;
pub mod log;
pub mod notices;
mod password;
mod reads;
pub mod resume;
pub mod running;
mod same;
pub mod saved;
pub mod script;
pub mod session;
pub mod settings;
mod source;
pub mod table;
pub mod tasks;
pub mod theme;
pub mod transfers;
pub mod uploads;

/// The result type the UI returns, so a schema's program needs no dependency for it
pub type Result<T, E = color_eyre::Report> = std::result::Result<T, E>;

use std::sync::Arc;

use crossterm::event::{DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture, Event};
use crossterm::execute;
use ratatui::DefaultTerminal;
use rkyv::Archive;
use shoal::client::Shoal;
use shoal::traits::QuerySupport;
use std::io::stdout;
use uuid::Uuid;

use app::{App, QueryResult};
use clipboard::Clipboard;
use editor::{Editor, Tty};
use history::History;
use images::Images;
use log::{Log, LogLines};
use resume::{Resume, Sessions};
use saved::Files;
use session::Session;
use settings::Settings;
use theme::{Depth, Themes};

/// Events that can be received by the main event loop
pub enum AppEvent<S: QuerySupport> {
    /// A terminal event (keyboard, mouse, resize, etc.)
    Terminal(Event),
    /// Time to draw again how long what is running has run, or the log, sent only while one is shown
    Tick,
    /// A query result from the background executor
    QueryResult {
        /// The tab
        tab_id: Uuid,
        /// The query's own flag, which tells its answer from that of a query the tab ran before
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// The name of the table the query reads
        table: String,
        /// What came of it
        result: QueryResult<S>,
    },
    /// A page of a scan a tab is showing, or why the scan ended
    /// ([F146](../../docs/src/features/shql-scan.md))
    ScanPage {
        /// The tab
        tab_id: Uuid,
        /// The scan's own flag, which tells its pages from those of a scan the tab ran before
        alive: std::sync::Arc<std::sync::atomic::AtomicBool>,
        /// The page's rows, each as its values, or the refusal that ended the scan
        rows: Result<Vec<Vec<String>>, String>,
        /// What its node's pages were since the last of these, and what the scan was refused as
        read: components::ScanRead,
        /// Whether the scan has ended
        done: bool,
        /// What the rows do not say of themselves, if there is anything
        caution: Option<String>,
    },
    /// Pages of a scan that handed out no row, so there is nothing of them to show but how far it has got
    ScanProgress {
        /// The tab
        tab_id: Uuid,
        /// The scan's own flag
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// What the pages were
        read: components::ScanRead,
    },
    /// An aggregate a tab is showing has a newer total
    ScanTotal {
        /// The tab
        tab_id: Uuid,
        /// The aggregate's own flag, which tells its totals from those of one the tab ran before
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// Where the newest is, which may be newer than when this was sent
        folded: components::FoldedSlot,
    },
    /// It is time for the next run of a query a tab watches
    WatchDue {
        /// The tab
        tab_id: Uuid,
        /// The watch, which tells it from one the tab has since stopped
        watch: Uuid,
    },
    /// Nothing may have been typed in a tab's query for a pause, so it is to be judged if nothing was
    TypingPaused {
        /// The tab
        tab_id: Uuid,
    },
    /// Objects of a bucket a tab browses, or why its listing ended
    BucketPage {
        /// The tab
        tab_id: Uuid,
        /// The listing's own flag, which tells its pages from those of whatever the tab ran before
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// The objects read since the last of these, or the refusal that ended the listing
        objects: Result<Vec<shoal::client::ListedObject>, String>,
        /// What the pages they came in were
        read: components::ScanRead,
        /// How far the listing has got
        state: components::ListingState,
    },
    /// What was read of an object a tab previews, or why nothing was
    Previewed {
        /// The tab
        tab_id: Uuid,
        /// What it was asked for under, which tells it from a read no longer waited for
        sent: Uuid,
        /// What was read of the object so far, or the refusal of its read
        outcome: Result<components::Previewed, String>,
    },
    /// What became of the connection the session sends through
    Link {
        /// What it was followed under, which tells it from one no longer sent through
        sent: Uuid,
        /// What did
        change: link::Change,
    },
    /// The member a `SET NODE` names was connected to, or why it could not be
    Pinned {
        /// The tab
        tab_id: Uuid,
        /// What it was asked for under, which tells it from one no longer waited for
        sent: Uuid,
        /// The statement
        query: String,
        /// The member, or why the session is not pinned to it
        outcome: Result<session::Pinned<S>, String>,
    },
    /// The image of an object a tab previews, or why it could not be drawn
    Drawn {
        /// The tab
        tab_id: Uuid,
        /// What it was asked for under, which tells it from a drawing no longer waited for
        sent: Uuid,
        /// The image, scaled to the pane it is for
        outcome: Result<images::Drawn, String>,
    },
    /// The files of a path to be uploaded were found, or why they could not be
    Gathered {
        /// The tab
        tab_id: Uuid,
        /// What they were asked for under, which tells them from those no longer waited for
        sent: Uuid,
        /// The files, or why there are none to send
        outcome: Result<uploads::Gathered, String>,
    },
    /// The saved queries were read, or why none could be
    SavedRead {
        /// What they were asked for under, which tells them from those no longer waited for
        sent: Uuid,
        /// What was read
        read: Result<saved::Read, String>,
    },
    /// What came of saving a query
    SavedWritten {
        /// What it was saved under, which tells it from one no longer waited for
        sent: Uuid,
        /// What came of it, or why it was not saved
        outcome: Result<saved::Kept, String>,
    },
    /// The sessions kept were read, or why none could be
    SessionsRead {
        /// What they were asked for under, which tells them from those no longer waited for
        sent: Uuid,
        /// What was read
        read: Result<resume::Read, String>,
    },
    /// A session to be resumed is this process's, or why it is not
    SessionClaimed {
        /// The session
        claimed: Result<resume::Claimed, String>,
    },
    /// A download, an upload, a delete of objects or an export ended, whichever tab it was started from
    Transferred {
        /// The transfer
        id: Uuid,
        /// Why it could not go on, if it could not
        outcome: Result<(), String>,
    },
    /// The file a `SOURCE` names was read, or why there is nothing in it to run
    ScriptRead {
        /// The tab
        tab_id: Uuid,
        /// The read's own flag, which tells it from what the tab has since begun
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// Its statements, or why there are none
        read: Result<components::Sourced, String>,
    },
    /// A script ran to its end, or stopped at a statement that failed
    ScriptEnded {
        /// The tab
        tab_id: Uuid,
        /// The script's own flag, which tells it from what the tab has since begun
        alive: Arc<std::sync::atomic::AtomicBool>,
        /// Why it stopped, if it did
        ended: Result<(), String>,
    },
    /// What came of the update an edited row was sent
    EditOutcome {
        /// The tab
        tab_id: Uuid,
        /// The round of updates it was sent in, which tells it from one no longer waited for
        round: Uuid,
        /// The row's number in the tab's grid
        row: u64,
        /// What came of it
        outcome: components::EditOutcome,
    },
    /// What came of the insert of a row filled in
    InsertOutcome {
        /// The tab
        tab_id: Uuid,
        /// What it was sent under, which tells it from one no longer waited for
        sent: Uuid,
        /// What came of it
        outcome: components::EditOutcome,
    },
    /// What came of the delete a selected row was sent
    DeleteOutcome {
        /// The tab
        tab_id: Uuid,
        /// The round of deletes it was sent in, which tells it from one no longer waited for
        round: Uuid,
        /// The row's number in the tab's grid
        row: u64,
        /// Whether it landed, or why it did not
        outcome: Result<(), String>,
    },
    /// The user's own themes were read again, a file of them not being as it was, or why they are read no more
    Themes {
        /// What was read
        read: Result<Themes, String>,
    },
    /// What each table and bucket holds was read again, or why it could not be
    Figures {
        /// The sums, or why there are none
        read: Result<figures::Read, String>,
    },
    /// A stats tab's figures were read again, or why they could not be
    Stats {
        /// The tab
        tab_id: Uuid,
        /// The answer, or why there is none
        answer: Result<shoaladm::cluster::StatsModel, String>,
    },
    /// What the cluster is running was read again, or why it could not be
    /// ([F192](../../docs/src/features/running-operations.md))
    Running {
        /// The tab
        tab_id: Uuid,
        /// What is running, or why that is not known
        answer: Result<shoal::client::running::ClusterRunning, String>,
    },
    /// An operation was stopped from a running tab, or why it could not be
    Stopped {
        /// The tab
        tab_id: Uuid,
        /// The operation
        target: components::Target,
        /// What came of it
        outcome: Result<shoal::client::running::ClusterStop, String>,
    },
    /// A cluster tab's frames polled again, or why they could not be
    /// ([F50](../../docs/src/features/cluster-operations.md))
    ClusterFrame {
        /// The tab
        tab_id: Uuid,
        /// The model built from the frames
        model: Result<shoaladm::cluster::ClusterModel, String>,
    },
    /// The record of the operation a cluster tab follows, read once more
    Followed {
        /// The tab
        tab_id: Uuid,
        /// The operation
        op: Uuid,
        /// What the record said, or why it could not be read
        record: Result<shoaladm::cluster::FollowedRecord, String>,
    },
    /// What an operation a cluster tab submitted came to
    AdminOutcome {
        /// The tab
        tab_id: Uuid,
        /// The lines to show, and whether they are an error
        outcome: Result<Vec<String>, String>,
        /// The operation to follow, if the request was applied and its record can be read
        follow: Option<(Uuid, shoaladm::cluster::Follow)>,
    },
}

/// Start rendering shoalctl
///
/// This function contains the main event loop that renders frames and
/// processes user input until the application is told to quit.
///
/// # Arguments
///
/// * `terminal` - The terminal backend to render our app on
/// * `session` - What to send queries through, and how
/// * `settings` - The user's settings
/// * `themes` - The user's own themes
/// * `log` - The lines the log tab shows
/// * `images` - How images are drawn in the terminal
/// * `history` - The queries run before, which those run now are kept with
/// * `files` - Where the saved queries are
/// * `sessions` - The sessions before this one, which it is kept with
/// * `resume` - The one of them to resume, if one is to be
///
/// # Returns
///
/// * `Ok((paths, id))` - The application exited normally, leaving these objects written in part by an upload, and this session to
///   be resumed if it was kept
/// * `Err(_)` - An I/O error occurred during rendering or event handling
async fn run_app<S>(
    terminal: &mut DefaultTerminal,
    session: Session<S>,
    settings: Settings,
    themes: Themes,
    log: LogLines,
    images: Images,
    history: History,
    files: Files,
    sessions: Sessions,
    resume: Option<Resume>,
) -> std::io::Result<(Vec<String>, Option<Uuid>)>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // what is copied goes to the clipboard of the terminal this is drawn on
    let clipboard = Clipboard::of_terminal(settings.clipboard_limit);
    // in no more colours than that terminal has, as its environment says
    let depth = Depth::of_terminal();
    // Create our app with the request channel and the user's own settings
    let mut app = App::with_session(session, settings)
        .logged(log)
        .drawing(images.at(depth))
        .at_depth(depth)
        .wearing(themes)
        .remembering(history)
        .saving(files)
        .copying_to(clipboard)
        .editing_with(Editor::from_env(), Box::new(Tty))
        .keeping(sessions, resume);
    // start handling events in shoalctl
    app.start(terminal).await?;
    Ok((app.transfers.left_in_part(), app.kept()))
}

/// Run the shoalctl TUI application
///
/// Every setting is its default: nothing is read from the user's config, which [`cli::run`] does, the queries run are
/// forgotten as it exits, none can be saved, and no session is kept to be resumed. A program that installed no `tracing` subscriber has the UI's own log
/// started for it.
///
/// # Arguments
///
/// * `shoal` - An Arc-wrapped Shoal client for the target database
///
/// # Returns
///
/// * `Ok(())` - The application ran and exited successfully
/// * `Err(_)` - An error occurred during initialization or execution
pub async fn run<S>(shoal: Arc<Shoal<S>>) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let settings = Settings::default();
    let log = log::start(settings.log_level);
    let session = Session::new(shoal, settings.reads);
    run_with(session, settings, Themes::default(), &log, History::default(), Files::default(), Sessions::default(), None).await?;
    Ok(())
}

/// Have errors and panics reported with their context, by color-eyre
///
/// One that is already installed is no failure: a program may have installed its own, and the first error eyre builds
/// fixes its default in place for good. So this is called before anything that can build one
/// ([Resolved #555](../../docs/src/appendix/resolved/shoalctl-starts-with-no-inventory.md)).
pub(crate) fn report_errors() {
    // it fails for nothing but a hook that is there already, and errors are then reported by that
    let _ = color_eyre::install();
}

/// Run the shoalctl TUI application with a user's settings
///
/// This function initializes the terminal, enables mouse capture, runs the main
/// application loop, and cleans up on exit.
///
/// # Arguments
///
/// * `session` - What to send queries through, and how, which [`Session::open`] opens
/// * `settings` - The user's settings
/// * `themes` - The user's own themes, which [`Themes::read`] reads, and which are read again as their files change
/// * `log` - The log to show, which [`log::start`] starts, ideally before anything was connected to
/// * `history` - The queries run before, which [`History::open`] reads, and which those run now are kept with
/// * `files` - Where the saved queries are, which [`Files::open`] finds
/// * `sessions` - The sessions before this one, which [`Sessions::open`] finds, and which this one is kept with
/// * `resume` - The one of them to resume, if one is to be, none of whose queries are run
///
/// # Returns
///
/// * `Ok(id)` - The application ran and exited successfully, and this session can be resumed by this id if it was kept
/// * `Err(_)` - An error occurred during initialization or execution
pub async fn run_with<S>(
    session: Session<S>,
    settings: Settings,
    themes: Themes,
    log: &Log,
    history: History,
    files: Files,
    sessions: Sessions,
    resume: Option<Resume>,
) -> color_eyre::Result<Option<Uuid>>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // setup eyre so it can help us have nice errors, where the command line has not already
    report_errors();
    // initialize the terminal
    let mut terminal = ratatui::init();
    // that restores the terminal on any thread's panic, so keep it to the UI's own
    tasks::guard_terminal();
    // ask the terminal what it draws before anything else reads what it sends, the mouse's moves among it
    let images = Images::detect();
    // start capturing and handling mouse clicks, and have what is pasted arrive whole rather than as keys
    let captured = execute!(stdout(), EnableMouseCapture, EnableBracketedPaste);
    // start our app
    let result = match captured {
        Ok(()) => tasks::on_ui(run_app(&mut terminal, session, settings, themes, log.lines(), images, history, files, sessions, resume)).await,
        Err(error) => Err(error),
    };
    // restore the terminal to its original state
    ratatui::restore();
    // stop capturing and handling mouse clicks and what is pasted
    execute!(stdout(), DisableMouseCapture, DisableBracketedPaste)?;
    // report whatever panicked while the terminal was not there to report it on
    for report in tasks::released() {
        eprintln!("{report}");
    }
    // handle any errors here instead of returning it so it can be converted
    // to a nice eyre error
    let (left, kept) = result?;
    for path in left {
        eprintln!("{path} was being uploaded, and is left half written");
    }
    Ok(kept)
}

#[cfg(test)]
mod tests {
    /// Errors reported by something else already, a program's own hook or eyre's default, stop nothing
    #[test]
    fn a_hook_in_place_stops_nothing() {
        // the first error built puts eyre's default hook in place, which no other can then replace
        let error = color_eyre::eyre::eyre!("nothing names an inventory");
        super::report_errors();
        super::report_errors();
        assert_eq!(error.to_string(), "nothing names an inventory");
        assert!(color_eyre::install().is_err());
    }
}
