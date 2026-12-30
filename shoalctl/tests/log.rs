//! Tests for the UI's log: the client's events reach its file and never the terminal, the log tab shows the latest
//! of them, and a file is put aside once it is full
//!
//! There is one subscriber a process, so the test that has the whole process logged runs itself again as a child.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::protocol::error::{ErrorCode, error_preamble};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::TabKind;
use shoalctl::keymap::Action;
use shoalctl::log::{self, CappedFile, KEPT_LINES, LOG_FILE, Log, LogLevel};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{Dispatch, Level, event};
use uuid::Uuid;

/// A row in the only table of the schema these tests open the UI for
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LogDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct LogDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// Set in the child a test runs itself again as
const CHILD: &str = "SHOALCTL_LOG_CHILD";

/// What the stub node says as it fails a connection
const REFUSAL: &str = "this node takes no more of that";

/// Accept one connection's handshake, then fail the connection at the first query it sends
///
/// # Arguments
///
/// * `sock` - The connection a client opened
async fn accept_and_refuse(mut sock: TcpStream) -> std::io::Result<()> {
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: LogDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(
        &ack.frame(protocol::DEFAULT_MAX_FRAME_BYTES)
            .expect("an ack frame"),
    )
    .await?;
    // read each frame until a query comes
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header =
            Header::decode(&head, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        if header.kind == MessageType::Queries {
            // an error of no query is the connection's own
            let refusal = error_preamble(
                &Uuid::nil(),
                ErrorCode::Internal,
                REFUSAL.len(),
                protocol::DEFAULT_MAX_FRAME_BYTES,
            )
            .expect("an error frame");
            sock.write_all(&refusal).await?;
            sock.write_all(REFUSAL.as_bytes()).await?;
            return Ok(());
        }
    }
}

/// A UI of a node that fails each connection it is sent a query on
async fn refused() -> App<LogDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind a listener");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_refuse(sock));
        }
    });
    let shoal = Shoal::<LogDbClient>::new(&addr)
        .await
        .expect("failed to connect");
    App::new(Arc::new(shoal))
}

/// Press an unmodified key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
fn press(app: &mut App<LogDbClient>, code: KeyCode) {
    app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
}

/// Draw a UI, handing back each line of its screen
///
/// # Arguments
///
/// * `app` - The UI
/// * `height` - The lines of its terminal
fn screen(app: &mut App<LogDbClient>, height: u16) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(120, height)).expect("failed to build a terminal");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    let buffer = terminal.backend().buffer();
    buffer
        .content()
        .chunks(120)
        .map(|line| line.iter().map(|cell| cell.symbol()).collect())
        .collect()
}

/// The numbers of the events on a screen, as [`count`] logged them, down it
///
/// # Arguments
///
/// * `screen` - The screen's lines
fn numbers(screen: &[String]) -> Vec<usize> {
    screen
        .iter()
        .filter_map(|line| line.split_once("n=")?.1.split_whitespace().next()?.parse().ok())
        .collect()
}

/// Log numbered events
///
/// # Arguments
///
/// * `subscriber` - What hears them
/// * `range` - Their numbers
fn count(subscriber: &Dispatch, range: std::ops::Range<usize>) {
    tracing::dispatcher::with_default(subscriber, || {
        for n in range {
            event!(target: "shoal_client", Level::INFO, msg = "counted", n);
        }
    });
}

/// The level a config names
///
/// # Arguments
///
/// * `name` - The level's name
fn level(name: &str) -> LogLevel {
    LogLevel::try_from(name.to_owned()).expect("a level was refused")
}

/// Have the process logged, and run a query on a connection the node fails
async fn run_as_child() {
    let log = log::start(LogLevel::default());
    let mut app = refused().await.logged(log.lines());
    app.tabs.tabs[0].query = "SELECT * FROM Movie WHERE id = 1".to_owned();
    app.perform(Action::RunQuery);
    // the client says so on a task of its own, a moment after the answer is owed
    let until = Instant::now() + Duration::from_secs(10);
    let failed = |log: &Log| {
        let shown = log.lines().shown(None, KEPT_LINES);
        shown.lines.iter().any(|line| line.contains(REFUSAL))
    };
    while !failed(&log) && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // what is still on its way to the file is written as the log is let go of
    drop(log);
}

/// A connection the node failed is in the log's file as an error, and nothing of it is on stdout or stderr, which
/// both reach the terminal the UI draws on
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_frame_reaches_the_file_and_never_the_terminal() {
    if std::env::var_os(CHILD).is_some() {
        run_as_child().await;
        return;
    }
    let state = tempfile::tempdir().expect("a temp dir");
    let name = "a_refused_frame_reaches_the_file_and_never_the_terminal";
    let child = Command::new(std::env::current_exe().expect("this program"))
        .args(["--exact", name, "--nocapture", "--test-threads", "1"])
        .env(CHILD, "1")
        .env("XDG_STATE_HOME", state.path())
        .output()
        .expect("the child did not run");
    let stdout = String::from_utf8_lossy(&child.stdout);
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{stdout}{stderr}");
    // the file has why the connection ended, as an error
    let path = state.path().join("shoal").join(LOG_FILE);
    let written = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let line = written
        .lines()
        .find(|line| line.contains("the server failed this connection"))
        .unwrap_or_else(|| panic!("no such event in {written:?}"));
    assert!(line.contains(" ERROR ") && line.contains(REFUSAL), "{line}");
    // and it is the operator's alone, since an error can quote a query
    let mode = std::fs::metadata(&path).expect("the log").permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    // the harness writes to stdout, and nothing at all writes to stderr
    assert_eq!(stderr, "");
    for logged in [REFUSAL, "ERROR", "shoal_client"] {
        assert!(!stdout.contains(logged), "{stdout}");
    }
}

/// `Space l` goes to the one log tab, whose newest line is last, and which follows it until it is scrolled up
#[tokio::test(flavor = "multi_thread")]
async fn the_log_tab_opens_from_a_key_and_shows_the_newest_last() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (subscriber, log) = log::open(Ok(dir.path()), LogLevel::default());
    let mut app = refused().await.logged(log.lines());
    count(&subscriber, 0..100);
    // out of the query box, then to the log, from which the query box cannot be reached
    app.perform(Action::LeaveQueryBox);
    press(&mut app, KeyCode::Char(' '));
    press(&mut app, KeyCode::Char('l'));
    assert_eq!(app.tabs.get_active().map(|tab| tab.kind), Some(TabKind::Log));
    app.perform(Action::FocusQuery);
    assert!(!app.query_focused);
    // the tab bar takes three lines, the status bar two and the border two, so thirteen are left
    let drawn = screen(&mut app, 20);
    assert_eq!(numbers(&drawn), (87..100).collect::<Vec<_>>());
    assert!(drawn.iter().any(|line| line.contains(LOG_FILE)), "{drawn:#?}");
    assert!(!drawn.iter().any(|line| line.contains(" Query ")), "{drawn:#?}");
    // new lines come in under them
    count(&subscriber, 100..102);
    assert_eq!(numbers(&screen(&mut app, 20)), (89..102).collect::<Vec<_>>());
    // scrolled up it stays where it is, and says how much is under it
    press(&mut app, KeyCode::Char('k'));
    let wheel = MouseEvent { kind: MouseEventKind::ScrollUp, column: 5, row: 10, modifiers: KeyModifiers::NONE };
    app.handle_event(Event::Mouse(wheel));
    count(&subscriber, 102..110);
    let drawn = screen(&mut app, 20);
    assert_eq!(numbers(&drawn), (85..98).collect::<Vec<_>>());
    assert!(drawn.iter().any(|line| line.contains("12 newer below")), "{drawn:#?}");
    // right, it goes no further than its lines do, which are narrower than the pane
    press(&mut app, KeyCode::Char('l'));
    assert_eq!(app.tabs.get_active().map(|tab| tab.scroll_x), Some(0));
    // and it follows again once it is back at the end
    for _ in 0..12 {
        press(&mut app, KeyCode::Char('j'));
    }
    count(&subscriber, 110..111);
    assert_eq!(numbers(&screen(&mut app, 20)), (98..111).collect::<Vec<_>>());
    // the key again opens no second one
    app.perform(Action::PreviousTab);
    app.perform(Action::OpenLogTab);
    assert_eq!(app.tabs.tabs.len(), 2);
    assert_eq!(app.tabs.get_active().map(|tab| tab.kind), Some(TabKind::Log));
}

/// Only the latest lines are kept, and a view of lines since let go of moves to the earliest there are
#[test]
fn the_earliest_lines_are_let_go_of() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (subscriber, log) = log::open(Ok(dir.path()), LogLevel::default());
    count(&subscriber, 0..KEPT_LINES + 10);
    let all = log.lines().shown(Some(0), KEPT_LINES * 2);
    assert_eq!(all.lines.len(), KEPT_LINES);
    assert_eq!(numbers(&all.lines).first(), Some(&10));
    let earliest = log.lines().shown(Some(3), 2);
    assert_eq!(numbers(&earliest.lines), [10, 11]);
    assert_eq!(earliest.below, KEPT_LINES as u64 - 2);
}

/// The log is drawn again while it is on screen, though its lines come with no event of the UI's
#[tokio::test(flavor = "multi_thread")]
async fn a_line_logged_while_the_log_is_shown_is_drawn() {
    let (subscriber, log) = log::open(Err("a test".to_owned()), LogLevel::default());
    let mut app = refused().await.logged(log.lines());
    app.perform(Action::OpenLogTab);
    let mut terminal = Terminal::new(TestBackend::new(120, 20)).expect("failed to build a terminal");
    // the loop is sent one event, a line is logged after it was drawn, and nothing is sent it again
    let resize = shoalctl::AppEvent::Terminal(Event::Resize(120, 20));
    app.events().send(resize).await.expect("the loop is gone");
    app.step(&mut terminal).await.expect("failed to draw");
    count(&subscriber, 7..8);
    tokio::time::timeout(Duration::from_secs(10), app.step(&mut terminal))
        .await
        .expect("the log was never drawn again")
        .expect("failed to draw");
    let drawn: String = terminal.backend().buffer().content().iter().map(|cell| cell.symbol()).collect();
    assert!(drawn.contains("n=7"), "{drawn}");
}

/// A full file is put aside by one of the sessions sharing it, and the others go on in the new one
#[test]
fn a_full_file_is_put_aside_once() {
    let dir = tempfile::tempdir().expect("a temp dir");
    // a directory that is not there yet is made
    let path = dir.path().join("shoal").join(LOG_FILE);
    let aside = dir.path().join("shoal").join(format!("{LOG_FILE}.1"));
    let open = || CappedFile::open(path.clone(), 64).expect("the log was not opened");
    let (mut first, mut second) = (open(), open());
    // each event is under the process that logged it
    let line = |event: &str| format!("[{}] {event}\n", std::process::id());
    let full = "x".repeat(64);
    writeln!(&mut Whole(&mut first), "{full}").expect("written");
    assert!(!aside.exists());
    // the file is full, so the next event starts another, and the other session follows it there
    writeln!(&mut Whole(&mut first), "a").expect("written");
    writeln!(&mut Whole(&mut second), "b").expect("written");
    let read = |path| std::fs::read_to_string(path).expect("a log");
    assert_eq!(read(&aside), line(&full));
    assert_eq!(read(&path), line("a") + &line("b"));
}

/// A writer that hands on each formatted event whole, as the subscriber does
struct Whole<'a>(&'a mut CappedFile);

impl Write for Whole<'_> {
    /// Hand an event on
    ///
    /// # Arguments
    ///
    /// * `buf` - The event
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    /// Hand a flush on
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }

    /// Format an event, then hand it on whole
    ///
    /// # Arguments
    ///
    /// * `args` - The event
    fn write_fmt(&mut self, args: std::fmt::Arguments<'_>) -> std::io::Result<()> {
        self.0.write_all(args.to_string().as_bytes())
    }
}

/// With nowhere to write its file the UI still opens, its log tab saying why and showing what was logged
#[tokio::test(flavor = "multi_thread")]
async fn a_log_with_no_file_is_still_shown() {
    let dir = tempfile::tempdir().expect("a temp dir");
    // a file where the directory should be, which no privilege writes past
    let taken = dir.path().join("shoal");
    std::fs::write(&taken, "").expect("written");
    let (subscriber, log) = log::open(Ok(&taken), LogLevel::default());
    count(&subscriber, 0..1);
    let mut app = refused().await.logged(log.lines());
    app.perform(Action::OpenLogTab);
    let drawn = screen(&mut app, 20);
    assert_eq!(numbers(&drawn), [0]);
    assert!(drawn.iter().any(|line| line.contains("no file: ")), "{drawn:#?}");
    // a log turned off has neither, and leaves no file behind
    let off = tempfile::tempdir().expect("a temp dir");
    let (subscriber, log) = log::open(Ok(off.path()), level("off"));
    count(&subscriber, 0..1);
    assert!(log.lines().shown(None, 10).lines.is_empty());
    assert_eq!(std::fs::read_dir(off.path()).expect("a dir").count(), 0);
}

/// The client's events are logged at the level asked for, and any other crate's only where it warns
#[test]
fn a_level_is_the_clients_and_not_its_dependencies() {
    let (subscriber, log) = log::open(Err("a test".to_owned()), level("debug"));
    tracing::dispatcher::with_default(&subscriber, || {
        event!(target: "shoal_client::client", Level::DEBUG, msg = "ours");
        event!(target: "shoal_client::client", Level::TRACE, msg = "too fine");
        event!(target: "rustls", Level::INFO, msg = "theirs");
        event!(target: "rustls", Level::WARN, msg = "their warning");
    });
    let lines = log.lines().shown(None, 10).lines;
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("ours") && lines[1].contains("their warning"), "{lines:?}");
}
