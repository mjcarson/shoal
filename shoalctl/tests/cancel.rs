//! Tests for stopping what a tab is running: the node is told to stop too, and the tab says how long it ran
//!
//! These run a whole [`App`] over a listener that grants cancels and scans, holds whatever it is sent, and
//! keeps each frame, so what a cancel reaches the node as is read off the wire.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::ClusterId;
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::scan::{CLIENT_CAP_SCAN_AGGREGATES, CLIENT_CAP_SCANS};
use shoal::shared::protocol::stream::CLIENT_CAP_STREAMS;
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::{App, QueryResult};
use shoalctl::components::{Folded, FoldedSlot, Grid, ScanRead};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

/// A row in the only table of the schema these tests open the UI for
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "StopDb")]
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
pub struct StopDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// The query, the scan and the aggregate these tests stop
const SELECT: &str = "SELECT * FROM Movie WHERE id = 1";
/// A scan of rows
const SCAN: &str = "SCAN Movie";
/// A scan folded into one total
const COUNT: &str = "SCAN COUNT(*) FROM Movie";

/// How long anything that should happen is waited for
const PATIENCE: Duration = Duration::from_secs(5);

/// How long nothing has to happen for it not to be going to
const QUIET: Duration = Duration::from_millis(400);

/// Every frame a stub node was sent after its handshakes, with its body
type Sent = Arc<Mutex<Vec<(MessageType, Vec<u8>)>>>;

/// The frame a standalone node answers a topology's subscription with, which a scan waits for
fn standalone() -> Vec<u8> {
    let topology = TopologyFrame {
        cluster: ClusterId(Uuid::nil()),
        version: 1,
        leader: None,
        members: Vec::new(),
        placement: Vec::new(),
        desired_rf: 1,
        active_rf: 1,
        write_consistency: "one".to_owned(),
        read_consistency: "one".to_owned(),
        tables: Vec::new(),
        table_read_policy: Vec::new(),
        configurations: Vec::new(),
        moves: Vec::new(),
        tombstones: Vec::new(),
    };
    let body = admin::encode_body(&Uuid::nil(), &topology).expect("a topology's body");
    let header = Header::new(
        MessageType::Topology,
        Flags::NONE,
        body.len(),
        protocol::DEFAULT_MAX_FRAME_BYTES,
    )
    .expect("a topology's header");
    [header.encode().as_slice(), &body].concat()
}

/// Accept one connection's handshake and its subscription, then keep every frame it sends and answer none
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `sent` - Where its frames are kept
async fn accept_and_keep(mut sock: TcpStream, sent: Sent) -> std::io::Result<()> {
    // read the client's hello and grant it what a scan and a cancel take
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: StopDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: CLIENT_CAP_STREAMS
            | CLIENT_CAP_CANCEL
            | CLIENT_CAP_SCANS
            | CLIENT_CAP_SCAN_AGGREGATES,
        max_body_log2: 26,
    };
    sock.write_all(
        &ack.frame(protocol::DEFAULT_MAX_FRAME_BYTES)
            .expect("an ack frame"),
    )
    .await?;
    // keep each frame until the client hangs up
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header =
            Header::decode(&head, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        if header.kind == MessageType::Topology {
            sock.write_all(&standalone()).await?;
            continue;
        }
        sent.lock().unwrap().push((header.kind, body));
    }
}

/// A UI of a node that holds whatever it is sent, and what it was sent
async fn holding() -> (App<StopDbClient>, Sent) {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind a listener");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    // take every connection the client's pools open
    let sent = Sent::default();
    let kept = sent.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_keep(sock, kept.clone()));
        }
    });
    let shoal = Shoal::<StopDbClient>::new(&addr)
        .await
        .expect("failed to connect");
    (App::new(Arc::new(shoal)), sent)
}

/// The bodies of the frames of one kind a node was sent
///
/// # Arguments
///
/// * `sent` - What it was sent
/// * `kind` - The kind
fn bodies(sent: &Sent, kind: MessageType) -> Vec<Vec<u8>> {
    sent.lock()
        .unwrap()
        .iter()
        .filter(|(sent, _)| *sent == kind)
        .map(|(_, body)| body.clone())
        .collect()
}

/// Wait until something is so, or fail saying what never was
///
/// # Arguments
///
/// * `what` - What is waited for
/// * `so` - Whether it is so
async fn until(what: &str, so: impl Fn() -> bool) {
    let started = Instant::now();
    while !so() {
        assert!(started.elapsed() < PATIENCE, "{what} never happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Press a key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
/// * `modifiers` - What is held with it
fn press(app: &mut App<StopDbClient>, code: KeyCode, modifiers: KeyModifiers) {
    app.handle_event(Event::Key(KeyEvent::new(code, modifiers)));
}

/// Press the key that cancels
///
/// # Arguments
///
/// * `app` - The UI
fn cancel(app: &mut App<StopDbClient>) {
    press(app, KeyCode::Char('c'), KeyModifiers::CONTROL);
}

/// Run a query in the first tab, and wait until the node holds it
///
/// # Arguments
///
/// * `app` - The UI
/// * `sent` - What its node was sent
/// * `query` - The query
async fn run(app: &mut App<StopDbClient>, sent: &Sent, query: &str) {
    let tab = &mut app.tabs.tabs[0];
    tab.query = query.to_owned();
    tab.query_cursor = query.len();
    tab.completion.close();
    press(app, KeyCode::Enter, KeyModifiers::NONE);
    assert_eq!(app.tabs.tabs[0].error, None, "{query} was refused");
    until("the node being sent the query", || !asked(sent).is_empty()).await;
    // a scan asks more pages than one, so wait for the last it will ask
    let mut before = 0;
    while asked(sent).len() != before {
        before = asked(sent).len();
        tokio::time::sleep(QUIET / 2).await;
    }
}

/// The bodies of the queries and pages a node was sent
///
/// # Arguments
///
/// * `sent` - What it was sent
fn asked(sent: &Sent) -> Vec<Vec<u8>> {
    let mut asked = bodies(sent, MessageType::Queries);
    asked.extend(bodies(sent, MessageType::ScanPage));
    asked
}

/// Hold that a node is told to stop each query and page it was sent, by its id, and is asked nothing more
///
/// # Arguments
///
/// * `sent` - What it was sent
/// * `query` - What was stopped
async fn all_cancelled(sent: &Sent, query: &str) {
    let held = asked(sent);
    let started = Instant::now();
    while bodies(sent, MessageType::Cancel).len() < held.len() {
        assert!(
            started.elapsed() < PATIENCE,
            "{query}: {} of the {} the node holds were cancelled",
            bodies(sent, MessageType::Cancel).len(),
            held.len()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // each names one of those held by the sixteen bytes of its id
    let cancels = bodies(sent, MessageType::Cancel);
    for body in &held {
        let named = |id: &Vec<u8>| body.windows(id.len()).any(|bytes| bytes == id.as_slice());
        assert!(
            cancels.iter().any(named),
            "{query}: one held was not cancelled by its id"
        );
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        asked(sent).len(),
        held.len(),
        "{query}: more was asked for once it was stopped"
    );
}

/// Draw a UI and hand back what is on its screen, a line a row
///
/// # Arguments
///
/// * `app` - The UI
fn drawn(app: &mut App<StopDbClient>) -> String {
    let mut terminal = terminal();
    terminal
        .draw(|frame| app.render(frame))
        .expect("failed to draw the UI");
    screen(&terminal)
}

/// A terminal in memory
fn terminal() -> Terminal<TestBackend> {
    Terminal::new(TestBackend::new(100, 20)).expect("failed to build a terminal")
}

/// What is on a terminal's screen, a line a row
///
/// # Arguments
///
/// * `terminal` - The terminal
fn screen(terminal: &Terminal<TestBackend>) -> String {
    let buffer = terminal.backend().buffer();
    (0..buffer.area.height)
        .map(|y| {
            (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
                + "\n"
        })
        .collect()
}

/// Cancelling a scan cancels each page it has in flight, and so do closing its tab and running another query
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_scans_pages_in_flight_are_cancelled() {
    // the key
    let (mut app, sent) = holding().await;
    run(&mut app, &sent, SCAN).await;
    cancel(&mut app);
    all_cancelled(&sent, "a scan cancelled").await;
    assert!(!app.tabs.tabs[0].scan.running());
    assert!(drawn(&mut app).contains("scanning Movie was cancelled after"));
    // its tab closed, another there to keep the UI open
    let (mut app, sent) = holding().await;
    run(&mut app, &sent, SCAN).await;
    app.tabs.add_tab();
    app.tabs.set_active(0);
    app.tabs.close_active_tab();
    all_cancelled(&sent, "a scan's tab closed").await;
    // a query that does not parse run in its place
    let (mut app, sent) = holding().await;
    run(&mut app, &sent, SCAN).await;
    app.tabs.tabs[0].query = "SCAN Bogus".to_owned();
    press(&mut app, KeyCode::Enter, KeyModifiers::NONE);
    all_cancelled(&sent, "a scan replaced").await;
}

/// Cancelling an aggregate before its first page stops its fold, and its tab says it was cancelled and shows no total
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_aggregate_stops_its_fold_and_shows_no_total() {
    let (mut app, sent) = holding().await;
    run(&mut app, &sent, COUNT).await;
    let flag = app.tabs.tabs[0].scan.alive.clone();
    cancel(&mut app);
    all_cancelled(&sent, "an aggregate cancelled").await;
    assert!(drawn(&mut app).contains("scanning Movie was cancelled after"));
    // a total sent as the key was pressed is dropped
    let id = app.tabs.tabs[0].id;
    let folded = FoldedSlot::default();
    folded.put(Folded { drawn: vec![vec!["42".to_owned()]], groups: None, rows: 42, read: ScanRead::default(), done: true });
    app.handle_scan_total(id, &flag, &folded);
    assert!(app.tabs.tabs[0].grid.is_none());
    assert!(drawn(&mut app).contains("scanning Movie was cancelled after"));
}

/// Cancelling a select cancels it on its node, the rows before it left up and said to be stale
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_select_is_cancelled_on_its_node() {
    let (mut app, sent) = holding().await;
    let mut before = Grid::of_table(&["Id", "Title"], None);
    before.push(vec![vec!["7".to_owned(), "\"Alien\"".to_owned()]]);
    app.tabs.tabs[0].grid = Some(before);
    run(&mut app, &sent, SELECT).await;
    let flag = app.tabs.tabs[0].scan.alive.clone();
    // from the results, as from the query box
    app.query_focused = false;
    cancel(&mut app);
    all_cancelled(&sent, "a select cancelled").await;
    assert_eq!(app.tabs.tabs[0].waiting(), None);
    // an answer that crossed the cancel is not shown
    let id = app.tabs.tabs[0].id;
    app.handle_result(
        id,
        &flag,
        "Movie",
        QueryResult::Panicked("too late".to_owned()),
    );
    assert_eq!(app.tabs.tabs[0].error, None);
    let screen = drawn(&mut app);
    assert!(
        screen.contains("Results (stale: reading Movie was cancelled after"),
        "{screen}"
    );
    assert!(screen.contains("Alien"), "{screen}");
}

/// Cancelling a write only stops waiting for it, saying it may still be applied, and nothing else runs in its
/// tab while it is out
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_write_may_still_be_applied() {
    let (mut app, sent) = holding().await;
    let write = "DELETE FROM Movie WHERE id = 1";
    let enter = |app: &mut App<StopDbClient>| press(app, KeyCode::Enter, KeyModifiers::NONE);
    let tab = &mut app.tabs.tabs[0];
    tab.query = write.to_owned();
    tab.query_cursor = write.len();
    tab.completion.close();
    // previewed, then sent
    enter(&mut app);
    enter(&mut app);
    until("the node being sent the write", || asked(&sent).len() == 1).await;
    assert!(drawn(&mut app).contains("deleting from Movie..."));
    // a read entered now would lose what became of it, so it is refused and the write still waited for
    app.tabs.tabs[0].query = SELECT.to_owned();
    enter(&mut app);
    let said = format!("{:?}", app.tabs.tabs[0].error);
    assert!(said.contains("the delete before this has yet to answer"), "{said}");
    assert!(app.tabs.tabs[0].writing().is_some() && app.tabs.tabs[0].scan.running());
    // cancelled, it is never said to have been stopped
    cancel(&mut app);
    assert!(app.tabs.tabs[0].writing().is_none());
    app.tabs.tabs[0].error = None;
    let screen = drawn(&mut app);
    assert!(screen.contains("the delete may still be applied"), "{screen}");
    assert!(!screen.contains("cancelled"), "{screen}");
    // nor is its node told to stop it
    tokio::time::sleep(QUIET).await;
    assert!(bodies(&sent, MessageType::Cancel).is_empty(), "a write was cancelled on its node");
    // and the read runs now
    enter(&mut app);
    until("the node being sent the read", || asked(&sent).len() == 2).await;
}

/// A write entered as its tab is closed is still sent
#[tokio::test(flavor = "multi_thread")]
async fn a_write_outlives_its_tab() {
    let (mut app, sent) = holding().await;
    app.tabs.add_tab();
    app.tabs.set_active(0);
    let write = "DELETE FROM Movie WHERE id = 1";
    let tab = &mut app.tabs.tabs[0];
    tab.query = write.to_owned();
    tab.query_cursor = write.len();
    tab.completion.close();
    // previewed, sent, and its tab closed before the task that sends it has had a turn to
    press(&mut app, KeyCode::Enter, KeyModifiers::NONE);
    press(&mut app, KeyCode::Enter, KeyModifiers::NONE);
    app.tabs.close_active_tab();
    until("the node being sent the write", || asked(&sent).len() == 1).await;
    tokio::time::sleep(QUIET).await;
    assert!(bodies(&sent, MessageType::Cancel).is_empty(), "a write was cancelled on its node");
}

/// The seconds the results' title says the tab has waited, if it says
///
/// # Arguments
///
/// * `screen` - What is on the screen
fn seconds(screen: &str) -> Option<f64> {
    let (_, after) = screen.split_once("Results (reading Movie... ")?;
    // a spinner, then the time
    let (time, _) = after.split_once(')')?;
    time.split(' ').nth(1)?.strip_suffix('s')?.parse().ok()
}

/// A tab running a query draws how long it has run with no key pressed, moving at least once a second, and its
/// tab's label a spinner though another is shown
#[tokio::test(flavor = "multi_thread")]
async fn a_running_querys_tab_draws_its_time() {
    let (mut app, sent) = holding().await;
    run(&mut app, &sent, SELECT).await;
    let mut terminal = terminal();
    // nothing is sent the loop but what it sends itself, from a first event on
    app.events()
        .send(shoalctl::AppEvent::Tick)
        .await
        .expect("the loop is gone");
    let started = Instant::now();
    let (mut last, mut moved) = (0.0, Instant::now());
    while started.elapsed() < Duration::from_millis(2_500) {
        tokio::time::timeout(Duration::from_secs(1), app.step(&mut terminal))
            .await
            .expect("no frame was drawn for a second")
            .expect("failed to draw");
        let shown = screen(&terminal);
        let now = seconds(&shown).unwrap_or_else(|| panic!("no time is drawn: {shown}"));
        if now > last {
            assert!(
                moved.elapsed() < Duration::from_secs(1),
                "the time stood at {last} for a second"
            );
            (last, moved) = (now, Instant::now());
        }
    }
    assert!(
        last >= 2.0,
        "the time drawn reached {last} in {:?}",
        started.elapsed()
    );
    // another tab is shown, and this one's label still says it is running
    app.tabs.add_tab();
    let shown = drawn(&mut app);
    let labels = shown.lines().nth(1).unwrap();
    assert!(
        labels
            .chars()
            .any(|c| ('\u{2801}'..='\u{28ff}').contains(&c)),
        "{labels}"
    );
}

/// Count the ticks a UI's loop handles while nothing else is sent it
///
/// # Arguments
///
/// * `app` - The UI
async fn ticks(app: &mut App<StopDbClient>) -> usize {
    let mut terminal = terminal();
    // one event has the loop look at whether anything is running
    app.events()
        .send(shoalctl::AppEvent::Tick)
        .await
        .expect("the loop is gone");
    let mut handled = 0;
    while let Ok(stepped) = tokio::time::timeout(QUIET, app.step(&mut terminal)).await {
        stepped.expect("failed to draw");
        handled += 1;
        // enough to know that they do not stop
        if handled == 10 {
            break;
        }
    }
    // the one sent here is not one of its own
    handled - 1
}

/// A UI with nothing to wait for is sent no tick, a scan waiting for its reader among them
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_ui_is_sent_no_tick() {
    let (mut app, sent) = holding().await;
    assert_eq!(ticks(&mut app).await, 0, "a UI just opened ticks");
    // a scan is waited for until its page is in, and again once its next is asked for
    run(&mut app, &sent, SCAN).await;
    assert_eq!(
        ticks(&mut app).await,
        9,
        "a scan's first page is waited for"
    );
    let page = || vec![vec!["1".to_owned(), "\"Alien\"".to_owned()]];
    app.tabs.tabs[0].show_scan_page(Ok(page()), false);
    // the last tick asked for while it was waited for may still be on its way
    let left = ticks(&mut app).await;
    assert!(
        left <= 1,
        "a scan waiting for its reader ticked {left} times"
    );
    assert_eq!(app.tabs.tabs[0].elapsed(), None);
    app.tabs.tabs[0].scan.more();
    assert!(drawn(&mut app).contains("Results (reading the next page... "));
    assert_eq!(ticks(&mut app).await, 9, "a scan's next page is waited for");
    // cancelled, its rows are still its own and nothing is waited for
    cancel(&mut app);
    let left = ticks(&mut app).await;
    assert!(left <= 1, "a cancelled scan ticked {left} times");
    let screen = drawn(&mut app);
    assert!(
        screen.contains("Results (the scan was cancelled after"),
        "{screen}"
    );
    assert!(
        screen.contains("Alien") && screen.contains("1 row, then cancelled"),
        "{screen}"
    );
}

/// A step given up as an event reaches it loses nothing, and the next one handles the event
#[tokio::test(flavor = "multi_thread")]
async fn a_step_given_up_loses_no_event() {
    let (mut app, _sent) = holding().await;
    let mut terminal = terminal();
    let events = app.events();
    {
        // the step waits, as one under a timeout does before its time is up
        let mut step = pin!(app.step(&mut terminal));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(step.as_mut().poll(&mut cx).is_pending());
        // a key is handed straight to its receive, and then the step is given up
        let key = KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE);
        let typed = shoalctl::AppEvent::Terminal(Event::Key(key));
        events.send(typed).await.expect("the loop is gone");
    }
    // the next step has the key
    let stepped = tokio::time::timeout(PATIENCE, app.step(&mut terminal)).await;
    stepped.expect("the key was lost with the step given up").expect("failed to draw");
    assert_eq!(app.tabs.tabs[0].query, "x");
}

/// The cancel key does nothing where nothing runs, and closes an open menu before it cancels
#[tokio::test(flavor = "multi_thread")]
async fn cancel_does_nothing_where_nothing_runs() {
    let (mut app, sent) = holding().await;
    app.tabs.tabs[0].show_rows(
        "Movie",
        &["Id", "Title"],
        vec![vec!["7".to_owned(), "\"Alien\"".to_owned()]],
    );
    app.tabs.tabs[0].completion.close();
    let before = drawn(&mut app);
    // from the query box, the results and insert mode
    cancel(&mut app);
    app.query_focused = false;
    cancel(&mut app);
    press(&mut app, KeyCode::Char('i'), KeyModifiers::NONE);
    cancel(&mut app);
    press(&mut app, KeyCode::Esc, KeyModifiers::NONE);
    app.query_focused = true;
    assert!(!app.quitting());
    assert_eq!(drawn(&mut app), before);
    // over an open menu the first closes it, and the second cancels
    run(&mut app, &sent, SELECT).await;
    press(&mut app, KeyCode::Char(' '), KeyModifiers::NONE);
    // a statement that runs opens none by itself, so it is asked for
    press(&mut app, KeyCode::Char(' '), KeyModifiers::CONTROL);
    assert!(app.tabs.tabs[0].completion.is_open());
    cancel(&mut app);
    assert!(!app.tabs.tabs[0].completion.is_open() && app.tabs.tabs[0].waiting().is_some());
    cancel(&mut app);
    assert_eq!(app.tabs.tabs[0].waiting(), None);
    all_cancelled(&sent, "a select cancelled past a menu").await;
}
