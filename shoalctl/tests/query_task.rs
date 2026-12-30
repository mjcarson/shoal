//! Tests for a query run off the event loop: the loop draws and takes keys while a node holds its answer, and
//! an answer nobody waits for any more is dropped

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use kanal::AsyncSender;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self, Header, MessageType};
use shoal::traits::QuerySupport;
use shoaladm::cluster::{ClusterModel, Follow, FollowedRecord};
use shoalctl::AppEvent;
use shoalctl::app::{App, QueryResult};
use shoalctl::components::{Grid, TabKind};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A row in the only table of the schema these tests open the UI for
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HeldDb")]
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
pub struct HeldDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// How long the stub node holds a query before it hangs up on it
const HELD: Duration = Duration::from_secs(1);

/// Accept one connection's handshake, then hold the first query it sends and hang up
///
/// # Arguments
///
/// * `sock` - The connection a client opened
async fn accept_and_hold(mut sock: TcpStream) -> std::io::Result<()> {
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: HeldDbClient::SCHEMA_FINGERPRINT,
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
    // read each frame until a query or an admin request comes
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header =
            Header::decode(&head, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        // hold it, then hang up, which is an answer of its own
        if matches!(header.kind, MessageType::Queries | MessageType::Admin) {
            tokio::time::sleep(HELD).await;
            return Ok(());
        }
    }
}

/// A UI of a node that holds every query
async fn held() -> App<HeldDbClient> {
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
            tokio::spawn(accept_and_hold(sock));
        }
    });
    let shoal = Shoal::<HeldDbClient>::new(&addr)
        .await
        .expect("failed to connect");
    App::new(Arc::new(shoal))
}

/// The key press an unmodified key is
///
/// # Arguments
///
/// * `code` - The key
fn key(code: KeyCode) -> Event {
    Event::Key(KeyEvent::new(code, KeyModifiers::NONE))
}

/// The query these tests hold
const QUERY: &str = "SELECT * FROM Movie WHERE id = 1";

/// The most of the hold a loop that waits for nothing may take over its keys
const AT_ONCE: Duration = Duration::from_millis(500);

/// Put a query in the first tab's box, with no menu open over it to take its enter
///
/// # Arguments
///
/// * `app` - The UI
/// * `query` - The query
fn fill(app: &mut App<HeldDbClient>, query: &str) {
    let tab = &mut app.tabs.tabs[0];
    tab.query = query.to_owned();
    tab.query_cursor = query.len();
    tab.completion.close();
}

/// Draw a UI and hand back what is on its screen
///
/// # Arguments
///
/// * `app` - The UI
fn drawn(app: &mut App<HeldDbClient>) -> String {
    let mut terminal = terminal();
    terminal
        .draw(|frame| app.render(frame))
        .expect("failed to draw the UI");
    screen(&terminal)
}

/// A terminal in memory
fn terminal() -> Terminal<TestBackend> {
    Terminal::new(TestBackend::new(70, 20)).expect("failed to build a terminal")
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

/// Send a UI's loop keys it has handled and drawn once it quits, and how long it was over them
///
/// The last quits it, so the loop's end is when every key before it was drawn.
///
/// # Arguments
///
/// * `app` - The UI
/// * `events` - What to send before the keys
/// * `keys` - The keys
async fn drive(
    app: &mut App<HeldDbClient>,
    events: Vec<AppEvent<HeldDbClient>>,
    keys: &[KeyCode],
) -> (String, Duration) {
    let sender: AsyncSender<AppEvent<HeldDbClient>> = app.events();
    for event in events {
        sender.send(event).await.expect("the loop is gone");
    }
    for code in keys {
        sender
            .send(AppEvent::Terminal(key(*code)))
            .await
            .expect("the loop is gone");
    }
    let mut terminal = terminal();
    let started = Instant::now();
    app.drive(&mut terminal).await.expect("failed to draw");
    (screen(&terminal), started.elapsed())
}

/// Rows as a query answered them before these tests' own
fn answered() -> Grid {
    let mut grid = Grid::of_table(&["Id", "Title"], None);
    grid.push(vec![vec!["7".to_owned(), "\"Alien\"".to_owned()]]);
    grid
}

/// A query a node holds for a second leaves the loop drawing frames and taking keys, under the rows there
/// were, and its failure is shown once it comes
#[tokio::test(flavor = "multi_thread")]
async fn a_held_query_leaves_the_loop_drawing_and_taking_keys() {
    let mut app = held().await;
    fill(&mut app, QUERY);
    app.tabs.tabs[0].grid = Some(answered());
    // run it, type a space after it, then leave the box and quit
    let keys = [KeyCode::Enter, KeyCode::Char(' '), KeyCode::Esc, KeyCode::Esc, KeyCode::Char('q')];
    let (screen, took) = drive(&mut app, Vec::new(), &keys).await;
    assert!(app.quitting(), "the loop ended by itself");
    assert!(took < AT_ONCE, "the loop was over five keys for {took:?}");
    // the key typed is drawn, and so are the rows before, said to be waiting for the query's
    assert_eq!(app.tabs.tabs[0].query, format!("{QUERY} "));
    assert!(screen.contains("Results (reading Movie... "), "{screen}");
    assert!(screen.contains("Alien"), "{screen}");
    // the node hangs up on it, which the tab says and waits no longer; until then the loop is sent ticks
    let mut terminal = terminal();
    tokio::time::timeout(HELD * 5, async {
        while app.tabs.tabs[0].waiting().is_some() {
            app.step(&mut terminal).await.expect("failed to draw");
        }
    })
    .await
    .expect("the query's failure never came");
    assert_eq!(app.tabs.tabs[0].waiting(), None);
    assert!(app.tabs.tabs[0].error.is_some(), "the query's failure was not shown");
    assert!(drawn(&mut app).contains("Results (stale)"));
}

/// An answer to a query the tab has since replaced is dropped, and the one it runs is still waited for
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_to_a_query_since_replaced_is_dropped() {
    let mut app = held().await;
    fill(&mut app, QUERY);
    app.handle_event(key(KeyCode::Enter));
    let first = app.tabs.tabs[0].scan.alive.clone();
    app.handle_event(key(KeyCode::Enter));
    let second = app.tabs.tabs[0].scan.alive.clone();
    let id = app.tabs.tabs[0].id;
    // the first's failure is not the second's
    app.handle_result(id, &first, "Movie", QueryResult::Panicked("the first".to_owned()));
    assert!(app.tabs.tabs[0].error.is_none());
    assert_eq!(app.tabs.tabs[0].waiting(), Some("reading Movie..."));
    // the second's is
    app.handle_result(id, &second, "Movie", QueryResult::Panicked("the second".to_owned()));
    assert!(app.tabs.tabs[0].error.is_some());
    assert_eq!(app.tabs.tabs[0].waiting(), None);
}

/// A query that does not parse ends the wait for the one before it, whose answer is not then shown
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_does_not_parse_ends_the_wait_before_it() {
    // a scan opens a grid of its own to wait with, and a select has none
    for query in [QUERY, "SCAN Movie"] {
        let mut app = held().await;
        fill(&mut app, query);
        app.handle_event(key(KeyCode::Enter));
        let running = app.tabs.tabs[0].scan.alive.clone();
        assert!(app.tabs.tabs[0].waiting().is_some(), "{query} is not waited for");
        fill(&mut app, "SELECT * FROM Movie WHERE bogus = 1");
        app.handle_event(key(KeyCode::Enter));
        assert!(app.tabs.tabs[0].error.is_some());
        assert_eq!(app.tabs.tabs[0].waiting(), None, "{query} is still waited for");
        assert!(app.tabs.tabs[0].content.is_empty());
        assert!(!app.tabs.tabs[0].runs(&running));
    }
}

/// The record of an operation a cluster tab follows is read off the loop, once at a time, and one read for
/// an operation it follows no longer is not drawn
#[tokio::test(flavor = "multi_thread")]
async fn a_followed_operation_is_read_off_the_loop() {
    let mut app = held().await;
    let (op, tab_id) = (Uuid::new_v4(), app.tabs.tabs[0].id);
    app.tabs.tabs[0].kind = TabKind::Cluster;
    app.tabs.tabs[0].cluster.following = Some((op, Follow::Plan));
    app.query_focused = false;
    // two frames, each of which has the record read if it is not being read
    let frame = || AppEvent::ClusterFrame {
        tab_id,
        model: Ok(ClusterModel::default()),
    };
    let (_, took) = drive(&mut app, vec![frame(), frame()], &[KeyCode::Char('q')]).await;
    assert!(took < AT_ONCE, "the loop was over two frames for {took:?}");
    assert!(app.tabs.tabs[0].cluster.reading);
    // the node hangs up on the one read there was, which is said, and the operation is still followed
    let mut terminal = terminal();
    // what is posted of the connection meanwhile is no answer to it
    while app.tabs.tabs[0].cluster.reading {
        app.step(&mut terminal).await.expect("failed to draw");
    }
    let cluster = &app.tabs.tabs[0].cluster;
    assert!(cluster.following.is_some());
    assert!(cluster.outcome[0].contains(&format!("following {op}")), "{:?}", cluster.outcome);
    // a record of another operation is not this one's
    let stray = AppEvent::Followed {
        tab_id,
        op: Uuid::new_v4(),
        record: Ok(FollowedRecord { lines: vec!["another's".to_owned()], done: true, trouble: None }),
    };
    app.events().send(stray).await.expect("the loop is gone");
    app.step(&mut terminal).await.expect("failed to draw");
    let cluster = &app.tabs.tabs[0].cluster;
    assert!(cluster.following.is_some() && cluster.outcome[0] != "another's");
}
