//! Tests for the guard on writes: what a read-only session refuses, that a write is sent only once it was
//! previewed, and how a session that can write is told from one that cannot

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{Grid, TabKind};
use shoalctl::guard::{self, Access, Step, WriteKind};
use shoalctl::settings::Settings;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A row in the only table of the schema these tests open the UI for
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GuardDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
    /// What it is about, which an update may set
    #[shoal(update)]
    pub overview: Option<String>,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct GuardDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// Accept one connection's handshake, then count the admin requests and the queries it sends and answer nothing
///
/// Only those are counted, since the client's pool sends frames of its own on each connection it opens.
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `sent` - The requests and queries sent, on every connection
async fn accept_and_count(mut sock: TcpStream, sent: Arc<AtomicUsize>) -> std::io::Result<()> {
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: GuardDbClient::SCHEMA_FINGERPRINT,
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
    // read each frame's header and body until the client goes away, which ends in an error
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header =
            Header::decode(&head, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        if matches!(header.kind, MessageType::Admin | MessageType::Queries) {
            sent.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A UI of a session, and how many admin requests and queries it has sent
///
/// # Arguments
///
/// * `access` - Whether the session may write
async fn session(access: Access) -> (App<GuardDbClient>, Arc<AtomicUsize>) {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind a listener");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    let sent = Arc::new(AtomicUsize::new(0));
    // take every connection the client's pool opens
    let counted = sent.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_count(sock, counted.clone()));
        }
    });
    let shoal = Shoal::<GuardDbClient>::new(&addr)
        .await
        .expect("failed to connect");
    let settings = Settings {
        access,
        ..Settings::default()
    };
    (App::with_settings(Arc::new(shoal), settings), sent)
}

/// A session on a cluster tab's command line, with nothing polling the cluster behind it
///
/// # Arguments
///
/// * `access` - Whether the session may write
async fn cluster_session(access: Access) -> (App<GuardDbClient>, Arc<AtomicUsize>) {
    let (mut app, sent) = session(access).await;
    // a tab `Space c` opened would send its own reads, which would be counted too
    app.tabs.tabs[0].kind = TabKind::Cluster;
    app.tabs.refresh_completions();
    (app, sent)
}

/// A session no write may be made in
fn read_only() -> Access {
    Settings::default().read_only().access
}

/// Press one key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
async fn press(app: &mut App<GuardDbClient>, code: KeyCode) {
    app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
}

/// Type a line into the query box
///
/// # Arguments
///
/// * `app` - The UI
/// * `line` - The line
async fn type_line(app: &mut App<GuardDbClient>, line: &str) {
    for c in line.chars() {
        press(app, KeyCode::Char(c)).await;
    }
}

/// Whether the UI's first tab is previewing an operation
///
/// # Arguments
///
/// * `app` - The UI
fn previewing(app: &App<GuardDbClient>) -> bool {
    app.tabs.tabs[0].cluster.pending.is_some()
}

/// Wait for a session to have sent an admin request or a query, for up to five seconds
///
/// # Arguments
///
/// * `sent` - How many it has sent
async fn sends(sent: &AtomicUsize) -> bool {
    for _ in 0..500 {
        if sent.load(Ordering::SeqCst) > 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// Draw a UI
///
/// # Arguments
///
/// * `app` - The UI
fn draw(app: &mut App<GuardDbClient>) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).expect("failed to build a terminal");
    terminal
        .draw(|frame| app.render(frame))
        .expect("failed to draw the UI");
    terminal.backend().buffer().clone()
}

/// Every kind of write is refused by a read-only session before it is previewed, naming the write and
/// the setting that made the session so
#[test]
fn a_read_only_session_refuses_every_write_by_name() {
    let access = read_only();
    for kind in WriteKind::ALL {
        // a write held from before does not outlive the refusal, though it is the same one
        let mut held = Some("write");
        let refused =
            guard::enter(&access, *kind, &mut held, "write").expect_err("a write was taken");
        assert_eq!(held, None);
        let said = refused.to_string();
        assert!(
            said.contains(&format!("the {} was not sent", kind.name())),
            "{said}"
        );
        assert!(said.contains("`--read-only` was given"), "{said}");
        // a session that can write takes the same one
        assert_eq!(
            guard::enter(&Access::default(), *kind, &mut held, "write"),
            Ok(Step::Previewed)
        );
    }
    // each is told from the others
    let names: std::collections::HashSet<_> =
        WriteKind::ALL.iter().map(|kind| kind.name()).collect();
    assert_eq!(names.len(), 8);
}

/// A write is sent on the second entry of the one previewed, and never one that was not shown
#[test]
fn a_write_is_sent_on_the_second_enter_alone() {
    let access = Access::default();
    let mut held = None;
    let enter = |held: &mut Option<&'static str>, write| {
        guard::enter(&access, WriteKind::Update, held, write).expect("a write was refused")
    };
    // the first is held, and the second sent with nothing left to send again
    assert_eq!(enter(&mut held, "a"), Step::Previewed);
    assert_eq!(held, Some("a"));
    assert_eq!(enter(&mut held, "a"), Step::Send("a"));
    assert_eq!(held, None);
    assert_eq!(enter(&mut held, "a"), Step::Previewed);
    // another takes its place, and the first is no longer what a second entry sends
    assert_eq!(enter(&mut held, "b"), Step::Previewed);
    assert_eq!(enter(&mut held, "a"), Step::Previewed);
    assert_eq!(enter(&mut held, "a"), Step::Send("a"));
}

/// A preview `Esc` forgot is previewed again by the next `Enter` rather than sent
#[tokio::test]
async fn a_forgotten_preview_is_not_sent() {
    let (mut app, sent) = cluster_session(Access::default()).await;
    type_line(&mut app, "rebalance").await;
    press(&mut app, KeyCode::Enter).await;
    assert!(previewing(&app));
    press(&mut app, KeyCode::Esc).await;
    assert!(!previewing(&app));
    press(&mut app, KeyCode::Enter).await;
    assert!(previewing(&app));
    // a line edited since is another operation, which is previewed in its turn
    for _ in 0.."rebalance".len() {
        press(&mut app, KeyCode::Backspace).await;
    }
    type_line(&mut app, "reload-tls").await;
    press(&mut app, KeyCode::Enter).await;
    assert!(previewing(&app));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        sent.load(Ordering::SeqCst),
        0,
        "an operation was sent on its first enter"
    );
    // and the second enter on it sends it
    press(&mut app, KeyCode::Enter).await;
    assert!(!previewing(&app) && sends(&sent).await);
}

/// A read-only session's cluster tab sends no operation, however often it is entered, and still reads
#[tokio::test]
async fn a_read_only_cluster_tab_sends_nothing() {
    // a session that can write sends it, so what is counted is what is sent
    let (mut app, sent) = cluster_session(Access::default()).await;
    type_line(&mut app, "rebalance").await;
    press(&mut app, KeyCode::Enter).await;
    press(&mut app, KeyCode::Enter).await;
    assert!(sends(&sent).await, "an operation was not sent");
    // one that cannot refuses it each time, naming why, with the line left to read
    let (mut app, sent) = cluster_session(read_only()).await;
    type_line(&mut app, "rebalance").await;
    for _ in 0..3 {
        press(&mut app, KeyCode::Enter).await;
        let tab = &app.tabs.tabs[0];
        let said = tab
            .error
            .as_ref()
            .map(|error| format!("{error:?}"))
            .unwrap_or_default();
        assert!(said.contains("the operation was not sent"), "{said}");
        assert!(said.contains("`--read-only` was given"), "{said}");
        assert!(!previewing(&app) && app.tabs.tabs[0].cluster.outcome.is_empty());
        assert_eq!(app.tabs.tabs[0].query, "rebalance");
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        sent.load(Ordering::SeqCst),
        0,
        "a read-only session sent an operation"
    );
    // a read is no write
    for _ in 0.."rebalance".len() {
        press(&mut app, KeyCode::Backspace).await;
    }
    type_line(&mut app, "grants").await;
    press(&mut app, KeyCode::Enter).await;
    assert!(
        sends(&sent).await,
        "a read-only session's read was not sent"
    );
}

/// A SHQL write of each kind, for a query tab
const WRITES: [(&str, WriteKind); 3] = [
    ("INSERT INTO Movie (id, title) VALUES (1, 'Alien')", WriteKind::Insert),
    ("UPDATE Movie SET overview = 'it''s dark' WHERE id = 1", WriteKind::Update),
    ("DELETE FROM Movie WHERE id = 1", WriteKind::Delete),
];

/// What is on a UI's screen, a line a row
///
/// # Arguments
///
/// * `app` - The UI
fn screen(app: &mut App<GuardDbClient>) -> String {
    let buffer = draw(app);
    (0..20)
        .map(|y| (0..60).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
        .collect()
}

/// A read-only session's query box sends no write, however often it is entered, and names the setting
#[tokio::test]
async fn a_read_only_query_box_sends_no_write() {
    for (statement, kind) in WRITES {
        let (mut app, sent) = session(read_only()).await;
        type_line(&mut app, statement).await;
        for _ in 0..3 {
            press(&mut app, KeyCode::Enter).await;
            let tab = &app.tabs.tabs[0];
            let said = format!("{:?}", tab.error);
            assert!(said.contains(&format!("the {} was not sent", kind.name())), "{said}");
            assert!(said.contains("`--read-only` was given"), "{said}");
            assert!(tab.preview.is_none() && tab.writing().is_none());
            assert_eq!(tab.query, statement);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sent.load(Ordering::SeqCst), 0, "a read-only session sent '{statement}'");
    }
}

/// A SHQL write is previewed as its statement on the first enter and sent on the second, and one that `Esc`
/// forgot or an edit changed is previewed again
#[tokio::test]
async fn a_shql_write_is_sent_on_the_second_enter() {
    for (statement, kind) in WRITES {
        let (mut app, sent) = session(Access::default()).await;
        // rows an earlier query left are drawn over, and come back
        app.tabs.tabs[0].grid = Some(Grid::of_table(&["Earlier"], None));
        type_line(&mut app, statement).await;
        press(&mut app, KeyCode::Enter).await;
        assert!(app.tabs.tabs[0].preview.is_some(), "'{statement}' was not previewed");
        let drawn = screen(&mut app);
        assert!(drawn.contains("Enter submits, Esc forgets") && !drawn.contains("Earlier"), "{drawn}");
        let warns = drawn.contains("with the same key is replaced");
        assert_eq!(warns, kind == WriteKind::Insert, "{drawn}");
        // forgotten by the key
        press(&mut app, KeyCode::Esc).await;
        assert!(app.tabs.tabs[0].preview.is_none() && app.query_focused);
        assert!(screen(&mut app).contains("Earlier"));
        // forgotten by an edit, so what is sent is always what was last shown
        press(&mut app, KeyCode::Enter).await;
        assert!(app.tabs.tabs[0].preview.is_some());
        press(&mut app, KeyCode::Char(' ')).await;
        assert!(app.tabs.tabs[0].preview.is_none());
        press(&mut app, KeyCode::Enter).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(sent.load(Ordering::SeqCst), 0, "'{statement}' was sent on its first enter");
        // and sent by the second
        press(&mut app, KeyCode::Enter).await;
        assert_eq!(app.tabs.tabs[0].writing(), Some(kind));
        assert!(app.tabs.tabs[0].preview.is_none() && sends(&sent).await);
    }
}

/// A write's condition is in its preview, an insert's saying what becomes of a row already there, and one changed
/// since is previewed again
#[tokio::test]
async fn a_condition_is_previewed_with_its_write() {
    let (mut app, sent) = session(Access::default()).await;
    for (statement, says) in [
        ("INSERT INTO Movie (id, title) VALUES (1, 'x') IF NOT EXISTS", "refused if a row of Movie already has this key"),
        ("DELETE FROM Movie WHERE id = 1 IF title = 'x'", "IF title = 'x'"),
    ] {
        app.tabs.clear_query();
        type_line(&mut app, statement).await;
        app.tabs.tabs[0].completion.close();
        press(&mut app, KeyCode::Enter).await;
        let drawn = screen(&mut app);
        assert!(drawn.contains(says) && !drawn.contains("is replaced"), "{drawn}");
    }
    // another condition is another write, however alike the rest of it is
    app.tabs.clear_query();
    type_line(&mut app, "DELETE FROM Movie WHERE id = 1 IF title = 'y'").await;
    app.tabs.tabs[0].completion.close();
    press(&mut app, KeyCode::Enter).await;
    assert!(screen(&mut app).contains("IF title = 'y'"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(sent.load(Ordering::SeqCst), 0, "a write was sent on its first enter");
}

/// A write that could not be sent is refused by the first enter, marked where it is wrong, and never previewed
#[tokio::test]
async fn a_write_that_does_not_bind_is_never_previewed() {
    let (mut app, _) = session(Access::default()).await;
    for (statement, says) in [
        ("UPDATE Movie SET title = 'x' WHERE id = 1", "'title' is a filter field of Movie"),
        ("DELETE FROM Movie WHERE title = 'x'", "'title' is a filter field of Movie"),
        ("INSERT INTO Movie (id) VALUES (1)", "lacks 'title'"),
        ("DELETE FROM Movie", "Expected WHERE"),
        ("DELETE FROM Movie WHERE id = 1 IF id = 1", "'id' is a partition field of Movie"),
    ] {
        app.tabs.clear_query();
        type_line(&mut app, statement).await;
        app.tabs.tabs[0].completion.close();
        press(&mut app, KeyCode::Enter).await;
        let tab = &app.tabs.tabs[0];
        let said = format!("{:?}", tab.error);
        assert!(said.contains(says), "'{statement}' said: {said}");
        assert!(tab.preview.is_none(), "'{statement}' was previewed");
    }
}

/// The mode badge, the status bar's rule and the results' border are in the accent where the session can
/// write, and nothing is where it cannot
#[tokio::test]
async fn only_a_session_that_can_write_wears_the_accent() {
    let orange = Color::Rgb(255, 136, 0);
    // the theme's where the settings name none
    for (named, accent) in [(None, Color::Magenta), (Some(orange), orange)] {
        let (mut app, _) = session(Access::Writes { accent: named }).await;
        for rows in [false, true] {
            // the results as text, and as a grid
            app.tabs.tabs[0].grid = rows.then(|| Grid::of_table(&["id", "title"], None));
            let buffer = draw(&mut app);
            assert_eq!(buffer[(1, 19)].bg, accent, "the mode badge");
            assert_eq!(buffer[(0, 18)].fg, accent, "the status bar's rule");
            assert_eq!(buffer[(0, 17)].symbol(), "└");
            assert_eq!(buffer[(0, 17)].fg, accent, "the results' border");
            // the query box still says by its colour that it is focused
            assert_eq!(buffer[(0, 3)].fg, Color::Cyan);
            let status: String = (0..60).map(|x| buffer[(x, 19)].symbol()).collect();
            // and nothing else but the tab's latency level (F173) and the connection
            assert_eq!(status.split("  127.0.0.1:").next().unwrap().trim(), "NORMAL  latency: default");
        }
    }
    // a read-only session has none of it, whatever it shows, and says what it is
    let (mut app, _) = session(read_only()).await;
    for rows in [false, true] {
        app.tabs.tabs[0].grid = rows.then(|| Grid::of_table(&["id", "title"], None));
        let buffer = draw(&mut app);
        assert!(
            buffer
                .content()
                .iter()
                .all(|cell| cell.fg != Color::Magenta && cell.bg != Color::Magenta)
        );
        assert_eq!(buffer[(1, 19)].bg, Color::Blue);
        assert_eq!(buffer[(0, 18)].fg, Color::DarkGray);
        assert_eq!(buffer[(0, 17)].fg, Color::Cyan);
        let status: String = (0..60).map(|x| buffer[(x, 19)].symbol()).collect();
        assert!(
            status.contains("NORMAL") && status.contains("READ-ONLY"),
            "{status}"
        );
    }
}
