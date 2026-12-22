//! Tests for what a panic does to the terminal: one in a task is its tab's error, and one in the UI itself
//! restores the terminal
//!
//! A panic hook is process-wide, so these are a binary of their own, and take turns within it.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::protocol;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::traits::QuerySupport;
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::log::{self, LogLevel};
use shoalctl::tasks;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

/// A row in the only table of the schema these tests open the UI for
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PanicDb")]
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
pub struct PanicDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// How many times the hook that restores the terminal was called
static RESTORED: AtomicUsize = AtomicUsize::new(0);

/// Held by the test whose hook is installed
static HOOK: Mutex<()> = Mutex::const_new(());

/// Install a hook that counts in place of the one that restores a terminal, and guard it
fn guard() {
    RESTORED.store(0, Ordering::SeqCst);
    std::panic::set_hook(Box::new(|_| {
        RESTORED.fetch_add(1, Ordering::SeqCst);
    }));
    tasks::guard_terminal();
}

/// Put back the hook a failed assertion reports by, and hand back what was kept
fn release() -> Vec<String> {
    let _ = std::panic::take_hook();
    tasks::released()
}

/// A UI of a node that answers nothing
async fn app() -> App<PanicDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind a listener");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                // accept the client's hello, then read whatever it sends
                let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
                sock.read_exact(&mut hello).await?;
                let ack = HelloAck {
                    schema_fingerprint: PanicDbClient::SCHEMA_FINGERPRINT,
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
                let mut sink = [0u8; 1024];
                while sock.read(&mut sink).await? > 0 {}
                std::io::Result::Ok(())
            });
        }
    });
    let shoal = Shoal::<PanicDbClient>::new(&addr)
        .await
        .expect("failed to connect");
    App::new(Arc::new(shoal))
}

/// A panic in a query's task is shown as its tab's error by a loop that goes on taking keys, and the
/// terminal is left as it is, the panic's report logged, and kept for when it is released
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_in_a_querys_task_is_its_tabs_error_and_leaves_the_terminal_be() {
    let _turn = HOOK.lock().await;
    let mut app = app().await;
    let events = app.events();
    // the whole process is logged, since the task panics on a thread of the runtime's
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = log::start_in(dir.path(), LogLevel::default());
    // the hook is in place before there is a task to panic
    guard();
    app.tabs.tabs[0].start_query("Movie".to_owned(), async { panic!("the round trip broke") }, &events);
    app.query_focused = false;
    let mut terminal = Terminal::new(TestBackend::new(70, 20)).expect("failed to build a terminal");
    // the loop handles the panic, and then a key
    let quit = Event::Key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE));
    tasks::on_ui(async {
        app.step(&mut terminal).await.expect("failed to draw");
        events.send(AppEvent::Terminal(quit)).await.expect("the loop is gone");
        app.drive(&mut terminal).await.expect("failed to draw");
    })
    .await;
    let kept = release();
    assert_eq!(RESTORED.load(Ordering::SeqCst), 0, "the terminal was restored under the UI");
    assert!(app.quitting());
    assert_eq!(app.tabs.tabs[0].waiting(), None);
    // the error box says what the panic did
    let screen: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(screen.contains("shoalctl panicked: the round trip broke"), "{screen}");
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(kept[0].contains("task_panic.rs"), "{kept:?}");
    // and the log had it at once, as an error
    let logged = log.lines().shown(None, 10).lines;
    assert!(
        logged.iter().any(|line| line.contains(" ERROR ") && line.contains("a task panicked")),
        "{logged:?}"
    );
}

/// A panic on the UI's own task restores the terminal, and so does any once it is released
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_on_the_uis_own_task_restores_the_terminal() {
    let _turn = HOOK.lock().await;
    guard();
    let ended = tokio::spawn(tasks::on_ui(async { panic!("the UI broke") })).await;
    let on_ui = RESTORED.load(Ordering::SeqCst);
    // nothing is guarded once the UI is gone
    let after = tokio::spawn(async { panic!("something else broke") }).await;
    let kept = release();
    assert!(ended.is_err() && after.is_err());
    assert_eq!((on_ui, RESTORED.load(Ordering::SeqCst)), (1, 2));
    assert!(kept.is_empty(), "{kept:?}");
}
