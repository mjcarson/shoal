//! Tests for what the status bar says of the session's connection, as its node goes and comes back with nobody asking it anything
//!
//! The node is a stub that answers the handshake and is taken down and put back on its port. That a real one is dialled
//! again, and the next query answered, is `tmdb-dataset`'s `shoalctl_connection`.

use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::{PoolConfig, Shoal};
use shoal::serde_json::json;
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{self, AdminKind, AdminOutcome, AdminRequest, AdminResponse};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

/// How long a line of the bar is waited for
const PATIENCE: Duration = Duration::from_secs(20);

/// How long the client's pool goes on dialling for what asked it for a connection
const POOL_PATIENCE: Duration = Duration::from_secs(1);

/// A film
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LinkDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The title
    #[shoal(filter)]
    pub title: String,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct LinkDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
}

/// The wire the stub's cluster has activated
const WIRE: u64 = 29;

/// Greet one connection, and answer each read of the members it sends until it ends
///
/// # Arguments
///
/// * `sock` - The connection
/// * `reason` - Whether it is accepted, or why not
async fn serve(mut sock: TcpStream, reason: RefusalReason) -> std::io::Result<()> {
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: LinkDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header = Header::decode(&head, max).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        if header.kind == MessageType::Admin {
            let (id, rest) = body.split_at(protocol::QUERY_ID_LEN);
            let request: AdminRequest = admin::decode_rest(rest).expect("an admin request");
            assert!(matches!(request.kind, AdminKind::Members), "{:?}", request.kind);
            let outcome = Ok(AdminOutcome::Read(json!({ "wire": { "activated": WIRE } })));
            let response = AdminResponse { node: NodeId(Uuid::from_u128(1)), topology_version: 1, outcome };
            let body = admin::encode_body(&Uuid::from_slice(id).expect("a request's id"), &response).expect("an answer's body");
            let header = Header::new(MessageType::AdminResponse, Flags::NONE, body.len(), max).expect("an answer's header");
            sock.write_all(&[header.encode().as_slice(), &body].concat()).await?;
        }
    }
}

/// A node that is up, taken down with every connection it has as this is dropped
struct Node {
    /// Where it listens
    addr: SocketAddr,
    /// How many connections it was sent
    dialled: Arc<AtomicUsize>,
    /// What accepts them
    task: JoinHandle<()>,
}

impl Drop for Node {
    /// Take the node down
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Start a node, on a port of its own or on that of one taken down
///
/// # Arguments
///
/// * `addr` - Where it listens
/// * `reason` - Whether it accepts its connections, or why not
async fn start(addr: &str, reason: RefusalReason) -> Node {
    // the one before it may still be on its way out
    let since = Instant::now();
    let listener = loop {
        match TcpListener::bind(addr).await {
            Ok(listener) => break listener,
            Err(error) if since.elapsed() > PATIENCE => panic!("{addr} could not be listened on: {error}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
        }
    };
    let addr = listener.local_addr().expect("a bound listener has an address");
    let dialled = Arc::new(AtomicUsize::new(0));
    let counted = dialled.clone();
    let task = tokio::spawn(async move {
        // the connections are this task's, so they end with it
        let mut serving = JoinSet::new();
        while let Ok((sock, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            serving.spawn(serve(sock, reason));
        }
    });
    Node { addr, dialled, task }
}

/// A UI and the terminal it is drawn on, with its connection followed as it is while it runs
struct Screen {
    /// The UI
    app: App<LinkDbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
    /// Every line the bar has had
    seen: Vec<String>,
}

impl Screen {
    /// Open the UI on a node
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    async fn open(node: &Node) -> Self {
        // what the pool dials for itself it gives up on soon, so what is left is the UI's own dialling
        let pool = PoolConfig { connection_timeout: POOL_PATIENCE, ..PoolConfig::default() };
        let shoal = Shoal::<LinkDbClient>::builder().endpoint(node.addr).pool(pool).build().await.expect("failed to connect");
        let mut app = App::new(Arc::new(shoal));
        app.follow_link();
        Self { app, terminal: Terminal::new(TestBackend::new(140, 20)).expect("a terminal in memory"), seen: Vec::new() }
    }

    /// Draw the UI, returning its status bar
    fn bar(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw the UI");
        let buffer = self.terminal.backend().buffer();
        let bar: String = (0..140).map(|x| buffer[(x, 19)].symbol()).collect();
        self.seen.push(bar.clone());
        bar
    }

    /// Handle events until the bar says something
    ///
    /// # Arguments
    ///
    /// * `text` - What
    async fn until(&mut self, text: &str) -> String {
        let waiting = async {
            loop {
                let bar = self.bar();
                if bar.contains(text) {
                    return bar;
                }
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let waited = tokio::time::timeout(PATIENCE, waiting).await;
        waited.unwrap_or_else(|_| panic!("the bar never said `{text}`: {:#?}", self.seen.last()))
    }

    /// Handle whatever events come for a while
    ///
    /// # Arguments
    ///
    /// * `time` - How long
    async fn pass(&mut self, time: Duration) {
        let handling = async {
            loop {
                self.bar();
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let _: Result<(), _> = tokio::time::timeout(time, handling).await;
        self.bar();
    }
}

/// A node that goes is said to be lost, with why, though nothing was asked of it, and it is dialled until it is back
#[tokio::test]
async fn a_lost_node_is_said_and_dialled_again() {
    let node = start("127.0.0.1:0", RefusalReason::Accepted).await;
    let addr = node.addr.to_string();
    let mut screen = Screen::open(&node).await;
    let schema = format!("schema {:08x}", LinkDbClient::SCHEMA_FINGERPRINT >> 32);
    assert!(screen.bar().ends_with(&format!("  {addr} as nobody  no TLS  {schema}")), "{}", screen.bar());
    // the cluster's wire is there once it was read, before the schema, which is the first to go
    screen.until(&format!("{addr} as nobody  no TLS  wire {WIRE}  {schema}")).await;
    drop(node);
    screen.until(&format!("{addr} lost ")).await;
    screen.until("redialling: connection refused").await;
    // and back, on the same port, with the UI as it was
    let node = start(&addr, RefusalReason::Accepted).await;
    let back = screen.until(&format!("{addr} back after ")).await;
    assert!(!back.contains("lost"), "{back}");
    assert!(node.dialled.load(Ordering::SeqCst) > 0);
}

/// Connections that all close while their node is well, as a pool's old ones may, are made again and never said to be a loss
#[tokio::test]
async fn a_blip_is_no_loss() {
    let node = start("127.0.0.1:0", RefusalReason::Accepted).await;
    let addr = node.addr.to_string();
    let mut screen = Screen::open(&node).await;
    screen.pass(Duration::from_millis(200)).await;
    drop(node);
    let node = start(&addr, RefusalReason::Accepted).await;
    screen.pass(Duration::from_secs(1)).await;
    // it was dialled again with nothing asked of it
    assert!(node.dialled.load(Ordering::SeqCst) > 0);
    let wrong: Vec<_> = screen.seen.iter().filter(|bar| bar.contains("lost") || bar.contains("back")).collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A node that comes back asking for a login says so, and is not dialled every second for it
#[tokio::test]
async fn a_node_that_asks_for_a_login_is_dialled_seldom() {
    let node = start("127.0.0.1:0", RefusalReason::Accepted).await;
    let addr = node.addr.to_string();
    let mut screen = Screen::open(&node).await;
    drop(node);
    let node = start(&addr, RefusalReason::NoCommonAuthMechanism).await;
    screen.until("redialling: it asks for a login").await;
    // the read of the wire that the loss cut short has the pool dial, until it gives up
    screen.pass(POOL_PATIENCE * 2).await;
    let dialled = node.dialled.load(Ordering::SeqCst);
    screen.pass(Duration::from_millis(2_500)).await;
    assert!(screen.bar().contains("it asks for a login"));
    assert_eq!(node.dialled.load(Ordering::SeqCst), dialled, "it was dialled again within seconds");
}
