//! Tests for what each table and bucket holds, as the schema's sidebar shows it: when the figures are read, from which
//! node, and what is drawn of them
//!
//! Stub nodes answer the `Stats` read and nothing else. How a read is summed, and what one that lacks a member does, are
//! `shoalctl/src/figures.rs`'s own tests.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::serde_json::{self, Value, json};
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{self, AdminKind, AdminOutcome, AdminRequest, AdminResponse, TopologyFrame};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoal::{ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::figures::Read;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

/// A table with figures
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SizedDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The title
    #[shoal(filter)]
    pub title: String,
}

/// A table no node speaks of
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SizedDb")]
pub struct Credit {
    /// Who is credited
    #[shoal(partition)]
    pub person: String,
    /// When, which orders their credits
    #[shoal(sort)]
    pub year: u32,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct SizedDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Who made them
    pub credit: PersistentSortedTable<Credit, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
}

/// A stub node: what it answers, and what it was asked
#[derive(Default)]
struct Node {
    /// The topology it pushes
    topology: Option<TopologyFrame>,
    /// Its answer to a `Stats` read, or none to say nothing
    stats: Option<Value>,
    /// How many `Stats` reads it was sent
    asked: usize,
}

/// The id of a stub node
///
/// # Arguments
///
/// * `at` - Which
fn id(at: u128) -> NodeId {
    NodeId(Uuid::from_u128(at))
}

/// The answer of a leader that is the whole cluster
///
/// # Arguments
///
/// * `partitions` - How many partitions of `Film` it leads
fn view(partitions: u64) -> Value {
    json!({
        "source": "leader", "answered_by": id(1), "leader": id(1),
        "members": [{
            "node": id(1), "state": "up",
            "stats": {
                "node": id(1), "hostname": "titan",
                "tables": [{ "table": "Film", "partitions_led": partitions, "bytes_led": 3_650_722_201_u64 }],
                "buckets": { "Posters": { "objects": 1, "bytes": 512 } }
            }
        }]
    })
}

/// Accept one connection's handshake, then answer each `Stats` read sent on it
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `node` - The node
async fn serve(mut sock: TcpStream, node: Arc<Mutex<Node>>) -> std::io::Result<()> {
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: SizedDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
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
        // what it answers is decided under the lock, and written outside it
        let answer = match header.kind {
            MessageType::Topology => node.lock().unwrap().topology.as_ref().map(|topology| {
                (MessageType::Topology, admin::encode_body(&Uuid::nil(), topology).expect("a topology's body"))
            }),
            MessageType::Admin => {
                let (id_bytes, rest) = body.split_at(protocol::QUERY_ID_LEN);
                let request: AdminRequest = admin::decode_rest(rest).expect("an admin request");
                assert!(matches!(request.kind, AdminKind::Stats { table: None }), "{:?}", request.kind);
                let mut node = node.lock().unwrap();
                node.asked += 1;
                node.stats.clone().map(|stats| {
                    let response =
                        AdminResponse { node: id(1), topology_version: 1, outcome: Ok(AdminOutcome::Read(stats)) };
                    let asked = Uuid::from_slice(id_bytes).expect("a request's id");
                    (MessageType::AdminResponse, admin::encode_body(&asked, &response).expect("an answer's body"))
                })
            }
            _ => None,
        };
        if let Some((kind, body)) = answer {
            let header = Header::new(kind, Flags::NONE, body.len(), max).expect("an answer's header");
            sock.write_all(&[header.encode().as_slice(), &body].concat()).await?;
        }
    }
}

/// Start a stub node, returning it and where it listens
///
/// # Arguments
///
/// * `node` - The node
async fn start(node: Node) -> (Arc<Mutex<Node>>, String) {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    let node = Arc::new(Mutex::new(node));
    let serving = node.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve(sock, serving.clone()));
        }
    });
    (node, addr)
}

/// A UI outside its query box and the terminal it is drawn on
struct Screen {
    /// The UI
    app: App<SizedDbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Open the UI on a node
    ///
    /// # Arguments
    ///
    /// * `addr` - The node
    /// * `width` - How wide the terminal is
    async fn open(addr: &str, width: u16) -> Self {
        let shoal = Shoal::<SizedDbClient>::new(addr).await.expect("failed to connect");
        let mut app = App::new(Arc::new(shoal));
        app.query_focused = false;
        let terminal = Terminal::new(TestBackend::new(width, 24)).expect("a terminal in memory");
        Self { app, terminal }
    }

    /// Show the sidebar, or hide it
    fn toggle(&mut self) {
        // a character typed in the sidebar goes to its filter, so it is left first
        self.app.sidebar_focused = false;
        for key in [' ', 'b'] {
            self.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)));
        }
    }

    /// Draw the UI, returning each line of the sidebar
    fn drawn(&mut self) -> Vec<String> {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw the UI");
        let buffer = self.terminal.backend().buffer();
        let line = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>();
        // what is between the sidebar's borders is before the second of a line's
        (0..buffer.area.height).filter_map(|y| line(y).split('│').nth(1).map(|text| text.trim_end().to_owned())).collect()
    }

    /// The sidebar's line that holds some text
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    fn line(&mut self, text: &str) -> Option<String> {
        self.drawn().into_iter().find(|line| line.contains(text))
    }

    /// Handle events until the sidebar holds some text
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    async fn until(&mut self, text: &str) {
        let waiting = async {
            while self.line(text).is_none() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(20), waiting).await;
        assert!(waited.is_ok(), "`{text}` never came: {:#?}", self.drawn());
    }

    /// Hand the sidebar a read, as the task that reads the figures does
    ///
    /// # Arguments
    ///
    /// * `read` - What came of it
    async fn settle(&mut self, read: Result<Read, String>) {
        self.app.events().send(AppEvent::Figures { read }).await.expect("the loop is gone");
        self.app.step(&mut self.terminal).await.expect("failed to draw");
    }
}

/// Each entry's line has what it holds at its right and the foot has it whole, and a read that fails leaves them, marked
#[tokio::test]
async fn the_sidebar_shows_what_each_entry_holds() {
    let (_, addr) = start(Node { stats: Some(view(1_234_567)), ..Node::default() }).await;
    let mut screen = Screen::open(&addr, 120).await;
    screen.toggle();
    assert!(screen.line("reading figures").is_some());
    screen.until("read 0s ago").await;
    assert_eq!(screen.line("Film").unwrap(), "▸ Film               1.2M  3.4 GiB");
    assert_eq!(screen.line("(bucket)").unwrap(), "  Posters (bucket)      1    512 B");
    // a table nobody spoke of is not said to hold nothing
    assert_eq!(screen.line("Credit").unwrap(), "▸ Credit");
    assert!(screen.line("1,234,567 partitions, 3.4 GiB").is_some());
    // on that table the foot is its statement, and on the bucket its objects
    screen.app.sidebar.move_cursor(1);
    assert!(screen.line("SCAN Credit").is_some());
    screen.app.sidebar.move_cursor(1);
    assert!(screen.line("1 object, 512 B").is_some());
    // the figures stay when the next read fails, faint, and with why
    let colour = |screen: &mut Screen| {
        let lines = screen.drawn();
        let y = lines.iter().position(|line| line.contains("1.2M")).expect("the figures are drawn");
        // the lines kept are those with a border, which start under the tab bar's and the query box's
        let buffer = screen.terminal.backend().buffer();
        let rows: Vec<u16> = (0..24).filter(|y| (0..120).any(|x| buffer[(x, *y)].symbol() == "│")).collect();
        let x = (0..120).find(|x| buffer[(*x, rows[y])].symbol() == "M").expect("its unit");
        buffer[(x, rows[y])].fg
    };
    assert_eq!(colour(&mut screen), Color::Gray);
    screen.settle(Err("it hung up".to_owned())).await;
    assert_eq!(screen.line("Film").unwrap(), "▸ Film               1.2M  3.4 GiB");
    assert!(screen.line("stale, read 0s ago: it hung up").is_some(), "{:#?}", screen.drawn());
    assert_eq!(colour(&mut screen), Color::DarkGray);
}

/// A table and a bucket nothing was counted of are said to be that, and never to hold nothing, since what was written lately
/// is counted later
#[tokio::test]
async fn what_is_not_counted_yet_is_no_zero() {
    let mut uncounted = view(0);
    let stats = &mut uncounted["members"][0]["stats"];
    stats["tables"][0]["bytes_led"] = json!(0);
    stats["buckets"]["Posters"] = json!({ "objects": 0, "bytes": 0 });
    let (_, addr) = start(Node { stats: Some(uncounted), ..Node::default() }).await;
    let mut screen = Screen::open(&addr, 120).await;
    screen.toggle();
    screen.until("nothing counted yet").await;
    assert_eq!(screen.line("Film").unwrap(), "▸ Film");
    assert_eq!(screen.line("(bucket)").unwrap(), "  Posters (bucket)");
    screen.app.sidebar.move_cursor(2);
    assert!(screen.line("nothing counted yet").is_some());
}

/// A sidebar with no room for the figures drops the bytes, then the count, and never any of a name
#[tokio::test]
async fn a_narrow_sidebar_keeps_the_names() {
    let (_, addr) = start(Node { stats: Some(view(1_234_567)), ..Node::default() }).await;
    let mut seen = Vec::new();
    for width in [120, 70, 40] {
        let mut screen = Screen::open(&addr, width).await;
        screen.toggle();
        screen.until("read 0s").await;
        seen.push(screen.line("▸ Film").expect("the name is drawn"));
    }
    assert_eq!(seen, ["▸ Film               1.2M  3.4 GiB", "▸ Film         1.2M", "▸ Film"]);
}

/// Nothing is asked for a sidebar that is hidden, and it is asked again once the sidebar is shown again
#[tokio::test]
async fn a_hidden_sidebar_asks_nothing() {
    let (node, addr) = start(Node { stats: Some(view(7)), ..Node::default() }).await;
    let mut screen = Screen::open(&addr, 120).await;
    let asked = || node.lock().unwrap().asked;
    screen.drawn();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(asked(), 0, "it was never shown");
    screen.toggle();
    screen.until("7 partitions").await;
    assert_eq!(asked(), 1);
    // hidden past when the next read would be, it asks nothing
    screen.toggle();
    assert!(screen.line("7 partitions").is_none());
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(asked(), 1);
    // shown again it has the figures it had, and then newer ones
    node.lock().unwrap().stats = Some(view(8));
    screen.toggle();
    assert!(screen.line("7 partitions").is_some());
    screen.until("8 partitions").await;
    assert_eq!(asked(), 2);
}

/// A node that goes silent has the figures marked stale, and is sent no second read while it owes the first
#[tokio::test]
async fn a_silent_node_is_waited_for() {
    let (node, addr) = start(Node::default()).await;
    let mut screen = Screen::open(&addr, 120).await;
    screen.toggle();
    screen.until("no figures: no answer in 10s").await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(node.lock().unwrap().asked, 1);
}

/// A UI on a node that does not lead shows the leader's figures, read over the client's own connections
#[tokio::test]
async fn the_leader_is_asked_when_the_node_reached_does_not_lead() {
    let (leader, leads) = start(Node { stats: Some(view(41)), ..Node::default() }).await;
    // the follower has its own figures alone, and names the leader by its id
    let mut own = view(3);
    own["source"] = json!("local");
    own["answered_by"] = json!(id(2));
    let (follower, addr) = start(Node { stats: Some(own), ..Node::default() }).await;
    let member = |at: u128, client: &str| {
        json!({
            "node": id(at), "client": client, "data": client, "control": client, "shards": 1, "role": "voter",
            "health": "up", "phase": "member", "state": "up", "incarnation": 1, "shards_failed": []
        })
    };
    let topology = json!({
        "cluster": Uuid::from_u128(9), "version": 1, "leader": id(1), "members": [member(1, &leads), member(2, &addr)],
        "placement": [id(1), id(2)], "desired_rf": 1, "active_rf": 1, "write_consistency": "one",
        "read_consistency": "one", "tables": []
    });
    follower.lock().unwrap().topology = Some(serde_json::from_value(topology).expect("a topology"));
    let mut screen = Screen::open(&addr, 120).await;
    screen.toggle();
    screen.until("41 partitions").await;
    assert!(screen.line("read 0s ago").is_some_and(|line| line.starts_with("read")), "{:#?}", screen.drawn());
    assert!(leader.lock().unwrap().asked >= 1);
    // with no answer from the leader the figures are kept, not the follower's own in their place
    leader.lock().unwrap().stats = Some(json!("nonsense"));
    screen.until("stale").await;
    assert!(screen.line("41 partitions").is_some());
}
